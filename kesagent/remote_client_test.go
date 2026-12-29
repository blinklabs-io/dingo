// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kesagent

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// testCert is a throwaway Ed25519 certificate and key.
type testCert struct {
	tls  tls.Certificate
	x509 *x509.Certificate
	spki string
}

func newTestCert(t *testing.T, name string) testCert {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageServerAuth,
			x509.ExtKeyUsageClientAuth,
		},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	require.NoError(t, err)
	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	sum := sha256.Sum256(parsed.RawSubjectPublicKeyInfo)
	return testCert{
		tls:  tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv},
		x509: parsed,
		spki: hex.EncodeToString(sum[:]),
	}
}

// writePEM writes c's certificate and key to files and returns their paths.
func (c testCert) writePEM(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: c.tls.Certificate[0],
	}), 0o600))
	keyDER, err := x509.MarshalPKCS8PrivateKey(c.tls.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{
		Type: "PRIVATE KEY", Bytes: keyDER,
	}), 0o600))
	return certFile, keyFile
}

// fakeRemoteAgent is a bursa attested sign listener with the "none"
// provider: by default TLS 1.3 requiring the client certificate, then the
// Hello, the admission exchange, and sign requests answered with real KES
// signatures.
type fakeRemoteAgent struct {
	addr     string
	server   testCert
	accepts  atomic.Int32
	signs    atomic.Int32
	admitFix func(*attestationResponse)
	// dropAdmission, when set and true for a request, closes the
	// connection without answering that admission request.
	dropAdmission func(attestationRequest) bool
	// beforeSign, when set, runs after a sign request is read and before it
	// is answered.
	beforeSign func()
	// dropAfterRequest closes the connection after reading a sign request
	// without answering it.
	dropAfterRequest atomic.Bool
	// refuse answers every sign request with an agent refusal.
	refuse atomic.Bool
	// malformedRefusal answers a sign request with an error on a frame of
	// the wrong type.
	malformedRefusal atomic.Bool
	// dropRequests is how many of the next sign requests are read and
	// left unanswered, with the connection closed.
	dropRequests atomic.Int32
	// refuseRequests is how many of the next sign requests are refused
	// with refusal on a well-formed sign_response.
	refuseRequests atomic.Int32
	refusal        string

	mu sync.Mutex
	// messages is every sign request's message, in arrival order.
	messages [][]byte
	// profiles is every admission request's profile, in arrival order.
	profiles []string
	// kesVKeys is every admission request's KES vkey, in arrival order.
	kesVKeys [][]byte
}

// admittedKESVKeys returns the KES vkey of every admission request the agent
// read.
func (a *fakeRemoteAgent) admittedKESVKeys() [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][]byte(nil), a.kesVKeys...)
}

// admittedProfiles returns the profile of every admission request the agent
// read.
func (a *fakeRemoteAgent) admittedProfiles() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.profiles...)
}

// received returns the message of every sign request the agent read.
func (a *fakeRemoteAgent) received() [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][]byte(nil), a.messages...)
}

// take decrements n when it is positive and reports whether it was.
func take(n *atomic.Int32) bool {
	for {
		v := n.Load()
		if v <= 0 {
			return false
		}
		if n.CompareAndSwap(v, v-1) {
			return true
		}
	}
}

// fakeTransport is the listener a fakeRemoteAgent runs.
type fakeTransport int

const (
	// fakeMutualTLS requires and verifies the client certificate.
	fakeMutualTLS fakeTransport = iota
	// fakeServerTLS asks for no client certificate.
	fakeServerTLS
	// fakePlainTCP runs the frames over plain TCP.
	fakePlainTCP
)

func startFakeRemoteAgent(
	t *testing.T,
	client testCert,
	skeyData, vkey, opCert []byte,
) *fakeRemoteAgent {
	t.Helper()
	return startFakeRemoteAgentOn(
		t, fakeMutualTLS, client, skeyData, vkey, opCert,
	)
}

func startFakeRemoteAgentOn(
	t *testing.T,
	transport fakeTransport,
	client testCert,
	skeyData, vkey, opCert []byte,
) *fakeRemoteAgent {
	t.Helper()
	a := &fakeRemoteAgent{server: newTestCert(t, "agent")}
	var ln net.Listener
	var err error
	switch transport {
	case fakePlainTCP:
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	case fakeServerTLS:
		ln, err = tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{a.server.tls},
		})
	default:
		pool := x509.NewCertPool()
		pool.AddCert(client.x509)
		ln, err = tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{a.server.tls},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pool,
		})
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	a.addr = ln.Addr().String()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			a.accepts.Add(1)
			go a.serve(conn, skeyData, vkey, opCert)
		}
	}()
	return a
}

func (a *fakeRemoteAgent) serve(conn net.Conn, skeyData, vkey, opCert []byte) {
	defer conn.Close()
	if err := writeFrame(conn, MaxSignFrameLen, Hello{
		Protocol: AttestedProtocolID, Mode: ModeSign,
	}); err != nil {
		return
	}
	var req attestationRequest
	if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
		return
	}
	a.mu.Lock()
	a.profiles = append(a.profiles, req.Profile)
	a.kesVKeys = append(a.kesVKeys, req.KESVKey)
	a.mu.Unlock()
	if a.dropAdmission != nil && a.dropAdmission(req) {
		return
	}
	resp := attestationResponse{
		Type:     "attestation_response",
		Protocol: AttestedProtocolID,
		Nonce:    req.Nonce,
		Provider: ProviderNone,
		KESVKey:  vkey,
		OpCert:   opCert,
		Period:   0,
	}
	if a.admitFix != nil {
		a.admitFix(&resp)
	}
	if err := writeFrame(conn, maxAttestationFrameLen, resp); err != nil {
		return
	}
	for {
		var sreq SignRequest
		if err := readFrame(conn, MaxSignFrameLen, &sreq); err != nil {
			return
		}
		a.mu.Lock()
		a.messages = append(a.messages, append([]byte(nil), sreq.Message...))
		a.mu.Unlock()
		if a.beforeSign != nil {
			a.beforeSign()
		}
		if a.dropAfterRequest.Load() || take(&a.dropRequests) {
			return
		}
		if take(&a.refuseRequests) {
			if err := writeFrame(conn, MaxSignFrameLen, SignResponse{
				Type: "sign_response", Period: sreq.Period,
				Error: a.refusal,
			}); err != nil {
				return
			}
			continue
		}
		if a.refuse.Load() {
			if err := writeFrame(conn, MaxSignFrameLen, SignResponse{
				Type: "sign_response", Period: sreq.Period, Error: "refused",
			}); err != nil {
				return
			}
			continue
		}
		if a.malformedRefusal.Load() {
			if err := writeFrame(conn, MaxSignFrameLen, SignResponse{
				Type: "not_a_sign_response", Period: sreq.Period,
				Error: "refused",
			}); err != nil {
				return
			}
			continue
		}
		sk := &kes.SecretKey{
			Depth:  kes.CardanoKesDepth,
			Period: sreq.Period,
			Data:   append([]byte(nil), skeyData...),
		}
		sig, err := kes.Sign(sk, sreq.Period, sreq.Message)
		if err != nil {
			return
		}
		a.signs.Add(1)
		if err := writeFrame(conn, MaxSignFrameLen, SignResponse{
			Type: "sign_response", Period: sreq.Period, Signature: sig,
		}); err != nil {
			return
		}
	}
}

func newTestRemoteClient(
	t *testing.T,
	a *fakeRemoteAgent,
	client testCert,
	vkey, opCert []byte,
	pin string,
) *RemoteClient {
	t.Helper()
	certFile, keyFile := client.writePEM(t)
	c, err := NewRemoteClient(RemoteConfig{
		Address:          a.addr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: pin,
		KESVKey:          vkey,
		OpCert:           opCert,
		SignTimeout:      2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestRemoteClientPrepareThenSignReusesSession(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	for _, msg := range []string{"header-1", "header-2"} {
		sig, err := c.Sign(0, []byte(msg))
		require.NoError(t, err)
		require.True(t, kes.VerifySignedKES(vkey, 0, []byte(msg), sig))
	}
	require.Equal(t, int32(1), a.accepts.Load(),
		"Prepare's session must carry both signs")
}

func TestRemoteClientNamesItsProfileAtAdmission(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	for _, profile := range []string{"pool-a", ""} {
		a := startFakeRemoteAgentOn(
			t, fakePlainTCP, testCert{}, skeyData, vkey, opCert,
		)
		c, err := NewRemoteClient(RemoteConfig{
			Address:     a.addr,
			Plaintext:   true,
			Profile:     profile,
			KESVKey:     vkey,
			OpCert:      opCert,
			SignTimeout: 2 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		require.NoError(t, c.Prepare())
		// No profile sends none, so a single-profile agent admits the
		// session as before.
		require.Equal(t, []string{profile}, a.admittedProfiles())
	}
}

func TestRemoteClientSelectsTheAgentProfileByKESKey(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	require.NoError(t, c.Prepare())
	require.Equal(t, [][]byte{vkey}, a.admittedKESVKeys())

	// An agent that cannot select a profile for that key says so in the
	// response, and the node reports it as an admission failure.
	b := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	b.admitFix = func(r *attestationResponse) {
		*r = attestationResponse{
			Type:     "attestation_response",
			Protocol: AttestedProtocolID,
			Nonce:    r.Nonce,
			Provider: r.Provider,
			Error:    "kesagent: no profile serves the requested KES key",
		}
	}
	d := newTestRemoteClient(t, b, client, vkey, opCert, b.server.spki)
	err := d.Prepare()
	require.ErrorIs(t, err, ErrRemoteAdmission)
	require.ErrorContains(t, err, "no profile serves the requested KES key")
	require.Zero(t, b.signs.Load())
}

// An agent that selects its profile by the request's KES vkey, as bursa's
// does, refuses a node that still holds the pre-rotation key. The node must
// then ask again without the key so the agent offers its rotated opcert.
func TestRemoteClientOffersRotatedOpCertToKeySelectingAgent(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	local, err := bursa.DecodeOpCert(opCert)
	require.NoError(t, err)
	newVKey := bytes.Repeat([]byte{7}, ed25519.PublicKeySize)
	newer, err := cbor.Encode([]any{
		[]any{newVKey, local.IssueNumber + 1, local.KESPeriod, local.ColdSig},
		local.ColdVKey,
	})
	require.NoError(t, err)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	a.admitFix = func(r *attestationResponse) {
		sent := a.admittedKESVKeys()
		if k := sent[len(sent)-1]; len(k) != 0 && !bytes.Equal(k, newVKey) {
			*r = attestationResponse{
				Type:     "attestation_response",
				Protocol: AttestedProtocolID,
				Nonce:    r.Nonce,
				Provider: r.Provider,
				Error:    "kesagent: client role not permitted",
			}
			return
		}
		r.KESVKey = newVKey
		r.OpCert = newer
	}
	certFile, keyFile := client.writePEM(t)
	offers := make(chan []byte, 2)
	c, err := NewRemoteClient(RemoteConfig{
		Address:          a.addr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: a.server.spki,
		KESVKey:          vkey,
		OpCert:           opCert,
		OnNewerOpCert:    func(b []byte) { offers <- b },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.ErrorIs(t, c.Prepare(), ErrRemoteAdmission)
	select {
	case got := <-offers:
		require.Equal(t, newer, got)
	case <-time.After(5 * time.Second):
		t.Fatal("rotated opcert was never offered")
	}
	// The key-selected request came first, the retry carried no key.
	got := a.admittedKESVKeys()
	require.Len(t, got, 2)
	require.Equal(t, vkey, got[0])
	require.Empty(t, got[1])
}

// An agent serving several profiles selects one by the request's KES vkey or
// by name, as bursa's does, and refuses a request carrying neither. After a
// rotation the node's key selects nothing, so only the profile name still
// identifies its pool: with Profile set the retry is answered with the
// rotated opcert, and with it unset the node reports that Profile is needed.
func TestRemoteClientRotationOnMultiProfileAgent(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	local, err := bursa.DecodeOpCert(opCert)
	require.NoError(t, err)
	newVKey := bytes.Repeat([]byte{7}, ed25519.PublicKeySize)
	newer, err := cbor.Encode([]any{
		[]any{newVKey, local.IssueNumber + 1, local.KESPeriod, local.ColdSig},
		local.ColdVKey,
	})
	require.NoError(t, err)
	for _, profile := range []string{"pool-a", ""} {
		a := startFakeRemoteAgentOn(
			t, fakePlainTCP, testCert{}, skeyData, vkey, opCert,
		)
		a.admitFix = func(r *attestationResponse) {
			sent := a.admittedKESVKeys()
			names := a.admittedProfiles()
			key, name := sent[len(sent)-1], names[len(names)-1]
			refuse := ""
			switch {
			case len(key) != 0 && !bytes.Equal(key, newVKey):
				refuse = "kesagent: unknown profile: no active key matches"
			case len(key) == 0 && name == "":
				refuse = "kesagent: request does not select a profile"
			case len(key) == 0 && name != "pool-a":
				refuse = "kesagent: unknown profile"
			}
			if refuse != "" {
				*r = attestationResponse{
					Type:     "attestation_response",
					Protocol: AttestedProtocolID,
					Nonce:    r.Nonce,
					Provider: r.Provider,
					Error:    refuse,
				}
				return
			}
			r.KESVKey = newVKey
			r.OpCert = newer
		}
		offers := make(chan []byte, 2)
		c, err := NewRemoteClient(RemoteConfig{
			Address:       a.addr,
			Plaintext:     true,
			Profile:       profile,
			KESVKey:       vkey,
			OpCert:        opCert,
			SignTimeout:   2 * time.Second,
			OnNewerOpCert: func(b []byte) { offers <- b },
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		err = c.Prepare()
		require.ErrorIs(t, err, ErrRemoteAdmission)
		require.Equal(t, []string{profile, profile}, a.admittedProfiles())
		if profile == "" {
			require.ErrorIs(t, err, ErrRemoteProfileUnset)
			require.Empty(t, offers)
			continue
		}
		require.NotErrorIs(t, err, ErrRemoteProfileUnset)
		select {
		case got := <-offers:
			require.Equal(t, newer, got)
		case <-time.After(5 * time.Second):
			t.Fatal("rotated opcert was never offered")
		}
	}
}

// A retry without the KES vkey that fails on its own keeps the refusal that
// caused it: the error still reports the agent's reason and ErrRemoteAdmission.
func TestRemoteClientAdmissionRetryKeepsTheRefusal(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	a.admitFix = func(r *attestationResponse) {
		*r = attestationResponse{
			Type:     "attestation_response",
			Protocol: AttestedProtocolID,
			Nonce:    r.Nonce,
			Provider: r.Provider,
			Error:    "kesagent: no profile serves the requested KES key",
		}
	}
	a.dropAdmission = func(req attestationRequest) bool {
		return len(req.KESVKey) == 0
	}
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	err := c.Prepare()
	require.ErrorIs(t, err, ErrRemoteAdmission)
	require.ErrorContains(t, err, "no profile serves the requested KES key")
	require.ErrorContains(t, err, "read attestation response")
	got := a.admittedKESVKeys()
	require.Len(t, got, 2)
	require.Equal(t, vkey, got[0])
	require.Empty(t, got[1])
}

func TestRemoteClientRefusesWrongOrMissingPin(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)

	other := newTestCert(t, "impostor")
	c := newTestRemoteClient(t, a, client, vkey, opCert, other.spki)
	err := c.Prepare()
	require.ErrorIs(t, err, ErrServerPinMismatch)
	_, err = c.Sign(0, []byte("header"))
	require.Error(t, err)
	require.Zero(t, a.signs.Load())

	// Without a pin the agent's self-signed certificate is verified against
	// the system roots, which do not hold it. The reason differs by platform:
	// Go's verifier reports an unknown authority, while the macOS verifier
	// rejects the Ed25519 key first. Both fail certificate verification.
	certFile, keyFile := client.writePEM(t)
	unpinned, err := NewRemoteClient(RemoteConfig{
		Address:        a.addr,
		ClientCertFile: certFile,
		ClientKeyFile:  keyFile,
		KESVKey:        vkey,
		OpCert:         opCert,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = unpinned.Close() })
	var verifyErr *tls.CertificateVerificationError
	require.ErrorAs(t, unpinned.Prepare(), &verifyErr)
	require.Zero(t, a.signs.Load())
}

// TestRemoteClientTransportModes signs through each transport: a pinned
// server key with and without a client certificate, x509 verification
// without a pin, and plain TCP. Every
// mode runs the same admission and verifies every signature against the
// local operational certificate.
func TestRemoteClientTransportModes(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	for _, tc := range []struct {
		name       string
		transport  fakeTransport
		clientCert bool
		pinned     bool
		trustAgent bool
		plaintext  bool
	}{
		{
			name:       "pinned, client certificate",
			transport:  fakeMutualTLS,
			clientCert: true,
			pinned:     true,
		},
		{name: "pinned, no client certificate", transport: fakeServerTLS, pinned: true},
		{name: "verified by CA", transport: fakeServerTLS, trustAgent: true},
		{name: "plain TCP", transport: fakePlainTCP, plaintext: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := newTestCert(t, "node")
			a := startFakeRemoteAgentOn(
				t, tc.transport, client, skeyData, vkey, opCert,
			)
			cfg := RemoteConfig{
				Address:     a.addr,
				Plaintext:   tc.plaintext,
				KESVKey:     vkey,
				OpCert:      opCert,
				SignTimeout: 2 * time.Second,
			}
			if tc.pinned {
				cfg.ServerSPKISHA256 = a.server.spki
			}
			if tc.clientCert {
				cfg.ClientCertFile, cfg.ClientKeyFile = client.writePEM(t)
			}
			c, err := NewRemoteClient(cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			if tc.trustAgent {
				// Stands in for a CA in the system roots: the agent's
				// self-signed certificate is its own authority.
				roots := x509.NewCertPool()
				roots.AddCert(a.server.x509)
				c.tlsConfig.RootCAs = roots
			}
			require.NoError(t, c.Prepare())
			sig, err := c.Sign(0, []byte("header"))
			require.NoError(t, err)
			require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
			require.Equal(t, int32(1), a.signs.Load())
		})
	}
}

// TestRemoteClientRefusesConflictingTransportOptions checks the only refused
// combinations: options that need TLS on a plain TCP link, and half a client
// certificate.
func TestRemoteClientRefusesConflictingTransportOptions(t *testing.T) {
	t.Parallel()
	_, vkey, opCert := testKESMaterial(t)
	certFile, keyFile := newTestCert(t, "node").writePEM(t)
	pin := newTestCert(t, "agent").spki
	for _, tc := range []struct {
		name string
		cfg  RemoteConfig
		want string
	}{
		{
			"plain TCP with a pin",
			RemoteConfig{Plaintext: true, ServerSPKISHA256: pin},
			"plain TCP",
		},
		{
			"plain TCP with a client certificate",
			RemoteConfig{
				Plaintext:      true,
				ClientCertFile: certFile,
				ClientKeyFile:  keyFile,
			},
			"plain TCP",
		},
		{
			"certificate without key",
			RemoteConfig{ServerSPKISHA256: pin, ClientCertFile: certFile},
			"set together",
		},
		{
			"plain TCP with a server CA",
			RemoteConfig{Plaintext: true, ServerCAFile: certFile},
			"plain TCP",
		},
		{
			"server CA that does not load",
			RemoteConfig{ServerCAFile: keyFile},
			"load server CA",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.cfg
			cfg.Address = "127.0.0.1:1"
			cfg.KESVKey = vkey
			cfg.OpCert = opCert
			_, err := NewRemoteClient(cfg)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestRemoteClientAdmissionChecks(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	for _, tc := range []struct {
		name string
		fix  func(*attestationResponse)
	}{
		{"wrong nonce", func(r *attestationResponse) { r.Nonce = make([]byte, 32) }},
		{"other provider", func(r *attestationResponse) { r.Provider = "nitro" }},
		{"pre-rename provider", func(r *attestationResponse) { r.Provider = "mtls" }},
		{"evidence present", func(r *attestationResponse) { r.Attestation = []byte{1} }},
		{"other opcert", func(r *attestationResponse) {
			r.OpCert = append(append([]byte(nil), opCert...), 0)
		}},
		{"other KES key", func(r *attestationResponse) { r.KESVKey = make([]byte, 32) }},
		{"agent error", func(r *attestationResponse) { r.Error = "attestation failed" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := newTestCert(t, "node")
			a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
			a.admitFix = tc.fix
			c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
			require.ErrorIs(t, c.Prepare(), ErrRemoteAdmission)
			require.Zero(t, a.signs.Load())
		})
	}
}

// A reply lost with its session is answered by resending the identical body
// on a new session: the agent may already have recorded the slot, and only
// the same body is signed again for it.
func TestRemoteClientResendsTheIdenticalBodyAfterALostReply(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	a.dropRequests.Store(1)
	sig, err := c.Sign(0, []byte("header"))
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
	require.Equal(t, int32(2), a.accepts.Load(),
		"the resend must run on a newly admitted session")
	require.Equal(t,
		[][]byte{[]byte("header"), []byte("header")}, a.received(),
		"the resend must carry the identical body")
}

// A session that never answers is resent to once, then the failure is
// returned; the next sign opens a new session.
func TestRemoteClientStopsResendingAfterOneLostReply(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	a.dropAfterRequest.Store(true)
	_, err := c.Sign(0, []byte("header"))
	require.Error(t, err)
	require.Len(t, a.received(), 2)

	a.dropAfterRequest.Store(false)
	_, err = c.Sign(0, []byte("next-header"))
	require.NoError(t, err)
}

// A refusal for a slot the agent already signed, an older slot, a period the
// key has passed, or a request the agent can never sign is final: it is
// returned with the agent's reason, never resent, and the session is kept.
func TestRemoteClientDoesNotResendAFinalRefusal(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	for _, refusal := range []string{
		"kesagent: a different header was already signed for this slot",
		"kesagent: header slot below the last signed slot refused",
		"kesagent: requested KES period is in the past for the active key: requested 4, key at 5",
		"kesagent: KES period rollback refused (period below monotonic floor)",
		"kesagent: active KES key has exhausted its evolutions: cannot reach period 70 (key ends at 69)",
		"kesagent: sign request is not a matching Praos header body: issuer key is not this pool's cold key",
	} {
		t.Run(refusal, func(t *testing.T) {
			t.Parallel()
			client := newTestCert(t, "node")
			a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
			c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
			require.NoError(t, c.Prepare())
			a.refusal = refusal
			a.refuseRequests.Store(1)
			_, err := c.Sign(0, []byte("header"))
			require.ErrorContains(t, err, refusal)
			require.Len(t, a.received(), 1, "a final refusal must not be resent")
			require.Equal(t, int32(1), a.accepts.Load())
		})
	}
}

func TestRemoteClientSharedSignerAlreadySignedIsNotASignFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		shared           bool
		refusal          string
		wantSharedMarker bool
		wantFailures     float64
	}{
		{
			name:             "shared signer already signed",
			shared:           true,
			refusal:          "kesagent: a different header was already signed for this slot",
			wantSharedMarker: true,
		},
		{
			name:             "unshared signer already signed",
			refusal:          "kesagent: a different header was already signed for this slot",
			wantSharedMarker: true,
			wantFailures:     1,
		},
		{
			name:         "shared signer other refusal",
			shared:       true,
			refusal:      "kesagent: header slot below the last signed slot refused",
			wantFailures: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			skeyData, vkey, opCert := testKESMaterial(t)
			cert := newTestCert(t, "node")
			agent := startFakeRemoteAgent(t, cert, skeyData, vkey, opCert)
			certFile, keyFile := cert.writePEM(t)
			metrics := NewMetrics(prometheus.NewRegistry())
			client, err := NewRemoteClient(RemoteConfig{
				Address:          agent.addr,
				ClientCertFile:   certFile,
				ClientKeyFile:    keyFile,
				ServerSPKISHA256: agent.server.spki,
				KESVKey:          vkey,
				OpCert:           opCert,
				SignTimeout:      2 * time.Second,
				SharedSigner:     tc.shared,
				Metrics:          metrics,
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			agent.refusal = tc.refusal
			agent.refuseRequests.Store(1)

			_, err = client.Sign(0, []byte("header"))
			require.ErrorIs(t, err, ErrAgentRefused)
			require.Equal(t, tc.wantSharedMarker,
				isSharedKESSlotAlreadySigned(err))
			require.Equal(t, tc.wantFailures,
				promtestutil.ToFloat64(metrics.signFailures))
		})
	}
}

// Any other agent error, such as a slot store that is briefly unavailable,
// is answered by resending the identical body on the same session.
func TestRemoteClientResendsAfterANonRefusalError(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	a.refusal = "kesagent: record signed slot: connection refused"
	a.refuseRequests.Store(1)
	sig, err := c.Sign(0, []byte("header"))
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
	require.Equal(t,
		[][]byte{[]byte("header"), []byte("header")}, a.received())
	require.Equal(t, int32(1), a.accepts.Load(),
		"a well-formed agent error keeps the session")
}

func TestRemoteClientDropsSessionOnMalformedRefusal(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	a.malformedRefusal.Store(true)
	_, err := c.Sign(0, []byte("header"))
	require.Error(t, err)

	a.malformedRefusal.Store(false)
	_, err = c.Sign(0, []byte("next-header"))
	require.NoError(t, err)
	require.Equal(t, int32(2), a.accepts.Load(),
		"an error on a malformed frame must not keep the session")
}

func TestRemoteClientReportsConnectedSession(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	certFile, keyFile := client.writePEM(t)
	metrics := NewMetrics(prometheus.NewRegistry())
	c, err := NewRemoteClient(RemoteConfig{
		Address:          a.addr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: a.server.spki,
		KESVKey:          vkey,
		OpCert:           opCert,
		SignTimeout:      2 * time.Second,
		Metrics:          metrics,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.InDelta(t, 0, promtestutil.ToFloat64(metrics.connected), 0)
	require.NoError(t, c.Prepare())
	require.InDelta(t, 1, promtestutil.ToFloat64(metrics.connected), 0)
	require.NoError(t, c.Close())
	require.InDelta(t, 0, promtestutil.ToFloat64(metrics.connected), 0)
}

func TestRemoteClientRedialsAStaleSession(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	certFile, keyFile := client.writePEM(t)
	c, err := NewRemoteClient(RemoteConfig{
		Address:          a.addr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: a.server.spki,
		KESVKey:          vkey,
		OpCert:           opCert,
		SignTimeout:      2 * time.Second,
		SessionFreshFor:  time.Nanosecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.NoError(t, c.Prepare())
	_, err = c.Sign(0, []byte("header"))
	require.NoError(t, err)
	require.Equal(t, int32(2), a.accepts.Load(),
		"a session past SessionFreshFor must be replaced before signing")
}

// silentAgent accepts TCP connections and never speaks TLS, so a dial hangs
// until the returned stop closes its connections.
func silentAgent(t *testing.T) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		var conns []net.Conn
		defer func() {
			for _, c := range conns {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, c)
		}
	}()
	return ln.Addr().String(), func() { _ = ln.Close() }
}

// A Prepare stuck dialing must not hold a sign past its own SignTimeout, nor
// block a readiness check or Close.
func TestRemoteClientHungPrepareDoesNotStallSignOrChecks(t *testing.T) {
	t.Parallel()
	_, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	certFile, keyFile := client.writePEM(t)
	agentAddr, stopAgent := silentAgent(t)
	c, err := NewRemoteClient(RemoteConfig{
		Address:          agentAddr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: client.spki,
		KESVKey:          vkey,
		OpCert:           opCert,
		HelloTimeout:     time.Minute,
		SignTimeout:      300 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	// Registered after Close, so it runs first. Stopping the agent closes the
	// connection the pending Prepare is dialing, which ends that Prepare and
	// releases its hold on the session; Close does not wait for it, so
	// without this a failing run would leave the Prepare dialing until
	// HelloTimeout.
	t.Cleanup(stopAgent)

	prepared := make(chan error, 1)
	go func() { prepared <- c.Prepare() }()
	require.Eventually(t, func() bool { return len(c.turn) == 1 },
		2*time.Second, 5*time.Millisecond, "Prepare never started dialing")

	// Each call below must return while the Prepare is still dialing: the
	// agent never answers, so the Prepare ends only once stopAgent closes the
	// connection.
	signErr := make(chan error, 1)
	go func() {
		_, err := c.Sign(0, []byte("header"))
		signErr <- err
	}()
	require.Error(t, testutil.RequireReceive(t, signErr, 5*time.Second,
		"Sign must give up within its SignTimeout while Prepare dials"))
	require.Empty(t, prepared, "Prepare must still be dialing")

	checked := make(chan struct{})
	go func() {
		_ = c.CheckReady()
		close(checked)
	}()
	testutil.RequireReceive(t, checked, 5*time.Second,
		"CheckReady must not wait on a dial")
	require.Empty(t, prepared, "Prepare must still be dialing")

	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	require.NoError(t, testutil.RequireReceive(t, closed, 5*time.Second,
		"Close must not wait on a dial"))
	stopAgent()
	require.Error(t, testutil.RequireReceive(t, prepared, 5*time.Second,
		"Prepare did not return"))
}

// After a failed dial the backoff stops Prepare, but a sign at a leader slot
// still dials.
func TestRemoteClientSignDialsThroughTheBackoff(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	other := newTestCert(t, "impostor")
	certFile, keyFile := client.writePEM(t)
	metrics := NewMetrics(prometheus.NewRegistry())
	c, err := NewRemoteClient(RemoteConfig{
		Address:          a.addr,
		ClientCertFile:   certFile,
		ClientKeyFile:    keyFile,
		ServerSPKISHA256: a.server.spki,
		KESVKey:          vkey,
		OpCert:           opCert,
		SignTimeout:      2 * time.Second,
		Metrics:          metrics,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	// Fail one dial to arm the backoff: a wrong pin, then the right one.
	c.pin, _ = parseSPKIPin(other.spki)
	require.ErrorIs(t, c.Prepare(), ErrServerPinMismatch)
	require.InDelta(t, 1, promtestutil.ToFloat64(metrics.reconnectFailures), 0,
		"a failed dial counts as a reconnect failure")
	c.pin, _ = parseSPKIPin(a.server.spki)
	require.ErrorContains(t, c.Prepare(), "backoff active")
	require.InDelta(t, 1, promtestutil.ToFloat64(metrics.reconnectFailures), 0,
		"a refusal inside the backoff is not a dial")
	require.Error(t, c.CheckReady(), "CheckReady reports the last failure")

	_, err = c.Sign(0, []byte("header"))
	require.NoError(t, err)
	require.NoError(t, c.CheckReady())
}

// opCertVariant re-encodes the test certificate with another issue number,
// KES period or cold key. The cold signature is left as it was: the client
// only recognises a candidate here, and the node validates it fully.
func opCertVariant(
	t *testing.T,
	opCert []byte,
	issue, period uint64,
	coldVKey []byte,
) []byte {
	t.Helper()
	dec, err := bursa.DecodeOpCert(opCert)
	require.NoError(t, err)
	if coldVKey == nil {
		coldVKey = dec.ColdVKey
	}
	out, err := cbor.Encode([]any{
		[]any{dec.KESVKey, issue, period, dec.ColdSig},
		coldVKey,
	})
	require.NoError(t, err)
	return out
}

func TestRemoteClientOffersANewerOpCertForTheSamePool(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	local, err := bursa.DecodeOpCert(opCert)
	require.NoError(t, err)
	otherCold := make([]byte, 32)
	otherCold[0] = 1
	newer := opCertVariant(t, opCert, local.IssueNumber+1, local.KESPeriod, nil)
	for _, tc := range []struct {
		name    string
		agent   []byte
		offered bool
	}{
		{"higher counter, same pool", newer, true},
		{
			"same counter, other bytes",
			opCertVariant(t, opCert, local.IssueNumber, local.KESPeriod+1, nil),
			false,
		},
		{
			"higher counter, other pool",
			opCertVariant(
				t, opCert, local.IssueNumber+1, local.KESPeriod, otherCold,
			),
			false,
		},
		{"not a certificate", []byte{0x01, 0x02}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := newTestCert(t, "node")
			a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
			a.admitFix = func(r *attestationResponse) { r.OpCert = tc.agent }
			certFile, keyFile := client.writePEM(t)
			offers := make(chan []byte, 1)
			c, err := NewRemoteClient(RemoteConfig{
				Address:          a.addr,
				ClientCertFile:   certFile,
				ClientKeyFile:    keyFile,
				ServerSPKISHA256: a.server.spki,
				KESVKey:          vkey,
				OpCert:           opCert,
				OnNewerOpCert:    func(b []byte) { offers <- b },
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })

			// The session is refused either way: signatures are verified
			// against the local certificate until the node reloads.
			require.ErrorIs(t, c.Prepare(), ErrRemoteAdmission)
			if tc.offered {
				require.Equal(t, tc.agent, testutil.RequireReceive(
					t, offers, time.Second, "newer certificate offered",
				))
				return
			}
			// The offer is made synchronously within admission, so Prepare
			// returning means it has been made or never will be.
			require.Empty(t, offers,
				"a mismatch that cannot be a rotation is not offered")
		})
	}
}

// A refusal saying the header carries another operational certificate than
// the agent has installed means the agents key was rotated after admission.

// A refusal saying the header carries another operational certificate than
// the agent has installed means the agent's key was rotated after admission.
// The session is dropped, so the next Prepare re-admits and offers the
// agent's newer certificate instead of reusing a session that can no longer
// sign.
func TestRemoteClientDropsSessionOnAnOpCertMismatchRefusal(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	local, err := bursa.DecodeOpCert(opCert)
	require.NoError(t, err)
	newer := opCertVariant(t, opCert, local.IssueNumber+1, local.KESPeriod, nil)
	for _, refusal := range []string{
		"kesagent: sign request is not a matching Praos header body: operational certificate names a different KES key",
		"kesagent: sign request is not a matching Praos header body: operational certificate counter/period do not match the installed one",
		"kesagent: sign request is not a matching Praos header body: operational certificate cold signature is not the installed one",
	} {
		t.Run(refusal, func(t *testing.T) {
			t.Parallel()
			client := newTestCert(t, "node")
			a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
			var rotated atomic.Bool
			a.admitFix = func(r *attestationResponse) {
				if rotated.Load() {
					r.OpCert = newer
				}
			}
			certFile, keyFile := client.writePEM(t)
			offers := make(chan []byte, 1)
			c, err := NewRemoteClient(RemoteConfig{
				Address:          a.addr,
				ClientCertFile:   certFile,
				ClientKeyFile:    keyFile,
				ServerSPKISHA256: a.server.spki,
				KESVKey:          vkey,
				OpCert:           opCert,
				SignTimeout:      2 * time.Second,
				OnNewerOpCert:    func(b []byte) { offers <- b },
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })

			require.NoError(t, c.Prepare())
			rotated.Store(true)
			a.refusal = refusal
			a.refuseRequests.Store(1)
			_, err = c.Sign(0, []byte("header"))
			require.ErrorContains(t, err, refusal)
			require.Len(t, a.received(), 1, "a final refusal must not be resent")

			require.ErrorIs(t, c.Prepare(), ErrRemoteAdmission)
			require.Equal(t, int32(2), a.accepts.Load(),
				"an operational certificate mismatch must not keep the session")
			require.Equal(t, newer, testutil.RequireReceive(
				t, offers, time.Second, "newer certificate offered",
			))
		})
	}
}

func TestRemoteClientPrepareReplacesASessionThatGoesStaleBeforeTheSlot(
	t *testing.T,
) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	// A readiness probe opened a session that has been idle for 5s: fresh
	// now (SessionFreshFor is 8s) but stale by the leader slot.
	require.NoError(t, c.Prepare())
	require.Equal(t, int32(1), a.accepts.Load())
	age := func(d time.Duration) {
		c.mu.Lock()
		c.lastUsed = c.lastUsed.Add(-d)
		c.mu.Unlock()
	}
	age(5 * time.Second)

	require.NoError(t, c.Prepare())
	prepared := a.accepts.Load()
	require.Equal(t, int32(2), prepared,
		"Prepare must replace a session that goes stale before the slot")
	// The leader slot's sign comes about 3.5s after the prepare.
	age(3500 * time.Millisecond)
	sig, err := c.Sign(0, []byte("header"))
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
	require.Equal(t, prepared, a.accepts.Load(),
		"Sign must reuse the session Prepare admitted, not dial a new one")
}

func TestRemoteClientPrepareKeepsASessionThatStaysFreshThroughTheSlot(
	t *testing.T,
) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	c.lastUsed = c.lastUsed.Add(-time.Second)
	c.mu.Unlock()
	require.NoError(t, c.Prepare())
	require.Equal(t, int32(1), a.accepts.Load(),
		"a session fresh through the slot needs no new admission")
}

func TestRemoteClientPrepareKeepsAFreshSessionWhenTheReplacementFails(
	t *testing.T,
) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()
	// Point the dial at a closed port so the replacement fails.
	c.cfg.Address = "127.0.0.1:1"

	require.Error(t, c.Prepare())
	c.mu.Lock()
	kept := c.conn != nil
	c.mu.Unlock()
	require.True(t, kept,
		"a failed replacement must not drop a session that is still fresh")
}

func TestRemoteClientPrepareClosesTheSessionItReplaces(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	old := c.conn
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	require.NoError(t, c.Prepare())
	require.Equal(t, int32(2), a.accepts.Load())
	c.mu.Lock()
	replaced := c.conn != old
	c.mu.Unlock()
	require.True(t, replaced)
	require.ErrorIs(t, old.SetDeadline(time.Time{}), net.ErrClosed,
		"the replaced session must be closed once its successor is admitted")
}

// slowSecondAdmission makes the agent hold every admission after the first
// until the returned release is called, and reports when one is held.
func slowSecondAdmission(
	t *testing.T,
	a *fakeRemoteAgent,
) (held <-chan struct{}, release func()) {
	t.Helper()
	heldCh := make(chan struct{}, 1)
	gate := make(chan struct{})
	var once sync.Once
	rel := func() { once.Do(func() { close(gate) }) }
	a.admitFix = func(*attestationResponse) {
		if a.accepts.Load() < 2 {
			return
		}
		select {
		case heldCh <- struct{}{}:
		default:
		}
		<-gate
	}
	return heldCh, rel
}

// A slow replacement admission must not keep Sign off a retained session that
// is still fresh at the leader slot.
func TestRemoteClientSignUsesTheRetainedSessionDuringReplacement(
	t *testing.T,
) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	held, release := slowSecondAdmission(t, a)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	// Release before the client's Close cleanup, so a failing run ends.
	t.Cleanup(release)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	old := c.conn
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	prepared := make(chan error, 1)
	go func() { prepared <- c.Prepare() }()
	testutil.RequireReceive(t, held, 5*time.Second,
		"replacement admission never started")

	sig, err := c.Sign(0, []byte("header"))
	require.NoError(t, err,
		"Sign must use the retained fresh session while a replacement is admitted")
	require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
	require.Equal(t, int32(2), a.accepts.Load(),
		"Sign must not dial while a replacement is being admitted")

	release()
	require.NoError(t, testutil.RequireReceive(
		t, prepared, 5*time.Second, "Prepare returned"))
	c.mu.Lock()
	replaced := c.conn != old
	c.mu.Unlock()
	require.True(t, replaced)
	require.ErrorIs(t, old.SetDeadline(time.Time{}), net.ErrClosed,
		"the replaced session must be closed once its successor is admitted")
}

// The swap waits for a Sign using the retained session: that session is not
// closed under it, even when the replacement is admitted first.
func TestRemoteClientReplacementWaitsForASignInFlight(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	held, releaseAdmission := slowSecondAdmission(t, a)
	signing := make(chan struct{}, 1)
	signGate := make(chan struct{})
	var once sync.Once
	releaseSign := func() { once.Do(func() { close(signGate) }) }
	a.beforeSign = func() {
		select {
		case signing <- struct{}{}:
		default:
		}
		<-signGate
	}
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	swapWaiting := make(chan struct{}, 1)
	c.swapWaiting = func() { swapWaiting <- struct{}{} }
	t.Cleanup(releaseAdmission)
	t.Cleanup(releaseSign)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	old := c.conn
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	prepared := make(chan error, 1)
	go func() { prepared <- c.Prepare() }()
	testutil.RequireReceive(t, held, 5*time.Second,
		"replacement admission never started")
	signed := make(chan error, 1)
	go func() {
		_, err := c.Sign(0, []byte("header"))
		signed <- err
	}()
	testutil.RequireReceive(t, signing, 5*time.Second,
		"agent never read the sign request")

	releaseAdmission()
	// The replacement is admitted and has found the turn busy: it is now
	// blocked behind the sign, so the swap cannot have happened.
	testutil.RequireReceive(t, swapWaiting, 5*time.Second,
		"the replacement never waited for the sign in flight")
	c.mu.Lock()
	same := c.conn == old
	c.mu.Unlock()
	require.True(t, same, "the session must stay while a sign uses it")
	require.NoError(t, old.SetDeadline(time.Time{}),
		"the session must stay open while a sign uses it")

	releaseSign()
	require.NoError(t, testutil.RequireReceive(
		t, signed, 5*time.Second, "Sign returned"))
	require.NoError(t, testutil.RequireReceive(
		t, prepared, 5*time.Second, "Prepare returned"))
	c.mu.Lock()
	replaced := c.conn != old
	c.mu.Unlock()
	require.True(t, replaced)
	require.ErrorIs(t, old.SetDeadline(time.Time{}), net.ErrClosed)
}

// failingSecondAdmission is slowSecondAdmission, except that every admission
// after the first is refused once released.
func failingSecondAdmission(
	t *testing.T,
	a *fakeRemoteAgent,
) (held <-chan struct{}, release func()) {
	t.Helper()
	held, release = slowSecondAdmission(t, a)
	slow := a.admitFix
	a.admitFix = func(r *attestationResponse) {
		slow(r)
		if a.accepts.Load() >= 2 {
			r.Error = "admission refused"
		}
	}
	return held, release
}

// gateSigns makes the agent hold every sign request until the returned
// release is called, and reports when one is held.
func gateSigns(a *fakeRemoteAgent) (signing <-chan struct{}, release func()) {
	signingCh := make(chan struct{}, 1)
	gate := make(chan struct{})
	var once sync.Once
	a.beforeSign = func() {
		select {
		case signingCh <- struct{}{}:
		default:
		}
		<-gate
	}
	return signingCh, func() { once.Do(func() { close(gate) }) }
}

// A Prepare that finds a replacement in flight reports that replacement's
// outcome: the retained session does not stay fresh through the slot, so it
// is not a success to report.
func TestRemoteClientPrepareWaitsForAReplacementInFlight(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	held, release := failingSecondAdmission(t, a)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	awaiting := make(chan struct{}, 1)
	c.awaitingReplacement = func() { awaiting <- struct{}{} }
	t.Cleanup(release)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	first := make(chan error, 1)
	go func() { first <- c.Prepare() }()
	testutil.RequireReceive(t, held, 5*time.Second,
		"replacement admission never started")
	second := make(chan error, 1)
	go func() { second <- c.Prepare() }()
	testutil.RequireReceive(t, awaiting, 5*time.Second,
		"the second Prepare never waited for the replacement in flight")
	// The replacement is held, so its outcome does not exist yet.
	require.Empty(t, second, "a Prepare must wait for the replacement in flight")

	release()
	firstErr := testutil.RequireReceive(
		t, first, 5*time.Second, "first Prepare returned")
	require.ErrorIs(t, firstErr, ErrRemoteAdmission)
	require.Equal(t, firstErr, testutil.RequireReceive(
		t, second, 5*time.Second, "second Prepare returned"),
		"the waiting Prepare must report the replacement's own outcome")
	// The replacement's refusal is retried once without the KES vkey, so it
	// is two admissions after the first; the waiter adds none.
	require.Equal(t, int32(3), a.accepts.Load(),
		"the waiting Prepare must not admit a session of its own")
}

// A failed replacement is recorded when the admission fails, not once a sign
// using the retained session lets go of it.
func TestRemoteClientFailedReplacementDoesNotWaitForASign(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	held, releaseAdmission := failingSecondAdmission(t, a)
	signing, releaseSign := gateSigns(a)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	t.Cleanup(releaseAdmission)
	t.Cleanup(releaseSign)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	prepared := make(chan error, 1)
	go func() { prepared <- c.Prepare() }()
	testutil.RequireReceive(t, held, 5*time.Second,
		"replacement admission never started")
	signed := make(chan error, 1)
	go func() {
		_, err := c.Sign(0, []byte("header"))
		signed <- err
	}()
	testutil.RequireReceive(t, signing, 5*time.Second,
		"agent never read the sign request")

	releaseAdmission()
	require.ErrorIs(t, testutil.RequireReceive(t, prepared, time.Second,
		"Prepare must report the failure while the sign holds the session"),
		ErrRemoteAdmission)
	c.mu.Lock()
	backoff := !c.nextDialAfter.IsZero()
	kept := c.conn != nil
	c.mu.Unlock()
	require.True(t, backoff, "the failed replacement must start the backoff")
	require.True(t, kept, "the failed replacement must keep the session")

	releaseSign()
	require.NoError(t, testutil.RequireReceive(
		t, signed, 5*time.Second, "Sign returned"))
}

// The successor's freshness counts from its admission, as the agent's idle
// bound does, not from a swap that waited behind a sign.
func TestRemoteClientReplacementKeepsItsAdmissionTime(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	client := newTestCert(t, "node")
	a := startFakeRemoteAgent(t, client, skeyData, vkey, opCert)
	held, releaseAdmission := slowSecondAdmission(t, a)
	signing, releaseSign := gateSigns(a)
	c := newTestRemoteClient(t, a, client, vkey, opCert, a.server.spki)
	// The clock moves an hour on once the swap starts waiting for the sign.
	// The replacement reads it and waits in one goroutine, so a reading at
	// admission sees admittedAt and a reading taken at the swap does not.
	admittedAt := time.Now().Add(time.Hour)
	var waited atomic.Bool
	c.admitClock = func() time.Time {
		if waited.Load() {
			return admittedAt.Add(time.Hour)
		}
		return admittedAt
	}
	swapWaiting := make(chan struct{}, 1)
	c.swapWaiting = func() {
		waited.Store(true)
		swapWaiting <- struct{}{}
	}
	t.Cleanup(releaseAdmission)
	t.Cleanup(releaseSign)

	require.NoError(t, c.Prepare())
	c.mu.Lock()
	old := c.conn
	c.lastUsed = c.lastUsed.Add(-5 * time.Second)
	c.mu.Unlock()

	prepared := make(chan error, 1)
	go func() { prepared <- c.Prepare() }()
	testutil.RequireReceive(t, held, 5*time.Second,
		"replacement admission never started")
	signed := make(chan error, 1)
	go func() {
		_, err := c.Sign(0, []byte("header"))
		signed <- err
	}()
	testutil.RequireReceive(t, signing, 5*time.Second,
		"agent never read the sign request")

	releaseAdmission()
	// The admission completes while the sign holds the session, so the swap
	// waits for the sign.
	testutil.RequireReceive(t, swapWaiting, 5*time.Second,
		"the replacement never waited for the sign in flight")
	releaseSign()
	require.NoError(t, testutil.RequireReceive(
		t, signed, 5*time.Second, "Sign returned"))
	require.NoError(t, testutil.RequireReceive(
		t, prepared, 5*time.Second, "Prepare returned"))
	c.mu.Lock()
	replaced := c.conn != old
	lastUsed := c.lastUsed
	c.mu.Unlock()
	require.True(t, replaced)
	require.Equal(t, admittedAt, lastUsed,
		"the successor's freshness must count from its admission")
}

// newTestCertSignedBy is a throwaway Ed25519 server certificate for
// 127.0.0.1 issued by ca.
func newTestCertSignedBy(t *testing.T, name string, ca testCert) testCert {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}, ca.x509, pub, ca.tls.PrivateKey)
	require.NoError(t, err)
	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	sum := sha256.Sum256(parsed.RawSubjectPublicKeyInfo)
	return testCert{
		tls:  tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv},
		x509: parsed,
		spki: hex.EncodeToString(sum[:]),
	}
}

func (c testCert) certPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: c.tls.Certificate[0],
	})
}

func (c testCert) keyPEM(t *testing.T) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(c.tls.PrivateKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

// replaceFile writes data over path through a rename, as a Kubernetes Secret
// volume or an atomic writer does. The next dial reads it; no wait is needed.
func replaceFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, data, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

// TestRemoteClientReloadsRotatedClientCertificateAndServerCA rotates the
// client certificate and the server CA bundle of a running client, with no
// restart: every new session reads them as they are on disk. A certificate
// that lands before its key, or a bundle that does not parse, leaves the
// previous files in use; the agent moving to a certificate from a new CA is
// accepted once the bundle holds that CA.
func TestRemoteClientReloadsRotatedClientCertificateAndServerCA(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	oldCA := newTestCert(t, "old agent CA")
	newCA := newTestCert(t, "new agent CA")
	oldServer := newTestCertSignedBy(t, "agent", oldCA)
	newServer := newTestCertSignedBy(t, "agent", newCA)
	clientA := newTestCert(t, "node-a")
	clientB := newTestCert(t, "node-b")

	// The agent requires a client certificate from either client and
	// records the one each session presented.
	var serving atomic.Pointer[tls.Certificate]
	serving.Store(&oldServer.tls)
	clients := x509.NewCertPool()
	clients.AddCert(clientA.x509)
	clients.AddCert(clientB.x509)
	var peersMu sync.Mutex
	var peers [][]byte
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return serving.Load(), nil
		},
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clients,
		VerifyConnection: func(cs tls.ConnectionState) error {
			peersMu.Lock()
			defer peersMu.Unlock()
			peers = append(peers, cs.PeerCertificates[0].Raw)
			return nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	agent := &fakeRemoteAgent{addr: ln.Addr().String()}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go agent.serve(conn, skeyData, vkey, opCert)
		}
	}()
	lastPeer := func() []byte {
		peersMu.Lock()
		defer peersMu.Unlock()
		require.NotEmpty(t, peers)
		return peers[len(peers)-1]
	}

	dir := t.TempDir()
	certFile := filepath.Join(dir, "client.crt")
	keyFile := filepath.Join(dir, "client.key")
	caFile := filepath.Join(dir, "ca.crt")
	replaceFile(t, certFile, clientA.certPEM())
	replaceFile(t, keyFile, clientA.keyPEM(t))
	replaceFile(t, caFile, oldCA.certPEM())
	c, err := NewRemoteClient(RemoteConfig{
		Address:        agent.addr,
		ClientCertFile: certFile,
		ClientKeyFile:  keyFile,
		ServerCAFile:   caFile,
		KESVKey:        vkey,
		OpCert:         opCert,
		SignTimeout:    2 * time.Second,
		// Every sign opens a new session, so each one reads the files.
		SessionFreshFor: time.Nanosecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	sign := func() error {
		sig, err := c.Sign(0, []byte("header"))
		if err == nil {
			require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header"), sig))
		}
		return err
	}

	require.NoError(t, sign())
	require.Equal(t, clientA.tls.Certificate[0], lastPeer())

	// The renewed certificate lands before its key: the pair does not match,
	// so the previous pair stays in use until the key follows.
	replaceFile(t, certFile, clientB.certPEM())
	require.NoError(t, sign())
	require.Equal(t, clientA.tls.Certificate[0], lastPeer())
	replaceFile(t, keyFile, clientB.keyPEM(t))
	require.NoError(t, sign())
	require.Equal(t, clientB.tls.Certificate[0], lastPeer())

	// The agent moves to a certificate from a new CA, which the bundle does
	// not hold yet.
	serving.Store(&newServer.tls)
	require.Error(t, sign())
	replaceFile(t, caFile, append(oldCA.certPEM(), newCA.certPEM()...))
	require.NoError(t, sign())

	// A bundle that does not parse leaves the previous one in use.
	replaceFile(t, caFile, append(
		append(oldCA.certPEM(), newCA.certPEM()...),
		pem.EncodeToMemory(
			&pem.Block{Type: "CERTIFICATE", Bytes: []byte{1}},
		)...,
	))
	require.NoError(t, sign())

	// The old CA leaves the bundle: the agent's old certificate is refused.
	replaceFile(t, caFile, newCA.certPEM())
	require.NoError(t, sign())
	serving.Store(&oldServer.tls)
	require.Error(t, sign())
}

// TestRemoteClientServerCAWithPin pins that a server CA and a server pin set
// together must both pass.
func TestRemoteClientServerCAWithPin(t *testing.T) {
	t.Parallel()
	skeyData, vkey, opCert := testKESMaterial(t)
	a := startFakeRemoteAgentOn(
		t, fakeServerTLS, newTestCert(t, "node"), skeyData, vkey, opCert,
	)
	// The fake agent's self-signed certificate is its own CA.
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	replaceFile(t, caFile, a.server.certPEM())
	newClient := func(pin string) *RemoteClient {
		c, err := NewRemoteClient(RemoteConfig{
			Address:          a.addr,
			ServerCAFile:     caFile,
			ServerSPKISHA256: pin,
			KESVKey:          vkey,
			OpCert:           opCert,
			SignTimeout:      2 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		require.False(t, c.tlsConfig.InsecureSkipVerify,
			"a server CA keeps x509 verification on")
		return c
	}

	require.NoError(t, newClient("").Prepare())
	require.NoError(t, newClient(a.server.spki).Prepare())
	require.ErrorIs(
		t, newClient(newTestCert(t, "impostor").spki).Prepare(),
		ErrServerPinMismatch,
	)
}
