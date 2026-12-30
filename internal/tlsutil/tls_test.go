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

package tlsutil

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// TestServerConfig verifies that server TLS configurations enforce TLS 1.2 as
// the minimum while preserving configurations that require TLS 1.3.
func TestServerConfig(t *testing.T) {
	// Cover newly allocated, zero-valued, insecure legacy, and stricter TLS
	// configurations so both the default and caller-supplied paths are tested.
	tests := []struct {
		name       string
		tlsConfig  *tls.Config
		minVersion uint16
		maxVersion uint16
	}{
		{
			name:       "nil config",
			minVersion: tls.VersionTLS12,
		},
		{
			name:       "default minimum",
			tlsConfig:  new(tls.Config),
			minVersion: tls.VersionTLS12,
		},
		{
			name: "lower minimum",
			tlsConfig: &tls.Config{
				MinVersion: tls.VersionTLS11,
			},
			minVersion: tls.VersionTLS12,
		},
		{
			name: "higher minimum",
			tlsConfig: &tls.Config{
				MinVersion: tls.VersionTLS13,
			},
			minVersion: tls.VersionTLS13,
		},
		{
			// A caller-capped MaxVersion below the raised floor must not be
			// left in place, or the resulting config can never negotiate a
			// handshake (MinVersion > MaxVersion).
			name: "max version below raised floor",
			tlsConfig: &tls.Config{
				MaxVersion: tls.VersionTLS11,
			},
			minVersion: tls.VersionTLS12,
			maxVersion: tls.VersionTLS12,
		},
		{
			// A MaxVersion above the floor is left untouched.
			name: "max version above raised floor",
			tlsConfig: &tls.Config{
				MaxVersion: tls.VersionTLS13,
			},
			minVersion: tls.VersionTLS12,
			maxVersion: tls.VersionTLS13,
		},
		{
			// ECH is TLS 1.3-only; an unset minimum must be raised to 1.3,
			// not the general 1.2 floor, or Go rejects the config.
			name: "ECH keys with unset minimum",
			tlsConfig: &tls.Config{
				EncryptedClientHelloKeys: []tls.EncryptedClientHelloKey{{}},
			},
			minVersion: tls.VersionTLS13,
		},
		{
			// GetEncryptedClientHelloKeys takes priority over the static
			// EncryptedClientHelloKeys field, so it must independently raise
			// the floor to 1.3.
			name: "dynamic ECH callback with unset minimum",
			tlsConfig: &tls.Config{
				GetEncryptedClientHelloKeys: func(*tls.ClientHelloInfo) ([]tls.EncryptedClientHelloKey, error) {
					return nil, nil
				},
			},
			minVersion: tls.VersionTLS13,
		},
	}

	// Apply the shared server policy and verify the resulting minimum version
	// is never lower than TLS 1.2 (or 1.3 for ECH) and that MaxVersion never
	// ends up below the raised MinVersion.
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			config := ServerConfig(tc.tlsConfig)

			require.NotNil(t, config)
			require.Equal(t, tc.minVersion, config.MinVersion)
			require.Equal(t, tc.maxVersion, config.MaxVersion)
		})
	}
}

// TestServerConfig_GetConfigForClient verifies that a config selected by
// GetConfigForClient also has the minimum version policy applied, since that
// callback's return value supersedes the base config for the connection.
func TestServerConfig_GetConfigForClient(t *testing.T) {
	config := ServerConfig(&tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{MinVersion: tls.VersionTLS11}, nil
		},
	})
	require.NotNil(t, config.GetConfigForClient)

	selected, err := config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.NotNil(t, selected)
	require.Equal(t, uint16(tls.VersionTLS12), selected.MinVersion)
}

// TestServerConfig_GetConfigForClientNilResult verifies that a nil result or
// error from the wrapped callback passes through unchanged.
func TestServerConfig_GetConfigForClientNilResult(t *testing.T) {
	config := ServerConfig(&tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return nil, nil
		},
	})

	selected, err := config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.Nil(t, selected)
}

// TestConfigureServerTLSReplacesRatherThanAccumulatesCertificates verifies
// that a server whose TLSConfig.Certificates is already populated (e.g. a
// reused/reinitialized *http.Server, or one an earlier call already
// configured) ends up with exactly the newly loaded certificate afterward,
// not the old one(s) plus the new one. Accumulating stale entries could let
// Go's SNI cert selection pick the wrong (old) certificate.
func TestConfigureServerTLSReplacesRatherThanAccumulatesCertificates(
	t *testing.T,
) {
	certPath, keyPath := testutil.GenerateTestTLSCertKey(t)
	staleCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	require.NoError(t, err)

	server := &http.Server{
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{staleCert, staleCert},
		},
	}

	require.NoError(t, ConfigureServerTLS(server, certPath, keyPath))
	require.Len(t, server.TLSConfig.Certificates, 1)

	// A second call (simulating a restart/reinitialization) must still
	// leave exactly one certificate, not accumulate further.
	require.NoError(t, ConfigureServerTLS(server, certPath, keyPath))
	require.Len(t, server.TLSConfig.Certificates, 1)
}

// discardLogger keeps the reload warnings these tests provoke out of the test
// output.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// replaceFile writes data to path the way a Kubernetes Secret volume or an
// atomic writer does: into a new file renamed over the old one, so the path
// names a different inode afterwards. No wait is needed for the change to be
// seen: the next Get, or handshake, stats the file.
func replaceFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, data, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

// copyFile replaces dst with src's contents.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	require.NoError(t, err)
	replaceFile(t, dst, data)
}

// TestReloaderReloadsChangedFilesAndKeepsTheLastGoodValue pins the reload
// contract every TLS file relies on: an unchanged file is not read again, a
// replaced one is, and one that fails to load leaves the previous value in
// service and is not retried until it changes again.
func TestReloaderReloadsChangedFilesAndKeepsTheLastGoodValue(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "value")
	require.NoError(t, os.WriteFile(path, []byte("v1"), 0o600))
	loads := 0
	r, err := NewReloader(
		"test value",
		[]string{path},
		func() (string, error) {
			loads++
			data, err := os.ReadFile(path)
			if err != nil {
				return "", err
			}
			if bytes.HasPrefix(data, []byte("bad")) {
				return "", errors.New("half-written value")
			}
			return string(data), nil
		},
		discardLogger(),
	)
	require.NoError(t, err)
	require.Equal(t, "v1", r.Get())
	require.Equal(t, "v1", r.Get())
	require.Equal(t, 1, loads, "an unchanged file must not be read again")

	// Each value has its own length: a replacement can reuse a freed inode
	// within one tick of the file system's clock, and only the size then
	// tells it apart (see Reloader).
	replaceFile(t, path, []byte("v22"))
	require.Equal(t, "v22", r.Get())
	require.Equal(t, 2, loads)

	replaceFile(t, path, []byte("bad write"))
	require.Equal(t, "v22", r.Get(), "a failed load keeps the last good value")
	require.Equal(t, "v22", r.Get())
	require.Equal(t, 3, loads, "a failed state is not retried until it changes")

	require.NoError(t, os.Remove(path))
	require.Equal(t, "v22", r.Get(), "a missing file keeps the last good value")

	replaceFile(t, path, []byte("v4444"))
	require.Equal(t, "v4444", r.Get())
	require.Equal(t, 4, loads)
}

// TestNewReloaderReportsTheInitialLoadError pins that a bad file still fails
// startup, and with the error a one-time load reported.
func TestNewReloaderReportsTheInitialLoadError(t *testing.T) {
	t.Parallel()

	certPath, keyPath := testutil.GenerateTestTLSCertKey(t)
	missing := filepath.Join(t.TempDir(), "missing.key")
	_, direct := tls.LoadX509KeyPair(certPath, missing)
	require.Error(t, direct)

	err := ConfigureServerTLS(&http.Server{}, certPath, missing)
	require.EqualError(t, err, "loading TLS keypair: "+direct.Error())

	otherCert, _ := testutil.GenerateTestTLSCertKey(t)
	_, direct = tls.LoadX509KeyPair(otherCert, keyPath)
	require.Error(t, direct)
	err = ConfigureServerTLS(&http.Server{}, otherCert, keyPath)
	require.EqualError(t, err, "loading TLS keypair: "+direct.Error())

	_, err = NewCertPoolReloader("test CA", missing, nil, nil)
	require.Error(t, err)
}

// startTLSServer serves server on a loopback listener with ServeTLS, as the
// API listeners do.
func startTLSServer(t *testing.T, server *http.Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.ServeTLS(ln, "", "") }()
	t.Cleanup(func() { _ = server.Close() })
	return ln.Addr().String()
}

// servedCertificate opens a new TLS connection, offering h2 and http/1.1 as
// an HTTP client does, and returns the server's leaf certificate and the
// negotiated protocol. A new connection each time makes a new handshake.
func servedCertificate(t *testing.T, addr string) ([]byte, string) {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // test-only, throwaway certificates
		NextProtos:         []string{"h2", "http/1.1"},
	})
	require.NoError(t, err)
	defer conn.Close()
	state := conn.ConnectionState()
	require.NotEmpty(t, state.PeerCertificates)
	return state.PeerCertificates[0].Raw, state.NegotiatedProtocol
}

func leafDER(t *testing.T, certPath, keyPath string) []byte {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	require.NoError(t, err)
	return cert.Certificate[0]
}

// TestConfigureServerTLSServesRotatedKeyPair drives a real listener: a
// replaced certificate and key are served from the next handshake on, with no
// restart, and a client that dials the IP address (no server name) sees the
// rotation too. A certificate replaced before its key, or a corrupt write,
// leaves the last pair that loaded in service. HTTP/2 stays negotiated.
func TestConfigureServerTLSServesRotatedKeyPair(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	cert1, key1 := testutil.GenerateTestTLSCertKey(t)
	cert2, key2 := testutil.GenerateTestTLSCertKey(t)
	cert3, key3 := testutil.GenerateTestTLSCertKey(t)
	copyFile(t, cert1, certPath)
	copyFile(t, key1, keyPath)

	server := &http.Server{
		Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	}
	keyPair, err := NewKeyPairReloader(certPath, keyPath, discardLogger())
	require.NoError(t, err)
	InstallServerTLS(server, ReloadableServerTLS{KeyPair: keyPair})
	addr := startTLSServer(t, server)

	served, proto := servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert1, key1), served)
	require.Equal(t, "h2", proto)

	copyFile(t, cert2, certPath)
	copyFile(t, key2, keyPath)
	served, proto = servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert2, key2), served)
	require.Equal(t, "h2", proto, "a reloaded config must still offer h2")

	// The certificate lands before its key: the pair does not match, so the
	// previous pair stays in service until the key follows.
	copyFile(t, cert3, certPath)
	served, _ = servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert2, key2), served)
	copyFile(t, key3, keyPath)
	served, _ = servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert3, key3), served)

	replaceFile(t, certPath, []byte("not a certificate"))
	served, _ = servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert3, key3), served)

	// A valid leaf followed by an unterminated PEM block (e.g. a partially
	// written intermediate certificate chain) must also be rejected and leave
	// the previous pair in service.
	cert1Bytes, err := os.ReadFile(cert1)
	require.NoError(t, err)
	copyFile(t, key1, keyPath)
	replaceFile(
		t, certPath,
		append(cert1Bytes, []byte("-----BEGIN CERTIFICATE-----\nMIIB")...),
	)
	served, _ = servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert3, key3), served)
	copyFile(t, key3, keyPath)
	copyFile(t, cert3, certPath)

	// An HTTP client gets a response over HTTP/2 from the rotated pair.
	resp, err := (&http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true, //nolint:gosec // test-only, throwaway certificates
		},
		ForceAttemptHTTP2: true,
	}}).Get("https://" + addr + "/")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "HTTP/2.0", resp.Proto)
}

// TestConfigureServerTLSReplacesAnEarlierCall pins that configuring a reused
// server again serves the new files, not the ones an earlier call installed.
func TestConfigureServerTLSReplacesAnEarlierCall(t *testing.T) {
	t.Parallel()

	cert1, key1 := testutil.GenerateTestTLSCertKey(t)
	cert2, key2 := testutil.GenerateTestTLSCertKey(t)
	server := &http.Server{
		Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	}
	require.NoError(t, ConfigureServerTLS(server, cert1, key1))
	require.NoError(t, ConfigureServerTLS(server, cert2, key2))
	addr := startTLSServer(t, server)

	served, _ := servedCertificate(t, addr)
	require.Equal(t, leafDER(t, cert2, key2), served)
}

// TestServerNextProtosFollowsTheServerProtocols pins the ALPN list a reloaded
// handshake config offers: h2 only when the server registered HTTP/2, and
// http/1.1 unless the server turned HTTP/1 off.
func TestServerNextProtosFollowsTheServerProtocols(t *testing.T) {
	t.Parallel()

	h2 := func(*http.Server, *tls.Conn, http.Handler) {}
	http1Only := &http.Protocols{}
	http1Only.SetHTTP1(true)
	http2Only := &http.Protocols{}
	http2Only.SetHTTP2(true)

	require.Equal(
		t, []string{"http/1.1"}, serverNextProtos(&http.Server{}, nil),
	)
	require.Equal(t, []string{"acme-tls/1", "h2", "http/1.1"},
		serverNextProtos(&http.Server{
			TLSNextProto: map[string]func(
				*http.Server, *tls.Conn, http.Handler,
			){"h2": h2},
		}, []string{"acme-tls/1", "http/1.1"}))
	require.Equal(t, []string{"http/1.1"},
		serverNextProtos(&http.Server{Protocols: http1Only}, []string{"h2"}))
	require.Equal(t, []string{"h2"}, serverNextProtos(&http.Server{
		Protocols: http2Only,
		TLSNextProto: map[string]func(
			*http.Server, *tls.Conn, http.Handler,
		){"h2": h2},
	}, nil))
}

// TestCertPoolReloaderRejectsTruncatedSecondCertificate verifies that a CA
// bundle starting with a valid certificate followed by an unterminated second
// PEM block returns an error from LoadCertPool and leaves the previous multi-CA
// pool active on reload instead of silently dropping the second CA.
func TestCertPoolReloaderRejectsTruncatedSecondCertificate(t *testing.T) {
	t.Parallel()

	caA, _ := testutil.GenerateTestTLSCertKey(t)
	caB, _ := testutil.GenerateTestTLSCertKey(t)
	caABytes, err := os.ReadFile(caA)
	require.NoError(t, err)
	caBBytes, err := os.ReadFile(caB)
	require.NoError(t, err)
	certBBlock, _ := pem.Decode(caBBytes)
	require.NotNil(t, certBBlock)
	certB, err := x509.ParseCertificate(certBBlock.Bytes)
	require.NoError(t, err)

	bundlePath := filepath.Join(t.TempDir(), "ca.crt")
	replaceFile(t, bundlePath, append(append([]byte{}, caABytes...), caBBytes...))

	reloader, err := NewCertPoolReloader(
		"test CA bundle", bundlePath, nil, discardLogger(),
	)
	require.NoError(t, err)
	initialPool := reloader.Get()
	require.True(t, initialPool.Equal(reloader.Get()))

	truncated := append(
		append([]byte{}, caABytes...),
		[]byte("-----BEGIN CERTIFICATE-----\nMIIB")...,
	)
	replaceFile(t, bundlePath, truncated)
	_, err = LoadCertPool(bundlePath)
	require.ErrorContains(t, err, "trailing or truncated PEM data")

	// Reload must keep the previous two-CA pool (which includes certB) rather
	// than replacing it with a one-CA pool containing only caA.
	keptPool := reloader.Get()
	onlyA := x509.NewCertPool()
	require.True(t, onlyA.AppendCertsFromPEM(caABytes))
	require.False(t, keptPool.Equal(onlyA))
	both := x509.NewCertPool()
	require.True(t, both.AppendCertsFromPEM(caABytes))
	both.AddCert(certB)
	require.True(t, keptPool.Equal(both))
}
