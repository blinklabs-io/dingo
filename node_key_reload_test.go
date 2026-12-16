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

package dingo

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/bursa/kesagent/wire"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/kesagent"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/blinklabs-io/gouroboros/vrf"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// reloadSignAgent serves the fixture certificate through the real remote
// admission exchange. Keep admitted connections open so tests can observe
// their lifetime at the peer.
type reloadSignAgent struct {
	ctx       context.Context
	mu        sync.Mutex
	response  wire.AttestationResponse
	onRequest func()
	hits      atomic.Int32
	sessions  chan (<-chan struct{})
}

func (a *reloadSignAgent) serve(conn net.Conn, request wire.AttestationRequest) {
	a.mu.Lock()
	response := a.response
	onRequest := a.onRequest
	a.mu.Unlock()
	if onRequest != nil {
		onRequest()
	}
	response.Nonce = request.Nonce
	a.hits.Add(1)
	closed := make(chan struct{})
	defer close(closed)
	select {
	case a.sessions <- closed:
	case <-a.ctx.Done():
		return
	}
	if err := wire.WriteFrameLimit(conn, wire.MaxSignFrameLen, response); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, conn)
}

func (a *reloadSignAgent) serveCertificate(t *testing.T, raw []byte) {
	t.Helper()
	cert, err := bursa.DecodeOpCert(raw)
	require.NoError(t, err)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.response = wire.AttestationResponse{
		Type:     "attestation_response",
		Protocol: wire.AttestedProtocolID,
		Provider: wire.NoEvidenceProvider,
		KESVKey:  cert.KESVKey,
		OpCert:   raw,
		Period:   cert.KESPeriod,
	}
}

func (a *reloadSignAgent) observeGate(n *Node) <-chan bool {
	observed := make(chan bool, 1)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.onRequest = func() {
		free := n.liveLifecycleMu.TryLock()
		if free {
			n.liveLifecycleMu.Unlock()
		}
		select {
		case observed <- free:
		default:
		}
	}
	return observed
}

func (a *reloadSignAgent) nextSession(t *testing.T) <-chan struct{} {
	t.Helper()
	return testutil.RequireReceive(t, a.sessions, time.Second, "remote admission")
}

type signModeReloadNode struct {
	*reloadTestNode
	agent   *reloadSignAgent
	initial *kesagent.RemoteClient
}

func newSignModeReloadNode(t *testing.T, counter uint64) *signModeReloadNode {
	t.Helper()
	s := &signModeReloadNode{reloadTestNode: newReloadTestNode(t, counter)}
	s.agent = &reloadSignAgent{ctx: t.Context(), sessions: make(chan (<-chan struct{}), 8)}
	s.agent.serveCertificate(t, s.opCertCBOR(t, counter+1))
	s.config.shelleyKESAgentAddress = listenForKESAdmissions(t, s.agent.serve)
	s.config.shelleyKESAgentPlaintext = true
	s.config.shelleyKESAgentMode = kesagent.ModeSign
	s.initial = s.clientForCurrentCertificate(t)
	s.kesAgentClient = s.initial
	t.Cleanup(s.closeKESAgentClient)
	return s
}

func (s *signModeReloadNode) clientForCurrentCertificate(t *testing.T) *kesagent.RemoteClient {
	t.Helper()
	key, err := forging.LoadOperationalCertificateFile(s.opcertPath)
	require.NoError(t, err)
	client, err := s.primaryKeySource().newKESAgentSignClient(key)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.IsType(t, &kesagent.RemoteClient{}, client)
	return client.(*kesagent.RemoteClient)
}

func (s *signModeReloadNode) requireInstalledClient(
	t *testing.T,
	current io.Closer,
	admissions int32,
) {
	t.Helper()
	require.IsType(t, &kesagent.RemoteClient{}, current)
	require.NotSame(t, s.initial, current)
	require.Equal(t, admissions, s.agent.hits.Load(), "reload must admit the new certificate")
	require.NoError(t, current.(*kesagent.RemoteClient).CheckReady())
	session := s.agent.nextSession(t)
	require.NoError(t, current.Close())
	testutil.RequireReceive(t, session, time.Second, "the installed client owns the admitted session")
}

func (s *signModeReloadNode) requireNoReloadAdmission(t *testing.T) {
	t.Helper()
	require.Zero(t, s.agent.hits.Load(), "reload must refuse before contacting the agent")
	require.Equal(t, 1, strings.Count(s.logs.String(), `"msg":"KES agent link:`),
		"only the initial client should have been built")
}

// opCertCBOR returns the CBOR of a certificate for the node's pool with
// counter, as an agent presents it at admission.
func (s *reloadTestNode) opCertCBOR(t *testing.T, counter uint64) []byte {
	t.Helper()
	path := opCertFixtureForColdKey(t, s.coldVKey, s.coldSKey, counter, nil)
	key, err := forging.LoadOperationalCertificateFile(path)
	require.NoError(t, err)
	return key.RawCBOR
}

func noLedgerCheck(*forging.PoolCredentials) error { return nil }

func TestAgentSignReloadInstallsTheNewCertificateAndClient(t *testing.T) {
	t.Parallel()
	s := newSignModeReloadNode(t, 1)
	s.agent.serveCertificate(t, s.opCertCBOR(t, 1))
	require.NoError(t, s.initial.Prepare())
	oldSession := s.agent.nextSession(t)
	s.agent.serveCertificate(t, s.opCertCBOR(t, 2))
	s.rotateTo(t, 2, nil)

	require.NoError(t, s.reload(nil))

	s.requireLiveCounter(t, 2)
	s.requireInstalledClient(t, s.kesAgentClient, 2)
	// A forge attempt can still hold the replaced client while it finishes.
	require.NoError(t, s.initial.CheckReady())
	require.EqualValues(t, 2, s.agent.hits.Load())
	testutil.RequireNoReceive(t, oldSession, 10*time.Millisecond, "the old session closes only after its grace period")
	require.Contains(t, s.logs.String(), "credentials reloaded")
}

func TestAgentSignReloadWithTheAgentsNewerCertificate(t *testing.T) {
	t.Parallel()
	s := newSignModeReloadNode(t, 1)
	agentOpCert := s.opCertCBOR(t, 2)

	require.NoError(t, s.reloadAgentSignCredentials(
		0, true, noLedgerCheck, agentOpCert,
	))

	s.requireLiveCounter(t, 2)
	// The agent presents certificate 2 while the file still has 1. The
	// real admission would refuse unless the new client expected 2 exactly.
	s.requireInstalledClient(t, s.kesAgentClient, 1)
	require.Contains(t, s.logs.String(), `"source":"kes agent"`)
}

func TestAgentSignReloadLeavesTheLiveCredentialsOnRefusal(t *testing.T) {
	t.Parallel()

	t.Run("unchanged certificate", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		require.ErrorIs(
			t,
			s.reloadAgentSignCredentials(0, true, noLedgerCheck, nil),
			errCredentialsUnchanged,
		)
		s.requireNoReloadAdmission(t)
		s.requireLiveCounter(t, 1)
	})

	t.Run("changed certificate with the same counter", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 2)
		period := uint64(1)
		s.rotateTo(t, 2, &period)
		require.ErrorContains(t, s.reload(nil), "not above the loaded counter")
		s.requireNoReloadAdmission(t)
		s.requireLiveCounter(t, 2)
	})

	t.Run("lower counter", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 2)
		s.rotateTo(t, 1, nil)
		require.ErrorContains(t, s.reload(nil), "not above the loaded counter")
		s.requireLiveCounter(t, 2)
	})

	t.Run("agent does not serve the certificate", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		s.agent.serveCertificate(t, s.opCertCBOR(t, 1))
		s.rotateTo(t, 2, nil)
		require.ErrorContains(
			t,
			s.reload(nil),
			"does not serve the new certificate",
		)
		s.requireLiveCounter(t, 1)
		testutil.RequireReceive(t, s.agent.nextSession(t), time.Second, "refused admission connection closes")
		require.Same(t, s.initial, s.kesAgentClient)

		// A refusal itself also closes the wire connection. Check that the
		// preparation path disposes of the actual client as well.
		refused := s.clientForCurrentCertificate(t)
		require.ErrorIs(t, prepareKESAgentSignClient(refused), kesagent.ErrRemoteAdmission)
		require.ErrorIs(t, refused.CheckReady(), kesagent.ErrClosed,
			"a refused client must be closed")
	})

	t.Run("ledger check fails", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		s.rotateTo(t, 2, nil)
		err := s.reload(func(*forging.PoolCredentials) error {
			return errors.New("counter gap")
		})
		require.ErrorContains(t, err, "ledger check")
		testutil.RequireReceive(t, s.agent.nextSession(t), time.Second, "a refused reload closes its prepared session")
		s.requireLiveCounter(t, 1)
		require.Same(t, s.initial, s.kesAgentClient)
	})

	t.Run("agent certificate for another pool", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		other := newReloadTestNode(t, 1)
		otherCert := other.opCertCBOR(t, 2)
		s.agent.serveCertificate(t, otherCert)
		err := s.reloadAgentSignCredentials(0, true, noLedgerCheck, otherCert)
		require.ErrorContains(t, err, "cannot change pool or VRF identity")
		s.requireLiveCounter(t, 1)
		require.Same(t, s.initial, s.kesAgentClient)
	})
}

// writeFreshVRFKey replaces the configured VRF key file with a new, valid
// key, as an operator rotating it by mistake would.
func writeFreshVRFKey(t *testing.T, path string) {
	t.Helper()
	seed := make([]byte, vrf.SeedSize)
	_, err := rand.Read(seed)
	require.NoError(t, err)
	vkey, _, err := vrf.KeyGen(seed)
	require.NoError(t, err)
	envelope := fmt.Sprintf(
		`{"type":"VrfSigningKey_PraosVRF","description":"VRF Signing Key","cborHex":"5840%s%s"}`,
		hex.EncodeToString(seed),
		hex.EncodeToString(vkey),
	)
	require.NoError(t, os.WriteFile(path, []byte(envelope), 0o600))
	testutil.RestrictFileToCurrentUser(t, path)
}

func TestAgentSignReloadRefusesAChangedVRFKey(t *testing.T) {
	t.Parallel()

	t.Run("unchanged certificate", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		writeFreshVRFKey(t, s.config.shelleyVRFKey)
		err := s.reloadAgentSignCredentials(0, true, noLedgerCheck, nil)
		require.ErrorContains(t, err, "VRF key file no longer matches")
		require.NotErrorIs(t, err, errCredentialsUnchanged)
		s.requireNoReloadAdmission(t)
		s.requireLiveCounter(t, 1)
	})

	t.Run("changed certificate", func(t *testing.T) {
		t.Parallel()
		s := newSignModeReloadNode(t, 1)
		s.rotateTo(t, 2, nil)
		writeFreshVRFKey(t, s.config.shelleyVRFKey)
		require.ErrorContains(t, s.reload(nil), "VRF key file no longer matches")
		s.requireNoReloadAdmission(t)
		s.requireLiveCounter(t, 1)
		require.Same(t, s.initial, s.kesAgentClient)
	})
}

// TestAgentSignReloadContactsTheAgentOutsideTheLifecycleGates pins that the
// agent check, which can wait on the network, does not hold liveLifecycleMu:
// chainsync and chain-switch handlers drop their work while it is held.
func TestAgentSignReloadContactsTheAgentOutsideTheLifecycleGates(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(-time.Minute)
	started := newStartupCleanupProducerNodeWithGenesisStart(t, &start)
	s := newSignModeReloadNode(t, 1)
	s.ledgerState = started.ledgerState
	gate := s.agent.observeGate(s.Node)
	s.rotateTo(t, 2, nil)

	require.NoError(t, s.reloadCredentials(reloadTriggerSignal, nil))

	s.requireLiveCounter(t, 2)
	s.requireInstalledClient(t, s.kesAgentClient, 1)
	require.True(t, testutil.RequireReceive(t, gate, time.Second, "gate state during admission"),
		"the agent must be checked before the lifecycle gates are taken")
}

func TestReloadInServeKeyModeIsRefused(t *testing.T) {
	t.Parallel()
	s := newSignModeReloadNode(t, 1)
	s.config.shelleyKESAgentAddress = ""
	s.config.shelleyKESAgentSocket = "/run/kes-agent.sock"
	s.config.shelleyKESAgentMode = kesagent.ModeServeKey
	s.rotateTo(t, 2, nil)
	require.ErrorContains(t, s.reload(nil), "serve-key mode")
	s.requireLiveCounter(t, 1)
}

func TestKeyWatchIsSkippedInServeKeyMode(t *testing.T) {
	t.Parallel()
	s := newSignModeReloadNode(t, 1)
	s.config.shelleyKESAgentAddress = ""
	s.config.shelleyKESAgentSocket = "/run/kes-agent.sock"
	s.config.shelleyKESAgentMode = kesagent.ModeServeKey
	s.config.shelleyKeyWatchInterval = time.Millisecond
	s.startKeyReloadLoops(s.credentialWatchBaseline())
	t.Cleanup(s.stopKeyReloadLoops)
	require.Contains(t, s.logs.String(), "ignored in KES agent serve-key mode")
}

func TestCredentialReloadMetricStartsWithEverySeries(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	n := &Node{config: Config{promRegistry: reg}}
	require.NotNil(t, n.credentialReloadMetric())
	require.Equal(t, 9, promtestutil.CollectAndCount(
		reg,
		"dingo_forge_credential_reloads_total",
	))
}

func TestShouldTryAgentOpCertSkipsARecentRetry(t *testing.T) {
	t.Parallel()
	n := &Node{}
	now := time.Now()
	require.True(t, n.shouldTryAgentOpCert([]byte("a"), now))
	require.False(t, n.shouldTryAgentOpCert([]byte("a"), now.Add(time.Second)))
	require.True(t, n.shouldTryAgentOpCert([]byte("b"), now.Add(time.Second)))
	require.True(t, n.shouldTryAgentOpCert(
		[]byte("b"),
		now.Add(time.Second+agentOpCertRetryInterval),
	))
}

func TestOfferAgentOpCertKeepsTheNewestOffer(t *testing.T) {
	t.Parallel()
	n := &Node{}
	n.offerAgentOpCert([]byte("old"))
	n.offerAgentOpCert([]byte("new"))
	got := testutil.RequireReceive(
		t, n.agentOpCertOffers(), time.Second, "offer",
	)
	require.Equal(t, []byte("new"), got)
	testutil.RequireNoReceive(t, n.agentOpCertOffers(), 20*time.Millisecond,
		"only the newest offer is kept")
}

func TestAgentOpCertLoopReloadsEachNewOffer(t *testing.T) {
	t.Parallel()
	n := newTestNodeForBP(t, false, "", "", "", nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reloads := make(chan []byte, 4)
	go n.agentOpCertLoop(ctx, func(opCert []byte) error {
		reloads <- opCert
		return errors.New("refused")
	})

	n.offerAgentOpCert([]byte("cert-2"))
	require.Equal(t, []byte("cert-2"),
		testutil.RequireReceive(t, reloads, time.Second, "first offer"))
	// The same certificate again, right after a failed reload, is skipped.
	n.offerAgentOpCert([]byte("cert-2"))
	n.offerAgentOpCert([]byte("cert-3"))
	require.Equal(t, []byte("cert-3"),
		testutil.RequireReceive(t, reloads, time.Second, "a different offer"))
}

// replaceFileAtomically swaps in new content with a rename, as a credential
// rotation does. Rewriting in place truncates first, and a poll that lands
// between the truncate and the write sees an empty file.
func replaceFileAtomically(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, data, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

func TestCredentialFileWatchReloadsOnceAfterAStableChange(t *testing.T) {
	t.Parallel()
	n := newTestNodeForBP(t, false, "", "", "", nil)
	dir := t.TempDir()
	file := filepath.Join(dir, "opcert.cert")
	require.NoError(t, os.WriteFile(file, []byte("counter 1"), 0o600))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reloads := make(chan struct{}, 4)
	go n.credentialFileWatchLoop(ctx, 5*time.Millisecond, []string{file},
		credentialFilesDigest([]string{file}),
		func() error {
			reloads <- struct{}{}
			return nil
		},
	)

	testutil.RequireNoReceive(t, reloads, 50*time.Millisecond,
		"unchanged files must not reload")
	replaceFileAtomically(t, file, []byte("counter 2"))
	testutil.RequireReceive(t, reloads, 2*time.Second, "reload after a change")
	testutil.RequireNoReceive(t, reloads, 50*time.Millisecond,
		"one change reloads once")
}

func TestCredentialFileWatchSeesASymlinkSwap(t *testing.T) {
	t.Parallel()
	n := newTestNodeForBP(t, false, "", "", "", nil)
	// The layout Kubernetes uses for a mounted Secret: the file is a symlink
	// through ..data, which is swapped atomically to a new directory.
	dir := t.TempDir()
	v1 := filepath.Join(dir, "..2026_v1")
	v2 := filepath.Join(dir, "..2026_v2")
	require.NoError(t, os.Mkdir(v1, 0o700))
	require.NoError(t, os.Mkdir(v2, 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(v1, "opcert.cert"), []byte("counter 1"), 0o600,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(v2, "opcert.cert"), []byte("counter 2"), 0o600,
	))
	data := filepath.Join(dir, "..data")
	require.NoError(t, os.Symlink("..2026_v1", data))
	file := filepath.Join(dir, "opcert.cert")
	require.NoError(t, os.Symlink(filepath.Join("..data", "opcert.cert"), file))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reloads := make(chan struct{}, 4)
	go n.credentialFileWatchLoop(ctx, 5*time.Millisecond, []string{file},
		credentialFilesDigest([]string{file}),
		func() error {
			reloads <- struct{}{}
			return nil
		},
	)
	testutil.RequireNoReceive(t, reloads, 50*time.Millisecond, "no change yet")

	tmp := filepath.Join(dir, "..data_tmp")
	require.NoError(t, os.Symlink("..2026_v2", tmp))
	require.NoError(t, os.Rename(tmp, data))
	testutil.RequireReceive(t, reloads, 2*time.Second, "reload after the swap")
}

func TestCredentialFileWatchRetriesAFailedReload(t *testing.T) {
	t.Parallel()
	n := newTestNodeForBP(t, false, "", "", "", nil)
	dir := t.TempDir()
	file := filepath.Join(dir, "opcert.cert")
	require.NoError(t, os.WriteFile(file, []byte("counter 1"), 0o600))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reloads := make(chan error, 4)
	var calls int
	go n.credentialFileWatchLoop(ctx, 5*time.Millisecond, []string{file},
		credentialFilesDigest([]string{file}),
		func() error {
			calls++
			var err error
			if calls == 1 {
				err = errors.New("lifecycle busy")
			}
			reloads <- err
			return err
		},
	)

	testutil.RequireNoReceive(t, reloads, 50*time.Millisecond, "no change yet")
	replaceFileAtomically(t, file, []byte("counter 2"))
	require.Error(t,
		testutil.RequireReceive(t, reloads, 2*time.Second, "first reload"))
	// The files do not change again; the failed reload is retried anyway.
	require.NoError(t,
		testutil.RequireReceive(t, reloads, 2*time.Second, "retried reload"))
	testutil.RequireNoReceive(t, reloads, 50*time.Millisecond,
		"a successful reload is not repeated")
}

// TestKeyWatchSeesAChangeRightAfterTheLoopsStart pins that the watch's
// baseline is the files as they were when the loops started: a rotation that
// lands before the watch goroutine first runs is a change, not the baseline.
func TestKeyWatchSeesAChangeRightAfterTheLoopsStart(t *testing.T) {
	t.Parallel()
	s := newSignModeReloadNode(t, 1)
	start := time.Now().Add(-time.Minute)
	s.ledgerState = newStartupCleanupProducerNodeWithGenesisStart(
		t,
		&start,
	).ledgerState
	s.config.shelleyKeyWatchInterval = time.Millisecond
	s.startKeyReloadLoops(s.credentialWatchBaseline())
	t.Cleanup(s.stopKeyReloadLoops)

	s.rotateTo(t, 2, nil)

	require.Eventually(t, func() bool {
		return strings.Contains(
			s.logs.String(),
			"block producer credentials reloaded",
		)
	}, 5*time.Second, 10*time.Millisecond,
		"a change made right after the loops start must reload")
	s.requireLiveCounter(t, 2)
}

func TestCredentialFileWatchSeesAChangeMadeBeforeItsFirstPoll(t *testing.T) {
	t.Parallel()
	n := newTestNodeForBP(t, false, "", "", "", nil)
	file := filepath.Join(t.TempDir(), "opcert.cert")
	require.NoError(t, os.WriteFile(file, []byte("counter 1"), 0o600))
	loaded := credentialFilesDigest([]string{file})
	// Replaced after the credentials were loaded and before the loop starts.
	require.NoError(t, os.WriteFile(file, []byte("counter 2"), 0o600))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reloads := make(chan struct{}, 4)
	go n.credentialFileWatchLoop(
		ctx,
		5*time.Millisecond,
		[]string{file},
		loaded,
		func() error {
			reloads <- struct{}{}
			return nil
		},
	)
	testutil.RequireReceive(t, reloads, 2*time.Second,
		"reload of a file changed before the first poll")
}

// pqReloadNode is a block producer on a post-quantum network whose KES key
// and operational certificate files the test can rotate in place.
type pqReloadNode struct {
	*Node
	keys     *testutil.PQKeys
	kesPath  string
	certPath string
	live     *forging.PoolCredentials
}

func newPQReloadNode(t *testing.T) *pqReloadNode {
	t.Helper()
	keys := testutil.NewPQKeys(t)
	dir := t.TempDir()
	vrfKF, err := bursa.PQVRFSigningKeyFile(keys.VRFSeed[:])
	require.NoError(t, err)
	vrfData, err := json.Marshal(vrfKF)
	require.NoError(t, err)
	vrfPath := filepath.Join(dir, "vrf.skey")
	require.NoError(t, os.WriteFile(vrfPath, vrfData, 0o600))
	r := &pqReloadNode{
		keys:     keys,
		kesPath:  filepath.Join(dir, "kes.skey"),
		certPath: filepath.Join(dir, "opcert.cert"),
	}
	r.Node = newTestNodeForBP(
		t, true, vrfPath, r.kesPath, r.certPath, postQuantumDevnetConfig(t),
	)
	r.rotateTo(t, 0x11, 1)
	live, err := r.validateBlockProducerStartupAtSlot(0)
	require.NoError(t, err)
	t.Cleanup(live.Close)
	r.live = live
	r.blockProducerCreds.Store(live)
	return r
}

// rotateTo replaces the KES key file with a key generated from seedByte and
// the certificate file with one for it carrying issueNumber.
func (r *pqReloadNode) rotateTo(t *testing.T, seedByte byte, issueNumber uint64) []byte {
	t.Helper()
	sk, vk, err := kes.Sum6FNDSA512.KeyGen(bytes.Repeat([]byte{seedByte}, 32))
	require.NoError(t, err)
	kesKF, err := bursa.PQKESSigningKeyFile(sk)
	require.NoError(t, err)
	data, err := json.Marshal(kesKF)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(r.kesPath, data, 0o600))
	opCert, coldVkey, err := ledger.CreateOpCertPQ(
		vk, issueNumber, 0, pqcrypto.AlgFNDSA512, r.keys.ColdSeed,
	)
	require.NoError(t, err)
	payload, err := cbor.Encode([]any{
		[]any{
			opCert.KesVkey, opCert.IssueNumber, opCert.KesPeriod,
			opCert.ColdSignature,
		},
		coldVkey,
	})
	require.NoError(t, err)
	data, err = json.Marshal(bursa.KeyFile{
		Type:    "NodeOperationalCertificatePQ_EXPERIMENTAL",
		CborHex: hex.EncodeToString(payload),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(r.certPath, data, 0o644))
	return vk
}

func (r *pqReloadNode) reload() error {
	return r.reloadBlockProducerCredentials(
		0, true, func(*forging.PoolCredentials) error { return nil },
	)
}

func TestReloadUnderThePostQuantumGateRotatesTheKESKey(t *testing.T) {
	t.Parallel()
	r := newPQReloadNode(t)
	oldVkey := r.live.GetKESVKey()
	newVkey := r.rotateTo(t, 0x55, 2)

	require.NoError(t, r.reload())

	require.Equal(t, uint64(2), r.live.GetOpCert().IssueNumber)
	require.Equal(t, newVkey, r.live.GetKESVKey())
	require.NotEqual(t, oldVkey, r.live.GetKESVKey())
	require.NotZero(t, r.live.OpCertExpiryPeriod())
}

func TestReloadUnderThePostQuantumGateRefusesTheSameKESKey(t *testing.T) {
	t.Parallel()
	r := newPQReloadNode(t)
	oldVkey := r.live.GetKESVKey()
	// The same key under a higher issue number: only the certificate changed.
	r.rotateTo(t, 0x11, 2)

	require.ErrorIs(t, r.reload(), errPQCredentialReload)
	require.Equal(t, uint64(1), r.live.GetOpCert().IssueNumber)
	require.Equal(t, oldVkey, r.live.GetKESVKey())
}

func TestReloadUnderThePostQuantumGateRefusesALowerIssueNumber(t *testing.T) {
	t.Parallel()
	r := newPQReloadNode(t)
	oldVkey := r.live.GetKESVKey()
	r.rotateTo(t, 0x55, 1)

	require.ErrorIs(t, r.reload(), errPQCredentialReload)
	require.Equal(t, oldVkey, r.live.GetKESVKey())
}
