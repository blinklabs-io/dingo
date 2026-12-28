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

package signer

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testSlotsPerKESPeriod = 129600
	// The operational certificate starts at period 2 and the clock is in
	// period 5, so registration is at relative period 3.
	testOpCertStartPeriod = 2
	testKESPeriod         = 5
	testRelativeKESPeriod = testKESPeriod - testOpCertStartPeriod
	testSlot              = testKESPeriod*testSlotsPerKESPeriod + 7
	testEpoch             = 10
	testWait              = 10 * time.Second
)

// testParams makes every lottery index win, so the won indexes are exactly
// 0..M-1.
var testParams = mithril.ProtocolParameters{K: 2, M: 8, PhiF: 1.0}

// testNextParams differ from testParams so that the next epoch's parameters
// are told apart from the current ones in the signed message.
var testNextParams = mithril.ProtocolParameters{K: 3, M: 8, PhiF: 1.0}

func testGenesis() *shelley.ShelleyGenesis {
	return &shelley.ShelleyGenesis{
		SlotsPerKESPeriod: testSlotsPerKESPeriod,
		MaxKESEvolutions:  62,
	}
}

type fakeLedger struct {
	opCertSequence uint64
	registered     bool
}

func (l fakeLedger) PoolRegistrationVRFKeyHash(
	[28]byte,
) ([32]byte, bool, error) {
	return [32]byte{1}, l.registered, nil
}

func (l fakeLedger) LatestOpCertSequence([28]byte) (uint64, bool, error) {
	return l.opCertSequence, l.registered, nil
}

// poolKeys holds a generated pool's key files, written with owner-only
// permissions.
type poolKeys struct {
	kes, opCert, coldVKey, stmKey string
	kesVKey, coldVKeyBytes        []byte
	opCertStart                   uint64
	opCertSignature               []byte
}

var testKESSeed = func() []byte {
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	return seed
}()

// newKESSecret returns a fresh copy of the pool's KES key at period 0.
func newKESSecret(t *testing.T) (*kes.SecretKey, []byte) {
	t.Helper()
	secret, vkey, err := bursa.GetKESKeyPair(testKESSeed)
	require.NoError(t, err)
	return secret, vkey
}

// newPoolKeys generates a KES key, a cold key and an operational certificate
// starting at opCertStart, signed by the cold key as the ledger requires.
func newPoolKeys(t *testing.T, opCertStart uint64) poolKeys {
	t.Helper()
	dir := t.TempDir()
	keys := poolKeys{
		kes:      filepath.Join(dir, "kes.skey"),
		opCert:   filepath.Join(dir, "opcert.cert"),
		coldVKey: filepath.Join(dir, "cold.vkey"),
		stmKey:   filepath.Join(dir, "stm.key"),
	}
	writeKey := func(path string, file bursa.KeyFile) {
		data, err := json.Marshal(file)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		testutil.RestrictFileToCurrentUser(t, path)
	}
	secret, kesVKey := newKESSecret(t)
	keys.kesVKey = kesVKey
	kesFile, err := bursa.GetKESSKey(secret)
	require.NoError(t, err)
	writeKey(keys.kes, kesFile)

	coldKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	coldVKey := []byte(coldKey.Public().(ed25519.PublicKey))
	keys.coldVKeyBytes = coldVKey
	keys.opCertStart = opCertStart
	writeKey(keys.coldVKey, bursa.KeyFile{
		Type:    "StakePoolVerificationKey_ed25519",
		CborHex: "5820" + hex.EncodeToString(coldVKey),
	})

	// The cold signature covers the KES key, issue number and start period.
	const issueNumber = 0
	signable := binary.BigEndian.AppendUint64(
		binary.BigEndian.AppendUint64(slices.Clone(kesVKey), issueNumber),
		opCertStart,
	)
	keys.opCertSignature = ed25519.Sign(coldKey, signable)
	opCert, err := cbor.Encode([]any{
		[]any{
			kesVKey,
			uint64(issueNumber),
			opCertStart,
			keys.opCertSignature,
		},
		coldVKey,
	})
	require.NoError(t, err)
	writeKey(keys.opCert, bursa.KeyFile{
		Type:    "NodeOperationalCertificate",
		CborHex: hex.EncodeToString(opCert),
	})
	return keys
}

// stubAggregator serves the aggregator endpoints the signer uses for a fixed
// epoch and records what the signer submits.
type stubAggregator struct {
	srv *httptest.Server

	// Set before the signer runs.
	current, next []mithril.AggregatorSigner
	stakes        map[string]uint64

	// nextParams, when set, replaces the next epoch's protocol parameters;
	// registeredAtShift offsets the registered_at the stub reports.
	nextParams        *mithril.ProtocolParameters
	registeredAtShift uint64

	// entityTypes, when set, are the signed entity types the configuration
	// that opens this epoch's rounds enables.
	entityTypes []string

	// era is the Mithril era /status reports; an empty era makes the stub
	// serve no status, as an aggregator that predates the eras does.
	era string
	// statusUnavailable makes /status fail with a server error.
	statusUnavailable atomic.Bool

	// failEpochSettings is the number of epoch-settings requests to fail.
	failEpochSettings atomic.Int32
	// signatureStatus is the status returned for the next signature
	// submissions, one per element, then 201.
	signatureStatuses chan int
	registerStatuses  chan int
	epochSettingsHits atomic.Int32
	hitsMu            sync.Mutex
	epochSettingsAt   []time.Time
	registeredHits    atomic.Int32

	registrations chan map[string]any
	signatures    chan map[string]any
}

func newStubAggregator(t *testing.T) *stubAggregator {
	t.Helper()
	stub := &stubAggregator{
		stakes:            map[string]uint64{},
		signatureStatuses: make(chan int, 8),
		registerStatuses:  make(chan int, 8),
		registrations:     make(chan map[string]any, 8),
		signatures:        make(chan map[string]any, 8),
	}
	mux := http.NewServeMux()
	mux.HandleFunc(
		"/status",
		func(w http.ResponseWriter, r *http.Request) {
			if stub.statusUnavailable.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if stub.era == "" {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, mithril.AggregatorStatus{MithrilEra: stub.era})
		},
	)
	mux.HandleFunc(
		"/epoch-settings",
		func(w http.ResponseWriter, _ *http.Request) {
			stub.epochSettingsHits.Add(1)
			stub.hitsMu.Lock()
			stub.epochSettingsAt = append(stub.epochSettingsAt, time.Now())
			stub.hitsMu.Unlock()
			if stub.failEpochSettings.Add(-1) >= 0 {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, mithril.EpochSettings{
				Epoch:          testEpoch,
				CurrentSigners: stub.current,
				NextSigners:    stub.next,
			})
		},
	)
	mux.HandleFunc(
		"/protocol-configuration/",
		func(w http.ResponseWriter, r *http.Request) {
			params := map[string]mithril.ProtocolParameters{
				"/protocol-configuration/" + strconv.Itoa(testEpoch):   testParams,
				"/protocol-configuration/" + strconv.Itoa(testEpoch+1): testNextParams,
			}
			if stub.nextParams != nil {
				params["/protocol-configuration/"+strconv.Itoa(testEpoch+1)] =
					*stub.nextParams
			}
			if stub.entityTypes != nil &&
				r.URL.Path == "/protocol-configuration/"+strconv.Itoa(
					testEpoch-1,
				) {
				writeJSON(w, map[string]any{
					"protocol_parameters":           testParams,
					"available_signed_entity_types": stub.entityTypes,
					"cardano_transactions_signing_config": map[string]any{
						"security_parameter": 100, "step": 30,
					},
				})
				return
			}
			p, ok := params[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, mithril.ProtocolConfiguration{ProtocolParameters: p})
		},
	)
	mux.HandleFunc(
		"/signers/registered/",
		func(w http.ResponseWriter, r *http.Request) {
			stub.registeredHits.Add(1)
			// Signers sign two epochs after registering: the current set
			// registered two epochs ago, the next set one epoch ago.
			var signers []mithril.AggregatorSigner
			switch r.URL.Path {
			case "/signers/registered/" + strconv.Itoa(testEpoch-2):
				signers = stub.current
			case "/signers/registered/" + strconv.Itoa(testEpoch-1):
				signers = stub.next
			default:
				http.NotFound(w, r)
				return
			}
			registeredAt, _ := strconv.ParseUint(
				strings.TrimPrefix(r.URL.Path, "/signers/registered/"), 10, 64,
			)
			out := mithril.RegisteredSigners{
				RegisteredAt: registeredAt + stub.registeredAtShift,
				SigningAt:    registeredAt + 2,
			}
			for _, signer := range signers {
				out.Registrations = append(
					out.Registrations,
					mithril.StakeDistributionParty{
						PartyID: signer.PartyID,
						Stake:   stub.stakes[signer.PartyID],
					},
				)
			}
			writeJSON(w, out)
		},
	)
	mux.HandleFunc(
		"/register-signer",
		func(w http.ResponseWriter, r *http.Request) {
			stub.registrations <- decodeBody(t, r)
			status := http.StatusCreated
			select {
			case status = <-stub.registerStatuses:
			default:
			}
			w.WriteHeader(status)
		},
	)
	mux.HandleFunc(
		"/register-signatures",
		func(w http.ResponseWriter, r *http.Request) {
			stub.signatures <- decodeBody(t, r)
			status := http.StatusCreated
			select {
			case status = <-stub.signatureStatuses:
			default:
			}
			w.WriteHeader(status)
		},
	)
	stub.srv = httptest.NewServer(mux)
	t.Cleanup(stub.srv.Close)
	return stub
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
	return body
}

// addSigners fills the stub's signer sets: the given signer among three
// others in each, all with equal stake.
func (s *stubAggregator) addSigners(
	t *testing.T,
	own *Signer,
	ownIsCurrent bool,
) {
	t.Helper()
	// A signer that cannot register yet, or no longer can, still has a key
	// to list; those tests end before anything is signed.
	ours, _, err := own.stmRegistration()
	if err != nil {
		encoded, encErr := own.stmVK.Encode()
		require.NoError(t, encErr)
		ours = mithril.AggregatorSigner{
			PartyID:         own.PartyID(),
			VerificationKey: encoded,
		}
	}
	s.stakes[ours.PartyID] = 1000
	build := func(includeOurs bool) []mithril.AggregatorSigner {
		var signers []mithril.AggregatorSigner
		if includeOurs {
			signers = append(signers, ours)
		}
		for range 3 {
			other := boundSigner(t)
			s.stakes[other.PartyID] = 1000
			signers = append(signers, other)
		}
		return signers
	}
	s.current = build(ownIsCurrent)
	s.next = build(true)
}

// boundSigner is another pool's registration: a fresh cold key, KES key and
// STM key, with the operational certificate and KES signature a real pool's
// signer publishes.
func boundSigner(t *testing.T) mithril.AggregatorSigner {
	t.Helper()
	seed := make([]byte, ed25519.SeedSize)
	_, err := rand.Read(seed)
	require.NoError(t, err)
	coldKey := ed25519.NewKeyFromSeed(seed)
	coldVKey := []byte(coldKey.Public().(ed25519.PublicKey))
	kesSecret, kesVKey, err := kes.KeyGen(kes.CardanoKesDepth, seed)
	require.NoError(t, err)
	const issueNumber, startPeriod = 0, 0
	signable := binary.BigEndian.AppendUint64(
		binary.BigEndian.AppendUint64(slices.Clone(kesVKey), issueNumber),
		startPeriod,
	)
	opCert, err := mithril.EncodeOperationalCertificate(
		kesVKey, issueNumber, startPeriod,
		ed25519.Sign(coldKey, signable), coldVKey,
	)
	require.NoError(t, err)
	stmKey, err := mithril.NewSTMSigningKey()
	require.NoError(t, err)
	vk, err := stmKey.VerificationKey()
	require.NoError(t, err)
	encodedVK, err := vk.Encode()
	require.NoError(t, err)
	rawSignature, err := kes.Sign(kesSecret, 0, vk.Bytes())
	require.NoError(t, err)
	signature, err := mithril.EncodeKESSignature(rawSignature)
	require.NoError(t, err)
	return mithril.AggregatorSigner{
		PartyID: lcommon.PoolId(
			lcommon.Blake2b224Hash(coldVKey),
		).String(),
		VerificationKey:          encodedVK,
		VerificationKeySignature: signature,
		OperationalCertificate:   opCert,
	}
}

// ledgerStakes answers PoolStakes from the stakes the stub publishes, the
// agreement an honest aggregator and a synced ledger reach. Like a ledger, it
// answers for an epoch only about the pools registered the epoch before, so a
// stake read for the wrong epoch fails.
func (s *stubAggregator) ledgerStakes(
	epoch uint64,
	pools []lcommon.PoolKeyHash,
) ([]uint64, error) {
	var registered []mithril.AggregatorSigner
	switch epoch {
	case testEpoch - 1:
		registered = s.current
	case testEpoch, testEpoch + 1:
		// The next epoch's election stake, which the signer's own
		// registration is recorded against, is already known.
		registered = s.next
	default:
		return nil, fmt.Errorf("no stake distribution for epoch %d", epoch)
	}
	out := make([]uint64, len(pools))
	for i, pool := range pools {
		id := lcommon.PoolId(pool).String()
		if !slices.ContainsFunc(
			registered,
			func(r mithril.AggregatorSigner) bool { return r.PartyID == id },
		) {
			return nil, fmt.Errorf(
				"pool %s has no stake for epoch %d", id, epoch,
			)
		}
		out[i] = s.stakes[id]
	}
	return out, nil
}

type testSigner struct {
	*Signer
	keys poolKeys
	stub *stubAggregator
}

type testOptions struct {
	slot         func() (uint64, error)
	ledger       forging.LedgerView
	ownIsCurrent bool
	// poolStakes replaces the ledger stake source, which by default agrees
	// with the stub's published stakes.
	poolStakes func(uint64, []lcommon.PoolKeyHash) ([]uint64, error)
	minBackoff time.Duration
	maxBackoff time.Duration
	// configure adjusts the signer's configuration before it is built.
	configure func(*Config)
}

func newTestSigner(t *testing.T, opts testOptions) *testSigner {
	t.Helper()
	if opts.slot == nil {
		opts.slot = func() (uint64, error) { return testSlot, nil }
	}
	if opts.ledger == nil {
		opts.ledger = fakeLedger{}
	}
	if opts.minBackoff == 0 {
		opts.minBackoff, opts.maxBackoff = time.Millisecond, 5*time.Millisecond
	}
	keys := newPoolKeys(t, testOpCertStartPeriod)
	stub := newStubAggregator(t)
	cfg := Config{
		KESKeyPath:          keys.kes,
		OperationalCertPath: keys.opCert,
		ColdVKeyPath:        keys.coldVKey,
		STMKeyPath:          keys.stmKey,
		Genesis:             testGenesis(),
		Client: mithril.NewClient(
			stub.srv.URL,
			mithril.WithAllowInsecureHTTP(),
		),
		Slot:   opts.slot,
		Ledger: opts.ledger,
		PoolStakes: func(
			epoch uint64,
			pools []lcommon.PoolKeyHash,
		) ([]uint64, error) {
			if opts.poolStakes != nil {
				return opts.poolStakes(epoch, pools)
			}
			return stub.ledgerStakes(epoch, pools)
		},
		PromRegistry: prometheus.NewRegistry(),
		PollInterval: time.Millisecond,
		MinBackoff:   opts.minBackoff,
		MaxBackoff:   opts.maxBackoff,
	}
	if opts.configure != nil {
		opts.configure(&cfg)
	}
	s, err := New(cfg)
	require.NoError(t, err)
	stub.addSigners(t, s, opts.ownIsCurrent)
	return &testSigner{Signer: s, keys: keys, stub: stub}
}

// start runs the signer until the test ends.
func (s *testSigner) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(
			t,
			testutil.RequireReceive(t, done, testWait, "Run returns"),
		)
	})
}

func TestRunRegistersWithKESBoundVerificationKey(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.start(t)

	got := testutil.RequireReceive(
		t,
		s.stub.registrations,
		testWait,
		"registration",
	)

	// The KES key is evolved to the registration's relative period and
	// signs the verification key with its proof of possession. Expected
	// values come from the generated key material, not from the signer.
	secret, _ := newKESSecret(t)
	for range testRelativeKESPeriod {
		var err error
		secret, err = kes.Update(secret)
		require.NoError(t, err)
	}
	kesSignature, err := kes.Sign(
		secret,
		testRelativeKESPeriod,
		s.stmVK.Bytes(),
	)
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(
		s.keys.kesVKey, testRelativeKESPeriod, s.stmVK.Bytes(), kesSignature,
	))
	wantKESSignature, err := mithril.EncodeKESSignature(kesSignature)
	require.NoError(t, err)
	wantOpCert, err := mithril.EncodeOperationalCertificate(
		s.keys.kesVKey, 0, s.keys.opCertStart,
		s.keys.opCertSignature, s.keys.coldVKeyBytes,
	)
	require.NoError(t, err)
	wantVK, err := s.stmVK.Encode()
	require.NoError(t, err)
	wantPartyID := lcommon.PoolId(
		lcommon.Blake2b224Hash(s.keys.coldVKeyBytes),
	).String()
	// The SNARK key is registered in every era; its proof of bound
	// possession is randomised, so it is verified rather than compared.
	snarkKeys := mithril.AggregatorSigner{
		PartyID:                       wantPartyID,
		OperationalCertificate:        wantOpCert,
		KESPeriod:                     testRelativeKESPeriod,
		VerificationKeySnark:          got["verification_key_for_snark"].(string),
		VerificationKeySignatureSnark: got["verification_key_signature_for_snark"].(string),
		ProofOfBoundPossessionSnark:   got["proof_of_bound_possession_for_snark"].(string),
	}
	_, err = mithril.VerifySignerSnarkRegistration(
		snarkKeys, s.stub.stakes[wantPartyID], testEpoch+1,
	)
	require.NoError(t, err)
	delete(got, "verification_key_for_snark")
	delete(got, "verification_key_signature_for_snark")
	delete(got, "proof_of_bound_possession_for_snark")
	assert.Equal(t, map[string]any{
		"epoch":                      float64(testEpoch + 1),
		"party_id":                   wantPartyID,
		"verification_key":           wantVK,
		"verification_key_signature": wantKESSignature,
		"operational_certificate":    wantOpCert,
		"kes_period":                 float64(testRelativeKESPeriod),
	}, got)
	assert.Equal(t, wantPartyID, s.PartyID())
	assert.True(t, strings.HasPrefix(s.PartyID(), "pool1"))
}

// The aggregator opens its registration round for the epoch after the
// current one, the epoch the registration is recorded at, and rejects a
// registration naming any other epoch.
func TestRunRegistersForTheOpenRegistrationRound(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.start(t)

	got := testutil.RequireReceive(
		t,
		s.stub.registrations,
		testWait,
		"registration",
	)
	assert.Equal(t, float64(testEpoch+1), got["epoch"])
}

func TestRunSubmitsStakeDistributionSignature(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.start(t)

	got := testutil.RequireReceive(t, s.stub.signatures, testWait, "signature")

	// Rebuild the signed message and signature from the stub's signer sets.
	registration := func(signers []mithril.AggregatorSigner) *mithril.STMClosedRegistration {
		var parties []mithril.MithrilStakeDistributionParty
		for _, signer := range signers {
			parties = append(parties, mithril.MithrilStakeDistributionParty{
				PartyID:         signer.PartyID,
				Stake:           s.stub.stakes[signer.PartyID],
				VerificationKey: signer.VerificationKey,
			})
		}
		reg, err := mithril.NewSTMClosedRegistration(parties)
		require.NoError(t, err)
		return reg
	}
	nextAVK, err := registration(s.stub.next).AggregateVerificationKey()
	require.NoError(t, err)
	wantMessage := mithril.ProtocolMessage{MessageParts: map[string]string{
		"next_aggregate_verification_key": nextAVK,
		"next_protocol_parameters":        testNextParams.ComputeHash(),
		"current_epoch":                   strconv.Itoa(testEpoch),
	}}.ComputeHash()
	wantSignature, err := s.stmKey.Sign(
		[]byte(wantMessage), registration(s.stub.current), testParams,
	)
	require.NoError(t, err)
	wantEncoded := wantSignature.Encode()

	assert.Equal(t, map[string]any{
		"entity_type": map[string]any{
			"MithrilStakeDistribution": float64(testEpoch),
		},
		"party_id":       s.PartyID(),
		"signature":      wantEncoded,
		"indexes":        []any{0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0},
		"signed_message": wantMessage,
	}, got)
	require.Eventually(t, func() bool {
		return promtestutil.ToFloat64(s.metrics.signatures) == 1
	}, testWait, time.Millisecond)

	// The epoch is done: no second registration or signature follows.
	testutil.RequireNoReceive(
		t,
		s.stub.signatures,
		50*time.Millisecond,
		"second signature",
	)
	assert.Len(t, s.stub.registrations, 1)
}

func TestRoundSkipsSigningWhenNotInCurrentSigners(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: false})

	require.NoError(t, s.round(t.Context()))
	require.Len(t, s.stub.registrations, 1)
	assert.Empty(t, s.stub.signatures)
	registeredHits := s.stub.registeredHits.Load()

	// Registration and the decision not to sign are both final for the
	// epoch, so a later round only reads the epoch settings.
	require.NoError(t, s.round(t.Context()))
	assert.Len(t, s.stub.registrations, 1)
	assert.Equal(t, registeredHits, s.stub.registeredHits.Load())
	assert.Equal(t, int32(2), s.stub.epochSettingsHits.Load())
}

func TestSignStakeDistributionWaitsForUsableSignerSets(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	nonEmpty := []mithril.AggregatorSigner{{PartyID: "pool"}}
	tests := []struct {
		name     string
		settings mithril.EpochSettings
	}{
		{
			name: "first signing epoch",
			settings: mithril.EpochSettings{
				Epoch:          1,
				CurrentSigners: nonEmpty,
				NextSigners:    nonEmpty,
			},
		},
		{
			name: "empty current signer set",
			settings: mithril.EpochSettings{
				Epoch:       testEpoch,
				NextSigners: nonEmpty,
			},
		},
		{
			name: "empty next signer set",
			settings: mithril.EpochSettings{
				Epoch:          testEpoch,
				CurrentSigners: nonEmpty,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			session, idle, err := s.signingSession(t.Context(), &tt.settings)
			require.NoError(t, err)
			assert.Nil(t, session)
			assert.False(t, idle)
		})
	}
}

func TestRunRetriesFailedRoundsWithBackoff(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.failEpochSettings.Store(3)
	s.start(t)

	testutil.RequireReceive(
		t,
		s.stub.signatures,
		testWait,
		"signature after retries",
	)
	assert.Equal(t, float64(3), promtestutil.ToFloat64(s.metrics.errors))
	assert.GreaterOrEqual(
		t,
		promtestutil.ToFloat64(s.metrics.rounds),
		float64(4),
	)
}

func TestRunDoublesTheWaitBetweenFailedRounds(t *testing.T) {
	t.Parallel()
	const minBackoff = 20 * time.Millisecond
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		minBackoff:   minBackoff,
		maxBackoff:   4 * minBackoff,
	})
	s.stub.failEpochSettings.Store(4)
	s.start(t)
	testutil.RequireReceive(t, s.stub.signatures, testWait, "signature")

	// A timer never fires early, so each gap is at least the wait that
	// preceded it: 1x, 2x, then 4x twice because of the cap. Only lower
	// bounds are asserted; a loaded machine can lengthen a gap but not
	// shorten it.
	s.stub.hitsMu.Lock()
	hits := slices.Clone(s.stub.epochSettingsAt)
	s.stub.hitsMu.Unlock()
	require.GreaterOrEqual(t, len(hits), 5)
	for i, want := range []time.Duration{1, 2, 4, 4} {
		assert.GreaterOrEqual(
			t,
			hits[i+1].Sub(hits[i]),
			want*minBackoff,
			"wait after failed round %d",
			i+1,
		)
	}
}

func TestRunRetriesSignatureUntilRoundOpens(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.signatureStatuses <- http.StatusNotFound
	s.start(t)

	testutil.RequireReceive(t, s.stub.signatures, testWait, "first signature")
	testutil.RequireReceive(t, s.stub.signatures, testWait, "retried signature")
	require.Eventually(t, func() bool {
		return promtestutil.ToFloat64(s.metrics.signatures) == 1
	}, testWait, time.Millisecond)
	// A round that is not open yet is waiting, not failing.
	assert.Zero(t, promtestutil.ToFloat64(s.metrics.errors))
}

func TestRunStopsRetryingLateSignature(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.signatureStatuses <- http.StatusGone
	s.start(t)

	testutil.RequireReceive(t, s.stub.signatures, testWait, "signature")
	testutil.RequireNoReceive(
		t,
		s.stub.signatures,
		50*time.Millisecond,
		"retry after gone",
	)
	assert.Zero(t, promtestutil.ToFloat64(s.metrics.signatures))
	assert.Zero(t, promtestutil.ToFloat64(s.metrics.errors))
}

func TestRunRetriesClientRegistrationErrorsWithCappedBackoff(t *testing.T) {
	t.Parallel()
	const minBackoff = 20 * time.Millisecond
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		minBackoff:   minBackoff,
		maxBackoff:   2 * minBackoff,
	})
	s.stub.registerStatuses <- http.StatusBadRequest
	s.stub.registerStatuses <- http.StatusBadRequest
	s.stub.registerStatuses <- http.StatusBadRequest

	s.start(t)
	for range 4 {
		testutil.RequireReceive(
			t,
			s.stub.registrations,
			testWait,
			"registration attempt",
		)
	}
	testutil.RequireReceive(t, s.stub.signatures, testWait, "signature after registration retry")

	s.stub.hitsMu.Lock()
	hits := slices.Clone(s.stub.epochSettingsAt)
	s.stub.hitsMu.Unlock()
	require.GreaterOrEqual(t, len(hits), 4)
	for i, minimum := range []time.Duration{
		minBackoff,
		2 * minBackoff,
		2 * minBackoff,
	} {
		assert.GreaterOrEqual(
			t,
			hits[i+1].Sub(hits[i]),
			minimum,
			"wait after registration failure %d",
			i+1,
		)
	}
	assert.Equal(t, float64(3), promtestutil.ToFloat64(s.metrics.errors))
}

func TestRoundContinuesAfterRegistrationWindowCloses(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.registerStatuses <- http.StatusGone

	require.NoError(t, s.round(t.Context()))
	assert.Len(t, s.stub.registrations, 1)
	assert.Len(t, s.stub.signatures, 1)
}

func TestRunReturnsWhenCancelledBeforeFirstRound(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, s.Run(ctx))
}

func TestNewRejectsInvalidCredentials(t *testing.T) {
	t.Parallel()
	slotInPeriod := func(period uint64) func() (uint64, error) {
		return func() (uint64, error) {
			return period * testSlotsPerKESPeriod, nil
		}
	}
	tests := []struct {
		name    string
		slot    func() (uint64, error)
		ledger  forging.LedgerView
		modify  func(t *testing.T, keys poolKeys)
		wantErr string
	}{
		{
			name:    "certificate expired",
			slot:    slotInPeriod(testOpCertStartPeriod + 62),
			wantErr: "expired",
		},
		{
			name:    "certificate not yet valid",
			slot:    slotInPeriod(testOpCertStartPeriod - 1),
			wantErr: "in the future",
		},
		{
			name:    "counter behind the chain",
			ledger:  fakeLedger{registered: true, opCertSequence: 5},
			wantErr: "opcert sequence 0 invalid",
		},
		{
			name: "counter behind the chain when slot is unavailable",
			slot: func() (uint64, error) {
				return 0, ErrSlotUnavailable
			},
			ledger:  fakeLedger{registered: true, opCertSequence: 5},
			wantErr: "opcert sequence 0 invalid",
		},
		{
			name: "cold key of another pool",
			modify: func(t *testing.T, keys poolKeys) {
				envelope, err := json.Marshal(bursa.KeyFile{
					Type:    "StakePoolVerificationKey_ed25519",
					CborHex: "5820" + strings.Repeat("11", 32),
				})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(keys.coldVKey, envelope, 0o600))
			},
			wantErr: "cold verification key does not match",
		},
		{
			name: "STM key file is not a key",
			modify: func(t *testing.T, keys poolKeys) {
				require.NoError(
					t,
					os.WriteFile(keys.stmKey, []byte("zz"), 0o600),
				)
			},
			wantErr: "decode STM key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			keys := newPoolKeys(t, testOpCertStartPeriod)
			if tt.modify != nil {
				tt.modify(t, keys)
			}
			slot, ledger := tt.slot, tt.ledger
			if slot == nil {
				slot = func() (uint64, error) { return testSlot, nil }
			}
			if ledger == nil {
				ledger = fakeLedger{}
			}
			_, err := New(Config{
				KESKeyPath:          keys.kes,
				OperationalCertPath: keys.opCert,
				ColdVKeyPath:        keys.coldVKey,
				STMKeyPath:          keys.stmKey,
				Genesis:             testGenesis(),
				Client: mithril.NewClient(
					"https://example.invalid",
				),
				Slot:   slot,
				Ledger: ledger,
				PoolStakes: func(
					uint64, []lcommon.PoolKeyHash,
				) ([]uint64, error) {
					return nil, nil
				},
			})
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestRegisterRejectsCertificateThatExpiredAfterLoading(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		slot: func() (uint64, error) {
			// Valid when the signer loads, past the lifetime when it
			// registers.
			if calls.Add(1) == 1 {
				return testSlot, nil
			}
			return (testOpCertStartPeriod + 62) * testSlotsPerKESPeriod, nil
		},
	})

	err := s.register(t.Context(), testEpoch)
	require.ErrorContains(t, err, "expired")
	assert.Empty(t, s.stub.registrations)
}

func TestNewDefersKESPeriodCheckWhenSlotUnavailable(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{
		slot: func() (uint64, error) { return 0, ErrSlotUnavailable },
	})
	require.NotNil(t, s)
	// A registration still needs the slot and fails without it.
	require.ErrorIs(t, s.register(t.Context(), testEpoch), ErrSlotUnavailable)
}

func TestNewRequiresDependencies(t *testing.T) {
	t.Parallel()
	_, err := New(Config{})
	require.Error(t, err)
}

func TestSTMKeyIsCreatedOnceAndReused(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "stm.key")
	created, err := loadOrCreateSTMKey(path)
	require.NoError(t, err)
	info, err := os.Stat(path)
	require.NoError(t, err)
	if runtime.GOOS != "windows" {
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	}
	loaded, err := loadOrCreateSTMKey(path)
	require.NoError(t, err)
	assert.Equal(t, created.Bytes(), loaded.Bytes())

	require.NoError(t, os.WriteFile(path, []byte("not hex"), 0o600))
	_, err = loadOrCreateSTMKey(path)
	require.ErrorContains(t, err, "decode STM key")
}

func TestSTMKeyRejectsBroadPermissions(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits do not apply")
	}
	path := filepath.Join(t.TempDir(), "stm.key")
	_, err := loadOrCreateSTMKey(path)
	require.NoError(t, err)
	require.NoError(t, os.Chmod(path, 0o644))
	_, err = loadOrCreateSTMKey(path)
	require.Error(t, err)
}

// An aggregator that publishes a stake the node's ledger does not give the
// pool gets no signature: the next epoch's aggregate key would weigh signers
// by stake the chain never granted.
func TestRoundRefusesStakeTheLedgerDoesNotGive(t *testing.T) {
	t.Parallel()
	var stub *stubAggregator
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		poolStakes: func(
			epoch uint64,
			pools []lcommon.PoolKeyHash,
		) ([]uint64, error) {
			stakes, err := stub.ledgerStakes(epoch, pools)
			if err != nil {
				return nil, err
			}
			stakes[len(stakes)-1]--
			return stakes, nil
		},
	})
	stub = s.stub

	err := s.round(t.Context())
	require.ErrorIs(t, err, errStakeMismatch)
	assert.Empty(t, s.stub.signatures)
}

// An aggregator that lists a verification key its pool did not register gets
// no signature, whatever stake it attaches to it.
func TestRoundRefusesKeyThePoolDidNotRegister(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	substitute := boundSigner(t)
	victim := &s.stub.next[len(s.stub.next)-1]
	victim.VerificationKey = substitute.VerificationKey

	err := s.round(t.Context())
	require.ErrorContains(t, err, "KES signature over the verification key")
	assert.Empty(t, s.stub.signatures)
}

// A ledger answering with fewer stakes than signers fails the round rather
// than indexing past the result.
func TestRoundRefusesShortStakeAnswer(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		poolStakes: func(
			uint64, []lcommon.PoolKeyHash,
		) ([]uint64, error) {
			return nil, nil
		},
	})

	err := s.round(t.Context())
	require.ErrorContains(t, err, "ledger returned 0 stakes")
	assert.Empty(t, s.stub.signatures)
}

// A failed registration for the next epoch does not stop the signer from
// signing the current one.
func TestRoundSignsWhenRegistrationFails(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.registerStatuses <- 550

	err := s.round(t.Context())
	require.Error(t, err, "the failed registration is still reported")
	assert.Len(t, s.stub.registrations, 1)
	assert.Len(t, s.stub.signatures, 1)

	// Signing is final for the epoch; only the registration is retried.
	require.NoError(t, s.round(t.Context()))
	assert.Len(t, s.stub.registrations, 2)
	assert.Len(t, s.stub.signatures, 1)
}

// The era only selects what is signed: the registration is the same in every
// era, so a status the aggregator cannot serve does not keep the signer from
// registering for the next epoch.
func TestRoundRegistersWhenStatusIsUnavailable(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.statusUnavailable.Store(true)

	err := s.round(t.Context())
	require.Error(t, err, "signing needs the era")
	assert.Len(t, s.stub.registrations, 1)
	assert.Empty(t, s.stub.signatures)

	// Registration is final for the epoch; signing is retried once the
	// status is served.
	s.stub.statusUnavailable.Store(false)
	require.NoError(t, s.round(t.Context()))
	assert.Len(t, s.stub.registrations, 1)
	assert.Len(t, s.stub.signatures, 1)
}

// Next-epoch parameters that cannot drive a lottery are never hashed into a
// message the signer certifies.
func TestRoundRefusesInvalidNextProtocolParameters(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.nextParams = &mithril.ProtocolParameters{K: 1, M: 0, PhiF: 0.5}

	err := s.round(t.Context())
	require.ErrorContains(t, err, "next protocol parameters")
	assert.Empty(t, s.stub.signatures)
}

// A registered-signers answer for another registration epoch is refused even
// when its signing epoch matches.
func TestRoundRefusesRegisteredSignersOfAnotherEpoch(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.registeredAtShift = 1

	err := s.round(t.Context())
	require.ErrorContains(t, err, "registered at epoch")
	assert.Empty(t, s.stub.signatures)
}

func TestNewReturnsMetricsRegistrationError(t *testing.T) {
	t.Parallel()
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_mithril_signer_rounds_total",
			Help: "A different collector under the same name.",
		},
	)))
	keys := newPoolKeys(t, testOpCertStartPeriod)
	stub := newStubAggregator(t)

	require.NotPanics(t, func() {
		_, err := New(Config{
			KESKeyPath:          keys.kes,
			OperationalCertPath: keys.opCert,
			ColdVKeyPath:        keys.coldVKey,
			STMKeyPath:          keys.stmKey,
			Genesis:             testGenesis(),
			Client:              mithril.NewClient(stub.srv.URL),
			Slot:                func() (uint64, error) { return testSlot, nil },
			Ledger:              fakeLedger{},
			PoolStakes:          stub.ledgerStakes,
			PromRegistry:        registry,
		})
		require.ErrorContains(t, err, "dingo_mithril_signer_rounds_total")
	})
}

// An operator who rotates the operational certificate on disk expects the
// next registration to use it, as the block producer does on reload.
func TestRegisterUsesRotatedOperationalCertificate(t *testing.T) {
	t.Parallel()
	const rotatedStart, rotatedIssue = testOpCertStartPeriod + 60, 1
	var calls atomic.Int32
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		slot: func() (uint64, error) {
			// Valid when the signer loads, past the first certificate's
			// lifetime when it registers.
			if calls.Add(1) == 1 {
				return testSlot, nil
			}
			return (testOpCertStartPeriod + 62) * testSlotsPerKESPeriod, nil
		},
	})
	coldKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	signable := binary.BigEndian.AppendUint64(
		binary.BigEndian.AppendUint64(
			slices.Clone(s.keys.kesVKey), rotatedIssue,
		),
		rotatedStart,
	)
	rotatedSignature := ed25519.Sign(coldKey, signable)
	rawOpCert, err := cbor.Encode([]any{
		[]any{
			s.keys.kesVKey, uint64(rotatedIssue), uint64(rotatedStart),
			rotatedSignature,
		},
		s.keys.coldVKeyBytes,
	})
	require.NoError(t, err)
	data, err := json.Marshal(bursa.KeyFile{
		Type:    "NodeOperationalCertificate",
		CborHex: hex.EncodeToString(rawOpCert),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(s.keys.opCert, data, 0o600))
	want, err := mithril.EncodeOperationalCertificate(
		s.keys.kesVKey, rotatedIssue, rotatedStart, rotatedSignature,
		s.keys.coldVKeyBytes,
	)
	require.NoError(t, err)

	require.NoError(t, s.register(t.Context(), testEpoch))
	got := testutil.RequireReceive(
		t, s.stub.registrations, testWait, "registration",
	)
	assert.Equal(t, want, got["operational_certificate"])
}
