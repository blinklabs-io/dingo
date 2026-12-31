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

package ledgerstate

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"math/big"
	"net"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// The snapshot under test is taken inside epoch 100. The one before the gap a
// catch-up skips is taken inside epoch 90.
const (
	inForceGapSlot    = uint64(90_500)
	inForceEpoch      = uint64(100)
	inForceEpochStart = uint64(100_000)
	inForceImportSlot = uint64(100_500)
	inForceCertSlot   = uint64(100_700)
	inForceBoundary   = uint64(101_000)
)

// The seeds of the parameters a pool holds, one per registration. Each names
// a reward account with its own default vote, so a refund and a vote both tell
// which registration they were resolved from.
const (
	inForceSeedOld    = byte(0x10) // no default vote
	inForceSeedNew    = byte(0x20) // abstains
	inForceSeedStaged = byte(0x30) // no confidence
)

var (
	inForcePool      = bytes.Repeat([]byte{0x71}, 28)
	inForceDelegator = bytes.Repeat([]byte{0x72}, 28)
)

func inForceAccount(seed byte) []byte {
	return bytes.Repeat([]byte{seed + 2}, 28)
}

func inForceVrf(seed byte) []byte {
	return bytes.Repeat([]byte{seed + 1}, 32)
}

// inForceVotes is each reward account's default vote.
var inForceVotes = map[byte]uint8{
	inForceSeedOld:    models.PoolRewardAccountAutoVoteNone,
	inForceSeedNew:    models.PoolRewardAccountAutoVoteAbstain,
	inForceSeedStaged: models.PoolRewardAccountAutoVoteNoConfidence,
}

// inForceSnapshot is what a snapshot's PState says about the pool: the
// parameters in force and staged, by seed, and the epoch it retires at. A zero
// value is absent.
type inForceSnapshot struct {
	params, future byte
	retiring       uint64
}

func inForceCertState(t *testing.T, s inForceSnapshot) cbor.RawMessage {
	t.Helper()
	entry := func(present bool, value any) []byte {
		if !present {
			return encodeCborMap(t)
		}
		return encodeCborMap(t, inForcePool, value)
	}
	pState := encodeTestPState(t,
		entry(s.params != 0, testPoolParams(s.params)),
		entry(s.future != 0, testPoolParams(s.future)),
		entry(s.retiring != 0, s.retiring),
		entry(s.params != 0, testPoolDeposit),
	)
	account := func(reward uint64, pool, drep any) []any {
		return []any{reward, uint64(2_000_000), pool, drep}
	}
	key := func(hash []byte) testCredentialKey {
		return testCredentialKey{Hash: toFixed28(hash)}
	}
	var delegatedTo any
	if s.params != 0 {
		delegatedTo = inForcePool
	}
	accounts := encodeCborMap(t,
		key(inForceDelegator), account(4_000_000, delegatedTo, nil),
		key(inForceAccount(inForceSeedOld)), account(0, nil, nil),
		key(inForceAccount(inForceSeedNew)),
		account(0, nil, []any{CredentialTypeAbstain}),
		key(inForceAccount(inForceSeedStaged)),
		account(0, nil, []any{CredentialTypeNoConfidence}),
	)
	certState, err := cbor.Encode([]any{
		[]any{cbor.RawMessage(encodeCborMap(t))},
		cbor.RawMessage(pState),
		[]any{[]any{
			cbor.RawMessage(accounts), cbor.RawMessage(encodeCborMap(t)),
		}},
	})
	require.NoError(t, err)
	return certState
}

func inForceRegistration(seed byte) lcommon.Certificate {
	return &lcommon.PoolRegistrationCertificate{
		CertType:      uint(lcommon.CertificateTypePoolRegistration),
		Operator:      lcommon.PoolKeyHash(inForcePool),
		VrfKeyHash:    lcommon.VrfKeyHash(inForceVrf(seed)),
		Pledge:        500_000_000,
		Cost:          340_000_000,
		Margin:        cbor.Rat{Rat: big.NewRat(1, 20)},
		RewardAccount: lcommon.AddrKeyHash(inForceAccount(seed)),
	}
}

func inForceRetirement(epoch uint64) lcommon.Certificate {
	return &lcommon.PoolRetirementCertificate{
		CertType:    uint(lcommon.CertificateTypePoolRetirement),
		PoolKeyHash: lcommon.PoolKeyHash(inForcePool),
		Epoch:       epoch,
	}
}

func inForceDelegation() lcommon.Certificate {
	return &lcommon.StakeDelegationCertificate{
		CertType: uint(lcommon.CertificateTypeStakeDelegation),
		StakeCredential: &lcommon.Credential{
			Credential: lcommon.CredentialHash(inForceDelegator),
		},
		PoolKeyHash: lcommon.PoolKeyHash(inForcePool),
	}
}

// inForceSetDB imports gap, when given, and then imported into one LedgerDB
// set, as a bootstrap and a catch-up over the gap do. A retired placeholder is
// written for the pool when tombstone is set, and certs are applied after the
// import, inside its epoch.
func inForceSetDB(
	t *testing.T,
	gap *inForceSnapshot,
	imported inForceSnapshot,
	tombstone bool,
	certs []lcommon.Certificate,
) (ImportLedgerDB, *utxoset.Set) {
	t.Helper()
	db := newFixtureDB(t)
	set := openFixtureSet(t)
	if gap != nil {
		cfg := snapshotConfig(t, db, inForceGapSlot, false, set)
		cfg.State.CertStateData = inForceCertState(t, *gap)
		require.NoError(t, importLedgerStateForTest(t.Context(), cfg))
	}
	cfg := snapshotConfig(t, db, inForceImportSlot, gap != nil, set)
	cfg.State.CertStateData = inForceCertState(t, imported)
	cfg = withImportLedgerDB(cfg)
	require.NoError(t, ImportLedgerState(t.Context(), cfg))
	if tombstone {
		require.NoError(t, synthesizeRetiredScheduledPools(
			t.Context(), cfg,
			[]ParsedActivePoolStake{{
				PoolKeyHash: inForcePool, StakeNumerator: 1,
				StakeDenominator: 10, VrfKeyHash: inForceVrf(inForceSeedOld),
			}},
			inForceEpoch, inForceImportSlot,
		))
	}
	if len(certs) > 0 {
		require.NoError(t, cfg.LedgerDB.Run(nil, func(txn ledgerdb.Txn) error {
			return cfg.LedgerDB.ImportCertificates(
				&importedCommitteeTransaction{
					hash:  lcommon.Blake2b256{0x01},
					certs: certs,
				},
				ocommon.NewPoint(inForceCertSlot, make([]byte, 32)),
				txn,
			)
		}))
	}
	require.NoError(t, cfg.LedgerDB.Err())
	return cfg.LedgerDB, set
}

// inForceSQLDB writes the pool history, accounts and epochs of ldb into a SQL
// store, so the SQL reads answer over the rows the import wrote.
func inForceSQLDB(
	t *testing.T,
	ldb ImportLedgerDB,
	set *utxoset.Set,
) ledgerdb.LedgerDB {
	t.Helper()
	ctx := t.Context()
	idx, err := dbtest.NewIndexerDatabase(
		t, newFixtureDB(t), dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	epochs, err := ldb.GetEpochs(nil)
	require.NoError(t, err)
	for _, e := range epochs {
		require.NoError(t, idx.SetEpoch(
			e.StartSlot, e.EpochId, nil, nil, nil, nil,
			e.EraId, e.SlotLength, e.LengthInSlots, nil,
		))
	}
	events, err := set.PoolHistory(inForcePool)
	require.NoError(t, err)
	for i, e := range events {
		if e.Registration == nil {
			require.NoError(t, idx.Metadata().RetirePools(
				nil, [][]byte{inForcePool}, e.RetiringEpoch, e.Slot,
			))
			continue
		}
		reg := *e.Registration
		reg.PoolKeyHash = inForcePool
		reg.AddedSlot = e.Slot
		reg.RegistrationIndex = uint(i) //nolint:gosec // a loop index
		reg.DepositAmount = types.Uint64(testPoolDeposit)
		require.NoError(t, idx.ImportPool(ctx, nil,
			&models.Pool{
				PoolKeyHash: inForcePool, VrfKeyHash: reg.VrfKeyHash,
				RewardAccount: reg.RewardAccount, Margin: reg.Margin,
				Pledge: reg.Pledge, Cost: reg.Cost,
			},
			&reg,
		))
	}
	for _, key := range [][]byte{
		inForceDelegator,
		inForceAccount(inForceSeedOld),
		inForceAccount(inForceSeedNew),
		inForceAccount(inForceSeedStaged),
	} {
		held, err := ldb.GetAccountByCredential(ctx, 0, key, true, nil)
		require.NoError(t, err)
		require.NoError(t, idx.CreateAccount(ctx, nil, &models.Account{
			StakingKey: key, Pool: held.Pool, DrepType: held.DrepType,
			Reward: held.Reward, AddedSlot: held.AddedSlot, Active: true,
		}))
	}
	sqlDB := dbadapter.New(idx)
	require.NoError(t, sqlDB.SetNetworkState(
		1_000, 5_000, inForceImportSlot, nil,
	))
	return sqlDB
}

type inForceHost struct {
	epochengine.Host
	ldb ledgerdb.LedgerDB
}

func (h inForceHost) LedgerDB() ledgerdb.LedgerDB { return h.ldb }

func inForceEffective(
	t *testing.T,
	ldb ledgerdb.LedgerDB,
	start, epoch, last uint64,
) []byte {
	t.Helper()
	regs, err := ldb.GetPoolRegistrationsEffectiveForEpoch(
		[]lcommon.PoolKeyHash{lcommon.PoolKeyHash(inForcePool)},
		start, epoch, last, nil,
	)
	require.NoError(t, err)
	require.Len(t, regs, 1)
	return regs[0].RewardAccount
}

// TestFirstBoundaryAfterImportUsesPoolParamsInForce runs the first epoch
// boundary after a ledger-state import. The snapshot's psStakePoolParams were
// in force in the epoch it was taken in, so a Dijkstra boundary refunds and
// freezes the default vote of their reward account: not the one a catch-up
// kept from before the gap, nor one staged for POOLUPDATE, whether the
// snapshot staged it or a certificate did after the import. A pool the epoch
// began without, which the import knows only as retired, registers afresh and
// its new parameters are in force at once.
func TestFirstBoundaryAfterImportUsesPoolParamsInForce(t *testing.T) {
	t.Parallel()
	dijkstra, conway := eras.DijkstraEraDesc.Id, eras.ConwayEraDesc.Id
	const next = inForceEpoch + 1
	for _, tc := range []struct {
		name      string
		gap       *inForceSnapshot
		imported  inForceSnapshot
		tombstone bool
		certs     []lcommon.Certificate
		eraID     uint
		// inForce is the registration in effect in the snapshot's epoch,
		// and boundary the one the boundary's refund and vote read.
		inForce, boundary byte
		refunded          bool
	}{
		{
			name: "catch-up", eraID: dijkstra,
			gap:      &inForceSnapshot{params: inForceSeedOld},
			imported: inForceSnapshot{params: inForceSeedNew, retiring: next},
			inForce:  inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name: "catch-up with staged parameters", eraID: dijkstra,
			gap: &inForceSnapshot{params: inForceSeedOld},
			imported: inForceSnapshot{
				params: inForceSeedNew, future: inForceSeedStaged,
				retiring: next,
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name: "catch-up, then a re-registration", eraID: dijkstra,
			gap:      &inForceSnapshot{params: inForceSeedOld},
			imported: inForceSnapshot{params: inForceSeedNew, retiring: next},
			certs: []lcommon.Certificate{
				inForceRegistration(inForceSeedStaged), inForceRetirement(next),
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name:  "catch-up with staged parameters, then a re-registration",
			eraID: dijkstra,
			gap:   &inForceSnapshot{params: inForceSeedOld},
			imported: inForceSnapshot{
				params: inForceSeedNew, future: inForceSeedOld,
			},
			certs: []lcommon.Certificate{
				inForceRegistration(inForceSeedStaged), inForceRetirement(next),
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name:     "catch-up of an unchanged pool, then a re-registration",
			eraID:    dijkstra,
			gap:      &inForceSnapshot{params: inForceSeedNew},
			imported: inForceSnapshot{params: inForceSeedNew},
			certs: []lcommon.Certificate{
				inForceRegistration(inForceSeedStaged), inForceRetirement(next),
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name: "conway catch-up with staged parameters", eraID: conway,
			gap: &inForceSnapshot{params: inForceSeedOld},
			imported: inForceSnapshot{
				params: inForceSeedNew, future: inForceSeedStaged,
				retiring: next,
			},
			inForce: inForceSeedNew, boundary: inForceSeedStaged, refunded: true,
		},
		{
			name: "fresh import with staged parameters", eraID: dijkstra,
			imported: inForceSnapshot{
				params: inForceSeedNew, future: inForceSeedStaged,
				retiring: next,
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew, refunded: true,
		},
		{
			name: "retired placeholder registers again", eraID: dijkstra,
			tombstone: true,
			certs: []lcommon.Certificate{
				inForceRegistration(inForceSeedNew), inForceDelegation(),
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew,
		},
		{
			name: "pool retired in the gap registers again", eraID: dijkstra,
			gap: &inForceSnapshot{params: inForceSeedOld},
			certs: []lcommon.Certificate{
				inForceRegistration(inForceSeedNew), inForceDelegation(),
			},
			inForce: inForceSeedNew, boundary: inForceSeedNew,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			setDB, set := inForceSetDB(
				t, tc.gap, tc.imported, tc.tombstone, tc.certs,
			)
			for _, backend := range []struct {
				name string
				ldb  ledgerdb.LedgerDB
			}{
				{"sql", inForceSQLDB(t, setDB, set)},
				{"set", setDB},
			} {
				t.Run(backend.name, func(t *testing.T) {
					ldb := backend.ldb
					require.Equal(t,
						inForceAccount(tc.inForce),
						inForceEffective(
							t, ldb, inForceEpochStart, inForceEpoch,
							inForceBoundary-1,
						), "in effect in the snapshot's epoch",
					)
					requireInForceVote(
						t, ldb, tc.eraID, inForceVotes[tc.boundary],
					)
					requireInForceRefund(
						t, ldb, tc.eraID, tc.boundary, tc.refunded,
					)
				})
			}
		})
	}
}

// requireInForceVote checks the default vote the boundary out of the
// snapshot's epoch freezes for the pool.
func requireInForceVote(
	t *testing.T,
	ldb ledgerdb.LedgerDB,
	eraID uint,
	want uint8,
) {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	txn := ldb.Begin(t.Context(), true)
	defer txn.Release()
	rows, err := snapshot.NewManager(
		ldb, bus, nil,
	).ValidationBoundarySPOStakeRows(t.Context(), txn,
		event.EpochTransitionEvent{
			PreviousEpoch: inForceEpoch, NewEpoch: inForceEpoch + 1,
			BoundarySlot: inForceBoundary, SnapshotSlot: inForceBoundary - 1,
		}, eraID,
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, inForcePool, rows[0].PoolKeyHash)
	require.True(t, rows[0].RewardAccountAutoVoteResolved)
	require.Equal(t, want, rows[0].RewardAccountAutoVote, "default vote")
}

// requireInForceRefund reaps at the boundary out of the snapshot's epoch and
// checks that only the reward account of seed got the pool's deposit.
func requireInForceRefund(
	t *testing.T,
	ldb ledgerdb.LedgerDB,
	eraID uint,
	seed byte,
	refunded bool,
) {
	t.Helper()
	engine := epochengine.New(
		epochengine.Config{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		inForceHost{ldb: ldb},
	)
	require.NoError(t, ldb.Run(
		ldb.Begin(t.Context(), true),
		func(txn ledgerdb.Txn) error {
			return engine.ApplyPoolReapRefunds(
				t.Context(), txn, inForceEpoch+1, inForceBoundary, eraID,
			)
		},
	))
	for account := range inForceVotes {
		want := uint64(0)
		if refunded && account == seed {
			want = testPoolDeposit
		}
		held, err := ldb.GetAccountByCredential(
			context.Background(), 0, inForceAccount(account), true, nil,
		)
		require.NoError(t, err)
		require.Equal(t, want, uint64(held.Reward), "refund to %#x", account)
	}
}

// TestCatchUpImportKeepsEarlierPoolHistory: dating the snapshot's parameters
// to the start of its epoch leaves every earlier answer as the kept history
// gives it, and importing the same snapshot again changes nothing.
func TestCatchUpImportKeepsEarlierPoolHistory(t *testing.T) {
	t.Parallel()
	setDB, set := inForceSetDB(t,
		&inForceSnapshot{params: inForceSeedOld},
		inForceSnapshot{params: inForceSeedNew, future: inForceSeedStaged},
		false, nil,
	)
	before, err := set.PoolHistory(inForcePool)
	require.NoError(t, err)
	cfg := snapshotConfig(t, newFixtureDB(t), inForceImportSlot, true, set)
	cfg.State.CertStateData = inForceCertState(t, inForceSnapshot{
		params: inForceSeedNew, future: inForceSeedStaged,
	})
	require.NoError(t, importLedgerStateForTest(t.Context(), cfg))
	after, err := set.PoolHistory(inForcePool)
	require.NoError(t, err)
	require.Len(t, after, len(before))

	for _, ldb := range []ledgerdb.LedgerDB{
		setDB, inForceSQLDB(t, setDB, set),
	} {
		for _, epoch := range []uint64{90, 91, 98, 99} {
			start := epoch * uint64(importTestEpochLength)
			require.Equal(t, inForceAccount(inForceSeedOld), inForceEffective(
				t, ldb, start, epoch, start+uint64(importTestEpochLength)-1,
			), "epoch %d", epoch)
		}
		require.Equal(t, inForceAccount(inForceSeedStaged), inForceEffective(
			t, ldb, inForceBoundary, inForceEpoch+1, inForceBoundary+999,
		), "the boundary adopts the staged parameters")
		for slot, seed := range map[uint64]byte{
			inForceGapSlot:        inForceSeedOld,
			inForceEpochStart - 2: inForceSeedOld,
			// The parameter cutoff of the first mark taken after the import.
			inForceEpochStart - 1: inForceSeedNew,
			inForceImportSlot:     inForceSeedStaged,
		} {
			vrf, found, err := ldb.GetPoolVrfKeyHashAtSlot(
				inForcePool, slot, nil,
			)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, inForceVrf(seed), vrf, "VRF key at slot %d", slot)
		}
	}
}

// TestCatchUpImportOfUnchangedPoolAddsNoHistory: a pool that kept its
// parameters across the gap already answers with them.
func TestCatchUpImportOfUnchangedPoolAddsNoHistory(t *testing.T) {
	t.Parallel()
	_, set := inForceSetDB(t,
		&inForceSnapshot{params: inForceSeedNew},
		inForceSnapshot{params: inForceSeedNew}, false, nil,
	)
	events, err := set.PoolHistory(inForcePool)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Equal(t, inForceGapSlot, events[0].Slot)
	require.Equal(t, inForceImportSlot, events[1].Slot)
}

// TestCatchUpImportMatchesCertificateHistory: the history a catch-up keeps was
// written from certificates, which list a pool's owners in their own order and
// carry the Leios key's possession proof a snapshot leaves out. Neither makes
// an unchanged pool one that changed in the gap, and a pool that did change
// keeps the proof of a key it kept.
func TestCatchUpImportMatchesCertificateHistory(t *testing.T) {
	t.Parallel()
	owners := []lcommon.AddrKeyHash{
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0x02}, 28)),
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0x01}, 28)),
	}
	port, hostname := uint32(3001), "relay.example"
	ip := net.IPv4(192, 0, 2, 1)
	key := &lcommon.LeiosKey{
		PublicKey:       bytes.Repeat([]byte{0x77}, 96),
		PossessionProof: bytes.Repeat([]byte{0x78}, 48),
	}
	certificate := func(margin *big.Rat) *lcommon.PoolRegistrationCertificate {
		return &lcommon.PoolRegistrationCertificate{
			CertType:      uint(lcommon.CertificateTypePoolRegistration),
			Operator:      lcommon.PoolKeyHash(inForcePool),
			VrfKeyHash:    lcommon.VrfKeyHash(inForceVrf(inForceSeedNew)),
			Pledge:        500_000_000,
			Cost:          340_000_000,
			Margin:        cbor.Rat{Rat: margin},
			RewardAccount: lcommon.AddrKeyHash(inForceAccount(inForceSeedNew)),
			PoolOwners:    owners,
			Relays: []lcommon.PoolRelay{
				{Type: 0, Port: &port, Ipv4: &ip},
				{Type: 1, Port: &port, Hostname: &hostname},
			},
			LeiosKey: key,
		}
	}
	for _, tc := range []struct {
		name    string
		margin  uint64
		cost    uint64
		changed bool
	}{
		{name: "unchanged", margin: 1, cost: 340_000_000},
		{name: "unchanged without a margin", cost: 340_000_000},
		{name: "changed cost", margin: 1, cost: 170_000_000, changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			margin := new(big.Rat).SetFrac(
				new(big.Int).SetUint64(tc.margin), big.NewInt(20),
			)
			set := openFixtureSet(t)
			cfg := snapshotConfig(
				t, newFixtureDB(t), inForceGapSlot, false, set,
			)
			cfg.State.CertStateData = inForceCertState(t, inForceSnapshot{})
			cfg = withImportLedgerDB(cfg)
			require.NoError(t, ImportLedgerState(t.Context(), cfg))
			require.NoError(t, cfg.LedgerDB.Run(
				nil, func(txn ledgerdb.Txn) error {
					return cfg.LedgerDB.ImportCertificates(
						&importedCommitteeTransaction{
							certs: []lcommon.Certificate{certificate(margin)},
						},
						ocommon.NewPoint(inForceGapSlot+1, make([]byte, 32)),
						txn,
					)
				},
			))

			present := false
			relayPort := uint16(3001)
			cfg.State.Epoch = inForceEpoch
			require.NoError(t, importPools(t.Context(), cfg, []ParsedPool{{
				PoolKeyHash: inForcePool, VrfKeyHash: inForceVrf(inForceSeedNew),
				Pledge: 500_000_000, Cost: tc.cost,
				MarginNum: tc.margin, MarginDen: 20,
				RewardAccount: inForceAccount(inForceSeedNew),
				// The ledger's set of owners is in key order.
				Owners: [][]byte{owners[1][:], owners[0][:]},
				Relays: []ParsedRelay{
					{Type: 0, Port: &relayPort, IPv4: []byte{192, 0, 2, 1}},
					{Type: 1, Port: &relayPort, Hostname: hostname},
				},
				MetadataPresent: &present, Deposit: testPoolDeposit,
				LeiosKeyPublic: key.PublicKey,
			}}, inForceImportSlot, nil))

			events, err := set.PoolHistory(inForcePool)
			require.NoError(t, err)
			if !tc.changed {
				require.Len(t, events, 2, "no entry for an unchanged pool")
				require.Equal(t, inForceImportSlot, events[1].Slot)
				return
			}
			require.Len(t, events, 3)
			inForce := events[1]
			require.Equal(t, inForceEpochStart-1, inForce.Slot)
			require.Equal(t, tc.cost, uint64(inForce.Registration.Cost))
			require.Equal(t, key.PossessionProof,
				[]byte(inForce.Registration.LeiosKeyPossessionProof))
			require.NotNil(t, inForce.Registration.LeiosKeyRegistrationEpoch)
		})
	}
}
