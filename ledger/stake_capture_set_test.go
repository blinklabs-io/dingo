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

package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

const stakeCaptureEpochSlots = 100

// stakeCaptureHarness runs epoch-boundary captures through the node's LedgerDB
// over a live set, changing the ledger state between them.
type stakeCaptureHarness struct {
	t  testing.TB
	ls *LedgerState
	db *database.Database
	// mgr captures through spy, which counts the captures that read every
	// credential; full captures through a LedgerDB that has no stake capture.
	mgr  *snapshot.Manager
	spy  *captureSpy
	full *snapshot.Manager
	// deferred stages the stored stake inputs and writes them after the mark
	// the way the node does.
	deferred bool
	poolA    []byte
	poolB    []byte
	// keys are the stake credentials by name.
	keys map[string][]byte
	// outputs are the live outputs by name.
	outputs map[string]models.UtxoId
	next    byte
}

func newStakeCaptureHarness(t testing.TB, deferred bool) *stakeCaptureHarness {
	t.Helper()
	ls, db := newRewardCalculationTestLedger(t)
	spy := &captureSpy{stagingLedgerDB: stagingLedgerDB{
		LedgerDB: dbadapter.New(db), ls: ls,
	}}
	h := &stakeCaptureHarness{
		t: t, ls: ls, db: db, spy: spy,
		mgr: snapshot.NewManager(spy, newTestEventBus(t, nil), nil),
		full: snapshot.NewManager(
			noStakeCapture{ls.ledgerDB()}, newTestEventBus(t, nil), nil,
		),
		deferred: deferred,
		poolA:    bytes.Repeat([]byte{0xa1}, 28),
		poolB:    bytes.Repeat([]byte{0xb2}, 28),
		keys:     map[string][]byte{},
		outputs:  map[string]models.UtxoId{},
	}
	h.mgr.SetDeferRewardStakeInputs(deferred)
	h.full.SetDeferRewardStakeInputs(deferred)
	for i, name := range []string{
		"ownerA", "ownerA2", "ownerB", "d1", "d2", "d3", "d4", "d5", "d6", "d7",
	} {
		h.keys[name] = bytes.Repeat([]byte{byte(0x40 + i)}, 28)
	}
	h.registerPool(h.poolA, 10, "ownerA")
	h.registerPool(h.poolB, 10, "ownerB")
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, stakeCaptureEpochSlots, nil,
	))
	return h
}

func (h *stakeCaptureHarness) registration(
	pool []byte,
	slot uint64,
	owner string,
) *models.PoolRegistration {
	return &models.PoolRegistration{
		PoolKeyHash:   pool,
		AddedSlot:     slot,
		Pledge:        5_000_000,
		Cost:          340_000_000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: h.keys[owner],
		Owners: []models.PoolRegistrationOwner{
			{KeyHash: bytes.Clone(h.keys[owner])},
		},
	}
}

func (h *stakeCaptureHarness) registerPool(pool []byte, slot uint64, owner string) {
	h.t.Helper()
	require.NoError(h.t, fxImportPool(h.t, h.db, context.Background(), nil,
		&models.Pool{
			PoolKeyHash:   pool,
			VrfKeyHash:    make([]byte, 32),
			Pledge:        5_000_000,
			Cost:          340_000_000,
			Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
			RewardAccount: h.keys[owner],
		},
		h.registration(pool, slot, owner),
	))
}

func (h *stakeCaptureHarness) account(
	name string,
	pool []byte,
	reward uint64,
	active bool,
) models.Account {
	return models.Account{
		StakingKey: bytes.Clone(h.keys[name]), Pool: bytes.Clone(pool),
		Active: active, Reward: types.Uint64(reward), CreatedSlot: 1,
	}
}

// output returns an event that adds the live output name of amount lovelace
// staked to the credential cred.
func (h *stakeCaptureHarness) output(
	point ocommon.Point,
	name, cred string,
	amount uint64,
) UtxoEvent {
	h.t.Helper()
	h.next++
	id := models.UtxoId{Hash: bytes.Repeat([]byte{h.next}, 32), Idx: 0}
	h.outputs[name] = id
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x37}, lcommon.AddressHashSize), h.keys[cred],
	)
	require.NoError(h.t, err)
	encoded, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
		OutputAddress: addr, OutputAmount: amount,
	})
	require.NoError(h.t, err)
	return UtxoEvent{
		Point: point, Cause: UtxoChangeTransaction,
		Added: []UtxoOutput{{Ref: id, Cbor: encoded}},
	}
}

func (h *stakeCaptureHarness) spend(point ocommon.Point, name string) UtxoEvent {
	return UtxoEvent{
		Point: point, Cause: UtxoChangeTransaction,
		Removed: []models.UtxoId{h.outputs[name]},
	}
}

func stakeCapturePoint(slot uint64) ocommon.Point {
	hash := make([]byte, 32)
	binary.BigEndian.PutUint64(hash[len(hash)-8:], slot)
	return ocommon.NewPoint(slot, hash)
}

// block commits a block at slot that stages accounts and the UTxO events
// utxo builds.
func (h *stakeCaptureHarness) block(
	slot uint64,
	accounts []models.Account,
	utxo func(point ocommon.Point) []UtxoEvent,
) {
	h.t.Helper()
	point := stakeCapturePoint(slot)
	t, ok := h.t.(*testing.T)
	require.True(h.t, ok, "a block commits through the rollback harness")
	expiryRollbackBlock(t, h.ls, h.db, slot, func(txn *database.Txn) error {
		var changes []AccountChange
		for _, a := range accounts {
			a.AddedSlot = slot
			changes = append(changes, AccountChange{Slot: slot, Account: a})
		}
		if len(changes) > 0 {
			h.ls.stageLedgerChanges(txn, LedgerChanges{Accounts: changes})
		}
		if utxo != nil {
			h.ls.stageUtxoSet(txn, nil, utxo(point)...)
		}
		return nil
	})
}

// credit makes a credited reward round of epoch pay each of credits, which
// the account balances do not hold yet.
func (h *stakeCaptureHarness) credit(
	epoch uint64,
	pool []byte,
	credits map[string]uint64,
) {
	h.t.Helper()
	ldb := h.ls.ledgerDB()
	txn := h.db.Transaction(context.Background(), true)
	require.NoError(h.t, txn.Do(func(txn *database.Txn) error {
		var outputs []*models.RewardAccountOutput
		for name, amount := range credits {
			outputs = append(outputs, &models.RewardAccountOutput{
				Epoch: epoch, CredentialTag: 0, StakingKey: h.keys[name],
				PoolKeyHash: pool, RewardType: "member",
				Amount: types.Uint64(amount), Spendable: true,
				CapturedSlot: epoch*stakeCaptureEpochSlots + 1,
				BoundarySlot: epoch * stakeCaptureEpochSlots,
			})
		}
		if err := ldb.AddAppliedRewardCreditRound(models.RewardCreditRound{
			SnapshotEpoch: epoch, BoundarySlot: epoch * stakeCaptureEpochSlots,
		}, txn); err != nil {
			return err
		}
		return ldb.SaveRewardAccountOutputs(outputs, txn)
	}))
}

// noStakeCapture hides the stake capture of a LedgerDB, so the manager reads
// every credential.
type noStakeCapture struct{ ledgerdb.LedgerDB }

// captureSpy is the node's LedgerDB that counts the captures that had no base
// and so read every credential.
type captureSpy struct {
	stagingLedgerDB
	full int
	// deltas counts the captures stored as a change from the base, which the
	// snapshot manager does exactly when its read was incremental.
	deltas int
}

func (s *captureSpy) SaveRewardStakeInputDelta(
	epoch, capturedSlot, boundarySlot uint64,
	inputs []*models.RewardStakeInput,
	candidates []models.StakeCredentialRef,
	excludedPools [][]byte,
	txn ledgerdb.Txn,
) error {
	s.deltas++
	return s.stagingLedgerDB.SaveRewardStakeInputDelta(
		epoch, capturedSlot, boundarySlot, inputs, candidates, excludedPools, txn,
	)
}

func (s *captureSpy) BeginRewardStakeCapture(
	epoch uint64,
	expiryEpoch uint64,
	txn ledgerdb.Txn,
) (*models.RewardStakeCaptureBase, error) {
	base, err := s.stagingLedgerDB.BeginRewardStakeCapture(epoch, expiryEpoch, txn)
	if base == nil {
		s.full++
	}
	return base, err
}

// storedCapture is what a boundary capture stored for its epoch.
type storedCapture struct {
	Stakes    map[string]string
	Pools     map[string]string
	Snapshots map[string]string
	Header    string
}

func (h *stakeCaptureHarness) storedCapture(
	epoch uint64,
	txn ledgerdb.Txn,
) storedCapture {
	h.t.Helper()
	ldb := h.ls.ledgerDB()
	out := storedCapture{
		Stakes: map[string]string{}, Pools: map[string]string{},
		Snapshots: map[string]string{},
	}
	stakes, err := ldb.GetRewardStakeInputs(epoch, txn)
	require.NoError(h.t, err)
	for _, r := range stakes {
		out.Stakes[fmt.Sprintf("%x/%d/%x", r.PoolKeyHash, r.CredentialTag, r.StakingKey)] =
			fmt.Sprint(r.Stake, r.Owner, r.Registered)
	}
	pools, err := ldb.GetRewardPoolInputs(epoch, txn)
	require.NoError(h.t, err)
	for _, p := range pools {
		out.Pools[fmt.Sprintf("%x", p.PoolKeyHash)] = fmt.Sprint(
			p.DelegatedStake, p.OwnerStake, p.DelegatorCount,
		)
	}
	snaps, err := ldb.GetPoolStakeSnapshotsByEpoch(epoch, "mark", txn)
	require.NoError(h.t, err)
	for _, p := range snaps {
		out.Snapshots[fmt.Sprintf("%x", p.PoolKeyHash)] = fmt.Sprint(
			p.TotalStake, p.DelegatorCount,
		)
	}
	header, err := ldb.GetRewardSnapshot(epoch, "mark", txn)
	require.NoError(h.t, err)
	require.NotNil(h.t, header)
	out.Header = fmt.Sprint(
		header.TotalActiveStake, header.TotalPoolCount, header.TotalDelegators,
	)
	return out
}

func stakeCaptureEvent(epoch uint64) event.EpochTransitionEvent {
	slot := epoch * stakeCaptureEpochSlots
	return event.EpochTransitionEvent{
		PreviousEpoch:   epoch - 1,
		NewEpoch:        epoch,
		BoundarySlot:    slot,
		EpochNonce:      []byte{0x0a, 0x0b},
		ProtocolVersion: 7,
		SnapshotSlot:    slot - 1,
	}
}

// capture runs the boundary into epoch through mgr in a transaction it leaves
// open. beforeSnap stages changes ahead of the SNAP-point read, and afterSnap
// after it, as the rules that run after SNAP do.
func (h *stakeCaptureHarness) capture(
	mgr *snapshot.Manager,
	epoch uint64,
	beforeSnap, afterSnap func(txn *database.Txn),
) *database.Txn {
	h.t.Helper()
	slot := epoch * stakeCaptureEpochSlots
	evt := stakeCaptureEvent(epoch)
	txn := h.db.Transaction(context.Background(), true)
	if beforeSnap != nil {
		beforeSnap(txn)
	}
	require.NoError(h.t, mgr.ComputeEpochBoundarySnapshot(
		context.Background(), txn, evt,
	))
	if afterSnap != nil {
		afterSnap(txn)
	}
	require.NoError(h.t, h.ls.ledgerDB().SetEpoch(
		slot, epoch, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, stakeCaptureEpochSlots, txn,
	))
	require.NoError(h.t, mgr.CaptureEpochBoundarySnapshot(
		context.Background(), txn, evt,
	))
	if h.deferred {
		write, ok := mgr.TakeDeferredRewardStakeInputs(txn)
		require.True(h.t, ok, "the capture staged no stored inputs")
		require.NoError(h.t, write.Write(txn))
	}
	return txn
}

// boundary captures the stake at the boundary into epoch and requires what it
// stored to equal what the read of every credential stores in a transaction
// that sees the same state and is then abandoned.
func (h *stakeCaptureHarness) boundary(
	epoch uint64,
	beforeSnap, afterSnap func(txn *database.Txn),
) {
	h.t.Helper()
	scratch := h.capture(h.full, epoch, beforeSnap, afterSnap)
	want := h.storedCapture(epoch, scratch)
	require.NoError(h.t, scratch.Rollback())
	txn := h.capture(h.mgr, epoch, beforeSnap, afterSnap)
	require.NoError(h.t, txn.Commit())
	require.False(h.t, h.ls.utxoSetFailed.Load())
	require.Equal(h.t, want, h.storedCapture(epoch, nil),
		"the capture of epoch %d differs from the read of every credential", epoch)
}

// stored returns the stake of each credential, by name, the capture of epoch
// stored.
func (h *stakeCaptureHarness) stored(epoch uint64) map[string]uint64 {
	h.t.Helper()
	rows, err := h.ls.ledgerDB().GetRewardStakeInputs(epoch, nil)
	require.NoError(h.t, err)
	byKey := map[string]string{}
	for name, key := range h.keys {
		byKey[string(key)] = name
	}
	out := map[string]uint64{}
	for _, row := range rows {
		out[byKey[string(row.StakingKey)]] = uint64(row.Stake)
	}
	return out
}

// The stake an incremental capture stores equals the read of every credential
// in the same transaction, across UTxO moves, reward credits and withdrawals,
// delegation moves of existing accounts, unfolded reward credits, a pool
// retirement with its delegations cleared after SNAP, and a pool
// re-registration that changes its owner. The check every captured boundary
// of this package runs fails the test on a difference; the spy's counts show
// which captures were incremental, with the stored inputs written in the
// boundary transaction and, as the node does, after the mark.
func TestSetStakeCaptureEqualsTheFullRead(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred=%t", deferred), func(t *testing.T) {
			t.Parallel()
			testSetStakeCaptureEqualsTheFullRead(t, deferred)
		})
	}
}

func testSetStakeCaptureEqualsTheFullRead(t *testing.T, deferred bool) {
	h := newStakeCaptureHarness(t, deferred)
	ctx := context.Background()
	for _, a := range []models.Account{
		h.account("ownerA", h.poolA, 0, true),
		h.account("ownerB", h.poolB, 0, true),
		h.account("d1", h.poolA, 0, true),
		h.account("d2", h.poolA, 0, true),
		h.account("d3", h.poolB, 0, true),
		h.account("d4", h.poolB, 0, true),
		h.account("d5", h.poolA, 5_000_000, true),
		h.account("d6", h.poolA, 0, false),
	} {
		require.NoError(t, seedCreateAccount(t, h.db, ctx, nil, &a))
	}
	seed := stakeCapturePoint(5)
	require.NoError(t, h.ls.config.UtxoSet.ApplyUtxoChanges(nil, []UtxoEvent{
		h.output(seed, "ownerA", "ownerA", 9_000_000),
		h.output(seed, "d1", "d1", 50_000_000),
		h.output(seed, "d2", "d2", 30_000_000),
		h.output(seed, "d3", "d3", 20_000_000),
		h.output(seed, "d4", "d4", 10_000_000),
		h.output(seed, "d6", "d6", 4_000_000),
	}))

	h.boundary(1, nil, nil)
	require.Equal(t, uint64(1), uint64(h.spy.full),
		"the first capture has no base to start from")

	// A UTxO move, a credit and a withdrawal, and an account that changes
	// pool.
	h.block(110, nil, func(p ocommon.Point) []UtxoEvent {
		return []UtxoEvent{
			h.spend(p, "d1"), h.output(p, "d1b", "d2", 40_000_000),
		}
	})
	h.block(120, []models.Account{
		h.account("d3", h.poolB, 7_000_000, true),
		h.account("d5", h.poolA, 0, true),
		h.account("d4", h.poolA, 0, true),
	}, nil)
	h.credit(1, h.poolA, map[string]uint64{"d1": 11, "d4": 13})
	h.boundary(2, nil, nil)
	require.Equal(t, uint64(1), uint64(h.spy.full),
		"the second capture reads the changed credentials")
	stored := h.stored(2)
	require.Equal(t, uint64(70_000_000), stored["d2"])
	require.Equal(t, uint64(11), stored["d1"], "only its unfolded credit")
	require.Equal(t, uint64(7_000_000), stored["d3"]-20_000_000)

	// A new account, a deregistration and a UTxO change staged in the
	// boundary transaction ahead of the SNAP read, then the pool retiring with
	// its delegators' delegations cleared after it.
	fxRetirePool(t, h.db, h.poolB, 3, 250)
	h.boundary(3,
		func(txn *database.Txn) {
			point := stakeCapturePoint(290)
			h.ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 290, Account: h.account("d7", h.poolB, 0, true)},
				{Slot: 290, Account: h.account("d2", h.poolA, 0, false)},
			}})
			h.ls.stageUtxoSet(txn, nil,
				h.output(point, "d7", "d7", 3_000_000),
				h.spend(point, "d6"),
			)
		},
		func(txn *database.Txn) {
			cleared := h.account("d3", nil, 7_000_000, true)
			cleared2 := h.account("d7", nil, 0, true)
			h.ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 300, Account: cleared},
				{Slot: 300, Account: cleared2},
			}})
		},
	)
	require.Equal(t, uint64(1), uint64(h.spy.full))

	// The pool re-registers with another owner; the stored owner flags follow
	// it though no live row of the owners changed.
	reg := h.registration(h.poolA, 350, "ownerA2")
	fxReregisterPool(t, h.db, reg)
	h.block(360, []models.Account{
		h.account("ownerA2", h.poolA, 0, true),
	}, func(p ocommon.Point) []UtxoEvent {
		return []UtxoEvent{h.output(p, "ownerA2", "ownerA2", 6_000_000)}
	})
	h.boundary(4, nil, nil)
	h.boundary(5, nil, nil)
	require.Equal(t, uint64(1), uint64(h.spy.full))
	require.Equal(t, 4, h.spy.deltas, "every later capture was stored as a delta")
}

// A capture after a rollback reads every credential, and the captures after
// that are incremental again.
func TestSetStakeCaptureAfterARollbackReadsEveryCredential(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred=%t", deferred), func(t *testing.T) {
			t.Parallel()
			testSetStakeCaptureAfterARollbackReadsEveryCredential(t, deferred)
		})
	}
}

func testSetStakeCaptureAfterARollbackReadsEveryCredential(t *testing.T, deferred bool) {
	h := newStakeCaptureHarness(t, deferred)
	ctx := context.Background()
	for _, a := range []models.Account{
		h.account("ownerA", h.poolA, 0, true),
		h.account("d1", h.poolA, 0, true),
		h.account("d2", h.poolB, 0, true),
	} {
		require.NoError(t, seedCreateAccount(t, h.db, ctx, nil, &a))
	}
	seed := stakeCapturePoint(5)
	require.NoError(t, h.ls.config.UtxoSet.ApplyUtxoChanges(nil, []UtxoEvent{
		h.output(seed, "ownerA", "ownerA", 9_000_000),
		h.output(seed, "d1", "d1", 50_000_000),
		h.output(seed, "d2", "d2", 30_000_000),
	}))
	h.boundary(1, nil, nil)
	h.block(150, nil, nil)
	h.boundary(2, nil, nil)
	require.Equal(t, uint64(1), uint64(h.spy.full))
	h.block(210, []models.Account{h.account("d2", h.poolA, 0, true)}, nil)
	h.block(250, nil, nil)
	h.boundary(3, nil, nil)
	require.Equal(t, uint64(1), uint64(h.spy.full))

	// The rollback undoes the captures of epochs 2 and 3 and the change
	// between them.
	runRollbackRecompute(t, h.ls, h.db, 150)
	h.block(160, []models.Account{h.account("d1", h.poolB, 0, true)}, nil)
	h.boundary(2, nil, nil)
	require.Equal(t, uint64(2), uint64(h.spy.full),
		"the capture after a rollback reads every credential")
	h.block(250, []models.Account{h.account("d2", h.poolB, 0, true)}, nil)
	h.boundary(3, nil, nil)
	require.Equal(t, uint64(2), uint64(h.spy.full))
	h.block(310, []models.Account{h.account("d2", h.poolB, 1, true)}, nil)
	h.boundary(4, nil, nil)
	require.Equal(t, uint64(2), uint64(h.spy.full))

	// A rollback to a block after the capture of epoch 3 undoes the capture of
	// epoch 4, and the capture after it reads every credential.
	h.block(350, []models.Account{h.account("d2", h.poolA, 1, true)}, nil)
	runRollbackRecompute(t, h.ls, h.db, 310)
	h.block(360, nil, nil)
	h.boundary(4, nil, nil)
	require.Equal(t, uint64(3), uint64(h.spy.full),
		"a rollback of any depth makes the next capture read every credential")
	h.boundary(5, nil, nil)
	require.Equal(t, uint64(3), uint64(h.spy.full))

	// A rollback that leaves the capture of epoch 5 in place still makes the
	// next capture read every credential.
	h.block(510, nil, nil)
	h.block(520, []models.Account{h.account("d1", h.poolA, 2, true)}, nil)
	runRollbackRecompute(t, h.ls, h.db, 510)
	h.block(530, []models.Account{h.account("d2", h.poolB, 3, true)}, nil)
	h.boundary(6, nil, nil)
	require.Equal(t, uint64(4), uint64(h.spy.full),
		"a rollback after the capture makes the next one read every credential")
	h.boundary(7, nil, nil)
	require.Equal(t, uint64(4), uint64(h.spy.full))
}

// deferredBoundary captures the stake at the boundary into epoch the way the
// node does with its deferred snapshot hooks. The SNAP point runs the capture
// hook in the boundary transaction. When the hook leaves the mark to the
// background job, it is prepared on a pinned read after the boundary commits
// and written in a transaction of its own; otherwise the boundary captures it
// itself, the stake having been read incrementally at the SNAP point. It
// requires what it stored to equal the read of every credential at the SNAP
// point, and reports whether the mark was left to the background job.
func (h *stakeCaptureHarness) deferredBoundary(
	epoch uint64,
	beforeSnap, afterSnap func(txn *database.Txn),
) (backgroundRead bool) {
	h.t.Helper()
	ctx := context.Background()
	scratch := h.capture(h.full, epoch, beforeSnap, afterSnap)
	want := h.storedCapture(epoch, scratch)
	require.NoError(h.t, scratch.Rollback())

	evt := stakeCaptureEvent(epoch)
	txn := h.db.Transaction(ctx, true)
	if beforeSnap != nil {
		beforeSnap(txn)
	}
	deferred, err := h.mgr.DeferEpochBoundaryCapture(txn, evt)
	require.NoError(h.t, err)
	if afterSnap != nil {
		afterSnap(txn)
	}
	require.NoError(h.t, h.ls.ledgerDB().SetEpoch(
		evt.BoundarySlot, epoch, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, stakeCaptureEpochSlots, txn,
	))
	if !deferred {
		require.NoError(h.t, h.mgr.CaptureEpochBoundarySnapshot(ctx, txn, evt))
		inputs, ok := h.mgr.TakeDeferredRewardStakeInputs(txn)
		require.True(h.t, ok, "the capture staged no stored inputs")
		require.NoError(h.t, inputs.Write(txn))
		require.NoError(h.t, txn.Commit())
	} else {
		require.NoError(h.t, txn.Commit())
		snapshot := h.ls.ledgerDB().Begin(ctx, false)
		require.NoError(h.t, h.ls.pinSetReadsResult(snapshot, false))
		prepared, err := h.mgr.PrepareEpochBoundarySnapshot(ctx, snapshot, evt)
		snapshot.Release()
		require.NoError(h.t, err)
		write := h.ls.ledgerDB().Begin(ctx, true)
		require.NoError(h.t, prepared.Write(write))
		inputs, ok := h.mgr.TakeDeferredRewardStakeInputs(write)
		require.True(h.t, ok, "the mark staged no stored inputs")
		require.NoError(h.t, inputs.Write(write))
		require.NoError(h.t, write.Commit())
	}
	require.False(h.t, h.ls.utxoSetFailed.Load())
	require.Equal(h.t, want, h.storedCapture(epoch, nil),
		"the capture of epoch %d differs from the read of every credential", epoch)
	return deferred
}

// dirtyCredentials returns the credentials the set still marks as changed.
func (h *stakeCaptureHarness) dirtyCredentials() map[string]struct{} {
	h.t.Helper()
	reader, ok := h.ls.readSet(nil).(StakeCaptureReader)
	require.True(h.t, ok)
	out := map[string]struct{}{}
	kept, err := reader.ViewStakeCapture(func(v StakeCaptureView) error {
		refs, err := v.Dirty(0)
		for _, ref := range refs {
			out[string(ref.Key)] = struct{}{}
		}
		return err
	})
	require.NoError(h.t, err)
	require.True(h.t, kept)
	return out
}

// A boundary whose mark the node builds after the boundary commits begins and
// finishes its capture like one that builds it in the boundary transaction:
// the next boundary starts from the stored set and the changes it has read are
// dropped, instead of accumulating with no capture to drop them.
func TestSetStakeCaptureOfDeferredBoundariesChains(t *testing.T) {
	t.Parallel()
	h := newStakeCaptureHarness(t, true)
	ctx := context.Background()
	for _, a := range []models.Account{
		h.account("ownerA", h.poolA, 0, true),
		h.account("d1", h.poolA, 0, true),
		h.account("d2", h.poolB, 0, true),
	} {
		require.NoError(t, seedCreateAccount(t, h.db, ctx, nil, &a))
	}
	seed := stakeCapturePoint(5)
	require.NoError(t, h.ls.config.UtxoSet.ApplyUtxoChanges(nil, []UtxoEvent{
		h.output(seed, "ownerA", "ownerA", 9_000_000),
		h.output(seed, "d1", "d1", 50_000_000),
		h.output(seed, "d2", "d2", 30_000_000),
	}))

	require.True(t, h.deferredBoundary(1, nil, nil),
		"the first capture has no base, so the mark is read in the background")
	require.Equal(t, 1, h.spy.full)
	h.block(110, []models.Account{h.account("d1", h.poolB, 0, true)}, nil)
	require.False(t, h.deferredBoundary(2, nil, nil),
		"a capture with a base reads the changes at the SNAP point")
	h.block(210, []models.Account{h.account("d2", h.poolA, 0, true)}, nil)
	require.False(t, h.deferredBoundary(3, nil, nil))
	require.False(t, h.deferredBoundary(4, nil, nil))
	require.Equal(t, 1, h.spy.full,
		"every later deferred capture begins from the stored set of the one before")
	require.Equal(t, 3, h.spy.deltas, "and was stored as a change from it")
	require.Empty(t, h.dirtyCredentials(),
		"the changes of epochs 1 and 2 were read by a capture")

	// A pool retiring with its delegations cleared after SNAP is stored as at
	// SNAP, and the capture after it still begins from it.
	fxRetirePool(t, h.db, h.poolB, 5, 450)
	require.False(t, h.deferredBoundary(5, nil, func(txn *database.Txn) {
		h.ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 500, Account: h.account("d1", nil, 0, true)},
		}})
	}))
	require.False(t, h.deferredBoundary(6, nil, nil))
	require.Equal(t, 1, h.spy.full)
	require.Equal(t, 5, h.spy.deltas)
}

// poolRowsView is a capture view over a valid record whose pool rows are
// pools, or fail with err.
type poolRowsView struct {
	StakeCaptureView
	pools []models.RewardPoolLiveStake
	err   error
}

func (poolRowsView) Record() (StakeCaptureRecord, bool, error) {
	return StakeCaptureRecord{Epoch: 1, Valid: true}, true, nil
}
func (poolRowsView) RollbackSeq() (uint64, error)         { return 0, nil }
func (poolRowsView) StakeMarks() (map[uint64]bool, error) { return map[uint64]bool{1: true}, nil }
func (poolRowsView) HasStakeRows(uint64) (bool, error)    { return false, nil }
func (poolRowsView) Dirty(uint64) ([]models.StakeCredentialRef, error) {
	return nil, nil
}
func (v poolRowsView) Pools(uint64) ([]models.RewardPoolLiveStake, error) {
	return v.pools, v.err
}

// Pool rows that disagree with themselves are derived data, which the capture
// answers with a read of every credential and not an error; a failed read of
// the rows stays an error.
func TestSetStakeCaptureBaseOfCorruptPoolRows(t *testing.T) {
	t.Parallel()
	h := newStakeCaptureHarness(t, false)
	src, ok := h.ls.liveStakeSource(nil)
	require.True(t, ok)
	pool := bytes.Repeat([]byte{0xa1}, 28)
	for name, pools := range map[string][]models.RewardPoolLiveStake{
		"stake without delegators": {{PoolKeyHash: pool, Stake: 5}},
		"funded above delegators":  {{PoolKeyHash: pool, Stake: 5, Delegators: 1, Funded: 2}},
		"stake above int64":        {{PoolKeyHash: pool, Stake: 1 << 63, Delegators: 1}},
	} {
		_, _, err := src.captureBase(poolRowsView{pools: pools}, 2, 0)
		require.ErrorIs(t, err, errDerivedStakeRows, name)
	}
	_, _, err := src.captureBase(poolRowsView{pools: []models.RewardPoolLiveStake{
		{PoolKeyHash: pool, Stake: 5, Delegators: 1, Funded: 1},
	}}, 2, 0)
	require.NoError(t, err, "agreeing pool rows give a base")

	failure := errors.New("read failed")
	_, _, err = src.captureBase(poolRowsView{err: failure}, 2, 0)
	require.ErrorIs(t, err, failure)
	require.NotErrorIs(t, err, errDerivedStakeRows)
}
