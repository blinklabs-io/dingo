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

package snapshot

import (
	"bytes"
	"context"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

const incrementalEpochLength = 1000

// incrementalScenario drives real epoch-boundary captures against a SQLite
// store with every incremental read checked against the read of every
// credential taken in the same transaction.
type incrementalScenario struct {
	t     testing.TB
	db    *database.Database
	mgr   *Manager
	pools [][]byte
	utxo  map[int]types.UtxoKey
	// fullReads counts the boundaries whose capture read every credential.
	fullReads uint64
}

func newIncrementalScenario(t testing.TB) *incrementalScenario {
	t.Helper()
	db := setupTestDB(t)
	for epoch := range uint64(20) {
		require.NoError(t, db.SetEpoch(
			epoch*incrementalEpochLength, epoch, nil, nil, nil, nil,
			eras.ConwayEraDesc.Id, 1, incrementalEpochLength, nil,
		))
	}
	mgr := NewManager(dbadapter.New(db), event.NewEventBus(nil, nil), nil)
	s := &incrementalScenario{t: t, db: db, mgr: mgr, utxo: map[int]types.UtxoKey{}}
	for i := range 5 {
		s.pools = append(s.pools, bytes.Repeat([]byte{0x70 + byte(i)}, 28))
	}
	return s
}

func (s *incrementalScenario) cred(i int) []byte {
	return bytes.Repeat([]byte{0xa0 + byte(i)}, 28)
}

func (s *incrementalScenario) registerPool(i int, slot uint64, owners ...int) {
	s.t.Helper()
	reg := &models.PoolRegistration{
		PoolKeyHash: s.pools[i], AddedSlot: slot, Pledge: 1, Cost: 340000000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: bytes.Repeat([]byte{0xee}, 28),
	}
	for _, owner := range owners {
		reg.Owners = append(reg.Owners, models.PoolRegistrationOwner{KeyHash: s.cred(owner)})
	}
	pool := &models.Pool{
		PoolKeyHash: s.pools[i], VrfKeyHash: make([]byte, 32), Pledge: 1,
		Cost: 340000000, Margin: reg.Margin, RewardAccount: reg.RewardAccount,
	}
	require.NoError(s.t, s.db.ImportPool(context.Background(), nil, pool, reg))
}

// account writes credential i's account: delegated to pool (-1 for none),
// registered or not, holding reward.
func (s *incrementalScenario) account(i, pool int, active bool, reward uint64, slot uint64) {
	s.t.Helper()
	account := &models.Account{
		StakingKey: s.cred(i), AddedSlot: slot, Active: active,
		Reward: types.Uint64(reward),
	}
	if pool >= 0 {
		account.Pool = s.pools[pool]
	}
	require.NoError(s.t, s.db.Metadata().ImportAccount(account, nil))
}

// newAccount registers a credential through the writer the block pipeline
// uses, which updates the live stake rows; account only seeds a row.
func (s *incrementalScenario) newAccount(i, pool int, active bool, slot uint64, stake uint64) {
	s.t.Helper()
	account := &models.Account{
		StakingKey: s.cred(i), AddedSlot: slot, Active: active,
	}
	if pool >= 0 {
		account.Pool = s.pools[pool]
	}
	require.NoError(s.t, s.db.CreateAccount(context.Background(), nil, account))
	s.addUtxo(i, slot, stake)
}

func (s *incrementalScenario) addUtxo(i int, slot uint64, amount uint64) {
	s.t.Helper()
	txID := bytes.Repeat([]byte{byte(i + 1)}, 32)
	txID[0] = byte(slot)
	txID[1] = byte(slot >> 8)
	require.NoError(s.t, s.db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId: txID, OutputIdx: uint32(i), StakingKey: s.cred(i),
		Amount: types.Uint64(amount), AddedSlot: slot,
	}))
	s.utxo[i] = types.UtxoKey{TxId: txID, OutputIdx: uint32(i)}
}

func (s *incrementalScenario) spendUtxo(i int, slot uint64) {
	s.t.Helper()
	require.NoError(s.t, s.db.MarkUtxosDeletedAtSlot(
		context.Background(), nil, []types.UtxoKey{s.utxo[i]}, slot,
	))
}

// boundary captures the mark snapshot of epoch, running after (the POOLREAP
// step) between the SNAP read and the persist, as the rollover does.
func (s *incrementalScenario) boundary(
	epoch uint64,
	after func(txn *database.Txn, slot uint64),
) {
	s.t.Helper()
	slot := epoch * incrementalEpochLength
	evt := event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1, NewEpoch: epoch, BoundarySlot: slot,
		EpochNonce: []byte{0x01, 0x02}, ProtocolVersion: 9,
		SnapshotSlot: slot - 1,
	}
	txn := s.db.Transaction(context.Background(), true)
	require.NoError(s.t, s.mgr.ComputeEpochBoundarySnapshot(context.Background(), txn, evt))
	// An incremental read is compared with the read of every credential taken
	// before the boundary's later steps change the aggregate.
	var full *StakeDistribution
	if pending := s.mgr.pendingBoundary; pending != nil &&
		pending.distribution.Incremental == nil {
		s.fullReads++
	}
	if pending := s.mgr.pendingBoundary; pending != nil &&
		pending.distribution.Incremental != nil {
		var err error
		full, err = s.mgr.verifyIncrementalDistribution(
			context.Background(), txn, evt, pending.distribution,
		)
		require.NoError(s.t, err)
	}
	if after != nil {
		after(txn, slot)
	}
	require.NoError(s.t, s.mgr.CaptureEpochBoundarySnapshot(context.Background(), txn, evt))
	if deferred, ok := s.mgr.TakeDeferredRewardStakeInputs(txn); ok {
		require.NoError(s.t, deferred.Write(txn))
	}
	if full != nil {
		require.NoError(s.t, s.mgr.verifyStoredBoundarySet(txn, evt, full))
	}
	require.NoError(s.t, txn.Commit())
}

// Every cause that moves a stake input, across many epochs, is captured from
// the changed credentials alone and stored exactly as the read of every
// credential stores it.
func TestIncrementalCaptureMatchesFullCapture(t *testing.T) {
	t.Parallel()
	s := newIncrementalScenario(t)
	const creds = 24
	s.registerPool(0, 10, 0)
	s.registerPool(1, 10, 1)
	s.registerPool(2, 10)
	s.registerPool(4, 10)
	for i := range creds {
		pool := i % 3
		if i >= 20 && i <= 22 {
			// Three credentials delegate to a pool that is not registered
			// yet.
			pool = 3
		}
		s.account(i, pool, true, 0, 20)
		s.addUtxo(i, 30, 1_000_000*uint64(i+1))
	}
	// A registered delegator with no stake yet.
	s.account(30, 0, true, 0, 20)
	// Two credentials delegate to a pool that retires with its delegations
	// left in place.
	s.account(25, 4, true, 0, 40)
	s.account(26, 4, true, 0, 40)
	s.addUtxo(25, 30, 4_000_000)
	s.addUtxo(26, 30, 5_000_000)
	// The first capture has no previous set to be measured against.
	s.boundary(1, nil)
	require.Equal(t, uint64(1), s.fullReads)

	// Nothing changed.
	s.boundary(2, nil)
	require.Equal(t, uint64(1), s.fullReads)

	// UTxO moves: a credential gains an output, another spends its own.
	s.addUtxo(4, 2100, 7_000_000)
	s.spendUtxo(5, 2200)
	s.addUtxo(30, 2300, 5)
	s.boundary(3, nil)

	// Rewards credited and withdrawn.
	require.NoError(t, s.db.Metadata().AddAccountRewardByCredential(
		0, s.cred(6), 900_000, 3100, []byte("credit-a"), nil,
	))
	require.NoError(t, s.db.Metadata().AddAccountRewardByCredential(
		0, s.cred(7), 50, 3200, []byte("credit-b"), nil,
	))
	require.NoError(t, s.db.Metadata().ApplyAccountRewardWithdrawal(
		0, s.cred(6), 400_000, 3300, bytes.Repeat([]byte{0x99}, 32), nil,
	))
	// A reward round credited but not yet folded into the live rows.
	require.NoError(t, s.db.Metadata().SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{{SnapshotEpoch: 3, BoundarySlot: 3000}}, nil,
	))
	for _, i := range []int{18, 19} {
		require.NoError(t, s.db.Metadata().SaveRewardAccountOutputs(
			[]*models.RewardAccountOutput{{
				Epoch: 3, StakingKey: s.cred(i), PoolKeyHash: s.pools[i%3],
				RewardType: "member", Amount: types.Uint64(700_000 + uint64(i)),
				Spendable: true, CapturedSlot: 3000, BoundarySlot: 3000,
			}}, nil,
		))
	}
	s.boundary(4, nil)

	// The round leaves the pending index with no write to the live rows.
	require.NoError(t, s.db.Metadata().SetPendingRewardCreditRounds(nil, nil))
	s.boundary(5, nil)

	// New delegators, a registered credential with no delegation and an
	// unregistered one holding stake.
	s.newAccount(31, 2, true, 4100, 2_000_000)
	s.newAccount(32, -1, true, 4150, 3_000_000)
	s.newAccount(33, 0, false, 4200, 4_000_000)
	s.newAccount(34, 1, true, 4250, 5_000_000)
	s.boundary(6, nil)

	// A pool re-registered with other owners, the old owner among the
	// pool's delegators, and the pool its delegators named earlier registered.
	s.registerPool(0, 5100, 3, 12)
	s.registerPool(3, 5100)
	s.boundary(7, nil)

	require.NoError(t, s.db.Metadata().RetirePools(nil, [][]byte{s.pools[4]}, 8, 7300))
	s.boundary(8, nil)

	// A pool retires and is reaped between the SNAP read and the persist.
	require.NoError(t, s.db.Metadata().RetirePools(nil, [][]byte{s.pools[2]}, 9, 7500))
	s.boundary(9, func(txn *database.Txn, slot uint64) {
		require.NoError(t, s.db.Metadata().ClearDelegationsToRetiredPool(
			s.pools[2], slot, txn.Metadata(),
		))
	})
	s.boundary(10, nil)

	// All of it at once, then a rollback across the captures.
	s.addUtxo(13, 10100, 3_000_000)
	s.newAccount(35, 1, true, 10200, 6_000_000)
	s.newAccount(36, 0, true, 10300, 7_000_000)
	s.boundary(11, nil)
	require.Equal(t, uint64(1), s.fullReads,
		"every later capture read only what changed")

	require.NoError(t, s.db.DeleteRewardStateAfterSlot(10*incrementalEpochLength, nil))
	s.addUtxo(16, 11100, 1_234_567)
	s.boundary(11, nil)
	require.Equal(t, uint64(2), s.fullReads,
		"a capture whose previous set was rolled back reads every credential")
	s.boundary(12, nil)
	require.Equal(t, uint64(2), s.fullReads)
}

func TestIncrementalCaptureRestoresInputsForRepairedPool(t *testing.T) {
	t.Parallel()
	s := newIncrementalScenario(t)
	s.registerPool(0, 10)
	// The active pool's legacy registration is missing its margin. It stays
	// in the mark distribution while its delegators are excluded from rewards.
	require.NoError(t, s.db.ImportPool(
		t.Context(), nil,
		&models.Pool{PoolKeyHash: s.pools[1]},
		&models.PoolRegistration{
			PoolKeyHash:   s.pools[1],
			AddedSlot:     10,
			RewardAccount: bytes.Repeat([]byte{0xee}, 28),
		},
	))
	s.newAccount(0, 0, true, 20, 5_000_000)
	s.newAccount(1, 1, true, 20, 7_000_000)
	// The new registration becomes effective after the first capture. It
	// changes neither the delegator's live stake nor the pool's active status.
	s.registerPool(1, 1100)
	s.boundary(2, nil)
	previous, err := s.db.Metadata().GetRewardStakeInputs(2, nil)
	require.NoError(t, err)
	require.Len(t, previous, 1)
	require.Equal(t, s.cred(0), previous[0].StakingKey)

	s.boundary(3, nil)
	require.EqualValues(t, 1, s.fullReads)
	pools, err := s.db.Metadata().GetRewardPoolInputs(3, nil)
	require.NoError(t, err)
	require.Len(t, pools, 2)
	inputs, err := s.db.Metadata().GetRewardStakeInputs(3, nil)
	require.NoError(t, err)
	require.Len(t, inputs, 2)
	for _, input := range inputs {
		if bytes.Equal(input.StakingKey, s.cred(1)) {
			require.Equal(t, s.pools[1], input.PoolKeyHash)
			require.EqualValues(t, 7_000_000, input.Stake)
			return
		}
	}
	t.Fatal("repaired pool's delegator is missing from reward inputs")
}

// A capture that stages its stake inputs for the boundary's later write over
// a base a capture without deferral finalized keeps reading the changes
// alone: the write stores them as a delta and finalizes the next base.
func TestDeferredStakeInputsStayIncremental(t *testing.T) {
	t.Parallel()
	s := newIncrementalScenario(t)
	s.registerPool(0, 10)
	for i := range 4 {
		s.account(i, 0, true, 0, 20)
		s.addUtxo(i, 30, 1_000_000*uint64(i+1))
	}
	s.boundary(1, nil)
	s.boundary(2, nil)
	require.Equal(t, uint64(1), s.fullReads)

	s.mgr.SetDeferRewardStakeInputs(true)
	for epoch := uint64(3); epoch <= 6; epoch++ {
		s.addUtxo(1, epoch*incrementalEpochLength-100, 7_000_000+epoch)
		s.boundary(epoch, nil)
	}
	require.Equal(t, uint64(1), s.fullReads,
		"every deferred boundary reads only the changes")
}

// deferredBoundary captures the mark snapshot of epoch as the node does with
// its deferred snapshot hooks, over the SQL store: a capture with a base reads
// the changes at the SNAP point and the boundary captures the snapshot itself,
// and one without leaves the full read to a job after the boundary commits.
// It reports whether that job ran.
func (s *incrementalScenario) deferredBoundary(epoch uint64) (backgroundRead bool) {
	s.t.Helper()
	ctx := context.Background()
	slot := epoch * incrementalEpochLength
	evt := event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1, NewEpoch: epoch, BoundarySlot: slot,
		EpochNonce: []byte{0x01, 0x02}, ProtocolVersion: 9,
		SnapshotSlot: slot - 1,
	}
	txn := s.db.Transaction(ctx, true)
	deferred, err := s.mgr.DeferEpochBoundaryCapture(txn, evt)
	require.NoError(s.t, err)
	if !deferred {
		require.NoError(s.t, s.mgr.CaptureEpochBoundarySnapshot(ctx, txn, evt))
		if inputs, ok := s.mgr.TakeDeferredRewardStakeInputs(txn); ok {
			require.NoError(s.t, inputs.Write(txn))
		}
		require.NoError(s.t, txn.Commit())
		return false
	}
	require.NoError(s.t, txn.Commit())
	read := s.db.Transaction(ctx, false)
	prepared, err := s.mgr.PrepareEpochBoundarySnapshot(ctx, read, evt)
	require.NoError(s.t, err)
	require.NoError(s.t, read.Rollback())
	write := s.db.Transaction(ctx, true)
	require.NoError(s.t, prepared.Write(write))
	if inputs, ok := s.mgr.TakeDeferredRewardStakeInputs(write); ok {
		require.NoError(s.t, inputs.Write(write))
	}
	require.NoError(s.t, write.Commit())
	return true
}

// Over the SQL store, the boundaries after a deferred full read start from its
// stored set and read only the changes at the SNAP point, with no job to read
// every credential.
func TestDeferredBoundariesChainOverTheSQLStore(t *testing.T) {
	t.Parallel()
	s := newIncrementalScenario(t)
	s.registerPool(0, 10)
	for i := range 4 {
		s.account(i, 0, true, 0, 20)
		s.addUtxo(i, 30, 1_000_000*uint64(i+1))
	}
	s.mgr.SetDeferRewardStakeInputs(true)
	require.True(t, s.deferredBoundary(1),
		"the first capture has no base")
	for epoch := uint64(2); epoch <= 5; epoch++ {
		s.addUtxo(1, epoch*incrementalEpochLength-100, 7_000_000+epoch)
		require.False(t, s.deferredBoundary(epoch),
			"epoch %d has a base and reads only the changes", epoch)
	}
	for epoch := uint64(1); epoch <= 5; epoch++ {
		inputs, err := s.db.Metadata().GetRewardStakeInputs(epoch, nil)
		require.NoError(t, err)
		require.Len(t, inputs, 4, "epoch %d", epoch)
	}
}
