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
	"context"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// electingRegistrationQuery is the window one registration lookup asked for.
type electingRegistrationQuery struct {
	epochStart, endedEpoch, snapshotSlot uint64
}

// countingVrfKeyHashStore is the ledger's LedgerDB with the registration
// lookup that resolves a legacy snapshot's VRF key recorded.
type countingVrfKeyHashStore struct {
	ledgerdb.LedgerDB
	lookups atomic.Int64
	query   atomic.Pointer[electingRegistrationQuery]
	// onLookup runs inside the lookup, after the caller has captured its memo
	// generation and before it stores the result.
	onLookup func()
}

func (s *countingVrfKeyHashStore) GetPoolRegistrationsEffectiveForEpoch(
	poolKeyHashes []lcommon.PoolKeyHash,
	epochStartSlot uint64,
	endedEpoch uint64,
	snapshotSlot uint64,
	txn ledgerdb.Txn,
) ([]models.PoolRegistration, error) {
	s.lookups.Add(1)
	s.query.Store(&electingRegistrationQuery{
		epochStart:   epochStartSlot,
		endedEpoch:   endedEpoch,
		snapshotSlot: snapshotSlot,
	})
	if s.onLookup != nil {
		s.onLookup()
	}
	return s.LedgerDB.GetPoolRegistrationsEffectiveForEpoch(
		poolKeyHashes, epochStartSlot, endedEpoch, snapshotSlot, txn,
	)
}

// Registration slots on either side of the parameter cutoff (999) of the
// snapshot newElectingVrfMemoLedger returns, which is captured at 1500.
const (
	memoCutoffRegistrationSlot = 900
	memoFreshRegistrationSlot  = 1_200
)

func seedMemoRegistration(
	t *testing.T,
	ls *LedgerState,
	key lcommon.Blake2b256,
	slot uint64,
) {
	t.Helper()
	pool := lcommon.PoolKeyHash{1}
	seedPoolRegistrationAtSlot(t, ls.db, pool[:], key[:], slot)
}

func newElectingVrfMemoLedger(
	t *testing.T,
	store *countingVrfKeyHashStore,
	tipSlot uint64,
) (*LedgerState, []models.Epoch, electingSnapshot) {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := newEligibilityTestLedgerOnDB(t, nil, db)
	store.LedgerDB = ls.ledgerDB()
	ls.ldb = store
	epochCache := []models.Epoch{{
		EpochId:       5,
		StartSlot:     1_000,
		LengthInSlots: 1_000_000,
		SlotLength:    1,
		EraId:         eras.ShelleyEraDesc.Id,
	}}
	ls.epochCache = epochCache
	ls.currentTip = ochainsync.Tip{Point: ocommon.Point{Slot: tipSlot}}
	ls.publishSnapshotsLocked()
	return ls, epochCache, electingSnapshot{
		epoch:      5,
		kind:       models.PoolStakeSnapshotTypeMark,
		epochCache: epochCache,
		row:        &models.PoolStakeSnapshot{CapturedSlot: 1_500},
	}
}

func lookupElectingVrf(
	t *testing.T,
	ls *LedgerState,
	epochCache []models.Epoch,
	snap electingSnapshot,
) lcommon.Blake2b256 {
	t.Helper()
	hash, ok, err := ls.electingVrfKeyHashFromSnapshotWithContext(
		context.Background(),
		lcommon.PoolKeyHash{1},
		epochCache,
		snap,
	)
	require.NoError(t, err)
	require.True(t, ok)
	return hash
}

func TestElectingVrfKeyHashMemoizedBelowStableBound(t *testing.T) {
	t.Parallel()
	want := lcommon.Blake2b256{7}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, want, memoCutoffRegistrationSlot)

	first := lookupElectingVrf(t, ls, epochCache, snap)
	second := lookupElectingVrf(t, ls, epochCache, snap)

	assert.Equal(t, want, first)
	assert.Equal(t, first, second)
	assert.Equal(
		t,
		int64(1),
		store.lookups.Load(),
		"repeat lookup hit the store",
	)
	assert.Equal(t, &electingRegistrationQuery{
		epochStart:   1_000,
		endedEpoch:   5,
		snapshotSlot: 1_500,
	}, store.query.Load())
}

func TestElectingVrfKeyHashEarliestFallbackMemoized(t *testing.T) {
	t.Parallel()
	want := lcommon.Blake2b256{8}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, want, memoFreshRegistrationSlot)
	seedMemoRegistration(
		t, ls, lcommon.Blake2b256{9}, memoFreshRegistrationSlot+100,
	)

	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, int64(1), store.lookups.Load())
}

func TestElectingVrfKeyHashUsesSnapshotKey(t *testing.T) {
	t.Parallel()
	elected := lcommon.Blake2b256{8}
	current := lcommon.Blake2b256{9}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, current, memoCutoffRegistrationSlot)
	snap.row.VrfKeyHash = elected[:]

	assert.Equal(t, elected, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(
		t,
		int64(0),
		store.lookups.Load(),
		"snapshot key queried current registration",
	)
}

func TestElectingVrfKeyHashUsesUnchangedSnapshotKey(t *testing.T) {
	t.Parallel()
	current := lcommon.Blake2b256{9}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, current, memoCutoffRegistrationSlot)
	snap.row.VrfKeyHash = current[:]

	assert.Equal(t, current, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(
		t,
		int64(0),
		store.lookups.Load(),
		"snapshot key queried current registration",
	)
}

func TestElectingVrfKeyHashLegacySnapshotUsesRegistration(t *testing.T) {
	t.Parallel()
	cutoff := lcommon.Blake2b256{9}
	fresh := lcommon.Blake2b256{10}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, cutoff, memoCutoffRegistrationSlot)
	seedMemoRegistration(t, ls, fresh, memoFreshRegistrationSlot)

	assert.Equal(t, cutoff, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, int64(1), store.lookups.Load())
}

func TestElectingVrfKeyHashNotMemoizedWithinStabilityWindow(t *testing.T) {
	t.Parallel()
	want := lcommon.Blake2b256{9}
	store := &countingVrfKeyHashStore{}
	// Tip is only 100 slots past the capture slot, inside the window.
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_600)
	seedMemoRegistration(t, ls, want, memoCutoffRegistrationSlot)

	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, int64(2), store.lookups.Load())
}

// A rollback that lands while a lookup is between reading the store and
// storing its answer must not let that pre-rollback answer into the memo.
func TestElectingVrfKeyHashLookupInFlightAcrossClearNotMemoized(t *testing.T) {
	t.Parallel()
	want := lcommon.Blake2b256{10}
	store := &countingVrfKeyHashStore{}
	ls, epochCache, snap := newElectingVrfMemoLedger(t, store, 1_000_000)
	seedMemoRegistration(t, ls, want, memoCutoffRegistrationSlot)
	var cleared atomic.Bool
	store.onLookup = func() {
		if cleared.CompareAndSwap(false, true) {
			ls.electingVrfMemo.clear()
		}
	}

	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(t, want, lookupElectingVrf(t, ls, epochCache, snap))
	assert.Equal(
		t,
		int64(2),
		store.lookups.Load(),
		"a lookup that straddled a clear repopulated the memo",
	)
}

func seedElectingVrfMemo(ls *LedgerState) electingVrfMemoKey {
	key := electingVrfMemoKey{pool: lcommon.PoolKeyHash{1}, cutoffSlot: 1}
	ls.electingVrfMemo.put(
		ls.electingVrfMemo.currentGeneration(),
		key,
		lcommon.Blake2b256{11},
	)
	return key
}

// Fork resolution and recovery rewinds roll the ledger back without a peer
// rollback event, so invalidation must happen in the ledger rollback itself.
func TestElectingVrfMemoClearedByLedgerRollback(t *testing.T) {
	t.Parallel()
	fixture := newChainsyncRollbackFixture(t)
	key := seedElectingVrfMemo(fixture.ls)

	require.NoError(
		t,
		fixture.ls.rollback(context.Background(), fixture.ancestorTip.Point),
	)

	_, hit := fixture.ls.electingVrfMemo.get(key)
	assert.False(t, hit, "memo entry survived a ledger rollback")
}

func TestElectingVrfMemoKeptByNoOpRollback(t *testing.T) {
	t.Parallel()
	fixture := newChainsyncRollbackFixture(t)
	key := seedElectingVrfMemo(fixture.ls)

	require.NoError(
		t,
		fixture.ls.rollback(context.Background(), fixture.ls.currentTip.Point),
	)

	_, hit := fixture.ls.electingVrfMemo.get(key)
	assert.True(t, hit, "a rollback to the current tip cleared the memo")
}
