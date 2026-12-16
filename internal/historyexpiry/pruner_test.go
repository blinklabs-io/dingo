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

package historyexpiry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testLedgerWindow struct {
	currentSlot     uint64
	stabilityWindow uint64
	err             error
}

func (w testLedgerWindow) CurrentSlot() (uint64, error) {
	if w.err != nil {
		return 0, w.err
	}
	return w.currentSlot, nil
}

func (w testLedgerWindow) StabilityWindow() uint64 {
	return w.stabilityWindow
}

func newTestDB(t *testing.T) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: "",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, dbtest.CloseDatabase(db))
	})
	return db
}

func insertTestBlock(
	t *testing.T,
	db *database.Database,
	slot uint64,
	hashByte byte,
) []byte {
	t.Helper()
	hash := bytes.Repeat([]byte{hashByte}, 32)
	// An explicit ID keeps BlockCreate from reading back the latest block,
	// which a test that expires blocks before inserting more would trip on.
	err := db.BlockCreate(models.Block{
		ID:     slot + 1,
		Slot:   slot,
		Hash:   hash,
		Cbor:   []byte{0x82, hashByte},
		Type:   1,
		Number: slot,
	}, nil)
	require.NoError(t, err)
	return hash
}

func TestPrunerExpiresBlocksOlderThanStabilityWindow(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	oldHash := insertTestBlock(t, db, 9, 0x09)
	boundaryHash := insertTestBlock(t, db, 10, 0x0a)
	recentHash := insertTestBlock(t, db, 11, 0x0b)

	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			currentSlot:     15,
			stabilityWindow: 5,
		},
		DB:        db,
		Frequency: time.Hour,
	})
	pruner.prune(context.Background())

	txn := db.BlobTxn(false)
	defer txn.Release()
	// db.Blob() is non-nil: database.New rejects a nil or typed-nil blob
	// store (database/database.go), so the nil-receiver branch of
	// blobStoreRef.blobStore that nilaway traces is unreachable for any
	// constructed database.
	//nolint:nilaway // database.New requires a non-nil blob store
	_, _, err := db.Blob().GetBlock(txn.Blob(), 9, oldHash)
	assert.ErrorIs(t, err, types.ErrHistoryExpired)
	_, _, err = db.Blob().GetBlock(txn.Blob(), 10, boundaryHash)
	assert.NoError(t, err)
	_, _, err = db.Blob().GetBlock(txn.Blob(), 11, recentHash)
	assert.NoError(t, err)
}

func TestPrunerSkipsWhenCurrentSlotWithinStabilityWindow(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hash := insertTestBlock(t, db, 1, 0x01)

	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			currentSlot:     5,
			stabilityWindow: 5,
		},
		DB:        db,
		Frequency: time.Hour,
	})
	pruner.prune(context.Background())

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, _, err := db.Blob().GetBlock(txn.Blob(), 1, hash)
	assert.NoError(t, err)
}

func TestPrunerSkipsAlreadyExpiredBlocks(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	firstHash := insertTestBlock(t, db, 1, 0x01)
	secondHash := insertTestBlock(t, db, 2, 0x02)

	_, _, err := db.PruneBlock(context.Background(), 1, firstHash)
	require.NoError(t, err)

	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			currentSlot:     10,
			stabilityWindow: 5,
		},
		DB:        db,
		Frequency: time.Hour,
	})
	pruner.prune(context.Background())

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, _, err = db.Blob().GetBlock(txn.Blob(), 2, secondHash)
	assert.ErrorIs(t, err, types.ErrHistoryExpired)
}

func TestPrunerStartValidation(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	tests := []struct {
		name string
		cfg  PrunerConfig
	}{
		{
			name: "invalid frequency",
			cfg: PrunerConfig{
				LedgerState: testLedgerWindow{},
				DB:          db,
			},
		},
		{
			name: "missing ledger",
			cfg: PrunerConfig{
				DB:        db,
				Frequency: time.Hour,
			},
		},
		{
			name: "missing database",
			cfg: PrunerConfig{
				LedgerState: testLedgerWindow{},
				Frequency:   time.Hour,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := NewPruner(tt.cfg).Start(context.Background())
			require.Error(t, err)
		})
	}
}

func TestPrunerStartStop(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{},
		DB:          db,
		Frequency:   time.Hour,
	})
	require.NoError(t, pruner.Start(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, pruner.Stop(ctx))
}

func TestPrunerHandlesCurrentSlotError(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hash := insertTestBlock(t, db, 1, 0x01)

	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			err: errors.New("slot clock unavailable"),
		},
		DB:        db,
		Frequency: time.Hour,
	})
	pruner.prune(context.Background())

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, _, err := db.Blob().GetBlock(txn.Blob(), 1, hash)
	assert.NoError(t, err)
}

func newTestPruner(db *database.Database, current, window uint64) *Pruner {
	return NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			currentSlot:     current,
			stabilityWindow: window,
		},
		DB:        db,
		Frequency: time.Hour,
	})
}

func blockIsExpired(
	t *testing.T,
	db *database.Database,
	slot uint64,
	hash []byte,
) bool {
	t.Helper()
	txn := db.BlobTxn(false)
	defer txn.Release()
	//nolint:nilaway // database.New requires a non-nil blob store
	_, _, err := db.Blob().GetBlock(txn.Blob(), slot, hash)
	if err != nil {
		require.ErrorIs(t, err, types.ErrHistoryExpired)
		return true
	}
	return false
}

// A pruner that restarts resumes from the durable cursor instead of walking
// the expired history again. An unexpired block planted below the cursor is
// only reachable by a rescan, so it staying unexpired shows the second round
// started at the cursor.
func TestPrunerResumesFromDurableCursorAfterRestart(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	insertTestBlock(t, db, 1, 0x01)
	insertTestBlock(t, db, 2, 0x02)
	newTestPruner(db, 10, 5).prune(context.Background())

	// Written below the cursor behind the pruner's back.
	planted := insertTestBlock(t, db, 0, 0x00)
	late := insertTestBlock(t, db, 3, 0x03)

	newTestPruner(db, 10, 5).prune(context.Background())

	assert.False(t, blockIsExpired(t, db, 0, planted),
		"a block below the cursor must not be revisited")
	assert.True(t, blockIsExpired(t, db, 3, late),
		"a newly eligible block above the cursor must be expired")
}

// A failed block stays in the next round's scan even after earlier blocks
// expire.
func TestPrunerCursorDoesNotPassFailedBlock(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	insertTestBlock(t, db, 1, 0x01)
	failing := insertTestBlock(t, db, 2, 0x02)
	insertTestBlock(t, db, 3, 0x03)

	p := newTestPruner(db, 10, 5)
	p.config.BeforeExpire = func(_ context.Context, slot uint64, _ []byte) error {
		if slot == 2 {
			return errors.New("indexer still needs the block")
		}
		return nil
	}
	p.prune(context.Background())
	assert.False(t, blockIsExpired(t, db, 2, failing))

	newTestPruner(db, 10, 5).prune(context.Background())
	assert.True(t, blockIsExpired(t, db, 2, failing),
		"the failed block must be retried by the next round")
}

// TestPrunerRepeatedRoundsSkipTombstonesAndFindNewlyEligible exercises a small
// initialized database across multiple prune rounds. The first round leaves
// tombstone keys in place; the second round must tolerate scanning them again,
// and a block inserted after that round must be discovered by a fresh scan.
func TestPrunerRepeatedRoundsSkipTombstonesAndFindNewlyEligible(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	oldHash := insertTestBlock(t, db, 1, 0x01)
	secondHash := insertTestBlock(t, db, 2, 0x02)
	newHash := insertTestBlock(t, db, 20, 0x14)
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 10, stabilityWindow: 5},
		DB:          db,
	})

	pruner.prune(context.Background())
	pruner.prune(context.Background())

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, _, err := db.Blob().GetBlock(txn.Blob(), 1, oldHash)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
	_, _, err = db.Blob().GetBlock(txn.Blob(), 2, secondHash)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
	_, _, err = db.Blob().GetBlock(txn.Blob(), 20, newHash)
	require.NoError(t, err)

	// A newly eligible block is found by the next independent range scan.
	thirdHash := insertTestBlock(t, db, 3, 0x03)
	pruner.prune(context.Background())
	txn2 := db.BlobTxn(false)
	defer txn2.Release()
	_, _, err = db.Blob().GetBlock(txn2.Blob(), 3, thirdHash)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
}

func TestPrunerCanceledBeforeScanDoesNotPrune(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hash := insertTestBlock(t, db, 1, 0x01)
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 10, stabilityWindow: 5},
		DB:          db,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pruner.prune(ctx)

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, _, err := db.Blob().GetBlock(txn.Blob(), 1, hash)
	require.NoError(t, err)
}

// The running pruner keeps the bound expired-history errors name up to date,
// so request paths never scan for it.
func TestPrunerRefreshesOldestRetainedSlot(t *testing.T) {
	db := newTestDB(t)
	insertTestBlock(t, db, 9, 0x09)
	insertTestBlock(t, db, 10, 0x0a)
	insertTestBlock(t, db, 11, 0x0b)
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{
			currentSlot:     15,
			stabilityWindow: 5,
		},
		DB:        db,
		Frequency: 10 * time.Millisecond,
	})
	require.NoError(t, pruner.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, pruner.Stop(ctx))
	})
	require.Eventually(t, func() bool {
		slot, ok := db.OldestRetainedSlot()
		return ok && slot == 10
	}, 5*time.Second, 10*time.Millisecond)
}

// A reader that has not yet read older block bodies, such as the IndexerDB
// writer, bounds expiry through Ceiling: nothing above it is expired, and
// nothing at all before the reader reports a position.
func TestPrunerStopsAtCeiling(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	read := insertTestBlock(t, db, 5, 0x05)
	unread := insertTestBlock(t, db, 7, 0x07)

	pruner := newTestPruner(db, 100, 5)
	pruner.config.Ceiling = func(context.Context) (uint64, bool, error) {
		return 0, false, nil
	}
	pruner.prune(t.Context())
	require.False(t, blockIsExpired(t, db, 5, read))
	require.False(t, blockIsExpired(t, db, 7, unread))

	pruner.config.Ceiling = func(context.Context) (uint64, bool, error) {
		return 6, true, nil
	}
	pruner.prune(t.Context())
	require.True(t, blockIsExpired(t, db, 5, read))
	require.False(t, blockIsExpired(t, db, 7, unread),
		"a block above the ceiling stays readable")
}

// The ledger's outputs live in the live UTxO set, so expiring one of its
// blocks reads nothing from a metadata store.
func TestPruneBlockOfTheLedgerReadsNoSQL(t *testing.T) {
	t.Parallel()
	guard := &dbtest.SQLRefusal{}
	db, err := dbtest.NewDatabaseWithOptions(t, dbtest.Options{
		Config:         &database.Config{DataDir: t.TempDir()},
		StatementGuard: guard,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	require.NoError(t, db.SetLiveUtxoSource(set))
	hash := insertTestBlock(t, db, 9, 0x09)
	guard.Arm()

	_, _, err = db.PruneBlock(context.Background(), 9, hash)
	require.NoError(t, err)
	require.True(t, blockIsExpired(t, db, 9, hash))
}

// A block a payload in use names is skipped however old, later blocks still
// expire, and the held block expires in a later round once nothing uses it.
func TestPrunerKeepsBlockHeldByActivePayload(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	heldHash := insertTestBlock(t, db, 8, 0x08)
	freeHash := insertTestBlock(t, db, 9, 0x09)
	var inUse atomic.Bool
	inUse.Store(true)
	var checked atomic.Int32
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Held: func(_ context.Context, slot uint64, _ []byte) (bool, error) {
			checked.Add(1)
			return slot == 8 && inUse.Load(), nil
		},
	})
	expired := func(slot uint64, hash []byte) bool {
		txn := db.BlobTxn(false)
		defer txn.Release()
		//nolint:nilaway // database.New requires a non-nil blob store
		_, _, err := db.Blob().GetBlock(txn.Blob(), slot, hash)
		return errors.Is(err, types.ErrHistoryExpired)
	}

	pruner.prune(context.Background())
	assert.False(t, expired(8, heldHash), "the held block is kept")
	assert.True(t, expired(9, freeHash), "later blocks still expire")

	inUse.Store(false)
	pruner.prune(context.Background())
	assert.True(
		t,
		expired(8, heldHash),
		"the block expires once nothing uses it",
	)
}

// A block that stays held costs a check each round, not a re-scan of the chain
// after it: the cursor moves past it, and a restarted pruner still finds the
// block held and expires it once nothing uses it.
func TestPrunerCursorAdvancesPastHeldBlocks(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	heldHash := insertTestBlock(t, db, 8, 0x08)
	for slot := uint64(9); slot <= 12; slot++ {
		insertTestBlock(t, db, slot, byte(slot))
	}
	var inUse atomic.Bool
	inUse.Store(true)
	var checked []uint64
	var mu sync.Mutex
	newHeldPruner := func() *Pruner {
		return NewPruner(PrunerConfig{
			LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
			DB:          db,
			Frequency:   time.Hour,
			Held: func(_ context.Context, slot uint64, _ []byte) (bool, error) {
				mu.Lock()
				defer mu.Unlock()
				checked = append(checked, slot)
				return slot == 8 && inUse.Load(), nil
			},
		})
	}

	newHeldPruner().prune(context.Background())
	pruner := newHeldPruner()
	require.EqualValues(t, 12, pruner.loadCursor(),
		"the cursor stops at the held block instead of passing it")
	assert.False(t, blockIsExpired(t, db, 8, heldHash))

	mu.Lock()
	checked = nil
	mu.Unlock()
	pruner.prune(context.Background())
	mu.Lock()
	assert.Equal(t, []uint64{8}, checked,
		"the second round checks the held block and nothing after it")
	mu.Unlock()

	// A pruner built after a restart reads the held block from the store.
	inUse.Store(false)
	newHeldPruner().prune(context.Background())
	assert.True(t, blockIsExpired(t, db, 8, heldHash))
	held, err := db.HistoryExpiryHeld()
	require.NoError(t, err)
	assert.Empty(t, held, "an expired block is no longer held")
}

// A held block that a rollback removed, or that expired another way, is
// dropped instead of failing every later round.
func TestPrunerDropsHeldBlockThatIsGone(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	freeHash := insertTestBlock(t, db, 9, 0x09)
	require.NoError(t, db.SetHistoryExpiryHeld([]database.HeldBlock{
		{Slot: 8, Hash: bytes.Repeat([]byte{0x08}, 32)},
	}))
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Held: func(context.Context, uint64, []byte) (bool, error) {
			return false, nil
		},
	})

	pruner.prune(context.Background())

	held, err := db.HistoryExpiryHeld()
	require.NoError(t, err)
	assert.Empty(t, held)
	assert.True(t, blockIsExpired(t, db, 9, freeHash),
		"blocks after the missing one still expire")
}

type rejectHeldBlocksStore struct {
	blob.BlobStore
	reject bool
	writes int
}

func (s *rejectHeldBlocksStore) Set(txn types.Txn, key, value []byte) error {
	if string(key) == types.ChainStateKeyPrefix+database.HistoryExpiryHeldKey {
		s.writes++
		if s.reject {
			return errors.New("held block write refused")
		}
	}
	return s.BlobStore.Set(txn, key, value)
}

// A failed write of the held blocks leaves the cursor where it was, so the
// blocks that were not recorded stay inside the next round's scan instead of
// being passed and never rechecked.
func TestPrunerKeepsCursorWhenHeldBlocksAreNotSaved(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	heldHash := insertTestBlock(t, db, 8, 0x08)
	insertTestBlock(t, db, 9, 0x09)
	store := &rejectHeldBlocksStore{BlobStore: db.Blob(), reject: true}
	_, drain := db.SetBlobStore(store)
	drain()
	t.Cleanup(func() {
		_, drain := db.SetBlobStore(store.BlobStore)
		drain()
	})
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Held: func(_ context.Context, slot uint64, _ []byte) (bool, error) {
			return slot == 8, nil
		},
	})
	pruner.prune(t.Context())
	require.Equal(t, 1, store.writes)
	held, err := db.HistoryExpiryHeld()
	require.NoError(t, err)
	require.Empty(t, held)
	assert.Zero(t, pruner.loadCursor(),
		"the cursor passed a block that was never recorded as held")

	store.reject = false
	pruner.prune(t.Context())
	require.Equal(t, 2, store.writes)
	held, err = db.HistoryExpiryHeld()
	require.NoError(t, err)
	require.Len(t, held, 1, "the block is recorded once the write succeeds")
	assert.False(t, blockIsExpired(t, db, 8, heldHash))
	assert.GreaterOrEqual(t, pruner.loadCursor(), uint64(8))
}

// BeforeExpire runs before its block expires, with the block still readable,
// and a block whose BeforeExpire fails is not expired.
func TestPrunerRunsBeforeExpireFirst(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	first := insertTestBlock(t, db, 5, 0x05)
	second := insertTestBlock(t, db, 7, 0x07)

	pruner := newTestPruner(db, 100, 5)
	var seen []uint64
	pruner.config.BeforeExpire = func(
		_ context.Context, slot uint64, hash []byte,
	) error {
		require.False(t, blockIsExpired(t, db, slot, hash),
			"BeforeExpire ran after its block expired")
		seen = append(seen, slot)
		if slot == 7 {
			return errors.New("refuse")
		}
		return nil
	}
	pruner.prune(t.Context())
	require.Equal(t, []uint64{5, 7}, seen)
	require.True(t, blockIsExpired(t, db, 5, first))
	require.False(t, blockIsExpired(t, db, 7, second),
		"a block whose BeforeExpire failed was expired")
}

// ExpireGuard spans both preparation and physical deletion, then releases.
// Feature workers therefore cannot re-index a block in the gap between them.
func TestPrunerHoldsExpireGuardThroughBlockDeletion(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hash := insertTestBlock(t, db, 5, 0x05)
	var guarded bool
	pruner := newTestPruner(db, 100, 5)
	pruner.config.ExpireGuard = func(
		_ context.Context,
		slot uint64,
		blockHash []byte,
	) (func(), error) {
		require.False(t, guarded)
		guarded = true
		return func() {
			require.True(t, blockIsExpired(t, db, slot, blockHash),
				"expiry guard released before physical deletion")
			guarded = false
		}, nil
	}
	pruner.config.BeforeExpire = func(
		_ context.Context,
		_ uint64,
		_ []byte,
	) error {
		require.True(t, guarded, "preparation ran outside the expiry guard")
		return nil
	}

	pruner.prune(t.Context())

	require.True(t, blockIsExpired(t, db, 5, hash))
	require.False(t, guarded, "expiry guard was not released")
}

// The ceiling is re-read for every block while the expiry guard is held. A
// backfill reset performed for one block can therefore lower the ceiling
// before the next block is prepared or deleted.
func TestPrunerRechecksCeilingUnderExpireGuard(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	first := insertTestBlock(t, db, 5, 0x05)
	second := insertTestBlock(t, db, 7, 0x07)
	pruner := newTestPruner(db, 100, 5)
	var guarded bool
	var ceiling atomic.Uint64
	ceiling.Store(7)
	pruner.config.ExpireGuard = func(
		context.Context, uint64, []byte,
	) (func(), error) {
		guarded = true
		return func() { guarded = false }, nil
	}
	var calls atomic.Int32
	pruner.config.Ceiling = func(context.Context) (uint64, bool, error) {
		if calls.Add(1) > 1 {
			require.True(t, guarded, "per-block ceiling read ran outside guard")
		}
		return ceiling.Load(), true, nil
	}
	pruner.config.BeforeExpire = func(
		_ context.Context, slot uint64, _ []byte,
	) error {
		if slot == 5 {
			ceiling.Store(5)
		}
		return nil
	}

	pruner.prune(t.Context())

	require.True(t, blockIsExpired(t, db, 5, first))
	require.False(t, blockIsExpired(t, db, 7, second))
	require.GreaterOrEqual(t, calls.Load(), int32(3))
}

// historyExpiryMetrics returns the dingo_history_expiry_* series in reg by
// name; the pruner's metrics have no labels.
func historyExpiryMetrics(
	t *testing.T,
	reg *prometheus.Registry,
) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, mf := range families {
		if !strings.HasPrefix(mf.GetName(), "dingo_history_expiry_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			switch {
			case m.GetGauge() != nil:
				out[mf.GetName()] = m.GetGauge().GetValue()
			case m.GetCounter() != nil:
				out[mf.GetName()] = m.GetCounter().GetValue()
			}
		}
	}
	return out
}

// TestPrunerReportsExpiryMetrics requires a pruner with a registerer to
// expose how far it has scanned, how many blocks it expired, and how many a
// payload in use holds back.
func TestPrunerReportsExpiryMetrics(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	insertTestBlock(t, db, 7, 0x07)
	insertTestBlock(t, db, 8, 0x08)
	insertTestBlock(t, db, 9, 0x09)
	insertTestBlock(t, db, 12, 0x0c)
	reg := prometheus.NewRegistry()
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Registerer:  reg,
		Held: func(_ context.Context, slot uint64, _ []byte) (bool, error) {
			return slot == 8, nil
		},
	})
	assert.Equal(t, map[string]float64{
		"dingo_history_expiry_cursor_slot":          0,
		"dingo_history_expiry_blocks_expired_total": 0,
		"dingo_history_expiry_held_blocks":          0,
	}, historyExpiryMetrics(t, reg), "present before the first round")

	pruner.prune(context.Background())

	assert.Equal(t, map[string]float64{
		"dingo_history_expiry_cursor_slot":          9,
		"dingo_history_expiry_blocks_expired_total": 2,
		"dingo_history_expiry_held_blocks":          1,
	}, historyExpiryMetrics(t, reg))

	// A pruner started on a fresh registry, as after a restart, reports the
	// saved cursor before its first round.
	reg2 := prometheus.NewRegistry()
	again := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Registerer:  reg2,
	})
	require.NoError(t, again.Start(context.Background()))
	require.NoError(t, again.Stop(context.Background()))
	assert.EqualValues(
		t, 9, historyExpiryMetrics(t, reg2)["dingo_history_expiry_cursor_slot"],
	)

	// A second pruner on the same registry, as after a live restore, shares
	// the series instead of failing to register them.
	require.NotPanics(t, func() {
		_ = NewPruner(PrunerConfig{
			LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
			DB:          db,
			Frequency:   time.Hour,
			Registerer:  reg,
		})
	})
	assert.EqualValues(
		t,
		2,
		historyExpiryMetrics(t, reg)["dingo_history_expiry_blocks_expired_total"],
	)
}

// TestPrunerCountsOnlyBlocksItExpires requires the expired counter to skip a
// held block that is no longer stored, as after a rollback removed it.
func TestPrunerCountsOnlyBlocksItExpires(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	freeHash := insertTestBlock(t, db, 9, 0x09)
	require.NoError(t, db.SetHistoryExpiryHeld([]database.HeldBlock{
		{Slot: 8, Hash: bytes.Repeat([]byte{0x08}, 32)},
	}))
	reg := prometheus.NewRegistry()
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Registerer:  reg,
		Held: func(context.Context, uint64, []byte) (bool, error) {
			return false, nil
		},
	})

	pruner.prune(context.Background())

	require.True(t, blockIsExpired(t, db, 9, freeHash))
	assert.EqualValues(
		t,
		1,
		historyExpiryMetrics(t, reg)["dingo_history_expiry_blocks_expired_total"],
	)
}

// TestPrunerLogsMetricsRegistrationFailure requires a registration failure
// other than a reused collector to be logged rather than dropped.
func TestPrunerLogsMetricsRegistrationFailure(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dingo_history_expiry_cursor_slot",
		Help: "a conflicting help string",
	})))
	var logs bytes.Buffer
	NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
		DB:          newTestDB(t),
		Logger:      slog.New(slog.NewTextHandler(&logs, nil)),
		Frequency:   time.Hour,
		Registerer:  reg,
	})
	assert.Contains(t, logs.String(), "failed to register metrics")
}

// TestPrunerStartLogsUnreadableHeldBlocks requires Start to log a failure to
// read the held blocks it reports.
func TestPrunerStartLogsUnreadableHeldBlocks(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryHeldKey, "not-a-held-entry", nil,
	))
	var logs bytes.Buffer
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 15, stabilityWindow: 5},
		DB:          db,
		Logger:      slog.New(slog.NewTextHandler(&logs, nil)),
		Frequency:   time.Hour,
		Registerer:  prometheus.NewRegistry(),
	})
	require.NoError(t, pruner.Start(context.Background()))
	require.NoError(t, pruner.Stop(context.Background()))
	assert.Contains(t, logs.String(), "failed to read held blocks")
}

// archiveFallbackStore serves a body for a block the store reports expired or
// missing, as an archive proxy wrapped around the local store does.
type archiveFallbackStore struct {
	blob.BlobStore
}

func (s *archiveFallbackStore) Unwrap() blob.BlobStore { return s.BlobStore }

func (s *archiveFallbackStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	cbor, meta, err := s.BlobStore.GetBlock(txn, slot, hash)
	if errors.Is(err, types.ErrHistoryExpired) ||
		errors.Is(err, types.ErrBlobKeyNotFound) {
		return []byte{0x82, hash[0]}, meta, nil
	}
	return cbor, meta, err
}

func installArchiveFallback(t *testing.T, db *database.Database) {
	t.Helper()
	store := &archiveFallbackStore{BlobStore: db.Blob()}
	_, drain := db.SetBlobStore(store)
	drain()
	t.Cleanup(func() {
		_, drain := db.SetBlobStore(store.BlobStore)
		drain()
	})
}

// TestPrunerCountsArchivedBlocksOnce requires a rescan below the cursor, as
// after a rollback lowers it, to leave the expired counter alone for blocks
// whose bodies now read back from an archive.
func TestPrunerCountsArchivedBlocksOnce(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	first := insertTestBlock(t, db, 7, 0x07)
	second := insertTestBlock(t, db, 9, 0x09)
	// A block inside the stability window keeps one block retained.
	insertTestBlock(t, db, 18, 0x12)
	reg := prometheus.NewRegistry()
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Registerer:  reg,
	})
	pruner.prune(context.Background())
	require.True(t, blockIsExpired(t, db, 7, first))
	require.True(t, blockIsExpired(t, db, 9, second))

	installArchiveFallback(t, db)
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey, "0", nil,
	))
	pruner.prune(context.Background())

	assert.EqualValues(
		t,
		2,
		historyExpiryMetrics(t, reg)["dingo_history_expiry_blocks_expired_total"],
	)
}

// TestPrunerCountsArchivedHeldBlockOnce requires a recheck of a held block
// that already expired, as after a failed save of the held blocks, to leave
// the expired counter alone when its body reads back from an archive.
func TestPrunerCountsArchivedHeldBlockOnce(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hash := insertTestBlock(t, db, 8, 0x08)
	NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
	}).prune(context.Background())
	require.True(t, blockIsExpired(t, db, 8, hash))
	require.NoError(t, db.SetHistoryExpiryHeld([]database.HeldBlock{
		{Slot: 8, Hash: hash},
	}))
	installArchiveFallback(t, db)
	reg := prometheus.NewRegistry()
	NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Registerer:  reg,
		Held: func(context.Context, uint64, []byte) (bool, error) {
			return false, nil
		},
	}).prune(context.Background())

	assert.Zero(
		t,
		historyExpiryMetrics(t, reg)["dingo_history_expiry_blocks_expired_total"],
	)
	held, err := db.HistoryExpiryHeld()
	require.NoError(t, err)
	assert.Empty(t, held)
}

// A round expires at most roundLimit blocks and reports more only when another
// block was due, so a backlog drains over bounded rounds.
func TestPrunerBoundsBlocksPerRound(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hashes := make(map[uint64][]byte)
	for slot := uint64(1); slot <= 5; slot++ {
		hashes[slot] = insertTestBlock(t, db, slot, byte(slot))
	}
	pruner := newTestPruner(db, 20, 5)
	pruner.roundLimit = 2

	expired := func() []uint64 {
		var ret []uint64
		for slot := uint64(1); slot <= 5; slot++ {
			if blockIsExpired(t, db, slot, hashes[slot]) {
				ret = append(ret, slot)
			}
		}
		return ret
	}

	assert.True(t, pruner.prune(context.Background()),
		"a round stopped at its bound with blocks due reports more")
	assert.Equal(t, []uint64{1, 2}, expired())
	assert.EqualValues(t, 2, pruner.loadCursor())

	assert.True(t, pruner.prune(context.Background()))
	assert.Equal(t, []uint64{1, 2, 3, 4}, expired())

	assert.False(t, pruner.prune(context.Background()),
		"a round that ran out of blocks reports no more")
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, expired())
}

// Expiring a held block whose payloads are no longer in use spends the same
// budget, and the held blocks it did not reach stay held.
func TestPrunerBoundsHeldRechecksPerRound(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	first := insertTestBlock(t, db, 1, 0x01)
	second := insertTestBlock(t, db, 2, 0x02)
	require.NoError(t, db.SetHistoryExpiryHeld([]database.HeldBlock{
		{Slot: 1, Hash: first},
		{Slot: 2, Hash: second},
	}))
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey, "3", nil,
	))
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Held: func(context.Context, uint64, []byte) (bool, error) {
			return false, nil
		},
	})
	pruner.roundLimit = 1

	assert.True(t, pruner.prune(context.Background()))
	assert.True(t, blockIsExpired(t, db, 1, first))
	assert.False(t, blockIsExpired(t, db, 2, second))
	held, err := db.HistoryExpiryHeld()
	require.NoError(t, err)
	require.Len(t, held, 1)
	assert.EqualValues(t, 2, held[0].Slot)

	assert.False(t, pruner.prune(context.Background()))
	assert.True(t, blockIsExpired(t, db, 2, second))
}

// After a round stopped at its bound the next starts after the backlog pause,
// never later than the frequency; otherwise it waits for the ticker.
func TestPrunerRoundSchedulesNextRound(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	for slot := uint64(1); slot <= 3; slot++ {
		insertTestBlock(t, db, slot, byte(slot))
	}
	pruner := newTestPruner(db, 20, 5)
	pruner.roundLimit = 2
	pruner.backlogDelay = time.Second

	assert.Equal(t, time.Second, pruner.round(context.Background()))
	assert.Zero(t, pruner.round(context.Background()))

	insertTestBlock(t, db, 4, 0x04)
	insertTestBlock(t, db, 5, 0x05)
	insertTestBlock(t, db, 6, 0x06)
	pruner.config.Frequency = time.Millisecond
	assert.Equal(t, time.Millisecond, pruner.round(context.Background()),
		"the backlog pause never exceeds the frequency")
}

// A held block still in use after the budget ran out is no reason for an
// early round: only a block that would be expired is.
func TestPrunerHeldInUseAfterBudgetIsNotBacklog(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	freed := insertTestBlock(t, db, 1, 0x01)
	stillHeld := insertTestBlock(t, db, 2, 0x02)
	require.NoError(t, db.SetHistoryExpiryHeld([]database.HeldBlock{
		{Slot: 1, Hash: freed},
		{Slot: 2, Hash: stillHeld},
	}))
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey, "3", nil,
	))
	pruner := NewPruner(PrunerConfig{
		LedgerState: testLedgerWindow{currentSlot: 20, stabilityWindow: 5},
		DB:          db,
		Frequency:   time.Hour,
		Held: func(_ context.Context, slot uint64, _ []byte) (bool, error) {
			return slot == 2, nil
		},
	})
	pruner.roundLimit = 1

	assert.False(t, pruner.prune(context.Background()))
	assert.True(t, blockIsExpired(t, db, 1, freed))
	assert.False(t, blockIsExpired(t, db, 2, stillHeld))
}

// Blocks that already expired do not move the cursor, so a bounded round
// rescans the ones after the last block it expired; every round still expires
// up to its bound, so the backlog drains.
func TestPrunerBoundedRoundsPassExpiredBlocks(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	hashes := make(map[uint64][]byte)
	for slot := uint64(1); slot <= 6; slot++ {
		hashes[slot] = insertTestBlock(t, db, slot, byte(slot))
	}
	for _, slot := range []uint64{2, 3} {
		_, _, err := db.PruneBlock(context.Background(), slot, hashes[slot])
		require.NoError(t, err)
	}
	pruner := newTestPruner(db, 20, 5)
	pruner.roundLimit = 1

	rounds := 0
	for pruner.prune(context.Background()) {
		rounds++
		require.Less(t, rounds, 10, "the backlog must drain")
	}
	for slot := uint64(1); slot <= 6; slot++ {
		assert.True(t, blockIsExpired(t, db, slot, hashes[slot]), slot)
	}
	assert.Equal(t, 3, rounds,
		"blocks 1, 4 and 5 each end a round at the bound; 6 ends the last")
}

// A round an error ended is no backlog: the next waits for the ticker, as
// before rounds were bounded.
func TestPrunerFailedRoundWaitsForTicker(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	for slot := uint64(1); slot <= 3; slot++ {
		insertTestBlock(t, db, slot, byte(slot))
	}
	pruner := newTestPruner(db, 20, 5)
	pruner.roundLimit = 1
	pruner.backlogDelay = time.Second
	pruner.config.BeforeExpire = func(context.Context, uint64, []byte) error {
		return errors.New("transient conflict")
	}

	assert.Zero(t, pruner.round(context.Background()))
}
