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

package utxoset_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func txIndexHash(seed byte) []byte { return bytes.Repeat([]byte{seed}, 32) }

// The transaction index survives a reopen, and a rollback drops the entries
// of the blocks it undoes while keeping the ones at and below its target.
func TestTxIndexSurvivesReopenAndRollsBack(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	set, err := utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)
	apply := func(slot uint64, entries ...ledger.TxIndexEntry) ocommon.Point {
		tip := ocommon.NewPoint(slot, txIndexHash(byte(slot)))
		for i := range entries {
			entries[i].Slot = slot
			entries[i].BlockHash = tip.Hash
		}
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{TxIndex: entries},
		))
		return tip
	}
	first := apply(100,
		ledger.TxIndexEntry{Hash: txIndexHash(0xa1), Type: 6, Valid: true},
		ledger.TxIndexEntry{
			Hash: txIndexHash(0xa2), BlockIndex: 1, Type: 6,
		},
	)
	second := apply(200,
		ledger.TxIndexEntry{Hash: txIndexHash(0xb1), Type: 7, Valid: true},
	)

	require.NoError(t, set.Close())
	set, err = utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })

	got, err := set.TxIndexEntry(txIndexHash(0xa2))
	require.NoError(t, err)
	require.Equal(t, &ledger.TxIndexEntry{
		Hash: txIndexHash(0xa2), BlockHash: first.Hash, Slot: 100,
		BlockIndex: 1, Type: 6, Valid: false,
	}, got)
	got, err = set.TxIndexEntry(txIndexHash(0xb1))
	require.NoError(t, err)
	require.Equal(t, &ledger.TxIndexEntry{
		Hash: txIndexHash(0xb1), BlockHash: second.Hash, Slot: 200,
		Type: 7, Valid: true,
	}, got)
	absent, err := set.TxIndexEntry(txIndexHash(0xcc))
	require.NoError(t, err)
	require.Nil(t, absent)

	// A read as of the first block does not see the second block's entry,
	// before any rollback runs.
	asOf, err := set.TxIndexEntryAt(txIndexHash(0xb1), 100)
	require.NoError(t, err)
	require.Nil(t, asOf)
	after, err := set.TxHashesAfterSlot(nil, 100)
	require.NoError(t, err)
	require.Equal(t, [][]byte{txIndexHash(0xb1)}, after)

	_, err = set.Rollback(first)
	require.NoError(t, err)
	gone, err := set.TxIndexEntry(txIndexHash(0xb1))
	require.NoError(t, err)
	require.Nil(t, gone, "the rollback keeps an entry of a block it undid")
	kept, err := set.TxIndexEntry(txIndexHash(0xa1))
	require.NoError(t, err)
	require.NotNil(t, kept, "the rollback dropped an entry at its target")
	require.Equal(t, first.Hash, kept.BlockHash)
}

// A set that first loads state from a metadata store indexes every
// transaction the store records as applied, with the block it names, and
// none the store only holds an identity row for.
func TestSetLoadsTheMetadataStoresAppliedTransactions(t *testing.T) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	applySlots(t, set, 8)
	db := releasedAt(t, slotPoint(8))
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	for _, tx := range []struct {
		hash, block []byte
		slot        uint64
		era, index  int
		valid       bool
	}{
		{txIndexHash(0x01), txIndexHash(0xf1), 5, 6, 0, true},
		{txIndexHash(0x02), txIndexHash(0xf1), 5, 6, 1, false},
		{txIndexHash(0x03), txIndexHash(0xf2), 7, 7, 0, true},
	} {
		_, err := testutil.ExecTransactionInsert(raw, `
INSERT INTO "transaction" (
    hash, block_hash, slot, type, valid, block_index
) VALUES (?, ?, ?, ?, ?, ?)`,
			tx.hash, tx.block, tx.slot, tx.era, tx.valid, tx.index,
		)
		require.NoError(t, err)
	}
	// A rolled-back transaction keeps its identity row and no application.
	_, err = raw.Exec(
		`INSERT INTO "transaction" (hash) VALUES (?)`, txIndexHash(0x04),
	)
	require.NoError(t, err)

	loaded, err := set.TxIndexLoaded()
	require.NoError(t, err)
	require.False(t, loaded)
	require.NoError(t, set.LoadLedgerState(t.Context(), dbadapter.New(db)))
	loaded, err = set.TxIndexLoaded()
	require.NoError(t, err)
	require.True(t, loaded)

	var got []ledger.TxIndexEntry
	require.NoError(t, set.EachTxIndexEntry(func(e ledger.TxIndexEntry) error {
		got = append(got, e)
		return nil
	}))
	require.Equal(t, []ledger.TxIndexEntry{
		{
			Hash: txIndexHash(0x01), BlockHash: txIndexHash(0xf1), Slot: 5,
			Type: 6, Valid: true,
		},
		{
			Hash: txIndexHash(0x02), BlockHash: txIndexHash(0xf1), Slot: 5,
			BlockIndex: 1, Type: 6,
		},
		{
			Hash: txIndexHash(0x03), BlockHash: txIndexHash(0xf2), Slot: 7,
			Type: 7, Valid: true,
		},
	}, got)

	// The load runs once: a row the store gains later is the ledger's to
	// index, not a second load's.
	_, err = testutil.ExecTransactionInsert(raw, `
INSERT INTO "transaction" (
    hash, block_hash, slot, type, valid, block_index
) VALUES (?, ?, 8, 7, TRUE, 0)`,
		txIndexHash(0x05), txIndexHash(0xf3),
	)
	require.NoError(t, err)
	require.NoError(t, set.LoadLedgerState(t.Context(), dbadapter.New(db)))
	late, err := set.TxIndexEntry(txIndexHash(0x05))
	require.NoError(t, err)
	require.Nil(t, late)
}

// An index row has hash-sized hashes. A store row that does not is refused,
// by the load and by a commit alike, and a refused load leaves the index
// unloaded so the next start reads the store again.
func TestTxIndexRefusesHashesOfTheWrongLength(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		hash, block []byte
	}{
		{"short transaction hash", txIndexHash(0x01)[:31], txIndexHash(0xf1)},
		{"long block hash", txIndexHash(0x01), append(txIndexHash(0xf1), 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			set := openRecoverySet(t, utxoset.Config{})
			applySlots(t, set, 8)
			tip := slotPoint(9)
			require.ErrorContains(t, set.ApplyLedgerChanges(
				&tip,
				ledger.LedgerChanges{TxIndex: []ledger.TxIndexEntry{{
					Hash: tc.hash, BlockHash: tc.block, Slot: 9, Valid: true,
				}}},
			), "transaction index")

			db := releasedAt(t, slotPoint(8))
			raw, err := dbtest.RawSQLiteMetadata(t, db)
			require.NoError(t, err)
			_, err = testutil.ExecTransactionInsert(raw, `
INSERT INTO "transaction" (
    hash, block_hash, slot, type, valid, block_index
) VALUES (?, ?, 5, 6, TRUE, 0)`,
				tc.hash, tc.block,
			)
			require.NoError(t, err)
			require.ErrorContains(
				t,
				set.LoadLedgerState(t.Context(), dbadapter.New(db)),
				"transaction index",
			)
			loaded, err := set.TxIndexLoaded()
			require.NoError(t, err)
			require.False(t, loaded)
		})
	}
}

func txIndexBackfillProgress(
	cursor, floor, index, slot uint64,
	hash []byte,
	complete bool,
) ledger.TxIndexBackfillProgress {
	return ledger.TxIndexBackfillProgress{
		Cursor:   cursor,
		Floor:    floor,
		Complete: complete,
		Lineage: &ledger.TxIndexBackfillLineage{
			Index: index,
			Slot:  slot,
			Hash:  hash,
		},
	}
}

// Historical rows and their next-block cursor commit together, survive a
// reopen, and do not enter the live rollback journal.
func TestTxIndexBackfillPersistsRowsAndProgressWithoutJournal(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	set, err := utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)

	first := ledger.TxIndexEntry{
		Hash: txIndexHash(0xd1), BlockHash: txIndexHash(0xf1), Slot: 40,
		BlockIndex: 3, Type: 6, Valid: true,
	}
	progress := txIndexBackfillProgress(
		12, 10, 11, 40, first.BlockHash, false,
	)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{first},
		progress,
		0,
	))
	changed, err := set.TxHashesAfterSlot(nil, 0)
	require.NoError(t, err)
	require.Empty(
		t,
		changed,
		"historical rows entered the live rollback journal",
	)

	require.NoError(t, set.Close())
	set, err = utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })

	got, err := set.TxIndexEntry(first.Hash)
	require.NoError(t, err)
	require.Equal(t, &first, got)
	gotProgress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Equal(t, &progress, gotProgress)
	require.Positive(t, set.DataBytes())

	progress.Complete = true
	require.NoError(t, set.MergeTxIndexBackfill(nil, progress, 0))
	gotProgress, err = set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.True(t, gotProgress.Complete)
}

// A live row with the same location is preserved, while a conflicting row
// aborts the entire batch: neither its earlier rows nor its cursor commit.
func TestTxIndexBackfillPreservesLiveRowsAndRejectsConflictsAtomically(
	t *testing.T,
) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	liveHash := txIndexHash(0xe1)
	livePoint := slotPoint(80)
	live := ledger.TxIndexEntry{
		Hash: liveHash, BlockHash: livePoint.Hash, Slot: livePoint.Slot,
		BlockIndex: 2, Type: 7, Valid: true,
	}
	require.NoError(t, set.ApplyLedgerChanges(
		&livePoint,
		ledger.LedgerChanges{TxIndex: []ledger.TxIndexEntry{live}},
	))

	firstProgress := txIndexBackfillProgress(
		5, 10, 4, 30, txIndexHash(0xf4), false,
	)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{live},
		firstProgress,
		0,
	))
	gotLive, err := set.TxIndexEntry(liveHash)
	require.NoError(t, err)
	require.Equal(t, &live, gotLive)

	newHash := txIndexHash(0xe2)
	conflict := live
	conflict.Slot++
	nextProgress := txIndexBackfillProgress(
		6, 10, 5, 40, txIndexHash(0xf5), false,
	)
	err = set.MergeTxIndexBackfill([]ledger.TxIndexEntry{
		{
			Hash: newHash, BlockHash: txIndexHash(0xf5), Slot: 40,
			Type: 7, Valid: true,
		},
		conflict,
	}, nextProgress, 0)
	require.ErrorIs(t, err, badgerutxo.ErrTxIndexBackfillConflict)

	notCommitted, err := set.TxIndexEntry(newHash)
	require.NoError(t, err)
	require.Nil(t, notCommitted, "a row before the conflict committed")
	gotProgress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Equal(t, &firstProgress, gotProgress)
	gotLive, err = set.TxIndexEntry(liveHash)
	require.NoError(t, err)
	require.Equal(t, &live, gotLive)
}

// A lineage reset clears historical rows and progress while preserving an
// identical row that live ledger application already owned.
func TestTxIndexBackfillResetPreservesLiveRows(t *testing.T) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	livePoint := slotPoint(20)
	live := ledger.TxIndexEntry{
		Hash: txIndexHash(
			0xe4,
		), BlockHash: livePoint.Hash, Slot: livePoint.Slot,
		Type: 7, Valid: true,
	}
	require.NoError(t, set.ApplyLedgerChanges(
		&livePoint,
		ledger.LedgerChanges{TxIndex: []ledger.TxIndexEntry{live}},
	))
	entry := ledger.TxIndexEntry{
		Hash: txIndexHash(0xe3), BlockHash: txIndexHash(0xf3), Slot: 30,
		Type: 7, Valid: true,
	}
	progress := txIndexBackfillProgress(
		4, 10, 3, 30, entry.BlockHash, true,
	)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{entry, live},
		progress,
		0,
	))

	require.NoError(t, set.ResetTxIndexBackfill())
	got, err := set.TxIndexEntry(entry.Hash)
	require.NoError(t, err)
	require.Nil(t, got)
	gotLive, err := set.TxIndexEntry(live.Hash)
	require.NoError(t, err)
	require.Equal(t, &live, gotLive)
	gotProgress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, gotProgress)
}

// When a normal ledger commit reaches a row historical backfill inserted, it
// takes ownership so a later lineage reset cannot remove live state.
func TestLiveTxIndexWriteTakesOwnershipFromBackfill(t *testing.T) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	point := slotPoint(30)
	entry := ledger.TxIndexEntry{
		Hash: txIndexHash(0xe5), BlockHash: point.Hash, Slot: point.Slot,
		Type: 7, Valid: true,
	}
	progress := txIndexBackfillProgress(
		4, 10, 3, 30, point.Hash, false,
	)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{entry},
		progress,
		0,
	))
	require.NoError(t, set.ApplyLedgerChanges(
		&point,
		ledger.LedgerChanges{TxIndex: []ledger.TxIndexEntry{entry}},
	))

	require.NoError(t, set.ResetTxIndexBackfill())
	got, err := set.TxIndexEntry(entry.Hash)
	require.NoError(t, err)
	require.Equal(t, &entry, got)
	gotProgress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, gotProgress)
}

// Taking a backfilled row into live ownership is itself journaled. Rolling
// that live block back restores the ownership marker, so a later lineage reset
// removes the historical row instead of leaving an orphan behind.
func TestLiveTxIndexOwnershipRollsBackToBackfill(t *testing.T) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	rollbackPoint := slotPoint(20)
	require.NoError(t, set.ApplyLedgerChanges(
		&rollbackPoint,
		ledger.LedgerChanges{},
	))
	point := slotPoint(30)
	entry := ledger.TxIndexEntry{
		Hash: txIndexHash(0xe6), BlockHash: point.Hash, Slot: point.Slot,
		Type: 7, Valid: true,
	}
	progress := txIndexBackfillProgress(
		4, 10, 3, 30, point.Hash, false,
	)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{entry},
		progress,
		0,
	))
	require.NoError(t, set.ApplyLedgerChanges(
		&point,
		ledger.LedgerChanges{TxIndex: []ledger.TxIndexEntry{entry}},
	))

	_, err := set.Rollback(rollbackPoint)
	require.NoError(t, err)
	require.NoError(t, set.ResetTxIndexBackfill())
	got, err := set.TxIndexEntry(entry.Hash)
	require.NoError(t, err)
	require.Nil(t, got)
}

// Durable progress is monotonic and tied to one retained-history floor and
// lineage. A stale worker cannot move it backwards or rewrite its floor.
func TestTxIndexBackfillRejectsStaleProgress(t *testing.T) {
	t.Parallel()
	set := openRecoverySet(t, utxoset.Config{})
	progress := txIndexBackfillProgress(
		5, 10, 4, 30, txIndexHash(0xf4), false,
	)
	require.NoError(t, set.MergeTxIndexBackfill(nil, progress, 0))

	for name, stale := range map[string]ledger.TxIndexBackfillProgress{
		"cursor moved backwards": txIndexBackfillProgress(
			4, 10, 3, 20, txIndexHash(0xf3), false,
		),
		"floor changed": txIndexBackfillProgress(
			6, 11, 5, 40, txIndexHash(0xf5), false,
		),
		"lineage changed at cursor": txIndexBackfillProgress(
			5, 10, 4, 30, txIndexHash(0xee), false,
		),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Error(t, set.MergeTxIndexBackfill(nil, stale, 0))
		})
	}
}
