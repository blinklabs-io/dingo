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

package badgerutxo

import (
	"bytes"
	"encoding/binary"
	"testing"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func txIndexTestValue(slot uint64, blockHash []byte) []byte {
	value := make([]byte, TxIndexValueHeaderLen, TxIndexValueHeaderLen+hashLen)
	binary.BigEndian.PutUint64(value, slot)
	return append(value, blockHash...)
}

func TestBootstrapImportClearsTxIndexBackfillState(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	hash := bytes.Repeat([]byte{0x11}, hashLen)
	blockHash := bytes.Repeat([]byte{0x22}, hashLen)
	key := TxIndexKey(hash)
	value := txIndexTestValue(20, blockHash)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{{Key: key, Value: value}},
		TxIndexBackfillProgress{
			Cursor: 2,
			Floor:  10,
			Lineage: &TxIndexBackfillLineage{
				Index: 1,
				Slot:  20,
				Hash:  blockHash,
			},
		},
		0,
	))

	require.NoError(t, s.BootstrapImport(
		ocommon.Point{Slot: 30, Hash: bytes.Repeat([]byte{0x33}, hashLen)},
		func(func(Output) error) error { return nil },
	))

	_, ok, err := s.Row(key)
	require.NoError(t, err)
	require.False(t, ok)
	loaded, err := s.TxIndexLoaded()
	require.NoError(t, err)
	require.True(t, loaded)
	progress, err := s.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
	var owned bool
	require.NoError(t, s.view(func(txn *badger.Txn) error {
		_, owned, err = getRow(txn, txIndexBackfillOwnedKey(hash, value))
		return err
	}))
	require.False(t, owned)
}

func TestResetTxIndexBackfillRechecksOwnershipBeforeDelete(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	hash := bytes.Repeat([]byte{0x11}, hashLen)
	blockHash := bytes.Repeat([]byte{0x22}, hashLen)
	key := TxIndexKey(hash)
	backfilled := txIndexTestValue(20, blockHash)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{{Key: key, Value: backfilled}},
		TxIndexBackfillProgress{
			Cursor: 2,
			Floor:  10,
			Lineage: &TxIndexBackfillLineage{
				Index: 1,
				Slot:  20,
				Hash:  blockHash,
			},
		},
		0,
	))

	s.afterTxIndexBackfillOwnedScan = func() {
		s.afterTxIndexBackfillOwnedScan = nil
		require.NoError(t, s.update(func(txn *badger.Txn) error {
			if err := txn.Delete(txIndexBackfillOwnedKey(hash, backfilled)); err != nil {
				return err
			}
			return txn.Set(key, []byte("live"))
		}))
	}
	require.NoError(t, s.ResetTxIndexBackfill())

	value, ok, err := s.Row(key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("live"), value)
	progress, err := s.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
}

func txIndexTestPoint(slot uint64, b byte) ocommon.Point {
	return ocommon.Point{Slot: slot, Hash: bytes.Repeat([]byte{b}, hashLen)}
}

func applyTxIndexTestTips(t *testing.T, s *Store, tips ...ocommon.Point) {
	t.Helper()
	for _, tip := range tips {
		_, err := s.ApplyBatch(&tip, []Change{{Point: tip}})
		require.NoError(t, err)
	}
}

func txIndexTestRow(b byte, at ocommon.Point) TxIndexBackfillRow {
	return TxIndexBackfillRow{
		Key:   TxIndexKey(bytes.Repeat([]byte{b}, hashLen)),
		Value: txIndexTestValue(at.Slot, at.Hash),
	}
}

func requireTxIndexBackfillOwned(
	t *testing.T, s *Store, row TxIndexBackfillRow, want bool,
) {
	t.Helper()
	var owned bool
	require.NoError(t, s.view(func(txn *badger.Txn) error {
		var err error
		_, owned, err = getRow(
			txn, txIndexBackfillOwnedKey(row.Key[1:], row.Value),
		)
		return err
	}))
	require.Equal(t, want, owned, "ownership marker of %x", row.Key[1:])
}

// A backfill that read its block before a rollback must not write the block's
// rows: the rollback may have taken the block off the ledger's chain.
func TestMergeTxIndexBackfillRefusesRowsReadBeforeRollback(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	p1, p2 := txIndexTestPoint(10, 0x01), txIndexTestPoint(20, 0x02)
	applyTxIndexTestTips(t, s, p1, p2)

	guard, err := s.TxIndexBackfillGuard()
	require.NoError(t, err)
	require.True(t, guard.HasTip)
	require.Equal(t, p2, guard.Tip)
	_, err = s.Rollback(p1)
	require.NoError(t, err)

	row := txIndexTestRow(0x11, p2)
	progress := TxIndexBackfillProgress{
		Cursor: 2,
		Floor:  p2.Slot,
		Lineage: &TxIndexBackfillLineage{
			Index: 1, Slot: p2.Slot, Hash: p2.Hash,
		},
	}
	err = s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{row}, progress, guard.RollbackSeq,
	)
	require.ErrorIs(t, err, ErrTxIndexBackfillStale)
	_, found, err := s.Row(row.Key)
	require.NoError(t, err)
	require.False(t, found)
	requireTxIndexBackfillOwned(t, s, row, false)
	stored, err := s.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, stored, "a refused merge leaves the progress alone")

	// Progress alone carries no row, so it is not refused.
	progress = TxIndexBackfillProgress{
		Cursor: 2,
		Floor:  p1.Slot,
		Lineage: &TxIndexBackfillLineage{
			Index: 1, Slot: p1.Slot, Hash: p1.Hash,
		},
	}
	require.NoError(t, s.MergeTxIndexBackfill(nil, progress, guard.RollbackSeq))

	fresh, err := s.TxIndexBackfillGuard()
	require.NoError(t, err)
	require.NotEqual(t, guard.RollbackSeq, fresh.RollbackSeq)
	require.Equal(t, p1, fresh.Tip)
	row = txIndexTestRow(0x11, p1)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{row}, progress, fresh.RollbackSeq,
	))
	requireTxIndexBackfillOwned(t, s, row, true)
}

// A rollback removes the backfill rows of the blocks it leaves: after its
// point, and at its point's slot under another hash. A row live apply has
// since replaced keeps its value and loses only the ownership marker.
func TestRollbackRemovesTxIndexBackfillRowsAfterPoint(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	p1, p2, p3 := txIndexTestPoint(10, 0x01), txIndexTestPoint(20, 0x02),
		txIndexTestPoint(30, 0x03)
	applyTxIndexTestTips(t, s, p1, p2, p3)

	below := txIndexTestRow(0x11, p1)
	atPoint := txIndexTestRow(0x12, p2)
	sibling := txIndexTestRow(0x13, txIndexTestPoint(20, 0x04))
	after := txIndexTestRow(0x14, p3)
	replaced := txIndexTestRow(0x15, p3)
	guard, err := s.TxIndexBackfillGuard()
	require.NoError(t, err)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{below, atPoint, sibling, after, replaced},
		TxIndexBackfillProgress{
			Cursor: 4,
			Floor:  p1.Slot,
			Lineage: &TxIndexBackfillLineage{
				Index: 3, Slot: p3.Slot, Hash: p3.Hash,
			},
		},
		guard.RollbackSeq,
	))
	live := txIndexTestValue(p2.Slot, p2.Hash)
	require.NoError(t, s.update(func(txn *badger.Txn) error {
		return txn.Set(replaced.Key, live)
	}))

	_, err = s.Rollback(p2)
	require.NoError(t, err)

	for _, kept := range []TxIndexBackfillRow{below, atPoint} {
		value, found, err := s.Row(kept.Key)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, kept.Value, value)
		requireTxIndexBackfillOwned(t, s, kept, true)
	}
	for _, gone := range []TxIndexBackfillRow{sibling, after} {
		_, found, err := s.Row(gone.Key)
		require.NoError(t, err)
		require.False(t, found, "row of %x", gone.Key[1:])
		requireTxIndexBackfillOwned(t, s, gone, false)
	}
	value, found, err := s.Row(replaced.Key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, live, value)
	requireTxIndexBackfillOwned(t, s, replaced, false)
}

// A store that stopped after a rollback moved its tip but before the rollback
// removed the backfill rows after it removes them when it resumes.
func TestResumeRollbackRemovesTxIndexBackfillRowsAfterTip(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	p1 := txIndexTestPoint(10, 0x01)
	applyTxIndexTestTips(t, s, p1)

	after := txIndexTestRow(0x14, txIndexTestPoint(30, 0x03))
	guard, err := s.TxIndexBackfillGuard()
	require.NoError(t, err)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{after},
		TxIndexBackfillProgress{Cursor: 1},
		guard.RollbackSeq,
	))

	resumed, err := s.ResumeRollback()
	require.NoError(t, err)
	require.False(t, resumed)
	_, found, err := s.Row(after.Key)
	require.NoError(t, err)
	require.False(t, found)
	requireTxIndexBackfillOwned(t, s, after, false)
}
