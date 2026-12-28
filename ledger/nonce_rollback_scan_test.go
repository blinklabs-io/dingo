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
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// scanBatchRollbackTo is the reference: every call reads every change.
func scanBatchRollbackTo(batch *utxoSetBatch) *uint64 {
	var to *uint64
	lower := func(slot uint64) {
		if to == nil || slot < *to {
			to = &slot
		}
	}
	if batch.rollbackTo != nil {
		lower(batch.rollbackTo.Slot)
	}
	for _, c := range batch.changes {
		if c.Cause == UtxoChangeRollback {
			lower(c.Point.Slot)
		}
	}
	return to
}

// A read must not revisit changes an earlier read already saw: the cost of a
// staged epoch-state read must not grow with the UTxO changes staged before it.
func TestBatchRollbackToDoesNotRescanReadChanges(t *testing.T) {
	t.Parallel()
	batch := &utxoSetBatch{changes: make([]UtxoEvent, 64)}
	require.Nil(t, batchRollbackTo(batch))
	// Edit an entry the first read already passed. A read that rescans the
	// changes sees the rollback; one that keeps its result does not.
	batch.changes[3] = UtxoEvent{
		Cause: UtxoChangeRollback, Point: ocommon.Point{Slot: 7},
	}
	require.Nil(
		t, batchRollbackTo(batch),
		"batchRollbackTo rescanned changes it had already read",
	)
	// A change staged after the read is still seen.
	batch.changes = append(batch.changes, UtxoEvent{
		Cause: UtxoChangeRollback, Point: ocommon.Point{Slot: 9},
	})
	got := batchRollbackTo(batch)
	require.NotNil(t, got)
	require.Equal(t, uint64(9), *got)
}

// A savepoint restore drops the rollback slot a read found among the changes
// staged after the mark, including once more changes are staged.
func TestBatchRollbackToAfterSavepointRestore(t *testing.T) {
	t.Parallel()
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1, changes: make([]UtxoEvent, 2)}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
	}
	require.Nil(t, batchRollbackTo(batch))
	restore := ls.markUtxoSetBatch(txn)
	batch.changes = append(batch.changes, UtxoEvent{
		Cause: UtxoChangeRollback, Point: ocommon.Point{Slot: 5},
	})
	got := batchRollbackTo(batch)
	require.NotNil(t, got)
	require.Equal(t, uint64(5), *got)
	restore()
	batch.changes = append(batch.changes, make([]UtxoEvent, 3)...)
	require.Nil(
		t, batchRollbackTo(batch),
		"rollback staged after the savepoint survived its restore",
	)
}

func TestBatchRollbackToMatchesFullScan(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7956, 1))
	for range 500 {
		batch := &utxoSetBatch{}
		if rng.IntN(3) == 0 {
			batch.rollbackTo = &ocommon.Point{Slot: rng.Uint64N(50)}
		}
		for range rng.IntN(12) {
			n := rng.IntN(5)
			for range n {
				ev := UtxoEvent{Cause: UtxoChangeTransaction}
				if rng.IntN(4) == 0 {
					ev = UtxoEvent{
						Cause: UtxoChangeRollback,
						Point: ocommon.Point{Slot: rng.Uint64N(50)},
					}
				}
				batch.changes = append(batch.changes, ev)
			}
			if rng.IntN(5) == 0 {
				batch.rollbackTo = &ocommon.Point{Slot: rng.Uint64N(50)}
			}
			require.Equal(
				t, scanBatchRollbackTo(batch), batchRollbackTo(batch),
			)
		}
		// A repeated read returns the same result.
		require.Equal(t, scanBatchRollbackTo(batch), batchRollbackTo(batch))
	}
}

// BenchmarkBatchRollbackToStagedReads reads the rollback slot once per staged
// transaction, as the epoch-state reads of a validating block do.
func BenchmarkBatchRollbackToStagedReads(b *testing.B) {
	for _, txs := range []int{1000, 4000} {
		b.Run(fmt.Sprintf("txs=%d", txs), func(b *testing.B) {
			for b.Loop() {
				batch := &utxoSetBatch{}
				for range txs {
					batch.changes = append(
						batch.changes,
						make([]UtxoEvent, 4)...,
					)
					_ = batchRollbackTo(batch)
				}
			}
		})
	}
}
