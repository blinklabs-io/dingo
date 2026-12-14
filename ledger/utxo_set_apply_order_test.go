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
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const applyOrderWait = 30 * time.Second

// heldCommit commits a write transaction that runs write and then parks in an
// after-commit callback registered ahead of the set's own, so the transaction
// is committed and its batch staged but not applied until release is called.
type heldCommit struct {
	txn     *database.Txn
	started chan struct{}
	done    chan error
	once    sync.Once
	gate    chan struct{}
}

func holdCommit(
	t *testing.T,
	db *database.Database,
	write func(*database.Txn) error,
) *heldCommit {
	t.Helper()
	h := &heldCommit{
		txn:     db.Transaction(context.Background(), true),
		started: make(chan struct{}),
		done:    make(chan error, 1),
		gate:    make(chan struct{}),
	}
	h.txn.AfterCommit(func() {
		close(h.started)
		<-h.gate
	})
	go func() { h.done <- h.txn.Do(write) }()
	select {
	case <-h.started:
	case err := <-h.done:
		t.Fatalf("the held commit finished without parking: %v", err)
	case <-time.After(applyOrderWait):
		t.Fatal("the held commit never reached its after-commit callback")
	}
	t.Cleanup(h.release)
	return h
}

func (h *heldCommit) release() { h.once.Do(func() { close(h.gate) }) }

func (h *heldCommit) wait(t *testing.T) {
	t.Helper()
	h.release()
	select {
	case err := <-h.done:
		require.NoError(t, err)
	case <-time.After(applyOrderWait):
		t.Fatal("the held commit never finished")
	}
}

// commitAfter runs write in a second write transaction that starts once the
// first is committed, and returns once that transaction has committed. Its
// after-commit callbacks may still be running.
func commitAfter(
	t *testing.T,
	db *database.Database,
	write func(*database.Txn) error,
) (*database.Txn, chan error) {
	t.Helper()
	txn := db.Transaction(context.Background(), true)
	done := make(chan error, 1)
	go func() { done <- txn.Do(write) }()
	require.Eventually(t, txn.IsCommitted, applyOrderWait, time.Millisecond,
		"the later transaction never committed")
	return txn, done
}

func waitDone(t *testing.T, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(applyOrderWait):
		t.Fatal("the later transaction never finished")
	}
}

// A batch reaches the set only after every earlier committed batch has: the
// set ends where the later commit left it, not where the earlier commit's
// late apply puts it.
func TestUtxoSetAppliesCommittedBatchesInCommitOrder(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	ls := seedLedgerOf(t, db)
	txId := testHashBytes("apply-order-output")
	first := fxPoint(10)
	second := fxPoint(20)
	ref := models.UtxoId{Hash: txId, Idx: 0}

	a := holdCommit(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &first, UtxoEvent{
			Point: first,
			Added: []UtxoOutput{{
				Ref: ref, Cbor: boundaryOutputCbor(t, 1_000_000),
			}},
		})
		return nil
	})
	// The second transaction reads the first's committed batch over the set,
	// and spends the output it creates.
	_, bDone := commitAfter(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &second, UtxoEvent{
			Point:   second,
			Removed: []models.UtxoId{ref},
		})
		return nil
	})
	a.wait(t)
	waitDone(t, bDone)

	require.False(t, ls.utxoSetFailed.Load())
	assert.False(t, fxOutputLive(t, ls, txId),
		"the earlier commit's late apply resurrected an output the later commit spent")
	tip, has, err := ls.readSet(nil).(UtxoSetTipReader).Tip()
	require.NoError(t, err)
	require.True(t, has)
	require.Equal(t, second.Slot, tip.Slot,
		"the earlier commit's late apply moved the set tip back")
}

// A batch whose transaction rolled back is not applied with a later commit.
func TestUtxoSetApplySkipsRolledBackBatch(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	ls := seedLedgerOf(t, db)
	txId := testHashBytes("apply-order-rolled-back")
	failed := errors.New("abandon the transaction")
	require.ErrorIs(t, db.Transaction(context.Background(), true).Do(
		func(txn *database.Txn) error {
			point := fxPoint(10)
			ls.stageUtxoSet(dbadapter.Txn(txn), &point, UtxoEvent{
				Point: point,
				Added: []UtxoOutput{{
					Ref:  models.UtxoId{Hash: txId, Idx: 0},
					Cbor: boundaryOutputCbor(t, 1_000_000),
				}},
			})
			return failed
		},
	), failed)
	point := fxPoint(20)
	_, done := commitAfter(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &point, UtxoEvent{Point: point})
		return nil
	})
	waitDone(t, done)
	require.False(t, fxOutputLive(t, ls, txId))
	tip, has, err := ls.readSet(nil).(UtxoSetTipReader).Tip()
	require.NoError(t, err)
	require.True(t, has)
	require.Equal(t, point.Slot, tip.Slot)
}

// A compaction fold that commits after a block, and applies before the
// block's own apply, keeps its credit: the block's account rows, built before
// the fold, must not replace the fold's.
func TestUtxoSetLateBlockApplyKeepsCompactionFold(t *testing.T) {
	t.Parallel()
	f := agedCreditedRound(t)
	credits := rewardedCredentials(t, f)
	settled := creditedRewardRound(t)
	settleRewardCredits(t, settled.ls)
	want := accountRewards(t, settled, credits)
	keys := make([]string, 0, len(credits))
	for key := range credits {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	slot := epochBoundaryBenchStart(epochBoundaryBenchEndedEpoch+1) + 2

	block := holdCommit(t, f.db, func(txn *database.Txn) error {
		dbTxn := dbadapter.Txn(txn)
		point := fxPoint(slot)
		f.ls.stageUtxoSet(dbTxn, &point)
		r := f.ls.accountReader(dbTxn)
		for _, key := range keys {
			account, err := f.ls.accountView(r, dbTxn, 0, []byte(key))
			if err != nil {
				return err
			}
			changed := *account
			changed.AddedSlot = slot
			f.ls.stageLedgerChanges(dbTxn, LedgerChanges{
				Accounts: []AccountChange{{Slot: slot, Account: changed}},
			})
		}
		return nil
	})
	// Compaction commits and returns while the block's own apply is held, so
	// the block's callback runs after the fold's.
	compacted := make(chan error, 1)
	go func() {
		compacted <- f.ls.compactRewardCreditRounds(context.Background())
	}()
	select {
	case err := <-compacted:
		require.NoError(t, err)
	case <-time.After(applyOrderWait):
		t.Fatal("compaction never finished behind the held block")
	}
	block.wait(t)

	require.Zero(t, unfoldedCreditCount(t, f))
	require.Equal(t, want, accountRewards(t, f, credits),
		"the credit was lost when the earlier commit applied after the fold")
}

// A rollback that commits after a block, and applies before the block's own
// apply, still undoes the block: the set takes the block first and then rolls
// it back, instead of rolling back first and taking the block over it.
func TestUtxoSetLateBlockApplyBeforeRollback(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	ls := seedLedgerOf(t, db)
	txId := testHashBytes("apply-order-rollback")
	base := fxPoint(10)
	block := fxPoint(20)
	fxTip(t, ls, base)

	held := holdCommit(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &block, UtxoEvent{
			Point: block,
			Added: []UtxoOutput{{
				Ref:  models.UtxoId{Hash: txId, Idx: 0},
				Cbor: boundaryOutputCbor(t, 1_000_000),
			}},
		})
		return nil
	})
	_, done := commitAfter(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSetRollback(dbadapter.Txn(txn), base)
		return nil
	})
	waitDone(t, done)
	held.wait(t)

	require.False(t, ls.utxoSetFailed.Load())
	assert.False(t, fxOutputLive(t, ls, txId),
		"the block applied after the rollback that undoes it")
	tip, has, err := ls.readSet(nil).(UtxoSetTipReader).Tip()
	require.NoError(t, err)
	require.True(t, has)
	require.Equal(t, base.Slot, tip.Slot,
		"the block applied after the rollback moved the set tip past it")
}

// A batch whose transaction is still open when a later one commits is not
// applied with it: only committed batches are part of a reader's view.
func TestUtxoSetApplySkipsOpenEarlierBatch(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	ls := seedLedgerOf(t, db)
	txId := testHashBytes("apply-order-open")
	open := db.Transaction(context.Background(), false)
	openTxn := dbadapter.Txn(open)
	early := fxPoint(10)
	ls.stageUtxoSet(openTxn, &early, UtxoEvent{
		Point: early,
		Added: []UtxoOutput{{
			Ref:  models.UtxoId{Hash: txId, Idx: 0},
			Cbor: boundaryOutputCbor(t, 1_000_000),
		}},
	})
	later := fxPoint(20)
	_, done := commitAfter(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &later, UtxoEvent{Point: later})
		return nil
	})
	waitDone(t, done)

	assert.False(t, fxOutputLive(t, ls, txId),
		"the later commit applied a batch whose transaction had not committed")
	ls.utxoSetMu.Lock()
	_, kept := ls.utxoSetBatches[openTxn]
	ls.utxoSetMu.Unlock()
	assert.True(t, kept, "the open transaction's batch left the maps")
	require.NoError(t, open.Rollback())
	require.False(t, fxOutputLive(t, ls, txId))
}

// A batch with no transaction applies after every committed batch, so a
// committed block applied late does not land over it.
func TestUtxoSetApplyWithoutTxnAfterCommittedBatch(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	ls := seedLedgerOf(t, db)
	block := fxPoint(10)
	tip := fxPoint(20)
	held := holdCommit(t, db, func(txn *database.Txn) error {
		ls.stageUtxoSet(dbadapter.Txn(txn), &block, UtxoEvent{Point: block})
		return nil
	})
	fxTip(t, ls, tip)
	held.wait(t)

	require.False(t, ls.utxoSetFailed.Load())
	got, has, err := ls.readSet(nil).(UtxoSetTipReader).Tip()
	require.NoError(t, err)
	require.True(t, has)
	require.Equal(t, tip.Slot, got.Slot,
		"the committed block applied after the later tip moved it back")
}
