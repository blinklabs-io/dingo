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
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
)

type observingBlockSourceTipDB struct {
	ledgerdb.LedgerDB
	afterTip func(ochainsync.Tip, ledgerdb.Txn) error
}

func (db observingBlockSourceTipDB) SetTip(
	tip ochainsync.Tip,
	txn ledgerdb.Txn,
) error {
	if err := db.LedgerDB.SetTip(tip, txn); err != nil {
		return err
	}
	return db.afterTip(tip, txn)
}

func observeBlockSourceTipWrites(
	ls *LedgerState,
	afterTip func(ochainsync.Tip, ledgerdb.Txn) error,
) {
	ls.ldb = observingBlockSourceTipDB{LedgerDB: ls.ledgerDB(), afterTip: afterTip}
}

func TestBlockProcessingProgressBeforeCommitAndAfterRetry(t *testing.T) {
	t.Parallel()
	ls, _, block := newByronShelleyBoundaryLedger(t)
	committed := ls.Tip()
	slot, processed := ls.BlockProcessingSlot()
	require.Zero(t, slot)
	require.False(t, processed)
	rejected := errors.New("reject batch before commit")
	type progress struct {
		slot      uint64
		processed bool
		tip       ochainsync.Tip
	}
	var stages []progress
	observeBlockSourceTipWrites(ls, func(tip ochainsync.Tip, _ ledgerdb.Txn) error {
		if !pointMatches(tip.Point, blockPoint(block)) {
			return nil
		}
		slot, processed := ls.BlockProcessingSlot()
		stages = append(stages, progress{slot, processed, ls.Tip()})
		if len(stages) < 3 {
			return rejected
		}
		return nil
	})
	for attempt := range 3 {
		results := make(chan readChainResult, 1)
		results <- readChainResult{blocks: []gledger.Block{block}}
		close(results)
		err := ls.processBlocksFromSource(t.Context(), results, blockSourceOptions{})
		if attempt < 2 {
			require.ErrorIs(t, err, rejected)
			require.Equal(t, committed, ls.Tip())
		} else {
			require.NoError(t, err)
			require.Equal(t, block.SlotNumber(), ls.Tip().Point.Slot)
		}
		require.Len(t, stages, attempt+1)
		stage := stages[attempt]
		require.True(t, stage.processed)
		require.Equal(t, block.SlotNumber(), stage.slot,
			"completed block work must be visible before durable commit")
		require.Equal(t, committed, stage.tip,
			"progress must not publish an uncommitted tip")
		durable, err := ls.db.GetTip(nil)
		require.NoError(t, err)
		require.Equal(t, ls.Tip(), durable)
		require.Equal(t, block.SlotNumber(), requireProcessedSlot(t, ls),
			"retrying an already processed slot must not create new progress")
	}
}

func TestBlockProcessingSlotNeverRegresses(t *testing.T) {
	t.Parallel()
	ls := new(LedgerState)
	for _, step := range []struct{ slot, want uint64 }{
		{0, 0}, {0, 0}, {100, 100}, {90, 100}, {100, 100}, {101, 101},
		{^uint64(0), ^uint64(0)}, {0, ^uint64(0)},
	} {
		ls.recordProcessedBlockSlot(step.slot)
		require.Equal(t, step.want, requireProcessedSlot(t, ls),
			"replaying earlier slots must not renew the progress signal")
	}
}

func requireProcessedSlot(t *testing.T, ls *LedgerState) uint64 {
	t.Helper()
	slot, processed := ls.BlockProcessingSlot()
	require.True(
		t,
		processed,
		"a successful slot-zero block must be distinguishable from no completed work",
	)
	return slot
}
