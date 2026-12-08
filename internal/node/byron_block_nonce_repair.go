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

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
)

// byronBlockNonceRepairSyncKey marks an IndexerDB whose Byron blocks all have
// a block_nonce row.
const byronBlockNonceRepairSyncKey = "indexer.byron_block_nonce_repair"

// byronBlockNonceRepairBatch is how many Byron blocks one repair transaction
// covers.
const byronBlockNonceRepairBatch = 1000

type byronBlockNonceRow struct {
	hash         []byte
	slot         uint64
	isCheckpoint bool
}

// repairByronBlockNonces adds the block_nonce rows an IndexerDB indexed by an
// earlier release lacks. That release's block indexer wrote no row for a block
// of an era without an evolving nonce, so every Byron epoch reported no
// blocks. The blocks the IndexerDB has indexed, through tip, are read from the
// ledger's database in chain order until the first block of an era with a
// nonce; each Byron block without a row gets one with no nonce, the first
// block of each epoch marked as a checkpoint as the block indexer marks it.
// The repair runs at startup until it completes once for the IndexerDB; an
// empty IndexerDB needs none, since the block indexer now writes these rows
// itself.
func repairByronBlockNonces(
	ctx context.Context,
	consensus *database.Database,
	indexer *database.Database,
	tip indexerdb.Tip,
	logger *slog.Logger,
) error {
	done, err := indexer.GetSyncState(byronBlockNonceRepairSyncKey, nil)
	if err != nil {
		return fmt.Errorf("read Byron block nonce repair marker: %w", err)
	}
	if done != "" {
		return nil
	}
	added := 0
	if !tip.IsZero() {
		added, err = addMissingByronBlockNonces(
			ctx, consensus, indexer, tip,
		)
		if err != nil {
			return err
		}
	}
	if err := indexer.SetSyncState(
		byronBlockNonceRepairSyncKey, "1", nil,
	); err != nil {
		return fmt.Errorf("record Byron block nonce repair: %w", err)
	}
	if logger != nil && added > 0 {
		logger.Info(
			"indexed Byron blocks missing from block_nonce",
			"component", "indexer",
			"blocks", added,
		)
	}
	return nil
}

func addMissingByronBlockNonces(
	ctx context.Context,
	consensus *database.Database,
	indexer *database.Database,
	tip indexerdb.Tip,
) (int, error) {
	epochs, err := indexer.GetEpochs(nil)
	if err != nil {
		return 0, fmt.Errorf("load epochs: %w", err)
	}
	// A scan that cannot place a block in a known epoch must fail rather
	// than end early: the marker would otherwise record a repair that never
	// reached the blocks after it.
	if len(epochs) == 0 {
		return 0, errors.New("no epochs to place Byron blocks in")
	}
	it, err := consensus.CanonicalBlocksFromIndex(
		ctx, database.BlockInitialIndex, nil, nil,
	)
	if err != nil {
		return 0, fmt.Errorf("read blocks: %w", err)
	}
	defer it.Close()
	added := 0
	pending := make([]byronBlockNonceRow, 0, byronBlockNonceRepairBatch)
	flush := func() error {
		n, err := writeMissingBlockNonces(ctx, indexer, pending)
		added += n
		pending = pending[:0]
		return err
	}
	epochIdx := 0
	var lastEpoch uint64
	first := true
	// The scan is complete only when it stops at the tip or at the first
	// block of an era with a nonce. Running out of blocks, or passing the tip
	// slot without meeting the tip, means the ledger's chain is not the one
	// the IndexerDB indexed, and the repair must not be recorded.
	complete := false
	for {
		res, err := it.NextRaw()
		if err != nil {
			return added, fmt.Errorf("read block: %w", err)
		}
		if res == nil || res.Slot > tip.Slot {
			break
		}
		for epochIdx < len(epochs)-1 &&
			res.Slot >= epochs[epochIdx+1].StartSlot {
			epochIdx++
		}
		epoch := epochs[epochIdx]
		if res.Slot < epoch.StartSlot {
			return added, fmt.Errorf(
				"block at slot %d precedes the first known epoch", res.Slot,
			)
		}
		era := eras.GetEraById(epoch.EraId)
		if era == nil {
			return added, fmt.Errorf(
				"unknown era %d for epoch %d", epoch.EraId, epoch.EpochId,
			)
		}
		if era.CalculateEtaVFunc != nil {
			complete = true
			break
		}
		pending = append(pending, byronBlockNonceRow{
			hash:         append([]byte(nil), res.Hash...),
			slot:         res.Slot,
			isCheckpoint: first || epoch.EpochId != lastEpoch,
		})
		first = false
		lastEpoch = epoch.EpochId
		// An epoch boundary block shares its slot with the first main block
		// of its epoch, so the slot alone does not end the range at the tip.
		if bytes.Equal(res.Hash, tip.Hash) {
			complete = true
			break
		}
		if len(pending) == byronBlockNonceRepairBatch {
			if err := flush(); err != nil {
				return added, err
			}
		}
	}
	if len(pending) > 0 {
		if err := flush(); err != nil {
			return added, err
		}
	}
	if !complete {
		return added, fmt.Errorf(
			"scan of Byron blocks ended before the IndexerDB tip at slot %d",
			tip.Slot,
		)
	}
	return added, nil
}

// writeMissingBlockNonces writes the rows whose block has none. A row the
// IndexerDB already holds is left as it is.
func writeMissingBlockNonces(
	ctx context.Context,
	indexer *database.Database,
	rows []byronBlockNonceRow,
) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	existing, err := indexer.GetBlockNoncesInSlotRange(
		rows[0].slot, rows[len(rows)-1].slot+1, nil,
	)
	if err != nil {
		return 0, fmt.Errorf("read block nonces: %w", err)
	}
	have := make(map[string]struct{}, len(existing))
	for _, row := range existing {
		have[string(row.Hash)] = struct{}{}
	}
	added := 0
	err = indexer.Transaction(ctx, true).Do(func(txn *database.Txn) error {
		for _, row := range rows {
			if _, ok := have[string(row.hash)]; ok {
				continue
			}
			if err := indexer.SetBlockNonce(
				row.hash, row.slot, nil, row.isCheckpoint, txn,
			); err != nil {
				return fmt.Errorf(
					"store block at slot %d: %w", row.slot, err,
				)
			}
			added++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return added, nil
}
