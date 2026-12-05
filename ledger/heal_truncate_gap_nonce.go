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
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// healTruncateGapBlockNonces repairs the loaded tip before startup makes the
// ledger available. Run it after the Mithril nonce repair so a healed tip
// already carries its nonce.
func (ls *LedgerState) healTruncateGapBlockNonces(ctx context.Context) error {
	ls.RLock()
	tipPoint := ls.currentTip.Point
	tipNonce := ls.currentTipBlockNonce
	ls.RUnlock()

	repaired, err := ls.reconstructTruncateGapBlockNonces(
		ctx,
		tipPoint,
		tipNonce,
	)
	if err != nil || repaired == nil {
		return err
	}
	ls.Lock()
	if pointMatches(ls.currentTip.Point, tipPoint) {
		ls.currentTipBlockNonce = repaired
	}
	clear(ls.epochNonceHexCache)
	ls.publishSnapshotsLocked()
	ls.Unlock()
	return nil
}

// reconstructTruncateGapBlockNonces repairs a post-Byron tip whose nonce was
// pruned by routine retention. TruncateAfterSlot allows this when a checkpoint
// survives at or below the target. The repair finds a checkpoint on the
// primary chain and folds its nonce through the retained block bodies up to the
// target, persisting each recovered row. It returns the reconstructed tip
// nonce after persistence, leaving snapshot publication to the caller.
//
// A valid tip nonce is the completion signal. If a crash interrupts the repair
// before persisting that row, startup can repeat the fold. A missing canonical
// checkpoint is fatal because resuming with an empty nonce would invalidate
// the next epoch's VRF checks.
//
// The nil result covers a tip that needs no repair: origin, Byron, or an
// existing valid nonce.
func (ls *LedgerState) reconstructTruncateGapBlockNonces(
	ctx context.Context,
	tipPoint ocommon.Point,
	tipNonce []byte,
) ([]byte, error) {
	// Origin has no block and no nonce to reconstruct. A block at slot 0
	// is a real tip and is handled below.
	if tipPoint.Slot == 0 && len(tipPoint.Hash) == 0 {
		return nil, nil
	}
	// A valid tip nonce means either there was never a gap, or a previous
	// run of this heal (or healMithrilGapBlockNonces) already repaired it.
	// This is what makes re-entry after a crash safe: the fold below is
	// only ever attempted while this is false.
	if len(tipNonce) == lcommon.Blake2b256Size {
		return nil, nil
	}

	tipBlock, err := database.BlockByPoint(ctx, ls.db, tipPoint)
	if err != nil {
		return nil, fmt.Errorf(
			"load tip block for truncate gap nonce heal: %w",
			err,
		)
	}
	if tipBlock.Type == byron.BlockTypeByronEbb ||
		tipBlock.Type == byron.BlockTypeByronMain {
		// Byron blocks carry no Praos VRF nonce; an empty tip nonce here is
		// correct, not a gap. Mirrors TruncateAfterSlot's own Byron
		// exemption.
		return nil, nil
	}

	// Seed: the nearest checkpoint at or before the tip. Malformed rows
	// (e.g. a DB predating evolving-nonce storage) are ignored rather than
	// allowed to mask a usable lower-slot checkpoint.
	rows, err := ls.ledgerDB().
		GetBlockNoncesInSlotRange(0, tipPoint.Slot+1, nil)
	if err != nil {
		return nil, fmt.Errorf(
			"query checkpoint block nonces for truncate gap heal: %w",
			err,
		)
	}
	checkpointCandidates := make([]models.BlockNonce, 0, len(rows))
	for i := range rows {
		row := rows[i]
		if !row.IsCheckpoint || len(row.Nonce) != lcommon.Blake2b256Size {
			continue
		}
		checkpointCandidates = append(checkpointCandidates, row)
	}
	sort.SliceStable(checkpointCandidates, func(i, j int) bool {
		if checkpointCandidates[i].Slot != checkpointCandidates[j].Slot {
			return checkpointCandidates[i].Slot > checkpointCandidates[j].Slot
		}
		return bytes.Compare(
			checkpointCandidates[i].Hash,
			checkpointCandidates[j].Hash,
		) > 0
	})

	var (
		anchorRow  *models.BlockNonce
		anchorIter *chain.ChainIterator
	)
	if ls.chain != nil {
		for i := range checkpointCandidates {
			candidate := &checkpointCandidates[i]
			contains, cErr := ls.primaryChainContainsExactPoint(
				ctx,
				ocommon.Point{Slot: candidate.Slot, Hash: candidate.Hash},
			)
			if cErr != nil {
				return nil, fmt.Errorf(
					"check truncate-gap checkpoint on primary chain: %w",
					cErr,
				)
			}
			if !contains {
				continue
			}
			iter, iErr := ls.chain.FromPointContext(
				ctx,
				ocommon.Point{Slot: candidate.Slot, Hash: candidate.Hash},
				false,
			)
			if iErr != nil {
				if errors.Is(iErr, models.ErrBlockNotFound) {
					continue
				}
				return nil, fmt.Errorf(
					"create primary-chain iterator from truncate-gap checkpoint: %w",
					iErr,
				)
			}
			anchorRow = candidate
			anchorIter = iter
			break
		}
		if anchorRow == nil {
			// Every checkpoint row at or before the tip belongs to a
			// since-abandoned fork (or none exist at all): TruncateAfterSlot's
			// own guard checked only row existence, not primary-chain
			// membership, so its promise that a usable checkpoint exists was
			// not kept. Continuing with an empty tip nonce here would
			// reproduce the exact silent VRF corruption this mechanism
			// exists to prevent -- fail loudly instead.
			return nil, fmt.Errorf(
				"truncate gap nonce heal found no block_nonce checkpoint "+
					"at or before tip slot %d that is actually on the "+
					"primary chain: database.TruncateAfterSlot's own guard "+
					"only checks that a checkpoint row exists, not that it "+
					"sits on the current primary chain, so a checkpoint "+
					"belonging to a since-abandoned fork can pass that "+
					"guard without being usable here; resuming with an "+
					"empty nonce would corrupt VRF verification for the "+
					"whole following epoch",
				tipPoint.Slot,
			)
		}
	} else if len(checkpointCandidates) > 0 {
		anchorRow = &checkpointCandidates[0]
	}
	if anchorRow == nil {
		// No usable checkpoint at all -- either no chain index is attached
		// (offline tooling) and no checkpoint row exists regardless, or (with
		// a chain index attached) already returned above. A tip with an
		// empty nonce and nothing to reconstruct from means this chain never
		// wrote block_nonce history through normal ledger block application
		// (e.g. a test harness that seeds the chain index directly) -- not a
		// repairable gap, so fail the same way rather than silently leaving
		// the tip nonce empty.
		return nil, fmt.Errorf(
			"truncate gap nonce heal found no block_nonce checkpoint row "+
				"at or before tip slot %d: resuming with an empty nonce "+
				"would corrupt VRF verification for the whole following "+
				"epoch",
			tipPoint.Slot,
		)
	}
	if anchorIter != nil {
		defer anchorIter.Cancel()
	}
	anchorSlot := anchorRow.Slot
	anchorNonce := anchorRow.Nonce

	if anchorSlot >= tipPoint.Slot {
		// The checkpoint IS the tip (or, impossibly, after it). A valid
		// checkpoint row exactly at tipPoint.Slot would already have been
		// loaded as ls.currentTipBlockNonce by loadTip, so this is
		// unreachable in practice; guard anyway rather than run a
		// zero-or-negative-length fold that could look like success.
		return nil, fmt.Errorf(
			"truncate gap nonce heal found checkpoint at slot %d, at or "+
				"after tip slot %d, but the tip's own block_nonce row is "+
				"missing or invalid",
			anchorSlot,
			tipPoint.Slot,
		)
	}

	// Preserve existing checkpoint flags on any rows in range that already
	// exist (there should be none below the tip after a fresh gap, but a
	// heal re-run after a partial previous attempt could find some).
	existingRows, err := ls.ledgerDB().GetBlockNoncesInSlotRange(
		anchorSlot+1,
		tipPoint.Slot+1,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"query existing post-checkpoint block nonces: %w",
			err,
		)
	}
	checkpointSlots := make(map[uint64]bool, len(existingRows))
	for _, row := range existingRows {
		if row.IsCheckpoint {
			checkpointSlots[row.Slot] = true
		}
	}

	ls.config.Logger.Warn(
		"reconstructing truncate gap block nonces",
		"checkpoint_slot", anchorSlot,
		"tip_slot", tipPoint.Slot,
		"component", "ledger",
	)

	evolvingNonce := cloneNonce(anchorNonce)
	var (
		processed     int
		folded        int
		byronSkipped  int
		lastFoldedSlt uint64
	)

	logProgress := func(currentSlot uint64) {
		if processed == 0 || processed%mithrilGapNonceProgressInterval != 0 {
			return
		}
		ls.config.Logger.Info(
			"reconstructing truncate gap block nonces progress",
			"checkpoint_slot", anchorSlot,
			"tip_slot", tipPoint.Slot,
			"processed_blocks", processed,
			"folded_blocks", folded,
			"byron_skipped", byronSkipped,
			"current_slot", currentSlot,
			"last_folded_slot", lastFoldedSlt,
			"component", "ledger",
		)
	}

	type nonceRow struct {
		hash  []byte
		slot  uint64
		nonce []byte
	}
	var pending []nonceRow
	writeRows := func(rows []nonceRow) error {
		txn := ls.ledgerDB().Begin(ctx, true)
		defer txn.Release()
		//nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
		return ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
			for _, row := range rows {
				if err := ls.ledgerDB().SetBlockNonce(
					row.hash,
					row.slot,
					row.nonce,
					checkpointSlots[row.slot],
					txn,
				); err != nil {
					return fmt.Errorf(
						"store reconstructed block nonce at slot %d: %w",
						row.slot,
						err,
					)
				}
			}
			staged := make([]models.BlockNonce, 0, len(rows))
			for _, row := range rows {
				staged = append(staged, models.BlockNonce{
					Hash:         row.hash,
					Slot:         row.slot,
					Nonce:        row.nonce,
					IsCheckpoint: checkpointSlots[row.slot],
				})
			}
			ls.stageBlockNonces(txn, staged, 0)
			return nil
		})
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := writeRows(pending); err != nil {
			return err
		}
		pending = pending[:0]
		return nil
	}

	handleBlock := func(block models.Block) error {
		processed++
		newNonce, didFold, err := ls.foldBlockEtaV(evolvingNonce, block)
		if err != nil {
			return fmt.Errorf("reconstruct truncate gap nonce: %w", err)
		}
		if !didFold {
			byronSkipped++
			logProgress(block.Slot)
			return nil
		}
		evolvingNonce = newNonce
		pending = append(pending, nonceRow{
			hash:  block.Hash,
			slot:  block.Slot,
			nonce: cloneNonce(evolvingNonce),
		})
		if len(pending) >= mithrilGapNonceWriteBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
		folded++
		lastFoldedSlt = block.Slot
		logProgress(block.Slot)
		return nil
	}

	if ls.chain != nil {
		if anchorIter == nil {
			return nil, errors.New(
				"missing primary-chain iterator for truncate gap nonce reconstruction",
			)
		}
		iter := anchorIter
		for {
			res, err := iter.Next(false)
			if err != nil {
				if errors.Is(err, chain.ErrIteratorChainTip) {
					break
				}
				return nil, fmt.Errorf(
					"iterate primary chain for truncate gap nonce reconstruction: %w",
					err,
				)
			}
			if res.Rollback {
				return nil, fmt.Errorf(
					"unexpected rollback at slot %d while reconstructing truncate gap nonces",
					res.Point.Slot,
				)
			}
			if res.Block.Slot > tipPoint.Slot {
				break
			}
			if err := handleBlock(res.Block); err != nil {
				return nil, err
			}
		}
	} else {
		if err := database.ForEachBlockInRangeDB(
			ctx,
			ls.db,
			anchorSlot+1,
			tipPoint.Slot+1,
			handleBlock,
		); err != nil {
			return nil, fmt.Errorf(
				"re-fold truncate gap block nonces: %w",
				err,
			)
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}

	if lastFoldedSlt != tipPoint.Slot {
		return nil, fmt.Errorf(
			"truncate gap nonce reconstruction did not reach tip slot %d "+
				"(last folded slot %d); the tip block itself may be "+
				"missing from local storage",
			tipPoint.Slot,
			lastFoldedSlt,
		)
	}

	ls.config.Logger.Warn(
		"reconstructed truncate gap block nonces",
		"checkpoint_slot", anchorSlot,
		"tip_slot", tipPoint.Slot,
		"folded_blocks", folded,
		"byron_skipped", byronSkipped,
		"final_evolving_nonce", hex.EncodeToString(evolvingNonce),
		"component", "ledger",
	)
	return evolvingNonce, nil
}
