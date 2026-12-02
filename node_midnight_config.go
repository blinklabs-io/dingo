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

package dingo

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	midnightindexer "github.com/blinklabs-io/dingo/midnight/indexer"
	"github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// midnightIndexerActive is shared by initial startup and live reconstruction.
// Indexer enablement is independent of the Midnight server's listener settings.
func midnightIndexerActive(
	features []plugin.StorageFeature,
	cfg MidnightConfig,
) bool {
	return cfg.Enabled &&
		slices.Contains(features, plugin.StorageFeatureMidnight)
}

// midnightIndexerConfig preserves startup configuration during reconstruction.
// Callers must install the current database and ledger before building it;
// callbacks resolve those components when invoked so they follow replacement.
func (n *Node) midnightIndexerConfig() midnightindexer.Config {
	return midnightindexer.Config{
		EventBus:                n.eventBus,
		Metadata:                n.apiDatabase().Metadata(),
		SlotTimer:               n.ledgerState,
		Logger:                  n.config.logger,
		PromRegistry:            n.config.promRegistry,
		CNightPolicyID:          n.config.midnight.CNightPolicyID,
		CNightAssetName:         n.config.midnight.CNightAssetName,
		MappingValidatorAddress: n.config.midnight.MappingValidatorAddress,
		AuthTokenPolicyID:       n.config.midnight.AuthTokenPolicyID,
		AuthTokenAssetName:      n.config.midnight.AuthTokenAssetName,
		// Governance / Ariadne / candidate scanning
		TechnicalCommitteeAddress:   n.config.midnight.TechnicalCommitteeAddress,
		TechnicalCommitteePolicyID:  n.config.midnight.TechnicalCommitteePolicyID,
		CouncilAddress:              n.config.midnight.CouncilAddress,
		CouncilPolicyID:             n.config.midnight.CouncilPolicyID,
		PermissionedCandidatePolicy: n.config.midnight.PermissionedCandidatePolicy,
		CommitteeCandidateAddress:   n.config.midnight.CommitteeCandidateAddress,
		SlotToEpoch: func(slot uint64) (uint64, error) {
			epoch, err := n.ledgerState.SlotToEpoch(slot)
			if err != nil {
				return 0, err
			}
			return epoch.EpochId, nil
		},
		BlockTransactions: func(
			ctx context.Context,
			block models.Block,
		) ([]lcommon.Transaction, error) {
			return n.ledgerState.BlockTransactions(ctx, block)
		},
		BlockPayloads: func(
			ctx context.Context,
			block models.Block,
		) (types.PayloadLocator, error) {
			return n.ledgerState.CertifiedClosurePayloads(ctx, block)
		},
		BlockIterator: func(startSlot, endSlot uint64, fn func(models.Block) error) error {
			point, err := n.ledgerState.StartupAppliedPrimaryPoint(n.ctx)
			if err != nil {
				return err
			}
			return midnightBackfillBlocks(n.ctx, n.db, point, startSlot, endSlot, fn)
		},
		CanonicalBlockIterator: func(startIndex, endIndex uint64, fn func(models.Block) error) error {
			return database.ForEachCanonicalBlockByIndexRangeDB(
				n.ctx, n.db, startIndex, endIndex, fn,
			)
		},
		// Read the applied ledger tip straight from metadata rather than
		// from n.ledgerState.Tip(): LedgerState only loads its in-memory
		// tip inside Start, which runs after this indexer has already
		// backfilled, so Tip() would still be the zero value here. Blocks
		// stored above this slot -- the whole post-snapshot suffix on a
		// Mithril-bootstrapped node -- are replayed by LedgerState.Start
		// and reach the indexer as live block events instead.
		LedgerTipSlot: func() (uint64, error) {
			tip, err := n.db.GetTip(nil)
			if err != nil {
				return 0, err
			}
			return tip.Point.Slot, nil
		},
		LedgerTipBlock: func() (*models.Block, error) {
			point, err := n.ledgerState.StartupAppliedPrimaryPoint(n.ctx)
			if err != nil {
				return nil, err
			}
			if len(point.Hash) == 0 {
				return nil, nil
			}
			block, err := database.BlockByPoint(n.ctx, n.db, point)
			if err != nil {
				return nil, err
			}
			return &block, nil
		},
		ResolveCommittedBlock: func(block models.Block) (*models.Block, error) {
			committed, err := midnightBlockCommitted(n.db, block)
			if err != nil || !committed {
				return nil, err
			}
			if len(block.Cbor) != 0 {
				return &block, nil
			}
			point := ocommon.NewPoint(block.Slot, block.Hash)
			full, err := database.BlockByPoint(n.ctx, n.db, point)
			if errors.Is(err, models.ErrBlockNotFound) {
				// A rollback removes the body before it moves the durable
				// tip, so the block can still be named by the tip. Defer
				// until the tip moves; the queued Apply is then dropped by
				// its Undo or no longer resolves as committed.
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			return &full, nil
		},
		RetainDeferredBlockBodies: n.config.historyExpiry.Enabled,
		FatalErrorFunc: func(err error) {
			n.config.logger.Error(
				"fatal midnight indexer error, initiating shutdown",
				"error", err,
			)
			n.cancelForFatal(err)
		},
	}
}

func midnightBackfillBlocks(
	ctx context.Context,
	db *database.Database,
	applied ocommon.Point,
	startSlot, endSlot uint64,
	fn func(models.Block) error,
) error {
	if len(applied.Hash) == 0 || startSlot >= endSlot ||
		startSlot > applied.Slot {
		return nil
	}
	txn := db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	lastID, err := database.BlockIDByPointMetadataTxn(txn, applied)
	if err != nil {
		return err
	}
	if lastID == math.MaxUint64 {
		return errors.New("applied block index cannot be represented as an exclusive range end")
	}
	firstID := database.BlockInitialIndex
	if startSlot > 0 {
		prior, err := database.BlockPointAtOrBeforeSlotBoundedTxn(
			txn, startSlot-1, lastID,
		)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return err
		}
		if err == nil {
			priorID, err := database.BlockIDByPointMetadataTxn(txn, prior)
			if err != nil {
				return err
			}
			firstID = priorID + 1
		}
	}
	// Startup runs before block processing and the history pruner. Iterate
	// by primary index so fork blobs sharing a slot are never indexed.
	return database.ForEachCanonicalBlockByIndexRangeDB(
		ctx, db, firstID, lastID+1, func(block models.Block) error {
			if block.Slot >= endSlot {
				return nil
			}
			return fn(block)
		},
	)
}

func midnightBlockCommitted(
	db *database.Database,
	block models.Block,
) (bool, error) {
	// Read the durable tip and both canonical identities from one snapshot.
	// A tip from the old lineage cannot vouch for a replacement at a reused
	// slot or index.
	txn := db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	tip, err := db.GetTip(txn)
	if err != nil {
		return false, err
	}
	if block.ID == 0 || len(tip.Point.Hash) == 0 ||
		block.Slot > tip.Point.Slot {
		return false, nil
	}
	if block.Slot == tip.Point.Slot && bytes.Equal(block.Hash, tip.Point.Hash) {
		return true, nil
	}
	tipID, err := database.BlockIDByPointMetadataTxn(txn, tip.Point)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if block.ID >= tipID {
		return false, nil
	}
	point, err := db.BlockPointByIndex(tipID, txn)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil || point.Slot != tip.Point.Slot ||
		!bytes.Equal(point.Hash, tip.Point.Hash) {
		return false, err
	}
	point, err = db.BlockPointByIndex(block.ID, txn)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	return point.Slot == block.Slot && bytes.Equal(point.Hash, block.Hash), err
}
