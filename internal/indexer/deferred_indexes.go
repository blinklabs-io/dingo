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

package indexer

import (
	"context"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// DefaultDeferIndexLagBlocks is how far behind the ledger a pass must start
// for the writer to drop the deferred secondary indexes. Every spent output
// updates the indexes resident on its row at a random position, which costs
// more than rebuilding them once the replay is long enough; a node that was
// only offline for a while stays below it and keeps its indexes.
const DefaultDeferIndexLagBlocks = 200_000

// DefaultRebuildIndexLagBlocks is the lag at or below which the writer
// rebuilds the dropped indexes. It is far below the drop lag so that blocks
// arriving during the rebuild do not reopen the cycle.
const DefaultRebuildIndexLagBlocks = 10_000

// WithDeferredIndexes sets the lag thresholds of the deferred-index cycle: a
// pass that starts more than dropLag blocks behind the ledger drops the
// deferred indexes, and they are rebuilt once the lag is at most rebuildLag.
// A dropLag of zero turns the cycle off. A rebuildLag that is not below
// dropLag is lowered to just under it: otherwise the pass that rebuilt would
// drop again at its next step.
func (w *Writer) WithDeferredIndexes(dropLag, rebuildLag uint64) *Writer {
	if dropLag > 0 && rebuildLag >= dropLag {
		rebuildLag = dropLag - 1
	}
	w.deferDropLag = dropLag
	w.deferRebuildLag = rebuildLag
	return w
}

// indexLag is the number of blocks between the IndexerDB tip and the ledger
// tip; an empty IndexerDB is behind by every block.
func indexLag(tip indexerdb.Tip, target ochainsync.Tip) uint64 {
	if tip.IsZero() {
		return target.BlockNumber + 1
	}
	if target.BlockNumber <= tip.BlockNumber {
		return 0
	}
	return target.BlockNumber - tip.BlockNumber
}

// setDeferring records whether the cycle is open and tells the deriver, which
// stores stake inputs as full rows only while the indexes are dropped.
func (w *Writer) setDeferring(open bool) {
	w.deferring = open
	if w.derive != nil {
		w.derive.fullRowStakeInputs.Store(open)
	}
}

// manageDeferredIndexes runs the deferred-index cycle at the start of a step.
//
// The cycle is open while the durable recovery marker is set. Dropping sets
// the marker before the first DROP and a rebuild clears it only after every
// manifest entry exists, so a restart anywhere inside the cycle finds the
// marker, continues the cycle, and rebuilds once the lag allows; a restart
// outside it finds nothing to do. A resumed cycle still above the rebuild lag
// repeats the drop, which removes only the indexes still present.
func (w *Writer) manageDeferredIndexes(
	ctx context.Context,
	tip indexerdb.Tip,
	target ochainsync.Tip,
) error {
	if w.deferDropLag == 0 {
		return nil
	}
	mgr, ok := w.store.Database().Metadata().(metadata.DeferredIndexManager)
	if !ok {
		return nil
	}
	lag := indexLag(tip, target)
	if !w.deferringSet {
		pending, err := mgr.HasDeferredIndexesPending()
		if err != nil {
			return fmt.Errorf("read deferred index marker: %w", err)
		}
		if pending {
			// A cycle another binary opened may have dropped an index this
			// one retains; the replay below needs it.
			if e, ok := mgr.(metadata.RetainedIndexEnsurer); ok {
				if err := e.EnsureRetainedIndexesContext(ctx); err != nil {
					return fmt.Errorf("restore retained indexes: %w", err)
				}
			}
		}
		if pending && lag > w.deferRebuildLag {
			// The cycle may have been opened by a binary whose manifest
			// lacked an index this one defers. The drop skips indexes that
			// are already gone, so repeating it removes only the new ones.
			// A rebuild comes next otherwise, which restores everything.
			if err := w.dropDeferred(ctx, mgr); err != nil {
				return err
			}
		}
		w.setDeferring(pending)
		w.deferringSet = true
	}
	if !w.deferring {
		if lag <= w.deferDropLag {
			return nil
		}
		w.logger.Info(
			"indexer dropping deferred indexes for catch-up",
			"lag_blocks", lag, "tip_block", tip.BlockNumber,
		)
		if err := w.dropDeferred(ctx, mgr); err != nil {
			return err
		}
		w.setDeferring(true)
		return nil
	}
	if lag > w.deferRebuildLag {
		return nil
	}
	start := time.Now()
	w.logger.Info(
		"indexer rebuilding deferred indexes",
		"lag_blocks", lag, "tip_block", tip.BlockNumber,
	)
	var err error
	switch b := mgr.(type) {
	case metadata.DeferredIndexProgressBuilder:
		err = b.BuildDeferredIndexesContextWithProgress(
			ctx,
			func(name string) {
				w.logger.Info("indexer building deferred index", "index", name)
			},
			func(name string, d time.Duration) {
				w.logger.Info(
					"indexer built deferred index",
					"index", name, "duration", d,
				)
			},
		)
	case metadata.ContextDeferredIndexBuilder:
		err = b.BuildDeferredIndexesContext(ctx)
	default:
		err = mgr.BuildDeferredIndexes()
	}
	if err != nil {
		return fmt.Errorf("rebuild deferred indexes: %w", err)
	}
	w.setDeferring(false)
	w.logger.Info(
		"indexer rebuilt deferred indexes", "duration", time.Since(start),
	)
	return nil
}

// dropDeferred drops every deferred index still present and sets the durable
// marker.
func (w *Writer) dropDeferred(
	ctx context.Context,
	mgr metadata.DeferredIndexManager,
) error {
	var err error
	if d, ok := mgr.(metadata.ContextDeferredIndexDropper); ok {
		err = d.DropDeferredIndexesContext(ctx)
	} else {
		err = mgr.DropDeferredIndexes()
	}
	if err != nil {
		return fmt.Errorf("drop deferred indexes: %w", err)
	}
	return nil
}
