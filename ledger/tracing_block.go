// Copyright 2024 Blink Labs Software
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
	"encoding/hex"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func tipObservationAttrs(
	prefix string,
	tip ochainsync.Tip,
) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String(prefix+".hash", hex.EncodeToString(tip.Point.Hash)),
		tracing.Unsigned(prefix+".slot", tip.Point.Slot),
		tracing.Unsigned(prefix+".number", tip.BlockNumber),
	}
}

func (ls *LedgerState) tracePublishedView(
	previous *tipSnapshot,
	contextGeneration uint64,
	at time.Time,
	committed bool,
) {
	var oldTip ochainsync.Tip
	var previousGeneration uint64
	if previous != nil {
		oldTip = previous.currentTip
		previousGeneration = previous.generation
	}
	_, span := tracing.StartBlock(
		ls.lifecycleContext(),
		tracing.StageCommit,
		"ledger.view.published",
		ls.currentTip.Point.Hash,
		nil,
		trace.WithTimestamp(at),
	)
	span.SetAttributes(tipObservationAttrs("ledger.old_tip", oldTip)...)
	span.SetAttributes(tipObservationAttrs("ledger.new_tip", ls.currentTip)...)
	span.SetAttributes(ls.diagnosticAttrsLocked(committed)...)
	rollbackGeneration := ls.chainRollbackGeneration.Load()
	span.SetAttributes(
		tracing.Unsigned("ledger.previous_generation", previousGeneration),
		tracing.Unsigned("ledger.snapshot_generation", ls.snapshotGeneration),
		tracing.Unsigned("ledger.context_generation", contextGeneration),
		tracing.Unsigned(
			"ledger.rollback_generation",
			rollbackGeneration,
		),
		tracing.Unsigned(
			"ledger.chain_generation",
			rollbackGeneration,
		),
		attribute.Bool(
			"ledger.tip_changed",
			!sameChainTip(oldTip, ls.currentTip),
		),
	)
	span.End(trace.WithTimestamp(at))
}

type appliedBlockObservation struct {
	block           ledger.Block
	validated       bool
	snapshotCovered bool
}

func tracePublishedBlocks(
	ctx context.Context,
	blocks []appliedBlockObservation,
	generation uint64,
	at time.Time,
) {
	if !tracing.Complete() {
		return
	}
	for i, observed := range blocks {
		tracing.ObserveHeader(ctx, "block.applied", observed.block, at,
			tracing.Unsigned("ledger.snapshot_generation", generation),
			attribute.Int("batch.size", len(blocks)),
			attribute.Int("batch.index", i),
			attribute.Bool("ledger.validation_enabled", observed.validated),
			attribute.Bool("ledger.snapshot_covered", observed.snapshotCovered),
		)
	}
}

func (ls *LedgerState) beginForkObservation(
	candidate *forkCandidate,
) trace.Span {
	if !tracing.Complete() {
		return nil
	}
	tip := candidate.ancestor
	if len(candidate.path) > 0 {
		tip = candidate.path[len(candidate.path)-1].Point
	}
	// Completed callbacks carry the ID even when the request call has not
	// returned to bind candidate.requestID yet. These delivered IDs are immutable.
	var requestID uint64
	consistent := len(candidate.blocks) > 0
	for i, block := range candidate.blocks {
		if i == 0 {
			requestID = block.RequestId
		}
		consistent = consistent && block.RequestId != 0 &&
			block.RequestId == requestID
	}
	if !consistent {
		tracing.MarkIncomplete()
	}
	_, span := tracing.StartBlock(ls.lifecycleContext(), tracing.StageRollback,
		"ledger.fork.candidate", tip.Hash, nil,
		trace.WithAttributes(
			attribute.String(
				"peer.connection_id",
				candidate.connection.String(),
			),
			tracing.Unsigned("request.id", requestID),
			attribute.Bool("request.correlated", consistent),
			attribute.String(
				"fork.ancestor.hash",
				hex.EncodeToString(candidate.ancestor.Hash),
			),
			tracing.Unsigned("fork.ancestor.slot", candidate.ancestor.Slot),
			tracing.Unsigned("fork.header_generation", candidate.generation),
			tracing.Unsigned(
				"ledger.rollback_generation",
				ls.chainRollbackGeneration.Load(),
			),
			attribute.Int("fork.blocks", len(candidate.blocks)),
		))
	span.SetAttributes(
		tipObservationAttrs("fork.old_tip", candidate.localTip)...)
	return span
}

func (ls *LedgerState) traceForkInstalled(
	candidate *forkCandidate,
	blocks []ledger.Block,
	observation trace.Span,
) {
	at := time.Now()
	newTip := ls.chain.Tip()
	rollbackGeneration := ls.chainRollbackGeneration.Load()
	attrs := tipObservationAttrs("fork.new_tip", newTip)
	attrs = append(
		attrs,
		tracing.Unsigned(
			"ledger.rollback_generation",
			rollbackGeneration,
		),
		tracing.Unsigned(
			"ledger.chain_generation",
			rollbackGeneration,
		),
	)
	observation.AddEvent(
		"fork.installed",
		trace.WithTimestamp(at),
		trace.WithAttributes(attrs...),
	)
	for i, block := range blocks {
		tracing.ObserveHeader(
			ls.lifecycleContext(),
			"block.selected",
			block,
			at,
			attribute.String(
				"fork.id",
				observation.SpanContext().SpanID().String(),
			),
			attribute.String("selection.validation", "ledger"),
			attribute.Int("fork.index", i),
			attribute.String(
				"fork.ancestor.hash",
				hex.EncodeToString(candidate.ancestor.Hash),
			),
			tracing.Unsigned("fork.ancestor.slot", candidate.ancestor.Slot),
		)
	}
}

// traceBatchCommit records a block.commit span for every sampled block of a
// committed batch. Blocks commit together in one database transaction, so
// each span covers the whole batch commit: start to end.
func traceBatchCommit(
	ctx context.Context,
	blocks []ledger.Block,
	start, end time.Time,
) {
	for _, block := range blocks {
		_, span := tracing.StartHeader(
			ctx,
			tracing.StageCommit,
			"block.commit",
			block,
			trace.WithTimestamp(start),
		)
		if span.IsRecording() {
			span.SetAttributes(
				attribute.Int("batch.size", len(blocks)),
				attribute.String("block.outcome", "adopted"),
			)
		}
		span.End(trace.WithTimestamp(end))
	}
}

// traceRollback records a block.rolled_back span in the trace of every
// block a rollback to point removed.
func traceRollback(
	ctx context.Context,
	to ocommon.Point,
	blocks []models.Block,
) {
	for _, block := range blocks {
		_, span := tracing.StartBlock(
			ctx,
			tracing.StageRollback,
			"block.rolled_back",
			block.Hash,
			nil,
		)
		if span.IsRecording() {
			span.SetAttributes(
				attribute.Int("rollback.depth", len(blocks)),
				tracing.Uint64("rollback.to_slot", to.Slot),
				attribute.String(
					"rollback.to_hash",
					hex.EncodeToString(to.Hash),
				),
			)
			if tracing.Complete() {
				span.SetAttributes(
					tracing.Unsigned("block.slot", block.Slot),
					tracing.Unsigned("block.number", block.Number),
					attribute.String(
						"block.parent",
						hex.EncodeToString(block.PrevHash),
					),
				)
			}
		}
		span.End()
	}
}

// rollbackTraceBlocks returns the blocks a rollback to point removes, for
// traceRollback. Callers usually pass nil and leave the payload to be read
// from the chain, and that read yields nothing when no event consumer is
// subscribed, so the blocks are read here, before they are deleted, whenever
// tracing is enabled. A failed read only loses the spans.
func (ls *LedgerState) rollbackTraceBlocks(
	ctx context.Context,
	point ocommon.Point,
	provided []models.Block,
) []models.Block {
	if provided != nil || !tracing.Enabled() || ls.db == nil {
		return provided
	}
	var blocks []models.Block
	txn := ls.ledgerDB().Begin(ctx, false)
	err := ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		var err error
		blocks, err = database.BlocksAfterSlotTxn(
			dbadapter.Unwrap(txn),
			point.Slot,
		)
		return err
	})
	if err != nil {
		tracing.MarkIncomplete()
		ls.config.Logger.Debug(
			"cannot read blocks for rollback trace",
			"component", "ledger",
			"error", err,
		)
		return nil
	}
	return blocks
}

// catchupTrace is the ledger.catchup session span, open from startup until
// the node first reaches the upstream tip. Epoch transitions crossed while
// it is open record under it.
type catchupTrace struct {
	mu   sync.Mutex
	span trace.Span
}

func (ls *LedgerState) beginCatchupTrace(ctx context.Context) {
	ls.catchup.mu.Lock()
	defer ls.catchup.mu.Unlock()
	if ls.catchup.span != nil {
		return
	}
	//nolint:spancheck // endCatchupTrace ends it
	_, ls.catchup.span = tracing.Start(
		context.WithoutCancel(ctx),
		"ledger.catchup",
	)
}

func (ls *LedgerState) endCatchupTrace() {
	ls.catchup.mu.Lock()
	defer ls.catchup.mu.Unlock()
	if ls.catchup.span == nil {
		return
	}
	ls.catchup.span.End()
	ls.catchup.span = nil
}

// catchupContext returns ctx carrying the open catch-up span, or ctx
// unchanged once the node has reached the tip. Cancellation and values still
// come from ctx.
func (ls *LedgerState) catchupContext(ctx context.Context) context.Context {
	ls.catchup.mu.Lock()
	defer ls.catchup.mu.Unlock()
	if ls.catchup.span == nil {
		return ctx
	}
	return trace.ContextWithSpan(ctx, ls.catchup.span)
}
