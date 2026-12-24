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
	"encoding/hex"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestForkObservationUsesDeliveredRequestBeforeLateBinding(t *testing.T) {
	fixture := newForkCandidateFixture(t, 432000)
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	candidate := &forkCandidate{
		connection: fixture.connId,
		ancestor:   fixture.ancestorTip.Point,
		blocks:     []BlockfetchEvent{{RequestId: 42}, {RequestId: 42}},
	}
	// The range call has delivered bodies but has not returned its request ID.
	span := fixture.ls.beginForkObservation(candidate)
	span.End()
	require.Equal(
		t,
		"42",
		spanAttributes(recorder.Ended()[0])["request.id"].AsString(),
	)
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestForkObservationDoesNotCallMissingStateInvalid(t *testing.T) {
	fixture := newChainsyncRollbackFixture(t)
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	blocks, err := fixtures.GenerateAlonzoChain(
		fixture.ancestorTip.BlockNumber+1,
		lcommon.NewBlake2b256(
			fixture.ancestorTip.Point.Hash,
		),
		fixture.currentTip.Point.Slot+9,
		1,
		1,
	)
	require.NoError(t, err)
	candidate := &forkCandidate{
		connection: fixture.connId,
		ancestor:   fixture.ancestorTip.Point,
		localTip:   fixture.currentTip,
		generation: fixture.ls.loadConsensusSnapshot().generation,
		path: []ChainsyncEvent{
			{
				Point: ocommon.NewPoint(
					blocks[0].SlotNumber(),
					blocks[0].Hash().Bytes(),
				),
			},
		},
		blocks: []BlockfetchEvent{{RequestId: 42, Block: blocks[0]}},
	}
	fixture.ls.finishForkCandidate(candidate)
	spans := spansNamed(recorder.Ended(), "ledger.fork.candidate")
	require.Len(t, spans, 1)
	require.Equal(t, codes.Error, spans[0].Status().Code)
	require.Equal(
		t,
		"validation_error",
		spanAttributes(spans[0])["fork.outcome"].AsString(),
	)
	require.Contains(t, spans[0].Status().Description, "epoch state")
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteForkObservationsSeparateValidationInstallationAndApplication(
	t *testing.T,
) {
	fixture := newForkCandidateFixture(t, 432000)
	blocks, err := fixtures.GenerateAlonzoChain(
		fixture.ancestorTip.BlockNumber+1,
		lcommon.NewBlake2b256(fixture.ancestorTip.Point.Hash),
		fixture.currentTip.Point.Slot+9, 1, 2)
	require.NoError(t, err)
	authorizeForkProducers(t, fixture, blocks)
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	tracing.SetNearTipFor(context.Background(), false)
	runLedgerPipeline(t, fixture)
	deliverForkCandidate(t, fixture, blocks)
	requireLedgerTipAt(t, fixture, blocks[len(blocks)-1])
	testutil.WaitForCondition(t, func() bool {
		spans := recorder.Ended()
		return len(spansNamed(spans, "block.applied")) >= len(blocks) &&
			len(spansNamed(spans, "ledger.fork.candidate")) == 1
	}, testutil.AsyncWait, "applied block observations")
	selected := spansNamed(recorder.Ended(), "block.selected")
	validated := spansNamed(recorder.Ended(), "block.fork_validated")
	require.Len(t, selected, len(blocks))
	require.Len(t, validated, len(blocks))
	for i, block := range blocks {
		attrs := spanAttributes(selected[i])
		require.Equal(t, block.Hash().String(), attrs["block.hash"].AsString())
		require.Equal(
			t,
			block.PrevHash().String(),
			attrs["block.parent"].AsString(),
		)
		require.Equal(t, "ledger", attrs["selection.validation"].AsString())
		require.False(
			t,
			validated[i].StartTime().After(selected[i].StartTime()),
		)
	}
	candidates := spansNamed(recorder.Ended(), "ledger.fork.candidate")
	require.Len(t, candidates, 1)
	require.Equal(
		t,
		"installed",
		spanAttributes(candidates[0])["fork.outcome"].AsString(),
	)
	require.Equal(
		t,
		hex.EncodeToString(fixture.currentTip.Point.Hash),
		spanAttributes(candidates[0])["fork.old_tip.hash"].AsString(),
	)
	var applied []sdktrace.ReadOnlySpan
	for _, span := range spansNamed(recorder.Ended(), "block.applied") {
		for _, block := range blocks {
			if spanAttributes(span)["block.hash"].AsString() == block.Hash().
				String() {
				applied = append(applied, span)
			}
		}
	}
	require.Len(t, applied, len(blocks))
	for _, span := range applied {
		require.NotEmpty(
			t,
			spanAttributes(span)["ledger.snapshot_generation"].AsString(),
		)
		require.NotZero(t, spanAttributes(span)["batch.size"].AsInt64())
	}
	rollbacks := spansNamed(recorder.Ended(), "ledger.rollback.attempt")
	require.NotEmpty(t, rollbacks)
	committed := false
	for _, rollback := range rollbacks {
		committed = committed ||
			spanAttributes(rollback)["rollback.committed"].AsBool()
	}
	require.True(t, committed)
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteRefusedRollbackDoesNotReportCommittedEffects(t *testing.T) {
	fixture := newChainsyncRollbackFixture(t)
	fixture.ls.mithrilLedgerSlot = fixture.currentTip.Point.Slot
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	err := fixture.ls.rollbackWithBlocks(
		t.Context(),
		fixture.ancestorTip.Point,
		nil,
		false,
	)
	require.ErrorIs(t, err, ErrRollbackExceedsMithrilBoundary)
	rollbacks := spansNamed(recorder.Ended(), "ledger.rollback.attempt")
	require.Len(t, rollbacks, 1)
	require.False(
		t,
		spanAttributes(rollbacks[0])["rollback.committed"].AsBool(),
	)
	require.Equal(t, codes.Error, rollbacks[0].Status().Code)
	require.Empty(t, spansNamed(recorder.Ended(), "block.rolled_back"))
	require.Equal(t, fixture.currentTip.Point, fixture.ls.Tip().Point)
}

func spansNamed(
	spans []sdktrace.ReadOnlySpan,
	name string,
) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Name() == name {
			out = append(out, span)
		}
	}
	return out
}

func fixtureLedgerBlocks(t *testing.T) []ledger.Block {
	t.Helper()
	_, raw := loadBlockProcessingFixture(t)
	blocks := make([]ledger.Block, 0, len(raw))
	for _, r := range raw {
		b, err := ledger.NewBlockFromCbor(r.Type, r.Cbor)
		require.NoError(t, err)
		blocks = append(blocks, b)
	}
	return blocks
}

// Not t.Parallel: installs a recording OpenTelemetry provider and the block
// tracing configuration, both process globals.
func TestFailedBlockApplySpanMarksOutcome(t *testing.T) {
	fx := loadUtxoMemoPreprodFixture(t)
	spans := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	block := &validityOutcomeTestBlock{header: fx.block.Header()}
	point := ocommon.NewPoint(fx.blockSlot, block.Hash().Bytes())

	err := fx.db.Transaction(context.Background(), true).
		Do(func(txn *database.Txn) error {
			_, err := fx.dingoLS.ledgerProcessBlock(
				context.Background(),
				txn,
				point,
				block,
				true,
				false,
				false,
				[]byte{1},
				envelopeParent{origin: true},
				&database.BlockIngestionResult{},
				eras.ConwayEraDesc,
				fx.dingoLS.currentPParams,
				nil,
				0,
				0,
				false,
			)
			return err
		})
	require.Error(t, err)

	applied := spansNamed(spans.Ended(), "block.apply")
	require.Len(t, applied, 1)
	require.Equal(t, codes.Error, applied[0].Status().Code)
	require.Equal(
		t,
		"error",
		spanAttributes(applied[0])["block.outcome"].AsString(),
	)
	require.Equal(
		t,
		tracing.BlockTraceID(block.Hash().Bytes()),
		applied[0].SpanContext().TraceID(),
	)
}

// Not t.Parallel: installs a recording OpenTelemetry provider and the block
// tracing configuration, both process globals.
func TestCommitSpanPerSampledBlockInBatch(t *testing.T) {
	blocks := fixtureLedgerBlocks(t)
	spans := testutil.RecordSpans(t)
	const ratio = 0.5
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: ratio})
	sampler := sdktrace.TraceIDRatioBased(ratio)
	want := 0
	for _, b := range blocks {
		result := sampler.ShouldSample(sdktrace.SamplingParameters{
			ParentContext: context.Background(),
			TraceID:       tracing.BlockTraceID(b.Hash().Bytes()),
		})
		if result.Decision == sdktrace.RecordAndSample {
			want++
		}
	}
	require.NotZero(t, want)
	require.Less(t, want, len(blocks))
	start := time.Unix(1_000, 0)
	end := start.Add(time.Second)

	traceBatchCommit(context.Background(), blocks, start, end)

	committed := spansNamed(spans.Ended(), "block.commit")
	require.Len(t, committed, want)
	for _, span := range committed {
		require.Equal(t, start, span.StartTime())
		require.Equal(t, end, span.EndTime())
		attrs := spanAttributes(span)
		require.Equal(t, int64(len(blocks)), attrs["batch.size"].AsInt64())
		require.Equal(t, "adopted", attrs["block.outcome"].AsString())
	}
}

// Not t.Parallel: installs a recording OpenTelemetry provider and the block
// tracing configuration, both process globals.
func TestRollbackSpanPerRolledBackBlock(t *testing.T) {
	spans := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	rolledBack := []models.Block{
		{Hash: lcommon.Blake2b256Hash([]byte("a")).Bytes(), Slot: 12},
		{Hash: lcommon.Blake2b256Hash([]byte("b")).Bytes(), Slot: 11},
	}
	to := ocommon.NewPoint(10, lcommon.Blake2b256Hash([]byte("t")).Bytes())

	traceRollback(context.Background(), to, rolledBack)

	got := spansNamed(spans.Ended(), "block.rolled_back")
	require.Len(t, got, 2)
	for i, span := range got {
		require.Equal(
			t,
			tracing.BlockTraceID(rolledBack[i].Hash),
			span.SpanContext().TraceID(),
		)
		attrs := spanAttributes(span)
		require.Equal(t, int64(2), attrs["rollback.depth"].AsInt64())
		require.Equal(t, int64(10), attrs["rollback.to_slot"].AsInt64())
	}
}

// Not t.Parallel: installs a recording OpenTelemetry provider and the block
// tracing configuration, both process globals.
func TestRollbackOfPoolForcedBlockIsTraced(t *testing.T) {
	spans := testutil.RecordSpans(t)
	pool := [28]byte{9}
	testutil.ConfigureBlockTracing(t, tracing.Config{
		SampleRatio:       0,
		AlwaysSamplePools: [][28]byte{pool},
	})
	hash := lcommon.Blake2b256Hash([]byte("forced")).Bytes()
	_, applied := tracing.StartBlock(
		context.Background(),
		tracing.StageApply,
		"block.apply",
		hash,
		pool[:],
	)
	applied.End()

	traceRollback(
		context.Background(),
		ocommon.NewPoint(1, nil),
		[]models.Block{{Hash: hash, Slot: 2}},
	)

	require.Len(t, spansNamed(spans.Ended(), "block.rolled_back"), 1)
}

// Not t.Parallel: installs a recording OpenTelemetry provider and the block
// tracing configuration, both process globals.
func TestEveryCommittedRollbackTracesItsBlocks(t *testing.T) {
	fixture := newChainsyncRollbackFixture(t)
	removed, err := database.BlockByPoint(
		context.Background(),
		fixture.ls.db,
		fixture.currentTip.Point,
	)
	require.NoError(t, err)
	require.NoError(t, fixture.ls.chain.Rollback(
		context.Background(),
		fixture.ancestorTip.Point,
	))
	spans := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})

	require.NoError(t, fixture.ls.rollbackWithBlocks(
		context.Background(),
		fixture.ancestorTip.Point,
		[]models.Block{removed},
		false,
	))

	got := spansNamed(spans.Ended(), "block.rolled_back")
	require.Len(t, got, 1)
	require.Equal(
		t,
		tracing.BlockTraceID(removed.Hash),
		got[0].SpanContext().TraceID(),
	)
}
