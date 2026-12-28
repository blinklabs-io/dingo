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
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
)

const leiosEndorserSpanName = "block.apply.leios.endorser_block"

// useValidator installs a Dijkstra validator that runs after waiting for the
// monotonic clock to advance, so a recorded validation duration is nonzero.
func (f *leiosCertApplyFixture) useValidator(result error) {
	original := eras.DijkstraEraDesc
	era := original
	era.ValidateTxFunc = func(
		tx lcommon.Transaction, slot uint64,
		state lcommon.LedgerState, pp lcommon.ProtocolParameters,
	) error {
		for start := time.Now(); time.Since(start) == 0; { //nolint:revive // spin until the clock advances
		}
		if result != nil {
			return result
		}
		return original.ValidateTxFunc(tx, slot, state, pp)
	}
	f.ls.currentEra = era
	f.ls.activeEras = []eras.EraDesc{era}
	f.ls.publishSnapshotsLocked()
}

func TestLeiosEndorserBlockApplySpan(t *testing.T) {
	// Not t.Parallel: replaces the process-wide tracer provider and block
	// tracing configuration.
	testCases := []struct {
		name            string
		recordEarlier   bool
		validatorErr    error
		removeWitnesses bool
		outcome         string
		validationRan   bool
		effectsRecorded bool
	}{
		{
			name:            "validated and applied",
			outcome:         "applied",
			validationRan:   true,
			effectsRecorded: true,
		},
		{
			name:          "validation skipped for a recorded transaction",
			recordEarlier: true,
			outcome:       "applied",
		},
		{
			name:            "rejected",
			removeWitnesses: true,
			outcome:         "invalid",
			validationRan:   true,
		},
		{
			name:          "local validation failure",
			validatorErr:  errors.New("local failure"),
			outcome:       "error",
			validationRan: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Not t.Parallel: see the parent test.
			recorder := testutil.RecordSpans(t)
			f := newLeiosCertApplyFixture(t)
			f.useValidator(tc.validatorErr)
			if tc.removeWitnesses {
				f.removeEndorserWitnesses()
			}
			parent := f.announce()
			if tc.recordEarlier {
				earlier := leiosApplyTestRankingPoint(0x81)
				require.NoError(t, f.db.Transaction(t.Context(), true).Do(
					func(txn *database.Txn) error {
						_, _, _, err := f.ls.applyEndorserBlock(
							t.Context(), txn, earlier, 1, earlier.Slot,
							leiosApplyTestEbHash(0x82), f.ebTxs,
						)
						return err
					},
				))
			}
			certifier, offsets, envParent := f.certifyingChild(parent)
			require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
				t.Context(), []gledger.Block{certifier},
			))
			testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})

			err := f.process(certifier, offsets, envParent)
			if tc.outcome == "applied" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			ended := recorder.Ended()
			applies := spansNamed(ended, "block.apply")
			require.Len(t, applies, 1)
			ebSpans := spansNamed(ended, leiosEndorserSpanName)
			require.Len(t, ebSpans, 1)
			span := ebSpans[0]
			require.Equal(t,
				applies[0].SpanContext().SpanID(), span.Parent().SpanID())
			require.Equal(t,
				applies[0].SpanContext().TraceID(), span.SpanContext().TraceID())

			attrs := spanAttributes(span)
			require.Equal(t, hex.EncodeToString(f.ebHash.Bytes()),
				attrs["leios.endorser_block.hash"].AsString())
			require.Equal(t, int64(leiosCertApplyAnnouncingSlot),
				attrs["leios.endorser_block.slot"].AsInt64())
			require.Equal(t, hex.EncodeToString(certifier.Hash().Bytes()),
				attrs["block.hash"].AsString())
			require.Equal(t, int64(leiosCertApplyCertifyingSlot),
				attrs["block.slot"].AsInt64())
			require.Equal(t, int64(1),
				attrs["leios.endorser_block.transactions"].AsInt64())
			require.Equal(t, tc.outcome,
				attrs["leios.endorser_block.outcome"].AsString())
			ran, ok := attrs["leios.endorser_block.validation_ran"]
			require.True(t, ok)
			require.Equal(t, tc.validationRan, ran.AsBool())
			if tc.outcome == "applied" {
				require.NotEqual(t, codes.Error, span.Status().Code)
			} else {
				require.Equal(t, codes.Error, span.Status().Code)
			}

			validation, ok := attrs["leios.endorser_block.validation_duration_ns"]
			require.True(t, ok)
			apply, ok := attrs["leios.endorser_block.apply_duration_ns"]
			require.True(t, ok)
			storage, ok := attrs["leios.endorser_block.storage_duration_ns"]
			require.True(t, ok)
			if tc.validationRan {
				require.Positive(t, validation.AsInt64())
			} else {
				require.Zero(t, validation.AsInt64())
			}
			if tc.effectsRecorded {
				require.Positive(t, apply.AsInt64())
			} else {
				require.Zero(t, apply.AsInt64())
			}
			if tc.outcome == "applied" {
				require.Positive(t, storage.AsInt64())
			} else {
				require.Zero(t, storage.AsInt64())
			}
			require.LessOrEqual(t,
				validation.AsInt64()+apply.AsInt64()+storage.AsInt64(),
				span.EndTime().Sub(span.StartTime()).Nanoseconds())
		})
	}
}

// The boundary closure applies before the certifying block's block.apply span
// exists, so its span joins the certifying block's trace directly.
func TestLeiosUntickedClosureSpanJoinsCertifyingBlockTrace(t *testing.T) {
	// Not t.Parallel: replaces the process-wide tracer provider and block
	// tracing configuration.
	recorder := testutil.RecordSpans(t)
	f := newLeiosCertApplyFixture(t)
	parent := f.announce()
	certifier, _, _ := f.certifyingChild(parent)
	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certifier},
	))
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})

	require.NoError(t, f.db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return f.ls.applyUntickedBoundaryClosure(
				t.Context(), txn, certifier,
				ocommon.Point{
					Slot: parent.SlotNumber(),
					Hash: parent.Hash().Bytes(),
				},
			)
		},
	))

	spans := spansNamed(recorder.Ended(), leiosEndorserSpanName)
	require.Len(t, spans, 1)
	require.Equal(t,
		tracing.BlockTraceID(certifier.Hash().Bytes()),
		spans[0].SpanContext().TraceID())
	attrs := spanAttributes(spans[0])
	require.Equal(t, hex.EncodeToString(certifier.Hash().Bytes()),
		attrs["block.hash"].AsString())
	require.Equal(t, "applied",
		attrs["leios.endorser_block.outcome"].AsString())
	require.True(t, attrs["leios.endorser_block.validation_ran"].AsBool())
}

// With ratio sampling off, a certifying block sampled only because its issuer
// is on the pool list must have its boundary closure traced too. The closure
// applies before the block's own header stages could force the decision.
func TestLeiosUntickedClosureSpanFollowsIssuerPoolSampling(t *testing.T) {
	// Not t.Parallel: replaces the process-wide tracer provider and block
	// tracing configuration.
	recorder := testutil.RecordSpans(t)
	f := newLeiosCertApplyFixture(t)
	parent := f.announce()
	certifier, _, _ := f.certifyingChild(parent)
	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certifier},
	))
	testutil.ConfigureBlockTracing(t, tracing.Config{
		SampleRatio: 0,
		AlwaysSamplePools: [][28]byte{
			[28]byte(tracing.IssuerKeyHash(certifier.Header())),
		},
	})

	require.NoError(t, f.db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return f.ls.applyUntickedBoundaryClosure(
				t.Context(), txn, certifier,
				ocommon.Point{
					Slot: parent.SlotNumber(),
					Hash: parent.Hash().Bytes(),
				},
			)
		},
	))

	spans := spansNamed(recorder.Ended(), leiosEndorserSpanName)
	require.Len(t, spans, 1)
	require.Equal(t,
		tracing.BlockTraceID(certifier.Hash().Bytes()),
		spans[0].SpanContext().TraceID())
}
