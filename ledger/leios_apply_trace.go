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
	"errors"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const leiosEndorserBlockSpanName = "block.apply.leios.endorser_block"

// leiosEndorserBlockTiming accumulates the work done on one endorser block.
// Validation and effect application alternate per transaction, so each is a
// sum rather than one interval.
type leiosEndorserBlockTiming struct {
	validationRan bool
	validation    time.Duration
	apply         time.Duration
	storage       time.Duration
}

// startLeiosEndorserBlockSpan starts the span of one endorser-block
// application under the certifying ranking block's block.apply span. An
// unticked boundary closure applies before that span exists, so its span joins
// the certifying block's trace directly. header is that certifying block's
// header, which lets the pool list decide sampling before any header stage
// has; it is nil when the closure applies under the block's own span.
func startLeiosEndorserBlockSpan(
	ctx context.Context,
	rbPoint ocommon.Point,
	header lcommon.BlockHeader,
) (context.Context, trace.Span) {
	if trace.SpanFromContext(ctx).IsRecording() {
		return tracing.Start(ctx, leiosEndorserBlockSpanName)
	}
	if header != nil {
		return tracing.StartHeader(
			ctx,
			tracing.StageApply,
			leiosEndorserBlockSpanName,
			header,
		)
	}
	return tracing.StartBlock(
		ctx,
		tracing.StageApply,
		leiosEndorserBlockSpanName,
		rbPoint.Hash,
		nil,
	)
}

func endLeiosEndorserBlockSpan(
	span trace.Span,
	rbPoint ocommon.Point,
	ebSlot uint64,
	ebHash []byte,
	transactions int,
	timing leiosEndorserBlockTiming,
	err error,
) {
	if span.IsRecording() {
		outcome := "applied"
		var validationErr *leiosEndorserBlockValidationError
		switch {
		case errors.As(err, &validationErr):
			outcome = "invalid"
		case err != nil:
			outcome = "error"
		}
		span.SetAttributes(
			attribute.String("block.hash", hex.EncodeToString(rbPoint.Hash)),
			tracing.Uint64("block.slot", rbPoint.Slot),
			attribute.String(
				"leios.endorser_block.hash", hex.EncodeToString(ebHash),
			),
			tracing.Uint64("leios.endorser_block.slot", ebSlot),
			attribute.Int("leios.endorser_block.transactions", transactions),
			attribute.Bool(
				"leios.endorser_block.validation_ran", timing.validationRan,
			),
			attribute.String("leios.endorser_block.outcome", outcome),
			attribute.Int64(
				"leios.endorser_block.validation_duration_ns",
				timing.validation.Nanoseconds(),
			),
			attribute.Int64(
				"leios.endorser_block.apply_duration_ns",
				timing.apply.Nanoseconds(),
			),
			attribute.Int64(
				"leios.endorser_block.storage_duration_ns",
				timing.storage.Nanoseconds(),
			),
		)
	}
	tracing.End(span, err)
}
