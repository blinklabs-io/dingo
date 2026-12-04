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

package lifecycle

import (
	"context"
	"encoding/hex"
	"errors"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type localSnapshotObservation struct {
	span     trace.Span
	started  time.Time
	tip      ochainsync.Tip
	tipKnown bool
	ended    bool
}

func startLocalSnapshotObservation(
	ctx context.Context,
	trigger string,
	started time.Time,
) *localSnapshotObservation {
	if started.IsZero() {
		return nil
	}
	_, span := tracing.StartAt(ctx, "snapshot.local", started,
		attribute.String("snapshot.trigger", trigger),
	)
	return &localSnapshotObservation{span: span, started: started}
}

func (o *localSnapshotObservation) setTip(tip ochainsync.Tip) {
	if o == nil {
		return
	}
	o.tip = tip
	o.tip.Point.Hash = append([]byte(nil), tip.Point.Hash...)
	o.tipKnown = true
}

func (o *localSnapshotObservation) end(err error) {
	if o == nil || o.ended {
		return
	}
	ended := time.Now()
	o.ended = true
	outcome := "completed"
	if err != nil {
		outcome = "failed"
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) {
			outcome = "cancelled"
		}
	}
	o.span.SetAttributes(
		attribute.String("snapshot.outcome", outcome),
		attribute.Bool("snapshot.finalized", err == nil),
		attribute.Bool("snapshot.tip_known", o.tipKnown),
		attribute.Int64(
			"snapshot.duration_ns",
			ended.Sub(o.started).Nanoseconds(),
		),
	)
	if o.tipKnown {
		o.span.SetAttributes(
			tracing.Unsigned("snapshot.tip_slot", o.tip.Point.Slot),
			tracing.Unsigned("snapshot.tip_block_number", o.tip.BlockNumber),
			attribute.String(
				"snapshot.tip_hash",
				hex.EncodeToString(o.tip.Point.Hash),
			),
		)
	}
	tracing.EndAt(o.span, err, ended)
}
