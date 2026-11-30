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
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
)

type densityObservation struct {
	value       float64
	tip, oldest ochainsync.Tip
	window      int
	source      string
}

type countedUtxoView interface {
	Count() (uint64, error)
	Tip() (ocommon.Point, bool, error)
}

type cardinalityObservation struct {
	tip    ochainsync.Tip
	epoch  uint64
	era    uint
	count  uint64
	known  bool
	source string
}

// diagnosticAttrsLocked adds no ledger query or scan: density reuses the
// selected window already read for metrics, and count is the set's maintained
// cardinality. A single immutable store view binds its count to its point.
func (ls *LedgerState) diagnosticAttrsLocked(
	committed bool,
) []attribute.KeyValue {
	started := time.Now()
	attrs := []attribute.KeyValue{
		tracing.Unsigned("ledger.epoch", ls.currentEpoch.EpochId),
	}
	density := ls.tipDensity
	if density.source == "" && ls.currentTip.BlockNumber == 0 &&
		ls.currentTip.Point.Slot == 0 {
		density.source = "genesis"
	}
	densityKnown := density.source != "" &&
		sameChainTip(density.tip, ls.currentTip)
	attrs = append(
		attrs,
		attribute.Bool("ledger.density.available", densityKnown),
	)
	if densityKnown {
		attrs = append(
			attrs,
			attribute.Float64("ledger.density", density.value),
			attribute.String("ledger.density.source", density.source),
			attribute.Int(
				"ledger.density.requested_window_blocks",
				density.window,
			),
		)
		attrs = append(
			attrs,
			tipObservationAttrs(
				"ledger.density.window_start",
				density.oldest,
			)...)
		attrs = append(
			attrs,
			tipObservationAttrs("ledger.density.window_end", density.tip)...)
	}
	count, countKnown, reason := ls.publishedUtxoCountLocked(committed)
	attrs = append(
		attrs,
		attribute.Bool("ledger.utxo_count.available", countKnown),
		attribute.String("ledger.utxo_count.source", reason),
	)
	if countKnown {
		attrs = append(attrs, tracing.Unsigned("ledger.utxo_count", count))
	}
	return append(
		attrs,
		attribute.Int64(
			"ledger.diagnostics.capture_ns",
			time.Since(started).Nanoseconds(),
		),
	)
}

func (ls *LedgerState) publishedUtxoCountLocked(
	committed bool,
) (uint64, bool, string) {
	if ls.txValidationTransitions.Load() != 0 && !committed {
		cached := ls.cardinality
		if cached.epoch == ls.currentEpoch.EpochId &&
			cached.era == ls.currentEra.Id &&
			sameChainTip(cached.tip, ls.currentTip) {
			return cached.count, cached.known, cached.source
		}
		return 0, false, "unpublished_transition"
	}
	count, known, source := ls.captureUtxoCountLocked()
	ls.cardinality = cardinalityObservation{
		tip:    cloneTip(ls.currentTip),
		epoch:  ls.currentEpoch.EpochId,
		era:    ls.currentEra.Id,
		count:  count,
		known:  known,
		source: source,
	}
	return count, known, source
}

func (ls *LedgerState) captureUtxoCountLocked() (uint64, bool, string) {
	if ls.utxoSetFailed.Load() {
		return 0, false, "failed_set"
	}
	snapshotter, ok := ls.config.UtxoSet.(UtxoSetSnapshotter)
	if !ok {
		return 0, false, "no_snapshot"
	}
	view, release, err := snapshotter.SnapshotUtxoSet()
	if err != nil {
		tracing.MarkIncomplete()
		return 0, false, "snapshot_error"
	}
	defer release()
	counter, ok := view.(countedUtxoView)
	if !ok {
		return 0, false, "no_counter"
	}
	point, hasTip, err := counter.Tip()
	if err != nil {
		tracing.MarkIncomplete()
		return 0, false, "tip_error"
	}
	if !hasTip &&
		(ls.currentTip.Point.Slot != 0 || len(ls.currentTip.Point.Hash) != 0) {
		return 0, false, "uninitialized_set"
	}
	if point.Slot != ls.currentTip.Point.Slot ||
		!bytes.Equal(point.Hash, ls.currentTip.Point.Hash) {
		return 0, false, "different_point"
	}
	count, err := counter.Count()
	if err != nil {
		tracing.MarkIncomplete()
		return 0, false, "count_error"
	}
	return count, true, "live_set_snapshot"
}
