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

package mempool

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
)

func admissionOutcome(
	err error,
	invalid bool,
	verdict *tracing.ValidationVerdict,
) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return "cancelled"
	}
	if errors.Is(err, ErrPendingStateMoved) {
		return "transient"
	}
	if _, ok := errors.AsType[*MempoolFullError](err); ok {
		return "capacity"
	}
	if errors.Is(err, ErrTransactionAlreadyApplied) {
		return "already_applied"
	}
	if errors.Is(err, ErrInputResolution) || errors.Is(err, ErrNilValidator) ||
		errors.Is(err, ErrMempoolStopped) {
		return "infrastructure"
	}
	if invalid {
		return "invalid"
	}
	if _, ok := errors.AsType[*submittedTxValidationError](err); ok {
		return verdict.Outcome()
	}
	return "infrastructure"
}

type mutationObservation struct {
	pool          uint64
	sequence      uint64
	at            time.Time
	cause         string
	hashes        []string
	count         int
	cborBytes     int64
	retainedBytes int64
	removals      revalidationRemovals
}

type revalidationRemovals struct {
	included     []string
	invalidated  []string
	unclassified []string
}

func newMutationObservations() *[]mutationObservation {
	if !tracing.Complete() {
		return nil
	}
	return new([]mutationObservation)
}

func emitCollectedMutations(ctx context.Context, observations *[]mutationObservation) {
	if observations != nil {
		emitMutationObservations(ctx, *observations)
	}
}

func classifyRevalidationRemovals(
	hashes []string,
	isApplied func([]byte) (bool, error),
	verdicts map[string]string,
) revalidationRemovals {
	var ret revalidationRemovals
	if !tracing.Complete() {
		return ret
	}
	for _, hash := range hashes {
		raw, err := hex.DecodeString(hash)
		if err != nil || isApplied == nil {
			ret.unclassified = append(ret.unclassified, hash)
			continue
		}
		applied, err := isApplied(raw)
		if err != nil {
			ret.unclassified = append(ret.unclassified, hash)
		} else if applied {
			ret.included = append(ret.included, hash)
		} else if verdicts[hash] == "invalid" {
			ret.invalidated = append(ret.invalidated, hash)
		} else {
			ret.unclassified = append(ret.unclassified, hash)
		}
	}
	return ret
}

func (m *Mempool) captureRevalidationLocked(
	hashes []string,
	removals revalidationRemovals,
	observations *[]mutationObservation,
) {
	if !tracing.Complete() {
		return
	}
	if observations == nil {
		tracing.MarkIncomplete()
		return
	}
	m.captureMutationLocked("revalidation", hashes, observations)
	(*observations)[len(*observations)-1].removals = removals
	if len(removals.unclassified) != 0 {
		tracing.MarkIncomplete()
	}
}

// captureMutationLocked freezes the post-mutation state while the pool write
// lock is held. The operation owns observations and emits them after releasing
// its pool, consumer, mutation, rebuild and validation locks.
func (m *Mempool) captureMutationLocked(
	cause string,
	hashes []string,
	observations *[]mutationObservation,
) {
	if !tracing.Complete() {
		return
	}
	if observations == nil {
		tracing.MarkIncomplete()
		return
	}
	if m.observationID == 0 {
		m.observationID = tracing.NextOperation()
	}
	m.observationSeq++
	if m.observationSeq == 0 {
		tracing.MarkIncomplete()
	}
	*observations = append(*observations, mutationObservation{
		pool: m.observationID, sequence: m.observationSeq, at: time.Now(),
		cause: cause, hashes: slices.Clone(hashes), count: len(m.transactions),
		cborBytes: m.transactionCborBytes, retainedBytes: m.currentSizeBytes,
	})
}

func emitMutationObservations(ctx context.Context, observations []mutationObservation) {
	for _, observation := range observations {
		slices.Sort(observation.hashes)
		slices.Sort(observation.removals.included)
		slices.Sort(observation.removals.invalidated)
		slices.Sort(observation.removals.unclassified)
		tracing.Observe(
			ctx,
			"mempool.mutation",
			observation.at,
			tracing.Unsigned("mempool.id", observation.pool),
			tracing.Unsigned("mempool.mutation.sequence", observation.sequence),
			attribute.String("mempool.mutation.cause", observation.cause),
			attribute.StringSlice(
				"mempool.mutation.tx_ids",
				observation.hashes,
			),
			attribute.Int("mempool.count", observation.count),
			attribute.Int64(
				"mempool.transaction_cbor_bytes",
				observation.cborBytes,
			),
			attribute.Int64(
				"mempool.retained_bytes",
				observation.retainedBytes,
			),
			attribute.StringSlice(
				"mempool.mutation.included_ids",
				observation.removals.included,
			),
			attribute.StringSlice(
				"mempool.mutation.invalidated_ids",
				observation.removals.invalidated,
			),
			attribute.StringSlice(
				"mempool.mutation.unclassified_ids",
				observation.removals.unclassified,
			),
		)
	}
}
