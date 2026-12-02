//go:build linux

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

package benchci

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func admissionSourceFixture(t *testing.T) ([]byte, []experiment.NativeObservation) {
	t.Helper()
	previous, wasEnabled, cfg := otel.GetTracerProvider(), tracing.Enabled(), tracing.CurrentConfig()
	var output bytes.Buffer
	exporter, err := stdouttrace.New(stdouttrace.WithWriter(&output), stdouttrace.WithPrettyPrint())
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(completion))
	otel.SetTracerProvider(provider)
	tracing.Configure(tracing.Config{Complete: true})
	t.Cleanup(func() {
		tracing.Disable()
		if wasEnabled {
			tracing.Configure(cfg)
		}
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(t.Context())
	})
	hash, other := strings.Repeat("a", 64), strings.Repeat("b", 64)
	pool := tracing.NextOperation()
	emitMutation := func(sequence uint64, cause string, count, cbor, retained int) {
		tracing.Observe(
			t.Context(),
			"mempool.mutation",
			time.Now(),
			tracing.Unsigned(
				"mempool.id",
				pool,
			),
			tracing.Unsigned("mempool.mutation.sequence", sequence),
			attribute.String(
				"mempool.mutation.cause",
				cause,
			),
			attribute.StringSlice("mempool.mutation.tx_ids", []string{hash}),
			attribute.Int(
				"mempool.count",
				count,
			),
			attribute.Int("mempool.transaction_cbor_bytes", cbor),
			attribute.Int("mempool.retained_bytes", retained),
			attribute.StringSlice(
				"mempool.mutation.included_ids",
				nil,
			),
			attribute.StringSlice("mempool.mutation.invalidated_ids", nil),
			attribute.StringSlice("mempool.mutation.unclassified_ids", nil),
		)
	}
	group := tracing.BeginAdmissionGroup(
		"tx-submission",
		"peer",
		42,
		51,
		[]string{hash, hash, other, ""},
	)
	ctx, sub := group.Submission(t.Context(), hash)
	for _, step := range []struct {
		outcome, effect string
		validation      []string
	}{
		{"capacity", "", []string{"capacity"}},
		{"admitted", "admitted", []string{"transient", "completed"}},
		{"duplicate", "duplicate", []string{"completed"}},
	} {
		callCtx, call := tracing.BeginAdmissionCall(ctx)
		attemptCtx, attempt := tracing.BeginAdmissionAttempt(callCtx)
		for i, outcome := range step.validation {
			at := time.Now()
			attempt.BeginValidationAttempt()
			if i == len(step.validation)-1 && step.effect != "" {
				mutation := uint64(0)
				if step.effect == "admitted" {
					mutation = 1
					emitMutation(mutation, "admitted", 1, 100, 200)
				}
				tracing.AdmissionEffect(attemptCtx, step.effect, hash, pool, mutation)
			}
			attempt.EndValidationAttempt(at, outcome)
		}
		attempt.Finish(hash, step.outcome)
		call.Finish("", nil)
	}
	sub.Finish("")
	ctx, sub = group.Submission(t.Context(), hash)
	attemptCtx, attempt := tracing.BeginAdmissionAttempt(ctx)
	at := time.Now()
	attempt.BeginValidationAttempt()
	tracing.AdmissionEffect(attemptCtx, "duplicate", hash, pool, 0)
	attempt.EndValidationAttempt(at, "completed")
	attempt.Finish(hash, "duplicate")
	sub.Finish("")
	ctx, sub = group.Submission(t.Context(), other)
	callCtx, call := tracing.BeginAdmissionCall(ctx)
	_, attempt = tracing.BeginAdmissionAttempt(callCtx)
	at = time.Now()
	attempt.BeginValidationAttempt()
	attempt.EndValidationAttempt(at, "invalid")
	attempt.Finish(other, "invalid")
	call.Finish("", errors.New("invalid"))
	sub.Finish("")
	group.Finish()
	emitMutation(2, "included", 0, 0, 0)
	for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
		_, span := provider.Tracer(tracing.Name).
			Start(t.Context(), name, trace.WithAttributes(attribute.Bool("observation.complete", true), attribute.Int("transport.records", 0), attribute.Int("receive.records", 0)))
		span.End()
	}
	require.NoError(t, completion.Finalize(t.Context(), provider))
	var observations []experiment.NativeObservation
	var capture experiment.NativeCapture
	require.NoError(
		t,
		experiment.CaptureStream(
			bytes.NewReader(output.Bytes()),
			io.Discard,
			experiment.NewJournal(io.Discard),
			"node.stdout",
			1,
			func(row experiment.JSONRecord) error {
				if err := capture.Observe(row.Raw); err != nil {
					return err
				}
				values, err := experiment.NativeObservations(row.Raw)
				observations = append(observations, values...)
				return err
			},
		),
	)
	require.NoError(t, capture.Verify())
	return bytes.Clone(output.Bytes()), observations
}

func analyzeAdmissions(
	t *testing.T,
	observations []experiment.NativeObservation,
) (*NativeAdmissionAnalysis, error) {
	t.Helper()
	var reducer NativeAdmissionReducer
	for _, o := range observations {
		if err := reducer.Observe(o); err != nil {
			return nil, err
		}
	}
	return reducer.Finish()
}

func TestNativeAdmissionsCountLogicalMembersInsteadOfRetries(t *testing.T) {
	// Not t.Parallel: the source fixture replaces process-global tracing state.
	_, observations := admissionSourceFixture(t)
	slices.Reverse(observations)
	result, err := analyzeAdmissions(t, observations)
	require.NoError(t, err)
	require.EqualValues(t, 4, result.Totals.Submitted)
	require.EqualValues(t, 1, result.Totals.Admitted)
	require.EqualValues(t, 3, result.Totals.NotAdded)
	require.EqualValues(t, 5, result.Totals.Calls)
	require.EqualValues(t, 5, result.Totals.PoolAttempts)
	require.EqualValues(t, 6, result.Totals.ValidationAttempts)
	require.EqualValues(t, 1, result.Totals.PoolInvalidRejections)
	require.Equal(
		t,
		map[string]uint64{"admitted": 1, "duplicate": 1, "invalid": 1, "cancelled": 1},
		result.Totals.Effects,
	)
	require.Equal(
		t,
		map[string]uint64{"duplicate": 2, "invalid": 1, "cancelled": 1},
		result.Totals.Terminal,
	)
	require.NotNil(t, result.Totals.NotAddedRatio)
	require.Equal(t, 0.75, *result.Totals.NotAddedRatio)
	require.Len(t, result.Pools, 2)
	require.EqualValues(t, 100, result.Pools[0].CommonBytes)
	require.EqualValues(t, 200, result.Pools[0].RetainedBytes)
	require.Zero(t, result.Pools[1].Count)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded NativeAdmissionAnalysis
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, *result, decoded)
}

func TestNativeAdmissionSourceLifetimesAndAbsentTimingRemainDistinct(t *testing.T) {
	// Not t.Parallel: the source fixture replaces process-global tracing state.
	_, first := admissionSourceFixture(t)
	_, second := admissionSourceFixture(t)
	for i := range first {
		first[i].Clock = experiment.NativeClock{}
	}
	result, err := analyzeAdmissions(t, append(first, second...))
	require.NoError(t, err)
	require.EqualValues(t, 8, result.Totals.Submitted)
	require.EqualValues(t, 2, result.Totals.Admitted)
	empty, err := analyzeAdmissions(t, nil)
	require.NoError(t, err)
	require.Nil(t, empty.Totals.NotAddedRatio)
}

func TestNativeAdmissionGraphRejectsMissingOrContradictoryEvidence(t *testing.T) {
	// Not t.Parallel: the source fixture replaces process-global tracing state.
	for _, failure := range []string{"group", "submission", "call", "attempt", "validation", "duplicate", "peer", "hash", "members", "summary", "mutation hash", "unclassified removal", "sequence gap", "missing occupancy"} {
		t.Run(failure, func(t *testing.T) {
			_, observations := admissionSourceFixture(t)
			var changed []experiment.NativeObservation
			applied := false
			for _, o := range observations {
				if !applied {
					drop := map[string]string{
						"group":      "tx.admission.group",
						"submission": "tx.admission.submission",
						"call":       "tx.admission.call",
						"attempt":    "tx.admission.attempt",
						"validation": "tx.admission.validation_attempt",
					}
					if o.Name == drop[failure] {
						applied = true
						continue
					}
					if failure == "duplicate" && o.Name == "tx.admission.submission" {
						changed = append(changed, o)
						applied = true
					}
					if o.Name == "tx.admission.call" {
						if failure == "peer" {
							o.Attributes["peer.connection_id"] = json.RawMessage(`"other"`)
							applied = true
						}
						if failure == "hash" {
							o.Attributes["tx.hash"], _ = json.Marshal(strings.Repeat("c", 64))
							applied = true
						}
					}
					if o.Name == "tx.admission.group" {
						if failure == "members" {
							o.Attributes["admission.group.tx_ids"], _ = json.Marshal(
								[]string{
									strings.Repeat("a", 64),
									strings.Repeat("a", 64),
									strings.Repeat("c", 64),
									"",
								},
							)
							applied = true
						}
						if failure == "summary" {
							o.Attributes["admission.group.admitted"] = json.RawMessage(`0`)
							applied = true
						}
					}
					if o.Name == "mempool.mutation" {
						if failure == "mutation hash" {
							o.Attributes["mempool.mutation.tx_ids"], _ = json.Marshal(
								[]string{strings.Repeat("c", 64)},
							)
							applied = true
						}
						if failure == "unclassified removal" {
							o.Attributes["mempool.mutation.unclassified_ids"], _ = json.Marshal(
								[]string{strings.Repeat("a", 64)},
							)
							applied = true
						}
						if failure == "sequence gap" &&
							bytes.Equal(o.Attributes["mempool.mutation.sequence"], []byte(`"2"`)) {
							o.Attributes["mempool.mutation.sequence"] = json.RawMessage(`"3"`)
							applied = true
						}
						if failure == "missing occupancy" {
							delete(o.Attributes, "mempool.transaction_cbor_bytes")
							applied = true
						}
					}
				}
				changed = append(changed, o)
			}
			require.True(t, applied)
			result, err := analyzeAdmissions(t, changed)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestRecordedAdmissionWiringReconcilesTheActualSource(t *testing.T) {
	// Not t.Parallel: the source fixture replaces process-global tracing state.
	raw, _ := admissionSourceFixture(t)
	directory := resourceRecordingFixture(t, true, nil, raw)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.NotNil(t, result.Nodes[0].Admissions)
	require.EqualValues(t, 4, result.Nodes[0].Admissions.Totals.Submitted)
	require.EqualValues(t, 1, result.Nodes[0].Admissions.Totals.Admitted)
}

func TestNativeAdmissionsRejectInventedCallsAndInsertionClaims(t *testing.T) {
	// Not t.Parallel: the source fixture replaces process-global tracing state.
	for _, failure := range []string{"calls", "orphan insertion", "repeated insertion", "validation hash"} {
		t.Run(failure, func(t *testing.T) {
			_, rows := admissionSourceFixture(t)
			var lastMutation experiment.NativeObservation
			changed := false
			for i := range rows {
				o := &rows[i]
				if failure == "calls" {
					if o.Name == "tx.admission.group" {
						count, err := nativeCountValue(o.Attributes, "admission.group.calls")
						require.NoError(t, err)
						o.Attributes["admission.group.calls"], _ = json.Marshal(count + 1)
					}
					if !changed && o.Name == "tx.admission.submission" {
						for _, key := range []string{"admission.calls", "admission.retries"} {
							count, err := nativeCountValue(o.Attributes, key)
							require.NoError(t, err)
							o.Attributes[key], _ = json.Marshal(count + 1)
						}
						changed = true
					}
				}
				if o.Name == "mempool.mutation" {
					lastMutation = *o
				}
				if failure == "repeated insertion" {
					o.Clock = experiment.NativeClock{}
					if !changed && o.Name == "tx.admission.attempt" &&
						bytes.Equal(o.Attributes["admission.effect"], []byte(`"duplicate"`)) {
						o.Attributes["admission.effect"] = json.RawMessage(`"admitted"`)
						o.Attributes["mempool.mutation.sequence"] = json.RawMessage(`"1"`)
						changed = true
					}
				}
				if failure == "validation hash" && !changed &&
					o.Name == "tx.admission.validation_attempt" {
					o.Attributes["tx.hash"], _ = json.Marshal(strings.Repeat("c", 64))
					changed = true
				}
			}
			if failure == "orphan insertion" {
				lastMutation.Attributes = maps.Clone(lastMutation.Attributes)
				lastMutation.Sequence += 1000
				lastMutation.Attributes["mempool.mutation.sequence"] = json.RawMessage(`"3"`)
				lastMutation.Attributes["mempool.mutation.cause"] = json.RawMessage(`"admitted"`)
				lastMutation.Attributes["mempool.mutation.tx_ids"], _ = json.Marshal(
					[]string{strings.Repeat("b", 64)},
				)
				lastMutation.Attributes["mempool.count"] = json.RawMessage(`1`)
				lastMutation.Attributes["mempool.transaction_cbor_bytes"] = json.RawMessage(`50`)
				lastMutation.Attributes["mempool.retained_bytes"] = json.RawMessage(`70`)
				rows = append(rows, lastMutation)
				changed = true
			}
			require.True(t, changed)
			result, err := analyzeAdmissions(t, rows)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}
