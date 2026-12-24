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
	"context"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// The fixed intervals are an independent arithmetic oracle. The actual SDK,
// completion processor, stdout exporter and stream reader supply the wire data.
func forgeSourceFixture(t *testing.T) ([]byte, []experiment.NativeObservation) {
	t.Helper()
	var output bytes.Buffer
	exporter, err := stdouttrace.New(
		stdouttrace.WithWriter(&output),
		stdouttrace.WithPrettyPrint(),
	)
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(completion),
	)
	tracer := provider.Tracer(tracing.Name)
	at := time.Now()
	start := func(ctx context.Context, name string, ns int64, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
		return tracer.Start(
			ctx,
			name,
			trace.WithTimestamp(at.Add(time.Duration(ns))),
			trace.WithAttributes(attrs...),
		)
	}
	end := func(s trace.Span, ns int64) { s.End(trace.WithTimestamp(at.Add(time.Duration(ns)))) }
	for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
		_, span := start(
			t.Context(),
			name,
			0,
			attribute.Bool("observation.complete", true),
			attribute.Int("transport.records", 0),
			attribute.Int("receive.records", 0),
		)
		end(span, 0)
	}
	hashA, hashB := strings.Repeat("a", 64), strings.Repeat("b", 64)
	rootAttrs := func(s trace.Span, outcome string, checked, leader bool, count uint64) {
		s.SetAttributes(
			attribute.String(
				"forge.attempt",
				s.SpanContext().SpanID().String(),
			),
			attribute.String("forge.outcome", outcome),
			attribute.Bool("forge.leader_checked", checked),
			attribute.Bool("forge.leader", leader),
			tracing.Unsigned("forge.signed_count", count),
		)
	}
	ctx, root := start(
		t.Context(),
		"block.forge.attempt",
		100,
		tracing.Unsigned("forge.slot", 42),
	)
	rootAttrs(root, "adopted", true, true, 2)
	_, leader := start(
		ctx,
		"block.forge.leader_check",
		110,
		attribute.Bool("forge.leader", true),
		attribute.Bool("forge.checker_panic", false),
	)
	end(leader, 130)
	buildCtx, build := start(ctx, "block.forge.build", 140)
	passCtx, pass := start(
		buildCtx,
		"block.forge.build_pass",
		145,
		tracing.Unsigned("forge.build_pass", 1),
		attribute.Bool("forge.phase.failed", false),
	)
	_, phase := start(passCtx, "block.forge.context", 150)
	end(phase, 170)
	_, phase = start(
		passCtx,
		"block.forge.mempool_snapshot",
		170,
		attribute.Int("mempool.snapshot_count", 3),
	)
	end(phase, 180)
	viewCtx, view := start(passCtx, "block.forge.ledger_view_session", 180)
	_, phase = start(viewCtx, "block.forge.select", 185)
	end(phase, 210)
	end(view, 220)
	signed := func(hash string, number uint64, ns int64, known bool) {
		// Signed blocks have a hash-derived trace, not the attempt's trace.
		blockID, err := trace.TraceIDFromHex(hash[:32])
		require.NoError(t, err)
		parent := trace.NewSpanContext(
			trace.SpanContextConfig{
				TraceID:    blockID,
				SpanID:     trace.SpanID{1},
				TraceFlags: trace.FlagsSampled,
			},
		)
		_, s := start(
			trace.ContextWithSpanContext(t.Context(), parent),
			"block.forge.signed",
			ns,
			attribute.String(
				"forge.attempt",
				root.SpanContext().SpanID().String(),
			),
			tracing.Unsigned("forge.candidate", number),
			attribute.String("block.hash", hash),
			attribute.String("block.parent", ""),
			tracing.Unsigned("block.slot", 42),
			tracing.Unsigned("block.number", 7),
			attribute.Bool("forge.signing_time_known", known),
		)
		end(s, ns)
	}
	signed(hashA, 1, 230, true)
	end(pass, 240)
	_, pass = start(
		buildCtx,
		"block.forge.build_pass",
		250,
		tracing.Unsigned("forge.build_pass", 2),
		attribute.Bool("forge.phase.failed", false),
	)
	signed(hashB, 2, 280, false)
	end(pass, 290)
	end(build, 300)
	_, adopted := start(
		t.Context(),
		"block.forge.self_adopted",
		320,
		attribute.String("forge.attempt", root.SpanContext().SpanID().String()),
		attribute.String("block.hash", hashB),
		attribute.String("block.parent", ""),
		tracing.Unsigned("block.slot", 42), tracing.Unsigned("block.number", 7),
	)
	end(adopted, 320)
	end(root, 350)

	ctx, root = start(
		t.Context(),
		"block.forge.attempt",
		400,
		tracing.Unsigned("forge.slot", 43),
	)
	rootAttrs(root, "not_leader", true, false, 0)
	_, leader = start(
		ctx,
		"block.forge.leader_check",
		410,
		attribute.Bool("forge.leader", false),
		attribute.Bool("forge.checker_panic", false),
	)
	end(leader, 425)
	end(root, 430)
	_, root = start(t.Context(), "block.forge.attempt", 450)
	rootAttrs(root, "error", false, false, 0)
	end(root, 460)
	ctx, pre := start(
		t.Context(),
		"block.forge.leios.precompute",
		10,
		tracing.Unsigned("precompute.id", 1),
		tracing.Unsigned("forge.slot", 42),
		attribute.String("block.parent", hashA),
		attribute.String("precompute.outcome", "ready"),
	)
	_, phase = start(ctx, "block.forge.leios.select", 20)
	end(phase, 60)
	end(pre, 80)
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
			func(record experiment.JSONRecord) error {
				if err := capture.Observe(record.Raw); err != nil {
					return err
				}
				rows, err := experiment.NativeObservations(record.Raw)
				observations = append(observations, rows...)
				return err
			},
		),
	)
	require.NoError(t, capture.Verify())
	return output.Bytes(), observations
}

func analyzeForge(
	rows []experiment.NativeObservation,
) (*NativeForgeAnalysis, error) {
	var r NativeForgeReducer
	for _, row := range rows {
		if err := r.Observe(row); err != nil {
			return nil, err
		}
	}
	return r.Finish()
}

func TestNativeForgeRetainsAttemptsCandidatesAndPrecomputation(t *testing.T) {
	t.Parallel()
	_, rows := forgeSourceFixture(t)
	slices.Reverse(rows)
	result, err := analyzeForge(rows)
	require.NoError(t, err)
	require.Len(t, result.Attempts, 3)
	require.Len(t, result.Precomputations, 1)
	require.Equal(
		t,
		map[string]uint64{"adopted": 1, "not_leader": 1, "error": 1},
		result.Outcomes,
	)
	a := result.Attempts[0]
	require.EqualValues(t, 42, *a.Slot)
	require.Len(t, a.Candidates, 2)
	require.Nil(t, a.Candidates[0].SelfAdopted)
	require.True(t, a.Candidates[0].SigningKnown)
	require.NotNil(t, a.Candidates[1].SelfAdopted)
	require.False(t, a.Candidates[1].SigningKnown)
	require.Len(t, a.Candidates[0].Timings, 3)
	for i, expected := range []int64{130, 100, 50} {
		require.NotNil(t, a.Candidates[0].Timings[i].DurationNS)
		require.Equal(t, expected, *a.Candidates[0].Timings[i].DurationNS)
		require.NotNil(t, a.Candidates[0].Timings[i].FromSequence)
	}
	for _, timing := range a.Candidates[1].Timings {
		require.Nil(t, timing.DurationNS)
		require.Equal(
			t,
			"builder did not supply a signing instant",
			timing.Unavailable,
		)
	}
	require.Nil(t, result.Attempts[2].Slot)
	expected := map[string][]int64{
		"block.forge.leader_check": {
			20,
		}, "block.forge.build": {160}, "block.forge.build_pass": {95, 40},
		"block.forge.context": {
			20,
		}, "block.forge.mempool_snapshot": {10}, "block.forge.ledger_view_session": {40}, "block.forge.select": {25},
	}
	actual := make(map[string][]int64)
	for _, p := range a.Phases {
		require.Empty(t, p.Unavailable)
		require.NotNil(t, p.DurationNS)
		actual[p.Observation.Name] = append(
			actual[p.Observation.Name],
			*p.DurationNS,
		)
	}
	require.Equal(t, expected, actual)
	require.EqualValues(t, 40, *result.Precomputations[0].Phases[0].DurationNS)
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded NativeForgeAnalysis
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, result, &decoded)
}

func TestNativeForgeRejectsMissingOrContradictoryEvidence(t *testing.T) {
	t.Parallel()
	_, original := forgeSourceFixture(t)
	cases := []struct {
		name   string
		mutate func([]experiment.NativeObservation) []experiment.NativeObservation
	}{
		{
			"missing attempt",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				return slices.DeleteFunc(
					rows,
					func(o experiment.NativeObservation) bool { return o.Name == "block.forge.attempt" },
				)
			},
		},
		{
			"missing candidate",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				return slices.DeleteFunc(
					rows,
					func(o experiment.NativeObservation) bool { return o.Name == "block.forge.signed" },
				)
			},
		},
		{
			"missing self adoption",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				return slices.DeleteFunc(
					rows,
					func(o experiment.NativeObservation) bool { return o.Name == "block.forge.self_adopted" },
				)
			},
		},
		{
			"missing leadership",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				return slices.DeleteFunc(
					rows,
					func(o experiment.NativeObservation) bool { return o.Name == "block.forge.leader_check" },
				)
			},
		},
		{
			"duplicate",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation { return append(rows, rows[2]) },
		},
		{
			"cross source",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.signed" {
						rows[i].Source = "other"
						break
					}
				}
				return rows
			},
		},
		{
			"phase orphan",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.context" {
						rows[i].Parent = json.RawMessage(`{}`)
					}
				}
				return rows
			},
		},
		{
			"phase cycle",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.context" {
						rows[i].Parent = rows[i].Context
					}
				}
				return rows
			},
		},
		{
			"candidate numbering",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.signed" {
						rows[i].Attributes["forge.candidate"] = json.RawMessage(
							`"3"`,
						)
						break
					}
				}
				return rows
			},
		},
		{
			"unknown self adoption",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.self_adopted" {
						rows[i].Attributes["block.hash"] = json.RawMessage(
							`"` + strings.Repeat("c", 64) + `"`,
						)
					}
				}
				return rows
			},
		},
		{
			"wrong leadership",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.leader_check" {
						rows[i].Attributes["forge.leader"] = json.RawMessage(
							`false`,
						)
						break
					}
				}
				return rows
			},
		},
		{
			"build pass gap",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.build_pass" {
						rows[i].Attributes["forge.build_pass"] = json.RawMessage(
							`"3"`,
						)
						break
					}
				}
				return rows
			},
		},
		{
			"outside parent",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.context" {
						n := *rows[i].Clock.EndNS + 1000
						rows[i].Clock.EndNS = &n
					}
				}
				return rows
			},
		},
		{
			"short block hash",
			func(rows []experiment.NativeObservation) []experiment.NativeObservation {
				for i := range rows {
					if rows[i].Name == "block.forge.signed" {
						rows[i].Attributes["block.hash"] = json.RawMessage(
							`"aabb"`,
						)
						break
					}
				}
				return rows
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := slices.Clone(original)
			for i := range rows {
				rows[i].Attributes = maps.Clone(rows[i].Attributes)
			}
			result, err := analyzeForge(tc.mutate(rows))
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestNativeForgeAbsentClockRetainsCountsWithoutTiming(t *testing.T) {
	t.Parallel()
	_, rows := forgeSourceFixture(t)
	for i := range rows {
		rows[i].Clock = experiment.NativeClock{}
	}
	result, err := analyzeForge(rows)
	require.NoError(t, err)
	require.Len(t, result.Attempts, 3)
	for _, a := range result.Attempts {
		for _, p := range a.Phases {
			require.Nil(t, p.DurationNS)
			require.NotEmpty(t, p.Unavailable)
		}
	}
}

func TestRecordedForgeWiringReconcilesActualSource(t *testing.T) {
	t.Parallel()
	raw, _ := forgeSourceFixture(t)
	directory := resourceRecordingFixture(t, true, nil, raw)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.NotNil(t, result.Nodes[0].Forge)
	require.Len(t, result.Nodes[0].Forge.Attempts, 3)
	require.Len(t, result.Nodes[0].Forge.Precomputations, 1)
}

func TestNativeForgeRepeatedHashDoesNotCollapseSigningInstances(t *testing.T) {
	t.Parallel()
	_, rows := forgeSourceFixture(t)
	for i := range rows {
		if rows[i].Name == "block.forge.signed" ||
			rows[i].Name == "block.forge.self_adopted" {
			rows[i].Attributes = maps.Clone(rows[i].Attributes)
			rows[i].Attributes["block.hash"] = json.RawMessage(
				`"` + strings.Repeat("b", 64) + `"`,
			)
		}
	}
	result, err := analyzeForge(rows)
	require.NoError(t, err)
	a := result.Attempts[0]
	require.Len(t, a.Candidates, 2)
	require.Equal(t, []uint64{1, 2}, a.SelfAdoption.Candidates)
	require.Nil(t, a.Candidates[0].SelfAdopted)
	require.Nil(t, a.Candidates[1].SelfAdopted)
}

func TestNativeForgeLifetimesAndAmbiguousBuildBoundaries(t *testing.T) {
	t.Parallel()
	_, rows := forgeSourceFixture(t)
	second := slices.Clone(rows)
	for i := range second {
		second[i].Source = "second-source"
	}
	result, err := analyzeForge(append(slices.Clone(rows), second...))
	require.NoError(t, err)
	require.Len(t, result.Attempts, 6)
	require.Len(t, result.Precomputations, 2)
	var signedAt int64
	for _, o := range rows {
		if o.Name == "block.forge.signed" &&
			string(o.Attributes["forge.candidate"]) == `"1"` {
			signedAt = *o.Clock.StartNS
		}
	}
	for i := range rows {
		if rows[i].Name == "block.forge.build_pass" &&
			string(rows[i].Attributes["forge.build_pass"]) == `"2"` {
			rows[i].Clock.StartNS = &signedAt
		}
	}
	result, err = analyzeForge(rows)
	require.NoError(t, err)
	timing := result.Attempts[0].Candidates[0].Timings[2]
	require.Nil(t, timing.DurationNS)
	require.Equal(
		t,
		"signing instant matches multiple native build passes",
		timing.Unavailable,
	)
}

func TestNativeForgeOriginParentKeepsNativeEncodingsAndRejectsOtherParents(
	t *testing.T,
) {
	t.Parallel()
	for _, tc := range []struct {
		name, parent string
		number       uint64
		valid        bool
	}{
		{"origin", strings.Repeat("0", 64), 0, true},
		{"non-origin", strings.Repeat("0", 64), 7, false},
		{"different-parent", strings.Repeat("d", 64), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, rows := forgeSourceFixture(t)
			for i := range rows {
				if rows[i].Name == "block.forge.signed" ||
					rows[i].Name == "block.forge.self_adopted" {
					rows[i].Attributes["block.number"], _ = json.Marshal(
						strconv.FormatUint(tc.number, 10),
					)
				}
				if rows[i].Name == "block.forge.self_adopted" {
					rows[i].Attributes["block.parent"], _ = json.Marshal(
						tc.parent,
					)
				}
			}
			got, err := analyzeForge(rows)
			if !tc.valid {
				require.ErrorContains(t, err, "signed candidate parent")
				return
			}
			require.NoError(t, err)
			candidate := got.Attempts[0].Candidates[1]
			require.Empty(t, candidate.Parent)
			require.Equal(
				t,
				"signed_origin_null_decoded_zero_hash",
				candidate.ParentCorrespondence,
			)
			require.Equal(
				t,
				json.RawMessage(`""`),
				candidate.Observation.Attributes["block.parent"],
			)
			require.Equal(
				t,
				json.RawMessage(`"`+tc.parent+`"`),
				candidate.SelfAdopted.Attributes["block.parent"],
			)
		})
	}
}
