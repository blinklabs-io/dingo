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
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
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

func resourceNativeStream(t *testing.T, extra ...func(trace.Tracer)) []byte {
	return resourceNativeStreamFixture(t, true, extra...)
}

func resourceNativeStreamFixture(
	t *testing.T,
	includeSnapshot bool,
	extra ...func(trace.Tracer),
) []byte {
	t.Helper()
	var raw bytes.Buffer
	exporter, err := stdouttrace.New(
		stdouttrace.WithWriter(&raw),
		stdouttrace.WithPrettyPrint(),
	)
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(completion),
	)
	for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
		_, span := provider.Tracer(tracing.Name).
			Start(t.Context(), name, trace.WithAttributes(
				attribute.Bool(
					"observation.complete",
					true,
				),
				attribute.Int("transport.records", 0),
				attribute.Int("receive.records", 0),
			))
		span.End()
	}
	if includeSnapshot {
		start := time.Now()
		_, snapshot := provider.Tracer(tracing.Name).
			Start(t.Context(), "snapshot.local", trace.WithTimestamp(start), trace.WithAttributes(
				attribute.String("snapshot.trigger", "manual"),
				attribute.String("snapshot.outcome", "completed"),
				attribute.Bool("snapshot.finalized", true),
				attribute.Bool("snapshot.tip_known", true),
				attribute.Int64("snapshot.duration_ns", 5_000_000),
				attribute.String("snapshot.tip_slot", "42"),
				attribute.String("snapshot.tip_block_number", "7"),
				attribute.String("snapshot.tip_hash", strings.Repeat("b", 64)),
			),
			)
		snapshot.End(trace.WithTimestamp(start.Add(5 * time.Millisecond)))
	}
	for _, observe := range extra {
		observe(provider.Tracer(tracing.Name))
	}
	require.NoError(t, completion.Finalize(t.Context(), provider))
	return raw.Bytes()
}

func TestValidateResourceTerminationBindsObservedSelectedChains(t *testing.T) {
	t.Parallel()
	target := uint64(8)
	plan := resourcePlan{
		MeasurementNS: int64(time.Minute),
		IOProfile:     &experiment.IOProfileResolution{},
		Termination: &experiment.ChainTermination{
			BlockSynced: &target,
		},
		Nodes: []resourceNodePlan{
			{Process: experiment.ProcessSpec{Name: "dingo"}, Eligible: true},
			{Process: experiment.ProcessSpec{Name: "reference"}, Eligible: true},
		},
	}
	observed := &resourceTermination{
		Target: *plan.Termination,
		Snapshots: []struct {
			Node      string `json:"node"`
			Connected bool   `json:"connected"`
			Tip       struct {
				Slot  uint64 `json:"slot"`
				Block uint64 `json:"block"`
			} `json:"tip"`
		}{
			{Node: "dingo", Connected: true},
			{Node: "reference", Connected: true},
		},
	}
	for index := range observed.Snapshots {
		observed.Snapshots[index].Tip.Block = target
	}
	require.NoError(
		t,
		validateResourceTermination(plan, observed, int64(30*time.Second)),
	)

	require.ErrorContains(
		t,
		validateResourceTermination(plan, nil, int64(30*time.Second)),
		"lacks a bounded compatible measurement window",
	)
	observed.Snapshots[1].Tip.Block--
	require.ErrorContains(
		t,
		validateResourceTermination(plan, observed, int64(30*time.Second)),
		"target was not reached",
	)
	plan.Termination = nil
	require.NoError(t, validateResourceTermination(plan, nil, plan.MeasurementNS))
	require.ErrorContains(
		t,
		validateResourceTermination(plan, nil, int64(30*time.Second)),
		"fixed resource trial",
	)
}

func resourceRecordingFixture(
	t *testing.T,
	native bool,
	edit func([]experiment.Record) []experiment.Record,
	streamOverride ...[]byte,
) string {
	t.Helper()
	directory := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spec := experiment.ProcessSpec{
		Name: "node", Generation: 1, Executable: "/fixture/node",
		Directory: "/fixture", StateDirectory: "/fixture/state", SHA256: strings.Repeat("a", 64),
	}
	id := experiment.ProcessIdentity{
		PID: 10, BootID: "boot", StartTicks: 20,
		Attestation: "running-image", SHA256: spec.SHA256, WorkingDirectory: spec.Directory,
		NetworkNamespace: "namespace", Arguments: []string{spec.Executable},
	}
	var rows []experiment.Record
	add := func(source, kind string, session uint64, occurrence time.Time, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(
			rows,
			experiment.Record{
				Source:     source,
				Session:    session,
				Kind:       kind,
				Occurrence: occurrence,
				Data:       raw,
			},
		)
	}
	node := resourceNodePlan{
		Process:       spec,
		Mode:          "managed",
		Eligible:      true,
		RequireNative: native,
	}
	node.Endpoint.IsDingo, node.Endpoint.IsReference = native, !native
	node.Endpoint.Role = "producer"
	add(
		"controller",
		"trial.preparation",
		0,
		base,
		resourcePlan{
			Version:       1,
			ID:            "resource-fixture",
			MeasurementNS: 3_000_000_000,
			Nodes:         []resourceNodePlan{node},
		},
	)
	add(
		"node",
		"process.start",
		1,
		base,
		map[string]any{"identity": id, "spec": spec},
	)
	add(
		"node",
		"resource.sampler.start",
		1,
		base.Add(100*time.Millisecond),
		resourceAnchor{
			ControllerNS: 100_000_000, PeriodNS: int64(time.Second), ToleranceNS: int64(100 * time.Millisecond),
		},
	)
	add(
		"controller",
		"trial.measurement.start",
		0,
		base.Add(150*time.Millisecond),
		experiment.MeasurementBoundary{
			Scheduled: base.Add(
				150 * time.Millisecond,
			), ScheduledNS: 150_000_000,
			OccurredNS: 150_000_001, DurationNS: 3_000_000_000, WakeLatenessNS: 1,
		},
	)
	for i := range int64(5) {
		at := i * int64(time.Second)
		sample := experiment.ResourceSample{
			Identity: id, Scheduled: base.Add(time.Duration(100_000_000 + at)), At: base.Add(time.Duration(110_000_000 + at)),
			ElapsedNS: at + 10_000_000, CounterStartNS: at, CounterEndNS: at + 10_000_000,
			ReadNS: 10_000_000, CPUSeconds: 10 + float64(i)*0.5, RSSBytes: 1000 + uint64(i), OSThreads: 2,
			ReadBytes: 100 + 1000*uint64(
				i,
			), WriteBytes: 200 + 2000*uint64(i), ReadChars: 300 + 3000*uint64(i), WriteChars: 400 + 4000*uint64(i),
			Clock: experiment.ClockQuality{
				At:           base.Add(time.Duration(100_000_000 + at)),
				Synchronized: false,
			},
		}
		if i > 0 {
			sample.IntervalNS = int64(time.Second)
		}
		add("node", "resource.sample", 1, time.Time{}, sample)
	}
	add(
		"node",
		"resource.sampler.final",
		1,
		base.Add(4200*time.Millisecond),
		map[string]any{
			"samples":               5,
			"controller_elapsed_ns": int64(4_200_000_000),
			"complete":              true,
		},
	)
	add(
		"controller",
		"trial.measurement.end",
		0,
		base.Add(3150*time.Millisecond),
		experiment.MeasurementBoundary{
			Scheduled: base.Add(
				3150 * time.Millisecond,
			), ScheduledNS: 3_150_000_000,
			OccurredNS: 3_150_000_001, DurationNS: 3_000_000_000, WakeLatenessNS: 1,
		},
	)
	for _, suffix := range []string{"stdout", "stderr"} {
		var raw []byte
		if suffix == "stdout" {
			if len(streamOverride) > 0 {
				raw = streamOverride[0]
			} else if native {
				raw = resourceNativeStream(t)
			}
		}
		var index, stored bytes.Buffer
		j := experiment.NewJournal(&index)
		require.NoError(
			t,
			experiment.CaptureStream(
				bytes.NewReader(raw),
				io.Discard,
				j,
				"node."+suffix,
				1,
				nil,
			),
		)
		require.NoError(t, j.Finish(nil))
		require.NoError(
			t,
			experiment.ReadJournal(
				&index,
				func(row experiment.Record) error { rows = append(rows, row); return nil },
			),
		)
		z := gzip.NewWriter(&stored)
		_, err := z.Write(raw)
		require.NoError(t, err)
		require.NoError(t, z.Close())
		name := "node.1." + suffix + ".raw.gz"
		require.NoError(
			t,
			os.WriteFile(filepath.Join(directory, name), stored.Bytes(), 0o600),
		)
		add(
			"node."+suffix,
			"stream.final",
			1,
			base,
			experiment.RawArtifact{
				Artifact:     name,
				Bytes:        int64(len(raw)),
				SHA256:       resourceFixtureHash(raw),
				Complete:     true,
				Compression:  "gzip",
				StoredBytes:  int64(stored.Len()),
				StoredSHA256: resourceFixtureHash(stored.Bytes()),
			},
		)
	}
	if edit != nil {
		rows = edit(rows)
	}
	var journal bytes.Buffer
	sequence := make(map[string]uint64)
	for i, row := range rows {
		row.Version = 1
		row.Sequence = uint64(i + 1)
		row.ElapsedNS = 10_000_000_000 + int64(i)
		row.At = base.Add(time.Duration(row.ElapsedNS))
		key := row.Source + "/" + string(rune(row.Session))
		sequence[key]++
		row.SourceSequence = sequence[key]
		raw, err := json.Marshal(row)
		require.NoError(t, err)
		journal.Write(raw)
		journal.WriteByte('\n')
	}
	footer, err := json.Marshal(struct {
		Records  uint64 `json:"records"`
		SHA256   string `json:"sha256"`
		Complete bool   `json:"complete"`
	}{uint64(len(rows)), resourceFixtureHash(journal.Bytes()), true})
	require.NoError(t, err)
	last, err := json.Marshal(
		experiment.Record{
			Version:   1,
			Sequence:  uint64(len(rows) + 1),
			Source:    "collector",
			Kind:      "journal.final",
			At:        base.Add(11 * time.Second),
			ElapsedNS: 11_000_000_000,
			Data:      footer,
		},
	)
	require.NoError(t, err)
	journal.Write(last)
	journal.WriteByte('\n')
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, "execution.jsonl"),
			journal.Bytes(),
			0o600,
		),
	)
	receipt, err := json.Marshal(struct {
		Version int    `json:"version"`
		SHA256  string `json:"journal_sha256"`
	}{1, resourceFixtureHash(journal.Bytes())})
	require.NoError(t, err)
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, "execution.complete.json"),
			append(receipt, '\n'),
			0o600,
		),
	)
	return directory
}

func resourceFixtureHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func TestResourceRecordingReducesNativeAndReferenceCounters(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{false, true} {
		result, err := ReadResourceRecording(
			resourceRecordingFixture(t, native, nil),
		)
		require.NoError(t, err)
		require.Len(t, result.Nodes, 1)
		node := result.Nodes[0]
		require.Len(t, node.Samples, 5)
		require.Len(t, node.Intervals, 4)
		require.NotNil(t, node.WholeNodeCPU)
		require.Equal(t, result.Window, node.WholeNodeCPU.Window)
		require.Equal(t, 1.0, node.WholeNodeCPU.LowerSeconds)
		require.Equal(t, 2.0, node.WholeNodeCPU.UpperSeconds)
		require.Equal(t, "node", node.WholeNodeCPU.Start.Lower.Identity.Source)
		require.Equal(
			t,
			MeasurementWindow{StartNS: 150_000_000, EndNS: 3_150_000_000},
			result.Window,
		)
		for i, where := range []string{"boundary", "inside", "inside", "boundary"} {
			require.Equal(t, where, node.Intervals[i].Location)
			require.Equal(t, 0.5, node.Intervals[i].CPUSeconds)
			require.EqualValues(t, 1000, node.Intervals[i].ReadBytes.Delta)
		}
		require.False(
			t,
			node.Samples[0].Sample.Clock.Synchronized,
			"local resource rates do not claim UTC qualification",
		)
		require.EqualValues(
			t,
			100_000_000,
			node.Intervals[0].Before.Read.StartNS,
			"sampler time must be translated to the controller origin",
		)
		if native {
			require.Len(t, node.Snapshots, 1)
			require.True(t, node.Snapshots[0].Finalized)
			require.EqualValues(t, 5_000_000, node.Snapshots[0].DurationNS)
			require.Equal(
				t,
				&SnapshotPoint{
					Slot:   42,
					Number: 7,
					Hash:   strings.Repeat("b", 64),
				},
				node.Snapshots[0].Point,
			)
		} else {
			require.Empty(t, node.Snapshots)
		}
		raw, err := json.Marshal(result)
		require.NoError(t, err)
		var decoded ResourceRecording
		require.NoError(t, json.Unmarshal(raw, &decoded))
		require.Equal(t, *result, decoded)
	}
}

func TestResourceRecordingRejectsMissingQualityAndPopulationEvidence(
	t *testing.T,
) {
	t.Parallel()
	for _, failure := range []string{"missing window offset", "missing counter", "missing sampler anchor", "missing sample", "wrong generation", "wrong PID", "unknown source", "failed read", "missing stderr", "required UTC", "missing process", "missing declaration", "native finalization"} {
		t.Run(failure, func(t *testing.T) {
			edit := func(rows []experiment.Record) []experiment.Record {
				var result []experiment.Record
				for _, row := range rows {
					if failure == "missing sampler anchor" &&
						row.Kind == "resource.sampler.start" ||
						failure == "missing stderr" &&
							row.Source == "node.stderr" ||
						failure == "missing process" &&
							row.Kind == "process.start" ||
						failure == "missing declaration" &&
							row.Kind == "trial.preparation" {
						continue
					}
					var fields map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(row.Data, &fields))
					if row.Kind == "resource.sample" {
						fields["cpu_seconds"] = json.RawMessage(`0`)
						if failure == "missing counter" {
							delete(fields, "cpu_seconds")
						}
						if failure == "missing sample" &&
							bytes.Equal(
								fields["counter_start_ns"],
								[]byte("1000000000"),
							) {
							continue
						}
						if failure == "wrong generation" {
							row.Session++
						}
						if failure == "wrong PID" {
							var id experiment.ProcessIdentity
							require.NoError(
								t,
								json.Unmarshal(fields["identity"], &id),
							)
							id.PID++
							fields["identity"], _ = json.Marshal(id)
						}
						if failure == "unknown source" {
							row.Source = "collector"
						}
						if failure == "failed read" {
							fields["error"] = json.RawMessage(`"read failed"`)
						}
					}
					if row.Kind == "trial.measurement.start" &&
						failure == "missing window offset" {
						fields["scheduled"] = json.RawMessage(
							`"2026-01-01T00:00:00Z"`,
						)
						fields["occurred_elapsed_ns"] = json.RawMessage(`1`)
						delete(fields, "scheduled_elapsed_ns")
					}
					if row.Kind == "trial.measurement.end" &&
						failure == "missing window offset" {
						fields["scheduled"] = json.RawMessage(
							`"2026-01-01T00:00:03Z"`,
						)
						fields["scheduled_elapsed_ns"] = json.RawMessage(
							`3000000000`,
						)
						fields["occurred_elapsed_ns"] = json.RawMessage(
							`3000000001`,
						)
					}
					if row.Kind == "trial.preparation" &&
						failure == "required UTC" {
						fields["require_utc"] = json.RawMessage(`true`)
						fields["clock_uncertainty_ns"] = json.RawMessage(`1000`)
					}
					if row.Kind == "trial.preparation" &&
						failure == "native finalization" {
						var p resourcePlan
						require.NoError(t, json.Unmarshal(row.Data, &p))
						p.Nodes[0].RequireNative = true
						p.Nodes[0].Endpoint.IsDingo = true
						p.Nodes[0].Endpoint.IsReference = false
						fields["nodes"], _ = json.Marshal(p.Nodes)
					}
					var err error
					row.Data, err = json.Marshal(fields)
					require.NoError(t, err)
					result = append(result, row)
				}
				return result
			}
			result, err := ReadResourceRecording(
				resourceRecordingFixture(t, false, edit),
			)
			require.Error(t, err)
			require.Nil(
				t,
				result,
				"partial resource results must not escape failed source validation",
			)
		})
	}
}

func TestResourceRecordingCannotCountOneDaemonAsTwoNodes(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			var result []experiment.Record
			for _, row := range rows {
				if row.Kind == "trial.preparation" {
					var plan resourcePlan
					require.NoError(t, json.Unmarshal(row.Data, &plan))
					node := plan.Nodes[0]
					node.Process.Name, node.Mode, node.PID = "other", "attach", 10
					plan.Nodes = append(plan.Nodes, node)
					row.Data, _ = json.Marshal(plan)
				}
				result = append(result, row)
				if row.Source == "node" &&
					(row.Kind == "process.start" || row.Kind == "resource.sampler.start" || row.Kind == "resource.sample" || row.Kind == "resource.sampler.final") {
					copy := row
					copy.Source = "other"
					if row.Kind == "process.start" {
						copy.Kind = "process.attach"
						var data struct {
							Identity experiment.ProcessIdentity `json:"identity"`
							Spec     experiment.ProcessSpec     `json:"spec"`
						}
						require.NoError(t, json.Unmarshal(row.Data, &data))
						data.Spec.Name = "other"
						copy.Data, _ = json.Marshal(data)
					}
					result = append(result, copy)
				}
			}
			return result
		},
	)
	result, err := ReadResourceRecording(directory)
	require.ErrorContains(t, err, "multiple declared nodes")
	require.Nil(t, result)
}

func TestRecordedReferenceWiringUsesTheAttestedDaemon(t *testing.T) {
	t.Parallel()
	raw := referenceFixture(
		t,
		"Resources",
		`{"CentiCpu":7912,"Threads":9,"RSS":9599819776,"Live":5630880536}`,
	)
	directory := resourceRecordingFixture(t, false, nil, raw)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].Reference, 1)
	observation := result.Nodes[0].Reference[0]
	require.Equal(t, "node", observation.Source)
	require.EqualValues(t, 1, observation.Generation)
	require.Equal(t, "Resources", observation.Namespace)
	require.JSONEq(t, `7912`, string(observation.Fields["CentiCpu"]))
	require.Nil(t, result.Nodes[0].Forge)
}

func TestWriteResourceRecordingVerifiesBeforeCreatingAndRefusesReplacement(
	t *testing.T,
) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)
	require.NoError(t, WriteResourceRecording(directory))
	raw, err := os.ReadFile(filepath.Join(directory, "resources.json"))
	require.NoError(t, err)
	var result ResourceRecording
	require.NoError(t, json.Unmarshal(raw, &result))
	require.Len(t, result.Nodes, 1)
	require.Len(t, result.Nodes[0].Intervals, 4)
	require.Error(t, WriteResourceRecording(directory))
	after, err := os.ReadFile(filepath.Join(directory, "resources.json"))
	require.NoError(t, err)
	require.Equal(t, raw, after)
	bad := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			for i, row := range rows {
				if row.Kind == "resource.sample" {
					return append(rows[:i], rows[i+1:]...)
				}
			}
			return rows
		},
	)
	require.Error(t, WriteResourceRecording(bad))
	_, err = os.Stat(filepath.Join(bad, "resources.json"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestResourceRecordingRequiresFinalPopulationAndWholeWindow(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"missing final", "wrong count", "failed final", "stopped early", "truncated window", "sample after final"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					for i, row := range rows {
						if row.Kind != "resource.sampler.final" {
							continue
						}
						switch name {
						case "missing final":
							return append(rows[:i], rows[i+1:]...)
						case "sample after final":
							rows = append(rows, rows[i-1])
						case "truncated window":
							var plan resourcePlan
							require.NoError(
								t,
								json.Unmarshal(rows[0].Data, &plan),
							)
							plan.MeasurementNS = 6_000_000_000
							var err error
							rows[0].Data, err = json.Marshal(plan)
							require.NoError(t, err)
							for j, b := range rows {
								if b.Kind != "trial.measurement.start" &&
									b.Kind != "trial.measurement.end" {
									continue
								}
								var boundary experiment.MeasurementBoundary
								require.NoError(
									t,
									json.Unmarshal(b.Data, &boundary),
								)
								boundary.DurationNS = plan.MeasurementNS
								if b.Kind == "trial.measurement.end" {
									boundary.ScheduledNS += 3_000_000_000
									boundary.OccurredNS += 3_000_000_000
									boundary.Scheduled = boundary.Scheduled.Add(
										3 * time.Second,
									)
								}
								rows[j].Data, err = json.Marshal(boundary)
								require.NoError(t, err)
							}
						default:
							var final map[string]any
							require.NoError(t, json.Unmarshal(row.Data, &final))
							switch name {
							case "wrong count":
								final["samples"] = 4
							case "failed final":
								final["complete"] = false
							case "stopped early":
								final["controller_elapsed_ns"] = 1
							}
							var err error
							rows[i].Data, err = json.Marshal(final)
							require.NoError(t, err)
						}
						break
					}
					return rows
				},
			)
			_, err := ReadResourceRecording(directory)
			require.Error(t, err)
			if name == "truncated window" {
				require.ErrorContains(t, err, "bracket the complete")
			}
		})
	}
}

func TestRecordedUTCWindowUsesMeasuredBoundsWithoutUpgradingUnqualifiedTrials(
	t *testing.T,
) {
	t.Parallel()
	for _, required := range []bool{true, false} {
		directory := resourceRecordingFixture(
			t,
			true,
			func(rows []experiment.Record) []experiment.Record {
				var plan resourcePlan
				require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
				plan.RequireUTC, plan.ClockUncertaintyNS = required, 1000
				var err error
				rows[0].Data, err = json.Marshal(plan)
				require.NoError(t, err)
				for i := range rows {
					if rows[i].Kind == "resource.sample" {
						var sample experiment.ResourceSample
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &sample),
						)
						sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
						rows[i].Data, err = json.Marshal(sample)
						require.NoError(t, err)
					}
				}
				return rows
			},
		)
		result, err := ReadResourceRecording(directory)
		require.NoError(t, err)
		require.Equal(
			t,
			UTCBound{Synchronized: required, UncertaintyNS: 17},
			result.UTCWindow.Clock,
		)
		require.Equal(
			t,
			int64(3_000_000_000),
			result.UTCWindow.End.Sub(result.UTCWindow.Start).Nanoseconds(),
		)
	}
}

func TestRecordedUTCWindowRejectsInconsistentBoundaryAndZeroMeasuredBound(
	t *testing.T,
) {
	t.Parallel()
	for _, target := range []string{"boundary", "zero bound"} {
		directory := resourceRecordingFixture(
			t,
			true,
			func(rows []experiment.Record) []experiment.Record {
				var plan resourcePlan
				require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
				plan.RequireUTC, plan.ClockUncertaintyNS = true, 1000
				var err error
				rows[0].Data, err = json.Marshal(plan)
				require.NoError(t, err)
				for i := range rows {
					if rows[i].Kind == "resource.sample" {
						var sample experiment.ResourceSample
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &sample),
						)
						sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
						if target == "zero bound" {
							sample.Clock.UncertaintyNS = 0
						}
						rows[i].Data, err = json.Marshal(sample)
						require.NoError(t, err)
					}
					if target == "boundary" &&
						rows[i].Kind == "trial.measurement.end" {
						var boundary experiment.MeasurementBoundary
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &boundary),
						)
						boundary.Scheduled = boundary.Scheduled.Add(
							time.Nanosecond,
						)
						rows[i].Data, err = json.Marshal(boundary)
						require.NoError(t, err)
					}
				}
				return rows
			},
		)
		_, err := ReadResourceRecording(directory)
		require.Error(t, err, target)
	}
}

func TestRecordedReferenceForgeTimingFlowsFromRawSourceToQualifiedResult(
	t *testing.T,
) {
	t.Parallel()
	var raw bytes.Buffer
	for i, observation := range referenceForgeRows(t, "AdoptedBlock") {
		require.NoError(t, json.NewEncoder(&raw).Encode(map[string]any{
			"at": time.Date(2026, 1, 1, 0, 0, 1, i*100, time.UTC),
			"ns": observation.Namespace, "thread": observation.Thread, "data": observation.Fields,
		}))
	}
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			var plan resourcePlan
			require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
			plan.RequireUTC, plan.ClockUncertaintyNS = true, 1000
			var err error
			rows[0].Data, err = json.Marshal(plan)
			require.NoError(t, err)
			for i := range rows {
				if rows[i].Kind == "resource.sample" {
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(rows[i].Data, &sample))
					sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
					rows[i].Data, err = json.Marshal(sample)
					require.NoError(t, err)
				}
			}
			return rows
		},
		raw.Bytes(),
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].ReferenceForgeTimings, 9)
	for _, timing := range result.Nodes[0].ReferenceForgeTimings {
		require.Equal(t, "node", timing.Source)
		require.True(t, timing.Inside)
		require.True(t, timing.AttemptComplete)
		require.NotNil(t, timing.Duration)
		if timing.Edge.Name == "leadership_to_signed" {
			require.Equal(
				t,
				UTCDurationBounds{LowerNS: 266, UpperNS: 334, OrderKnown: true},
				*timing.Duration,
			)
		} else {
			require.Equal(t, UTCDurationBounds{LowerNS: 66, UpperNS: 134, OrderKnown: true}, *timing.Duration)
		}
	}
}
