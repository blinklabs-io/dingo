//go:build linux && devnet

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

package devnet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type completedReferenceFixture struct {
	directory string
	rows      []experiment.Record
	result    *completedReferenceArtifacts
}

func newCompletedReferenceFixture(t *testing.T) completedReferenceFixture {
	t.Helper()
	plan, _ := referenceNodeTestPlanWithTracer(t, "success", false)
	tracerPlan := referenceTracerTestPlanAt(t, plan.ArtifactDirectory)
	tracerPlan.ExpectedLogDirectories = []string{
		referenceNodeServerName,
		referenceNodeExplorerName,
	}
	tracerPlan.RequireNodeBindings = true
	journal, file, err := experiment.OpenJournal(filepath.Join(
		plan.ArtifactDirectory,
		"execution.jsonl",
	))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	tracer, nodes, err := runReferenceChainSyncTracerNodes(
		ctx,
		tracerPlan,
		plan,
		journal,
	)
	require.NoError(t, err)
	require.True(t, tracer.Complete)
	require.True(t, nodes.Complete)
	require.NoError(t, experiment.FinishRecording(
		journal,
		file,
		plan.ArtifactDirectory,
		nil,
		nil,
	))
	var rows []experiment.Record
	require.NoError(t, experiment.ReadCompletedTrial(
		plan.ArtifactDirectory,
		func(row experiment.Record) error {
			rows = append(rows, row)
			return nil
		},
	))
	result, err := readCompletedReferenceArtifacts(plan.ArtifactDirectory, nil)
	require.NoError(t, err)
	return completedReferenceFixture{
		directory: plan.ArtifactDirectory,
		rows:      rows,
		result:    result,
	}
}

func TestCompletedReferenceArtifactsRetainDeterministicSourceEvidence(
	t *testing.T,
) {
	t.Parallel()
	fixture := newCompletedReferenceFixture(t)
	var records []referenceArtifactLogRecord
	result, err := readCompletedReferenceArtifacts(
		fixture.directory,
		func(record referenceArtifactLogRecord) error {
			records = append(records, record)
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, fixture.result, result)
	require.NotZero(t, result.Files)
	require.Equal(t, uint64(6), result.LogFiles)
	require.Equal(t, uint64(4), result.LogRecords)
	require.NotZero(t, result.LedgerFiles)
	require.Len(t, records, 4)
	for index, record := range records {
		require.NotNil(t, record.UTC)
		require.Equal(t, "Resources", record.Namespace)
		require.Equal(t, "Info", record.Severity)
		require.Equal(t, "1", record.Thread)
		require.Equal(t, record.Source, record.Host)
		require.JSONEq(t, `{"kind":"fixture"}`, string(record.Data))
		require.Equal(t, uint64(index%2+1), record.SourceSequence)
		require.Equal(t, uint64(1), record.Generation)
		require.True(t, json.Valid(record.Raw))
	}
	require.Equal(t, []string{
		referenceNodeExplorerName,
		referenceNodeExplorerName,
		referenceNodeServerName,
		referenceNodeServerName,
	}, []string{
		records[0].Source,
		records[1].Source,
		records[2].Source,
		records[3].Source,
	})
	require.Less(t, records[0].File, records[1].File)
	require.Less(t, records[2].File, records[3].File)
}

func TestCaptureReferenceNodeOutputFileRejectsLinkedSubstitution(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	path := filepath.Join(directory, "output")
	require.NoError(t, os.WriteFile(path, []byte("stable"), 0o600))
	artifact, err := captureReferenceNodeOutputFile(path)
	require.NoError(t, err)
	require.Equal(t, int64(6), artifact.Bytes)
	require.NoError(t, os.Link(path, filepath.Join(directory, "alias")))
	_, err = captureReferenceNodeOutputFile(path)
	require.ErrorContains(t, err, "not one regular file")
	require.NoError(t, os.Remove(filepath.Join(directory, "alias")))
	require.NoError(t, os.Rename(path, filepath.Join(directory, "target")))
	require.NoError(t, os.Symlink(
		filepath.Join(directory, "target"),
		path,
	))
	_, err = captureReferenceNodeOutputFile(path)
	require.ErrorContains(t, err, "not one regular file")
}

func TestCompletedReferenceArtifactsRejectPostReceiptChanges(t *testing.T) {
	fixture := newCompletedReferenceFixture(t)
	log := fixture.result.Tracer.Logs[0]
	logPath := filepath.Join(
		fixture.directory,
		"tracer",
		log.Name,
		log.Files[0].Path,
	)
	gcstats := fixture.result.Nodes.ChainDBServer.GCStats.Path
	prepared := fixture.result.Nodes.ChainDBServer.PreparedLedgerSnapshots[0].Path
	ledger := fixture.result.Nodes.Explorer.RuntimeLedger[0].Path
	stream := filepath.Join(
		fixture.directory,
		fixture.result.Tracer.Stdout.Artifact,
	)
	tests := []struct {
		name string
		path string
		edit func([]byte) []byte
		want string
	}{
		{
			name: "log digest",
			path: logPath,
			edit: func(raw []byte) []byte {
				return bytes.Replace(
					raw,
					[]byte("fixture"),
					[]byte("mutated"),
					1,
				)
			},
			want: "log changed after trial completion",
		},
		{
			name: "missing envelope field",
			path: logPath,
			edit: func(raw []byte) []byte {
				return bytes.Replace(raw, []byte(`"sev"`), []byte(`"bad"`), 1)
			},
			want: "sev envelope field is invalid",
		},
		{
			name: "cross-node host",
			path: logPath,
			edit: func(raw []byte) []byte {
				return bytes.Replace(
					raw,
					[]byte(`"host":"explorer"`),
					[]byte(`"host":"node-000"`),
					1,
				)
			},
			want: "host differs from its exact source role",
		},
		{
			name: "malformed log",
			path: logPath,
			edit: func(raw []byte) []byte {
				return bytes.Replace(raw, []byte("{"), []byte("!"), 1)
			},
			want: "malformed JSON",
		},
		{
			name: "truncated log",
			path: logPath,
			edit: func(raw []byte) []byte { return raw[:len(raw)-1] },
			want: "type or size differs",
		},
		{
			name: "gcstats digest",
			path: gcstats,
			edit: func(raw []byte) []byte {
				result := slices.Clone(raw)
				result[0] ^= 1
				return result
			},
			want: "artifact changed after trial completion",
		},
		{
			name: "prepared ledger change",
			path: prepared,
			edit: func(raw []byte) []byte {
				if len(raw) == 0 {
					return []byte("changed")
				}
				result := slices.Clone(raw)
				result[0] ^= 1
				return result
			},
			want: "type or size differs",
		},
		{
			name: "ledger digest",
			path: ledger,
			edit: func(raw []byte) []byte {
				result := slices.Clone(raw)
				result[0] ^= 1
				return result
			},
			want: "artifact changed after trial completion",
		},
		{
			name: "stored stream digest",
			path: stream,
			edit: func(raw []byte) []byte {
				result := slices.Clone(raw)
				result[len(result)-1] ^= 1
				return result
			},
			want: "artifact changed after trial completion",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			raw, err := os.ReadFile(test.path)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, os.WriteFile(test.path, raw, 0o600))
			})
			require.NoError(t, os.WriteFile(test.path, test.edit(raw), 0o600))
			visited := 0
			_, err = readCompletedReferenceArtifacts(
				fixture.directory,
				func(referenceArtifactLogRecord) error {
					visited++
					return nil
				},
			)
			require.ErrorContains(t, err, test.want)
			if test.path != logPath {
				require.Zero(t, visited)
			}
		})
	}
}

func TestCompletedReferenceArtifactsRejectTreeAndReceiptChanges(t *testing.T) {
	fixture := newCompletedReferenceFixture(t)
	log := fixture.result.Tracer.Logs[0]
	directory := filepath.Join(fixture.directory, "tracer", log.Name)
	t.Run("missing receipt", func(t *testing.T) {
		receipt := filepath.Join(fixture.directory, "execution.complete.json")
		moved := filepath.Join(fixture.directory, "receipt.saved")
		require.NoError(t, os.Rename(receipt, moved))
		t.Cleanup(func() { require.NoError(t, os.Rename(moved, receipt)) })
		visited := 0
		_, err := readCompletedReferenceArtifacts(
			fixture.directory,
			func(referenceArtifactLogRecord) error { visited++; return nil },
		)
		require.Error(t, err)
		require.Zero(t, visited)
	})
	t.Run("extra rotation", func(t *testing.T) {
		path := filepath.Join(directory, "node-2026-12-04T12-00-15.json")
		require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o600))
		t.Cleanup(func() { require.NoError(t, os.Remove(path)) })
		_, err := readCompletedReferenceArtifacts(fixture.directory, nil)
		require.ErrorContains(t, err, "extra or missing files")
	})
	t.Run("wrong current link", func(t *testing.T) {
		link := filepath.Join(directory, "node.json")
		target, err := os.Readlink(link)
		require.NoError(t, err)
		require.NoError(t, os.Remove(link))
		require.NoError(t, os.Symlink(
			filepath.Join(directory, log.Files[0].Path),
			link,
		))
		t.Cleanup(func() {
			require.NoError(t, os.Remove(link))
			require.NoError(t, os.Symlink(target, link))
		})
		_, err = readCompletedReferenceArtifacts(fixture.directory, nil)
		require.ErrorContains(t, err, "current link target changed")
	})
}

func TestCompletedReferenceArtifactsRejectResealedSnapshotInfoSubstitution(
	t *testing.T,
) {
	fixture := newCompletedReferenceFixture(t)
	path := filepath.Join(
		fixture.result.Nodes.Explorer.Database,
		"snapshot-info.json",
	)
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.WriteFile(path, original, 0o600))
	})
	require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	rewriteCompletedReferenceJournal(
		t,
		fixture,
		mutateReferenceNodeFinal(
			func(final *referenceNodeLifecycleArtifact) {
				final.Explorer.SnapshotInfoSHA256 = digest
			},
		),
	)
	_, err = readCompletedReferenceArtifacts(fixture.directory, nil)
	require.ErrorContains(
		t,
		err,
		"snapshot information differs from its prepared role",
	)
}

func TestCompletedReferenceArtifactsRejectResealedContractChanges(
	t *testing.T,
) {
	fixture := newCompletedReferenceFixture(t)
	tests := []struct {
		name   string
		mutate func([]experiment.Record) []experiment.Record
		want   string
	}{
		{
			name: "dropped final",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "reference.nodes.final"
					},
				)
			},
			want: "precedes the reference node final",
		},
		{
			name: "tracer final before node final",
			mutate: func(rows []experiment.Record) []experiment.Record {
				nodes := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "reference.nodes.final"
					},
				)
				tracer := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "reference.tracer.final"
					},
				)
				rows[nodes], rows[tracer] = rows[tracer], rows[nodes]
				return rows
			},
			want: "precedes the reference node final",
		},
		{
			name: "duplicate stream final",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "stream.final"
					},
				)
				return append(rows, rows[index])
			},
			want: "duplicate managed reference stream final",
		},
		{
			name: "wrong final generation",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "reference.nodes.final"
					},
				)
				rows[index].Session++
				return rows
			},
			want: "wrong process generation",
		},
		{
			name: "wrong stop generation",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "process.stop" &&
							row.Source == referenceNodeServerName
					},
				)
				rows[index].Session++
				return rows
			},
			want: "process lifecycle is incomplete",
		},
		{
			name: "wrong stream generation",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "stream.final" &&
							row.Source == referenceNodeServerName+".stdout"
					},
				)
				rows[index].Session++
				return rows
			},
			want: "stream final is incomplete or reordered",
		},
		{
			name: "wrong final source",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind == "reference.nodes.final"
					},
				)
				rows[index].Source = "other-source"
				return rows
			},
			want: "wrong source or generation",
		},
		{
			name: "incomplete node final",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Complete = false
				},
			),
			want: "finals are incomplete or reordered",
		},
		{
			name: "incomplete tracer owner final",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.OwnerTerminated = false
				},
			),
			want: "final success state is incomplete",
		},
		{
			name: "incomplete node role final",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Ready = false
				},
			),
			want: "role final success state is incomplete",
		},
		{
			name: "wrong prepared role",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.PreparedRole.LedgerSnapshotSlot++
				},
			),
			want: "role final success state is incomplete",
		},
		{
			name: "dropped prepared slot",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.PreparedLedgerSnapshots =
						final.Explorer.PreparedLedgerSnapshots[1:]
				},
			),
			want: "wrong prepared ledger snapshot slots",
		},
		{
			name: "added prepared slot",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					last := len(final.Explorer.PreparedLedgerSnapshots) - 1
					artifact := final.Explorer.PreparedLedgerSnapshots[last]
					artifact.Slot++
					final.Explorer.PreparedLedgerSnapshots = append(
						final.Explorer.PreparedLedgerSnapshots,
						artifact,
					)
				},
			),
			want: "wrong prepared ledger snapshot slots",
		},
		{
			name: "relabelled prepared slot",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.PreparedLedgerSnapshots[0].Slot++
				},
			),
			want: "wrong prepared ledger snapshot slots",
		},
		{
			name: "relabelled prepared source",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.PreparedLedgerSnapshots[0].Source = "runtime"
				},
			),
			want: "wrong prepared ledger snapshot slots",
		},
		{
			name: "changed process declaration",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Arguments = append(
						final.Explorer.Arguments,
						"--changed",
					)
				},
			),
			want: "differs from its process declaration",
		},
		{
			name: "missing target evidence",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target = referenceNodeTargetEvidence{}
				},
			),
			want: "lacks exact target evidence",
		},
		{
			name: "missing target boundary",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName+".selected_chain" &&
						row.Kind == referenceNodeTargetBoundaryKind
				})
			},
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "wrong target boundary source",
			mutate: mutateReferenceTargetBoundary(
				func(row *experiment.Record, _ *referenceNodeTargetBoundary) {
					row.Source = referenceNodeServerName + ".selected_chain"
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "wrong target boundary session",
			mutate: mutateReferenceTargetBoundary(
				func(row *experiment.Record, _ *referenceNodeTargetBoundary) {
					row.Session++
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "target exit differs from process stop",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.ExitedAt = final.Explorer.ExitedAt.Add(time.Nanosecond)
				},
			),
			want: "exact process exit",
		},
		{
			name: "within-order observed monotonic substitution",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.ObservedMonotonicNS++
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "within-order exit monotonic substitution",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.ExitedMonotonicNS++
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "target boundary observed monotonic substitution",
			mutate: mutateReferenceTargetBoundary(
				func(_ *experiment.Record, boundary *referenceNodeTargetBoundary) {
					boundary.Evidence.ObservedMonotonicNS++
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "target boundary exit monotonic substitution",
			mutate: mutateReferenceTargetBoundary(
				func(_ *experiment.Record, boundary *referenceNodeTargetBoundary) {
					boundary.ExitedMonotonicNS++
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "target boundary follows process stop",
			mutate: func(rows []experiment.Record) []experiment.Record {
				boundary := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == referenceNodeTargetBoundaryKind
				})
				row := rows[boundary]
				rows = slices.Delete(rows, boundary, boundary+1)
				stop := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName &&
						row.Kind == "process.stop"
				})
				return slices.Insert(rows, stop+1, row)
			},
			want: "target boundary is reordered",
		},
		{
			name: "missing selected-chain target record",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName+".selected_chain" &&
						row.Kind == "chain.roll_forward"
				})
			},
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain source",
			mutate: mutateReferenceSelectedChain(
				func(row *experiment.Record, _ *referenceArtifactSelectedChainData) {
					row.Source = referenceNodeServerName + ".selected_chain"
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain session",
			mutate: mutateReferenceSelectedChain(
				func(row *experiment.Record, _ *referenceArtifactSelectedChainData) {
					row.Session++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain callback time",
			mutate: mutateReferenceSelectedChain(
				func(row *experiment.Record, _ *referenceArtifactSelectedChainData) {
					row.Occurrence = row.Occurrence.Add(time.Nanosecond)
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain callback occurrence",
			mutate: func(rows []experiment.Record) []experiment.Record {
				target := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName+".selected_chain" &&
						row.Kind == "chain.roll_forward"
				})
				boundary := rows[target]
				boundary.Kind = "chain.intersect"
				boundary.Data = json.RawMessage(`{"point":{"slot":0,"hash":null},"tip":{"slot_number":0,"block_number":0,"hash":null}}`)
				return slices.Insert(rows, target, boundary)
			},
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain slot",
			mutate: mutateReferenceSelectedChain(
				func(_ *experiment.Record, data *referenceArtifactSelectedChainData) {
					data.Header.Slot++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain hash",
			mutate: mutateReferenceSelectedChain(
				func(_ *experiment.Record, data *referenceArtifactSelectedChainData) {
					data.Header.Hash[0]++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain endpoint",
			mutate: mutateReferenceSelectedChain(
				func(_ *experiment.Record, data *referenceArtifactSelectedChainData) {
					data.Endpoint += ".other"
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain process",
			mutate: mutateReferenceSelectedChain(
				func(_ *experiment.Record, data *referenceArtifactSelectedChainData) {
					data.Peer.Process.StartTicks++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong selected-chain peer credentials",
			mutate: mutateReferenceSelectedChain(
				func(_ *experiment.Record, data *referenceArtifactSelectedChainData) {
					data.Peer.Credentials.UID++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong target process generation",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.ProcessGeneration++
				},
			),
			want: "wrong process identity",
		},
		{
			name: "wrong target process identity",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Process.StartTicks++
				},
			),
			want: "wrong process identity",
		},
		{
			name: "wrong target peer credentials",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.PeerCredentials.GID++
				},
			),
			want: "lacks its exact selected-chain target record",
		},
		{
			name: "wrong target endpoint",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Endpoint += ".other"
				},
			),
			want: "lacks exact target evidence",
		},
		{
			name: "wrong target controller host",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Controller.BootID += "-other"
				},
			),
			want: "wrong controller identity",
		},
		{
			name: "target controller substitution",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Controller.Arguments = append(
						[]string(nil),
						final.Explorer.Target.Controller.Arguments...,
					)
					final.Explorer.Target.Controller.Arguments[0] += "-other"
				},
			),
			want: "differs from its selected-chain target boundary",
		},
		{
			name: "wrong target controller network namespace",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Controller.NetworkNamespace += "-other"
				},
			),
			want: "wrong controller identity",
		},
		{
			name: "wrong target controller time namespace",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Controller.TimeNamespace += "-other"
				},
			),
			want: "wrong controller identity",
		},
		{
			name: "invalid target host clock",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.HostClock.AfterNS =
						final.Explorer.Target.HostClock.BeforeNS - 1
				},
			),
			want: "lacks clock qualification",
		},
		{
			name: "unqualified target clock",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Clock.Synchronized = false
				},
			),
			want: "lacks clock qualification",
		},
		{
			name: "unsynchronized target clock status",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Clock.Synchronized = true
					final.Explorer.Target.Clock.Status = unix.STA_UNSYNC
				},
			),
			want: "lacks clock qualification",
		},
		{
			name: "clock-error target status",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.Clock.Synchronized = true
					final.Explorer.Target.Clock.Status = unix.STA_CLOCKERR
				},
			),
			want: "lacks clock qualification",
		},
		{
			name: "target monotonic time follows exit",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.Target.ObservedMonotonicNS =
						final.Explorer.ExitedMonotonicNS + 1
				},
			),
			want: "invalid monotonic ordering",
		},
		{
			name: "selected-chain callback follows process stop",
			mutate: func(rows []experiment.Record) []experiment.Record {
				target := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName+".selected_chain" &&
						row.Kind == "chain.roll_forward"
				})
				row := rows[target]
				rows = slices.Delete(rows, target, target+1)
				stop := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Source == referenceNodeExplorerName &&
						row.Kind == "process.stop"
				})
				return slices.Insert(rows, stop+1, row)
			},
			want: "selected-chain target evidence is reordered",
		},
		{
			name: "server has explorer target evidence",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.ChainDBServer.Target.Source = "node-to-client"
				},
			),
			want: "server has explorer completion state",
		},
		{
			name: "reordered log directories",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.Logs[0], final.Logs[1] = final.Logs[1], final.Logs[0]
				},
			),
			want: "log directories are incomplete or reordered",
		},
		{
			name: "duplicated rotation",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.Logs[0].Files = append(
						final.Logs[0].Files,
						final.Logs[0].Files[0],
					)
				},
			),
			want: "extra or missing files",
		},
		{
			name: "dropped rotation",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.Logs[0].Files = final.Logs[0].Files[1:]
				},
			),
			want: "extra or missing files",
		},
		{
			name: "reordered rotations",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.Logs[0].Files[0], final.Logs[0].Files[1] =
						final.Logs[0].Files[1], final.Logs[0].Files[0]
				},
			),
			want: "rotations are duplicated or reordered",
		},
		{
			name: "wrong node mapping",
			mutate: mutateReferenceTracerFinal(
				func(final *referenceTracerArtifact) {
					final.Logs[0].Generation++
				},
			),
			want: "wrong node source mapping",
		},
		{
			name:   "missing time namespace",
			mutate: mutateReferenceTracerProcessIdentity,
			want:   "process identity is incomplete",
		},
		{
			name: "artifact outside trial root",
			mutate: mutateReferenceNodeFinal(
				func(final *referenceNodeLifecycleArtifact) {
					final.Explorer.GCStats.Path = filepath.Join(
						filepath.Dir(filepath.Dir(fixture.directory)),
						"outside.gcstats",
					)
				},
			),
			want: "outside its exact role directory",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rewriteCompletedReferenceJournal(t, fixture, test.mutate)
			_, err := readCompletedReferenceArtifacts(fixture.directory, nil)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func mutateReferenceNodeFinal(
	mutate func(*referenceNodeLifecycleArtifact),
) func([]experiment.Record) []experiment.Record {
	return func(rows []experiment.Record) []experiment.Record {
		for index := range rows {
			if rows[index].Kind != "reference.nodes.final" {
				continue
			}
			var final referenceNodeLifecycleArtifact
			if json.Unmarshal(rows[index].Data, &final) != nil {
				panic("invalid node final fixture")
			}
			mutate(&final)
			rows[index].Data, _ = json.Marshal(final)
			return rows
		}
		panic("missing node final fixture")
	}
}

func mutateReferenceSelectedChain(
	mutate func(*experiment.Record, *referenceArtifactSelectedChainData),
) func([]experiment.Record) []experiment.Record {
	return func(rows []experiment.Record) []experiment.Record {
		for index := range rows {
			if rows[index].Source != referenceNodeExplorerName+".selected_chain" ||
				rows[index].Kind != "chain.roll_forward" {
				continue
			}
			var data referenceArtifactSelectedChainData
			if json.Unmarshal(rows[index].Data, &data) != nil {
				panic("invalid selected-chain fixture")
			}
			mutate(&rows[index], &data)
			rows[index].Data, _ = json.Marshal(data)
			return rows
		}
		panic("missing selected-chain fixture")
	}
}

func mutateReferenceTargetBoundary(
	mutate func(*experiment.Record, *referenceNodeTargetBoundary),
) func([]experiment.Record) []experiment.Record {
	return func(rows []experiment.Record) []experiment.Record {
		for index := range rows {
			if rows[index].Source != referenceNodeExplorerName+".selected_chain" ||
				rows[index].Kind != referenceNodeTargetBoundaryKind {
				continue
			}
			var boundary referenceNodeTargetBoundary
			if json.Unmarshal(rows[index].Data, &boundary) != nil {
				panic("invalid target boundary fixture")
			}
			mutate(&rows[index], &boundary)
			rows[index].Data, _ = json.Marshal(boundary)
			return rows
		}
		panic("missing target boundary fixture")
	}
}

func mutateReferenceTracerFinal(
	mutate func(*referenceTracerArtifact),
) func([]experiment.Record) []experiment.Record {
	return func(rows []experiment.Record) []experiment.Record {
		for index := range rows {
			if rows[index].Kind != "reference.tracer.final" {
				continue
			}
			var final referenceTracerArtifact
			if json.Unmarshal(rows[index].Data, &final) != nil {
				panic("invalid tracer final fixture")
			}
			mutate(&final)
			rows[index].Data, _ = json.Marshal(final)
			return rows
		}
		panic("missing tracer final fixture")
	}
}

func mutateReferenceTracerProcessIdentity(
	rows []experiment.Record,
) []experiment.Record {
	for index := range rows {
		if rows[index].Source != "reference-tracer" {
			continue
		}
		switch rows[index].Kind {
		case "process.start":
			var start referenceArtifactProcessStart
			if json.Unmarshal(rows[index].Data, &start) != nil {
				panic("invalid process start fixture")
			}
			start.Identity.TimeNamespace = ""
			rows[index].Data, _ = json.Marshal(start)
		case "process.stop":
			var stop referenceArtifactProcessStop
			if json.Unmarshal(rows[index].Data, &stop) != nil {
				panic("invalid process stop fixture")
			}
			stop.Identity.TimeNamespace = ""
			rows[index].Data, _ = json.Marshal(stop)
		case "reference.tracer.final":
			var final referenceTracerArtifact
			if json.Unmarshal(rows[index].Data, &final) != nil {
				panic("invalid tracer final fixture")
			}
			final.Identity.TimeNamespace = ""
			rows[index].Data, _ = json.Marshal(final)
		}
	}
	return rows
}

func rewriteCompletedReferenceJournal(
	t *testing.T,
	fixture completedReferenceFixture,
	mutate func([]experiment.Record) []experiment.Record,
) {
	t.Helper()
	journalPath := filepath.Join(fixture.directory, "execution.jsonl")
	receiptPath := filepath.Join(fixture.directory, "execution.complete.json")
	journalRaw, err := os.ReadFile(journalPath)
	require.NoError(t, err)
	receiptRaw, err := os.ReadFile(receiptPath)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, errors.Join(
			os.Remove(receiptPath),
			os.Remove(journalPath),
		))
		require.NoError(t, os.WriteFile(journalPath, journalRaw, 0o600))
		require.NoError(t, os.WriteFile(receiptPath, receiptRaw, 0o600))
	})
	require.NoError(t, os.Remove(receiptPath))
	require.NoError(t, os.Remove(journalPath))
	rows := append([]experiment.Record(nil), fixture.rows...)
	rows = mutate(rows)
	journal, file, err := experiment.OpenJournal(journalPath)
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, journal.Append(
			row.Source,
			row.Session,
			row.Kind,
			row.Occurrence,
			json.RawMessage(row.Data),
		))
	}
	require.NoError(t, experiment.FinishRecording(
		journal,
		file,
		fixture.directory,
		nil,
		nil,
	))
}
