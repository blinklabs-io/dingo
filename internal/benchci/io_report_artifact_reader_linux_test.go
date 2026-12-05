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
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioAnalysisArtifactReaderFixture(
	t *testing.T,
) (string, experiment.IOAnalysisPlan, *ResourceRecording) {
	t.Helper()
	directory := resourceRecordingFixture(t, false, nil)
	plan := ioAnalysisReferenceFixture(t)
	recording, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	bindIOAnalysisToRecording(t, recording, plan, true)
	artifact, err := buildIOAnalysisArtifact(plan, recording)
	require.NoError(t, err)
	require.NoError(t, writeIOAnalysisArtifact(directory, *artifact))
	return directory, plan, recording
}

func bindIOAnalysisToRecording(
	t *testing.T,
	recording *ResourceRecording,
	analysis experiment.IOAnalysisPlan,
	declareInput bool,
) {
	t.Helper()
	if len(recording.Plan) == 0 {
		raw, err := json.Marshal(resourcePlan{Nodes: []resourceNodePlan{{
			Process: experiment.ProcessSpec{
				Name:       "reference",
				InputFiles: map[string]string{},
			},
		}}})
		require.NoError(t, err)
		recording.Plan = raw
	}
	mutateIOAnalysisRecordingPlan(t, recording, func(plan *resourcePlan) {
		plan.IOAnalysis = &analysis
		if !declareInput {
			return
		}
		require.NotEmpty(t, plan.Nodes)
		if plan.Nodes[0].Process.InputFiles == nil {
			plan.Nodes[0].Process.InputFiles = map[string]string{}
		}
		plan.Nodes[0].Process.InputFiles[analysis.ReferenceReport] =
			analysis.ReferenceReportSHA256
	})
}

func mutateIOAnalysisRecordingPlan(
	t *testing.T,
	recording *ResourceRecording,
	mutate func(*resourcePlan),
) {
	t.Helper()
	var plan resourcePlan
	require.NoError(t, json.Unmarshal(recording.Plan, &plan))
	mutate(&plan)
	raw, err := json.Marshal(plan)
	require.NoError(t, err)
	recording.Plan = raw
}

func rewriteIOAnalysisArtifact(
	t *testing.T,
	directory string,
	artifact IOAnalysisArtifact,
) {
	t.Helper()
	raw, err := json.Marshal(artifact)
	require.NoError(t, err)
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, ioAnalysisArtifactName),
			raw,
			0o600,
		),
	)
}

func TestReadIOAnalysisArtifactPreservesVerifiedIncompatibility(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)

	artifact, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		recording,
	)
	require.NoError(t, err)
	require.False(t, artifact.Comparison.Compatible)
	require.NotEmpty(t, artifact.Comparison.Differences)
}

func TestReadIOAnalysisArtifactRejectsUnknownAndTrailingJSON(t *testing.T) {
	t.Parallel()
	t.Run("duplicate field", func(t *testing.T) {
		directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
		path := filepath.Join(directory, ioAnalysisArtifactName)
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		raw = bytes.Replace(
			raw,
			[]byte("{"),
			[]byte(`{"source_revision":"duplicate",`),
			1,
		)
		require.NoError(t, os.WriteFile(path, raw, 0o600))

		_, err = ReadIOAnalysisArtifact(
			directory,
			plan,
			plan.ReferenceReport,
			recording,
		)
		require.ErrorContains(t, err, "duplicate JSON object key")
	})
	t.Run("unknown field", func(t *testing.T) {
		directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
		path := filepath.Join(directory, ioAnalysisArtifactName)
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		var value map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(raw, &value))
		value["accepted"] = json.RawMessage("true")
		raw, err = json.Marshal(value)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, raw, 0o600))

		_, err = ReadIOAnalysisArtifact(
			directory,
			plan,
			plan.ReferenceReport,
			recording,
		)
		require.ErrorContains(t, err, "unknown field")
	})
	t.Run("trailing value", func(t *testing.T) {
		directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
		path := filepath.Join(directory, ioAnalysisArtifactName)
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		raw = append(raw, []byte("\n{}")...)
		require.NoError(t, os.WriteFile(path, raw, 0o600))

		_, err = ReadIOAnalysisArtifact(
			directory,
			plan,
			plan.ReferenceReport,
			recording,
		)
		require.ErrorContains(t, err, "trailing JSON")
	})
}

func TestReadIOAnalysisArtifactBindsRelocatedReference(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
	raw, err := os.ReadFile(plan.ReferenceReport)
	require.NoError(t, err)
	relocated := filepath.Join(t.TempDir(), filepath.Base(plan.ReferenceReport))
	require.NoError(t, os.WriteFile(relocated, raw, 0o600))
	require.NoError(t, os.Remove(plan.ReferenceReport))

	artifact, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		relocated,
		recording,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Base(plan.ReferenceReport),
		artifact.ReferenceInput.Artifact,
	)
	require.Equal(t, plan.ReferenceReportSHA256, artifact.ReferenceInput.SHA256)
}

func TestReadIOAnalysisArtifactRejectsReferenceDigestMismatch(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
	relocated := filepath.Join(t.TempDir(), filepath.Base(plan.ReferenceReport))
	require.NoError(t, os.WriteFile(relocated, []byte("changed"), 0o600))

	_, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		relocated,
		recording,
	)
	require.ErrorContains(t, err, "report digest mismatch")
}

func TestReadIOAnalysisArtifactRequiresRecordedDeclarationAndInput(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]struct {
		mutate func(*testing.T, *ResourceRecording, experiment.IOAnalysisPlan)
		want   string
	}{
		"undeclared analysis": {
			mutate: func(
				t *testing.T,
				recording *ResourceRecording,
				_ experiment.IOAnalysisPlan,
			) {
				mutateIOAnalysisRecordingPlan(
					t,
					recording,
					func(plan *resourcePlan) { plan.IOAnalysis = nil },
				)
			},
			want: "lacks its IO analysis declaration",
		},
		"different declaration": {
			mutate: func(
				t *testing.T,
				recording *ResourceRecording,
				_ experiment.IOAnalysisPlan,
			) {
				mutateIOAnalysisRecordingPlan(
					t,
					recording,
					func(plan *resourcePlan) {
						plan.IOAnalysis.ReferenceReport = "/different/report.json"
					},
				)
			},
			want: "differs from the supplied declaration",
		},
		"undeclared process input": {
			mutate: func(
				t *testing.T,
				recording *ResourceRecording,
				analysis experiment.IOAnalysisPlan,
			) {
				mutateIOAnalysisRecordingPlan(
					t,
					recording,
					func(plan *resourcePlan) {
						for _, process := range resourcePlanProcesses(plan) {
							delete(process.InputFiles, analysis.ReferenceReport)
						}
					},
				)
			},
			want: "do not declare the IO analysis report input",
		},
		"different process input digest": {
			mutate: func(
				t *testing.T,
				recording *ResourceRecording,
				analysis experiment.IOAnalysisPlan,
			) {
				mutateIOAnalysisRecordingPlan(
					t,
					recording,
					func(plan *resourcePlan) {
						for _, process := range resourcePlanProcesses(plan) {
							if _, ok := process.InputFiles[analysis.ReferenceReport]; ok {
								process.InputFiles[analysis.ReferenceReport] = "changed"
							}
						}
					},
				)
			},
			want: "process input differs from its IO analysis digest",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
			test.mutate(t, recording, plan)

			_, err := ReadIOAnalysisArtifact(
				directory,
				plan,
				plan.ReferenceReport,
				recording,
			)
			if err == nil {
				t.Fatalf("%s accepted", name)
			}
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestReadIOAnalysisArtifactRequiresPublishedArtifact(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
	require.NoError(
		t,
		os.Remove(filepath.Join(directory, ioAnalysisArtifactName)),
	)

	_, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		recording,
	)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReadIOAnalysisArtifactRejectsForgedStoredFields(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mutate func(*IOAnalysisArtifact)
		want   string
	}{
		"source revision": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.SourceRevision = "changed"
			},
			want: "source revision mismatch",
		},
		"report kind": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.ReportKind = "invented"
			},
			want: "unsupported report kind",
		},
		"reference basename": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.ReferenceInput.Artifact = "other.json"
			},
			want: "reference identity mismatch",
		},
		"reference digest": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.ReferenceInput.SHA256 = "changed"
			},
			want: "reference identity mismatch",
		},
		"reference report": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.Reference.SourceRevision = "changed"
			},
			want: "reference report mismatch",
		},
		"projected report": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.ProjectedReport = json.RawMessage(`{"invented":true}`)
			},
			want: "normalized projection",
		},
		"comparison": {
			mutate: func(artifact *IOAnalysisArtifact) {
				artifact.Comparison.Compatible = true
				artifact.Comparison.Differences = nil
			},
			want: "comparison mismatch",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
			artifact := readIOAnalysisArtifact(t, directory)
			test.mutate(&artifact)
			rewriteIOAnalysisArtifact(t, directory, artifact)

			_, err := ReadIOAnalysisArtifact(
				directory,
				plan,
				plan.ReferenceReport,
				recording,
			)
			if err == nil {
				t.Fatalf("forged stored %s accepted", name)
			}
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestReadIOAnalysisArtifactRecomputesProjectionFromRecording(t *testing.T) {
	t.Parallel()
	plan := ioAnalysisReferenceFixture(t)
	recording := &ResourceRecording{Nodes: []NodeResources{{
		Name:     "reference",
		Eligible: true,
		IOHighCPUSpans: &IOHighCPUSpanAnalysis{
			SourceRevision:             experiment.IOProfileSourceRevision,
			ThresholdCentiCPU:          ioHighCPUThresholdCentiCPU,
			SpanSlotCounts:             []uint64{4, 2},
			EpochTransitionSlotCounts:  []uint64{2},
			ExtendedSnapshotSlotCounts: []uint64{4},
			OtherSlotCounts:            []uint64{2},
		},
	}}}
	bindIOAnalysisToRecording(t, recording, plan, true)
	artifact, err := buildIOAnalysisArtifact(plan, recording)
	require.NoError(t, err)
	directory := t.TempDir()
	require.NoError(t, writeIOAnalysisArtifact(directory, *artifact))

	_, err = ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		recording,
	)
	require.NoError(t, err)
	_, err = ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		&ResourceRecording{Plan: recording.Plan, Nodes: []NodeResources{{
			Name:     "reference",
			Eligible: true,
		}}},
	)
	require.ErrorContains(t, err, "projection mismatch")
}

func TestBuildIOAnalysisArtifactUsesOneAttestedReferenceByteSlice(
	t *testing.T,
) {
	t.Parallel()
	plan := ioAnalysisReferenceFixture(t)
	raw, err := os.ReadFile(plan.ReferenceReport)
	require.NoError(t, err)
	recording := &ResourceRecording{Nodes: []NodeResources{{
		Name:     "reference",
		Eligible: true,
	}}}

	want, err := buildIOAnalysisArtifactFromReference(plan, raw, recording)
	require.NoError(t, err)
	require.NoError(
		t,
		os.WriteFile(plan.ReferenceReport, []byte("changed"), 0o600),
	)
	got, err := buildIOAnalysisArtifactFromReference(plan, raw, recording)
	if err != nil {
		t.Fatalf("captured reference bytes were not reused: %v", err)
	}
	require.True(t, reflect.DeepEqual(want, got))
	_, err = buildIOAnalysisArtifact(plan, recording)
	require.ErrorContains(t, err, "report digest mismatch")
}

func TestReadIOAnalysisArtifactRejectsInvalidDeclarationSource(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
	plan.SourceRevision = "changed"

	_, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		recording,
	)
	require.ErrorContains(t, err, "lacks a pinned declaration")
}

func TestReadIOAnalysisArtifactRejectsNonexistentReport(t *testing.T) {
	t.Parallel()
	directory, plan, recording := ioAnalysisArtifactReaderFixture(t)
	require.NoError(t, os.Remove(plan.ReferenceReport))

	_, err := ReadIOAnalysisArtifact(
		directory,
		plan,
		plan.ReferenceReport,
		recording,
	)
	require.True(t, errors.Is(err, os.ErrNotExist))
}
