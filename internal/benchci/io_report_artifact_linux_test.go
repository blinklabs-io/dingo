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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioAnalysisReferenceFixture(t *testing.T) experiment.IOAnalysisPlan {
	t.Helper()
	nested, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioNestedCDFFixture + `}`),
	)
	require.NoError(t, err)
	scalar, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)
	report := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	for _, field := range IOClusterReportManifest() {
		cdf := nested.Metrics[0].CDF
		if strings.HasPrefix(field.Path, "/mpDomainCDFSlots/") {
			cdf = scalar.Metrics[0].CDF
		}
		report.Metrics = append(report.Metrics, IOReportMetric{
			Path: field.Path,
			CDF:  cdf,
		})
	}
	raw, err := EncodeIOClusterAnalysisReport(report)
	require.NoError(t, err)
	var stock map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &stock))
	stock["mpVersion"] = json.RawMessage(`{
      "gitRev":"` + ioStockProducerGitRevision + `",
      "version":"` + ioStockProducerVersion + `"
    }`)
	raw, err = json.Marshal(stock)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "locli-report.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return experiment.IOAnalysisPlan{
		SourceRevision:        experiment.IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}
}

func readIOAnalysisArtifact(t *testing.T, directory string) IOAnalysisArtifact {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(directory, ioAnalysisArtifactName))
	require.NoError(t, err)
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var artifact IOAnalysisArtifact
	require.NoError(t, decoder.Decode(&artifact))
	var trailing any
	require.ErrorIs(t, decoder.Decode(&trailing), io.EOF)
	return artifact
}

func TestWriteTrialArtifactsEmitsPinnedIODifferential(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)
	plan := ioAnalysisReferenceFixture(t)

	require.NoError(t, WriteTrialArtifacts(directory, &plan))
	require.FileExists(t, filepath.Join(directory, "resources.json"))
	info, err := os.Stat(filepath.Join(directory, ioAnalysisArtifactName))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	artifact := readIOAnalysisArtifact(t, directory)
	require.Equal(
		t,
		experiment.IOProfileSourceRevision,
		artifact.SourceRevision,
	)
	require.Equal(t, IOReportKindClusterPerformance, artifact.ReportKind)
	require.Equal(
		t,
		filepath.Base(plan.ReferenceReport),
		artifact.ReferenceInput.Artifact,
	)
	require.Equal(t, plan.ReferenceReportSHA256, artifact.ReferenceInput.SHA256)
	require.Equal(t, &IOReportProducerVersion{
		GitRevision: ioStockProducerGitRevision,
		Version:     ioStockProducerVersion,
	}, artifact.Reference.ProducerVersion)
	require.Len(t, artifact.Reference.Metrics, len(IOClusterReportManifest()))
	require.Len(t, artifact.Projected.Fields, len(IOClusterReportManifest()))
	require.NotEmpty(t, artifact.ProjectedReport)
	require.JSONEq(t, `{}`, string(artifact.ProjectedReport))
	require.False(t, artifact.Comparison.Compatible)
	require.NotEmpty(t, artifact.Comparison.Differences)

	before, err := os.ReadFile(filepath.Join(directory, ioAnalysisArtifactName))
	require.NoError(t, err)
	require.Error(t, WriteTrialArtifacts(directory, &plan))
	after, err := os.ReadFile(filepath.Join(directory, ioAnalysisArtifactName))
	require.NoError(t, err)
	require.Equal(
		t,
		before,
		after,
		"an existing differential must not be replaced",
	)
}

func TestWriteTrialArtifactsRejectsChangedReferenceBeforePublishing(
	t *testing.T,
) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)
	plan := ioAnalysisReferenceFixture(t)
	require.NoError(
		t,
		os.WriteFile(plan.ReferenceReport, []byte("changed"), 0o600),
	)

	require.ErrorContains(
		t,
		WriteTrialArtifacts(directory, &plan),
		"digest mismatch",
	)
	_, err := os.Stat(filepath.Join(directory, "resources.json"))
	require.True(t, errors.Is(err, os.ErrNotExist))
	_, err = os.Stat(filepath.Join(directory, ioAnalysisArtifactName))
	require.True(t, errors.Is(err, os.ErrNotExist))
}

func TestWriteTrialArtifactsRejectsReferenceWithoutVersionBeforePublishing(
	t *testing.T,
) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)
	plan := ioAnalysisReferenceFixture(t)
	raw, err := os.ReadFile(plan.ReferenceReport)
	require.NoError(t, err)
	var report map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &report))
	delete(report, "mpVersion")
	raw, err = json.Marshal(report)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(plan.ReferenceReport, raw, 0o600))
	plan.ReferenceReportSHA256, err = experiment.FileSHA256(
		plan.ReferenceReport,
	)
	require.NoError(t, err)

	require.ErrorContains(t, WriteTrialArtifacts(directory, &plan), "mpVersion")
	_, err = os.Stat(filepath.Join(directory, "resources.json"))
	require.True(t, errors.Is(err, os.ErrNotExist))
	_, err = os.Stat(filepath.Join(directory, ioAnalysisArtifactName))
	require.True(t, errors.Is(err, os.ErrNotExist))
}

func TestWriteTrialArtifactsKeepsAnalysisOptional(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)

	require.NoError(t, WriteTrialArtifacts(directory, nil))
	require.FileExists(t, filepath.Join(directory, "resources.json"))
	_, err := os.Stat(filepath.Join(directory, ioAnalysisArtifactName))
	require.True(t, errors.Is(err, os.ErrNotExist))
}

func TestBuildIOAnalysisArtifactCarriesHighCPUProjection(t *testing.T) {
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

	artifact, err := buildIOAnalysisArtifact(plan, recording)
	require.NoError(t, err)
	projectedReport, err := DecodeIOAnalysisReport(artifact.ProjectedReport)
	require.NoError(t, err)
	projectedComparison := CompareIOAnalysisReports(
		artifact.Projected.Report,
		projectedReport,
	)
	require.Truef(
		t,
		projectedComparison.Compatible,
		"%+v",
		projectedComparison.Differences,
	)
	for _, path := range []string{
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
	} {
		require.True(
			t,
			ioProjectionFieldForTest(t, artifact.Projected, path).Available,
		)
	}
}
