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
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioBlockPropFiltersForTest() *IOChainFilterAnalysis {
	decision := func(id string, size uint64, accepted bool) IOBlockFilterDecision {
		return IOBlockFilterDecision{
			Row: IOBlockFilterRow{
				IOSlotFilterRow: IOSlotFilterRow{ID: id},
				BodySize:        size,
			},
			Accepted: accepted,
		}
	}
	return &IOChainFilterAnalysis{
		SourceRevision: experiment.IOProfileSourceRevision,
		Blocks: IOBlockFilterResult{
			Accepted: []IOBlockFilterDecision{
				decision("small", 100, true),
				decision("middle", 300, true),
				decision("large", 500, true),
			},
			Excluded: []IOBlockFilterDecision{
				decision("excluded", 900, false),
			},
		},
	}
}

func TestIOBlockPropReportManifestPinsCompleteCDFInterface(t *testing.T) {
	t.Parallel()

	manifest := IOBlockPropReportManifest()
	require.Len(t, manifest, 33)
	supported := make([]string, 0, 1)
	for _, field := range manifest {
		if field.Supported {
			supported = append(supported, field.Path)
		}
	}
	require.Empty(t, supported)
}

func TestProjectIOBlockPropAnalysisReportMarksEveryCDFUnavailable(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOStockAnalysisReport(ioBlockPropReferenceFixture(t))
	require.NoError(t, err)

	projected, err := ProjectIOBlockPropAnalysisReport(reference)
	require.NoError(t, err)
	require.Len(t, projected.Fields, 33)
	require.Empty(t, projected.Report.Metrics)

	for _, field := range projected.Fields {
		require.False(t, field.Available)
		require.NotEmpty(t, field.Unavailable)
	}
	blockSize := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
	require.Contains(t, blockSize.Unavailable, "body bytes")
	require.Contains(t, blockSize.Unavailable, "whole-block")
	require.Contains(t, blockSize.Unavailable, "noncanonical")
	require.Contains(t, blockSize.Unavailable, "rolled back")
	propagation := ioProjectionFieldForTest(
		t,
		projected,
		"/cdfPeerNoticeFirst",
	)
	require.Contains(t, propagation.Unavailable, "censored")

	encoded, err := EncodeIOBlockPropAnalysisReport(projected.Report)
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(encoded))
}

func TestEncodeIOBlockPropAnalysisReportRejectsBlockSizeSubstitution(
	t *testing.T,
) {
	t.Parallel()
	reference, err := DecodeIOStockAnalysisReport(ioBlockPropReferenceFixture(t))
	require.NoError(t, err)
	var blockSize IOReportMetric
	for _, metric := range reference.Metrics {
		if metric.Path == "/cdfBlockSize" {
			blockSize = metric
			break
		}
	}
	require.Equal(t, "/cdfBlockSize", blockSize.Path)
	filters := ioBlockPropFiltersForTest()
	filters.Blocks.Accepted[0].Row.ID = "rolled-back-publication"
	values := make([]*big.Rat, 0, len(filters.Blocks.Accepted))
	for _, block := range filters.Blocks.Accepted {
		values = append(values, new(big.Rat).SetUint64(block.Row.BodySize))
	}
	centiles, err := ioProjectionSampleCentiles(blockSize.CDF)
	require.NoError(t, err)
	bodySizeCDF, err := ioProjectionCDF(
		values,
		ioReportProjectionWord,
		centiles,
	)
	require.NoError(t, err)
	// This accepted-publication body-byte CDF still lacks both locli's
	// whole-block estimate and proof that the rolled-back publication was
	// excluded. The BlockProp exporter must reject that substitution.
	report := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
		Kind:           IOReportKindBlockPropagation,
		Metrics: []IOReportMetric{{
			Path: "/cdfBlockSize",
			CDF:  bodySizeCDF,
		}},
	}

	_, err = EncodeIOBlockPropAnalysisReport(report)
	require.ErrorContains(t, err, "no supported projected metrics")
}

func TestDecodeIOStockAnalysisReportRejectsInvalidBlockPropContract(
	t *testing.T,
) {
	t.Parallel()
	valid := ioBlockPropReferenceFixture(t)
	var root map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(valid, &root))

	missingPath := func() []byte {
		copyRoot := make(map[string]json.RawMessage, len(root))
		require.NoError(t, json.Unmarshal(valid, &copyRoot))
		delete(copyRoot, "cdfPeerSend")
		raw, err := json.Marshal(copyRoot)
		require.NoError(t, err)
		return raw
	}
	tests := map[string][]byte{
		"missing path": missingPath(),
		"both report kinds": []byte(`{
          "mpVersion":{"gitRev":"revision","version":"3.0"},
          "bpVersion":{"gitRev":"revision","version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"missing revision": []byte(`{
          "bpVersion":{"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"empty version": []byte(`{
          "bpVersion":{"gitRev":"revision","version":""},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"non-string revision": []byte(`{
          "bpVersion":{"gitRev":1,"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"unknown version field": []byte(`{
          "bpVersion":{"gitRev":"revision","version":"3.0","other":true},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeIOStockAnalysisReport(raw)
			require.Error(t, err)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportRejectsDuplicatePaths(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOStockAnalysisReport(ioBlockPropReferenceFixture(t))
	require.NoError(t, err)
	reference.Metrics[1].Path = reference.Metrics[0].Path

	_, err = ProjectIOBlockPropAnalysisReport(reference)
	require.ErrorContains(t, err, "duplicate metric path")
}

func TestBuildIOAnalysisArtifactDiscriminatesBlockProp(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	path := filepath.Join(directory, "blockprop.json")
	require.NoError(t, os.WriteFile(path, ioBlockPropReferenceFixture(t), 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	plan := experiment.IOAnalysisPlan{
		SourceRevision:        experiment.IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}

	artifact, err := buildIOAnalysisArtifact(plan, &ResourceRecording{
		IOChainFilters: ioBlockPropFiltersForTest(),
	})
	require.NoError(t, err)
	require.Equal(t, IOReportKindBlockPropagation, artifact.ReportKind)
	require.Equal(t, IOReportKindBlockPropagation, artifact.Reference.Kind)
	require.Empty(t, artifact.Projected.Report.Metrics)
	require.JSONEq(t, `{}`, string(artifact.ProjectedReport))
}
