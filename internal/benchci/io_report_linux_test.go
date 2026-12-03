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
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

const ioScalarCDFFixture = `{
  "cdfSize": 2,
  "cdfAverage": 1.5,
  "cdfMedian": 2,
  "cdfStddev": 0.7071067811865476,
  "cdfRange": [1, 2],
  "cdfSamples": [[0, 1], [0.5, 2], [1, 2]]
}`

const ioNestedCDFFixture = `{
  "cdfSize": 2,
  "cdfAverage": {
    "cdfSize": 2,
    "cdfAverage": 1.5,
    "cdfMedian": 2,
    "cdfStddev": 0.7071067811865476,
    "cdfRange": [1, 2],
    "cdfSamples": [[0.25, 1], [0.75, 2]]
  },
  "cdfMedian": 2,
  "cdfStddev": 0.7071067811865476,
  "cdfRange": [1, 2],
  "cdfSamples": [
    [0, {
      "cdfSize": 2,
      "cdfAverage": 1,
      "cdfMedian": 1,
      "cdfStddev": 0,
      "cdfRange": [1, 1],
      "cdfSamples": [[0.25, 1], [0.75, 1]]
    }],
    [0.5, {
      "cdfSize": 2,
      "cdfAverage": 2,
      "cdfMedian": 2,
      "cdfStddev": 0,
      "cdfRange": [2, 2],
      "cdfSamples": [[0.25, 2], [0.75, 2]]
    }],
    [1, {
      "cdfSize": 2,
      "cdfAverage": 2,
      "cdfMedian": 2,
      "cdfStddev": 0,
      "cdfRange": [2, 2],
      "cdfSamples": [[0.25, 2], [0.75, 2]]
    }]
  ]
}`

const (
	ioStockProducerGitRevision = "c8d560df530ac522e748fafeb77721c288cd3651"
	ioStockProducerVersion     = "3.0"
)

func TestDecodeIOAnalysisReportNormalizesCDFShapes(t *testing.T) {
	t.Parallel()
	raw := []byte(`{
      "bpVersion": {"version": "3.0"},
      "cdfForgerStart": ` + ioScalarCDFFixture + `,
      "bpPropagation": {"cdf0.50": ` + ioScalarCDFFixture + `},
	  "cluster": {"cdfStarted": ` + ioNestedCDFFixture + `},
	  "cdf/a~b": ` + ioScalarCDFFixture + `
    }`)

	report, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	require.Equal(t, experiment.IOProfileSourceRevision, report.SourceRevision)
	require.Equal(t, []string{
		"/bpPropagation/cdf0.50",
		"/cdfForgerStart",
		"/cdf~1a~0b",
		"/cluster/cdfStarted",
	}, []string{
		report.Metrics[0].Path,
		report.Metrics[1].Path,
		report.Metrics[2].Path,
		report.Metrics[3].Path,
	})
	require.Equal(t, "3/2", ioReportNumberValue(report.Metrics[2].CDF.Average))
	require.NotNil(t, report.Metrics[3].CDF.Average.CDF)
	require.Equal(
		t,
		"1/4",
		report.Metrics[3].CDF.Average.CDF.Samples[0].Centile,
	)
}

func TestDecodeIOStockAnalysisReportRetainsProducerVersion(t *testing.T) {
	t.Parallel()
	raw := []byte(`{
      "mpVersion": {
        "gitRev": "` + ioStockProducerGitRevision + `",
        "version": "` + ioStockProducerVersion + `"
      },
      "cdfMetric": ` + ioScalarCDFFixture + `
    }`)

	report, err := DecodeIOStockAnalysisReport(raw)
	require.NoError(t, err)
	require.Equal(t, IOReportKindClusterPerformance, report.Kind)
	require.Equal(t, &IOReportProducerVersion{
		GitRevision: ioStockProducerGitRevision,
		Version:     ioStockProducerVersion,
	}, report.ProducerVersion)
	require.Len(t, report.Metrics, 1)
}

func ioBlockPropReferenceFixture(t *testing.T) []byte {
	t.Helper()
	var cdf any
	require.NoError(t, json.Unmarshal([]byte(ioScalarCDFFixture), &cdf))
	root := map[string]any{
		"bpVersion": map[string]string{
			"gitRev":  ioStockProducerGitRevision,
			"version": ioStockProducerVersion,
		},
		"bpPropagation": map[string]any{},
	}
	for _, path := range []string{
		"cdfBlockSize",
		"cdfBlocksChainedRatio",
		"cdfBlocksFilteredRatio",
		"cdfBlocksPerHost",
		"cdfForgerAdoption",
		"cdfForgerAnnounce",
		"cdfForgerAnnounceCum",
		"cdfForgerBlkCtx",
		"cdfForgerForge",
		"cdfForgerLead",
		"cdfForgerLgrState",
		"cdfForgerLgrView",
		"cdfForgerMemSnap",
		"cdfForgerSend",
		"cdfForgerStart",
		"cdfForgerTicked",
		"cdfHeightBattle",
		"cdfPeerAdoption",
		"cdfPeerAnnounce",
		"cdfPeerFetch",
		"cdfPeerFetchFirst",
		"cdfPeerNoticeFirst",
		"cdfPeerRequest",
		"cdfPeerSend",
		"cdfSlotBattle",
	} {
		root[path] = cdf
	}
	propagation := root["bpPropagation"].(map[string]any)
	for _, centile := range []string{
		"cdf0.50", "cdf0.80", "cdf0.90", "cdf0.92",
		"cdf0.94", "cdf0.96", "cdf0.98", "cdf1.00",
	} {
		propagation[centile] = cdf
	}
	raw, err := json.Marshal(root)
	require.NoError(t, err)
	return raw
}

func TestDecodeIOStockAnalysisReportAcceptsBlockProp(t *testing.T) {
	t.Parallel()

	report, err := DecodeIOStockAnalysisReport(ioBlockPropReferenceFixture(t))
	require.NoError(t, err)
	require.Equal(t, IOReportKindBlockPropagation, report.Kind)
	require.Len(t, report.Metrics, 33)
}

func TestDecodeIOStockAnalysisReportRejectsInvalidProducerVersion(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]string{
		"missing mpVersion": `{"cdfMetric":` + ioScalarCDFFixture + `}`,
		"null mpVersion": `{
          "mpVersion":null,"cdfMetric":` + ioScalarCDFFixture + `}`,
		"non-object mpVersion": `{
          "mpVersion":"3.0","cdfMetric":` + ioScalarCDFFixture + `}`,
		"missing gitRev": `{
          "mpVersion":{"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`,
		"non-string gitRev": `{
          "mpVersion":{"gitRev":1,"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`,
		"missing version": `{
          "mpVersion":{"gitRev":"revision"},
          "cdfMetric":` + ioScalarCDFFixture + `}`,
		"non-string version": `{
          "mpVersion":{"gitRev":"revision","version":3},
          "cdfMetric":` + ioScalarCDFFixture + `}`,
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeIOStockAnalysisReport([]byte(raw))
			require.Error(t, err)
			require.ErrorContains(t, err, "mpVersion")
		})
	}
}

func ioReportNumberValue(value IOReportValue) string {
	if value.Number == nil {
		return ""
	}
	return *value.Number
}

func TestNormalizeIOAnalysisReportUsesExactNumbers(t *testing.T) {
	t.Parallel()
	reference := []byte(`{
	  "mpVersion": {
	    "gitRev": "` + ioStockProducerGitRevision + `",
	    "version": "` + ioStockProducerVersion + `"
	  },
	  "cdfMetric":{
      "cdfSize":1,"cdfAverage":1e-3,"cdfMedian":0.001,
      "cdfStddev":0,"cdfRange":[0.001,10e-4],
      "cdfSamples":[[0e0,0.001],[5e-1,1e-3],[1.0,0.001]]}}`)
	projected := []byte(`{"cdfMetric":{
      "cdfSize":1,"cdfAverage":0.0010,"cdfMedian":1e-3,
      "cdfStddev":0.0,"cdfRange":[1e-3,0.001],
      "cdfSamples":[[0,1e-3],[0.50,0.0010],[1,10e-4]]}}`)

	referenceNormalized, err := NormalizeIOAnalysisReport(reference)
	require.NoError(t, err)
	projectedNormalized, err := NormalizeIOAnalysisReport(projected)
	require.NoError(t, err)
	require.JSONEq(t, string(referenceNormalized), string(projectedNormalized))

	comparison, err := CompareIOAnalysisReportBytes(reference, projected)
	require.NoError(t, err)
	require.True(t, comparison.Compatible)
	require.Empty(t, comparison.Differences)
}

func TestCompareIOAnalysisReportBytesRequiresStockReferenceVersion(
	t *testing.T,
) {
	t.Parallel()
	fragment := []byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`)

	_, err := CompareIOAnalysisReportBytes(fragment, fragment)
	require.ErrorContains(t, err, "decode reference IO report")
	require.ErrorContains(t, err, "mpVersion")
}

func TestCompareIOAnalysisReportsRetainsEveryDifference(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOAnalysisReport([]byte(`{
      "cdfA": ` + ioScalarCDFFixture + `,
      "cdfB": ` + ioScalarCDFFixture + `
    }`))
	require.NoError(t, err)
	projected, err := DecodeIOAnalysisReport([]byte(`{
      "cdfA": ` + ioScalarCDFFixture + `,
      "cdfC": ` + ioScalarCDFFixture + `
    }`))
	require.NoError(t, err)
	projected.Metrics[0].CDF.Median = "3"

	comparison := CompareIOAnalysisReports(reference, projected)
	require.False(t, comparison.Compatible)
	require.Equal(t, []IOReportDifference{
		{Path: "/cdfA", Field: "cdfMedian", Reference: "2", Projected: "3"},
		{
			Path:      "/cdfB",
			Field:     "metric",
			Reference: "present",
			Projected: "unavailable",
		},
		{
			Path:      "/cdfC",
			Field:     "metric",
			Reference: "absent",
			Projected: "extra",
		},
	}, comparison.Differences)
}

func TestCompareIOAnalysisReportsRejectsWrongRevisionAndDuplicatePaths(
	t *testing.T,
) {
	t.Parallel()
	reference, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)
	projected := reference
	projected.SourceRevision = "unsupported"
	projected.Metrics = append(projected.Metrics, projected.Metrics[0])

	comparison := CompareIOAnalysisReports(reference, projected)
	require.False(t, comparison.Compatible)
	require.Equal(t, []IOReportDifference{
		{
			Path:      "",
			Field:     "projectedSourceRevision",
			Reference: experiment.IOProfileSourceRevision,
			Projected: "unsupported",
		},
		{
			Path:      "/cdfMetric",
			Field:     "projectedMetric",
			Reference: "unique required",
			Projected: "duplicate",
		},
	}, comparison.Differences)
}

func TestCompareIOAnalysisReportsRecursesThroughNestedCDFs(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"cdfMetric":` + ioNestedCDFFixture + `}`)
	reference, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	projected, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	projectedAverageSample := "2"
	projected.Metrics[0].CDF.Average.CDF.Samples[0].Value.Number = &projectedAverageSample
	projected.Metrics[0].CDF.Samples[0].Centile = "1/10"
	projected.Metrics[0].CDF.Samples[0].Value.CDF.Median = "2"

	comparison := CompareIOAnalysisReports(reference, projected)
	require.False(t, comparison.Compatible)
	require.Equal(t, []IOReportDifference{
		{
			Path:      "/cdfMetric/cdfAverage/cdfSamples/0/value",
			Field:     "value",
			Reference: "1",
			Projected: "2",
		},
		{
			Path:      "/cdfMetric/cdfSamples/0",
			Field:     "centile",
			Reference: "0",
			Projected: "1/10",
		},
		{
			Path:      "/cdfMetric/cdfSamples/0/value",
			Field:     "cdfMedian",
			Reference: "1",
			Projected: "2",
		},
	}, comparison.Differences)
}

func TestDecodeIOAnalysisReportRejectsInvalidContracts(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"duplicate object key": `{"cdfMetric":` + ioScalarCDFFixture + `,"cdfMetric":` + ioScalarCDFFixture + `}`,
		"trailing value":       `{"cdfMetric":` + ioScalarCDFFixture + `}{}`,
		"no metrics":           `{"version":"3.0"}`,
		"partial CDF":          `{"cdfMetric":{"cdfSize":1}}`,
		"negative size": `{"cdfMetric":{
          "cdfSize":-1,"cdfAverage":1,"cdfMedian":1,"cdfStddev":0,
          "cdfRange":[1,1],"cdfSamples":[[0.5,1]]}}`,
		"duplicate centile": `{"cdfMetric":{
          "cdfSize":2,"cdfAverage":1,"cdfMedian":1,"cdfStddev":0,
          "cdfRange":[1,1],"cdfSamples":[[0.5,1],[0.5,1]]}}`,
		"median mismatch": `{"cdfMetric":{
          "cdfSize":2,"cdfAverage":1,"cdfMedian":1,"cdfStddev":0,
          "cdfRange":[1,2],"cdfSamples":[[0,1],[0.5,2],[1,2]]}}`,
		"decreasing samples": `{"cdfMetric":{
          "cdfSize":2,"cdfAverage":1,"cdfMedian":1,"cdfStddev":0,
          "cdfRange":[1,2],"cdfSamples":[[0,2],[0.5,1],[1,2]]}}`,
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeIOAnalysisReport([]byte(raw))
			require.Error(t, err)
		})
	}
}

func TestNormalizedIOAnalysisReportJSONRoundTrip(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"cdfMetric":` + ioNestedCDFFixture + `}`)
	normalized, err := NormalizeIOAnalysisReport(raw)
	require.NoError(t, err)
	var report IOAnalysisReport
	require.NoError(t, json.Unmarshal(normalized, &report))
	require.Nil(t, report.ProducerVersion)
	require.Len(t, report.Metrics, 1)
	require.Equal(t, "/cdfMetric", report.Metrics[0].Path)
}
