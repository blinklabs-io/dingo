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
	"os"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestEncodeIOClusterAnalysisReportRoundTripsLocliCDFs(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOAnalysisReport([]byte(`{
      "cdfSpanLensCpu": ` + ioScalarCDFFixture + `,
      "mpResourceCDFs": {"RSS": ` + ioNestedCDFFixture + `}
    }`))
	require.NoError(t, err)

	raw, err := EncodeIOClusterAnalysisReport(reference)
	require.NoError(t, err)
	require.NotContains(t, string(raw), `"source_revision"`)
	require.NotContains(t, string(raw), `"metrics"`)
	require.Contains(t, string(raw), `"cdfSpanLensCpu"`)

	roundTrip, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	comparison := CompareIOAnalysisReports(reference, roundTrip)
	require.Truef(t, comparison.Compatible, "%+v", comparison.Differences)
}

func TestEncodeIOClusterAnalysisReportPreservesDomainIntervals(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/locli-clusterperf-domain-counts.json")
	require.NoError(t, err)
	reference, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)

	encoded, err := EncodeIOClusterAnalysisReport(reference)
	require.NoError(t, err)
	require.JSONEq(t, string(raw), string(encoded))
	require.Contains(t, string(encoded), `"ddRaw":[{`)
	require.Contains(t, string(encoded), `"ddFiltered":[{`)

	roundTrip, err := DecodeIOAnalysisReport(encoded)
	require.NoError(t, err)
	comparison := CompareIOAnalysisReports(reference, roundTrip)
	require.Truef(t, comparison.Compatible, "%+v", comparison.Differences)
}

func TestEncodeIOClusterAnalysisReportRejectsIncompleteDomainInterval(
	t *testing.T,
) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/locli-clusterperf-domain-counts.json")
	require.NoError(t, err)
	reference, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)

	for _, metric := range reference.Metrics {
		if metric.Path != "/mpDomainCDFSlots/ddRaw/0" {
			continue
		}
		reference.Metrics = []IOReportMetric{metric}
		_, err = EncodeIOClusterAnalysisReport(reference)
		require.ErrorContains(t, err, "interval ddRaw is incomplete")
		return
	}
	t.Fatal("raw slot-domain start fixture is missing")
}

func TestDecodeIOReportPointerEscapesObjectMembers(t *testing.T) {
	t.Parallel()
	members, err := decodeIOReportPointer(`/cdf~1a~0b`)
	require.NoError(t, err)
	require.Equal(t, []string{"cdf/a~b"}, members)
	_, err = decodeIOReportPointer(`/cdf~2metric`)
	require.ErrorContains(t, err, "invalid escape")
}

func TestInsertIOReportCDFRejectsPrefixConflict(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)
	root := make(map[string]any)
	require.NoError(
		t,
		insertIOReportCDF(root, "/cdfMetric", reference.Metrics[0].CDF),
	)
	err = insertIOReportCDF(
		root,
		"/cdfMetric/nested",
		reference.Metrics[0].CDF,
	)
	require.ErrorContains(t, err, "prefix conflict")
}

func TestEncodeIOClusterAnalysisReportRejectsLossyOrAmbiguousOutput(
	t *testing.T,
) {
	t.Parallel()
	reference, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)

	tests := map[string]struct {
		mutate func(*IOAnalysisReport)
		want   string
	}{
		"wrong revision": {
			mutate: func(report *IOAnalysisReport) {
				report.SourceRevision = "different"
			},
			want: "unsupported source revision",
		},
		"non-decimal rational": {
			mutate: func(report *IOAnalysisReport) {
				report.Metrics[0].CDF.Median = "1/3"
			},
			want: "no exact JSON decimal",
		},
		"unsupported metric path": {
			mutate: func(report *IOAnalysisReport) {
				report.Metrics[0].Path = "/cdfMetric"
			},
			want: "unsupported",
		},
		"invalid CDF contract": {
			mutate: func(report *IOAnalysisReport) {
				report.Metrics[0].CDF.Median = "3"
			},
			want: "incoherent median or range",
		},
		"duplicate path": {
			mutate: func(report *IOAnalysisReport) {
				report.Metrics = append(report.Metrics, report.Metrics[0])
			},
			want: "duplicate or conflicting",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			report := IOAnalysisReport{
				SourceRevision: experiment.IOProfileSourceRevision,
				Metrics: append(
					[]IOReportMetric(nil),
					reference.Metrics...,
				),
			}
			report.Metrics[0].Path = "/cdfSpanLensCpu"
			test.mutate(&report)
			_, err := EncodeIOClusterAnalysisReport(report)
			require.ErrorContains(t, err, test.want)
		})
	}
}
