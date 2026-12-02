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
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioProjectionTestReference(
	t *testing.T,
	extraPaths ...string,
) IOAnalysisReport {
	t.Helper()
	template, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioNestedCDFFixture + `}`),
	)
	require.NoError(t, err)
	require.Len(t, template.Metrics, 1)
	report := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	seen := make(map[string]bool)
	for _, field := range IOClusterReportManifest() {
		report.Metrics = append(report.Metrics, IOReportMetric{
			Path: field.Path,
			CDF:  template.Metrics[0].CDF,
		})
		seen[field.Path] = true
	}
	for _, path := range extraPaths {
		if seen[path] {
			continue
		}
		report.Metrics = append(report.Metrics, IOReportMetric{
			Path: path,
			CDF:  template.Metrics[0].CDF,
		})
	}
	return report
}

func ioProjectionTestResourceCDF(
	field, unit string,
	values ...string,
) IOResourceCDF {
	result := IOResourceCDF{Field: field, Unit: unit}
	for index, value := range values {
		result.Samples = append(result.Samples, ResourceDistributionSample{
			Item:       field + "/" + big.NewInt(int64(index)).String(),
			Membership: "inside",
			Lower:      new(value),
			Upper:      new(value),
		})
	}
	return result
}

func ioProjectionTestNode(
	name string,
	mempool []uint64,
	rss []string,
	collected uint64,
) IOReportProjectionNode {
	slots := make([]IOSlotCadenceSlot, 0, len(mempool))
	for index, count := range mempool {
		cpu := "1/2"
		slots = append(slots, IOSlotCadenceSlot{
			ID:   name + "/" + big.NewInt(int64(index)).String(),
			Slot: uint64(index + 1),
			ResourceCPU: &IOSampledCPUShare{
				LowerCores: &cpu,
				UpperCores: &cpu,
			},
			MempoolTransactions: &count,
			SelectedFragmentDensity: &IOSlotLedgerDensity{
				Value: float64(index+1) / 10,
			},
		})
	}
	if len(slots) > 0 {
		slots[0].Snapshot = &IOSlotSnapshotCompletion{
			Count: 1, SourceSequence: 1,
			DurationSeconds: json.RawMessage(`0.5`),
		}
	}
	rejected := collected / 4
	return IOReportProjectionNode{
		Name: name,
		SlotCadence: &IOSlotCadenceAnalysis{
			SourceRevision: experiment.IOProfileSourceRevision,
			Slots:          slots,
			SnapshotSource: "reference_closed_files",
			ResourceCDFs: []IOResourceCDF{
				ioProjectionTestResourceCDF("rRSS", "MiB", rss...),
			},
		},
		Transactions: &IOTransactionProjection{
			SourceRevision: experiment.IOProfileSourceRevision,
			Collected:      collected,
			Accepted:       collected - rejected,
			Rejected:       &rejected,
			RejectionRatio: &IOProjectionRatio{
				Numerator:   rejected,
				Denominator: collected,
				Value:       "1/4",
			},
			SampledCPUPerCollected: IOSampledCPUPerCollected{
				MillisecondsLower: new("3/2"),
				MillisecondsUpper: new("3/2"),
			},
		},
		HighCPU: &IOHighCPUSpanAnalysis{
			SourceRevision:             experiment.IOProfileSourceRevision,
			ThresholdCentiCPU:          ioHighCPUThresholdCentiCPU,
			SpanSlotCounts:             []uint64{4, 2},
			EpochTransitionSlotCounts:  []uint64{2},
			ExtendedSnapshotSlotCounts: []uint64{4},
			OtherSlotCounts:            []uint64{2},
		},
	}
}

func TestIOClusterReportManifestPinsEveryClusterPerfCDFPath(t *testing.T) {
	t.Parallel()
	manifest := IOClusterReportManifest()
	expected := []string{
		"/cdfBlkCtx",
		"/cdfBlockGap",
		"/cdfCpuPerTx",
		"/cdfDensity",
		"/cdfGcPerTx",
		"/cdfHostSlots",
		"/cdfLeading",
		"/cdfLeads",
		"/cdfLgrState",
		"/cdfLgrView",
		"/cdfLiveMajGcDuring",
		"/cdfLiveMajGcOutside",
		"/cdfMempoolTxs",
		"/cdfMutPerTx",
		"/cdfSnapDuration",
		"/cdfSnapTaken",
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
		"/cdfStarted",
		"/cdfStarts",
		"/cdfTxsAccepted",
		"/cdfTxsProcessed",
		"/cdfTxsRejectRatio",
		"/cdfTxsRejected",
		"/mpResourceCDFs/Alloc",
		"/mpResourceCDFs/CentiBlkIO",
		"/mpResourceCDFs/CentiCpu",
		"/mpResourceCDFs/CentiGC",
		"/mpResourceCDFs/CentiMut",
		"/mpResourceCDFs/FsRd",
		"/mpResourceCDFs/FsWr",
		"/mpResourceCDFs/GcsMajor",
		"/mpResourceCDFs/GcsMinor",
		"/mpResourceCDFs/Heap",
		"/mpResourceCDFs/Live",
		"/mpResourceCDFs/NetRd",
		"/mpResourceCDFs/NetWr",
		"/mpResourceCDFs/RSS",
		"/mpResourceCDFs/Threads",
	}
	require.Equal(t, expected, func() []string {
		paths := make([]string, 0, len(manifest))
		for _, field := range manifest {
			paths = append(paths, field.Path)
		}
		return paths
	}())
	require.True(t, slices.IsSortedFunc(
		manifest,
		func(a, b IOReportProjectionSpec) int {
			return strings.Compare(a.Path, b.Path)
		},
	))
	seen := make(map[string]bool, len(manifest))
	for _, field := range manifest {
		require.NotEmpty(t, field.Path)
		require.NotEmpty(t, field.Source)
		require.NotEmpty(t, field.Unit)
		require.False(t, seen[field.Path])
		seen[field.Path] = true
	}
	require.True(t, seen["/mpResourceCDFs/CentiGC"])
	require.True(t, seen["/mpResourceCDFs/CentiMut"])
}

func TestProjectIOClusterAnalysisReportMapsVerifiedPopulations(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(
		t,
		"/unexpectedMetric",
	)
	nodes := []IOReportProjectionNode{
		ioProjectionTestNode(
			"beta",
			[]uint64{4, 5, 6},
			[]string{"4", "5", "6"},
			12,
		),
		ioProjectionTestNode("alpha", []uint64{1, 2}, []string{"1", "2"}, 8),
	}

	projected, err := ProjectIOClusterAnalysisReport(reference, nodes)
	require.NoError(t, err)
	require.Len(t, projected.Fields, len(reference.Metrics))
	require.Len(t, projected.Report.Metrics, 16)
	require.Equal(
		t,
		experiment.IOProfileSourceRevision,
		projected.SourceRevision,
	)

	hostSlots := ioProjectionMetricForTest(t, projected.Report, "/cdfHostSlots")
	require.EqualValues(t, 2, hostSlots.Size)
	require.Equal(t, "5/2", *hostSlots.Average.CDF.Average.Number)
	require.Equal(t, "3", hostSlots.Median)
	require.Equal(t, [2]string{"2", "3"}, hostSlots.Range)
	require.Equal(t, []string{"1/4", "3/4"}, []string{
		hostSlots.Average.CDF.Samples[0].Centile,
		hostSlots.Average.CDF.Samples[1].Centile,
	})
	require.True(t, ioProjectionFieldForTest(
		t,
		projected,
		"/cdfCpuPerTx",
	).Available)
	require.True(t, ioProjectionFieldForTest(
		t,
		projected,
		"/cdfDensity",
	).Available)
	require.True(t, ioProjectionFieldForTest(
		t,
		projected,
		"/mpResourceCDFs/CentiCpu",
	).Available)
	require.True(t, ioProjectionFieldForTest(
		t,
		projected,
		"/mpResourceCDFs/RSS",
	).Available)
	for _, path := range []string{
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
	} {
		require.True(t, ioProjectionFieldForTest(t, projected, path).Available)
	}
	spanLengths := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfSpanLensCpu",
	)
	require.EqualValues(t, 4, spanLengths.Size)
	require.Equal(t, "3", *spanLengths.Average.CDF.Average.Number)
	require.Equal(t, [2]string{"2", "4"}, spanLengths.Range)
	snapshotCounts := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfSnapTaken",
	)
	require.EqualValues(t, 2, snapshotCounts.Size)
	require.Equal(t, "1", *snapshotCounts.Average.CDF.Average.Number)
	require.Equal(t, [2]string{"1", "1"}, snapshotCounts.Range)
	snapshotDurations := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfSnapDuration",
	)
	require.EqualValues(t, 2, snapshotDurations.Size)
	require.Equal(t, "1/2", *snapshotDurations.Average.CDF.Average.Number)
	require.Equal(t, [2]string{"1/2", "1/2"}, snapshotDurations.Range)

	starts := ioProjectionFieldForTest(t, projected, "/cdfStarts")
	require.False(t, starts.Available)
	require.Contains(t, starts.Unavailable, "not represented")
	unexpected := ioProjectionFieldForTest(t, projected, "/unexpectedMetric")
	require.False(t, unexpected.Available)
	require.Contains(t, unexpected.Unavailable, "outside the pinned")

	projectedAgain, err := ProjectIOClusterAnalysisReport(
		reference,
		nodes,
	)
	require.NoError(t, err)
	comparison := CompareIOAnalysisReports(
		projected.Report,
		projectedAgain.Report,
	)
	require.True(t, comparison.Compatible)
	require.Empty(t, comparison.Differences)
}

func TestProjectIOClusterAnalysisReportRetainsZeroSnapshotCountsAndDropsEmptyDurations(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	populated := ioProjectionTestNode(
		"populated",
		[]uint64{1},
		[]string{"1"},
		4,
	)
	empty := ioProjectionTestNode("empty", []uint64{1}, []string{"1"}, 4)
	empty.SlotCadence.Slots[0].Snapshot = nil

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{populated, empty},
	)
	require.NoError(t, err)
	counts := ioProjectionMetricForTest(t, projected.Report, "/cdfSnapTaken")
	require.EqualValues(t, 2, counts.Size)
	require.Equal(t, [2]string{"0", "1"}, counts.Range)
	durations := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfSnapDuration",
	)
	require.EqualValues(t, 1, durations.Size)
	require.Equal(t, [2]string{"1/2", "1/2"}, durations.Range)

	emptyOnly, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{empty},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(
		t,
		emptyOnly,
		"/cdfSnapDuration",
	)
	require.False(t, field.Available)
	require.Contains(t, field.Unavailable, "snapshot-duration population")
}

func TestProjectIOClusterAnalysisReportRetainsUnavailableHighCPUSpans(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := ioProjectionTestNode("dingo", []uint64{1}, []string{"1"}, 4)
	node.HighCPU = nil

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
	} {
		field := ioProjectionFieldForTest(t, projected, path)
		require.False(t, field.Available)
		require.Contains(t, field.Unavailable, "was not recorded")
	}
}

func TestProjectIOClusterAnalysisReportDropsEmptyHighCPUNodeCDFs(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	populated := ioProjectionTestNode(
		"populated",
		[]uint64{1},
		[]string{"1"},
		4,
	)
	empty := ioProjectionTestNode("empty", []uint64{1}, []string{"1"}, 4)
	empty.HighCPU = &IOHighCPUSpanAnalysis{
		SourceRevision:    experiment.IOProfileSourceRevision,
		ThresholdCentiCPU: ioHighCPUThresholdCentiCPU,
	}

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{populated, empty},
	)
	require.NoError(t, err)
	spanLengths := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfSpanLensCpu",
	)
	require.EqualValues(t, 2, spanLengths.Size)
	require.Equal(t, [2]string{"2", "4"}, spanLengths.Range)

	emptyOnly, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{empty},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(
		t,
		emptyOnly,
		"/cdfSpanLensCpu",
	)
	require.False(t, field.Available)
	require.Contains(t, field.Unavailable, "no measured node")
}

func ioProjectionMetricForTest(
	t *testing.T,
	report IOAnalysisReport,
	path string,
) IOReportCDF {
	t.Helper()
	for _, metric := range report.Metrics {
		if metric.Path == path {
			return metric.CDF
		}
	}
	require.FailNow(t, "missing projected metric", path)
	return IOReportCDF{}
}

func ioProjectionFieldForTest(
	t *testing.T,
	report IOProjectedAnalysisReport,
	path string,
) IOReportProjectionField {
	t.Helper()
	for _, field := range report.Fields {
		if field.Path == path {
			return field
		}
	}
	require.FailNow(t, "missing projection field", path)
	return IOReportProjectionField{}
}

func TestProjectIOClusterAnalysisReportRetainsUnavailableNodeFields(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := ioProjectionTestNode("dingo", []uint64{1}, nil, 4)
	node.SlotCadence.ResourceCDFs[0].Samples = []ResourceDistributionSample{{
		Item: "rRSS/0", Membership: "inside",
		Unavailable: "Dingo process resources retain native counter-interval cadence",
	}}

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(t, projected, "/mpResourceCDFs/RSS")
	require.False(t, field.Available)
	require.Contains(t, field.Unavailable, "native counter-interval cadence")

	comparison := CompareProjectedIOAnalysisReport(reference, projected)
	require.False(t, comparison.Compatible)
	require.Equal(
		t,
		field.Unavailable,
		ioProjectionDifferenceForTest(
			t,
			comparison,
			"/mpResourceCDFs/RSS",
		).Projected,
	)
}

func ioProjectionDifferenceForTest(
	t *testing.T,
	comparison IOReportComparison,
	path string,
) IOReportDifference {
	t.Helper()
	for _, difference := range comparison.Differences {
		if difference.Path == path {
			return difference
		}
	}
	require.FailNow(t, "missing projection difference", path)
	return IOReportDifference{}
}

func TestProjectIOClusterAnalysisReportRejectsMissingRequiredPath(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	reference.Metrics = slices.DeleteFunc(
		reference.Metrics,
		func(metric IOReportMetric) bool {
			return metric.Path == "/cdfHostSlots"
		},
	)

	_, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{
			ioProjectionTestNode(
				"dingo",
				[]uint64{1},
				[]string{"1"},
				4,
			),
		},
	)
	require.ErrorContains(
		t,
		err,
		"reference IO report is missing required metric /cdfHostSlots",
	)
}

func TestIOProjectionCDFMatchesPinnedScalarShape(t *testing.T) {
	t.Parallel()
	values := []*big.Rat{big.NewRat(1, 1), big.NewRat(2, 1)}
	projected, err := ioProjectionCDF(
		values,
		ioReportProjectionWord,
		[]string{"0", "1/2", "1"},
	)
	require.NoError(t, err)
	reference, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)

	comparison := CompareIOAnalysisReports(
		IOAnalysisReport{
			SourceRevision: experiment.IOProfileSourceRevision,
			Metrics: []IOReportMetric{
				{Path: "/cdfMetric", CDF: projected},
			},
		},
		reference,
	)
	require.True(t, comparison.Compatible)
	require.Empty(t, comparison.Differences)
}

func TestIOProjectionMeanUsesPinnedCompensatedSum(t *testing.T) {
	t.Parallel()
	mean, err := ioProjectionMean([]*big.Rat{
		new(big.Rat).SetInt64(0),
		new(big.Rat).SetInt64(7_000_000),
		new(big.Rat).SetInt64(8_000_000),
		new(big.Rat).SetInt64(80_000_000),
		new(big.Rat).SetInt64(6_000_000_000_000),
		new(big.Rat).SetInt64(30_000_000_000_000),
		new(big.Rat).SetInt64(70_000_000_000_000_000),
		new(big.Rat).SetInt64(500_000_000_000_000_000),
		new(big.Rat).SetInt64(600_000_000_000_000_000),
		new(big.Rat).SetInt64(4_000_000_000_000_000_000),
	})
	require.NoError(t, err)
	require.Equal(t, 517_003_600_009_499_970.0, mean)
}
