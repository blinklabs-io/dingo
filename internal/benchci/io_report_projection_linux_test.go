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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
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
	scalarTemplate, err := DecodeIOAnalysisReport(
		[]byte(`{"cdfMetric":` + ioScalarCDFFixture + `}`),
	)
	require.NoError(t, err)
	require.Len(t, scalarTemplate.Metrics, 1)
	report := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	seen := make(map[string]bool)
	for _, field := range IOClusterReportManifest() {
		cdf := template.Metrics[0].CDF
		if strings.HasPrefix(field.Path, "/mpDomainCDFSlots/") {
			cdf = scalarTemplate.Metrics[0].CDF
		}
		report.Metrics = append(report.Metrics, IOReportMetric{
			Path: field.Path,
			CDF:  cdf,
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
		"/mpDomainCDFSlots/ddFiltered/0",
		"/mpDomainCDFSlots/ddFiltered/1",
		"/mpDomainCDFSlots/ddFilteredCount",
		"/mpDomainCDFSlots/ddRaw/0",
		"/mpDomainCDFSlots/ddRaw/1",
		"/mpDomainCDFSlots/ddRawCount",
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
		require.True(t, field.Supported, field.Path)
		require.False(t, seen[field.Path])
		seen[field.Path] = true
	}
	require.True(t, seen["/mpResourceCDFs/CentiGC"])
	require.True(t, seen["/mpResourceCDFs/CentiMut"])
}

func TestPinnedDomainCDFsMatchAcceptedSlotEndpoints(t *testing.T) {
	t.Parallel()
	// This object is extracted from the pinned stock ClusterPerf fixture. Its
	// six scalar CDFs are derived from six hosts whose accepted slot domains are
	// all [0, 1842], with both counts equal to last minus first.
	require.Equal(
		t,
		"a50e4069858cdd53c5dee0d56e3c443943c0390d",
		experiment.IOProfileSourceRevision,
	)
	raw, err := os.ReadFile("testdata/locli-clusterperf-domain-counts.json")
	require.NoError(t, err)
	require.Equal(
		t,
		"fba311bb2fd89d44d175b13b04c308f8d9c0b2a577a9694c59bee8108c688249",
		fmt.Sprintf("%x", sha256.Sum256(raw)),
	)
	domain, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	require.Equal(t, []string{
		"/mpDomainCDFSlots/ddFiltered/0",
		"/mpDomainCDFSlots/ddFiltered/1",
		"/mpDomainCDFSlots/ddFilteredCount",
		"/mpDomainCDFSlots/ddRaw/0",
		"/mpDomainCDFSlots/ddRaw/1",
		"/mpDomainCDFSlots/ddRawCount",
	}, func() []string {
		paths := make([]string, 0, len(domain.Metrics))
		for _, metric := range domain.Metrics {
			paths = append(paths, metric.Path)
		}
		return paths
	}())

	reference := ioProjectionTestReference(t)
	for _, metric := range domain.Metrics {
		for i := range reference.Metrics {
			if reference.Metrics[i].Path == metric.Path {
				reference.Metrics[i] = metric
			}
		}
	}
	nodes := make([]IOReportProjectionNode, 6)
	for index := range nodes {
		nodes[index] = ioProjectionTestNode(
			fmt.Sprintf("node-%d", index),
			[]uint64{0, 0},
			[]string{"1", "1"},
			4,
		)
		nodes[index].SlotCadence.Slots[0].Slot = 0
		nodes[index].SlotCadence.Slots[1].Slot = 1842
	}
	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		nodes,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		"1842",
		ioProjectionMetricForTest(
			t,
			projected.Report,
			"/mpDomainCDFSlots/ddRawCount",
		).Median,
		"slot-domain width must be last minus first, not accepted slot count",
	)
	projectedDomain := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	for _, expected := range domain.Metrics {
		path := expected.Path
		field := ioProjectionFieldForTest(t, projected, path)
		require.True(t, field.Available, path)
		projectedDomain.Metrics = append(
			projectedDomain.Metrics,
			IOReportMetric{
				Path: path,
				CDF: ioProjectionMetricForTest(
					t,
					projected.Report,
					path,
				),
			},
		)
	}
	comparison := CompareIOAnalysisReports(domain, projectedDomain)
	require.Truef(t, comparison.Compatible, "%+v", comparison.Differences)
}

func TestProjectIOClusterAnalysisReportRejectsInvalidSlotDomains(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	maxInt64 := uint64(^uint64(0) >> 1)
	tests := map[string]struct {
		slots []uint64
		want  string
	}{
		"duplicate":  {[]uint64{1, 1}, "not strictly increasing"},
		"decreasing": {[]uint64{2, 1}, "not strictly increasing"},
		"width overflow": {
			[]uint64{0, maxInt64 + 1},
			"overflows pinned locli Int",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node := ioProjectionTestNode(
				"dingo",
				make([]uint64, len(test.slots)),
				make([]string, len(test.slots)),
				4,
			)
			for index, slot := range test.slots {
				node.SlotCadence.Slots[index].Slot = slot
			}
			_, err := ProjectIOClusterAnalysisReport(
				reference,
				[]IOReportProjectionNode{node},
			)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestProjectIOClusterAnalysisReportHandlesSlotDomainBoundaries(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	maxInt64 := uint64(^uint64(0) >> 1)
	maxUint64 := ^uint64(0)
	nodes := []IOReportProjectionNode{
		ioProjectionTestNode(
			"max-width",
			[]uint64{0, 0},
			[]string{"1", "1"},
			4,
		),
		ioProjectionTestNode(
			"max-slot",
			[]uint64{0, 0},
			[]string{"1", "1"},
			4,
		),
	}
	nodes[0].SlotCadence.Slots[0].Slot = 0
	nodes[0].SlotCadence.Slots[1].Slot = maxInt64
	nodes[1].SlotCadence.Slots[0].Slot = maxUint64 - 1
	nodes[1].SlotCadence.Slots[1].Slot = maxUint64
	projected, err := ProjectIOClusterAnalysisReport(reference, nodes)
	require.NoError(t, err)
	width := ioProjectionMetricForTest(
		t, projected.Report, "/mpDomainCDFSlots/ddRawCount",
	)
	require.Equal(t, [2]string{"1", fmt.Sprint(maxInt64)}, width.Range)
	last := ioProjectionMetricForTest(
		t, projected.Report, "/mpDomainCDFSlots/ddFiltered/1",
	)
	require.Equal(t, fmt.Sprint(maxUint64), last.Range[1])
}

func TestProjectIOClusterAnalysisReportKeepsEmptySlotDomainUnavailable(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := ioProjectionTestNode("dingo", nil, nil, 4)
	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(
		t, projected, "/mpDomainCDFSlots/ddRawCount",
	)
	require.False(t, field.Available)
	require.Contains(t, field.Unavailable, "no accepted slots")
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
	require.Len(t, projected.Report.Metrics, 22)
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
	require.Contains(t, starts.Unavailable, "not recorded")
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

func TestProjectIOClusterAnalysisReportMapsLeadershipWins(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := ioProjectionTestNode(
		"dingo",
		[]uint64{1, 1, 1},
		[]string{"1", "1", "1"},
		4,
	)
	node.SlotCadence.LeadershipSource = "native_forge_decisions"
	node.SlotCadence.LeadershipStartsSource = "native_forge_attempts"
	node.SlotCadence.Slots[0].LeadershipWins = 2
	node.SlotCadence.Slots[2].LeadershipWins = 1
	node.SlotCadence.Slots[0].LeadershipStarts = 2
	node.SlotCadence.Slots[2].LeadershipStarts = 1
	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(t, projected, "/cdfLeads")
	require.True(t, field.Available)
	require.Equal(t, "count", field.Unit)
	cdf := ioProjectionMetricForTest(t, projected.Report, "/cdfLeads")
	require.EqualValues(t, 3, cdf.Size)
	require.Equal(t, "1", *cdf.Average.CDF.Average.Number)
	require.Equal(t, "1", cdf.Median)
	require.Equal(t, [2]string{"0", "2"}, cdf.Range)
	startsField := ioProjectionFieldForTest(t, projected, "/cdfStarts")
	require.True(t, startsField.Available)
	require.Equal(t, "count", startsField.Unit)
	startsCDF := ioProjectionMetricForTest(
		t, projected.Report, "/cdfStarts",
	)
	require.EqualValues(t, 3, startsCDF.Size)
	require.Equal(t, "1", *startsCDF.Average.CDF.Average.Number)
	require.Equal(t, "1", startsCDF.Median)
	require.Equal(t, [2]string{"0", "2"}, startsCDF.Range)
}

func ioProjectionGHCNode(name string) IOReportProjectionNode {
	node := ioProjectionTestNode(
		name,
		[]uint64{1, 1},
		[]string{"1", "1"},
		4,
	)
	node.SlotCadence.ResourceCDFs = append(
		node.SlotCadence.ResourceCDFs,
		ioProjectionTestResourceCDF("rCentiGC", "percent", "0", "10"),
		ioProjectionTestResourceCDF("rCentiMut", "percent", "50", "100"),
	)
	node.Transactions.AnalysedSlots = 2
	node.Transactions.SlotLengthNS = 1_000_000_000
	node.Transactions.SampledCPUPerCollected.AnalysedNanoseconds = 2_000_000_000
	for _, slot := range node.SlotCadence.Slots {
		node.Transactions.Slots = append(
			node.Transactions.Slots,
			IOTransactionProjectionSlot{
				ID: slot.ID, Slot: slot.Slot, Collected: 2,
			},
		)
	}
	return node
}

func TestProjectIOClusterAnalysisReportMapsReferenceGHCTickShares(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{ioProjectionGHCNode("reference")},
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfGcPerTx",
		"/cdfMutPerTx",
		"/mpResourceCDFs/CentiGC",
		"/mpResourceCDFs/CentiMut",
	} {
		require.True(t, ioProjectionFieldForTest(t, projected, path).Available)
	}
	gc := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/mpResourceCDFs/CentiGC",
	)
	require.EqualValues(t, 2, gc.Size)
	require.Equal(t, [2]string{"0", "10"}, gc.Range)
	mut := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/mpResourceCDFs/CentiMut",
	)
	require.Equal(t, [2]string{"50", "100"}, mut.Range)
	gcPerTx := ioProjectionMetricForTest(t, projected.Report, "/cdfGcPerTx")
	require.Equal(t, "25", *gcPerTx.Average.CDF.Average.Number)
	mutPerTx := ioProjectionMetricForTest(t, projected.Report, "/cdfMutPerTx")
	require.Equal(t, "375", *mutPerTx.Average.CDF.Average.Number)
}

func TestProjectIOClusterAnalysisReportKeepsGHCRuntimeDistinct(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	referenceNode := ioProjectionGHCNode("reference")
	dingo := ioProjectionTestNode(
		"dingo", []uint64{1}, []string{"1"}, 4,
	)
	dingo.Transactions = nil
	for _, field := range []string{"rCentiGC", "rCentiMut"} {
		dingo.SlotCadence.ResourceCDFs = append(
			dingo.SlotCadence.ResourceCDFs,
			IOResourceCDF{
				Field: field, Unit: "percent",
				Samples: []ResourceDistributionSample{{
					Membership:  "inside",
					Unavailable: "Dingo Go runtime diagnostics retain native semantics",
				}},
			},
		)
	}
	for _, nodes := range [][]IOReportProjectionNode{
		{dingo},
		{referenceNode, dingo},
	} {
		projected, err := ProjectIOClusterAnalysisReport(reference, nodes)
		require.NoError(t, err)
		for _, path := range []string{
			"/cdfGcPerTx",
			"/cdfMutPerTx",
			"/mpResourceCDFs/CentiGC",
			"/mpResourceCDFs/CentiMut",
		} {
			field := ioProjectionFieldForTest(t, projected, path)
			require.False(t, field.Available)
			require.Contains(t, field.Unavailable, "Go runtime")
		}
	}
}

func TestProjectIOClusterAnalysisReportRejectsUnqualifiedGHCProjection(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	missing := ioProjectionGHCNode("missing")
	missing.SlotCadence.ResourceCDFs = slices.DeleteFunc(
		missing.SlotCadence.ResourceCDFs,
		func(cdf IOResourceCDF) bool { return cdf.Field == "rCentiGC" },
	)
	ambiguous := ioProjectionGHCNode("ambiguous")
	for i := range ambiguous.SlotCadence.ResourceCDFs {
		cdf := &ambiguous.SlotCadence.ResourceCDFs[i]
		if cdf.Field == "rCentiGC" {
			cdf.Samples[0].Upper = new("1")
		}
	}
	zero := ioProjectionGHCNode("zero")
	zero.Transactions.Collected = 0
	for i := range zero.Transactions.Slots {
		zero.Transactions.Slots[i].Collected = 0
	}
	for _, tc := range []struct {
		node IOReportProjectionNode
		want string
	}{
		{missing, "not recorded"},
		{ambiguous, "do not identify one"},
		{zero, "zero IO collected"},
	} {
		projected, err := ProjectIOClusterAnalysisReport(
			reference,
			[]IOReportProjectionNode{tc.node},
		)
		require.NoError(t, err)
		field := ioProjectionFieldForTest(t, projected, "/cdfGcPerTx")
		require.False(t, field.Available)
		require.Contains(t, field.Unavailable, tc.want)
	}

	mismatched := ioProjectionGHCNode("mismatched")
	mismatched.Transactions.Slots[1].Slot++
	_, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{mismatched},
	)
	require.ErrorContains(t, err, "ambiguous accepted-slot correspondence")

	denominator := ioProjectionGHCNode("denominator")
	denominator.Transactions.Slots[1].Collected--
	_, err = ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{denominator},
	)
	require.ErrorContains(t, err, "denominator differs")
}

func TestProjectIOClusterAnalysisReportRejectsUnprovenLeadershipPopulation(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	missing := ioProjectionTestNode(
		"missing", []uint64{1}, []string{"1"}, 4,
	)
	ambiguous := ioProjectionTestNode(
		"ambiguous", []uint64{1}, []string{"1"}, 4,
	)
	ambiguous.SlotCadence.LeadershipSource = "native_forge_decisions"
	ambiguous.SlotCadence.LeadershipUnavailable = "forge population is ambiguous"
	empty := ioProjectionTestNode(
		"empty", []uint64{1}, []string{"1"}, 4,
	)
	empty.SlotCadence.LeadershipSource = "native_forge_decisions"
	empty.SlotCadence.Slots = nil
	for _, node := range []IOReportProjectionNode{missing, ambiguous, empty} {
		projected, err := ProjectIOClusterAnalysisReport(
			reference,
			[]IOReportProjectionNode{node},
		)
		require.NoError(t, err)
		field := ioProjectionFieldForTest(t, projected, "/cdfLeads")
		require.False(t, field.Available)
		require.NotEmpty(t, field.Unavailable)
	}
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

func ioProjectionMajorGCResourceValue(
	field, unit, value string,
) IOResourceValue {
	return IOResourceValue{
		Field: field, Unit: unit,
		Lower: new(value), Upper: new(value),
	}
}

func TestProjectIOClusterAnalysisReportSelectsSampledMajorGCLive(t *testing.T) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := IOReportProjectionNode{
		Name: "reference",
		SlotCadence: &IOSlotCadenceAnalysis{
			SourceRevision: experiment.IOProfileSourceRevision,
			SnapshotSource: "reference_closed_files",
			Slots: []IOSlotCadenceSlot{
				{
					ID: "slot-1", Slot: 1,
					IOSnapshotRelation: "outside",
					ResourceValues: []IOResourceValue{
						ioProjectionMajorGCResourceValue(
							"rGcsMajor", "collections", "0",
						),
						{
							Field: "rLive", Unit: "MiB",
							Unavailable: "latest Live gauge absent",
						},
					},
				},
				{
					ID: "slot-2", Slot: 2,
					IOSnapshotRelation:    "during",
					IOSnapshotCompletions: []uint64{9},
					ResourceValues: []IOResourceValue{
						ioProjectionMajorGCResourceValue(
							"rGcsMajor", "collections", "1",
						),
						ioProjectionMajorGCResourceValue(
							"rLive", "MiB", "3",
						),
					},
				},
				{
					ID: "slot-8", Slot: 8,
					IOSnapshotRelation: "outside",
					ResourceValues: []IOResourceValue{
						ioProjectionMajorGCResourceValue(
							"rGcsMajor", "collections", "2",
						),
						ioProjectionMajorGCResourceValue(
							"rLive", "MiB", "4",
						),
					},
				},
			},
		},
	}

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	during := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfLiveMajGcDuring",
	)
	require.EqualValues(t, 1, during.Size)
	require.Equal(t, [2]string{"3", "3"}, during.Range)
	outside := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfLiveMajGcOutside",
	)
	require.EqualValues(t, 1, outside.Size)
	require.Equal(t, [2]string{"4", "4"}, outside.Range)
}

func TestProjectIOClusterAnalysisReportKeepsMajorGCLiveUnavailable(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	node := IOReportProjectionNode{
		Name: "dingo",
		SlotCadence: &IOSlotCadenceAnalysis{
			SourceRevision:      experiment.IOProfileSourceRevision,
			SnapshotUnavailable: "Dingo snapshot boundary is distinct",
			Slots: []IOSlotCadenceSlot{{
				ID: "slot-1", Slot: 1,
			}},
			MajorGCLiveUnavailable: "pinned locli sampled GHC Live after major GC is unavailable for the Go runtime; Go runtime diagnostics remain separate",
		},
	}

	projected, err := ProjectIOClusterAnalysisReport(
		reference,
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfLiveMajGcDuring",
		"/cdfLiveMajGcOutside",
	} {
		field := ioProjectionFieldForTest(t, projected, path)
		require.False(t, field.Available)
		require.Contains(t, field.Unavailable, "Go runtime")
		require.Contains(t, field.Unavailable, "remain separate")
	}
}

func TestIOProjectionMajorGCLiveRejectsUnknownSamplePopulation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		slot IOSlotCadenceSlot
		want string
	}{
		{
			name: "missing major GC delta",
			slot: IOSlotCadenceSlot{
				ID: "slot-1", Slot: 1, IOSnapshotRelation: "outside",
				ResourceValues: []IOResourceValue{{
					Field: "rGcsMajor", Unit: "collections",
					Unavailable: "optional reference counter absent",
				}},
			},
			want: "optional reference counter absent",
		},
		{
			name: "ambiguous extended window",
			slot: IOSlotCadenceSlot{
				ID: "slot-2", Slot: 2,
				IOSnapshotRelation:    "boundary",
				IOSnapshotCompletions: []uint64{9},
				ResourceValues: []IOResourceValue{
					ioProjectionMajorGCResourceValue(
						"rGcsMajor", "collections", "1",
					),
					ioProjectionMajorGCResourceValue(
						"rLive", "MiB", "3",
					),
				},
			},
			want: "ambiguous extended snapshot-window boundary",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, reason, err := ioProjectionMajorGCLiveValues(
				&IOSlotCadenceAnalysis{
					SourceRevision: experiment.IOProfileSourceRevision,
					Slots:          []IOSlotCadenceSlot{test.slot},
				},
				true,
			)
			require.NoError(t, err)
			require.Contains(t, reason, test.want)
		})
	}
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

func TestProjectIOClusterAnalysisReportAppliesHighCPUNonEmptyRule(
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
	require.EqualValues(t, 1, spanLengths.Average.CDF.Size)
	for _, path := range []string{
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
	} {
		cdf := ioProjectionMetricForTest(t, projected.Report, path)
		require.EqualValues(t, 1, cdf.Average.CDF.Size, path)
	}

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
	require.True(t, field.Available)
	require.Empty(t, field.Unavailable)
	emptyCDF := ioProjectionMetricForTest(
		t,
		emptyOnly.Report,
		"/cdfSpanLensCpu",
	)
	require.Zero(t, emptyCDF.Size)
	require.Equal(t, "0", emptyCDF.Median)
	require.Equal(t, [2]string{"0", "0"}, emptyCDF.Range)
	require.EqualValues(t, 1, emptyCDF.Average.CDF.Size)
	for _, path := range []string{
		"/cdfSpanLensCpu",
		"/cdfSpanLensCpuEpoch",
		"/cdfSpanLensCpuOther",
		"/cdfSpanLensCpuSnap",
	} {
		cdf := ioProjectionMetricForTest(t, emptyOnly.Report, path)
		require.Zero(t, cdf.Size, path)
		require.EqualValues(t, 1, cdf.Average.CDF.Size, path)
	}
}

func TestEmptyHighCPUProjectionMatchesPinnedLocliFixture(t *testing.T) {
	t.Parallel()
	// The exact cdfSpanLensCpu boundary uses pinned locli's nonEmptyCDFs
	// result: one empty sentinel when every host population is empty. The
	// digest protects the fixture independently from Dingo's projection.
	require.Equal(
		t,
		"a50e4069858cdd53c5dee0d56e3c443943c0390d",
		experiment.IOProfileSourceRevision,
	)
	raw, err := os.ReadFile(
		"testdata/locli-clusterperf-empty-high-cpu.json",
	)
	require.NoError(t, err)
	require.Equal(
		t,
		"46438464014f8696ccde4dc20194c59ad0d2f620f6ea8579ae7f220b3f332c5e",
		fmt.Sprintf("%x", sha256.Sum256(raw)),
	)
	reference, err := DecodeIOAnalysisReport(raw)
	require.NoError(t, err)
	require.Len(t, reference.Metrics, 1)
	require.Equal(t, "/cdfSpanLensCpu", reference.Metrics[0].Path)

	spec, ok := ioProjectionSpecByPath("/cdfSpanLensCpu")
	require.True(t, ok)
	nodes := make([]IOReportProjectionNode, 6)
	for index := range nodes {
		nodes[index] = IOReportProjectionNode{
			Name: fmt.Sprintf("node-%d", index),
			HighCPU: &IOHighCPUSpanAnalysis{
				SourceRevision:    experiment.IOProfileSourceRevision,
				ThresholdCentiCPU: ioHighCPUThresholdCentiCPU,
			},
		}
	}
	projectedCDF, unavailable, err := ioProjectionMetric(
		spec,
		reference.Metrics[0].CDF,
		nodes,
	)
	require.NoError(t, err)
	require.Empty(t, unavailable)
	comparison := CompareIOAnalysisReports(
		reference,
		IOAnalysisReport{
			SourceRevision: experiment.IOProfileSourceRevision,
			Metrics: []IOReportMetric{{
				Path: "/cdfSpanLensCpu",
				CDF:  projectedCDF,
			}},
		},
	)
	require.Truef(t, comparison.Compatible, "%+v", comparison.Differences)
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
	for _, path := range []string{
		"/cdfHostSlots",
		"/mpDomainCDFSlots/ddRaw/0",
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			reference := ioProjectionTestReference(t)
			reference.Metrics = slices.DeleteFunc(
				reference.Metrics,
				func(metric IOReportMetric) bool {
					return metric.Path == path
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
				"reference IO report is missing required metric "+path,
			)
		})
	}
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
