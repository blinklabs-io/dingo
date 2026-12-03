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
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// IOReportProjectionSpec binds one pinned locli ClusterPerf JSON path to the
// Dingo evidence population and unit that could supply it. Supported means the
// bridge has an exact population conversion; availability is decided per run.
type IOReportProjectionSpec struct {
	Path      string `json:"path"`
	Source    string `json:"source"`
	Unit      string `json:"unit"`
	Supported bool   `json:"supported"`
}

// IOReportProjectionNode groups the IO-compatible projections for one measured
// node. Name is the stable host identity used to make cross-host reduction
// deterministic.
type IOReportProjectionNode struct {
	Name         string                   `json:"name"`
	SlotCadence  *IOSlotCadenceAnalysis   `json:"slot_cadence"`
	Transactions *IOTransactionProjection `json:"transactions"`
	HighCPU      *IOHighCPUSpanAnalysis   `json:"high_cpu_spans"`
}

// IOReportProjectionField records whether one required reference path was
// projected. Unavailable is always nonempty when Available is false.
type IOReportProjectionField struct {
	Path        string `json:"path"`
	Source      string `json:"source"`
	Unit        string `json:"unit"`
	Available   bool   `json:"available"`
	Unavailable string `json:"unavailable"`
}

// IOProjectedAnalysisReport retains the strict locli-compatible metric subset
// and an availability record for every metric in the supplied reference
// report. Missing metrics therefore remain visible to differential comparison.
type IOProjectedAnalysisReport struct {
	SourceRevision string                    `json:"source_revision"`
	Report         IOAnalysisReport          `json:"report"`
	Fields         []IOReportProjectionField `json:"fields"`
}

type ioReportProjectionKind uint8

const (
	ioReportProjectionWord ioReportProjectionKind = iota
	ioReportProjectionDouble
	ioReportProjectionSignedDouble
)

type ioReportProjectionSource uint8

const (
	ioProjectionDomainStart ioReportProjectionSource = iota
	ioProjectionDomainEnd
	ioProjectionDomainWidth
	ioProjectionHostSlots
	ioProjectionDensity
	ioProjectionMempool
	ioProjectionTransactionsProcessed
	ioProjectionTransactionsAccepted
	ioProjectionTransactionsRejected
	ioProjectionTransactionsRejectRatio
	ioProjectionCPUPerTransaction
	ioProjectionGHCPerTransaction
	ioProjectionResource
	ioProjectionResourceCPU
	ioProjectionSnapshotDuration
	ioProjectionSnapshotCount
	ioProjectionLeadershipWins
	ioProjectionLeadershipStarts
	ioProjectionReferenceSlot
	ioProjectionMajorGCLiveDuring
	ioProjectionMajorGCLiveOutside
	ioProjectionHighCPUAll
	ioProjectionHighCPUEpoch
	ioProjectionHighCPUOther
	ioProjectionHighCPUSnapshot
)

type ioReportProjectionSpec struct {
	IOReportProjectionSpec
	kind          ioReportProjectionKind
	sourceKind    ioReportProjectionSource
	resourceField string
}

var ioClusterReportSpecs = []ioReportProjectionSpec{
	{
		IOReportProjectionSpec{
			"/cdfBlkCtx",
			"reference final StartLeadershipCheck-to-BlockContext slot interval",
			"seconds",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionReferenceSlot,
		"block_context",
	},
	{
		IOReportProjectionSpec{
			"/cdfBlockGap",
			"reference carried last-block gap per accepted slot",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionReferenceSlot,
		"block_gap",
	},
	{
		IOReportProjectionSpec{
			"/cdfCpuPerTx",
			"IO sampled CPU milliseconds per collected transaction",
			"ms/transaction",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionCPUPerTransaction,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfDensity",
			"same-publication selected-fragment density per accepted slot",
			"ratio",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionDensity,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfGcPerTx",
			"reference GHC GC CPU milliseconds per collected transaction",
			"ms/transaction",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionGHCPerTransaction,
		"rCentiGC",
	},
	{
		IOReportProjectionSpec{
			"/cdfHostSlots",
			"accepted IO slot count per node",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionHostSlots,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfLeading",
			"reference final ledger-view-to-leadership-decision slot interval",
			"seconds",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionReferenceSlot,
		"leading",
	},
	{
		IOReportProjectionSpec{
			"/cdfLeads",
			"winning forge decisions per accepted IO slot",
			"count",
			true,
		},
		ioReportProjectionWord,
		ioProjectionLeadershipWins,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfLgrState",
			"reference final BlockContext-to-LedgerState slot interval",
			"seconds",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionReferenceSlot,
		"ledger_state",
	},
	{
		IOReportProjectionSpec{
			"/cdfLgrView",
			"reference final LedgerState-to-LedgerView slot interval",
			"seconds",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionReferenceSlot,
		"ledger_view",
	},
	{
		IOReportProjectionSpec{
			"/cdfLiveMajGcDuring",
			"sampled reference Live MiB in major-GC slots during extended snapshot windows",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionMajorGCLiveDuring,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfLiveMajGcOutside",
			"sampled reference Live MiB in major-GC slots outside extended snapshot windows",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionMajorGCLiveOutside,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfMempoolTxs",
			"carried mempool transaction count per accepted slot",
			"transactions",
			true,
		},
		ioReportProjectionWord,
		ioProjectionMempool,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfMutPerTx",
			"reference GHC mutator CPU milliseconds per collected transaction",
			"ms/transaction",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionGHCPerTransaction,
		"rCentiMut",
	},
	{
		IOReportProjectionSpec{
			"/cdfSnapDuration",
			"reference snapshot completion duration",
			"seconds",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionSnapshotDuration,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfSnapTaken",
			"completed reference snapshots per node",
			"count",
			true,
		},
		ioReportProjectionWord,
		ioProjectionSnapshotCount,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfSpanLensCpu",
			"high-CPU run length",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionHighCPUAll,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfSpanLensCpuEpoch",
			"epoch-attributed high-CPU run length",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionHighCPUEpoch,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfSpanLensCpuOther",
			"other high-CPU run length",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionHighCPUOther,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfSpanLensCpuSnap",
			"snapshot-attributed high-CPU run length",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionHighCPUSnapshot,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfStarted",
			"reference final leadership-loop start lateness from the scheduled slot boundary",
			"seconds",
			true,
		},
		ioReportProjectionSignedDouble,
		ioProjectionReferenceSlot,
		"started",
	},
	{
		IOReportProjectionSpec{
			"/cdfStarts",
			"leadership-loop starts per accepted slot",
			"count",
			true,
		},
		ioReportProjectionWord,
		ioProjectionLeadershipStarts,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfTxsAccepted",
			"accepted transaction total per node",
			"transactions",
			true,
		},
		ioReportProjectionWord,
		ioProjectionTransactionsAccepted,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfTxsProcessed",
			"collected transaction total per node",
			"transactions",
			true,
		},
		ioReportProjectionWord,
		ioProjectionTransactionsProcessed,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfTxsRejectRatio",
			"projected rejected-to-collected ratio per node",
			"ratio",
			true,
		},
		ioReportProjectionDouble,
		ioProjectionTransactionsRejectRatio,
		"",
	},
	{
		IOReportProjectionSpec{
			"/cdfTxsRejected",
			"projected rejected transaction total per node",
			"transactions",
			true,
		},
		ioReportProjectionWord,
		ioProjectionTransactionsRejected,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddFiltered/0",
			"accepted per-host slot-domain start",
			"absolute slot",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainStart,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddFiltered/1",
			"accepted per-host slot-domain end",
			"absolute slot",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainEnd,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddFilteredCount",
			"accepted per-host slot-domain last-minus-first width",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainWidth,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddRaw/0",
			"accepted per-host slot-domain start",
			"absolute slot",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainStart,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddRaw/1",
			"accepted per-host slot-domain end",
			"absolute slot",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainEnd,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpDomainCDFSlots/ddRawCount",
			"accepted per-host slot-domain last-minus-first width",
			"slots",
			true,
		},
		ioReportProjectionWord,
		ioProjectionDomainWidth,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/Alloc",
			"accepted-slot rAlloc accumulator",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rAlloc",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/CentiBlkIO",
			"accepted-slot rCentiBlkIO accumulator",
			"percent",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rCentiBlkIO",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/CentiCpu",
			"accepted-slot rCentiCpu accumulator",
			"percent",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResourceCPU,
		"",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/CentiGC",
			"accepted-slot reference rCentiGC tick-share accumulator",
			"percent",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rCentiGC",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/CentiMut",
			"accepted-slot reference rCentiMut tick-share accumulator",
			"percent",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rCentiMut",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/FsRd",
			"accepted-slot rFsRd accumulator",
			"KiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rFsRd",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/FsWr",
			"accepted-slot rFsWr accumulator",
			"KiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rFsWr",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/GcsMajor",
			"accepted-slot rGcsMajor accumulator",
			"collections",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rGcsMajor",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/GcsMinor",
			"accepted-slot rGcsMinor accumulator",
			"collections",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rGcsMinor",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/Heap",
			"accepted-slot rHeap accumulator",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rHeap",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/Live",
			"accepted-slot rLive accumulator",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rLive",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/NetRd",
			"accepted-slot rNetRd accumulator",
			"KiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rNetRd",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/NetWr",
			"accepted-slot rNetWr accumulator",
			"KiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rNetWr",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/RSS",
			"accepted-slot rRSS accumulator",
			"MiB",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rRSS",
	},
	{
		IOReportProjectionSpec{
			"/mpResourceCDFs/Threads",
			"accepted-slot rThreads accumulator",
			"threads",
			true,
		},
		ioReportProjectionWord,
		ioProjectionResource,
		"rThreads",
	},
}

// IOClusterReportManifest returns the pinned locli ClusterPerf CDF path
// contract. The returned slice is independent of the package manifest.
func IOClusterReportManifest() []IOReportProjectionSpec {
	result := make([]IOReportProjectionSpec, 0, len(ioClusterReportSpecs))
	for _, spec := range ioClusterReportSpecs {
		result = append(result, spec.IOReportProjectionSpec)
	}
	return result
}

func ioProjectionSpecByPath(path string) (ioReportProjectionSpec, bool) {
	index, found := slices.BinarySearchFunc(
		ioClusterReportSpecs,
		path,
		func(spec ioReportProjectionSpec, path string) int {
			return strings.Compare(spec.Path, path)
		},
	)
	if !found {
		return ioReportProjectionSpec{}, false
	}
	return ioClusterReportSpecs[index], true
}

func ioProjectionRational(text string) (*big.Rat, error) {
	value, err := ioProjectionSignedRational(text)
	if err != nil || value.Sign() < 0 {
		return nil, errors.New("IO report projection has an invalid rational")
	}
	return value, nil
}

func ioProjectionSignedRational(text string) (*big.Rat, error) {
	value, ok := new(big.Rat).SetString(text)
	if !ok || value.RatString() != text {
		return nil, errors.New("IO report projection has an invalid rational")
	}
	return value, nil
}

func ioProjectionFloat(value float64) (string, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return "", errors.New(
			"IO report projection has a nonfinite or negative value",
		)
	}
	encoded := strconv.FormatFloat(value, 'g', -1, 64)
	normalized, _, err := parseIOReportNumber(json.RawMessage(encoded))
	return normalized, err
}

func ioProjectionFloatForKind(
	value float64,
	kind ioReportProjectionKind,
) (string, error) {
	if kind != ioReportProjectionSignedDouble || value >= 0 {
		return ioProjectionFloat(value)
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "", errors.New(
			"IO report projection has a nonfinite value",
		)
	}
	encoded := strconv.FormatFloat(value, 'g', -1, 64)
	normalized, _, err := parseIOReportNumber(json.RawMessage(encoded))
	return normalized, err
}

func ioProjectionRenderedValue(
	value *big.Rat,
	kind ioReportProjectionKind,
) (string, error) {
	if value == nil || value.Sign() < 0 &&
		kind != ioReportProjectionSignedDouble {
		return "", errors.New(
			"IO report projection has a missing or negative value",
		)
	}
	if kind == ioReportProjectionWord {
		if !value.IsInt() || !value.Num().IsUint64() {
			return "", errors.New("IO report word value is not a uint64")
		}
		return value.RatString(), nil
	}
	float, _ := value.Float64()
	return ioProjectionFloatForKind(float, kind)
}

func ioProjectionKBNSum(
	values []*big.Rat,
	transform func(float64) float64,
) (float64, error) {
	if len(values) == 0 {
		return 0, errors.New("IO report CDF has an empty population")
	}
	sum := 0.0
	compensation := 0.0
	for _, value := range values {
		float, _ := value.Float64()
		if math.IsNaN(float) || math.IsInf(float, 0) {
			return 0, errors.New("IO report CDF value exceeds binary64")
		}
		float = transform(float)
		if math.IsNaN(float) || math.IsInf(float, 0) {
			return 0, errors.New("IO report CDF calculation is nonfinite")
		}
		next := sum + float
		if math.Abs(sum) >= math.Abs(float) {
			compensation += (sum - next) + float
		} else {
			compensation += (float - next) + sum
		}
		sum = next
	}
	result := sum + compensation
	if math.IsNaN(result) || math.IsInf(result, 0) {
		return 0, errors.New("IO report CDF calculation is nonfinite")
	}
	return result, nil
}

func ioProjectionMean(values []*big.Rat) (float64, error) {
	sum, err := ioProjectionKBNSum(values, func(value float64) float64 {
		return value
	})
	if err != nil {
		return 0, err
	}
	return sum / float64(len(values)), nil
}

func ioProjectionStddev(values []*big.Rat) (float64, error) {
	if len(values) < 2 {
		return 0, nil
	}
	mean, err := ioProjectionMean(values)
	if err != nil {
		return 0, err
	}
	squares, err := ioProjectionKBNSum(values, func(value float64) float64 {
		difference := value - mean
		return difference * difference
	})
	if err != nil {
		return 0, err
	}
	result := math.Sqrt(squares / float64(len(values)-1))
	if math.IsNaN(result) || math.IsInf(result, 0) {
		return 0, errors.New("IO report CDF standard deviation is nonfinite")
	}
	return result, nil
}

func ioProjectionCentileIndex(
	population int,
	centile string,
) (int, error) {
	fraction, err := ioProjectionRational(centile)
	if err != nil || fraction.Cmp(big.NewRat(1, 1)) > 0 {
		return 0, errors.New("IO report projection has an invalid centile")
	}
	value, _ := fraction.Float64()
	return min(int(math.Floor(float64(population)*value)), population-1), nil
}

func ioProjectionCDF(
	values []*big.Rat,
	kind ioReportProjectionKind,
	centiles []string,
) (IOReportCDF, error) {
	if len(centiles) == 0 {
		return IOReportCDF{}, errors.New(
			"IO report CDF lacks centiles",
		)
	}
	if len(values) == 0 {
		zero, err := ioProjectionRenderedValue(
			new(big.Rat),
			kind,
		)
		if err != nil {
			return IOReportCDF{}, err
		}
		result := IOReportCDF{
			Average: IOReportValue{Number: &zero},
			Median:  zero,
			Stddev:  "0",
			Range:   [2]string{zero, zero},
		}
		previous := new(big.Rat).SetInt64(-1)
		for _, centile := range centiles {
			fraction, err := ioProjectionRational(centile)
			if err != nil || fraction.Cmp(previous) <= 0 ||
				fraction.Cmp(big.NewRat(1, 1)) > 0 {
				return IOReportCDF{}, errors.New(
					"IO report projection centiles are not strictly ordered",
				)
			}
			value := zero
			result.Samples = append(result.Samples, IOReportSample{
				Centile: centile,
				Value:   IOReportValue{Number: &value},
			})
			previous = fraction
		}
		return result, nil
	}
	ordered := make([]*big.Rat, len(values))
	for i, value := range values {
		if value == nil {
			return IOReportCDF{}, errors.New(
				"IO report CDF has a missing value",
			)
		}
		ordered[i] = new(big.Rat).Set(value)
	}
	slices.SortFunc(ordered, func(a, b *big.Rat) int { return a.Cmp(b) })
	mean, err := ioProjectionMean(ordered)
	if err != nil {
		return IOReportCDF{}, err
	}
	average, err := ioProjectionFloatForKind(mean, kind)
	if err != nil {
		return IOReportCDF{}, err
	}
	stddev, err := ioProjectionStddev(ordered)
	if err != nil {
		return IOReportCDF{}, err
	}
	standardDeviation, err := ioProjectionFloat(stddev)
	if err != nil {
		return IOReportCDF{}, err
	}
	median, err := ioProjectionRenderedValue(
		ordered[len(ordered)/2],
		kind,
	)
	if err != nil {
		return IOReportCDF{}, err
	}
	minimum, err := ioProjectionRenderedValue(ordered[0], kind)
	if err != nil {
		return IOReportCDF{}, err
	}
	maximum, err := ioProjectionRenderedValue(ordered[len(ordered)-1], kind)
	if err != nil {
		return IOReportCDF{}, err
	}
	result := IOReportCDF{
		Size:    uint64(len(values)),
		Average: IOReportValue{Number: &average},
		Median:  median,
		Stddev:  standardDeviation,
		Range:   [2]string{minimum, maximum},
	}
	previous := new(big.Rat).SetInt64(-1)
	for _, centile := range centiles {
		fraction, err := ioProjectionRational(centile)
		if err != nil || fraction.Cmp(previous) <= 0 ||
			fraction.Cmp(big.NewRat(1, 1)) > 0 {
			return IOReportCDF{}, errors.New(
				"IO report projection centiles are not strictly ordered",
			)
		}
		index, err := ioProjectionCentileIndex(len(ordered), centile)
		if err != nil {
			return IOReportCDF{}, err
		}
		rendered, err := ioProjectionRenderedValue(ordered[index], kind)
		if err != nil {
			return IOReportCDF{}, err
		}
		result.Samples = append(result.Samples, IOReportSample{
			Centile: centile,
			Value:   IOReportValue{Number: &rendered},
		})
		previous = fraction
	}
	return result, nil
}

func ioProjectionSampleCentiles(cdf IOReportCDF) ([]string, error) {
	result := make([]string, 0, len(cdf.Samples))
	for _, sample := range cdf.Samples {
		if _, err := ioProjectionRational(sample.Centile); err != nil {
			return nil, err
		}
		result = append(result, sample.Centile)
	}
	if len(result) == 0 {
		return nil, errors.New("reference IO report CDF has no sample centiles")
	}
	return result, nil
}

func ioProjectionEquicentiles(population int) ([]string, error) {
	step := 1 / float64(population)
	result := make([]string, 0, population)
	for i := range population {
		centile, err := ioProjectionFloat(step * (float64(i) + 0.5))
		if err != nil {
			return nil, err
		}
		result = append(result, centile)
	}
	return result, nil
}

func ioProjectionCDFValue(
	value string,
	kind ioReportProjectionKind,
) (*big.Rat, error) {
	if kind == ioReportProjectionSignedDouble {
		return ioProjectionSignedRational(value)
	}
	return ioProjectionRational(value)
}

func ioProjectionCombineCDFs(
	inputs []IOReportCDF,
	kind ioReportProjectionKind,
	reference IOReportCDF,
) (IOReportCDF, error) {
	if len(inputs) == 0 {
		return IOReportCDF{}, errors.New(
			"IO report projection has no node CDFs",
		)
	}
	if reference.Average.Number != nil {
		if len(inputs) != 1 {
			return IOReportCDF{}, errors.New(
				"first-order IO report requires exactly one projected node",
			)
		}
		return inputs[0], nil
	}
	if reference.Average.CDF == nil || len(reference.Samples) == 0 ||
		reference.Samples[0].Value.CDF == nil {
		return IOReportCDF{}, errors.New(
			"reference IO report lacks a cross-host CDF shape",
		)
	}
	clusterCentiles, err := ioProjectionSampleCentiles(
		*reference.Samples[0].Value.CDF,
	)
	if err != nil {
		return IOReportCDF{}, err
	}
	averageCentiles, err := ioProjectionEquicentiles(len(inputs))
	if err != nil {
		return IOReportCDF{}, err
	}
	averages := make([]*big.Rat, 0, len(inputs))
	medians := make([]*big.Rat, 0, len(inputs))
	minimums := make([]*big.Rat, 0, len(inputs))
	maximums := make([]*big.Rat, 0, len(inputs))
	var size uint64
	allSingletons := true
	maximumStddev := new(big.Rat)
	for _, input := range inputs {
		if input.Average.Number == nil ||
			len(input.Samples) != len(reference.Samples) ||
			input.Size > math.MaxUint64-size {
			return IOReportCDF{}, errors.New(
				"node IO report CDF has an incompatible shape",
			)
		}
		size += input.Size
		allSingletons = allSingletons && input.Size == 1
		average, err := ioProjectionCDFValue(*input.Average.Number, kind)
		if err != nil {
			return IOReportCDF{}, err
		}
		median, err := ioProjectionCDFValue(input.Median, kind)
		if err != nil {
			return IOReportCDF{}, err
		}
		minimum, err := ioProjectionCDFValue(input.Range[0], kind)
		if err != nil {
			return IOReportCDF{}, err
		}
		maximum, err := ioProjectionCDFValue(input.Range[1], kind)
		if err != nil {
			return IOReportCDF{}, err
		}
		stddev, err := ioProjectionCDFValue(
			input.Stddev,
			ioReportProjectionDouble,
		)
		if err != nil {
			return IOReportCDF{}, err
		}
		if stddev.Cmp(maximumStddev) > 0 {
			maximumStddev = stddev
		}
		averages = append(averages, average)
		medians = append(medians, median)
		minimums = append(minimums, minimum)
		maximums = append(maximums, maximum)
	}
	averageKind := ioReportProjectionDouble
	if kind == ioReportProjectionSignedDouble {
		averageKind = ioReportProjectionSignedDouble
	}
	averageCDF, err := ioProjectionCDF(averages, averageKind, averageCentiles)
	if err != nil {
		return IOReportCDF{}, err
	}
	slices.SortFunc(medians, func(a, b *big.Rat) int { return a.Cmp(b) })
	slices.SortFunc(minimums, func(a, b *big.Rat) int { return a.Cmp(b) })
	slices.SortFunc(maximums, func(a, b *big.Rat) int { return a.Cmp(b) })
	median, err := ioProjectionRenderedValue(medians[len(medians)/2], kind)
	if err != nil {
		return IOReportCDF{}, err
	}
	minimum, err := ioProjectionRenderedValue(minimums[0], kind)
	if err != nil {
		return IOReportCDF{}, err
	}
	maximum, err := ioProjectionRenderedValue(
		maximums[len(maximums)-1],
		kind,
	)
	if err != nil {
		return IOReportCDF{}, err
	}
	standardDeviation := maximumStddev.RatString()
	if allSingletons {
		stddev, err := ioProjectionStddev(averages)
		if err != nil {
			return IOReportCDF{}, err
		}
		standardDeviation, err = ioProjectionFloat(stddev)
		if err != nil {
			return IOReportCDF{}, err
		}
	}
	result := IOReportCDF{
		Size:    size,
		Average: IOReportValue{CDF: &averageCDF},
		Median:  median,
		Stddev:  standardDeviation,
		Range:   [2]string{minimum, maximum},
	}
	for sampleIndex, referenceSample := range reference.Samples {
		values := make([]*big.Rat, 0, len(inputs))
		for _, input := range inputs {
			if input.Samples[sampleIndex].Centile != referenceSample.Centile ||
				input.Samples[sampleIndex].Value.Number == nil {
				return IOReportCDF{}, errors.New(
					"node IO report CDF centiles do not match the reference",
				)
			}
			value, err := ioProjectionCDFValue(
				*input.Samples[sampleIndex].Value.Number,
				kind,
			)
			if err != nil {
				return IOReportCDF{}, err
			}
			values = append(values, value)
		}
		cdf, err := ioProjectionCDF(values, kind, clusterCentiles)
		if err != nil {
			return IOReportCDF{}, err
		}
		result.Samples = append(result.Samples, IOReportSample{
			Centile: referenceSample.Centile,
			Value:   IOReportValue{CDF: &cdf},
		})
	}
	return result, nil
}

func ioProjectionPointValue(
	lower, upper *string,
	unavailable string,
) (*big.Rat, string, error) {
	if unavailable != "" {
		return nil, unavailable, nil
	}
	if lower == nil || upper == nil {
		return nil, "numeric bounds are unavailable", nil
	}
	if *lower != *upper {
		return nil, "numeric bounds do not identify one locli value", nil
	}
	value, err := ioProjectionRational(*lower)
	return value, "", err
}

func ioProjectionResourceValues(
	cadence *IOSlotCadenceAnalysis,
	spec ioReportProjectionSpec,
) ([]*big.Rat, string, error) {
	for _, cdf := range cadence.ResourceCDFs {
		if cdf.Field != spec.resourceField {
			continue
		}
		if cdf.Unit != spec.Unit {
			return nil, "", fmt.Errorf(
				"resource %s unit %q does not match %q",
				cdf.Field,
				cdf.Unit,
				spec.Unit,
			)
		}
		values := make([]*big.Rat, 0, len(cdf.Samples))
		for _, sample := range cdf.Samples {
			if sample.Membership != "inside" {
				return nil, "resource sample is not inside the accepted IO population", nil
			}
			value, reason, err := ioProjectionPointValue(
				sample.Lower,
				sample.Upper,
				sample.Unavailable,
			)
			if err != nil || reason != "" {
				return nil, reason, err
			}
			values = append(values, value)
		}
		if len(values) == 0 {
			return nil, "resource CDF has no accepted-slot samples", nil
		}
		return values, "", nil
	}
	return nil, "required accepted-slot resource CDF was not recorded", nil
}

func ioProjectionSlotResourcePoint(
	slot IOSlotCadenceSlot,
	field, unit string,
) (*big.Rat, string, error) {
	var selected *IOResourceValue
	for i := range slot.ResourceValues {
		value := &slot.ResourceValues[i]
		if value.Field != field {
			continue
		}
		if selected != nil {
			return nil, "", fmt.Errorf(
				"accepted slot %d repeats resource field %s",
				slot.Slot,
				field,
			)
		}
		selected = value
	}
	if selected == nil {
		return nil, fmt.Sprintf(
			"accepted slot %d lacks sampled %s",
			slot.Slot,
			field,
		), nil
	}
	if selected.Unit != unit {
		return nil, "", fmt.Errorf(
			"accepted slot %d resource %s unit %q does not match %q",
			slot.Slot,
			field,
			selected.Unit,
			unit,
		)
	}
	value, reason, err := ioProjectionPointValue(
		selected.Lower,
		selected.Upper,
		selected.Unavailable,
	)
	if reason != "" {
		reason = fmt.Sprintf(
			"accepted slot %d sampled %s is unavailable: %s",
			slot.Slot,
			field,
			reason,
		)
	}
	if err == nil && reason == "" &&
		(!value.IsInt() || !value.Num().IsUint64()) {
		return nil, "", fmt.Errorf(
			"accepted slot %d sampled %s is not a uint64",
			slot.Slot,
			field,
		)
	}
	return value, reason, err
}

func ioProjectionMajorGCLiveValues(
	cadence *IOSlotCadenceAnalysis,
	during bool,
) ([]*big.Rat, string, error) {
	if cadence.MajorGCLiveUnavailable != "" {
		return nil, cadence.MajorGCLiveUnavailable, nil
	}
	values := make([]*big.Rat, 0)
	for _, slot := range cadence.Slots {
		majorGCs, reason, err := ioProjectionSlotResourcePoint(
			slot,
			"rGcsMajor",
			"collections",
		)
		if err != nil || reason != "" {
			return nil, reason, err
		}
		if majorGCs.Sign() == 0 {
			continue
		}
		live, reason, err := ioProjectionSlotResourcePoint(
			slot,
			"rLive",
			"MiB",
		)
		if err != nil || reason != "" {
			return nil, reason, err
		}
		switch slot.IOSnapshotRelation {
		case "during":
			if len(slot.IOSnapshotCompletions) == 0 {
				return nil, "", errors.New(
					"IO snapshot relation lacks its completion",
				)
			}
			if during {
				values = append(values, live)
			}
		case "outside":
			if len(slot.IOSnapshotCompletions) != 0 {
				return nil, "", errors.New(
					"outside IO snapshot relation carries a completion",
				)
			}
			if !during {
				values = append(values, live)
			}
		case "boundary":
			return nil, fmt.Sprintf(
				"accepted slot %d has an ambiguous extended snapshot-window boundary",
				slot.Slot,
			), nil
		default:
			return nil, fmt.Sprintf(
				"accepted slot %d lacks an extended snapshot-window classification",
				slot.Slot,
			), nil
		}
	}
	return values, "", nil
}

func ioProjectionGHCPerTransactionValues(
	cadence *IOSlotCadenceAnalysis,
	transactions *IOTransactionProjection,
	spec ioReportProjectionSpec,
) ([]*big.Rat, string, error) {
	shareSpec := spec
	shareSpec.Unit = "percent"
	shares, reason, err := ioProjectionResourceValues(cadence, shareSpec)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	if transactions == nil {
		return nil,
			"reference IO transaction projection was not recorded; Go runtime diagnostics remain separate",
			nil
	}
	if transactions.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, "", errors.New(
			"IO transaction projection has an unsupported source revision",
		)
	}
	if transactions.AnalysedSlots != uint64(len(cadence.Slots)) ||
		len(transactions.Slots) != len(cadence.Slots) ||
		len(shares) != len(cadence.Slots) {
		return nil, "", errors.New(
			"GHC per-transaction projection has mismatched accepted-slot populations",
		)
	}
	for i, slot := range cadence.Slots {
		transactionSlot := transactions.Slots[i]
		if transactionSlot.ID != slot.ID || transactionSlot.Slot != slot.Slot {
			return nil, "", errors.New(
				"GHC per-transaction projection has ambiguous accepted-slot correspondence",
			)
		}
	}
	if transactions.SlotLengthNS == 0 {
		return nil, "", errors.New(
			"GHC per-transaction projection lacks a slot length",
		)
	}
	if transactions.AnalysedSlots >
		math.MaxUint64/transactions.SlotLengthNS ||
		transactions.SampledCPUPerCollected.AnalysedNanoseconds !=
			transactions.AnalysedSlots*transactions.SlotLengthNS {
		return nil, "", errors.New(
			"GHC per-transaction projection has an inconsistent analysed duration",
		)
	}
	collected := uint64(0)
	for _, slot := range transactions.Slots {
		if slot.Collected > math.MaxUint64-collected {
			return nil, "", errors.New(
				"GHC per-transaction collected population overflows uint64",
			)
		}
		collected += slot.Collected
	}
	if collected != transactions.Collected {
		return nil, "", errors.New(
			"GHC per-transaction denominator differs from its accepted-slot population",
		)
	}
	if transactions.Collected == 0 {
		return nil, "zero IO collected transaction denominator", nil
	}
	sum := new(big.Rat)
	for _, share := range shares {
		sum.Add(sum, share)
	}
	// locli computes meanShare / 100 * (slot count * slot length) *
	// 1000 / collected. Cancelling the identical slot-count factors keeps
	// the exact rational arithmetic while preserving that equation.
	result := new(big.Rat).Mul(
		sum,
		new(big.Rat).SetFrac(
			new(big.Int).SetUint64(transactions.SlotLengthNS),
			big.NewInt(100_000_000),
		),
	)
	result.Quo(
		result,
		new(big.Rat).SetUint64(transactions.Collected),
	)
	return []*big.Rat{result}, "", nil
}

func ioProjectionReferenceSlotValues(
	cadence *IOSlotCadenceAnalysis,
	spec ioReportProjectionSpec,
) ([]*big.Rat, string, error) {
	if cadence.ReferenceSlotUnavailable != "" {
		return nil, cadence.ReferenceSlotUnavailable, nil
	}
	if cadence.ReferenceSlotSource != "reference_slot_stats_timeline" {
		return nil, "reference slot-stat timeline was not recorded", nil
	}
	values := make([]*big.Rat, 0, len(cadence.Slots))
	for _, slot := range cadence.Slots {
		stats := slot.ReferenceSlotStats
		if stats == nil {
			return nil, fmt.Sprintf(
				"accepted slot %d lacks replayed reference slot stats",
				slot.Slot,
			), nil
		}
		var value *string
		var unavailable string
		switch spec.resourceField {
		case "started":
			value, unavailable = stats.StartedSeconds,
				stats.StartedUnavailable
		case "block_context":
			value, unavailable = stats.BlockContextSeconds,
				stats.BlockContextUnavailable
		case "ledger_state":
			value, unavailable = stats.LedgerStateSeconds,
				stats.LedgerStateUnavailable
		case "ledger_view":
			value, unavailable = stats.LedgerViewSeconds,
				stats.LedgerViewUnavailable
		case "leading":
			value, unavailable = stats.LeadingSeconds,
				stats.LeadingUnavailable
		case "block_gap":
			if stats.BlockGap == nil {
				return nil, fmt.Sprintf(
					"accepted slot %d lacks carried reference block-gap state",
					slot.Slot,
				), nil
			}
			values = append(
				values,
				new(big.Rat).SetUint64(*stats.BlockGap),
			)
			continue
		default:
			return nil, "", errors.New(
				"unknown reference slot-stat projection field",
			)
		}
		if unavailable != "" {
			return nil, fmt.Sprintf(
				"accepted slot %d: %s",
				slot.Slot,
				unavailable,
			), nil
		}
		if value == nil {
			continue
		}
		parsed, err := ioProjectionCDFValue(*value, spec.kind)
		if err != nil {
			return nil, "", err
		}
		values = append(values, parsed)
	}
	if len(values) == 0 {
		return nil, "reference slot-stat phase population is empty", nil
	}
	return values, "", nil
}

func ioProjectionNodeValues(
	node IOReportProjectionNode,
	spec ioReportProjectionSpec,
) ([]*big.Rat, string, error) {
	cadence := node.SlotCadence
	transactions := node.Transactions
	needsCadence := spec.sourceKind == ioProjectionDomainStart ||
		spec.sourceKind == ioProjectionDomainEnd ||
		spec.sourceKind == ioProjectionDomainWidth ||
		spec.sourceKind == ioProjectionHostSlots ||
		spec.sourceKind == ioProjectionDensity ||
		spec.sourceKind == ioProjectionMempool ||
		spec.sourceKind == ioProjectionResource ||
		spec.sourceKind == ioProjectionResourceCPU ||
		spec.sourceKind == ioProjectionGHCPerTransaction ||
		spec.sourceKind == ioProjectionSnapshotDuration ||
		spec.sourceKind == ioProjectionSnapshotCount ||
		spec.sourceKind == ioProjectionLeadershipWins ||
		spec.sourceKind == ioProjectionLeadershipStarts ||
		spec.sourceKind == ioProjectionReferenceSlot ||
		spec.sourceKind == ioProjectionMajorGCLiveDuring ||
		spec.sourceKind == ioProjectionMajorGCLiveOutside
	if needsCadence && cadence == nil {
		return nil, "IO slot-cadence analysis was not recorded", nil
	}
	if needsCadence {
		if cadence.SourceRevision != experiment.IOProfileSourceRevision {
			return nil, "", errors.New(
				"IO slot cadence has an unsupported source revision",
			)
		}
		if len(cadence.Slots) == 0 {
			return nil, "IO slot-cadence analysis has no accepted slots", nil
		}
	}
	needsTransactions := spec.sourceKind >= ioProjectionTransactionsProcessed &&
		spec.sourceKind <= ioProjectionCPUPerTransaction
	if needsTransactions && transactions == nil {
		return nil, "IO transaction projection was not recorded", nil
	}
	if needsTransactions &&
		transactions.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, "", errors.New(
			"IO transaction projection has an unsupported source revision",
		)
	}
	highCPU := node.HighCPU
	needsHighCPU := spec.sourceKind >= ioProjectionHighCPUAll &&
		spec.sourceKind <= ioProjectionHighCPUSnapshot
	if needsHighCPU && highCPU == nil {
		return nil, "IO high-CPU span analysis was not recorded", nil
	}
	if needsHighCPU {
		if highCPU.SourceRevision != experiment.IOProfileSourceRevision {
			return nil, "", errors.New(
				"IO high-CPU span analysis has an unsupported source revision",
			)
		}
		if highCPU.ThresholdCentiCPU != ioHighCPUThresholdCentiCPU {
			return nil, "", errors.New(
				"IO high-CPU span analysis has an unsupported threshold",
			)
		}
	}
	word := func(value uint64) []*big.Rat {
		return []*big.Rat{new(big.Rat).SetUint64(value)}
	}
	words := func(values []uint64) []*big.Rat {
		if len(values) == 0 {
			return nil
		}
		result := make([]*big.Rat, 0, len(values))
		for _, value := range values {
			result = append(result, new(big.Rat).SetUint64(value))
		}
		return result
	}
	switch spec.sourceKind {
	case ioProjectionDomainStart,
		ioProjectionDomainEnd,
		ioProjectionDomainWidth:
		previous := cadence.Slots[0].Slot
		for _, slot := range cadence.Slots[1:] {
			if slot.Slot <= previous {
				return nil, "", errors.New(
					"IO slot-domain slots are not strictly increasing",
				)
			}
			previous = slot.Slot
		}
		first := cadence.Slots[0].Slot
		last := cadence.Slots[len(cadence.Slots)-1].Slot
		if spec.sourceKind == ioProjectionDomainStart {
			return word(first), "", nil
		}
		if spec.sourceKind == ioProjectionDomainEnd {
			return word(last), "", nil
		}
		width := last - first
		if width > math.MaxInt64 {
			return nil, "", errors.New(
				"IO slot-domain width overflows pinned locli Int",
			)
		}
		return word(width), "", nil
	case ioProjectionHostSlots:
		return word(uint64(len(cadence.Slots))), "", nil
	case ioProjectionDensity:
		values := make([]*big.Rat, 0, len(cadence.Slots))
		for _, slot := range cadence.Slots {
			if slot.SelectedFragmentDensity == nil {
				reason := slot.LedgerDensityUnavailable
				if reason == "" {
					reason = "accepted slot lacks selected-fragment density"
				}
				return nil, reason, nil
			}
			text, err := ioProjectionFloat(slot.SelectedFragmentDensity.Value)
			if err != nil {
				return nil, "", err
			}
			value, err := ioProjectionRational(text)
			if err != nil {
				return nil, "", err
			}
			values = append(values, value)
		}
		return values, "", nil
	case ioProjectionMempool:
		values := make([]*big.Rat, 0, len(cadence.Slots))
		for _, slot := range cadence.Slots {
			if slot.MempoolTransactions == nil {
				reason := slot.MempoolUnavailable
				if reason == "" {
					reason = "accepted slot lacks a carried mempool count"
				}
				return nil, reason, nil
			}
			values = append(
				values,
				new(big.Rat).SetUint64(*slot.MempoolTransactions),
			)
		}
		return values, "", nil
	case ioProjectionTransactionsProcessed:
		return word(transactions.Collected), "", nil
	case ioProjectionTransactionsAccepted:
		return word(transactions.Accepted), "", nil
	case ioProjectionTransactionsRejected:
		if transactions.Rejected == nil {
			return nil, transactions.RejectionUnavailable, nil
		}
		return word(*transactions.Rejected), "", nil
	case ioProjectionTransactionsRejectRatio:
		if transactions.RejectionRatio == nil {
			return nil, transactions.RejectionUnavailable, nil
		}
		value, err := ioProjectionRational(transactions.RejectionRatio.Value)
		return []*big.Rat{value}, "", err
	case ioProjectionCPUPerTransaction:
		cpu := transactions.SampledCPUPerCollected
		returnValue, reason, err := ioProjectionPointValue(
			cpu.MillisecondsLower,
			cpu.MillisecondsUpper,
			cpu.Unavailable,
		)
		if err != nil || reason != "" {
			return nil, reason, err
		}
		return []*big.Rat{returnValue}, "", nil
	case ioProjectionGHCPerTransaction:
		return ioProjectionGHCPerTransactionValues(
			cadence,
			transactions,
			spec,
		)
	case ioProjectionResource:
		return ioProjectionResourceValues(cadence, spec)
	case ioProjectionResourceCPU:
		values := make([]*big.Rat, 0, len(cadence.Slots))
		for _, slot := range cadence.Slots {
			if slot.ResourceCPU == nil {
				reason := slot.ResourceUnavailable
				if reason == "" {
					reason = "accepted slot lacks a carried CPU share"
				}
				return nil, reason, nil
			}
			value, reason, err := ioProjectionPointValue(
				slot.ResourceCPU.LowerCores,
				slot.ResourceCPU.UpperCores,
				slot.ResourceCPU.Unavailable,
			)
			if err != nil || reason != "" {
				return nil, reason, err
			}
			value.Mul(value, big.NewRat(100, 1))
			values = append(values, value)
		}
		return values, "", nil
	case ioProjectionSnapshotDuration, ioProjectionSnapshotCount:
		if cadence.SnapshotUnavailable != "" {
			return nil, cadence.SnapshotUnavailable, nil
		}
		if cadence.SnapshotSource != "reference_closed_files" {
			return nil, "", errors.New(
				"IO snapshot cadence has an unsupported source",
			)
		}
		count := uint64(0)
		values := make([]*big.Rat, 0)
		for _, slot := range cadence.Slots {
			if slot.Snapshot == nil {
				continue
			}
			if slot.Snapshot.Count == 0 ||
				slot.Snapshot.SourceSequence == 0 ||
				len(slot.Snapshot.DurationSeconds) == 0 {
				return nil, "", errors.New(
					"IO snapshot cadence has an invalid completion",
				)
			}
			if math.MaxUint64-count < slot.Snapshot.Count {
				return nil, "", errors.New(
					"IO snapshot completion count overflows uint64",
				)
			}
			count += slot.Snapshot.Count
			_, duration, err := parseIOReportNumber(
				slot.Snapshot.DurationSeconds,
			)
			if err != nil || duration.Sign() < 0 {
				return nil, "", errors.New(
					"IO snapshot cadence has an invalid duration",
				)
			}
			values = append(values, duration)
		}
		if spec.sourceKind == ioProjectionSnapshotCount {
			return word(count), "", nil
		}
		return values, "", nil
	case ioProjectionLeadershipWins:
		if cadence.LeadershipUnavailable != "" {
			return nil, cadence.LeadershipUnavailable, nil
		}
		if cadence.LeadershipSource != "reference_forge_decisions" &&
			cadence.LeadershipSource != "native_forge_decisions" {
			return nil, "accepted-slot leadership source was not recorded", nil
		}
		values := make([]*big.Rat, 0, len(cadence.Slots))
		for _, slot := range cadence.Slots {
			values = append(
				values,
				new(big.Rat).SetUint64(slot.LeadershipWins),
			)
		}
		return values, "", nil
	case ioProjectionLeadershipStarts:
		if cadence.LeadershipStartsUnavailable != "" {
			return nil, cadence.LeadershipStartsUnavailable, nil
		}
		if cadence.LeadershipStartsSource != "reference_forge_attempts" &&
			cadence.LeadershipStartsSource != "native_forge_attempts" {
			return nil,
				"accepted-slot leadership-loop start source was not recorded",
				nil
		}
		values := make([]*big.Rat, 0, len(cadence.Slots))
		for _, slot := range cadence.Slots {
			values = append(
				values,
				new(big.Rat).SetUint64(slot.LeadershipStarts),
			)
		}
		return values, "", nil
	case ioProjectionReferenceSlot:
		return ioProjectionReferenceSlotValues(cadence, spec)
	case ioProjectionMajorGCLiveDuring:
		return ioProjectionMajorGCLiveValues(cadence, true)
	case ioProjectionMajorGCLiveOutside:
		return ioProjectionMajorGCLiveValues(cadence, false)
	case ioProjectionHighCPUAll:
		return words(highCPU.SpanSlotCounts), "", nil
	case ioProjectionHighCPUEpoch:
		return words(highCPU.EpochTransitionSlotCounts), "", nil
	case ioProjectionHighCPUOther:
		return words(highCPU.OtherSlotCounts), "", nil
	case ioProjectionHighCPUSnapshot:
		return words(highCPU.ExtendedSnapshotSlotCounts), "", nil
	default:
		return nil, "", errors.New("unknown IO report projection source")
	}
}

func ioProjectionMetric(
	spec ioReportProjectionSpec,
	reference IOReportCDF,
	nodes []IOReportProjectionNode,
) (IOReportCDF, string, error) {
	if !spec.Supported {
		return IOReportCDF{},
			"pinned locli population is not represented by existing Dingo evidence",
			nil
	}
	centiles, err := ioProjectionSampleCentiles(reference)
	if err != nil {
		return IOReportCDF{}, "", err
	}
	isDomain := spec.sourceKind >= ioProjectionDomainStart &&
		spec.sourceKind <= ioProjectionDomainWidth
	if isDomain && reference.Average.Number == nil {
		return IOReportCDF{}, "", errors.New(
			"pinned slot-domain reference metric is not a scalar CDF",
		)
	}
	inputs := make([]IOReportCDF, 0, len(nodes))
	domainValues := make([]*big.Rat, 0, len(nodes))
	for _, node := range nodes {
		values, reason, err := ioProjectionNodeValues(node, spec)
		if err != nil {
			return IOReportCDF{}, "", fmt.Errorf("node %s: %w", node.Name, err)
		}
		if reason != "" {
			return IOReportCDF{}, fmt.Sprintf(
				"node %s: %s",
				node.Name,
				reason,
			), nil
		}
		if isDomain {
			if len(values) != 1 {
				return IOReportCDF{}, "", fmt.Errorf(
					"node %s: IO slot-domain projection is not scalar",
					node.Name,
				)
			}
			domainValues = append(domainValues, values[0])
			continue
		}
		if len(values) == 0 &&
			(spec.sourceKind == ioProjectionSnapshotDuration ||
				spec.sourceKind == ioProjectionMajorGCLiveDuring ||
				spec.sourceKind == ioProjectionMajorGCLiveOutside) {
			continue
		}
		cdf, err := ioProjectionCDF(values, spec.kind, centiles)
		if err != nil {
			return IOReportCDF{}, "", fmt.Errorf("node %s: %w", node.Name, err)
		}
		inputs = append(inputs, cdf)
	}
	if isDomain {
		cdf, err := ioProjectionCDF(domainValues, spec.kind, centiles)
		return cdf, "", err
	}
	// Pinned locli's nonEmptyCDFs excludes empty hosts when any host has
	// samples, but retains one empty sentinel when the whole population is
	// empty so cdf2OfCDFs can preserve the metric's sampled shape.
	if spec.sourceKind >= ioProjectionHighCPUAll &&
		spec.sourceKind <= ioProjectionHighCPUSnapshot {
		nonEmpty := slices.DeleteFunc(
			slices.Clone(inputs),
			func(input IOReportCDF) bool { return input.Size == 0 },
		)
		if len(nonEmpty) == 0 && len(inputs) > 0 {
			inputs = inputs[:1]
		} else {
			inputs = nonEmpty
		}
	}
	if len(inputs) == 0 {
		if spec.sourceKind == ioProjectionSnapshotDuration {
			return IOReportCDF{}, "no measured node has an IO snapshot-duration population", nil
		}
		if spec.sourceKind == ioProjectionMajorGCLiveDuring ||
			spec.sourceKind == ioProjectionMajorGCLiveOutside {
			return IOReportCDF{}, "no measured node has the selected sampled major-GC Live population", nil
		}
		return IOReportCDF{}, "no measured node has an IO high-CPU span population", nil
	}
	combined, err := ioProjectionCombineCDFs(inputs, spec.kind, reference)
	return combined, "", err
}

func validateIOClusterReference(reference IOAnalysisReport) error {
	seen := make(map[string]bool, len(reference.Metrics))
	for _, metric := range reference.Metrics {
		if metric.Path == "" || seen[metric.Path] {
			return errors.New(
				"reference IO report has an empty or duplicate metric path",
			)
		}
		seen[metric.Path] = true
	}
	for _, spec := range ioClusterReportSpecs {
		if !seen[spec.Path] {
			return fmt.Errorf(
				"reference IO report is missing required metric %s",
				spec.Path,
			)
		}
	}
	return nil
}

// ProjectIOClusterAnalysisReport maps existing IO-compatible node evidence into
// the exact metric and nested-CDF shape of a decoded locli reference report.
// Reference values are never read as projected values; only path and centile
// shape are used. Every unprojected reference path receives a reason in Fields.
func ProjectIOClusterAnalysisReport(
	reference IOAnalysisReport,
	nodes []IOReportProjectionNode,
) (IOProjectedAnalysisReport, error) {
	result := IOProjectedAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
		Report: IOAnalysisReport{
			SourceRevision: experiment.IOProfileSourceRevision,
			Kind:           IOReportKindClusterPerformance,
		},
	}
	if reference.SourceRevision != experiment.IOProfileSourceRevision {
		return result, errors.New(
			"reference IO report has an unsupported source revision",
		)
	}
	if err := validateIOClusterReference(reference); err != nil {
		return result, err
	}
	if len(nodes) == 0 {
		return result, errors.New("IO report projection has no measured nodes")
	}
	nodes = slices.Clone(nodes)
	slices.SortFunc(nodes, func(a, b IOReportProjectionNode) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i, node := range nodes {
		if node.Name == "" || i > 0 && node.Name == nodes[i-1].Name {
			return result, errors.New(
				"IO report projection has an empty or duplicate node name",
			)
		}
	}
	for _, metric := range reference.Metrics {
		spec, known := ioProjectionSpecByPath(metric.Path)
		field := IOReportProjectionField{Path: metric.Path}
		if !known {
			field.Source = "unrecognized pinned report metric"
			field.Unavailable = "metric path is outside the pinned ClusterPerf manifest"
			result.Fields = append(result.Fields, field)
			continue
		}
		field.Source, field.Unit = spec.Source, spec.Unit
		cdf, unavailable, err := ioProjectionMetric(spec, metric.CDF, nodes)
		if err != nil {
			return result, fmt.Errorf("project %s: %w", metric.Path, err)
		}
		if unavailable != "" {
			field.Unavailable = unavailable
			result.Fields = append(result.Fields, field)
			continue
		}
		field.Available = true
		result.Fields = append(result.Fields, field)
		result.Report.Metrics = append(result.Report.Metrics, IOReportMetric{
			Path: metric.Path,
			CDF:  cdf,
		})
	}
	slices.SortFunc(result.Fields, func(a, b IOReportProjectionField) int {
		return strings.Compare(a.Path, b.Path)
	})
	slices.SortFunc(result.Report.Metrics, func(a, b IOReportMetric) int {
		return strings.Compare(a.Path, b.Path)
	})
	return result, nil
}

// CompareProjectedIOAnalysisReport compares a projection and retains its
// run-specific reason in place of a generic unavailable metric marker.
func CompareProjectedIOAnalysisReport(
	reference IOAnalysisReport,
	projected IOProjectedAnalysisReport,
) IOReportComparison {
	result := CompareIOAnalysisReports(reference, projected.Report)
	reasons := make(map[string]string, len(projected.Fields))
	for _, field := range projected.Fields {
		if !field.Available {
			reasons[field.Path] = field.Unavailable
		}
	}
	for i := range result.Differences {
		difference := &result.Differences[i]
		if difference.Field == "metric" &&
			difference.Projected == "unavailable" &&
			reasons[difference.Path] != "" {
			difference.Projected = reasons[difference.Path]
		}
	}
	return result
}
