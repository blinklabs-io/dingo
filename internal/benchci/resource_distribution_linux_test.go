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
	"math"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func resourceDistributionFixture() (NodeResources, MeasurementWindow, *HostClockModel, *HostWindow) {
	model := &HostClockModel{
		BootID:        "boot",
		TimeNamespace: "ns",
		FirstNS:       0,
		LastNS:        1000,
		OffsetLowerNS: 10000,
		OffsetUpperNS: 10000,
	}
	window := MeasurementWindow{StartNS: 100, EndNS: 900}
	host := &HostWindow{
		BootID:        "boot",
		TimeNamespace: "ns",
		Start:         HostMembership{EarliestNS: 100, LatestNS: 100},
		End:           HostMembership{EarliestNS: 900, LatestNS: 900},
	}
	node := NodeResources{
		Name: "node",
		Identity: experiment.ProcessIdentity{
			BootID:        "boot",
			TimeNamespace: "ns",
		},
	}
	return node, window, model, host
}

func findResourceGroup(
	t *testing.T,
	r *ResourceDistributionResult,
	metric string,
) *ResourceDistribution {
	t.Helper()
	for i := range r.Groups {
		if r.Groups[i].Metric == metric {
			return &r.Groups[i]
		}
	}
	t.Fatalf("missing %s", metric)
	return nil
}
func resourceWall(ns int64) time.Time { return time.Unix(0, 10000+ns).UTC() }

func TestResourceDistributionNativeWindowsAndExactValues(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	node.Snapshots = []NativeSnapshot{
		{
			Observation: experiment.NativeObservation{
				Source:   "native",
				Sequence: 1,
				StartUTC: resourceWall(300),
				EndUTC:   resourceWall(500),
			},
			Outcome:    "completed",
			Finalized:  true,
			DurationNS: 200,
			Point:      &SnapshotPoint{Hash: "h", Slot: 5, Number: 4},
		},
		{
			Observation: experiment.NativeObservation{
				Source:   "native",
				Sequence: 2,
				StartUTC: resourceWall(700),
				EndUTC:   resourceWall(710),
			},
			Outcome:    "failed",
			DurationNS: 10,
		},
		{
			Observation: experiment.NativeObservation{
				Source:   "native",
				Sequence: 3,
				StartUTC: resourceWall(720),
				EndUTC:   resourceWall(730),
			},
			Outcome:    "cancelled",
			DurationNS: 10,
		},
	}
	node.Intervals = []ResourceInterval{
		{
			Before: ResourceCounters{
				Sequence:   1,
				Read:       ReadBracket{StartNS: 200, EndNS: 200},
				CPUSeconds: 0.25,
			},
			After: ResourceCounters{
				Sequence:   2,
				Read:       ReadBracket{StartNS: 600, EndNS: 600},
				CPUSeconds: 0.75,
			},
			MinimumElapsedNS: 399,
			MaximumElapsedNS: 401,
			Location:         "inside",
			ReadBytes:        ByteRate{Delta: math.MaxUint64},
		},
	}
	node.Samples = []RecordedResourceSample{
		{
			JournalSequence: 1,
			Sample: experiment.ResourceSample{
				RSSBytes:  math.MaxUint64,
				OSThreads: 7,
			},
		},
		{
			JournalSequence: 2,
			Sample: experiment.ResourceSample{
				RSSBytes:  9,
				OSThreads: 8,
			},
		},
	}
	node.GoRuntime = []RecordedGoRuntime{
		{
			Sample: experiment.GoRuntimeSample{
				Sequence:    10,
				ReadStartNS: 350,
				ReadEndNS:   350,
			},
			Location: "inside",
			Diagnostics: GoRuntimeDiagnostics{
				Version:            "go1",
				HeapAllocatedBytes: 17,
			},
		},
		{
			Sample: experiment.GoRuntimeSample{
				Sequence:    11,
				ReadStartNS: 500,
				ReadEndNS:   500,
			},
			Location: "inside",
			Diagnostics: GoRuntimeDiagnostics{
				Version:            "go1",
				HeapAllocatedBytes: 19,
			},
		},
	}
	count := uint64(math.MaxUint64)
	node.LedgerViews = []NativeLedgerView{
		{
			Observation: experiment.NativeObservation{
				Source:   "native",
				Sequence: 4,
				StartUTC: resourceWall(600),
				EndUTC:   resourceWall(600),
			},
			NewTip: SnapshotPoint{
				Hash:   "tip",
				Slot:   30,
				Number: 20,
			},
			UTxOCount:          &count,
			CardinalitySource:  "same_state",
			SnapshotGeneration: 2,
			Density: &NativeLedgerDensity{
				Value:                 0.5,
				Source:                "selected_fragment",
				RequestedWindowBlocks: 20,
				Start: SnapshotPoint{
					Hash:   "start",
					Slot:   10,
					Number: 10,
				},
				End: SnapshotPoint{
					Hash:   "tip",
					Slot:   30,
					Number: 20,
				},
			},
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	if result.Snapshots.Attempts != 3 || result.Snapshots.CompletedLower != 1 ||
		result.Snapshots.CompletedUpper != 1 ||
		result.Snapshots.Failed != 1 ||
		result.Snapshots.Cancelled != 1 {
		t.Fatalf("snapshot outcomes: %+v", result.Snapshots)
	}
	if g := findResourceGroup(t, result, "native_snapshot_durable_duration"); len(
		g.Samples,
	) != 1 ||
		*g.Samples[0].Lower != "200" {
		t.Fatalf("durable: %+v", g)
	}
	g := findResourceGroup(t, result, "proc_rss_bytes")
	if g.Unit != "bytes" || *g.Samples[0].Lower != "18446744073709551615" {
		t.Fatalf("RSS precision: %+v", g)
	}
	rate := findResourceGroup(t, result, "proc_read_bytes_per_second")
	if *rate.Samples[0].Lower != "18446744073709551615000000000/401" ||
		*rate.Samples[0].Upper != "6148914691236517205000000000/133" {
		t.Fatalf("rate not exact: %+v", rate)
	}
	during := findResourceGroup(
		t,
		result,
		"go_heap_allocated_bytes.snapshot_during",
	)
	outside := findResourceGroup(
		t,
		result,
		"go_heap_allocated_bytes.snapshot_outside",
	)
	if during.Samples[0].Membership != "inside" ||
		during.Samples[1].Membership != "excluded" ||
		outside.Samples[1].Membership != "inside" {
		t.Fatalf("half-open snapshot boundary: %+v %+v", during, outside)
	}
	ledger := findResourceGroup(t, result, "ledger_utxo_entries")
	density := findResourceGroup(t, result, "ledger_selected_fragment_density")
	if *ledger.Samples[0].Lower != "18446744073709551615" ||
		ledger.Samples[0].Point.Hash != density.Samples[0].Point.Hash ||
		density.Samples[0].Context["density_start_number"] != "10" ||
		density.Samples[0].Context["snapshot_generation"] != "2" {
		t.Fatal("lost same-state provenance")
	}
	*during.Samples[0].Lower = "0"
	if *findResourceGroup(t, result, "go_heap_allocated_bytes").Samples[0].Lower != "17" {
		t.Fatal("projected bounds alias")
	}
	node.LedgerViews[0].NewTip.Hash = "mutated"
	if ledger.Samples[0].Point.Hash != "tip" {
		t.Fatal("point aliases source")
	}
}

func TestResourceDistributionMissingSamplerAndRuntimePopulations(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	node.MempoolSamples = []MonitoredMempool{
		{
			Sample: experiment.MempoolSample{
				Sequence:       5,
				AcquireStartNS: 200,
				AcquireEndNS:   210,
				Count:          2,
				SizeBytes:      9,
				CapacityBytes:  30,
			},
			Location:        "inside",
			CommonCBORBytes: 17,
		},
	}
	node.UnavailableSamplerReads = []UnavailableSamplerRead{
		{
			Source:     "node",
			Generation: 1,
			Sequence:   6,
			Sampler:    "mempool",
			ActionID:   "restart",
			Reason:     "endpoint absent",
			Read:       ReadBracket{StartNS: 300, EndNS: 310},
			Location:   "inside",
		},
		{
			Source:     "node",
			Generation: 1,
			Sequence:   7,
			Sampler:    "go_runtime",
			ActionID:   "restart",
			Reason:     "endpoint absent",
			Read:       ReadBracket{StartNS: 300, EndNS: 310},
			Location:   "inside",
		},
	}
	live := uint64(math.MaxUint64)
	event := GHCEvent{Sequence: 31}
	node.GHCCollections = &GHCCollections{
		Collections: []GHCCollection{
			{Major: false, Statistics: GHCEvent{Sequence: 30}},
			{
				Major:      true,
				Statistics: GHCEvent{Sequence: 31},
				LiveEvent:  &event,
				LiveBytes:  &live,
			},
			{Major: true, Statistics: GHCEvent{Sequence: 32}},
		},
	}
	node.GHCHostSnapshotLiveData = []GHCHostSnapshotLiveData{
		{
			Collection:            1,
			SnapshotRelation:      "outside",
			IOSnapshotRelation:    "during",
			IOSnapshotCompletions: []uint64{11},
			Timing: GHCCollectionHostTiming{
				Live: &HostMembership{
					EarliestNS: 400,
					LatestNS:   400,
					Location:   "inside",
				},
			},
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	common := findResourceGroup(
		t,
		result,
		"monitored_mempool_common_cbor_bytes",
	)
	native := findResourceGroup(
		t,
		result,
		"monitored_mempool_native_size_bytes",
	)
	if len(common.Samples) != 2 || *common.Samples[0].Lower != "17" ||
		*native.Samples[0].Lower != "9" ||
		common.Quantiles[len(common.Quantiles)-1].MaximumPopulation != 2 ||
		common.Quantiles[len(common.Quantiles)-1].Upper != nil {
		t.Fatalf("missing/CBOR occupancy: %+v", common)
	}
	goHeap := findResourceGroup(t, result, "go_heap_allocated_bytes")
	if len(goHeap.Samples) != 1 || goHeap.Samples[0].Lower != nil ||
		goHeap.Samples[0].Unavailable != "endpoint absent" {
		t.Fatal("invented Go heap")
	}
	ghc := findResourceGroup(t, result, "ghc_live_after_major_gc_bytes")
	if len(ghc.Samples) != 2 ||
		*ghc.Samples[0].Lower != "18446744073709551615" ||
		ghc.Samples[1].Lower != nil ||
		ghc.Samples[0].SnapshotRelation != "outside" ||
		ghc.Samples[0].IOSnapshotRelation != "during" ||
		len(ghc.Samples[0].IOSnapshotCompletions) != 1 {
		t.Fatal("major GC population was conflated with gauges or minors")
	}
	node.UnavailableSamplerReads[0].Generation = 2
	if _, err = ReduceResourceDistributions(node, 1, window, model, host); err == nil {
		t.Fatal("accepted stale outage generation")
	}
}

func TestResourceDistributionReferenceCompletionSemantics(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	node.ReferenceSnapshots = []ReferenceSnapshot{
		{
			Observation: ReferenceObservation{
				Source:     "node",
				Generation: 1,
				Sequence:   1,
				UTC:        resourceWall(200),
			},
			Point: &ReferencePoint{Hash: "p", Slot: 2},
		},
		{
			Observation: ReferenceObservation{
				Source:     "node",
				Generation: 1,
				Sequence:   2,
				UTC:        resourceWall(400),
			},
			Point:           &ReferencePoint{Hash: "p", Slot: 2},
			Completed:       true,
			DurationLowerNS: 190,
			DurationUpperNS: 200,
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	if result.Snapshots.StartingMarkers != 1 ||
		result.Snapshots.CompletedLower != 1 ||
		result.SnapshotAttempts[1].Durable ||
		result.SnapshotAttempts[1].Point.Number != nil {
		t.Fatalf("fabricated reference durability/block number: %+v", result)
	}
	g := findResourceGroup(
		t,
		result,
		"reference_snapshot_closed_files_duration",
	)
	if *g.Samples[0].Lower != "190" || *g.Samples[0].Upper != "200" {
		t.Fatal("lost duration uncertainty")
	}
	for _, g := range result.Groups {
		if g.Metric == "native_snapshot_attempt_duration" ||
			g.Metric == "native_snapshot_durable_duration" {
			t.Fatal("reference was relabeled as native durable work")
		}
	}
}

func TestResourceDistributionReferenceStartsAlternateWithoutGuessingPoints(
	t *testing.T,
) {
	node, window, model, host := resourceDistributionFixture()
	start := ReferenceSnapshot{
		Observation: ReferenceObservation{
			Source:     "node",
			Generation: 1,
			Sequence:   1,
			UTC:        resourceWall(200),
		},
		Point: &ReferencePoint{Hash: "p", Slot: 2},
	}
	completed := ReferenceSnapshot{
		Observation: ReferenceObservation{
			Source:     "node",
			Generation: 1,
			Sequence:   2,
			UTC:        resourceWall(400),
		},
		Point:           &ReferencePoint{Hash: "p", Slot: 2},
		Completed:       true,
		DurationLowerNS: 190,
		DurationUpperNS: 200,
	}
	for _, kind := range []string{"duplicate_start", "wrong_point", "extra_completion", "backward_completion", "reused_sequence"} {
		t.Run(kind, func(t *testing.T) {
			node.ReferenceSnapshots = []ReferenceSnapshot{start, completed}
			switch kind {
			case "duplicate_start":
				extra := start
				extra.Observation.Sequence = 2
				node.ReferenceSnapshots = []ReferenceSnapshot{start, extra}
				last := completed
				last.Observation.Sequence = 3
				node.ReferenceSnapshots = append(node.ReferenceSnapshots, last)
			case "wrong_point":
				wrong := *completed.Point
				wrong.Hash = "other"
				node.ReferenceSnapshots[1].Point = &wrong
			case "extra_completion":
				extra := completed
				extra.Observation.Sequence = 3
				node.ReferenceSnapshots = append(node.ReferenceSnapshots, extra)
			case "backward_completion":
				node.ReferenceSnapshots[1].Observation.UTC = resourceWall(150)
			case "reused_sequence":
				node.ReferenceSnapshots[1].Observation.Sequence = 1
			}
			if _, err := ReduceResourceDistributions(node, 1, window, model, host); err == nil {
				t.Fatal("accepted invalid snapshot alternation")
			}
		})
	}
	start.Point = nil
	completed.Point = nil
	completed.Observation.Sequence = 2
	node.ReferenceSnapshots = []ReferenceSnapshot{start, completed}
	node.GoRuntime = []RecordedGoRuntime{
		{
			Sample: experiment.GoRuntimeSample{
				Sequence:    8,
				ReadStartNS: 600,
				ReadEndNS:   610,
			},
			Location: "inside",
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	if findResourceGroup(t, result, "go_heap_allocated_bytes").Samples[0].SnapshotRelation != "outside" {
		t.Fatal("invented missing snapshot interval when optional point absent")
	}
	node.ReferenceSnapshots = []ReferenceSnapshot{start}
	result, err = ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	if result.Snapshots.StartingMarkers != 1 ||
		result.Snapshots.Completed != 0 ||
		findResourceGroup(t, result, "go_heap_allocated_bytes").Samples[0].SnapshotRelation != "unqualified" {
		t.Fatal("unmatched trailing start was not retained as censored")
	}
	completed.Observation.Sequence = 2
	second := completed
	second.Observation.Sequence = 3
	second.Observation.UTC = resourceWall(600)
	node.ReferenceSnapshots = []ReferenceSnapshot{completed, second}
	if _, err = ReduceResourceDistributions(node, 1, window, model, host); err != nil {
		t.Fatal("completion-only reference instrumentation rejected", err)
	}
}

func TestResourceDistributionClockQualificationRetainsSourceValues(
	t *testing.T,
) {
	for _, kind := range []string{"outside_coverage", "other_namespace", "no_model"} {
		t.Run(kind, func(t *testing.T) {
			node, window, model, host := resourceDistributionFixture()
			at := resourceWall(600)
			if kind == "outside_coverage" {
				at = resourceWall(1200)
			}
			if kind == "other_namespace" {
				node.Identity.TimeNamespace = "other"
			}
			if kind == "no_model" {
				model = nil
				host = nil
			}
			count := uint64(123)
			node.LedgerViews = []NativeLedgerView{
				{
					Observation: experiment.NativeObservation{
						Source:   "native",
						Sequence: 1,
						StartUTC: at,
						EndUTC:   at,
					},
					UTxOCount: &count,
				},
			}
			result, err := ReduceResourceDistributions(
				node,
				1,
				window,
				model,
				host,
			)
			if err != nil {
				t.Fatal(err)
			}
			g := findResourceGroup(t, result, "ledger_utxo_entries")
			sample := g.Samples[0]
			if sample.Lower == nil || *sample.Lower != "123" ||
				sample.Upper == nil ||
				sample.Unavailable != "" {
				t.Fatal("unavailable clock erased or invented source value")
			}
			if sample.Membership != "unqualified" ||
				sample.SnapshotRelation != "unqualified" ||
				sample.Context["common_host_membership_unavailable"] == "" {
				t.Fatalf(
					"unqualified source joined measurement or snapshot window: %+v",
					sample,
				)
			}
			if g.Quantiles[0].MinimumPopulation != 0 ||
				g.Quantiles[0].MaximumPopulation != 1 ||
				g.Quantiles[0].Lower != nil {
				t.Fatal("unknown membership made mandatory")
			}
			if findResourceGroup(t, result, "ledger_utxo_entries.snapshot_outside").Samples[0].Membership != "unqualified" {
				t.Fatal("unqualified clock classified as outside snapshot")
			}
			if kind != "outside_coverage" && result.HostClockUnavailable == "" {
				t.Fatal("lost unmatched clock reason")
			}
		})
	}
}

func TestResourceDistributionClockQualificationStillRejectsMalformedEvidence(
	t *testing.T,
) {
	for _, kind := range []string{"invalid_model", "invalid_window", "zero_wall", "reversed_wall", "wrong_generation"} {
		t.Run(kind, func(t *testing.T) {
			node, window, model, host := resourceDistributionFixture()
			node.ReferenceRuntime = []ReferenceRuntimeDiagnostics{
				{
					Observation: ReferenceObservation{
						Source:     "node",
						Generation: 1,
						Sequence:   1,
						UTC:        resourceWall(200),
						Fields: map[string]json.RawMessage{
							"CentiCpu": json.RawMessage("0"),
						},
					},
				},
			}
			switch kind {
			case "invalid_model":
				model.LastNS = model.FirstNS
			case "invalid_window":
				host.TimeNamespace = "other"
			case "zero_wall":
				node.ReferenceRuntime[0].Observation.UTC = time.Time{}
			case "wrong_generation":
				node.ReferenceRuntime[0].Observation.Generation = 2
			case "reversed_wall":
				node.ReferenceRuntime = append(
					node.ReferenceRuntime,
					ReferenceRuntimeDiagnostics{
						Observation: ReferenceObservation{
							Source:     "node",
							Generation: 1,
							Sequence:   2,
							UTC:        resourceWall(100),
							Fields: map[string]json.RawMessage{
								"CentiCpu": json.RawMessage("0"),
							},
						},
					},
				)
			}
			if _, err := ReduceResourceDistributions(node, 1, window, model, host); err == nil {
				t.Fatal("accepted malformed clock/source evidence")
			}
		})
	}
}

func TestResourceDistributionControllerReadNeedsCapturedHostCoverage(
	t *testing.T,
) {
	node, window, model, host := resourceDistributionFixture()
	node.GoRuntime = []RecordedGoRuntime{
		{
			Sample: experiment.GoRuntimeSample{
				Sequence:    1,
				ReadStartNS: 1200,
				ReadEndNS:   1210,
			},
			Location:    "after",
			Diagnostics: GoRuntimeDiagnostics{HeapAllocatedBytes: 17},
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	sample := findResourceGroup(t, result, "go_heap_allocated_bytes").Samples[0]
	if sample.Membership != "after" ||
		sample.SnapshotRelation != "unqualified" ||
		*sample.Lower != "17" {
		t.Fatalf(
			"host coverage lost source value/controller membership: %+v",
			sample,
		)
	}
	node.GoRuntime[0].Sample.ReadEndNS = 1199
	if _, err := ReduceResourceDistributions(node, 1, window, model, host); err == nil {
		t.Fatal("accepted reversed controller read bracket")
	}
}

func TestResourceDistributionDensitySourcesRemainSeparate(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	tip := SnapshotPoint{Hash: "tip", Slot: 30, Number: 20}
	selected := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source:   "native",
			Sequence: 1,
			StartUTC: resourceWall(400),
			EndUTC:   resourceWall(400),
		},
		NewTip: tip,
		Density: &NativeLedgerDensity{
			Value:                 0.5,
			Source:                "selected_fragment",
			RequestedWindowBlocks: 20,
			Start: SnapshotPoint{
				Hash:   "start",
				Slot:   10,
				Number: 10,
			},
			End: tip,
		},
	}
	fallback := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source:   "native",
			Sequence: 2,
			StartUTC: resourceWall(600),
			EndUTC:   resourceWall(600),
		},
		NewTip: tip,
		Density: &NativeLedgerDensity{
			Value:                 20.0 / 30.0,
			Source:                "total_chain_window_unavailable",
			RequestedWindowBlocks: 20,
			End:                   tip,
		},
	}
	node.LedgerViews = []NativeLedgerView{selected, fallback}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	fragment := findResourceGroup(t, result, "ledger_selected_fragment_density")
	if len(fragment.Samples) != 2 ||
		fragment.Quantiles[len(fragment.Quantiles)-1].MinimumPopulation != 2 ||
		fragment.Quantiles[len(fragment.Quantiles)-1].MaximumPopulation != 2 {
		t.Fatal(
			"fallback publication disappeared from selected-fragment denominator",
		)
	}
	if *fragment.Samples[0].Lower != "1/2" ||
		fragment.Samples[1].Lower != nil ||
		fragment.Samples[1].Upper != nil ||
		fragment.Samples[1].Unavailable == "" ||
		fragment.Quantiles[len(fragment.Quantiles)-1].Upper != nil {
		t.Fatalf("fallback entered finite selected-fragment CDF: %+v", fragment)
	}
	alternate := findResourceGroup(
		t,
		result,
		"ledger_density_total_chain_window_unavailable",
	)
	expected, err := scalarFloat(fallback.Density.Value)
	if err != nil {
		t.Fatal(err)
	}
	if alternate.Population != "immutable_ledger_publication/total_chain_window_unavailable" ||
		len(alternate.Samples) != 1 ||
		*alternate.Samples[0].Lower != *expected ||
		*alternate.Samples[0].Upper != *expected ||
		alternate.Samples[0].Unavailable != "" {
		t.Fatalf("fallback value lost or mixed: %+v", alternate)
	}
	if alternate.Samples[0].Context["density_source"] != "total_chain_window_unavailable" ||
		alternate.Samples[0].Context["density_requested_blocks"] != "20" ||
		alternate.Samples[0].Point.Hash != tip.Hash ||
		alternate.Samples[0].Point.Number == nil ||
		*alternate.Samples[0].Point.Number != tip.Number {
		t.Fatal("fallback point/window/source provenance lost")
	}
	if findResourceGroup(t, result, "ledger_density_total_chain_window_unavailable.snapshot_outside").Samples[0].Membership != "inside" {
		t.Fatal("source-specific snapshot projection lost")
	}
}
