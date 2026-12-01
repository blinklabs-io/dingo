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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func TestResourceRuntimeReferenceRatesPreserveOptionalAndRefresh(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	fields := func(alloc string, mut string, gc string) map[string]json.RawMessage {
		return map[string]json.RawMessage{
			"CentiCpu": json.RawMessage("100"),
			"CentiMut": json.RawMessage(mut),
			"CentiGC":  json.RawMessage(gc),
			"Alloc":    json.RawMessage(alloc),
			"Heap":     json.RawMessage("18"),
			"Live":     json.RawMessage("17"),
			"GcsMajor": json.RawMessage("2"),
			"GcsMinor": json.RawMessage("10"),
		}
	}
	node.ReferenceRuntime = []ReferenceRuntimeDiagnostics{
		{
			Observation: ReferenceObservation{
				Source:     "node",
				Generation: 1,
				Sequence:   1,
				UTC:        resourceWall(200),
				Fields:     fields("0", "10", "1"),
			},
			LatestGCKind: "minor",
			LiveRefresh:  "minor_gc_increment_sample",
		},
		{
			Observation: ReferenceObservation{
				Source:     "node",
				Generation: 1,
				Sequence:   2,
				UTC:        resourceWall(400),
				Fields:     fields("18446744073709551615", "16", "3"),
			},
			LatestGCKind: "minor",
			LiveRefresh:  "no_gc_since_prior_sample",
		},
		{
			Observation: ReferenceObservation{
				Source:     "node",
				Generation: 1,
				Sequence:   3,
				UTC:        resourceWall(600),
				Fields:     fields("18446744073709551615", "18", "4"),
			},
		},
	}
	delete(node.ReferenceRuntime[2].Observation.Fields, "CentiMut")
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	alloc := findResourceGroup(
		t,
		result,
		"reference_allocation_bytes_per_second",
	)
	want := new(
		big.Int,
	).Mul(new(big.Int).SetUint64(math.MaxUint64), big.NewInt(5_000_000)).
		String()
	if *alloc.Samples[1].Lower != want || *alloc.Samples[1].Upper != want {
		t.Fatal("reference allocation rate lost integer precision")
	}
	mut := findResourceGroup(t, result, "reference_mutator_cpu_cores")
	gc := findResourceGroup(t, result, "reference_gc_cpu_cores")
	if *mut.Samples[1].Lower != "300000" || *gc.Samples[1].Lower != "100000" {
		t.Fatalf(
			"centisecond conversion: %+v %+v",
			mut.Samples[1],
			gc.Samples[1],
		)
	}
	if mut.Samples[0].Unavailable == "" || mut.Samples[2].Unavailable == "" ||
		mut.Quantiles[len(mut.Quantiles)-1].MaximumPopulation != 3 ||
		mut.Quantiles[len(mut.Quantiles)-1].Upper != nil {
		t.Fatal("optional reference counters dropped or invented")
	}
	live := findResourceGroup(t, result, "reference_live_latest_gc_bytes")
	if live.Samples[0].Context["latest_gc_kind"] != "minor" {
		t.Fatal("latest live refresh lost")
	}
	for _, g := range result.Groups {
		if g.Metric == "ghc_live_after_major_gc_bytes" {
			t.Fatal("minor latest-live gauge relabeled as a major collection")
		}
	}
	node.ReferenceRuntime[1].Observation.Fields["CentiGC"] = json.RawMessage(
		"0",
	)
	if _, err := ReduceResourceDistributions(node, 1, window, model, host); err == nil {
		t.Fatal("accepted decreasing reference runtime counter")
	}
}

func TestResourceRuntimeGoAllocationUsesExplicitLifetimes(t *testing.T) {
	node, window, model, host := resourceDistributionFixture()
	one, two := uint64(1), uint64(2)
	node.GoRuntime = []RecordedGoRuntime{
		{
			RuntimeLifetime: &one,
			Location:        "inside",
			Sample: experiment.GoRuntimeSample{
				Sequence:    1,
				ReadStartNS: 200,
				ReadEndNS:   210,
			},
			Diagnostics: GoRuntimeDiagnostics{AllocatedBytesTotal: 100},
		},
		{
			RuntimeLifetime: &one,
			Location:        "inside",
			Sample: experiment.GoRuntimeSample{
				Sequence:    2,
				ReadStartNS: 300,
				ReadEndNS:   310,
			},
			Diagnostics: GoRuntimeDiagnostics{AllocatedBytesTotal: 130},
		},
		{
			RuntimeLifetime: &two,
			Location:        "inside",
			Sample: experiment.GoRuntimeSample{
				Sequence:    3,
				ReadStartNS: 400,
				ReadEndNS:   410,
			},
			Diagnostics: GoRuntimeDiagnostics{AllocatedBytesTotal: 5},
		},
	}
	node.UnavailableSamplerReads = []UnavailableSamplerRead{
		{
			Source:     "node",
			Generation: 1,
			Sequence:   4,
			Sampler:    "go_runtime",
			Location:   "inside",
			Read:       ReadBracket{StartNS: 500, EndNS: 510},
			ActionID:   "restart",
			Reason:     "endpoint absent",
		},
	}
	result, err := ReduceResourceDistributions(node, 1, window, model, host)
	if err != nil {
		t.Fatal(err)
	}
	g := findResourceGroup(t, result, "go_allocation_bytes_per_second")
	if len(g.Samples) != 4 || *g.Samples[1].Lower != "3000000000/11" ||
		*g.Samples[1].Upper != "1000000000/3" ||
		g.Samples[2].Lower != nil ||
		g.Samples[3].Unavailable != "endpoint absent" {
		t.Fatalf("Go lifetime allocation population: %+v", g)
	}
	node.GoRuntime[1].Diagnostics.AllocatedBytesTotal = 90
	if _, err := ReduceResourceDistributions(node, 1, window, model, host); err == nil {
		t.Fatal("accepted decreasing same-lifetime allocation counter")
	}
}

func TestResourceRuntimeHighCPUIntervalsAndCensoredRuns(t *testing.T) {
	node := NodeResources{Name: "node"}
	window := MeasurementWindow{StartNS: 0, EndNS: 7_000_000_000}
	cpu := []float64{0, 0.1, 1.1, 1.95, 2.95, 3.05, 4.05}
	for i := 0; i < len(cpu)-1; i++ {
		before, after := int64(i)*1_000_000_000, int64(i+1)*1_000_000_000
		minimum, maximum := int64(1_000_000_000), int64(1_000_000_000)
		if i == 2 {
			minimum, maximum = 900_000_000, 1_100_000_000
		}
		node.Intervals = append(
			node.Intervals,
			ResourceInterval{
				Before: ResourceCounters{
					Sequence:   uint64(i + 1),
					Read:       ReadBracket{StartNS: before, EndNS: before},
					CPUSeconds: cpu[i],
				},
				After: ResourceCounters{
					Sequence:   uint64(i + 2),
					Read:       ReadBracket{StartNS: after, EndNS: after},
					CPUSeconds: cpu[i+1],
				},
				MinimumElapsedNS: minimum,
				MaximumElapsedNS: maximum,
				Location:         "inside",
			},
		)
	}
	result, err := ReduceResourceDistributions(node, 1, window, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"low", "high", "uncertain", "high", "low", "high"}
	if len(result.HighCPUIntervals) != len(want) {
		t.Fatal("interval dropped")
	}
	for i, state := range want {
		if result.HighCPUIntervals[i].Classification != state {
			t.Fatalf("interval%d: %+v", i, result.HighCPUIntervals[i])
		}
	}
	definite, possible := []HighCPUSpan{}, []HighCPUSpan{}
	for _, s := range result.HighCPUSpans {
		if s.Kind == "definite" {
			definite = append(definite, s)
		} else {
			possible = append(possible, s)
		}
	}
	if len(definite) != 3 || len(possible) != 2 || possible[0].Intervals != 3 ||
		possible[0].LeftCensored ||
		possible[0].RightCensored ||
		*possible[0].Lower != "3000000000" ||
		*possible[0].Upper != "3000000000" {
		t.Fatalf("high CPU runs: %+v", result.HighCPUSpans)
	}
	if !definite[0].RightCensored || !definite[1].LeftCensored ||
		!definite[2].RightCensored ||
		definite[0].Upper != nil ||
		possible[1].Upper != nil {
		t.Fatal("censored high CPU duration treated as complete")
	}
	g := findResourceGroup(t, result, "proc_high_cpu_definite_span_duration")
	if g.Unit != "ns" || g.Samples[0].Context["threshold_cores"] != "17/20" ||
		g.Quantiles[len(g.Quantiles)-1].Upper != nil {
		t.Fatal("high CPU censoring/units lost")
	}
}
