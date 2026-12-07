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
	"math"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// GoRuntimeDiagnostics keeps scrape-time heap gauges and GC history separate.
// Go does not expose GHC's Live-after-major-GC measurement. LastGCUnixSeconds
// identifies Go's most recent GC; it does not date the heap gauges.
type GoRuntimeDiagnostics struct {
	Version              string  `json:"version"`
	HeapAllocatedBytes   float64 `json:"heap_allocated_bytes"`
	HeapInUseBytes       float64 `json:"heap_in_use_bytes"`
	HeapSystemBytes      float64 `json:"heap_system_bytes"`
	AllocatedBytesTotal  float64 `json:"allocated_bytes_total"`
	LastGCUnixSeconds    float64 `json:"last_gc_unix_seconds"`
	GCDurationSecondsSum float64 `json:"gc_duration_seconds_sum"`
	GCCount              uint64  `json:"gc_count"`
}

// DecodeGoRuntime uses the existing Prometheus text format parser and requires
// each named diagnostic's actual type and one unique series. The standard
// diagnostics are unlabeled except go_info, which requires its version label.
func DecodeGoRuntime(raw []byte) (GoRuntimeDiagnostics, error) {
	var result GoRuntimeDiagnostics
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if err != nil {
		return result, err
	}
	one := func(name string, kind dto.MetricType) (*dto.Metric, error) {
		family := families[name]
		if family == nil || family.Type == nil || family.GetType() != kind ||
			len(family.GetMetric()) != 1 ||
			family.GetMetric()[0].TimestampMs != nil {
			return nil, errors.New(
				"missing, ambiguous or mistyped Go runtime diagnostic: " + name,
			)
		}
		return family.GetMetric()[0], nil
	}
	for name, value := range map[string]*float64{
		"go_memstats_heap_alloc_bytes":     &result.HeapAllocatedBytes,
		"go_memstats_heap_inuse_bytes":     &result.HeapInUseBytes,
		"go_memstats_heap_sys_bytes":       &result.HeapSystemBytes,
		"go_memstats_last_gc_time_seconds": &result.LastGCUnixSeconds,
	} {
		metric, err := one(name, dto.MetricType_GAUGE)
		if err != nil {
			return GoRuntimeDiagnostics{}, err
		}
		if len(metric.GetLabel()) != 0 || metric.GetGauge() == nil ||
			metric.GetGauge().Value == nil {
			return GoRuntimeDiagnostics{}, errors.New(
				"invalid Go runtime gauge: " + name,
			)
		}
		*value = metric.GetGauge().GetValue()
	}
	allocation, err := one(
		"go_memstats_alloc_bytes_total",
		dto.MetricType_COUNTER,
	)
	if err != nil {
		return GoRuntimeDiagnostics{}, err
	}
	if len(allocation.GetLabel()) != 0 || allocation.GetCounter() == nil ||
		allocation.GetCounter().Value == nil {
		return GoRuntimeDiagnostics{}, errors.New(
			"invalid Go allocation counter",
		)
	}
	result.AllocatedBytesTotal = allocation.GetCounter().GetValue()
	gc, err := one("go_gc_duration_seconds", dto.MetricType_SUMMARY)
	if err != nil {
		return GoRuntimeDiagnostics{}, err
	}
	if len(gc.GetLabel()) != 0 || gc.GetSummary() == nil ||
		gc.GetSummary().SampleCount == nil ||
		gc.GetSummary().SampleSum == nil {
		return GoRuntimeDiagnostics{}, errors.New("invalid Go GC summary")
	}
	result.GCCount, result.GCDurationSecondsSum = gc.GetSummary().
		GetSampleCount(),
		gc.GetSummary().
			GetSampleSum()
	info, err := one("go_info", dto.MetricType_GAUGE)
	if err != nil {
		return GoRuntimeDiagnostics{}, err
	}
	if info.GetGauge() == nil || info.GetGauge().GetValue() != 1 ||
		len(info.GetLabel()) != 1 ||
		info.GetLabel()[0].GetName() != "version" ||
		info.GetLabel()[0].GetValue() == "" {
		return GoRuntimeDiagnostics{}, errors.New("missing Go runtime version")
	}
	result.Version = info.GetLabel()[0].GetValue()
	for _, value := range []float64{result.HeapAllocatedBytes, result.HeapInUseBytes, result.HeapSystemBytes, result.AllocatedBytesTotal, result.LastGCUnixSeconds, result.GCDurationSecondsSum} {
		if value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return GoRuntimeDiagnostics{}, errors.New(
				"invalid Go runtime diagnostic value",
			)
		}
	}
	return result, nil
}

// ReferenceRuntimeDiagnostics retains GHC counters with optional presence.
// Live describes the most recent collection, major or minor. LatestGCKind
// distinguishes a known major collection from ambiguous mixed intervals;
// MajorGCDelta alone does not qualify Live as live-after-major-GC. Absence is
// never represented as zero.
type ReferenceRuntimeDiagnostics struct {
	Observation    ReferenceObservation `json:"observation"`
	LiveBytes      *uint64              `json:"live_bytes"`
	HeapBytes      *uint64              `json:"heap_bytes"`
	AllocatedBytes *uint64              `json:"allocated_bytes"`
	MajorGCs       *uint64              `json:"major_gcs"`
	MinorGCs       *uint64              `json:"minor_gcs"`
	MajorGCDelta   *uint64              `json:"major_gc_delta"`
	MinorGCDelta   *uint64              `json:"minor_gc_delta"`
	LiveRefresh    string               `json:"live_refresh"`
	// LatestGCKind qualifies Live independently of interval counter increments.
	LatestGCKind string `json:"latest_gc_kind"`
}

// ReduceReferenceRuntime preserves major-GC refresh provenance within one
// attested process generation. The first observation has unknown prior refresh.
func ReduceReferenceRuntime(
	observation ReferenceObservation,
	previous *ReferenceRuntimeDiagnostics,
) (ReferenceRuntimeDiagnostics, error) {
	var result ReferenceRuntimeDiagnostics
	if observation.Namespace != "Resources" || observation.Source == "" ||
		observation.Generation == 0 ||
		observation.Sequence == 0 ||
		observation.UTC.IsZero() {
		return result, errors.New("invalid reference runtime source")
	}
	result.Observation, result.LiveRefresh = observation, "unavailable"
	result.LatestGCKind = "unavailable"
	for name, target := range map[string]**uint64{"Live": &result.LiveBytes, "Heap": &result.HeapBytes, "Alloc": &result.AllocatedBytes, "GcsMajor": &result.MajorGCs, "GcsMinor": &result.MinorGCs} {
		if raw, ok := observation.Fields[name]; ok {
			if err := validateReferenceValue(raw, "uint"); err != nil {
				return ReferenceRuntimeDiagnostics{}, err
			}
			var value uint64
			if err := json.Unmarshal(raw, &value); err != nil {
				return ReferenceRuntimeDiagnostics{}, err
			}
			*target = &value
		}
	}
	if result.LiveBytes != nil {
		result.LiveRefresh = "unknown_prior_collection"
		result.LatestGCKind = "unknown_prior_collection"
	}
	if previous != nil {
		before := previous.Observation
		if before.Source != observation.Source ||
			before.Generation != observation.Generation ||
			before.Sequence >= observation.Sequence ||
			before.UTC.After(observation.UTC) {
			return ReferenceRuntimeDiagnostics{}, errors.New(
				"reference runtime samples cross lifetimes or source order",
			)
		}
		for _, pair := range [][2]*uint64{{previous.MajorGCs, result.MajorGCs}, {previous.MinorGCs, result.MinorGCs}, {previous.AllocatedBytes, result.AllocatedBytes}} {
			if pair[0] != nil && pair[1] != nil && *pair[1] < *pair[0] {
				return ReferenceRuntimeDiagnostics{}, errors.New(
					"reference runtime counter decreased",
				)
			}
		}
		if previous.MajorGCs != nil && result.MajorGCs != nil {
			delta := *result.MajorGCs - *previous.MajorGCs
			result.MajorGCDelta = &delta
		}
		if previous.MinorGCs != nil && result.MinorGCs != nil {
			delta := *result.MinorGCs - *previous.MinorGCs
			result.MinorGCDelta = &delta
		}
		if result.LiveBytes != nil {
			result.LatestGCKind = "unknown_collection_counters"
			if result.MajorGCDelta != nil && result.MinorGCDelta != nil {
				switch {
				case *result.MajorGCDelta > 0 && *result.MinorGCDelta > 0:
					result.LatestGCKind = "ambiguous_collection_order"
				case *result.MajorGCDelta > 0:
					result.LatestGCKind = "major"
				case *result.MinorGCDelta > 0:
					result.LatestGCKind = "minor"
				case previous.LiveBytes != nil:
					result.LatestGCKind = previous.LatestGCKind
				}
			}
			result.LiveRefresh = "unknown_collection_counters"
			switch {
			case result.MajorGCDelta != nil && *result.MajorGCDelta > 0:
				result.LiveRefresh = "major_gc_increment_sample"
			case result.MinorGCDelta != nil && *result.MinorGCDelta > 0:
				result.LiveRefresh = "minor_gc_increment_sample"
			case result.MajorGCDelta != nil && result.MinorGCDelta != nil:
				result.LiveRefresh = "no_gc_since_prior_sample"
			}
		}
	}
	return result, nil
}
