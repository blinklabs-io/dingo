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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/stretchr/testify/require"
)

const goRuntimeVector = `# TYPE go_info gauge
go_info{version="go1.26.11"} 1
# TYPE go_memstats_heap_alloc_bytes gauge
go_memstats_heap_alloc_bytes 1234
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 2345
# TYPE go_memstats_heap_sys_bytes gauge
go_memstats_heap_sys_bytes 3456
# TYPE go_memstats_last_gc_time_seconds gauge
go_memstats_last_gc_time_seconds 123.5
# TYPE go_memstats_alloc_bytes_total counter
go_memstats_alloc_bytes_total 9876
# TYPE go_gc_duration_seconds summary
go_gc_duration_seconds{quantile="0.5"} 0.001
go_gc_duration_seconds_sum 0.01
go_gc_duration_seconds_count 7
`

func TestGoRuntimePreservesActualGaugeAndGCHistoryMeanings(t *testing.T) {
	t.Parallel()
	got, err := DecodeGoRuntime([]byte(goRuntimeVector))
	require.NoError(t, err)
	require.Equal(
		t,
		GoRuntimeDiagnostics{
			Version:              "go1.26.11",
			HeapAllocatedBytes:   1234,
			HeapInUseBytes:       2345,
			HeapSystemBytes:      3456,
			LastGCUnixSeconds:    123.5,
			AllocatedBytesTotal:  9876,
			GCCount:              7,
			GCDurationSecondsSum: 0.01,
		},
		got,
	)
}

func TestGoRuntimeReadsActualReleasedPrometheusGoCollector(t *testing.T) {
	t.Parallel()
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGoCollector())
	families, err := registry.Gather()
	require.NoError(t, err)
	var raw bytes.Buffer
	for _, family := range families {
		_, err := expfmt.MetricFamilyToText(&raw, family)
		require.NoError(t, err)
	}
	got, err := DecodeGoRuntime(raw.Bytes())
	require.NoError(t, err)
	require.NotEmpty(t, got.Version)
	require.Positive(t, got.HeapSystemBytes)
	require.Positive(t, got.AllocatedBytesTotal)
}

func TestGoRuntimeRejectsMissingAmbiguousOrInvalidDiagnostics(t *testing.T) {
	t.Parallel()
	for name, raw := range map[string]string{
		"missing":          strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234\n", ""),
		"wrong type":       strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes gauge", "go_memstats_heap_alloc_bytes counter"),
		"labeled gauge":    strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234", `go_memstats_heap_alloc_bytes{node="other"} 1234`),
		"duplicates":       goRuntimeVector + "go_memstats_heap_alloc_bytes 1234\n",
		"NaN":              strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234", "go_memstats_heap_alloc_bytes NaN"),
		"infinity":         strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234", "go_memstats_heap_alloc_bytes +Inf"),
		"negative":         strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234", "go_memstats_heap_alloc_bytes -1"),
		"source timestamp": strings.ReplaceAll(goRuntimeVector, "go_memstats_heap_alloc_bytes 1234", "go_memstats_heap_alloc_bytes 1234 55"),
		"missing count":    strings.ReplaceAll(goRuntimeVector, "go_gc_duration_seconds_count 7\n", ""),
		"missing version":  strings.ReplaceAll(goRuntimeVector, `go_info{version="go1.26.11"}`, "go_info"),
	} {
		t.Run(
			name,
			func(t *testing.T) { t.Parallel(); _, err := DecodeGoRuntime([]byte(raw)); require.Error(t, err) },
		)
	}
}

func referenceRuntimeFixture(t *testing.T, sequence uint64, fields string) ReferenceObservation {
	t.Helper()
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(fields), &payload))
	return ReferenceObservation{
		Source:     "reference",
		Generation: 1,
		Sequence:   sequence,
		Namespace:  "Resources",
		UTC:        time.Date(2026, 1, 1, 0, 0, int(sequence), 0, time.UTC),
		Fields:     payload,
	}
}

func TestReferenceRuntimeRetainsMajorGCRefreshAndAbsentValues(t *testing.T) {
	t.Parallel()
	first, err := ReduceReferenceRuntime(
		referenceRuntimeFixture(
			t,
			1,
			`{"Live":100,"Heap":200,"Alloc":300,"GcsMajor":4,"GcsMinor":10}`,
		),
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, "unknown_prior_collection", first.LiveRefresh)
	require.Nil(t, first.MajorGCDelta)
	second, err := ReduceReferenceRuntime(
		referenceRuntimeFixture(
			t,
			2,
			`{"Live":100,"Heap":250,"Alloc":500,"GcsMajor":4,"GcsMinor":11}`,
		),
		&first,
	)
	require.NoError(t, err)
	require.Equal(t, "minor_gc_increment_sample", second.LiveRefresh)
	require.Equal(t, uint64(0), *second.MajorGCDelta)
	third, err := ReduceReferenceRuntime(
		referenceRuntimeFixture(
			t,
			3,
			`{"Live":120,"Heap":250,"Alloc":600,"GcsMajor":6,"GcsMinor":12}`,
		),
		&second,
	)
	require.NoError(t, err)
	require.Equal(t, "major_gc_increment_sample", third.LiveRefresh)
	require.Equal(t, uint64(2), *third.MajorGCDelta)
	require.Equal(t, uint64(120), *third.LiveBytes)
	absent, err := ReduceReferenceRuntime(referenceRuntimeFixture(t, 4, `{}`), &third)
	require.NoError(t, err)
	require.Nil(t, absent.LiveBytes)
	require.Nil(t, absent.MajorGCs)
	require.Nil(t, absent.MajorGCDelta)
	require.Equal(t, "unavailable", absent.LiveRefresh)
}

func TestReferenceRuntimeRejectsResetsAndCrossLifetimeJoins(t *testing.T) {
	t.Parallel()
	first, err := ReduceReferenceRuntime(
		referenceRuntimeFixture(t, 1, `{"Live":100,"Alloc":300,"GcsMajor":4,"GcsMinor":10}`),
		nil,
	)
	require.NoError(t, err)
	for _, fields := range []string{`{"Alloc":299}`, `{"GcsMajor":3}`, `{"GcsMinor":9}`, `{"Live":null}`, `{"Live":-1}`} {
		_, err := ReduceReferenceRuntime(referenceRuntimeFixture(t, 2, fields), &first)
		require.Error(t, err)
	}
	for _, change := range []func(*ReferenceObservation){func(o *ReferenceObservation) { o.Generation++ }, func(o *ReferenceObservation) { o.Source = "other" }, func(o *ReferenceObservation) { o.Sequence = 1 }, func(o *ReferenceObservation) { o.UTC = first.Observation.UTC.Add(-time.Second) }} {
		second := referenceRuntimeFixture(
			t,
			2,
			`{"Live":100,"Alloc":300,"GcsMajor":4,"GcsMinor":10}`,
		)
		change(&second)
		_, err := ReduceReferenceRuntime(second, &first)
		require.Error(t, err)
	}
}

func TestReferenceRuntimeQualifiesLiveByLatestKnownCollection(t *testing.T) {
	t.Parallel()
	var previous *ReferenceRuntimeDiagnostics
	for i, tc := range []struct {
		fields string
		kind   string
	}{
		{`{"Live":100,"GcsMajor":4,"GcsMinor":10}`, "unknown_prior_collection"},
		{`{"Live":120,"GcsMajor":5,"GcsMinor":10}`, "major"},
		{`{"Live":120,"GcsMajor":5,"GcsMinor":10}`, "major"},
		{`{"Live":130,"GcsMajor":5,"GcsMinor":11}`, "minor"},
		{`{"Live":130,"GcsMajor":5,"GcsMinor":11}`, "minor"},
		{`{"Live":140,"GcsMajor":6,"GcsMinor":12}`, "ambiguous_collection_order"},
		{`{"Live":140,"GcsMajor":6,"GcsMinor":12}`, "ambiguous_collection_order"},
		{`{"Live":150,"GcsMajor":7}`, "unknown_collection_counters"},
		{`{"Live":150,"GcsMajor":7,"GcsMinor":12}`, "unknown_collection_counters"},
		{`{"Live":160,"GcsMajor":8,"GcsMinor":12}`, "major"},
		{`{}`, "unavailable"},
		{`{"Live":160,"GcsMajor":8,"GcsMinor":12}`, "unknown_collection_counters"},
	} {
		result, err := ReduceReferenceRuntime(
			referenceRuntimeFixture(t, uint64(i+1), tc.fields),
			previous,
		)
		require.NoError(t, err)
		require.Equal(t, tc.kind, result.LatestGCKind, "sample %d", i+1)
		previous = &result
	}
}
