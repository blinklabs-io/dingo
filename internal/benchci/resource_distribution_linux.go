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
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"strconv"
	"time"
)

// DistributionPoint preserves absent block numbers on reference snapshot points.
type DistributionPoint struct {
	Hash   string  `json:"hash"`
	Slot   uint64  `json:"slot"`
	Number *uint64 `json:"number"`
}

// ResourceDistributionSample retains one native value and its actual population.
// Bounds are exact rational strings in the group's unit. Context keeps runtime
// lifetime, ledger publication and snapshot-correlation semantics explicit.
type ResourceDistributionSample struct {
	Item                  string             `json:"item"`
	Source                string             `json:"source"`
	Generation            uint64             `json:"generation"`
	Sequence              uint64             `json:"sequence"`
	Membership            string             `json:"membership"`
	Lower                 *string            `json:"lower"`
	Upper                 *string            `json:"upper"`
	Unavailable           string             `json:"unavailable"`
	Provenance            string             `json:"provenance"`
	SnapshotRelation      string             `json:"snapshot_relation"`
	SnapshotCompletions   []string           `json:"snapshot_completions"`
	IOSnapshotRelation    string             `json:"io_snapshot_relation"`
	IOSnapshotCompletions []string           `json:"io_snapshot_completions"`
	Point                 *DistributionPoint `json:"point"`
	Context               map[string]string  `json:"context"`
}

// ResourceDistribution describes a scalar population without confusing bytes,
// counts, native nanoseconds or resource rates with one another.
type ResourceDistribution struct {
	Metric     string                       `json:"metric"`
	Unit       string                       `json:"unit"`
	Population string                       `json:"population"`
	Samples    []ResourceDistributionSample `json:"samples"`
	Quantiles  []ScalarWindowQuantile       `json:"quantiles"`
}

// SnapshotWindowCounts distinguishes completed local writes from starting
// markers, failed attempts and uncertain completion-window memberships.
type SnapshotWindowCounts struct {
	Attempts               uint64 `json:"attempts"`
	Completed              uint64 `json:"completed"`
	CompletedLower         uint64 `json:"completed_lower"`
	CompletedUpper         uint64 `json:"completed_upper"`
	Failed                 uint64 `json:"failed"`
	Cancelled              uint64 `json:"cancelled"`
	StartingMarkers        uint64 `json:"starting_markers"`
	UnqualifiedCompletions uint64 `json:"unqualified_completions"`
}

// SnapshotDistributionAttempt retains each observed local operation's outcome.
// Reference completion closes files; native durable completion remains distinct.
type SnapshotDistributionAttempt struct {
	Item          string             `json:"item"`
	Source        string             `json:"source"`
	Sequence      uint64             `json:"sequence"`
	Outcome       string             `json:"outcome"`
	Durable       bool               `json:"durable"`
	Point         *DistributionPoint `json:"point"`
	Start         *HostMembership    `json:"start"`
	End           *HostMembership    `json:"end"`
	DurationLower *string            `json:"duration_lower_ns"`
	DurationUpper *string            `json:"duration_upper_ns"`
	Unavailable   string             `json:"unavailable"`
}

// ResourceDistributionResult keeps window counts, raw operation populations and
// exact scalar distributions together, independently of full-suite acceptance.
type ResourceDistributionResult struct {
	HostClockUnavailable string                        `json:"host_clock_unavailable"`
	HighCPUIntervals     []HighCPUInterval             `json:"high_cpu_intervals"`
	HighCPUSpans         []HighCPUSpan                 `json:"high_cpu_spans"`
	Groups               []ResourceDistribution        `json:"groups"`
	Snapshots            SnapshotWindowCounts          `json:"snapshots"`
	SnapshotAttempts     []SnapshotDistributionAttempt `json:"snapshot_attempts"`
}

func scalarUint(
	value uint64,
) *string {
	s := strconv.FormatUint(value, 10)
	return &s
}

func scalarInt(
	value int64,
) *string {
	s := strconv.FormatInt(value, 10)
	return &s
}

func scalarFloat(value float64) (*string, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, errors.New("nonfinite resource distribution value")
	}
	return scalarText(new(big.Rat).SetFloat64(value)), nil
}

func distributionPoint(point SnapshotPoint) *DistributionPoint {
	number := point.Number
	return &DistributionPoint{
		Hash:   point.Hash,
		Slot:   point.Slot,
		Number: &number,
	}
}

func distributionMembership(read ReadBracket, window MeasurementWindow) string {
	switch {
	case read.StartNS >= window.StartNS && read.EndNS < window.EndNS:
		return "inside"
	case read.EndNS < window.StartNS:
		return "before"
	case read.StartNS >= window.EndNS:
		return "after"
	default:
		return "boundary"
	}
}

func distributionAdd(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b {
		return 0, errors.New("resource host-coordinate overflow")
	}
	return a + b, nil
}

// ReduceResourceDistributions aggregates already verified native resource and
// diagnostic records. A caller supplies the attested common-host model; absent
// qualification leaves membership and snapshot correlation explicitly unknown.
func ReduceResourceDistributions(
	node NodeResources,
	generation uint64,
	window MeasurementWindow,
	model *HostClockModel,
	hostWindow *HostWindow,
) (*ResourceDistributionResult, error) {
	if node.Name == "" || generation == 0 || !window.valid() {
		return nil, errors.New(
			"resource distributions lack a valid source or window",
		)
	}
	result := &ResourceDistributionResult{}
	if model != nil && hostWindow != nil {
		if model.BootID == "" || model.TimeNamespace == "" ||
			model.FirstNS >= model.LastNS ||
			model.OffsetLowerNS > model.OffsetUpperNS ||
			hostWindow.BootID != model.BootID ||
			hostWindow.TimeNamespace != model.TimeNamespace ||
			hostWindow.Start.EarliestNS > hostWindow.Start.LatestNS ||
			hostWindow.End.EarliestNS > hostWindow.End.LatestNS ||
			hostWindow.Start.LatestNS >= hostWindow.End.EarliestNS ||
			hostWindow.Start.EarliestNS < model.FirstNS ||
			hostWindow.End.LatestNS > model.LastNS {
			return nil, errors.New(
				"resource distributions have an invalid paired host clock or window",
			)
		}
		if node.Identity.BootID != model.BootID ||
			node.Identity.TimeNamespace != model.TimeNamespace {
			result.HostClockUnavailable = "source and collector do not share the attested boot and time namespace"
			model, hostWindow = nil, nil
		}
	} else {
		result.HostClockUnavailable = "matching paired-host clock coverage was not recorded"
	}
	wall := func(start, end time.Time) (*HostMembership, error) {
		if start.IsZero() || end.Before(start) ||
			!time.Unix(0, start.UnixNano()).Equal(start) ||
			!time.Unix(0, end.UnixNano()).Equal(end) {
			return nil, errors.New(
				"resource source has an invalid wall occurrence",
			)
		}
		if model == nil || hostWindow == nil {
			return nil, nil
		}
		bounds, err := model.wallInterval(start, end)
		if err != nil {
			return nil, err
		}
		if bounds.EarliestNS < model.FirstNS || bounds.LatestNS > model.LastNS {
			return nil, nil
		}
		m, err := model.Occurrence(start, end, *hostWindow)
		if err != nil {
			return nil, err
		}
		return &m, nil
	}
	controller := func(read ReadBracket) (*HostMembership, error) {
		if read.StartNS < 0 || read.EndNS < read.StartNS {
			return nil, errors.New(
				"resource source has an invalid controller read bracket",
			)
		}
		if model == nil || hostWindow == nil {
			return nil, nil
		}
		lo, err := hostClockSubtract(
			hostWindow.Start.EarliestNS,
			window.StartNS,
		)
		if err != nil {
			return nil, err
		}
		hi, err := hostClockSubtract(hostWindow.Start.LatestNS, window.StartNS)
		if err != nil {
			return nil, err
		}
		lo, err = distributionAdd(lo, read.StartNS)
		if err != nil {
			return nil, err
		}
		hi, err = distributionAdd(hi, read.EndNS)
		if err != nil {
			return nil, err
		}
		if lo < model.FirstNS || hi > model.LastNS {
			return nil, nil
		}
		return &HostMembership{
			EarliestNS: lo,
			LatestNS:   hi,
			Location:   distributionMembership(read, window),
		}, nil
	}
	for _, snapshot := range node.Snapshots {
		o := snapshot.Observation
		if o.Source == "" || o.Sequence == 0 || snapshot.DurationNS < 0 ||
			(snapshot.Finalized != (snapshot.Outcome == "completed")) {
			return nil, errors.New("native snapshot distribution lacks source")
		}
		start, err := wall(o.StartUTC, o.StartUTC)
		if err != nil {
			return nil, err
		}
		end, err := wall(o.EndUTC, o.EndUTC)
		if err != nil {
			return nil, err
		}
		attempt := SnapshotDistributionAttempt{
			Item: fmt.Sprintf(
				"native_snapshot/%q/%d",
				o.Source,
				o.Sequence,
			),
			Source:        o.Source,
			Sequence:      o.Sequence,
			Outcome:       snapshot.Outcome,
			Durable:       snapshot.Finalized,
			Start:         start,
			End:           end,
			DurationLower: scalarInt(snapshot.DurationNS),
			DurationUpper: scalarInt(snapshot.DurationNS),
		}
		if snapshot.Point != nil {
			attempt.Point = distributionPoint(*snapshot.Point)
		}
		result.SnapshotAttempts = append(result.SnapshotAttempts, attempt)
		result.Snapshots.Attempts++
		switch snapshot.Outcome {
		case "failed":
			result.Snapshots.Failed++
		case "cancelled":
			result.Snapshots.Cancelled++
		case "completed":
			if !snapshot.Finalized {
				return nil, errors.New(
					"completed native snapshot lacks durable completion",
				)
			}
		default:
			return nil, errors.New("unknown native snapshot outcome")
		}
	}
	unmatchedReferenceStarts := map[string]bool{}
	activeReferenceStart := -1
	sawReferenceStart := false
	var previousReferenceSequence uint64
	var activeReferenceUTC time.Time
	for _, snapshot := range node.ReferenceSnapshots {
		o := snapshot.Observation
		if o.Source != node.Name || o.Generation != generation ||
			o.Sequence <= previousReferenceSequence {
			return nil, errors.New(
				"reference snapshot distribution crosses source generation",
			)
		}
		previousReferenceSequence = o.Sequence
		if snapshot.Completed {
			if activeReferenceStart >= 0 {
				started := result.SnapshotAttempts[activeReferenceStart]
				if o.UTC.Before(activeReferenceUTC) ||
					started.Point != nil && snapshot.Point != nil &&
						(started.Point.Hash != snapshot.Point.Hash || started.Point.Slot != snapshot.Point.Slot) {
					return nil, errors.New(
						"reference snapshot completion differs from its active start",
					)
				}
				delete(unmatchedReferenceStarts, started.Item)
				activeReferenceStart = -1
			} else if sawReferenceStart {
				return nil, errors.New("reference snapshot completion lacks its alternating start")
			}
		} else if activeReferenceStart >= 0 {
			return nil, errors.New("reference snapshot starts overlap without completion")
		}
		attempt := SnapshotDistributionAttempt{
			Item: fmt.Sprintf(
				"reference_snapshot/%q/%d",
				o.Source,
				o.Sequence,
			),
			Source:   o.Source,
			Sequence: o.Sequence,
			Outcome:  "started",
		}
		if snapshot.Point != nil {
			attempt.Point = &DistributionPoint{
				Hash: snapshot.Point.Hash,
				Slot: snapshot.Point.Slot,
			}
		}
		if snapshot.Completed {
			attempt.Outcome = "closed_files_completed"
			attempt.DurationLower = scalarInt(snapshot.DurationLowerNS)
			attempt.DurationUpper = scalarInt(snapshot.DurationUpperNS)
			var err error
			attempt.Start, err = wall(
				o.UTC.Add(-time.Duration(snapshot.DurationUpperNS)),
				o.UTC.Add(-time.Duration(snapshot.DurationLowerNS)),
			)
			if err != nil {
				return nil, err
			}
			attempt.End, err = wall(o.UTC, o.UTC)
			if err != nil {
				return nil, err
			}
			result.Snapshots.Attempts++
		} else {
			result.Snapshots.StartingMarkers++
			unmatchedReferenceStarts[attempt.Item] = true
			activeReferenceStart = len(result.SnapshotAttempts)
			activeReferenceUTC = o.UTC
			sawReferenceStart = true
		}
		result.SnapshotAttempts = append(result.SnapshotAttempts, attempt)
	}
	snapshotUnknown := false
	for _, attempt := range result.SnapshotAttempts {
		if attempt.Outcome == "started" {
			if unmatchedReferenceStarts[attempt.Item] {
				snapshotUnknown = true
			}
			continue
		}
		if attempt.Start == nil || attempt.End == nil {
			snapshotUnknown = true
		}
		if !attempt.Durable && attempt.Outcome != "closed_files_completed" {
			continue
		}
		result.Snapshots.Completed++
		membership := "unqualified"
		if attempt.End != nil {
			membership = attempt.End.Location
		}
		switch membership {
		case "inside":
			result.Snapshots.CompletedLower++
			result.Snapshots.CompletedUpper++
		case "boundary", "unqualified":
			result.Snapshots.CompletedUpper++
			if membership == "unqualified" {
				result.Snapshots.UnqualifiedCompletions++
			}
		}
	}
	relation := func(at *HostMembership) (string, []string) {
		if at == nil {
			return "unqualified", nil
		}
		state := "outside"
		var ids []string
		for _, snapshot := range result.SnapshotAttempts {
			if snapshot.Outcome == "started" || snapshot.Start == nil ||
				snapshot.End == nil {
				continue
			}
			if at.LatestNS < snapshot.Start.EarliestNS ||
				at.EarliestNS >= snapshot.End.LatestNS {
				continue
			}
			ids = append(ids, snapshot.Item)
			if at.EarliestNS >= snapshot.Start.LatestNS &&
				at.LatestNS < snapshot.End.EarliestNS {
				state = "during"
			} else if state != "during" {
				state = "boundary"
			}
		}
		if snapshotUnknown && state != "during" {
			state = "unqualified"
		}
		return state, ids
	}
	groups := map[string]*ResourceDistribution{}
	add := func(metric, unit, population string, s ResourceDistributionSample, at *HostMembership) error {
		if s.Source == "" || s.Sequence == 0 {
			return errors.New("resource scalar lacks source occurrence")
		}
		s.Generation = generation
		s.Context = maps.Clone(s.Context)
		if at == nil && s.SnapshotRelation == "" {
			if s.Context == nil {
				s.Context = map[string]string{}
			}
			reason := result.HostClockUnavailable
			if reason == "" {
				reason = "source occurrence lies outside captured paired-host clock coverage"
			}
			s.Context["common_host_membership_unavailable"] = reason
		}
		clone := func(v *string) *string {
			if v == nil {
				return nil
			}
			x := *v
			return &x
		}
		s.Lower, s.Upper = clone(s.Lower), clone(s.Upper)
		if s.SnapshotRelation == "" {
			s.SnapshotRelation, s.SnapshotCompletions = relation(at)
		}
		appendGroup := func(name string, sample ResourceDistributionSample) {
			key := name + "/" + population
			if groups[key] == nil {
				groups[key] = &ResourceDistribution{
					Metric:     name,
					Unit:       unit,
					Population: population,
				}
			}
			sample.Lower, sample.Upper = clone(
				sample.Lower,
			), clone(
				sample.Upper,
			)
			sample.Context = maps.Clone(sample.Context)
			sample.SnapshotCompletions = slices.Clone(
				sample.SnapshotCompletions,
			)
			sample.IOSnapshotCompletions = slices.Clone(
				sample.IOSnapshotCompletions,
			)
			if sample.Point != nil {
				point := *sample.Point
				if point.Number != nil {
					number := *point.Number
					point.Number = &number
				}
				sample.Point = &point
			}
			groups[key].Samples = append(groups[key].Samples, sample)
		}
		appendGroup(metric, s)
		for _, category := range []string{"during", "outside"} {
			projected := s
			if projected.Membership != "before" &&
				projected.Membership != "after" {
				switch projected.SnapshotRelation {
				case category:
				case "boundary", "unqualified":
					projected.Membership = "unqualified"
				default:
					projected.Membership = "excluded"
				}
			}
			appendGroup(metric+".snapshot_"+category, projected)
		}
		return nil
	}
	sample := func(source string, sequence uint64, id, membership, provenance string) ResourceDistributionSample {
		return ResourceDistributionSample{
			Item:       id,
			Source:     source,
			Sequence:   sequence,
			Membership: membership,
			Provenance: provenance,
		}
	}
	for _, attempt := range result.SnapshotAttempts {
		if attempt.Outcome == "started" {
			continue
		}
		s := sample(
			attempt.Source,
			attempt.Sequence,
			attempt.Item,
			"unqualified",
			attempt.Outcome,
		)
		s.Lower, s.Upper = attempt.DurationLower, attempt.DurationUpper
		s.Point = attempt.Point
		s.Context = map[string]string{"outcome": attempt.Outcome}
		if attempt.End != nil {
			s.Membership = attempt.End.Location
		}
		if attempt.Outcome != "closed_files_completed" {
			if err := add("native_snapshot_attempt_duration", "ns", "native_local_attempt", s, attempt.End); err != nil {
				return nil, err
			}
		}
		metric := "native_snapshot_durable_duration"
		population := "native_durable_completion"
		if attempt.Outcome == "closed_files_completed" {
			metric = "reference_snapshot_closed_files_duration"
			population = "reference_closed_files_completion"
		} else if !attempt.Durable {
			continue
		}
		if err := add(metric, "ns", population, s, attempt.End); err != nil {
			return nil, err
		}
	}
	counters := map[uint64]ResourceCounters{}
	for _, interval := range node.Intervals {
		counters[interval.Before.Sequence], counters[interval.After.Sequence] = interval.Before, interval.After
		read := ReadBracket{
			StartNS: interval.Before.Read.StartNS,
			EndNS:   interval.After.Read.EndNS,
		}
		at, err := controller(read)
		if err != nil {
			return nil, err
		}
		if interval.MinimumElapsedNS <= 0 ||
			interval.MaximumElapsedNS < interval.MinimumElapsedNS {
			return nil, errors.New("resource rate has invalid elapsed bounds")
		}
		beforeCPU, afterCPU := new(
			big.Rat,
		).SetFloat64(interval.Before.CPUSeconds),
			new(
				big.Rat,
			).SetFloat64(interval.After.CPUSeconds)
		if beforeCPU == nil || afterCPU == nil {
			return nil, errors.New("resource rate has nonfinite CPU source")
		}
		cpuDelta := new(big.Rat).Sub(afterCPU, beforeCPU)
		for _, v := range []struct {
			name, unit string
			delta      *big.Rat
		}{
			{"proc_cpu_cores", "cores", cpuDelta},
			{"proc_read_bytes_per_second", "bytes/second", new(big.Rat).SetUint64(interval.ReadBytes.Delta)},
			{"proc_write_bytes_per_second", "bytes/second", new(big.Rat).SetUint64(interval.WriteBytes.Delta)},
			{"proc_read_chars_per_second", "bytes/second", new(big.Rat).SetUint64(interval.ReadChars.Delta)},
			{"proc_write_chars_per_second", "bytes/second", new(big.Rat).SetUint64(interval.WriteChars.Delta)},
		} {
			s := sample(
				node.Name,
				interval.After.Sequence,
				fmt.Sprintf(
					"proc_interval/%d/%d",
					interval.Before.Sequence,
					interval.After.Sequence,
				),
				interval.Location,
				"whole_kernel_process_counter_interval",
			)
			if v.delta.Sign() < 0 {
				return nil, errors.New(
					"resource rate has negative native delta",
				)
			}
			numerator := new(
				big.Rat,
			).Mul(v.delta, new(big.Rat).SetInt64(1_000_000_000))
			s.Lower = scalarText(
				new(
					big.Rat,
				).Quo(numerator, new(big.Rat).SetInt64(interval.MaximumElapsedNS)),
			)
			s.Upper = scalarText(
				new(
					big.Rat,
				).Quo(numerator, new(big.Rat).SetInt64(interval.MinimumElapsedNS)),
			)
			s.Context = map[string]string{
				"native_delta": v.delta.RatString(),
				"minimum_elapsed_ns": strconv.FormatInt(
					interval.MinimumElapsedNS,
					10,
				),
				"maximum_elapsed_ns": strconv.FormatInt(
					interval.MaximumElapsedNS,
					10,
				),
			}
			if err = add(v.name, v.unit, "adjacent_counter_interval", s, at); err != nil {
				return nil, err
			}
		}
	}
	for _, recorded := range node.Samples {
		if recorded.Sample.OSThreads <= 0 {
			return nil, errors.New("resource gauge has invalid OS thread count")
		}
		c, ok := counters[recorded.JournalSequence]
		if !ok {
			return nil, errors.New(
				"resource gauge has no verified counter-read coordinates",
			)
		}
		at, err := controller(c.Read)
		if err != nil {
			return nil, err
		}
		for _, v := range []struct {
			name, unit string
			value      uint64
		}{{"proc_rss_bytes", "bytes", recorded.Sample.RSSBytes}, {"proc_os_threads", "threads", uint64(recorded.Sample.OSThreads)}} {
			s := sample(
				node.Name,
				recorded.JournalSequence,
				fmt.Sprintf("proc_read/%d", recorded.JournalSequence),
				distributionMembership(c.Read, window),
				"procfs_gauge_at_counter_read",
			)
			s.Lower = scalarUint(v.value)
			s.Upper = s.Lower
			if err := add(v.name, v.unit, "counter_read", s, at); err != nil {
				return nil, err
			}
		}
	}
	goMetrics := []struct {
		name, unit string
		value      func(GoRuntimeDiagnostics) float64
	}{{"go_heap_allocated_bytes", "bytes", func(d GoRuntimeDiagnostics) float64 { return d.HeapAllocatedBytes }}, {"go_heap_inuse_bytes", "bytes", func(d GoRuntimeDiagnostics) float64 { return d.HeapInUseBytes }}, {"go_heap_system_bytes", "bytes", func(d GoRuntimeDiagnostics) float64 { return d.HeapSystemBytes }}, {"go_allocated_bytes_total", "bytes", func(d GoRuntimeDiagnostics) float64 { return d.AllocatedBytesTotal }}, {"go_gc_pause_sum_seconds", "seconds", func(d GoRuntimeDiagnostics) float64 { return d.GCDurationSecondsSum }}, {"go_last_gc_unix_seconds", "unix_seconds", func(d GoRuntimeDiagnostics) float64 { return d.LastGCUnixSeconds }}}
	for _, runtime := range node.GoRuntime {
		read := ReadBracket{
			StartNS: runtime.Sample.ReadStartNS,
			EndNS:   runtime.Sample.ReadEndNS,
		}
		at, err := controller(read)
		if err != nil {
			return nil, err
		}
		s := sample(
			node.Name,
			runtime.Sample.Sequence,
			fmt.Sprintf("go_runtime/%d", runtime.Sample.Sequence),
			runtime.Location,
			"go_scrape_time_diagnostic",
		)
		s.Context = map[string]string{
			"version":          runtime.Diagnostics.Version,
			"runtime_lifetime": "unqualified",
		}
		if runtime.RuntimeLifetime != nil {
			s.Context["runtime_lifetime"] = strconv.FormatUint(
				*runtime.RuntimeLifetime,
				10,
			)
		}
		for _, metric := range goMetrics {
			s.Lower, err = scalarFloat(metric.value(runtime.Diagnostics))
			if err != nil {
				return nil, err
			}
			s.Upper = s.Lower
			if err = add(metric.name, metric.unit, "go_runtime_scrape", s, at); err != nil {
				return nil, err
			}
		}
		s.Lower = scalarUint(runtime.Diagnostics.GCCount)
		s.Upper = s.Lower
		if err = add("go_gc_count", "collections", "go_runtime_scrape", s, at); err != nil {
			return nil, err
		}
	}
	for _, mempool := range node.MempoolSamples {
		read := ReadBracket{
			StartNS: mempool.Sample.AcquireStartNS,
			EndNS:   mempool.Sample.AcquireEndNS,
		}
		at, err := controller(read)
		if err != nil {
			return nil, err
		}
		for _, v := range []struct {
			name, unit string
			value      uint64
		}{{"monitored_mempool_common_cbor_bytes", "bytes", mempool.CommonCBORBytes}, {"monitored_mempool_transactions", "transactions", uint64(mempool.Sample.Count)}, {"monitored_mempool_native_capacity_bytes", "native_capacity_bytes", uint64(mempool.Sample.CapacityBytes)}, {"monitored_mempool_native_size_bytes", "native_size_bytes", uint64(mempool.Sample.SizeBytes)}} {
			s := sample(
				node.Name,
				mempool.Sample.Sequence,
				fmt.Sprintf("mempool/%d", mempool.Sample.Sequence),
				mempool.Location,
				"atomic_local_tx_monitor_snapshot",
			)
			s.Lower = scalarUint(v.value)
			s.Upper = s.Lower
			if err := add(v.name, v.unit, "acquired_mempool_snapshot", s, at); err != nil {
				return nil, err
			}
		}
	}
	for _, missing := range node.UnavailableSamplerReads {
		if missing.Source != node.Name || missing.Generation != generation {
			return nil, errors.New(
				"unavailable scalar crosses source generation",
			)
		}
		at, err := controller(missing.Read)
		if err != nil {
			return nil, err
		}
		s := sample(
			missing.Source,
			missing.Sequence,
			fmt.Sprintf("%s/%d", missing.Sampler, missing.Sequence),
			missing.Location,
			"verified_planned_endpoint_unavailable",
		)
		s.Unavailable = missing.Reason
		s.Context = map[string]string{"action_id": missing.ActionID}
		var metrics []struct{ name, unit string }
		population := ""
		switch missing.Sampler {
		case "go_runtime":
			population = "go_runtime_scrape"
			for _, v := range goMetrics {
				metrics = append(
					metrics,
					struct{ name, unit string }{v.name, v.unit},
				)
			}
			metrics = append(
				metrics,
				struct{ name, unit string }{"go_gc_count", "collections"},
			)
		case "mempool":
			population = "acquired_mempool_snapshot"
			metrics = []struct{ name, unit string }{
				{"monitored_mempool_common_cbor_bytes", "bytes"},
				{"monitored_mempool_transactions", "transactions"},
				{
					"monitored_mempool_native_capacity_bytes",
					"native_capacity_bytes",
				},
				{"monitored_mempool_native_size_bytes", "native_size_bytes"},
			}
		default:
			return nil, errors.New("unknown unavailable scalar sampler")
		}
		for _, v := range metrics {
			if err := add(v.name, v.unit, population, s, at); err != nil {
				return nil, err
			}
		}
	}
	for _, ledger := range node.LedgerViews {
		o := ledger.Observation
		at, err := wall(o.EndUTC, o.EndUTC)
		if err != nil {
			return nil, err
		}
		s := sample(
			o.Source,
			o.Sequence,
			fmt.Sprintf("ledger/%q/%d", o.Source, o.Sequence),
			"unqualified",
			"immutable_native_ledger_publication",
		)
		if at != nil {
			s.Membership = at.Location
		}
		s.Point = distributionPoint(ledger.NewTip)
		s.Context = map[string]string{
			"epoch": strconv.FormatUint(ledger.Epoch, 10),
			"snapshot_generation": strconv.FormatUint(
				ledger.SnapshotGeneration,
				10,
			),
			"context_generation": strconv.FormatUint(
				ledger.ContextGeneration,
				10,
			),
			"rollback_generation": strconv.FormatUint(
				ledger.RollbackGeneration,
				10,
			),
			"chain_generation": strconv.FormatUint(
				ledger.ChainGeneration,
				10,
			),
			"cardinality_source": ledger.CardinalitySource,
		}
		s.Lower = nil
		s.Upper = nil
		s.Unavailable = "native UTxO cardinality was unavailable"
		if ledger.UTxOCount != nil {
			s.Lower = scalarUint(*ledger.UTxOCount)
			s.Upper = s.Lower
			s.Unavailable = ""
		}
		if err = add("ledger_utxo_entries", "entries", "immutable_ledger_publication", s, at); err != nil {
			return nil, err
		}
		s.Lower = nil
		s.Upper = nil
		s.Unavailable = ledger.DensityUnavailable
		if ledger.Density != nil {
			s.Lower, err = scalarFloat(ledger.Density.Value)
			if err != nil {
				return nil, err
			}
			s.Upper = s.Lower
			s.Unavailable = ""
			s.Context["density_source"] = ledger.Density.Source
			s.Context["density_requested_blocks"] = strconv.Itoa(
				ledger.Density.RequestedWindowBlocks,
			)
			s.Context["density_start_hash"] = ledger.Density.Start.Hash
			s.Context["density_end_hash"] = ledger.Density.End.Hash
			s.Context["density_start_slot"] = strconv.FormatUint(
				ledger.Density.Start.Slot,
				10,
			)
			s.Context["density_start_number"] = strconv.FormatUint(
				ledger.Density.Start.Number,
				10,
			)
			s.Context["density_end_slot"] = strconv.FormatUint(
				ledger.Density.End.Slot,
				10,
			)
			s.Context["density_end_number"] = strconv.FormatUint(
				ledger.Density.End.Number,
				10,
			)
		} else if s.Unavailable == "" {
			s.Unavailable = "selected-fragment density was unavailable"
		}
		if ledger.Density != nil &&
			ledger.Density.Source != "selected_fragment" {
			if err = add("ledger_density_"+ledger.Density.Source, "blocks/slot", "immutable_ledger_publication/"+ledger.Density.Source, s, at); err != nil {
				return nil, err
			}
			s.Lower, s.Upper = nil, nil
			s.Unavailable = "selected-fragment density unavailable for native source " + ledger.Density.Source
		}
		if err = add("ledger_selected_fragment_density", "blocks/slot", "immutable_ledger_publication", s, at); err != nil {
			return nil, err
		}
	}
	if node.GHCCollections != nil {
		host := map[uint64]GHCHostSnapshotLiveData{}
		for _, g := range node.GHCHostSnapshotLiveData {
			host[g.Collection] = g
		}
		utc := map[uint64]GHCSnapshotLiveData{}
		for _, g := range node.GHCSnapshotLiveData {
			utc[g.Collection] = g
		}
		for i, g := range node.GHCCollections.Collections {
			if !g.Major {
				continue
			}
			s := sample(
				node.Name,
				g.Statistics.Sequence,
				fmt.Sprintf("ghc_major/%d", i),
				"unqualified",
				"native_ghc_heap_live_after_this_major_gc",
			)
			s.Context = map[string]string{
				"collection": strconv.Itoa(i),
				"major":      "true",
			}
			var at *HostMembership
			if h, ok := host[uint64(i)]; ok {
				at = h.Timing.Live
				if at != nil {
					s.Membership = at.Location
				}
				s.SnapshotRelation = h.SnapshotRelation
				s.IOSnapshotRelation = h.IOSnapshotRelation
				for _, sequence := range h.SnapshotCompletions {
					s.SnapshotCompletions = append(s.SnapshotCompletions, fmt.Sprintf("reference_snapshot/%q/%d", node.Name, sequence))
				}
				for _, sequence := range h.IOSnapshotCompletions {
					s.IOSnapshotCompletions = append(s.IOSnapshotCompletions, fmt.Sprintf("reference_snapshot/%q/%d", node.Name, sequence))
				}
			} else if u, ok := utc[uint64(i)]; ok && u.Timing.Live != nil {
				s.Membership = u.Timing.Live.Location
				s.SnapshotRelation = u.SnapshotRelation
				s.IOSnapshotRelation = u.IOSnapshotRelation
				for _, sequence := range u.SnapshotCompletions {
					s.SnapshotCompletions = append(s.SnapshotCompletions, fmt.Sprintf("reference_snapshot/%q/%d", node.Name, sequence))
				}
				for _, sequence := range u.IOSnapshotCompletions {
					s.IOSnapshotCompletions = append(s.IOSnapshotCompletions, fmt.Sprintf("reference_snapshot/%q/%d", node.Name, sequence))
				}
			}
			if g.LiveBytes == nil || g.LiveEvent == nil {
				s.Unavailable = "major collection has no own HEAP_LIVE observation"
			} else {
				s.Lower = scalarUint(*g.LiveBytes)
				s.Upper = s.Lower
			}
			if err := add("ghc_live_after_major_gc_bytes", "bytes", "native_major_gc_heap_live", s, at); err != nil {
				return nil, err
			}
		}
	}
	if err := reduceRuntimeAndSustainedDistributions(node, generation, window, wall, controller, add, result); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		g, ok := groups[key]
		if !ok || g == nil {
			return nil, errors.New("missing resource distribution group")
		}
		slices.SortFunc(
			g.Samples,
			func(a, b ResourceDistributionSample) int { return cmp.Compare(a.Item, b.Item) },
		)
		for _, f := range ioStandardCentiles() {
			q, err := BoundScalarWindowQuantile(
				g.Samples,
				f.Numerator,
				f.Denominator,
			)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", g.Metric, err)
			}
			g.Quantiles = append(g.Quantiles, q)
		}
		result.Groups = append(result.Groups, *g)
	}
	return result, nil
}
