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
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"
)

// MeasurementWindow is half-open and uses the controller journal's monotonic
// origin. Counter reads at EndNS can close an interval; events at EndNS are out.
type MeasurementWindow struct {
	StartNS int64 `json:"start_ns"`
	EndNS   int64 `json:"end_ns"`
}

func (w MeasurementWindow) valid() bool { return w.StartNS >= 0 && w.EndNS > w.StartNS }

// ReadBracket bounds the instant of a cumulative counter observation. It must
// not be replaced by the later instant at which a record reached the journal.
type ReadBracket struct {
	StartNS int64 `json:"start_ns"`
	EndNS   int64 `json:"end_ns"`
}

// ResourceIdentity binds counter arithmetic to one daemon and kernel lifetime.
// A re-exec retaining this identity does not reset kernel cumulative counters.
type ResourceIdentity struct {
	Source      string `json:"source"`
	Session     uint64 `json:"session"`
	BootID      string `json:"boot_id"`
	PID         int    `json:"pid"`
	StartTicks  uint64 `json:"start_ticks"`
	ImageSHA256 string `json:"image_sha256"`
}

// ResourceCounters retains exact byte counters alongside the procfs CPU value.
// Read times have already been translated through the sampler's journal anchor.
type ResourceCounters struct {
	Identity   ResourceIdentity `json:"identity"`
	Sequence   uint64           `json:"sequence"`
	Read       ReadBracket      `json:"read"`
	CPUSeconds float64          `json:"cpu_seconds"`
	ReadBytes  uint64           `json:"read_bytes"`
	WriteBytes uint64           `json:"write_bytes"`
	ReadChars  uint64           `json:"read_chars"`
	WriteChars uint64           `json:"write_chars"`
	RSSBytes   uint64           `json:"rss_bytes"`
	OSThreads  int              `json:"os_threads"`
}

// ByteRate retains the integer delta even when floating-point rate output
// cannot represent every byte in a very large counter difference.
type ByteRate struct {
	Delta          uint64  `json:"delta"`
	PerSecondLower float64 `json:"per_second_lower"`
	PerSecondUpper float64 `json:"per_second_upper"`
}

// ResourceInterval retains the actual accounting window and its read-time
// uncertainty. Location describes its relationship to the declared window;
// boundary intervals remain visible and are never prorated into that window.
type ResourceInterval struct {
	Before           ResourceCounters  `json:"before"`
	After            ResourceCounters  `json:"after"`
	Window           MeasurementWindow `json:"window"`
	Location         string            `json:"location"`
	MinimumElapsedNS int64             `json:"minimum_elapsed_ns"`
	MaximumElapsedNS int64             `json:"maximum_elapsed_ns"`
	CPUSeconds       float64           `json:"cpu_seconds"`
	CPUCoreLower     float64           `json:"cpu_core_lower"`
	CPUCoreUpper     float64           `json:"cpu_core_upper"`
	ReadBytes        ByteRate          `json:"read_bytes"`
	WriteBytes       ByteRate          `json:"write_bytes"`
	ReadChars        ByteRate          `json:"read_chars"`
	WriteChars       ByteRate          `json:"write_chars"`
}

// ReduceResourceInterval calculates whole-process CPU and I/O rates from two
// adjacent native observations. Every possible interval between the read
// brackets must meet the existing one-second +/-10 percent sampling contract.
func ReduceResourceInterval(
	before, after ResourceCounters,
	window MeasurementWindow,
) (ResourceInterval, error) {
	var result ResourceInterval
	id := before.Identity
	image, imageErr := hex.DecodeString(id.ImageSHA256)
	if !window.valid() || id.Source == "" || id.Session == 0 ||
		id.BootID == "" || id.PID <= 0 || id.StartTicks == 0 ||
		imageErr != nil || len(image) != 32 || id != after.Identity ||
		before.Sequence == 0 || after.Sequence <= before.Sequence {
		return result, errors.New(
			"invalid resource window, generation or source order",
		)
	}
	for _, sample := range []ResourceCounters{before, after} {
		var condition string
		switch {
		case sample.Read.StartNS < 0:
			condition = "negative read start"
		case sample.Read.EndNS < sample.Read.StartNS:
			condition = "read end precedes read start"
		case sample.Read.EndNS-sample.Read.StartNS > int64(100*time.Millisecond):
			condition = "read bracket exceeds 100ms"
		case math.IsNaN(sample.CPUSeconds) || math.IsInf(sample.CPUSeconds, 0):
			condition = "CPU seconds are not finite"
		case sample.CPUSeconds < 0:
			condition = "CPU seconds are negative"
		case sample.RSSBytes == 0:
			condition = "RSS bytes are zero"
		case sample.OSThreads <= 0:
			condition = "OS thread count is not positive"
		}
		if condition != "" {
			return result, fmt.Errorf(
				"invalid resource read bracket, counter or gauge: source %q sequence %d: %s",
				sample.Identity.Source,
				sample.Sequence,
				condition,
			)
		}
	}
	minimum := after.Read.StartNS - before.Read.EndNS
	maximum := after.Read.EndNS - before.Read.StartNS
	if minimum < int64(900*time.Millisecond) ||
		maximum > int64(1100*time.Millisecond) {
		return result, errors.New(
			"resource read interval outside one second +/-10 percent",
		)
	}
	if after.CPUSeconds < before.CPUSeconds ||
		after.ReadBytes < before.ReadBytes ||
		after.WriteBytes < before.WriteBytes ||
		after.ReadChars < before.ReadChars ||
		after.WriteChars < before.WriteChars {
		return result, errors.New("resource cumulative counter decreased")
	}
	location := "boundary"
	switch {
	case before.Read.StartNS >= window.StartNS && after.Read.EndNS <= window.EndNS:
		location = "inside"
	case after.Read.EndNS <= window.StartNS:
		location = "before"
	case before.Read.StartNS >= window.EndNS:
		location = "after"
	}
	minimumSeconds := float64(minimum) / float64(time.Second)
	maximumSeconds := float64(maximum) / float64(time.Second)
	byteRate := func(previous, current uint64) ByteRate {
		delta := current - previous
		return ByteRate{
			Delta:          delta,
			PerSecondLower: float64(delta) / maximumSeconds,
			PerSecondUpper: float64(delta) / minimumSeconds,
		}
	}
	cpu := after.CPUSeconds - before.CPUSeconds
	if math.IsInf(cpu/minimumSeconds, 0) {
		return result, errors.New("resource CPU rate overflows")
	}
	result = ResourceInterval{
		Before: before, After: after, Window: window, Location: location,
		MinimumElapsedNS: minimum, MaximumElapsedNS: maximum,
		CPUSeconds: cpu, CPUCoreLower: cpu / maximumSeconds, CPUCoreUpper: cpu / minimumSeconds,
		ReadBytes:  byteRate(before.ReadBytes, after.ReadBytes),
		WriteBytes: byteRate(before.WriteBytes, after.WriteBytes),
		ReadChars:  byteRate(before.ReadChars, after.ReadChars),
		WriteChars: byteRate(before.WriteChars, after.WriteChars),
	}
	return result, nil
}
