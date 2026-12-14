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

package experiment

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/prometheus/procfs"
	"golang.org/x/sys/unix"
)

// ClockQuality is the kernel's read-only NTP discipline report at collection.
// Unsynchronized samples cannot qualify UTC/slot-relative measurements. They
// do not invalidate durations measured within one monotonic process clock.
type ClockQuality struct {
	At            time.Time `json:"at"`
	Synchronized  bool      `json:"synchronized"`
	UncertaintyNS int64     `json:"uncertainty_ns"`
	Status        int32     `json:"status"`
	Error         string    `json:"error,omitempty"`
}

// ReadClockQuality records the actual kernel bound, including syscall latency.
func ReadClockQuality() ClockQuality {
	before := time.Now()
	var tx unix.Timex
	state, err := unix.Adjtimex(&tx)
	after := time.Now()
	q := ClockQuality{At: after.UTC(), Status: tx.Status, Error: errorText(err)}
	q.UncertaintyNS = int64(tx.Maxerror)*1000 + after.Sub(before).Nanoseconds()
	q.Synchronized = err == nil && state == unix.TIME_OK &&
		tx.Status&(unix.STA_UNSYNC|unix.STA_CLOCKERR) == 0 &&
		tx.Maxerror >= 0
	return q
}

// ResourceSample measures one actual process generation. Node and collector
// samples retain separate identities and populations.
// CPUSeconds and I/O are cumulative counters; RSSBytes and OSThreads are gauges.
type ResourceSample struct {
	Identity       ProcessIdentity `json:"identity"`
	Scheduled      time.Time       `json:"scheduled"`
	At             time.Time       `json:"at"`
	ElapsedNS      int64           `json:"elapsed_ns"`
	IntervalNS     int64           `json:"interval_ns"`
	ReadNS         int64           `json:"read_ns"`
	CounterStartNS int64           `json:"counter_start_ns"`
	CounterEndNS   int64           `json:"counter_end_ns"`
	CPUSeconds     float64         `json:"cpu_seconds"`
	RSSBytes       uint64          `json:"rss_bytes"`
	OSThreads      int             `json:"os_threads"`
	ReadBytes      uint64          `json:"read_bytes"`
	WriteBytes     uint64          `json:"write_bytes"`
	ReadChars      uint64          `json:"read_chars"`
	WriteChars     uint64          `json:"write_chars"`
	Clock          ClockQuality    `json:"clock"`
	HostClock      *HostClockPair  `json:"host_clock"`
	Error          string          `json:"error,omitempty"`
}

// samplingClock supplies the time base for the sampler's deadline and
// interval checks. Kernel clock-quality and host-clock reads stay on the real
// clocks because they report the host, not the sampling grid.
type samplingClock interface {
	Now() time.Time
	// Wait blocks for d and reports whether ctx was cancelled meanwhile. A
	// cancelled wait still runs to completion so the grid read stays on time.
	Wait(ctx context.Context, d time.Duration) bool
}

type realSamplingClock struct{}

func (realSamplingClock) Now() time.Time { return time.Now() }

func (realSamplingClock) Wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	select {
	case <-ctx.Done():
		<-timer.C
		return true
	case <-timer.C:
		return false
	}
}

// ReadResources brackets procfs reads with generation checks. Sampling latency,
// missed deadlines and inaccessible counters are retained as quality failures.
func ReadResources(
	p *Process,
	scheduled, start time.Time,
	previous *ResourceSample,
) (ResourceSample, error) {
	return readResources(realSamplingClock{}, p, scheduled, start, previous)
}

func readResources(
	clock samplingClock,
	p *Process,
	scheduled, start time.Time,
	previous *ResourceSample,
) (ResourceSample, error) {
	begin := clock.Now()
	hostClock := ReadHostClockPair()
	s := ResourceSample{
		Identity:  p.Identity,
		Scheduled: scheduled.UTC(),
		At:        begin.UTC(),
		ElapsedNS: begin.Sub(start).Nanoseconds(),
		Clock:     ReadClockQuality(),
		HostClock: &hostClock,
	}
	read := func() error {
		if err := p.Alive(); err != nil {
			return err
		}
		proc, err := procfs.NewProc(p.Identity.PID)
		if err != nil {
			return err
		}
		s.CounterStartNS = clock.Now().Sub(start).Nanoseconds()
		defer func() {
			end := clock.Now()
			s.At = end.UTC()
			s.ElapsedNS = end.Sub(start).Nanoseconds()
			s.CounterEndNS = s.ElapsedNS
		}()
		stat, err := proc.Stat()
		if err != nil {
			return err
		}
		io, err := proc.IO()
		if err != nil {
			return err
		}
		if stat.Starttime != p.Identity.StartTicks || stat.RSS <= 0 ||
			stat.NumThreads < 1 {
			return errors.New("invalid daemon generation or resource counters")
		}
		pageSize := os.Getpagesize()
		if pageSize <= 0 {
			return errors.New("invalid kernel page size")
		}
		s.CPUSeconds = stat.CPUTime()
		s.RSSBytes = uint64(stat.RSS) * uint64(pageSize)
		s.OSThreads = stat.NumThreads
		s.ReadBytes = io.ReadBytes
		s.WriteBytes = io.WriteBytes
		s.ReadChars = io.RChar
		s.WriteChars = io.WChar
		return p.Alive()
	}
	err := read()
	if hostClock.Error != "" {
		err = errors.Join(
			err,
			fmt.Errorf("paired host clock: %s", hostClock.Error),
		)
	}
	s.ReadNS = clock.Now().Sub(begin).Nanoseconds()
	if begin.Sub(scheduled) < 0 ||
		begin.Sub(scheduled) > 100*time.Millisecond ||
		s.CounterEndNS-scheduled.Sub(start).
			Nanoseconds() >
			int64(
				100*time.Millisecond,
			) ||
		s.ReadNS > int64(100*time.Millisecond) {
		err = errors.Join(
			err,
			errors.New("resource sampling missed 1000ms +/-10% deadline"),
		)
	}
	if previous != nil {
		s.IntervalNS = s.CounterEndNS - previous.CounterEndNS
		err = errors.Join(err, resourceIntervalError(*previous, s))
	}
	s.Error = errorText(err)
	return s, err
}

func resourceIntervalError(previous, current ResourceSample) error {
	// Every kernel observation lies inside its read bracket. Bound the
	// interval for every possible pair, rather than only collector starts.
	minimum := current.CounterStartNS - previous.CounterEndNS
	maximum := current.CounterEndNS - previous.CounterStartNS
	if previous.CounterStartNS < 0 ||
		current.CounterStartNS < previous.CounterEndNS ||
		previous.CounterStartNS > previous.CounterEndNS ||
		current.CounterStartNS > current.CounterEndNS ||
		minimum < int64(900*time.Millisecond) ||
		maximum > int64(1100*time.Millisecond) {
		return errors.New(
			"resource counter observation interval outside 1000ms +/-10%",
		)
	}
	return nil
}

// SampleResources takes an initial baseline, then samples on a fixed one-second
// grid. It never stretches the interval to hide collector interference. A
// requested shutdown completes the next grid read before the owner stops the
// process. All failed samples remain in raw data.
func SampleResources(
	ctx context.Context,
	p *Process,
	j *Journal,
	requireUTC bool,
	maxUncertainty time.Duration,
) (resultErr error) {
	return sampleResources(
		realSamplingClock{}, ctx, p, j, requireUTC, maxUncertainty,
	)
}

func sampleResources(
	clock samplingClock,
	ctx context.Context,
	p *Process,
	j *Journal,
	requireUTC bool,
	maxUncertainty time.Duration,
) (resultErr error) {
	start := clock.Now()
	if err := j.Append(p.Spec.Name, p.Spec.Generation, "resource.sampler.start", start, map[string]any{"controller_elapsed_ns": start.Sub(j.start).Nanoseconds(), "period_ns": int64(time.Second), "tolerance_ns": int64(100 * time.Millisecond)}); err != nil {
		return err
	}
	var samples uint64
	defer func() {
		stopped := time.Now()
		resultErr = errors.Join(
			resultErr,
			j.Append(
				p.Spec.Name,
				p.Spec.Generation,
				"resource.sampler.final",
				stopped,
				map[string]any{
					"samples": samples, "controller_elapsed_ns": stopped.Sub(j.start).Nanoseconds(),
					"complete": resultErr == nil, "error": errorText(resultErr),
				},
			),
		)
	}()
	var previous *ResourceSample
	for n := int64(0); ; n++ {
		scheduled := start.Add(time.Duration(n) * time.Second)
		closing := false
		if wait := scheduled.Sub(clock.Now()); wait > 0 {
			closing = clock.Wait(ctx, wait)
		}
		closing = closing || ctx.Err() != nil
		s, err := readResources(clock, p, scheduled, start, previous)
		previous = &s
		if requireUTC &&
			(!s.Clock.Synchronized || s.Clock.UncertaintyNS <= 0 || maxUncertainty <= 0 || s.Clock.UncertaintyNS > int64(maxUncertainty)) {
			err = errors.Join(
				err,
				fmt.Errorf("unqualified UTC clock: %+v", s.Clock),
			)
			s.Error = errorText(err)
		}
		if writeErr := j.Append(p.Spec.Name, p.Spec.Generation, "resource.sample", time.Time{}, s); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		samples++
		if err != nil {
			return err
		}
		if closing {
			return nil
		}
	}
}
