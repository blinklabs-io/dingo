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
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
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
// A terminal sample marks cumulative counters read from the retained zombie and
// explicitly carries the last live gauges, which Linux no longer exposes.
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
	Terminal       bool            `json:"terminal,omitempty"`
	GaugesCarried  bool            `json:"gauges_carried,omitempty"`
	Error          string          `json:"error,omitempty"`
}

type resourceSamplerFinalRequest struct {
	result chan error
}

// ResourceSamplerFinalizer requests one immediate counter read from the exact
// process generation without waiting for another grid tick. An opted-in
// pre-reap process supplies its terminal cumulative counters from the retained
// zombie generation and carries its last live gauges explicitly.
type ResourceSamplerFinalizer struct {
	requests chan resourceSamplerFinalRequest
	mu       sync.Mutex
	used     bool
}

// NewResourceSamplerFinalizer creates a single-use terminal counter request.
func NewResourceSamplerFinalizer() *ResourceSamplerFinalizer {
	return &ResourceSamplerFinalizer{
		requests: make(chan resourceSamplerFinalRequest),
	}
}

// Finalize requests the sampler's one terminal counter read and returns only
// after its resource.sampler.final record has also been appended.
func (f *ResourceSamplerFinalizer) Finalize(ctx context.Context) error {
	if f == nil || ctx == nil {
		return errors.New("resource sampler finalizer is incomplete")
	}
	f.mu.Lock()
	if f.used {
		f.mu.Unlock()
		return errors.New(
			"resource sampler final counter was requested more than once",
		)
	}
	f.used = true
	f.mu.Unlock()
	request := resourceSamplerFinalRequest{result: make(chan error, 1)}
	select {
	case f.requests <- request:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	select {
	case err := <-request.result:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// ReadResources brackets procfs reads with generation checks. Sampling latency,
// missed deadlines and inaccessible counters are retained as quality failures.
func ReadResources(
	p *Process,
	scheduled, start time.Time,
	previous *ResourceSample,
) (ResourceSample, error) {
	return readResources(p, scheduled, start, previous, false)
}

func readTerminalResources(
	ctx context.Context,
	p *Process,
	start time.Time,
	previous *ResourceSample,
) (ResourceSample, error) {
	if previous == nil {
		return ResourceSample{}, errors.New(
			"terminal resource counter lacks a live gauge sample",
		)
	}
	if err := p.AwaitTerminal(ctx); err != nil {
		return ResourceSample{}, err
	}
	return readResources(p, time.Now(), start, previous, true)
}

func readResources(
	p *Process,
	scheduled, start time.Time,
	previous *ResourceSample,
	terminal bool,
) (ResourceSample, error) {
	begin := time.Now()
	hostClock := ReadHostClockPair()
	s := ResourceSample{
		Identity:  p.Identity,
		Scheduled: scheduled.UTC(),
		At:        begin.UTC(),
		ElapsedNS: begin.Sub(start).Nanoseconds(),
		Clock:     ReadClockQuality(),
		HostClock: &hostClock,
		Terminal:  terminal,
	}
	read := func() error {
		if terminal {
			if err := p.verifyTerminalGeneration(); err != nil {
				return err
			}
		} else if err := p.Alive(); err != nil {
			return err
		}
		proc, err := procfs.NewProc(p.Identity.PID)
		if err != nil {
			return err
		}
		s.CounterStartNS = time.Since(start).Nanoseconds()
		defer func() {
			end := time.Now()
			s.At = end.UTC()
			s.ElapsedNS = end.Sub(start).Nanoseconds()
			s.CounterEndNS = s.ElapsedNS
		}()
		stat, err := proc.Stat()
		if err != nil {
			return err
		}
		var processIO resourceProcessIO
		if terminal {
			processIO, err = readTerminalProcessIO(p)
		} else {
			var observed procfs.ProcIO
			observed, err = proc.IO()
			processIO = resourceProcessIO{
				readBytes:  observed.ReadBytes,
				writeBytes: observed.WriteBytes,
				readChars:  observed.RChar,
				writeChars: observed.WChar,
			}
		}
		if err != nil {
			return err
		}
		if stat.Starttime != p.Identity.StartTicks ||
			terminal && stat.State != "Z" ||
			!terminal && (stat.State == "Z" || stat.RSS <= 0 || stat.NumThreads < 1) {
			return errors.New("invalid daemon generation or resource counters")
		}
		pageSize := os.Getpagesize()
		if pageSize <= 0 {
			return errors.New("invalid kernel page size")
		}
		s.CPUSeconds = stat.CPUTime()
		if terminal {
			s.RSSBytes = previous.RSSBytes
			s.OSThreads = previous.OSThreads
			s.GaugesCarried = true
		} else {
			// stat.RSS is validated positive for every live sample above.
			s.RSSBytes = uint64(stat.RSS) * uint64(pageSize) //nolint:gosec
			s.OSThreads = stat.NumThreads
		}
		s.ReadBytes = processIO.readBytes
		s.WriteBytes = processIO.writeBytes
		s.ReadChars = processIO.readChars
		s.WriteChars = processIO.writeChars
		if terminal {
			return p.verifyTerminalGeneration()
		}
		return p.Alive()
	}
	err := read()
	if hostClock.Error != "" {
		err = errors.Join(
			err,
			fmt.Errorf("paired host clock: %s", hostClock.Error),
		)
	}
	s.ReadNS = time.Since(begin).Nanoseconds()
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
	if previous != nil && !terminal {
		s.IntervalNS = s.CounterEndNS - previous.CounterEndNS
		err = errors.Join(err, resourceIntervalError(*previous, s))
	}
	s.Error = errorText(err)
	return s, err
}

type resourceProcessIO struct {
	readBytes  uint64
	writeBytes uint64
	readChars  uint64
	writeChars uint64
}

func readTerminalProcessIO(p *Process) (resourceProcessIO, error) {
	var result resourceProcessIO
	if p.terminalIO == nil {
		return result, errors.New("terminal process I/O handle is unavailable")
	}
	p.terminalIOMu.Lock()
	defer p.terminalIOMu.Unlock()
	if _, err := p.terminalIO.Seek(0, io.SeekStart); err != nil {
		return result, err
	}
	data, err := io.ReadAll(p.terminalIO)
	if err != nil {
		return result, err
	}
	values := make(map[string]uint64, 4)
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		name, raw, found := strings.Cut(line, ":")
		if !found {
			return result, errors.New("invalid terminal process I/O counter")
		}
		value, parseErr := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
		if parseErr != nil {
			return result, parseErr
		}
		values[name] = value
	}
	var ok bool
	for name, target := range map[string]*uint64{
		"read_bytes":  &result.readBytes,
		"write_bytes": &result.writeBytes,
		"rchar":       &result.readChars,
		"wchar":       &result.writeChars,
	} {
		*target, ok = values[name]
		if !ok {
			return result, fmt.Errorf(
				"terminal process I/O counter %q is unavailable",
				name,
			)
		}
	}
	return result, nil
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
		ctx,
		p,
		j,
		requireUTC,
		maxUncertainty,
		nil,
		nil,
	)
}

// SampleResourcesWithBaseline reports the first successfully recorded sample.
// The receiver must be buffered or ready because sampling cannot wait on its
// controller without invalidating the fixed cadence.
func SampleResourcesWithBaseline(
	ctx context.Context,
	p *Process,
	j *Journal,
	requireUTC bool,
	maxUncertainty time.Duration,
	baseline chan<- time.Time,
) (resultErr error) {
	if baseline == nil {
		return errors.New("resource sampler baseline receiver is nil")
	}
	return sampleResources(
		ctx,
		p,
		j,
		requireUTC,
		maxUncertainty,
		baseline,
		nil,
	)
}

// SampleResourcesWithFinalCounter records the fixed-grid baseline and cadence,
// then accepts one explicit final counter request. Ordinary processes must be
// alive; an opted-in pre-reap process supplies its retained terminal counters.
func SampleResourcesWithFinalCounter(
	ctx context.Context,
	p *Process,
	j *Journal,
	requireUTC bool,
	maxUncertainty time.Duration,
	baseline chan<- time.Time,
	finalizer *ResourceSamplerFinalizer,
) (resultErr error) {
	if baseline == nil || finalizer == nil {
		return errors.New(
			"resource sampler baseline or finalizer is nil",
		)
	}
	return sampleResources(
		ctx,
		p,
		j,
		requireUTC,
		maxUncertainty,
		baseline,
		finalizer,
	)
}

func sampleResources(
	ctx context.Context,
	p *Process,
	j *Journal,
	requireUTC bool,
	maxUncertainty time.Duration,
	baseline chan<- time.Time,
	finalizer *ResourceSamplerFinalizer,
) (resultErr error) {
	start := time.Now()
	if err := j.Append(p.Spec.Name, p.Spec.Generation, "resource.sampler.start", start, map[string]any{"controller_elapsed_ns": start.Sub(j.start).Nanoseconds(), "period_ns": int64(time.Second), "tolerance_ns": int64(100 * time.Millisecond)}); err != nil {
		return err
	}
	var samples uint64
	var finalRequest *resourceSamplerFinalRequest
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
		if finalRequest != nil {
			finalRequest.result <- resultErr
		}
	}()
	var previous *ResourceSample
	for n := int64(0); ; n++ {
		scheduled := start.Add(time.Duration(n) * time.Second)
		closing := false
		if request, ok := takeResourceSamplerFinalRequest(finalizer); ok {
			finalRequest = &request
			resultErr = recordResourceFinalCounter(
				ctx,
				p,
				j,
				start,
				previous,
				requireUTC,
				maxUncertainty,
			)
			return resultErr
		}
		if wait := time.Until(scheduled); wait > 0 {
			timer := time.NewTimer(wait)
			if finalizer == nil {
				select {
				case <-ctx.Done():
					closing = true
					<-timer.C
				case <-timer.C:
				}
			} else {
				select {
				case request := <-finalizer.requests:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					finalRequest = &request
					resultErr = recordResourceFinalCounter(
						ctx,
						p,
						j,
						start,
						previous,
						requireUTC,
						maxUncertainty,
					)
					return resultErr
				case <-ctx.Done():
					closing = true
					<-timer.C
				case <-timer.C:
					if request, ok := takeResourceSamplerFinalRequest(
						finalizer,
					); ok {
						finalRequest = &request
						resultErr = recordResourceFinalCounter(
							ctx,
							p,
							j,
							start,
							previous,
							requireUTC,
							maxUncertainty,
						)
						return resultErr
					}
				}
			}
		} else if finalizer != nil {
			if request, ok := takeResourceSamplerFinalRequest(finalizer); ok {
				finalRequest = &request
				resultErr = recordResourceFinalCounter(
					ctx,
					p,
					j,
					start,
					previous,
					requireUTC,
					maxUncertainty,
				)
				return resultErr
			}
		}
		closing = closing || ctx.Err() != nil
		s, err := ReadResources(p, scheduled, start, previous)
		if err != nil && p.Spec.WaitBeforeReap && finalizer != nil &&
			p.Alive() != nil {
			select {
			case request := <-finalizer.requests:
				finalRequest = &request
				resultErr = recordResourceFinalCounter(
					ctx,
					p,
					j,
					start,
					previous,
					requireUTC,
					maxUncertainty,
				)
				return resultErr
			case <-ctx.Done():
				return errors.Join(err, context.Cause(ctx))
			}
		}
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
		if samples == 1 && baseline != nil {
			select {
			case baseline <- s.At:
			default:
				return errors.New(
					"resource sampler baseline receiver is not ready",
				)
			}
		}
		if closing {
			return nil
		}
	}
}

func takeResourceSamplerFinalRequest(
	finalizer *ResourceSamplerFinalizer,
) (resourceSamplerFinalRequest, bool) {
	if finalizer == nil {
		return resourceSamplerFinalRequest{}, false
	}
	select {
	case request := <-finalizer.requests:
		return request, true
	default:
		return resourceSamplerFinalRequest{}, false
	}
}

func recordResourceFinalCounter(
	ctx context.Context,
	p *Process,
	j *Journal,
	start time.Time,
	previous *ResourceSample,
	requireUTC bool,
	maxUncertainty time.Duration,
) error {
	var sample ResourceSample
	var err error
	if p.Spec.WaitBeforeReap {
		sample, err = readTerminalResources(ctx, p, start, previous)
	} else {
		scheduled := time.Now()
		sample, err = ReadResources(p, scheduled, start, nil)
	}
	if requireUTC &&
		(!sample.Clock.Synchronized || sample.Clock.UncertaintyNS <= 0 ||
			maxUncertainty <= 0 ||
			sample.Clock.UncertaintyNS > int64(maxUncertainty)) {
		err = errors.Join(
			err,
			fmt.Errorf("unqualified UTC clock: %+v", sample.Clock),
		)
		sample.Error = errorText(err)
	}
	return errors.Join(
		err,
		j.Append(
			p.Spec.Name,
			p.Spec.Generation,
			"resource.final_counter",
			time.Time{},
			sample,
		),
	)
}
