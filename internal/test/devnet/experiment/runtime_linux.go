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
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"
)

// GoRuntimeSampling declares reads of the node's existing metrics endpoint.
// Address is a numeric local host:port verified against the daemon PID.
type GoRuntimeSampling struct {
	Address       string `json:"address"`
	PeriodNS      int64  `json:"period_ns"`
	ReadTimeoutNS int64  `json:"read_timeout_ns"`
	MaximumBytes  int64  `json:"maximum_bytes"`
}

// Validate rejects implicit destinations, read budgets and sampling schedules.
func (p GoRuntimeSampling) Validate() error {
	host, port, err := net.SplitHostPort(p.Address)
	ip, ipErr := netip.ParseAddr(host)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || ipErr != nil || portErr != nil || number == 0 ||
		ip.IsUnspecified() ||
		p.PeriodNS <= 0 ||
		p.ReadTimeoutNS <= 0 ||
		p.ReadTimeoutNS > p.PeriodNS ||
		p.MaximumBytes <= 0 ||
		p.MaximumBytes == math.MaxInt64 {
		return errors.New(
			"invalid Go runtime sampler endpoint, schedule or response budget",
		)
	}
	return nil
}

// GoRuntimeSample preserves the original Prometheus exposition and controller
// read bracket. Heap gauges describe scrape-time state, not live-after-major-GC.
type GoRuntimeSample struct {
	UnavailableAction string          `json:"unavailable_action,omitempty"`
	UnavailableKind   string          `json:"unavailable_kind,omitempty"`
	Identity          ProcessIdentity `json:"identity"`
	Sequence          uint64          `json:"sequence"`
	Address           string          `json:"address"`
	ScheduledNS       int64           `json:"scheduled_ns"`
	ReadStartNS       int64           `json:"read_start_ns"`
	ReadEndNS         int64           `json:"read_end_ns"`
	Exposition        []byte          `json:"exposition"`
	Complete          bool            `json:"complete"`
	Error             string          `json:"error,omitempty"`
}

func readGoRuntime(
	ctx context.Context,
	client *http.Client,
	plan GoRuntimeSampling,
) ([]byte, error) {
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		"http://"+plan.Address+"/metrics",
		nil,
	)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4")
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(
		io.LimitReader(response.Body, plan.MaximumBytes+1),
	)
	readErr = errors.Join(readErr, response.Body.Close())
	if response.StatusCode != http.StatusOK {
		readErr = errors.Join(
			readErr,
			errors.New("go metrics endpoint did not return HTTP 200"),
		)
	}
	if int64(len(raw)) > plan.MaximumBytes {
		readErr = errors.Join(
			readErr,
			errors.New(
				"go metrics exposition exceeds declared response budget",
			),
		)
	}
	return raw, readErr
}

// SampleGoRuntime records the daemon's existing Go collector without a runtime
// instrumentation change. Redirects and proxies cannot substitute another source.
func SampleGoRuntime(
	ctx context.Context,
	p *Process,
	plan GoRuntimeSampling,
	j *Journal,
	started chan<- time.Time,
	disruptions ...*SamplingDisruptions,
) (resultErr error) {
	availability, optionErr := samplingDisruption(disruptions)
	if optionErr != nil {
		return optionErr
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return errors.New("go runtime endpoint redirected") },
	}
	start := time.Now()
	if err := j.Append(p.Spec.Name, p.Spec.Generation, "go_runtime.sampler.start", start, map[string]any{"plan": plan, "controller_elapsed_ns": start.Sub(j.start).Nanoseconds()}); err != nil {
		return err
	}
	if started != nil {
		started <- start
	}
	var count uint64
	defer func() {
		resultErr = errors.Join(
			resultErr,
			j.Append(
				p.Spec.Name,
				p.Spec.Generation,
				"go_runtime.sampler.final",
				time.Time{},
				map[string]any{
					"samples":  count,
					"complete": resultErr == nil,
					"error":    errorText(resultErr),
				},
			),
		)
	}()
	for scheduled := start; ; scheduled = scheduled.Add(time.Duration(plan.PeriodNS)) {
		timer := time.NewTimer(max(time.Until(scheduled), 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		count++
		readStart := time.Now()
		sample := GoRuntimeSample{
			Identity:    p.Identity,
			Sequence:    count,
			Address:     plan.Address,
			ScheduledNS: scheduled.Sub(j.start).Nanoseconds(),
			ReadStartNS: readStart.Sub(j.start).Nanoseconds(),
		}
		readCtx, cancel := samplingReadContext(
			ctx,
			readStart,
			plan.ReadTimeoutNS,
		)
		err := p.VerifyEndpoint(readCtx, plan.Address)
		if err == nil {
			sample.Exposition, err = readGoRuntime(readCtx, client, plan)
			err = errors.Join(err, p.VerifyEndpoint(readCtx, plan.Address))
		}
		readEnd := time.Now()
		err = errors.Join(
			err,
			samplingReadBudgetError(readStart, readEnd, plan.ReadTimeoutNS),
		)
		cancel()
		sample.ReadEndNS = readEnd.Sub(j.start).Nanoseconds()
		sample.Complete, sample.Error = err == nil, errorText(err)
		if action := availability.unavailable(p, plan.Address, err); action != "" {
			sample.UnavailableAction, sample.UnavailableKind = action, "endpoint_absent"
		}
		if writeErr := j.Append(p.Spec.Name, p.Spec.Generation, "go_runtime.sample", time.Time{}, sample); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		if err != nil && sample.UnavailableAction == "" {
			return err
		}
	}
}
