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
	"math"
	"reflect"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// RecordedGoRuntime retains exact raw diagnostics and source read uncertainty.
// Location classifies the whole read, without substituting collection time.
// RuntimeLifetime is nil when a scrape overlaps a verified planned re-exec.
type RecordedGoRuntime struct {
	RuntimeLifetime     *uint64                    `json:"runtime_lifetime"`
	RestartAction       string                     `json:"restart_action,omitempty"`
	LifetimeUnavailable string                     `json:"lifetime_unavailable,omitempty"`
	Sample              experiment.GoRuntimeSample `json:"sample"`
	Diagnostics         GoRuntimeDiagnostics       `json:"diagnostics"`
	Location            string                     `json:"location"`
	LatenessNS          int64                      `json:"lateness_ns"`
}

func (n *resourceNodeCapture) observeGoRuntime(row experiment.Record) error {
	plan := n.plan.GoRuntimeSampling
	if plan == nil || !n.plan.Endpoint.IsDingo || n.goRuntimeFinal {
		return errors.New("undeclared or finalized Go runtime sampler")
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	switch row.Kind {
	case "go_runtime.sampler.start":
		if err := requiredResourceFields(row.Data, "plan", "controller_elapsed_ns"); err != nil {
			return err
		}
		var data struct {
			Plan    experiment.GoRuntimeSampling `json:"plan"`
			StartNS int64                        `json:"controller_elapsed_ns"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return err
		}
		if n.goRuntimeStart != nil || data.Plan != *plan || data.StartNS < 0 ||
			data.StartNS > row.ElapsedNS {
			return errors.New("invalid Go runtime sampler declaration")
		}
		n.goRuntimeStart = &data.StartNS
	case "go_runtime.sample":
		if err := requiredResourceFields(row.Data, "identity", "sequence", "address", "scheduled_ns", "read_start_ns", "read_end_ns", "complete"); err != nil {
			return err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(row.Data, &fields); err != nil {
			return err
		}
		if _, present := fields["exposition"]; !present {
			return errors.New("resource recording lacks exposition")
		}
		var sample experiment.GoRuntimeSample
		if err := json.Unmarshal(row.Data, &sample); err != nil {
			return err
		}
		index := int64(len(n.goRuntimeSamples))
		if n.goRuntimeStart == nil ||
			index > (math.MaxInt64-*n.goRuntimeStart)/plan.PeriodNS ||
			sample.Sequence != uint64(index)+1 ||
			sample.Address != plan.Address ||
			!reflect.DeepEqual(
				sample.Identity,
				n.result.Identity,
			) ||
			(sample.Complete && (sample.Error != "" || sample.UnavailableAction != "" || sample.UnavailableKind != "")) ||
			(!sample.Complete && (sample.Error == "" || sample.UnavailableAction == "" || sample.UnavailableKind != "endpoint_absent")) ||
			sample.ScheduledNS != *n.goRuntimeStart+index*plan.PeriodNS ||
			sample.ReadStartNS < sample.ScheduledNS ||
			sample.ReadEndNS < sample.ReadStartNS ||
			sample.ReadEndNS > row.ElapsedNS ||
			sample.ReadEndNS-sample.ReadStartNS > plan.ReadTimeoutNS ||
			(sample.Complete && len(sample.Exposition) == 0) ||
			int64(len(sample.Exposition)) > plan.MaximumBytes ||
			index > 0 &&
				sample.ReadStartNS < n.goRuntimeSamples[index-1].ReadEndNS {
			return errors.New(
				"go runtime sample differs from its identity, order, schedule or read budget",
			)
		}
		n.goRuntimeSamples = append(n.goRuntimeSamples, sample)
	case "go_runtime.sampler.final":
		if err := requiredResourceFields(row.Data, "samples", "complete"); err != nil {
			return err
		}
		var data struct {
			Samples  uint64 `json:"samples"`
			Complete bool   `json:"complete"`
			Error    string `json:"error"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return err
		}
		if n.goRuntimeStart == nil || !data.Complete || data.Error != "" ||
			data.Samples == 0 ||
			data.Samples != uint64(len(n.goRuntimeSamples)) {
			return errors.New("incomplete Go runtime sampler population")
		}
		n.goRuntimeFinal = true
	}
	return nil
}

func (n *resourceNodeCapture) finishGoRuntime(window MeasurementWindow) error {
	if n.plan.GoRuntimeSampling == nil {
		return nil
	}
	if !n.goRuntimeFinal {
		return errors.New("missing completed Go runtime sampler")
	}
	var sources []string
	if n.native != nil || n.plan.RequireNative ||
		len(n.runtimeActions) > 0 || len(n.runtimeActionRows) > 0 {
		if n.native == nil {
			return errors.New(
				"runtime lifecycle evidence requires a complete native source",
			)
		}
		if err := n.native.Verify(); err != nil {
			return err
		}
		sources = n.native.SourceIDs()
	}
	restarts, err := qualifyRuntimeRestarts(
		n.runtimeActions,
		n.runtimeActionRows,
		n.result.Identity,
		sources,
		window,
	)
	if err != nil {
		return err
	}
	n.result.GoRuntimeRestarts = restarts
	inside := 0
	var previous *GoRuntimeDiagnostics
	var previousLifetime *uint64
	var version string
	for _, sample := range n.goRuntimeSamples {
		if !sample.Complete {
			if len(sample.Exposition) != 0 {
				return errors.New(
					"absent endpoint returned an unexpected metrics payload",
				)
			}
			unavailable, err := n.unavailableRead(
				"go_runtime",
				sample.UnavailableAction,
				sample.UnavailableKind,
				sample.Error,
				sample.Sequence,
				sample.ScheduledNS,
				ReadBracket{
					StartNS: sample.ReadStartNS,
					EndNS:   sample.ReadEndNS,
				},
				window,
			)
			if err != nil {
				return err
			}
			n.result.UnavailableSamplerReads = append(
				n.result.UnavailableSamplerReads,
				unavailable,
			)
			continue
		}
		diagnostics, err := DecodeGoRuntime(sample.Exposition)
		if err != nil {
			return err
		}
		lifetime, restartAction := runtimeSampleLifetime(sample, restarts)
		if version != "" && diagnostics.Version != version {
			return errors.New(
				"go runtime version changed for the attested executable",
			)
		}
		version = diagnostics.Version
		if lifetime != nil && previousLifetime != nil &&
			*lifetime == *previousLifetime &&
			previous != nil &&
			(diagnostics.AllocatedBytesTotal < previous.AllocatedBytesTotal || diagnostics.GCCount < previous.GCCount || diagnostics.GCDurationSecondsSum < previous.GCDurationSecondsSum || diagnostics.LastGCUnixSeconds < previous.LastGCUnixSeconds) {
			return errors.New(
				"go runtime cumulative counter decreased within one verified runtime lifetime",
			)
		}
		previous = &diagnostics
		previousLifetime = lifetime
		unavailable := ""
		if lifetime == nil {
			unavailable = "scrape overlaps a verified restart; runtime lifetime is unknown"
		}
		location := "boundary"
		switch {
		case sample.ReadStartNS >= window.StartNS && sample.ReadEndNS < window.EndNS:
			location = "inside"
			inside++
		case sample.ReadEndNS < window.StartNS:
			location = "before"
		case sample.ReadStartNS >= window.EndNS:
			location = "after"
		}
		n.result.GoRuntime = append(
			n.result.GoRuntime,
			RecordedGoRuntime{
				RuntimeLifetime:     lifetime,
				RestartAction:       restartAction,
				LifetimeUnavailable: unavailable,
				Sample:              sample,
				Diagnostics:         diagnostics,
				Location:            location,
				LatenessNS:          sample.ReadStartNS - sample.ScheduledNS,
			},
		)
	}
	if inside == 0 {
		return errors.New(
			"no complete Go runtime read inside measurement window",
		)
	}
	return nil
}
