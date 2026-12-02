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
	"reflect"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

type runtimeAction struct {
	ID                string  `json:"id"`
	Node              string  `json:"node"`
	Kind              string  `json:"kind"`
	AtNS              int64   `json:"at_ns"`
	AtSlot            *uint64 `json:"at_slot,omitempty"`
	EverySlots        uint64  `json:"every_slots,omitempty"`
	TimeoutNS         int64   `json:"timeout_ns"`
	MaximumLatenessNS int64   `json:"maximum_lateness_ns"`
	BarkURL           string  `json:"bark_url"`
	MinimumMempool    uint32  `json:"minimum_mempool"`
	SnapshotDirectory string  `json:"snapshot_directory,omitempty"`
	SnapshotFrom      string  `json:"snapshot_from,omitempty"`
}

// GoRuntimeRestart bounds a verified planned re-exec of the same kernel process.
// Scrapes overlapping this interval retain values but have unknown runtime
// membership. Kernel CPU and I/O counters remain continuous across this interval.
type GoRuntimeRestart struct {
	ActionID      string   `json:"action_id"`
	StartNS       int64    `json:"start_ns"`
	EndNS         int64    `json:"end_ns"`
	StartSequence uint64   `json:"start_sequence"`
	EndSequence   uint64   `json:"end_sequence"`
	BeforeSources []string `json:"before_sources"`
	AfterSources  []string `json:"after_sources"`
}

func qualifyRuntimeRestarts(
	actions []runtimeAction,
	rows []experiment.Record,
	identity experiment.ProcessIdentity,
	sources []string,
	window MeasurementWindow,
) ([]GoRuntimeRestart, error) {
	declared := make(map[string]runtimeAction)
	for _, a := range actions {
		if a.Kind != "restart" {
			continue
		}
		if a.ID == "" || declared[a.ID].ID != "" || a.AtNS < 0 ||
			a.TimeoutNS <= 0 || a.MaximumLatenessNS <= 0 ||
			a.AtNS >= window.EndNS-window.StartNS ||
			a.TimeoutNS > window.EndNS-window.StartNS-a.AtNS {
			return nil, errors.New("invalid runtime restart declaration")
		}
		declared[a.ID] = a
	}
	var result []GoRuntimeRestart
	var active *GoRuntimeRestart
	var planned runtimeAction
	accepted, ready, witnessed := false, false, false
	completed := make(map[string]bool)
	for _, row := range rows {
		if row.Session != 0 {
			return nil, errors.New(
				"runtime restart lacks controller provenance",
			)
		}
		switch row.Kind {
		case "action.start":
			if err := requiredResourceFields(row.Data, "action", "lateness_ns"); err != nil {
				return nil, err
			}
			var data struct {
				Action     runtimeAction `json:"action"`
				LatenessNS int64         `json:"lateness_ns"`
			}
			if err := json.Unmarshal(row.Data, &data); err != nil {
				return nil, err
			}
			if data.Action.Kind != "restart" {
				if active != nil {
					return nil, errors.New(
						"overlapping runtime lifecycle actions",
					)
				}
				continue
			}
			planned = declared[data.Action.ID]
			if active != nil || planned.ID == "" || completed[planned.ID] ||
				data.Action != planned || row.Source != planned.Node ||
				data.LatenessNS < 0 || data.LatenessNS > planned.MaximumLatenessNS ||
				row.ElapsedNS < window.StartNS+planned.AtNS ||
				row.ElapsedNS >= window.EndNS {
				return nil, errors.New(
					"runtime restart differs from its declared action",
				)
			}
			if len(result) > 0 && row.ElapsedNS <= result[len(result)-1].EndNS {
				return nil, errors.New("unordered runtime restart intervals")
			}
			active = &GoRuntimeRestart{
				ActionID:      planned.ID,
				StartNS:       row.ElapsedNS,
				StartSequence: row.Sequence,
			}
			accepted, ready, witnessed = false, false, false
		case "restart.accepted", "restart.ready", "restart.native_lifetimes":
			if active == nil || row.Source != planned.Node ||
				row.ElapsedNS < active.StartNS {
				return nil, errors.New("unattributed runtime restart evidence")
			}
			switch row.Kind {
			case "restart.accepted":
				var data struct {
					EffectiveTimeout string    `json:"effectiveTimeout"`
					Deadline         time.Time `json:"deadline"`
				}
				if err := json.Unmarshal(row.Data, &data); err != nil {
					return nil, err
				}
				timeout, err := time.ParseDuration(data.EffectiveTimeout)
				if err != nil || timeout <= 0 ||
					int64(timeout) > planned.TimeoutNS ||
					data.Deadline.IsZero() {
					return nil, errors.New("invalid accepted restart deadline")
				}
				if accepted || ready || witnessed {
					return nil, errors.New(
						"duplicate or reordered restart acceptance",
					)
				}
				accepted = true
			case "restart.ready":
				var data struct {
					State string `json:"state"`
				}
				if err := json.Unmarshal(row.Data, &data); err != nil {
					return nil, err
				}
				if !accepted || ready || witnessed ||
					data.State != "LIFECYCLE_STATE_RUNNING" {
					return nil, errors.New(
						"runtime restart lacks a running daemon",
					)
				}
				ready = true
			case "restart.native_lifetimes":
				var data struct {
					Before   []string                   `json:"before"`
					After    []string                   `json:"after"`
					Identity experiment.ProcessIdentity `json:"process_identity"`
				}
				if err := json.Unmarshal(row.Data, &data); err != nil {
					return nil, err
				}
				if !ready || witnessed ||
					!reflect.DeepEqual(data.Identity, identity) ||
					len(data.Before) == 0 ||
					len(data.After) != len(data.Before)+1 ||
					!slices.IsSorted(data.Before) ||
					!slices.IsSorted(data.After) {
					return nil, errors.New(
						"runtime restart lifetime or process identity mismatch",
					)
				}
				for i, source := range data.After {
					if source == "" || i > 0 && source == data.After[i-1] ||
						!slices.Contains(sources, source) {
						return nil, errors.New(
							"restart source lacks complete native capture",
						)
					}
				}
				for i, source := range data.Before {
					if source == "" || i > 0 && source == data.Before[i-1] ||
						!slices.Contains(data.After, source) {
						return nil, errors.New(
							"restart lost or duplicated its earlier source",
						)
					}
				}
				if len(result) == 0 {
					if len(data.Before) != 1 {
						return nil, errors.New(
							"unaccounted initial runtime lifetimes",
						)
					}
				} else if !slices.Equal(data.Before, result[len(result)-1].AfterSources) {
					return nil, errors.New("runtime restarts have disconnected source histories")
				}
				active.BeforeSources, active.AfterSources = data.Before, data.After
				witnessed = true
			}
		case "action.end":
			var data struct {
				ID         string `json:"id"`
				Complete   bool   `json:"complete"`
				Error      string `json:"error"`
				DurationNS int64  `json:"duration_ns"`
			}
			if err := json.Unmarshal(row.Data, &data); err != nil {
				return nil, err
			}
			if active == nil {
				if declared[data.ID].ID != "" {
					return nil, errors.New(
						"runtime restart ended without its start",
					)
				}
				continue
			}
			if data.ID != active.ActionID || row.Source != planned.Node || !data.Complete ||
				data.Error != "" || !witnessed ||
				row.ElapsedNS <= active.StartNS ||
				row.ElapsedNS > window.EndNS ||
				data.DurationNS <= 0 ||
				data.DurationNS > planned.TimeoutNS {
				return nil, errors.New(
					"runtime restart did not complete its verified boundary",
				)
			}
			active.EndNS, active.EndSequence = row.ElapsedNS, row.Sequence
			result = append(result, *active)
			completed[active.ActionID] = true
			active = nil
		}
	}
	if active != nil || len(completed) != len(declared) ||
		len(result) == 0 && len(sources) > 1 ||
		len(result) > 0 &&
			!slices.Equal(result[len(result)-1].AfterSources, sources) {
		return nil, errors.New(
			"incomplete or unaccounted runtime restart history",
		)
	}
	return result, nil
}

func runtimeSampleLifetime(
	sample experiment.GoRuntimeSample,
	restarts []GoRuntimeRestart,
) (*uint64, string) {
	lifetime := uint64(1)
	for _, restart := range restarts {
		if sample.ReadEndNS < restart.StartNS {
			break
		}
		if sample.ReadStartNS <= restart.EndNS {
			return nil, restart.ActionID
		}
		lifetime++
	}
	return &lifetime, ""
}
