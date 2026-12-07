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

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// UnavailableSamplerRead retains an attempted read without inventing heap,
// occupancy or counter values. The original journal retains the failed payload.
type UnavailableSamplerRead struct {
	Source      string      `json:"source"`
	Generation  uint64      `json:"generation"`
	Sequence    uint64      `json:"sequence"`
	Sampler     string      `json:"sampler"`
	ActionID    string      `json:"action_id"`
	Reason      string      `json:"reason"`
	Read        ReadBracket `json:"read"`
	ScheduledNS int64       `json:"scheduled_ns"`
	Location    string      `json:"location"`
}

func (n *resourceNodeCapture) unavailableRead(
	sampler, action, kind, reason string,
	sequence uint64,
	scheduled int64,
	read ReadBracket,
	window MeasurementWindow,
) (UnavailableSamplerRead, error) {
	var result UnavailableSamplerRead
	if action == "" || kind != "endpoint_absent" || reason == "" ||
		sequence == 0 ||
		n.plan.Mode != "managed" ||
		!n.plan.RequireNative ||
		n.native == nil ||
		read.StartNS < scheduled ||
		read.EndNS < read.StartNS {
		return result, errors.New(
			"unavailable sampler read lacks its managed lifecycle provenance",
		)
	}
	if err := n.native.Verify(); err != nil {
		return result, err
	}
	var declared *runtimeAction
	for i := range n.runtimeActions {
		a := &n.runtimeActions[i]
		if a.ID == action && (a.Kind == "restart" || a.Kind == "restore") {
			if declared != nil {
				return result, errors.New("duplicate unavailable-read action")
			}
			declared = a
		}
	}
	if declared == nil {
		return result, errors.New(
			"unavailable read names an undeclared disruption",
		)
	}
	if declared.AtNS < 0 || declared.TimeoutNS <= 0 ||
		declared.MaximumLatenessNS <= 0 ||
		declared.AtNS >= window.EndNS-window.StartNS ||
		declared.TimeoutNS > window.EndNS-window.StartNS-declared.AtNS {
		return result, errors.New("invalid unavailable-read action schedule")
	}
	var start, end *experiment.Record
	for _, row := range n.runtimeActionRows {
		switch row.Kind {
		case "action.start":
			var data struct {
				Action     runtimeAction `json:"action"`
				LatenessNS *int64        `json:"lateness_ns"`
			}
			if err := json.Unmarshal(row.Data, &data); err != nil {
				return result, err
			}
			if data.Action.ID != action {
				continue
			}
			if start != nil || data.Action != *declared ||
				data.LatenessNS == nil || *data.LatenessNS < 0 ||
				*data.LatenessNS > declared.MaximumLatenessNS ||
				row.ElapsedNS < window.StartNS+declared.AtNS ||
				row.ElapsedNS >= window.EndNS ||
				row.Source != n.plan.Process.Name ||
				row.Session != 0 {
				return result, errors.New(
					"unavailable-read action start differs from declaration",
				)
			}
			copyRow := row
			start = &copyRow
		case "action.end":
			var data struct {
				ID         string `json:"id"`
				Complete   bool   `json:"complete"`
				Error      string `json:"error"`
				DurationNS int64  `json:"duration_ns"`
			}
			if err := json.Unmarshal(row.Data, &data); err != nil {
				return result, err
			}
			if data.ID != action {
				continue
			}
			if end != nil || start == nil || !data.Complete ||
				data.Error != "" ||
				data.DurationNS <= 0 ||
				data.DurationNS > declared.TimeoutNS ||
				row.Source != n.plan.Process.Name ||
				row.Session != 0 {
				return result, errors.New(
					"unavailable read belongs to an unsuccessful lifecycle action",
				)
			}
			copyRow := row
			end = &copyRow
		}
	}
	if start == nil || end == nil || read.StartNS < start.ElapsedNS ||
		read.EndNS > end.ElapsedNS ||
		start.ElapsedNS >= end.ElapsedNS {
		return result, errors.New(
			"unavailable read is outside a completed lifecycle interval",
		)
	}
	if declared.Kind == "restart" {
		if _, err := qualifyRuntimeRestarts(n.runtimeActions, n.runtimeActionRows, n.result.Identity, n.native.SourceIDs(), window); err != nil {
			return result, err
		}
	}
	location := "boundary"
	switch {
	case read.StartNS >= window.StartNS && read.EndNS < window.EndNS:
		location = "inside"
	case read.EndNS < window.StartNS:
		location = "before"
	case read.StartNS >= window.EndNS:
		location = "after"
	}
	return UnavailableSamplerRead{
		Source:      n.plan.Process.Name,
		Generation:  n.plan.Process.Generation,
		Sequence:    sequence,
		Sampler:     sampler,
		ActionID:    action,
		Reason:      reason,
		Read:        read,
		ScheduledNS: scheduled,
		Location:    location,
	}, nil
}
