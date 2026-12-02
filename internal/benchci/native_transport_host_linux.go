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
	"errors"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeTransportHostTiming preserves the native phase independently of
// shared-host window qualification. Missing event timestamps stay explicit;
// they cannot supply a fabricated boundary or elapsed time.
type NativeTransportHostTiming struct {
	Kind            string               `json:"kind"`
	Source          string               `json:"source"`
	Sequence        uint64               `json:"sequence"`
	Session         uint64               `json:"session,string"`
	Request         uint64               `json:"request,string"`
	Receive         uint64               `json:"receive,string"`
	Phase           NativeTransportPhase `json:"phase"`
	From            *HostMembership      `json:"from"`
	To              *HostMembership      `json:"to"`
	FromUnavailable string               `json:"from_unavailable"`
	ToUnavailable   string               `json:"to_unavailable"`
	Inside          bool                 `json:"inside"`
}

// QualifyNativeTransportHost classifies every request, body and frame phase.
// Its caller must attest that the node shares the model's boot/time namespace.
// Native durations are copied from measured offsets, never recalculated from
// UTC-formatted timestamps or window membership.
func QualifyNativeTransportHost(
	analysis *NativeTransportAnalysis,
	model HostClockModel,
	window HostWindow,
) ([]NativeTransportHostTiming, error) {
	if analysis == nil {
		return nil, errors.New("missing native transport analysis")
	}
	var rows []NativeTransportHostTiming
	add := func(kind string, o experiment.NativeObservation, session, request, receive uint64, phases []NativeTransportPhase) {
		for _, phase := range phases {
			row := NativeTransportHostTiming{
				Kind:     kind,
				Source:   o.Source,
				Sequence: o.Sequence,
				Session:  session,
				Request:  request,
				Receive:  receive,
				Phase:    phase,
			}
			occurrence := func(name string) (*HostMembership, string) {
				for _, event := range o.Events {
					if event.Name == name {
						membership, err := model.Occurrence(
							event.UTC,
							event.UTC,
							window,
						)
						if err != nil {
							return nil, err.Error()
						}
						return &membership, ""
					}
				}
				return nil, "native event boundary was not observed"
			}
			row.From, row.FromUnavailable = occurrence(phase.From)
			row.To, row.ToUnavailable = occurrence(phase.To)
			row.Inside = row.From != nil && row.To != nil &&
				row.From.Location == "inside" &&
				row.To.Location == "inside"
			rows = append(rows, row)
		}
	}
	for _, request := range analysis.Requests {
		add(
			"request",
			request.Observation,
			request.Session,
			request.Request,
			0,
			request.Phases,
		)
	}
	for _, population := range [][]NativeBodyReceive{analysis.Bodies, analysis.Frames} {
		for _, receive := range population {
			kind := "body"
			if receive.CompressedFrame {
				kind = "compressed_frame"
			}
			add(
				kind,
				receive.Observation,
				receive.Session,
				receive.Request,
				receive.Receive,
				receive.Phases,
			)
		}
	}
	return rows, nil
}
