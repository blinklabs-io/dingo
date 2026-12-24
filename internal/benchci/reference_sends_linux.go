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
	"fmt"
)

// ReferenceHeaderDispatch retains the trace enclosure around the protocol
// driver's handoff. It does not certify a socket write or peer receipt.
// Falling is emitted at Debug severity and omits risingEdge in the native log.
type ReferenceHeaderDispatch struct {
	Rising        *ReferenceObservation `json:"rising"`
	Falling       *ReferenceObservation `json:"falling"`
	Point         ReferencePoint        `json:"point"`
	Rollback      bool                  `json:"rollback"`
	Blocking      bool                  `json:"blocking"`
	Local         string                `json:"local"`
	Remote        string                `json:"remote"`
	DriverHandoff *HostMembership       `json:"driver_handoff_bounds"`
	Unavailable   string                `json:"unavailable"`
}

// ReduceReferenceHeaderDispatches pairs sequential enclosures within each
// actual thread, process generation and peer. Missing edges remain censored.
func ReduceReferenceHeaderDispatches(
	node NodeResources,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceHeaderDispatch, error) {
	var rows []ReferenceHeaderDispatch
	pending := map[string]int{}
	seen := map[string]bool{}
	for _, observation := range node.Reference {
		o := observation
		if o.Namespace != "ChainSync.ServerHeader.Update" {
			continue
		}
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 ||
			o.UTC.IsZero() {
			return nil, errors.New(
				"reference header dispatch lacks its source identity",
			)
		}
		id := fmt.Sprintf("%s/%d/%d", o.Source, o.Generation, o.Sequence)
		if seen[id] {
			return nil, errors.New(
				"duplicate reference header dispatch observation",
			)
		}
		seen[id] = true
		row := ReferenceHeaderDispatch{}
		raw, forward := o.Fields["addBlock"]
		rollbackRaw, rollback := o.Fields["rollBackTo"]
		if forward == rollback {
			return nil, errors.New(
				"reference header dispatch lacks one direction",
			)
		}
		row.Rollback = rollback
		if rollback {
			raw = rollbackRaw
		}
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, err
		}
		point, err := ParseReferenceTracePoint(text)
		if err != nil {
			return nil, err
		}
		if forward && point.Genesis {
			return nil, errors.New(
				"reference forward dispatch cannot announce origin",
			)
		}
		row.Point = point
		if err := json.Unmarshal(o.Fields["blockingRead"], &row.Blocking); err != nil {
			return nil, err
		}
		rising := false
		if raw, ok := o.Fields["risingEdge"]; ok {
			if err := json.Unmarshal(raw, &rising); err != nil || !rising {
				return nil, errors.New(
					"reference rising edge must use its native true marker",
				)
			}
		}
		if rising {
			row.Rising = &o
		} else {
			row.Falling = &o
		}
		local, remote, err := referenceFetchPeer(o)
		if err != nil || o.Thread == "" {
			row.Unavailable = "header dispatch lacks both peer endpoints or its thread incarnation"
			rows = append(rows, row)
			continue
		}
		row.Local, row.Remote = local, remote
		key := fmt.Sprintf(
			"%s/%d/%s/%s/%s",
			o.Source,
			o.Generation,
			o.Thread,
			local,
			remote,
		)
		if rising {
			row.Unavailable = "header dispatch has no observed falling edge"
			pending[key] = len(rows)
			rows = append(rows, row)
			continue
		}
		index, ok := pending[key]
		if !ok {
			row.Unavailable = "header dispatch has no observed rising edge"
			rows = append(rows, row)
			continue
		}
		delete(pending, key)
		if rows == nil {
			return nil, errors.New(
				"paired reference dispatch lacks its recorded rising edge",
			)
		}
		start := &rows[index]
		if start.Point != row.Point || start.Rollback != row.Rollback ||
			start.Blocking != row.Blocking {
			return nil, errors.New(
				"reference header dispatch changes point or direction within one enclosure",
			)
		}
		if o.Sequence <= start.Rising.Sequence {
			return nil, errors.New(
				"reference header dispatch has reversed source order",
			)
		}
		start.Falling = &o
		start.Unavailable = "paired common-host clock is unavailable"
		if model == nil || window == nil ||
			node.Identity.BootID != model.BootID ||
			node.Identity.TimeNamespace != model.TimeNamespace {
			continue
		}
		interval, err := model.Occurrence(start.Rising.UTC, o.UTC, *window)
		if err != nil {
			start.Unavailable = err.Error()
			continue
		}
		start.DriverHandoff = &interval
		start.Unavailable = ""
	}
	return rows, nil
}
