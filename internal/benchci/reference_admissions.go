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
	"math"
	"slices"
	"strings"
)

// ReferenceAdmissionBatch describes a V1 mempool invocation, separately from
// the received wire batch. Earlier buffered bodies can be submitted here.
// ServiceSeconds is the native monotonic mempool duration, not a log-time delta.
type ReferenceAdmissionBatch struct {
	Collected      ReferenceObservation  `json:"collected"`
	Processed      *ReferenceObservation `json:"processed"`
	Added          *ReferenceObservation `json:"added"`
	Rejected       *ReferenceObservation `json:"rejected"`
	Received       []ReferenceWireTxID   `json:"received"`
	Accepted       []ReferenceWireTxID   `json:"accepted"`
	NotAccepted    []ReferenceWireTxID   `json:"not_accepted"`
	ServiceSeconds *float64              `json:"service_seconds"`
	Complete       bool                  `json:"complete"`
	Unavailable    string                `json:"unavailable"`
}

// ReferenceAdmissionSession uses the runtime's protocol thread identity as
// well as its full connection label. A reused address cannot join two threads.
// Termination is retained independently of an incomplete batch or source tail.
type ReferenceAdmissionSession struct {
	Source     string                    `json:"source"`
	Generation uint64                    `json:"generation"`
	Thread     string                    `json:"thread"`
	Peer       json.RawMessage           `json:"peer"`
	Batches    []ReferenceAdmissionBatch `json:"batches"`
	Terminated *ReferenceObservation     `json:"terminated"`
}

// ReferenceAdmissionTotals counts actual submitted verdict occurrences. The
// wire population can differ and must never supply the rejection denominator.
type ReferenceAdmissionTotals struct {
	Received       uint64   `json:"received"`
	Submitted      uint64   `json:"submitted"`
	Accepted       uint64   `json:"accepted"`
	Rejected       uint64   `json:"rejected"`
	RejectionRatio *float64 `json:"rejection_ratio"`
	Complete       bool     `json:"complete"`
}

// ReferenceAdmissionAnalysis is source-lifetime accounting. Its caller must
// establish V1 logic from the attested configuration, verify source finalizers
// and qualify event windows before aligning these populations with CPU.
type ReferenceAdmissionAnalysis struct {
	Sessions []ReferenceAdmissionSession `json:"sessions"`
	Totals   ReferenceAdmissionTotals    `json:"totals"`
}

// ReduceReferenceAdmissionsV1 follows the sequential V1 call site:
// Collected, optional nonempty accepted/rejected verdict traces, Processed.
// It refuses contradictory membership and retains missing pairs as incomplete.
// V2 has different ordering and penalty semantics and must not use this reducer.
func ReduceReferenceAdmissionsV1(
	rows []ReferenceObservation,
) (*ReferenceAdmissionAnalysis, error) {
	result := &ReferenceAdmissionAnalysis{
		Totals: ReferenceAdmissionTotals{Complete: true},
	}
	type sessionKey struct {
		source       string
		generation   uint64
		thread, peer string
	}
	indices := make(map[sessionKey]int)
	received := make(map[sessionKey]map[ReferenceWireTxID]bool)
	last := make(map[string]uint64)
	for _, row := range rows {
		if !strings.HasPrefix(row.Namespace, "TxSubmission.TxInbound.") {
			continue
		}
		if row.Source == "" || row.Generation == 0 || row.Sequence == 0 ||
			row.Thread == "" ||
			row.UTC.IsZero() {
			return nil, errors.New(
				"reference admission lacks native source identity",
			)
		}
		source := fmt.Sprintf("%s/%d", row.Source, row.Generation)
		if row.Sequence <= last[source] {
			return nil, errors.New(
				"reference admission source order is repeated or reversed",
			)
		}
		last[source] = row.Sequence
		if err := validateReferenceValue(row.Fields["peer"], "peer"); err != nil {
			return nil, err
		}
		var peer any
		if err := json.Unmarshal(row.Fields["peer"], &peer); err != nil {
			return nil, err
		}
		canonicalPeer, err := json.Marshal(peer)
		if err != nil {
			return nil, err
		}
		key := sessionKey{
			row.Source,
			row.Generation,
			row.Thread,
			string(canonicalPeer),
		}
		index, exists := indices[key]
		if !exists {
			index = len(result.Sessions)
			indices[key] = index
			received[key] = make(map[ReferenceWireTxID]bool)
			result.Sessions = append(
				result.Sessions,
				ReferenceAdmissionSession{
					Source:     row.Source,
					Generation: row.Generation,
					Thread:     row.Thread,
					Peer:       slices.Clone(canonicalPeer),
				},
			)
		}
		receivedIDs := received[key]
		if receivedIDs == nil {
			return nil, errors.New(
				"reference admission session lacks its received-body population",
			)
		}
		session := &result.Sessions[index]
		if session.Terminated != nil {
			return nil, errors.New(
				"reference admission protocol thread continued after termination",
			)
		}
		var batch *ReferenceAdmissionBatch
		if len(session.Batches) > 0 {
			batch = &session.Batches[len(session.Batches)-1]
		}
		switch row.Namespace {
		case "TxSubmission.TxInbound.RequestTxs":
			return nil, errors.New(
				"reference V2 request trace cannot be reduced as V1",
			)
		case "TxSubmission.TxInbound.Terminated":
			session.Terminated = &row
		case "TxSubmission.TxInbound.Collected":
			if batch != nil && batch.Processed == nil {
				return nil, errors.New(
					"reference received batch overlaps an unfinished V1 invocation",
				)
			}
			ids, err := referenceAdmissionIDs(row)
			if err != nil {
				return nil, err
			}
			for _, id := range ids {
				receivedIDs[id] = true
			}
			session.Batches = append(
				session.Batches,
				ReferenceAdmissionBatch{Collected: row, Received: ids},
			)
			if err := addReferenceCount(&result.Totals.Received, uint64(len(ids))); err != nil {
				return nil, err
			}
		case "TxSubmission.TxInbound.AddedToMempool",
			"TxSubmission.TxInbound.RejectedFromMempool":
			if batch == nil || batch.Processed != nil {
				return nil, errors.New(
					"reference verdict lacks an open V1 invocation",
				)
			}
			ids, err := referenceAdmissionIDs(row)
			if err != nil {
				return nil, err
			}
			for _, id := range ids {
				if !receivedIDs[id] {
					return nil, errors.New(
						"reference verdict names a body never received in this protocol thread",
					)
				}
			}
			var duration float64
			if err := json.Unmarshal(row.Fields["dt"], &duration); err != nil ||
				math.IsNaN(duration) ||
				math.IsInf(duration, 0) ||
				duration < 0 ||
				len(ids) == 0 {
				return nil, errors.New(
					"reference verdict lacks nonempty membership or native duration",
				)
			}
			if batch.ServiceSeconds != nil &&
				*batch.ServiceSeconds != duration {
				return nil, errors.New(
					"reference verdict durations disagree for one invocation",
				)
			}
			batch.ServiceSeconds = &duration
			if row.Namespace == "TxSubmission.TxInbound.AddedToMempool" {
				if batch.Added != nil || batch.Rejected != nil {
					return nil, errors.New(
						"reference accepted verdict is repeated or follows rejection",
					)
				}
				batch.Added, batch.Accepted = &row, ids
			} else {
				if batch.Rejected != nil {
					return nil, errors.New("reference rejected verdict is repeated")
				}
				batch.Rejected, batch.NotAccepted = &row, ids
			}
		case "TxSubmission.TxInbound.Processed":
			if batch == nil || batch.Processed != nil {
				return nil, errors.New(
					"reference processed count lacks an open V1 invocation",
				)
			}
			batch.Processed = &row
			var accepted, rejected int64
			if err := json.Unmarshal(row.Fields["accepted"], &accepted); err != nil ||
				accepted < 0 {
				return nil, errors.New("invalid reference accepted count")
			}
			if err := json.Unmarshal(row.Fields["rejected"], &rejected); err != nil {
				return nil, errors.New(
					"reference V1 processed lacks its signed native count",
				)
			}
			if int64(len(batch.Received))-accepted != rejected {
				return nil, errors.New(
					"reference V1 processed differs from its native received-minus-accepted calculation",
				)
			}
			if accepted != int64(len(batch.Accepted)) {
				batch.Unavailable = "accepted total lacks complete native verdict membership"
				continue
			}
			// A V1 zero/nonpositive residual does not prove that there were no
			// validation rejections. Only complete detailed tracing establishes
			// absence of the optional verdict event.
			batch.Complete = true
		default:
			return nil, errors.New("unrecognized reference admission adjunct")
		}
	}
	for i := range result.Sessions {
		for j := range result.Sessions[i].Batches {
			batch := &result.Sessions[i].Batches[j]
			if !batch.Complete {
				result.Totals.Complete = false
				if batch.Unavailable == "" {
					batch.Unavailable = "missing native processed boundary"
				}
				continue
			}
			for _, item := range []struct {
				into  *uint64
				value uint64
			}{
				{&result.Totals.Accepted, uint64(len(batch.Accepted))},
				{&result.Totals.Rejected, uint64(len(batch.NotAccepted))},
				{&result.Totals.Submitted, uint64(len(batch.Accepted)) + uint64(len(batch.NotAccepted))},
			} {
				if err := addReferenceCount(item.into, item.value); err != nil {
					return nil, err
				}
			}
		}
	}
	if result.Totals.Complete && result.Totals.Submitted > 0 {
		ratio := float64(
			result.Totals.Rejected,
		) / float64(
			result.Totals.Submitted,
		)
		result.Totals.RejectionRatio = &ratio
	}
	return result, nil
}

func referenceAdmissionIDs(
	row ReferenceObservation,
) ([]ReferenceWireTxID, error) {
	if row.WireTxIDs == nil {
		return nil, errors.New(
			"reference admission lacks detailed full membership",
		)
	}
	var count uint64
	if err := json.Unmarshal(row.Fields["count"], &count); err != nil ||
		count != uint64(len(*row.WireTxIDs)) {
		return nil, errors.New(
			"reference admission count contradicts actual membership",
		)
	}
	for _, id := range *row.WireTxIDs {
		if !referenceHash(id.Hash) {
			return nil, errors.New(
				"reference admission contains an incomplete identity",
			)
		}
	}
	return slices.Clone(*row.WireTxIDs), nil
}

func addReferenceCount(into *uint64, value uint64) error {
	if value > math.MaxUint64-*into {
		return errors.New("reference admission population overflows")
	}
	*into += value
	return nil
}
