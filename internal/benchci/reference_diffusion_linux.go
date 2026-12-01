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
	"slices"
)

// ReferenceDiffusionDelta propagates both common-host endpoint intervals.
// It is never presented as a reference-runtime monotonic measurement.
type ReferenceDiffusionDelta struct {
	Name        string              `json:"name"`
	From        *HostMembership     `json:"from"`
	To          *HostMembership     `json:"to"`
	Duration    *HostDurationBounds `json:"duration_bounds"`
	Inside      bool                `json:"inside"`
	Unavailable string              `json:"unavailable"`
}

// ReferenceFetchTiming retains each receive and every matching peer notice.
// ProtocolDecode bounds successful protocol-codec return; it does not label
// the later storage-completion trace or body-integrity check as codec return.
type ReferenceFetchTiming struct {
	Observation            ReferenceObservation      `json:"observation"`
	Hash                   string                    `json:"hash"`
	NoticeSequences        []uint64                  `json:"notice_sequences"`
	FirstNotice            *HostMembership           `json:"first_notice"`
	FirstNoticeUnavailable string                    `json:"first_notice_unavailable"`
	RequestSequence        *uint64                   `json:"request_sequence"`
	WireWrite              *HostMembership           `json:"wire_write_bounds"`
	ProtocolDecode         *HostMembership           `json:"protocol_decode_bounds"`
	DecodeUpperBoundary    string                    `json:"decode_upper_boundary"`
	Timings                []ReferenceDiffusionDelta `json:"timings"`
	Unavailable            string                    `json:"unavailable"`
}

func referenceDiffusionDelta(
	name string,
	from, to *HostMembership,
) (ReferenceDiffusionDelta, error) {
	d := ReferenceDiffusionDelta{Name: name, From: from, To: to}
	if from == nil || to == nil {
		d.Unavailable = "one or both common-host boundaries are unavailable"
		return d, nil
	}
	bounds, err := BoundHostDuration(*from, *to)
	if err != nil {
		return d, err
	}
	d.Duration = &bounds
	d.Inside = from.Location == "inside" && to.Location == "inside"
	return d, nil
}

// ReduceReferenceFetchTimings requires verified request/receipt causality.
// The typed client uses the decoding codec before invoking its handler: actual
// codec return is after the peer's request callback and before handler entry.
// The later completion log remains a conservative upper bound when the native
// handler-entry delay lacks independently verified calendar context.
func ReduceReferenceFetchTimings(
	notices []ReferenceHeaderNotice,
	receipts []ReferenceFetchReceipt,
	requests []ReferenceFetchRequest,
	window *HostWindow,
) ([]ReferenceFetchTiming, error) {
	var rows []ReferenceFetchTiming
	for _, receipt := range receipts {
		o := receipt.Observation
		row := ReferenceFetchTiming{Observation: o}
		if o.Source == "" || o.Generation == 0 || o.Sequence == 0 ||
			o.Namespace != "BlockFetch.Client.CompletedBlockFetch" {
			return nil, errors.New("reference fetch timing lacks its receipt source identity")
		}
		if err := json.Unmarshal(o.Fields["block"], &row.Hash); err != nil ||
			!referenceHash(row.Hash) {
			return nil, errors.New("reference fetch timing lacks full block identity")
		}
		unknownNotice := false
		for _, notice := range notices {
			n := notice.Observation
			if n.Source != o.Source || n.Generation != o.Generation ||
				notice.Point.Hash != row.Hash {
				continue
			}
			row.NoticeSequences = append(row.NoticeSequences, n.Sequence)
			if notice.RawCallback == nil {
				unknownNotice = true
				continue
			}
			if row.FirstNotice == nil {
				copy := *notice.RawCallback
				row.FirstNotice = &copy
			} else {
				row.FirstNotice.EarliestNS = min(row.FirstNotice.EarliestNS, notice.RawCallback.EarliestNS)
				row.FirstNotice.LatestNS = min(row.FirstNotice.LatestNS, notice.RawCallback.LatestNS)
			}
		}
		slices.Sort(row.NoticeSequences)
		if unknownNotice {
			row.FirstNotice = nil
			row.FirstNoticeUnavailable = "a matching peer notice has no qualified callback bounds"
		} else if row.FirstNotice == nil {
			row.FirstNoticeUnavailable = "no matching full-hash peer notice was observed"
		} else if window != nil {
			row.FirstNotice.Location = classifyHostInterval(*row.FirstNotice, *window)
		}
		var matches []ReferenceFetchRequest
		if receipt.CausalRequestSequence != nil {
			for _, request := range requests {
				if request.Observation.Source == o.Source &&
					request.Observation.Generation == o.Generation &&
					request.Observation.Sequence == *receipt.CausalRequestSequence {
					matches = append(matches, request)
				}
			}
		}
		if window == nil {
			row.FirstNotice = nil
			row.FirstNoticeUnavailable = "paired common-host window was not qualified"
			row.Unavailable = row.FirstNoticeUnavailable
		} else if len(matches) != 1 {
			row.Unavailable = "receipt has no unique causally verified request"
		} else {
			request := matches[0]
			client, server, err := referenceFetchPeer(o)
			if err != nil {
				row.Unavailable = err.Error()
			} else if request.Receiver == nil || request.PeerReceipt == nil || request.WireWrite == nil || receipt.CausalHost == nil || request.Receiver.Client != client || request.Receiver.Server != server {
				row.Unavailable = "request lacks qualified peer identity, receipt or actual write bounds"
			} else {
				member := false
				for _, point := range request.RequestedMembers {
					member = member || point.Hash == row.Hash
				}
				if request.Receiver.Start == request.Receiver.End && !request.Receiver.Start.Genesis && request.Receiver.Start.Hash == row.Hash {
					member = true
				}
				if !member {
					return nil, errors.New("receipt full hash is outside its causally linked request")
				}
				seq := request.Observation.Sequence
				row.RequestSequence = &seq
				row.WireWrite = request.WireWrite
				decode := HostMembership{EarliestNS: request.PeerReceipt.EarliestNS, LatestNS: receipt.CausalHost.LatestNS}
				row.DecodeUpperBoundary = "post_storage_completion_log"
				if receipt.Host != nil {
					decode.LatestNS = min(decode.LatestNS, receipt.Host.LatestNS)
					row.DecodeUpperBoundary = "typed_block_handler_entry"
				}
				if decode.EarliestNS > decode.LatestNS {
					return nil, errors.New("protocol decode contradicts request/receipt causality")
				}
				if window != nil {
					decode.Location = classifyHostInterval(decode, *window)
				}
				row.ProtocolDecode = &decode
			}
		}
		for _, spec := range []struct {
			name     string
			from, to *HostMembership
		}{
			{"first_notice_to_request_write", row.FirstNotice, row.WireWrite},
			{"request_write_to_protocol_decode", row.WireWrite, row.ProtocolDecode},
			{"first_notice_to_protocol_decode", row.FirstNotice, row.ProtocolDecode},
		} {
			d, err := referenceDiffusionDelta(spec.name, spec.from, spec.to)
			if err != nil {
				return nil, err
			}
			row.Timings = append(row.Timings, d)
		}
		rows = append(rows, row)
	}
	return rows, nil
}
