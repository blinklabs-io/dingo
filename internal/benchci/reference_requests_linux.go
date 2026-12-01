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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeServedRange retains a server request callback, not a transport-write
// timestamp or proof of peer application. The original source remains attached.
type NativeServedRange struct {
	ReachedEnd  bool                         `json:"reached_end"`
	BatchDone   bool                         `json:"batch_done"`
	Observation experiment.NativeObservation `json:"observation"`
	Node        string                       `json:"node"`
	Client      string                       `json:"client"`
	Server      string                       `json:"server"`
	Session     uint64                       `json:"session,string"`
	ID          string                       `json:"id"`
	Start       ReferencePoint               `json:"start"`
	End         ReferencePoint               `json:"end"`
	BlocksSent  uint64                       `json:"blocks_sent,string"`
	Outcome     string                       `json:"outcome"`
}

// ReferenceFetchRequest bounds the actual request write between the sender's
// dispatch trace and an observed peer's typed request callback. A singleton
// timestamp is not fabricated. ReportedLength retains the reference formatter's
// block-number span, which can undercount Byron epoch-boundary blocks.
type ReferenceFetchRequest struct {
	Observation           ReferenceObservation `json:"observation"`
	Head                  string               `json:"head"`
	ReportedLength        uint64               `json:"reported_length,string"`
	Receiver              *NativeServedRange   `json:"receiver"`
	RequestedMembers      []ReferencePoint     `json:"requested_members"`
	RequestedCount        *uint64              `json:"requested_count"`
	MembershipUnavailable string               `json:"membership_unavailable"`
	Dispatch              *HostMembership      `json:"dispatch"`
	PeerReceipt           *HostMembership      `json:"peer_receipt"`
	WireWrite             *HostMembership      `json:"wire_write_bounds"`
	Unavailable           string               `json:"unavailable"`
	WireUnavailable       string               `json:"wire_unavailable"`
}

type fetchRequestGroup struct {
	client, server string
	indices        []int
}

type servedRangeGroup struct {
	client, server string
	rows           []NativeServedRange
}

func fetchEndpoint(text string) (string, error) {
	endpoint, err := netip.ParseAddrPort(text)
	if err != nil || endpoint.Port() == 0 {
		return "", errors.New("fetch peer lacks a full numeric endpoint")
	}
	return netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port()).
			String(),
		nil
}

func referenceFetchPeer(o ReferenceObservation) (string, string, error) {
	var peer struct {
		Connection string `json:"connectionId"`
	}
	if err := json.Unmarshal(o.Fields["peer"], &peer); err != nil {
		return "", "", errors.New("reference fetch peer was not reported")
	}
	endpoints := strings.Fields(peer.Connection)
	if len(endpoints) != 2 {
		return "", "", errors.New("reference fetch peer lacks both endpoints")
	}
	client, err := fetchEndpoint(endpoints[0])
	if err != nil {
		return "", "", err
	}
	server, err := fetchEndpoint(endpoints[1])
	return client, server, err
}

func nativeRangePoint(
	attrs map[string]json.RawMessage,
	prefix string,
) (ReferencePoint, error) {
	slot, err := nativeUnsignedValue(attrs, prefix+".slot")
	if err != nil {
		return ReferencePoint{}, err
	}
	var hash string
	if err = nativeValue(attrs, prefix+".hash", &hash); err != nil {
		return ReferencePoint{}, err
	}
	if hash == "" && slot == 0 {
		return ReferencePoint{Genesis: true}, nil
	}
	if !referenceHash(hash) {
		return ReferencePoint{}, errors.New(
			"native served range lacks a full point",
		)
	}
	return ReferencePoint{Slot: slot, Hash: hash}, nil
}

func readNativeServedRange(
	node string,
	o experiment.NativeObservation,
) (NativeServedRange, error) {
	r := NativeServedRange{Node: node, Observation: o}
	if o.Name != "blockfetch.range.served" || o.Source == "" ||
		o.Sequence == 0 ||
		o.StartUTC.IsZero() {
		return r, errors.New(
			"native served range lacks its source callback identity",
		)
	}
	var connection string
	for key, target := range map[string]*string{"peer.connection_id": &connection, "range.id": &r.ID, "range.outcome": &r.Outcome} {
		if err := nativeValue(o.Attributes, key, target); err != nil {
			return r, err
		}
	}
	endpoints := strings.Split(connection, "<->")
	if len(endpoints) != 2 {
		return r, errors.New("native served range lacks both peer endpoints")
	}
	var err error
	if r.Server, err = fetchEndpoint(endpoints[0]); err != nil {
		return r, err
	}
	if r.Client, err = fetchEndpoint(endpoints[1]); err != nil {
		return r, err
	}
	if r.Session, err = nativeUnsignedValue(o.Attributes, "protocol.session"); err != nil ||
		r.Session == 0 {
		return r, errors.New(
			"native served range lacks its protocol incarnation",
		)
	}
	if r.BlocksSent, err = nativeUnsignedValue(o.Attributes, "range.blocks_sent"); err != nil {
		return r, err
	}
	if r.Start, err = nativeRangePoint(o.Attributes, "range.start"); err != nil {
		return r, err
	}
	if r.End, err = nativeRangePoint(o.Attributes, "range.end"); err != nil {
		return r, err
	}
	if !slices.Contains(
		[]string{
			"complete",
			"no_batch",
			"partial",
			"error",
			"connection_closed",
		},
		r.Outcome,
	) {
		return r, errors.New("unknown native served range outcome")
	}

	if err := nativeValue(o.Attributes, "range.reached_end", &r.ReachedEnd); err != nil {
		return r, err
	}
	if err := nativeValue(o.Attributes, "range.batch_done", &r.BatchDone); err != nil {
		return r, err
	}
	if r.Outcome == "complete" &&
		(!r.ReachedEnd || !r.BatchDone || r.BlocksSent == 0) {
		return r, errors.New(
			"complete native range lacks its completed batch population",
		)
	}
	var context struct {
		SpanID string `json:"SpanID"`
	}

	if err = json.Unmarshal(o.Context, &context); err != nil {
		return r, err
	}
	id, err := hex.DecodeString(r.ID)
	if err != nil || len(id) != 8 || r.ID != context.SpanID ||
		r.ID == strings.Repeat("0", 16) {
		return r, errors.New(
			"native served range has a contradictory span identity",
		)
	}
	return r, nil
}

func (g *FetchBodyGraph) requestedRange(
	start, end ReferencePoint,
) ([]ReferencePoint, *uint64, string, error) {
	if end.Genesis {
		return nil, nil, "request ends at origin", nil
	}
	var reverse []ReferencePoint
	seen := map[string]bool{}
	current := end.Hash
	var lastNumber uint64
	for {
		h, ok := g.headers[current]
		if !ok {
			return nil, nil, "verified requested-range ancestry is incomplete", nil
		}
		if seen[current] {
			return nil, nil, "", errors.New("cycle in requested-range ancestry")
		}
		seen[current] = true
		if len(reverse) == 0 {
			if h.Slot != end.Slot {
				return nil, nil, "", errors.New(
					"requested end slot differs from verified body",
				)
			}
			lastNumber = h.Number
		}
		reverse = append(reverse, ReferencePoint{Hash: current, Slot: h.Slot})
		reached := !start.Genesis && current == start.Hash
		if reached && h.Slot != start.Slot {
			return nil, nil, "", errors.New(
				"requested start slot differs from verified body",
			)
		}
		if reached ||
			start.Genesis &&
				hex.EncodeToString(h.Parent) == strings.Repeat("0", 64) {
			if lastNumber < h.Number || lastNumber-h.Number == ^uint64(0) {
				return nil, nil, "", errors.New(
					"requested block-number span overflows",
				)
			}
			span := lastNumber - h.Number + 1
			slices.Reverse(reverse)
			return reverse, &span, "", nil
		}
		if hex.EncodeToString(h.Parent) == strings.Repeat("0", 64) {
			return nil, nil, "", errors.New(
				"requested start is not an ancestor of its end",
			)
		}
		current = hex.EncodeToString(h.Parent)
	}
}

// ReduceReferenceFetchRequests requires a unique whole-session FIFO mapping.
// Missing/cancelled dispatches and reused tuples with ambiguous incarnations
// retain every sender row as unavailable; matching by head alone or shifting a
// queue after a lost request cannot establish a write. Peer namespaces must be
// attested by the caller's verified recording, not inferred from address text.
func ReduceReferenceFetchRequests(
	reference NodeResources,
	nodes []NodeResources,
	graph FetchBodyGraph,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceFetchRequest, error) {
	if model != nil &&
		(model.BootID != reference.Identity.BootID || model.TimeNamespace != reference.Identity.TimeNamespace) {
		return nil, errors.New(
			"fetch request clock differs from reference process domain",
		)
	}
	var rows []ReferenceFetchRequest
	senders := map[string]*fetchRequestGroup{}
	receivers := map[string]*servedRangeGroup{}
	for _, o := range reference.Reference {
		if o.Namespace != "BlockFetch.Client.SendFetchRequest" {
			continue
		}
		r := ReferenceFetchRequest{Observation: o}
		if o.Source != reference.Name || o.Generation == 0 || o.Sequence == 0 ||
			o.UTC.IsZero() {
			return nil, errors.New(
				"fetch dispatch differs from its declared reference source",
			)
		}

		if err := json.Unmarshal(o.Fields["head"], &r.Head); err != nil ||
			!referenceHash(r.Head) {
			return nil, errors.New(
				"fetch dispatch lacks a full non-origin head",
			)
		}
		if err := json.Unmarshal(o.Fields["length"], &r.ReportedLength); err != nil ||
			r.ReportedLength == 0 {
			return nil, errors.New("fetch dispatch lacks its reported length")
		}
		client, server, err := referenceFetchPeer(o)
		index := len(rows)
		if err != nil || o.Thread == "" {
			r.Unavailable = "fetch dispatch lacks peer or sender-thread incarnation"
		} else {
			key := fmt.Sprintf("%s/%d/%s/%s/%s", o.Source, o.Generation, o.Thread, client, server)
			group := senders[key]
			if group == nil {
				group = &fetchRequestGroup{client: client, server: server}
				senders[key] = group
			}
			group.indices = append(group.indices, index)
		}
		rows = append(rows, r)
	}
	for _, node := range nodes {
		if node.Implementation != "dingo" ||
			node.Identity.NetworkNamespace == "" ||
			node.Identity.NetworkNamespace != reference.Identity.NetworkNamespace ||
			node.Identity.BootID != reference.Identity.BootID ||
			node.Identity.TimeNamespace != reference.Identity.TimeNamespace {
			continue
		}
		for _, o := range node.ServedRanges {
			r, err := readNativeServedRange(node.Name, o)
			if err != nil {
				return nil, err
			}
			key := fmt.Sprintf(
				"%s/%s/%d/%s/%s",
				node.Name,
				o.Source,
				r.Session,
				r.Client,
				r.Server,
			)
			group := receivers[key]
			if group == nil {
				group = &servedRangeGroup{client: r.Client, server: r.Server}
				receivers[key] = group
			}
			group.rows = append(group.rows, r)
		}
	}
	for _, g := range receivers {
		slices.SortFunc(g.rows, func(a, b NativeServedRange) int {
			if a.Observation.Sequence < b.Observation.Sequence {
				return -1
			}
			if a.Observation.Sequence > b.Observation.Sequence {
				return 1
			}
			return 0
		})
		seen := map[string]bool{}
		for i, r := range g.rows {
			if seen[r.ID] ||
				i > 0 &&
					r.Observation.Sequence == g.rows[i-1].Observation.Sequence {
				return nil, errors.New("duplicate native range identity")
			}
			seen[r.ID] = true
		}
	}
	if rows == nil {
		return rows, nil
	}
	candidates := map[string][]string{}
	users := map[string]int{}
	for key, sender := range senders {
		for receiverKey, receiver := range receivers {
			if sender.client != receiver.client ||
				sender.server != receiver.server ||
				len(sender.indices) != len(receiver.rows) {
				continue
			}
			match := true
			for i, index := range sender.indices {
				if rows[index].Head != receiver.rows[i].End.Hash {
					match = false
					break
				}
				if model != nil && window != nil {
					a, errA := model.Occurrence(
						rows[index].Observation.UTC,
						rows[index].Observation.UTC,
						*window,
					)
					b, errB := model.Occurrence(
						receiver.rows[i].Observation.StartUTC,
						receiver.rows[i].Observation.StartUTC,
						*window,
					)
					if errA == nil && errB == nil {
						if _, err := BoundHostDuration(a, b); err != nil {
							match = false
							break
						}
					}
				}
			}
			if match {
				candidates[key] = append(candidates[key], receiverKey)
				users[receiverKey]++
			}
		}
	}
	for key, sender := range senders {
		matches := candidates[key]
		if len(matches) != 1 || users[matches[0]] != 1 {
			for _, index := range sender.indices {
				rows[index].Unavailable = "no unique complete sender/receiver protocol-incarnation mapping"
			}
			continue
		}
		receiver := receivers[matches[0]]
		if receiver == nil {
			return nil, errors.New(
				"matched fetch incarnation lacks its receiver group",
			)
		}
		for i, index := range sender.indices {
			r := &rows[index]
			peer := receiver.rows[i]
			r.Receiver = &peer
			members, span, unavailable, err := graph.requestedRange(
				peer.Start,
				peer.End,
			)
			if err != nil {
				return nil, err
			}
			r.RequestedMembers, r.MembershipUnavailable = members, unavailable
			if span != nil {
				if *span != r.ReportedLength {
					return nil, errors.New(
						"reference reported length differs from verified requested block-number span",
					)
				}
				count := uint64(len(members))
				r.RequestedCount = &count
			}
			if model == nil || window == nil {
				r.WireUnavailable = "paired common-host clock was not qualified"
				continue
			}
			a, err := model.Occurrence(
				r.Observation.UTC,
				r.Observation.UTC,
				*window,
			)
			if err != nil {
				r.WireUnavailable = err.Error()
				continue
			}
			b, err := model.Occurrence(
				peer.Observation.StartUTC,
				peer.Observation.StartUTC,
				*window,
			)
			if err != nil {
				r.WireUnavailable = err.Error()
				continue
			}
			if _, err := BoundHostDuration(a, b); err != nil {
				return nil, err
			}
			bound := HostMembership{
				EarliestNS: a.EarliestNS,
				LatestNS:   b.LatestNS,
				Location:   "boundary",
			}
			bound.Location = classifyHostInterval(bound, *window)
			r.Dispatch, r.PeerReceipt, r.WireWrite = &a, &b, &bound
		}
	}
	return rows, nil
}

// QualifyReferenceFetchCausality independently bounds typed handler entry
// between the observed serving-peer request callback and the later completion
// log. Full-hash membership and a unique verified protocol request are required.
// Missing calendar-derived delays remain missing; the independent causal bound
// can still establish that an otherwise censored receipt is after the window.
func QualifyReferenceFetchCausality(
	receipts []ReferenceFetchReceipt,
	requests []ReferenceFetchRequest,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceFetchReceipt, error) {
	rows := slices.Clone(receipts)
	for i := range rows {
		row := &rows[i]
		if model == nil || window == nil {
			row.CausalUnavailable = "paired common-host clock was not qualified"
			continue
		}
		client, server, err := referenceFetchPeer(row.Observation)
		if err != nil {
			row.CausalUnavailable = err.Error()
			continue
		}
		var hash string
		if err = json.Unmarshal(row.Observation.Fields["block"], &hash); err != nil ||
			!referenceHash(hash) {
			return nil, errors.New("receipt causality lacks a full block hash")
		}
		var matches []ReferenceFetchRequest
		for _, request := range requests {
			if request.Observation.Source != row.Observation.Source ||
				request.Observation.Generation != row.Observation.Generation ||
				request.Receiver == nil ||
				request.PeerReceipt == nil ||
				request.Unavailable != "" ||
				request.Receiver.Outcome != "complete" ||
				request.Receiver.Client != client ||
				request.Receiver.Server != server {
				continue
			}
			member := false
			for _, point := range request.RequestedMembers {
				member = member || point.Hash == hash
			}
			peer := request.Receiver
			if peer.Start == peer.End && !peer.Start.Genesis &&
				peer.Start.Hash == hash {
				member = true
			}
			if member {
				matches = append(matches, request)
			}
		}
		if len(matches) != 1 {
			row.CausalUnavailable = "receipt has no unique verified full-hash request membership"
			continue
		}
		request := matches[0]
		completion, err := model.Occurrence(
			row.Observation.UTC,
			row.Observation.UTC,
			*window,
		)
		if err != nil {
			row.CausalUnavailable = err.Error()
			continue
		}
		if _, err := BoundHostDuration(*request.PeerReceipt, completion); err != nil {
			return nil, err
		}
		interval := HostMembership{
			EarliestNS: request.PeerReceipt.EarliestNS,
			LatestNS:   completion.LatestNS,
		}
		interval.Location = classifyHostInterval(interval, *window)
		row.CausalHost = &interval
		sequence := request.Observation.Sequence
		row.CausalRequestSequence = &sequence
		if row.Host != nil {
			intersection := HostMembership{
				EarliestNS: max(interval.EarliestNS, row.Host.EarliestNS),
				LatestNS:   min(interval.LatestNS, row.Host.LatestNS),
			}
			if intersection.EarliestNS > intersection.LatestNS {
				return nil, errors.New(
					"receipt native delay contradicts verified protocol causality",
				)
			}
			intersection.Location = classifyHostInterval(intersection, *window)
			row.CombinedHost = &intersection
		}
	}
	return rows, nil
}
