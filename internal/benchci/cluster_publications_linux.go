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
	"cmp"
	"errors"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ClusterPublicationEvidence identifies a post-publication native witness.
// Its timestamp bounds first adoption from above; it does not locate the
// atomic publication or establish that no earlier adoption occurred.
type ClusterPublicationEvidence struct {
	Node        string              `json:"node"`
	Source      string              `json:"source"`
	Generation  uint64              `json:"generation"`
	Sequence    uint64              `json:"sequence"`
	Boundary    string              `json:"boundary"`
	At          time.Time           `json:"at"`
	Occurrence  *UTCMembership      `json:"occurrence"`
	Calendars   []ForgeSlotCalendar `json:"calendars"`
	UpperNS     *int64              `json:"upper_ns"`
	Unavailable string              `json:"unavailable"`
}

// ClusterPublicationPropagation retains every captured full block and the
// fixed declared eligible population. Final canonical membership is independent
// of publication witnesses, including publications subsequently rolled back.
// Unknown members remain unknown; missing traces cannot prove nonadoption.
type ClusterPublicationPropagation struct {
	CanonicalUnknownNodes []string                       `json:"final_canonical_unknown_nodes"`
	NonCanonicalNodes     []string                       `json:"final_noncanonical_nodes"`
	SlotOccurrence        *UTCMembership                 `json:"slot_occurrence"`
	SlotCalendars         []ForgeSlotCalendar            `json:"slot_calendars"`
	SlotUnavailable       string                         `json:"slot_unavailable"`
	Hash                  string                         `json:"hash"`
	Header                *experiment.RecordedBodyHeader `json:"header"`
	CanonicalNodes        []string                       `json:"final_canonical_nodes"`
	Evidence              []ClusterPublicationEvidence   `json:"evidence"`
	Quantiles             []PropagationQuantile          `json:"quantiles"`
}

// ReduceClusterPublications bounds slot-start-to-first-adoption fractions
// using verified applied publications and reference selected-suffix witnesses.
// Selection callbacks and external follower receipts are not substituted for
// ledger application. The caller verifies native batch/publication correspondence,
// source completeness, acquired calendar correspondence and absolute clock coverage.
func ReduceClusterPublications(
	nodes []NodeResources,
	generations map[string]uint64,
	graph FetchBodyGraph,
	bound UTCBound,
	window UTCWindow,
) ([]ClusterPublicationPropagation, error) {
	population := []string{}
	names := map[string]bool{}
	for _, node := range nodes {
		if node.Name == "" || names[node.Name] {
			return nil, errors.New(
				"cluster publication repeats or omits a declared node identity",
			)
		}
		names[node.Name] = true
		if node.Eligible {
			if generations[node.Name] == 0 {
				return nil, errors.New(
					"cluster publication lacks a declared daemon generation",
				)
			}
			population = append(population, node.Name)
		}
	}
	if len(population) == 0 {
		return nil, nil
	}
	slices.Sort(population)
	blocks := map[string]*ClusterPublicationPropagation{}
	get := func(hash string) (*ClusterPublicationPropagation, error) {
		if !referenceHash(hash) {
			return nil, errors.New(
				"cluster publication lacks a full block hash",
			)
		}
		if blocks[hash] == nil {
			row := &ClusterPublicationPropagation{Hash: hash}
			if h, ok := graph.headers[hash]; ok {
				h.Hash = slices.Clone(h.Hash)
				h.Parent = slices.Clone(h.Parent)
				row.Header = &h
			}
			blocks[hash] = row
		}
		return blocks[hash], nil
	}
	for hash := range graph.headers {
		if _, err := get(hash); err != nil {
			return nil, err
		}
	}
	for _, node := range nodes {
		if !node.Eligible {
			continue
		}
		generation := generations[node.Name]
		if node.SelectedChain != nil {
			for _, point := range node.SelectedChain.FinalCanonical {
				if point.Genesis {
					continue
				}
				row, err := get(point.Hash)
				if err != nil {
					return nil, err
				}
				if !slices.Contains(row.CanonicalNodes, node.Name) {
					row.CanonicalNodes = append(row.CanonicalNodes, node.Name)
				}
			}
		}
		add := func(hash string, witness ClusterPublicationEvidence) error {
			if witness.Source == "" || witness.Sequence == 0 ||
				witness.At.IsZero() ||
				witness.Generation != generation {
				return errors.New(
					"cluster publication witness lacks source lifetime or occurrence",
				)
			}
			row, err := get(hash)
			if err != nil {
				return err
			}
			for _, previous := range row.Evidence {
				if previous.Node == witness.Node &&
					previous.Source == witness.Source &&
					previous.Generation == witness.Generation &&
					previous.Sequence == witness.Sequence &&
					previous.Boundary == witness.Boundary {
					return errors.New(
						"cluster publication repeats one native witness",
					)
				}
			}
			occurrence, qualificationErr := QualifyUTCOccurrence(
				witness.At,
				bound,
				window,
			)
			if qualificationErr == nil {
				witness.Occurrence = &occurrence
			}
			var chosen *SlotStartBounds
			if row.Header != nil {
				for _, clock := range node.SlotClocks {
					if clock.Source != node.Name ||
						clock.Generation != generation {
						return errors.New(
							"cluster calendar crosses source lifetimes",
						)
					}
					if !graph.ancestor(hash, clock) {
						continue
					}
					start, err := clock.Schedule.SlotStart(row.Header.Slot)
					if err != nil {
						continue
					}
					if chosen != nil &&
						(!chosen.Earliest.Equal(start.Earliest) || !chosen.Latest.Equal(start.Latest)) {
						return errors.New(
							"cluster publication has contradictory ancestor calendars",
						)
					}
					chosen = &start
					point := clock.Point
					point.Hash = slices.Clone(point.Hash)
					witness.Calendars = append(
						witness.Calendars,
						ForgeSlotCalendar{
							Source:                   clock.Source,
							Generation:               clock.Generation,
							JournalSequence:          clock.JournalSequence,
							Point:                    point,
							Boundary:                 start,
							ReferenceSource:          clock.ReferenceSource,
							ReferenceJournalSequence: clock.ReferenceJournalSequence,
						},
					)
				}
			}
			switch {
			case row.Header == nil:
				witness.Unavailable = "verified full-hash body was not captured"
			case chosen == nil:
				witness.Unavailable = "no acquired descendant calendar covers this full block"
			case qualificationErr != nil:
				witness.Unavailable = qualificationErr.Error()
			default:
				delta := occurrence.Latest.Sub(chosen.Earliest)
				if !chosen.Earliest.Add(delta).Equal(occurrence.Latest) {
					return errors.New(
						"cluster publication offset exceeds nanosecond range",
					)
				}
				upper := delta.Nanoseconds()
				witness.UpperNS = &upper
			}
			row.Evidence = append(row.Evidence, witness)
			return nil
		}
		if node.NativeBlocks != nil {
			for _, block := range node.NativeBlocks.Blocks {
				if _, err := get(block.Hash); err != nil {
					return nil, err
				}
			}
			for _, batch := range node.NativeBlocks.AppliedBatches {
				if batch.Publication == nil || batch.Source == "" ||
					batch.Publication.Observation.Source != batch.Source ||
					batch.Publication.SnapshotGeneration != batch.Generation {
					return nil, errors.New(
						"cluster application lacks its verified immutable publication",
					)
				}
				for _, member := range batch.Members {
					o := member.Observation
					if o.Name != "block.applied" || o.Source != batch.Source {
						return nil, errors.New(
							"cluster application contains a different native stage or source",
						)
					}
					hash, err := forgeHash(o.Attributes, "block.hash")
					if err != nil {
						return nil, err
					}
					if err := add(hash, ClusterPublicationEvidence{Node: node.Name, Source: o.Source, Generation: generation, Sequence: o.Sequence, Boundary: "native_applied_publication_trace", At: o.EndUTC}); err != nil {
						return nil, err
					}
				}
			}
		}
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				if attempt.Candidate != nil {
					if _, err := get(attempt.Candidate.Hash); err != nil {
						return nil, err
					}
				}
			}
		}
		for _, publication := range node.ReferencePublications {
			o := publication.Observation
			if o.Source != node.Name || o.Generation != generation {
				return nil, errors.New(
					"cluster reference publication crosses source lifetimes",
				)
			}
			if len(publication.Members) == 0 {
				if err := add(publication.Tip.Hash, ClusterPublicationEvidence{Node: node.Name, Source: o.Source, Generation: generation, Sequence: o.Sequence, Boundary: "reference_selected_tip_publication_trace", At: o.UTC}); err != nil {
					return nil, err
				}
			}
			for _, member := range publication.Members {
				if err := add(member.Point.Hash, ClusterPublicationEvidence{Node: node.Name, Source: o.Source, Generation: generation, Sequence: o.Sequence, Boundary: "reference_selected_suffix_publication_trace", At: o.UTC}); err != nil {
					return nil, err
				}
			}
		}
	}
	keys := make([]string, 0, len(blocks))
	for hash := range blocks {
		keys = append(keys, hash)
	}
	slices.Sort(keys)
	result := make([]ClusterPublicationPropagation, 0, len(keys))
	for _, hash := range keys {
		row := blocks[hash]
		if row == nil {
			return nil, errors.New("cluster publication is missing its block population")
		}
		for _, node := range nodes {
			if !node.Eligible {
				continue
			}
			if node.SelectedChain == nil {
				row.CanonicalUnknownNodes = append(
					row.CanonicalUnknownNodes,
					node.Name,
				)
			} else if !slices.Contains(row.CanonicalNodes, node.Name) {
				row.NonCanonicalNodes = append(row.NonCanonicalNodes, node.Name)
			}
		}
		slices.Sort(row.CanonicalUnknownNodes)
		slices.Sort(row.NonCanonicalNodes)
		var slotBoundary *SlotStartBounds
		if row.Header != nil {
			for _, node := range nodes {
				if !node.Eligible {
					continue
				}
				for _, clock := range node.SlotClocks {
					if clock.Source != node.Name ||
						clock.Generation != generations[node.Name] {
						return nil, errors.New(
							"cluster calendar crosses source lifetimes",
						)
					}
					if !graph.ancestor(hash, clock) {
						continue
					}
					start, err := clock.Schedule.SlotStart(row.Header.Slot)
					if err != nil {
						continue
					}
					if slotBoundary != nil &&
						(!slotBoundary.Earliest.Equal(start.Earliest) || !slotBoundary.Latest.Equal(start.Latest)) {
						return nil, errors.New(
							"cluster members have contradictory block-slot calendars",
						)
					}
					slotBoundary = &start
					point := clock.Point
					point.Hash = slices.Clone(point.Hash)
					row.SlotCalendars = append(
						row.SlotCalendars,
						ForgeSlotCalendar{
							Source:                   clock.Source,
							Generation:               clock.Generation,
							JournalSequence:          clock.JournalSequence,
							Point:                    point,
							Boundary:                 start,
							ReferenceSource:          clock.ReferenceSource,
							ReferenceJournalSequence: clock.ReferenceJournalSequence,
						},
					)
				}
			}
		}
		switch {
		case slotBoundary == nil:
			row.SlotUnavailable = "no verified body and acquired descendant calendar establish the block slot boundary"
		case !window.Clock.valid() || window.Start.IsZero() || !window.End.After(window.Start):
			row.SlotUnavailable = "absolute measurement window is not qualified"
		default:
			occurrence := UTCMembership{
				Earliest: slotBoundary.Earliest,
				Latest:   slotBoundary.Latest,
			}
			occurrence.Location = classifyUTCInterval(occurrence, window)
			row.SlotOccurrence = &occurrence
		}
		slices.Sort(row.CanonicalNodes)
		slices.SortFunc(
			row.Evidence,
			func(a, b ClusterPublicationEvidence) int {
				return cmp.Or(
					cmp.Compare(a.Node, b.Node),
					cmp.Compare(a.Source, b.Source),
					cmp.Compare(a.Generation, b.Generation),
					cmp.Compare(a.Sequence, b.Sequence),
					cmp.Compare(a.Boundary, b.Boundary),
				)
			},
		)
		members := make([]PropagationInterval, 0, len(population))
		for _, name := range population {
			member := PropagationInterval{
				Node:   name,
				State:  "unknown",
				Reason: "no clock-qualified native publication witness; nonadoption is not established",
			}
			for _, witness := range row.Evidence {
				if witness.Node == name && witness.UpperNS != nil &&
					(member.UpperNS == nil || *witness.UpperNS < *member.UpperNS) {
					upper := *witness.UpperNS
					member.UpperNS = &upper
					member.State = "left_censored"
					member.Reason = "post-publication witness bounds first adoption from above; no first-adoption lower boundary"
				}
			}
			members = append(members, member)
		}
		for _, fraction := range [][2]uint64{{1, 2}, {9, 10}, {19, 20}, {99, 100}, {1, 1}} {
			quantile, err := BoundPropagationFraction(
				population,
				members,
				fraction[0],
				fraction[1],
			)
			if err != nil {
				return nil, err
			}
			row.Quantiles = append(row.Quantiles, quantile)
		}
		result = append(result, *row)
	}
	return result, nil
}
