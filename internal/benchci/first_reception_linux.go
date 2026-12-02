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
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReceptionCandidate retains every matching peer occurrence and its native
// source identity. Nil UTC bounds leave a possible earlier occurrence unknown.
type ReceptionCandidate struct {
	Source           string     `json:"source"`
	Generation       uint64     `json:"generation"`
	Sequence         uint64     `json:"sequence"`
	BoundarySequence uint64     `json:"boundary_sequence"`
	Earliest         *time.Time `json:"earliest"`
	Latest           *time.Time `json:"latest"`
	Unavailable      string     `json:"unavailable"`
}

// FirstReception measures first peer notice or first decoded body from the
// verified block slot start. Sources from different SDK lifetimes are joined
// only through their qualified UTC intervals, never their monotonic offsets.
type FirstReception struct {
	Node                  string                         `json:"node"`
	Generation            uint64                         `json:"generation"`
	Hash                  string                         `json:"hash"`
	Kind                  string                         `json:"kind"`
	Boundary              string                         `json:"boundary"`
	ExpectedPeerReception bool                           `json:"expected_peer_reception"`
	Header                *experiment.RecordedBodyHeader `json:"header"`
	Candidates            []ReceptionCandidate           `json:"candidates"`
	Calendars             []ForgeSlotCalendar            `json:"calendars"`
	SlotOccurrence        *UTCMembership                 `json:"slot_occurrence"`
	LowerNS               *int64                         `json:"lower_ns"`
	UpperNS               *int64                         `json:"upper_ns"`
	Unavailable           string                         `json:"unavailable"`
}

// FirstReceptionDistribution uses block-slot membership so startup catch-up
// remains outside a near-tip measurement. Locally forged blocks are explicitly
// excluded; missing peer receptions remain unbounded members.
type FirstReceptionDistribution struct {
	Aggregation         string                   `json:"aggregation"`
	Observer            string                   `json:"observer"`
	Kind                string                   `json:"kind"`
	Boundary            string                   `json:"boundary"`
	Unit                string                   `json:"unit"`
	WindowPopulation    string                   `json:"window_population"`
	Samples             []WindowIntervalSample   `json:"samples"`
	ExcludedLocalBlocks []string                 `json:"excluded_local_blocks"`
	Quantiles           []WindowIntervalQuantile `json:"quantiles"`
}

// ClusterFirstReception retains the eligible observer denominator used to
// select the fastest reception of one block. Missing observer rows and
// unbounded observations remain members; the forging node is the only member
// removed from the peer-reception denominator.
type ClusterFirstReception struct {
	Hash                   string         `json:"hash"`
	Kind                   string         `json:"kind"`
	Boundary               string         `json:"boundary"`
	EligibleObservers      []string       `json:"eligible_observers"`
	ExcludedLocalObservers []string       `json:"excluded_local_observers"`
	UnboundedObservers     []string       `json:"unbounded_observers"`
	SlotOccurrence         *UTCMembership `json:"slot_occurrence"`
	LowerNS                *int64         `json:"lower_ns"`
	UpperNS                *int64         `json:"upper_ns"`
	Unavailable            string         `json:"unavailable"`
}

// ReduceFirstReceptions derives one row per verified or observed full block and
// reception kind. An unqualified matching candidate prevents a finite first
// lower bound; qualified peers can still establish a finite first upper bound.
func ReduceFirstReceptions(
	node NodeResources,
	generation uint64,
	graph FetchBodyGraph,
	model *HostClockModel,
	bound UTCBound,
	window UTCWindow,
) ([]FirstReception, error) {
	if node.Name == "" || generation == 0 {
		return nil, errors.New("first reception lacks daemon identity")
	}
	implementation := "native"
	if node.Implementation == "reference" {
		implementation = "reference"
	}
	rows := map[string]*FirstReception{}
	locallyForged := map[string]bool{}
	if node.NativeBlocks != nil {
		for _, b := range node.NativeBlocks.Blocks {
			if len(b.SignedSequences) > 0 {
				locallyForged[b.Hash] = true
			}
		}
	}
	for _, b := range node.ReferenceBlocks {
		if len(b.ForgeSequences) > 0 {
			locallyForged[b.Hash] = true
		}
	}
	get := func(hash, kind string) (*FirstReception, error) {
		if !referenceHash(hash) {
			return nil, errors.New("first reception requires a full block hash")
		}
		key := kind + "/" + hash
		if rows[key] == nil {
			boundary := implementation + "_header_callback"
			if kind == "first_decoded_fetch" {
				boundary = implementation + "_consumer_decode"
			}
			if implementation == "reference" {
				boundary += "_bounds"
				if kind == "first_decoded_fetch" {
					boundary = "reference_protocol_decode_bounds"
				}
			}
			row := &FirstReception{
				Node:                  node.Name,
				Generation:            generation,
				Hash:                  hash,
				Kind:                  kind,
				Boundary:              boundary,
				ExpectedPeerReception: !locallyForged[hash],
			}
			if h, ok := graph.headers[hash]; ok {
				h.Hash = slices.Clone(h.Hash)
				h.Parent = slices.Clone(h.Parent)
				row.Header = &h
			}
			rows[key] = row
		}
		return rows[key], nil
	}
	for hash := range graph.headers {
		for _, kind := range []string{"first_peer_notice", "first_decoded_fetch"} {
			if _, err := get(hash, kind); err != nil {
				return nil, err
			}
		}
	}
	add := func(hash, kind string, c ReceptionCandidate) error {
		row, err := get(hash, kind)
		if err != nil {
			return err
		}
		if c.Source == "" || c.Generation != generation || c.Sequence == 0 {
			return errors.New("reception candidate lacks its source lifetime")
		}
		for _, old := range row.Candidates {
			if old.Source == c.Source && old.Generation == c.Generation &&
				old.Sequence == c.Sequence {
				return errors.New("duplicate first-reception candidate")
			}
		}
		row.Candidates = append(row.Candidates, c)
		return nil
	}
	native := func(hash, kind, source string, seq uint64, b *NativeDiffusionBoundary) error {
		c := ReceptionCandidate{
			Source:     source,
			Generation: generation,
			Sequence:   seq,
		}
		if b != nil && b.Observation.Source != source {
			return errors.New("native reception boundary crosses SDK lifetimes")
		}
		at, reason := diffusionBoundaryWall(b)
		if b != nil {
			c.BoundarySequence = b.Observation.Sequence
		}
		if reason == "" {
			occurrence, err := QualifyUTCOccurrence(at, bound, window)
			if err != nil {
				reason = err.Error()
			} else {
				lo, hi := occurrence.Earliest, occurrence.Latest
				c.Earliest, c.Latest = &lo, &hi
			}
		}
		c.Unavailable = reason
		return add(hash, kind, c)
	}
	if node.NativeDiffusion != nil {
		for _, notice := range node.NativeDiffusion.Notices {
			if notice.Hash == "" {
				continue
			}
			if err := native(notice.Hash, "first_peer_notice", notice.Observation.Source, notice.Observation.Sequence, &notice.Raw); err != nil {
				return nil, err
			}
		}
		for _, fetch := range node.NativeDiffusion.Fetches {
			if fetch.Point == nil {
				continue
			}
			if err := native(fetch.Point.Hash, "first_decoded_fetch", fetch.Source, fetch.BodySequence, fetch.Decoded); err != nil {
				return nil, err
			}
		}
	}
	reference := func(hash, kind string, o ReferenceObservation, host *HostMembership) error {
		if o.Source != node.Name || o.Generation != generation {
			return errors.New("reference reception crosses daemon generations")
		}
		c := ReceptionCandidate{
			Source:           o.Source,
			Generation:       o.Generation,
			Sequence:         o.Sequence,
			BoundarySequence: o.Sequence,
		}
		lo, hi, err := receptionHostUTC(host, model, node, bound, window)
		if err != nil {
			c.Unavailable = err.Error()
		} else {
			c.Earliest, c.Latest = &lo, &hi
		}
		return add(hash, kind, c)
	}
	for _, notice := range node.ReferenceHeaderNotices {
		if err := reference(notice.Point.Hash, "first_peer_notice", notice.Observation, notice.RawCallback); err != nil {
			return nil, err
		}
	}
	for _, fetch := range node.ReferenceFetchTimings {
		if err := reference(fetch.Hash, "first_decoded_fetch", fetch.Observation, fetch.ProtocolDecode); err != nil {
			return nil, err
		}
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	result := make([]FirstReception, 0, len(keys))
	for _, k := range keys {
		row := rows[k]
		if row == nil {
			return nil, errors.New(
				"first reception is missing its block population",
			)
		}
		var calendar *SlotStartBounds
		if row.Header != nil {
			for _, clock := range node.SlotClocks {
				if clock.Source != node.Name || clock.Generation != generation {
					return nil, errors.New(
						"first-reception calendar crosses daemon generations",
					)
				}
				if !graph.ancestor(row.Hash, clock) {
					continue
				}
				start, err := clock.Schedule.SlotStart(row.Header.Slot)
				if err != nil {
					continue
				}
				if calendar != nil &&
					(!calendar.Earliest.Equal(start.Earliest) || !calendar.Latest.Equal(start.Latest)) {
					return nil, errors.New(
						"first reception has contradictory ancestor calendars",
					)
				}
				calendar = &start
				point := clock.Point
				point.Hash = slices.Clone(point.Hash)
				row.Calendars = append(
					row.Calendars,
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
		if calendar == nil {
			row.Unavailable = "no verified body and acquired descendant calendar establish the block slot"
		} else if !bound.valid() || !window.Clock.valid() || window.Start.IsZero() || !window.End.After(window.Start) {
			row.Unavailable = "absolute reception clock or measurement window is not qualified"
		} else {
			occurrence := UTCMembership{Earliest: calendar.Earliest, Latest: calendar.Latest}
			occurrence.Location = classifyUTCInterval(occurrence, window)
			row.SlotOccurrence = &occurrence
			var firstLo, firstHi *time.Time
			unknown := len(row.Candidates) == 0
			for _, c := range row.Candidates {
				if c.Earliest == nil || c.Latest == nil {
					unknown = true
					continue
				}
				if firstLo == nil || c.Earliest.Before(*firstLo) {
					value := *c.Earliest
					firstLo = &value
				}
				if firstHi == nil || c.Latest.Before(*firstHi) {
					value := *c.Latest
					firstHi = &value
				}
			}
			delta := func(from, to time.Time) (*int64, error) {
				d := to.Sub(from)
				if !from.Add(d).Equal(to) {
					return nil, errors.New("first reception exceeds nanosecond range")
				}
				v := d.Nanoseconds()
				return &v, nil
			}
			var err error
			if !unknown && firstLo != nil {
				row.LowerNS, err = delta(calendar.Latest, *firstLo)
				if err != nil {
					return nil, err
				}
			}
			if firstHi != nil {
				row.UpperNS, err = delta(calendar.Earliest, *firstHi)
				if err != nil {
					return nil, err
				}
			}
			if row.LowerNS == nil || row.UpperNS == nil {
				row.Unavailable = "an earlier peer occurrence is unknown or no qualified reception was observed"
			}
		}
		slices.SortFunc(row.Candidates, func(a, b ReceptionCandidate) int {
			return cmp.Or(
				cmp.Compare(a.Source, b.Source),
				cmp.Compare(a.Generation, b.Generation),
				cmp.Compare(a.Sequence, b.Sequence),
			)
		})
		result = append(result, *row)
	}
	return result, nil
}

func receptionHostUTC(
	host *HostMembership,
	model *HostClockModel,
	node NodeResources,
	bound UTCBound,
	window UTCWindow,
) (time.Time, time.Time, error) {
	if host == nil || model == nil || node.Identity.BootID != model.BootID ||
		node.Identity.TimeNamespace != model.TimeNamespace ||
		!bound.valid() ||
		!window.Clock.valid() {
		return time.Time{}, time.Time{}, errors.New(
			"reference reception lacks qualified shared-host and absolute clock bounds",
		)
	}
	if host.LatestNS < host.EarliestNS ||
		model.OffsetLowerNS > model.OffsetUpperNS ||
		model.LastNS <= model.FirstNS ||
		host.EarliestNS < model.FirstNS ||
		host.LatestNS > model.LastNS {
		return time.Time{}, time.Time{}, errors.New(
			"reference reception exceeds paired clock coverage",
		)
	}
	add := func(a, b int64) (int64, error) {
		if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b {
			return 0, errors.New(
				"reference reception clock coordinate overflows",
			)
		}
		return a + b, nil
	}
	lo, err := add(host.EarliestNS, model.OffsetLowerNS)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	hi, err := add(host.LatestNS, model.OffsetUpperNS)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	lo, err = add(lo, -bound.UncertaintyNS)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	hi, err = add(hi, bound.UncertaintyNS)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return time.Unix(0, lo).UTC(), time.Unix(0, hi).UTC(), nil
}

// ReduceFirstReceptionDistributions retains one sample per expected peer block,
// including missing candidates. Exact zero and negative delays remain finite.
func ReduceFirstReceptionDistributions(
	rows []FirstReception,
) ([]FirstReceptionDistribution, error) {
	groups := map[string]*FirstReceptionDistribution{}
	seen := map[string]bool{}
	for _, row := range rows {
		if row.Node == "" || row.Generation == 0 || !referenceHash(row.Hash) ||
			row.Kind == "" ||
			row.Boundary == "" {
			return nil, errors.New(
				"first-reception distribution lacks block identity",
			)
		}
		item := fmt.Sprintf("%q/%d/%q", row.Node, row.Generation, row.Hash)
		observer := fmt.Sprintf("%q/%d", row.Node, row.Generation)
		key := observer + "/" + row.Kind + "/" + row.Boundary
		if seen[key+"/"+item] {
			return nil, errors.New(
				"duplicate first-reception distribution member",
			)
		}
		seen[key+"/"+item] = true
		if groups[key] == nil {
			groups[key] = &FirstReceptionDistribution{
				Aggregation:      "per_observer",
				Observer:         observer,
				Kind:             row.Kind,
				Boundary:         row.Boundary,
				Unit:             "ns",
				WindowPopulation: "block_slot_start",
			}
		}
		g := groups[key]
		if !row.ExpectedPeerReception {
			g.ExcludedLocalBlocks = append(g.ExcludedLocalBlocks, item)
			continue
		}
		membership := "unqualified"
		if row.SlotOccurrence != nil {
			membership = row.SlotOccurrence.Location
		}
		copyBound := func(p *int64) *int64 {
			if p == nil {
				return nil
			}
			v := *p
			return &v
		}
		g.Samples = append(
			g.Samples,
			WindowIntervalSample{
				Item:        item,
				Membership:  membership,
				LowerNS:     copyBound(row.LowerNS),
				UpperNS:     copyBound(row.UpperNS),
				Unavailable: row.Unavailable,
			},
		)
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var result []FirstReceptionDistribution
	for _, k := range keys {
		g := groups[k]
		if g == nil {
			return nil, errors.New(
				"first reception is missing its distribution population",
			)
		}
		slices.Sort(g.ExcludedLocalBlocks)
		slices.SortFunc(
			g.Samples,
			func(a, b WindowIntervalSample) int { return cmp.Compare(a.Item, b.Item) },
		)
		for _, f := range ioStandardCentiles() {
			q, err := BoundWindowIntervalQuantile(
				g.Samples,
				f.Numerator,
				f.Denominator,
			)
			if err != nil {
				return nil, err
			}
			g.Quantiles = append(g.Quantiles, q)
		}
		result = append(result, *g)
	}
	return result, nil
}

// ReduceClusterFirstReceptions selects the fastest eligible observer for each
// block and reception kind. It takes the minimum of interval endpoints. A
// missing lower endpoint at any eligible observer leaves the aggregate lower
// endpoint unbounded because that observer may have been fastest; any finite
// upper endpoint still proves an upper bound for the minimum.
func ReduceClusterFirstReceptions(
	nodes []NodeResources,
	generations map[string]uint64,
) ([]ClusterFirstReception, error) {
	type member struct {
		row      *FirstReception
		identity string
	}
	type block struct {
		members map[string]member
	}
	observers := map[string]string{}
	blocks := map[string]*block{}
	for _, node := range nodes {
		if !node.Eligible {
			continue
		}
		generation := generations[node.Name]
		if node.Name == "" || generation == 0 {
			return nil, errors.New(
				"cluster first reception lacks an eligible observer lifetime",
			)
		}
		identity := fmt.Sprintf("%q/%d", node.Name, generation)
		if previous := observers[node.Name]; previous != "" {
			return nil, errors.New(
				"cluster first reception repeats an eligible observer",
			)
		}
		observers[node.Name] = identity
		for i := range node.FirstReceptions {
			row := &node.FirstReceptions[i]
			validBlock := referenceHash(row.Hash) &&
				row.Kind != "" && row.Boundary != ""
			if row.Node != node.Name || row.Generation != generation ||
				!validBlock {
				return nil, errors.New(
					"cluster first reception crosses an observer lifetime",
				)
			}
			key := row.Kind + "/" + row.Hash
			if blocks[key] == nil {
				blocks[key] = &block{members: map[string]member{}}
			}
			if _, ok := blocks[key].members[node.Name]; ok {
				return nil, errors.New(
					"cluster first reception repeats an observer block",
				)
			}
			blocks[key].members[node.Name] = member{
				row: row, identity: identity,
			}
		}
	}
	keys := make([]string, 0, len(blocks))
	for key := range blocks {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	result := make([]ClusterFirstReception, 0, len(keys))
	copyBound := func(value *int64) *int64 {
		if value == nil {
			return nil
		}
		copyValue := *value
		return &copyValue
	}
	for _, key := range keys {
		group := blocks[key]
		if group == nil {
			return nil, errors.New(
				"cluster first reception is missing its block population",
			)
		}
		var aggregate ClusterFirstReception
		fallbackBoundary := ""
		for name, identity := range observers {
			m, ok := group.members[name]
			if !ok {
				aggregate.EligibleObservers = append(
					aggregate.EligibleObservers,
					identity,
				)
				aggregate.UnboundedObservers = append(
					aggregate.UnboundedObservers,
					identity,
				)
				continue
			}
			row := m.row
			if fallbackBoundary == "" {
				fallbackBoundary = row.Boundary
			}
			if aggregate.Hash == "" {
				aggregate.Hash = row.Hash
				aggregate.Kind = row.Kind
			} else if aggregate.Hash != row.Hash || aggregate.Kind != row.Kind {
				return nil, errors.New(
					"cluster first reception combines different blocks",
				)
			}
			if !row.ExpectedPeerReception {
				aggregate.ExcludedLocalObservers = append(
					aggregate.ExcludedLocalObservers,
					m.identity,
				)
				continue
			}
			if row.LowerNS != nil && row.UpperNS != nil {
				if *row.LowerNS > *row.UpperNS || row.Unavailable != "" {
					return nil, errors.New(
						"cluster first reception has invalid finite bounds",
					)
				}
			} else if row.Unavailable == "" {
				return nil, errors.New(
					"cluster first reception has unbounded values without provenance",
				)
			}
			aggregate.EligibleObservers = append(
				aggregate.EligibleObservers,
				m.identity,
			)
			if aggregate.Boundary == "" {
				aggregate.Boundary = row.Boundary
			} else if aggregate.Boundary != row.Boundary {
				return nil, errors.New(
					"cluster first reception combines incomparable boundaries",
				)
			}
			if row.SlotOccurrence != nil {
				if aggregate.SlotOccurrence == nil {
					occurrence := *row.SlotOccurrence
					aggregate.SlotOccurrence = &occurrence
				} else if aggregate.SlotOccurrence.Earliest != row.SlotOccurrence.Earliest ||
					aggregate.SlotOccurrence.Latest != row.SlotOccurrence.Latest ||
					aggregate.SlotOccurrence.Location != row.SlotOccurrence.Location {
					return nil, errors.New(
						"cluster first reception has contradictory slot calendars",
					)
				}
			}
			if row.LowerNS == nil || row.UpperNS == nil {
				aggregate.UnboundedObservers = append(
					aggregate.UnboundedObservers,
					m.identity,
				)
			}
			if row.LowerNS != nil && (aggregate.LowerNS == nil ||
				*row.LowerNS < *aggregate.LowerNS) {
				aggregate.LowerNS = copyBound(row.LowerNS)
			}
			if row.UpperNS != nil && (aggregate.UpperNS == nil ||
				*row.UpperNS < *aggregate.UpperNS) {
				aggregate.UpperNS = copyBound(row.UpperNS)
			}
		}
		if aggregate.Hash == "" {
			return nil, errors.New(
				"cluster first reception lacks a block identity",
			)
		}
		if aggregate.Boundary == "" {
			aggregate.Boundary = fallbackBoundary
		}
		slices.Sort(aggregate.EligibleObservers)
		slices.Sort(aggregate.ExcludedLocalObservers)
		slices.Sort(aggregate.UnboundedObservers)
		if len(aggregate.EligibleObservers) == 0 {
			aggregate.LowerNS = nil
			aggregate.UpperNS = nil
			aggregate.Unavailable = "no peer observer remains after local-producer filtering"
		} else if len(aggregate.UnboundedObservers) > 0 {
			aggregate.LowerNS = nil
			aggregate.Unavailable = "one or more eligible observer receptions are missing or unbounded"
		}
		result = append(result, aggregate)
	}
	return result, nil
}

// ReduceClusterFirstReceptionDistributions builds the IO first-reception
// population: one fastest eligible observer sample per block.
func ReduceClusterFirstReceptionDistributions(
	rows []ClusterFirstReception,
) ([]FirstReceptionDistribution, error) {
	groups := map[string]*FirstReceptionDistribution{}
	seen := map[string]bool{}
	copyBound := func(value *int64) *int64 {
		if value == nil {
			return nil
		}
		copyValue := *value
		return &copyValue
	}
	for _, row := range rows {
		if !referenceHash(row.Hash) || row.Kind == "" || row.Boundary == "" {
			return nil, errors.New(
				"cluster first-reception distribution lacks block identity",
			)
		}
		key := row.Kind + "/" + row.Boundary
		if seen[key+"/"+row.Hash] {
			return nil, errors.New(
				"duplicate cluster first-reception distribution member",
			)
		}
		seen[key+"/"+row.Hash] = true
		if groups[key] == nil {
			groups[key] = &FirstReceptionDistribution{
				Aggregation:      "fastest_observer_per_block",
				Kind:             row.Kind,
				Boundary:         row.Boundary,
				Unit:             "ns",
				WindowPopulation: "block_slot_start",
			}
		}
		group := groups[key]
		if len(row.EligibleObservers) == 0 {
			group.ExcludedLocalBlocks = append(
				group.ExcludedLocalBlocks,
				row.Hash,
			)
			continue
		}
		membership := "unqualified"
		if row.SlotOccurrence != nil {
			membership = row.SlotOccurrence.Location
		}
		group.Samples = append(group.Samples, WindowIntervalSample{
			Item:        row.Hash,
			Membership:  membership,
			LowerNS:     copyBound(row.LowerNS),
			UpperNS:     copyBound(row.UpperNS),
			Unavailable: row.Unavailable,
		})
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	result := make([]FirstReceptionDistribution, 0, len(keys))
	for _, key := range keys {
		group := groups[key]
		if group == nil {
			return nil, errors.New(
				"cluster first reception is missing its distribution population",
			)
		}
		slices.Sort(group.ExcludedLocalBlocks)
		slices.SortFunc(group.Samples, func(a, b WindowIntervalSample) int {
			return cmp.Compare(a.Item, b.Item)
		})
		for _, fraction := range ioStandardCentiles() {
			quantile, err := BoundWindowIntervalQuantile(
				group.Samples,
				fraction.Numerator,
				fraction.Denominator,
			)
			if err != nil {
				return nil, err
			}
			group.Quantiles = append(group.Quantiles, quantile)
		}
		result = append(result, *group)
	}
	return result, nil
}
