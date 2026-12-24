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
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"
	"time"
)

// GHCWallAnchor retains both native and wall timestamps. GHC reads wall time
// before native time with separate APIs; their skew is not recorded. Since
// that read follows runtime initialization, NativeNS is a conservative upper
// bound on the skew. It must not be treated as a simultaneous zero-error pair.
type GHCWallAnchor struct {
	Event           GHCEvent  `json:"event"`
	ClockDomain     uint32    `json:"clock_domain"`
	WallUTC         time.Time `json:"wall_utc"`
	ReadSkewUpperNS uint64    `json:"read_skew_upper_ns,string"`
}

// GHCCollection keeps actual native GC boundaries and the generation collected.
// LiveBytes exists only for a major collection's own HEAP_LIVE event; Resources
// counter increments cannot substitute for that event.
type GHCCollection struct {
	Capability uint16    `json:"capability"`
	Ordinal    uint64    `json:"ordinal"`
	HeapCapset uint32    `json:"heap_capset"`
	Generation uint16    `json:"generation"`
	Major      bool      `json:"major"`
	Start      GHCEvent  `json:"start"`
	GlobalSync GHCEvent  `json:"global_sync"`
	Statistics GHCEvent  `json:"statistics"`
	End        GHCEvent  `json:"end"`
	LiveEvent  *GHCEvent `json:"live_event"`
	LiveBytes  *uint64   `json:"live_bytes"`
	DurationNS uint64    `json:"duration_ns,string"`
}

// GHCWorkerParticipation is a capability's participation in parallel GC,
// emitted by Capability.c around gcWorkerThread. It is not another process
// collection and has no independent generation or live-memory measurement.
// OverlappingCollections retains all native-time candidates rather than
// assigning a worker to a collection when the timestamps cannot decide it.
type GHCWorkerParticipation struct {
	Capability             uint16   `json:"capability"`
	Ordinal                uint64   `json:"ordinal"`
	Start                  GHCEvent `json:"start"`
	End                    GHCEvent `json:"end"`
	OverlappingCollections []uint64 `json:"overlapping_collections"`
}

// GHCCollections binds native GC observations to one attested process. Global
// event blocks can be flushed after capability blocks, so metadata is resolved
// independently of physical file order.
type GHCCollections struct {
	PID              uint32                   `json:"pid"`
	ProcessCapset    uint32                   `json:"process_capset"`
	RTSIdentifier    string                   `json:"rts_identifier"`
	Generations      uint16                   `json:"generations"`
	WallAnchors      []GHCWallAnchor          `json:"wall_anchors"`
	Collections      []GHCCollection          `json:"collections"`
	MajorCollections uint64                   `json:"major_collections"`
	MinorCollections uint64                   `json:"minor_collections"`
	Workers          []GHCWorkerParticipation `json:"workers"`
}

// ReduceGHCCollections follows the pinned GHC 9.6.7 Stats.c emission sites:
// GC_START, GC_STATS_GHC, backdated GC_END, then HEAP_LIVE for major GC only.
// It never interprets a minor GC's latest-live gauge as a major-GC measurement.
func ReduceGHCCollections(
	log *GHCEventLog,
	pid uint32,
) (*GHCCollections, error) {
	if log == nil || !log.Complete || pid == 0 {
		return nil, errors.New(
			"native GHC reduction needs a complete source and attested PID",
		)
	}
	for kind := uint16(200); kind <= 207; kind++ {
		if log.Counts[kind] != 0 {
			return nil, errors.New(
				"native GHC eventlog uses a concurrent nonmoving collector",
			)
		}
	}
	result := &GHCCollections{PID: pid}
	capsets := make(map[uint32]uint16)
	assignments := make(map[uint32]map[uint16]bool)
	processIDs := make(map[uint32]uint32)
	identifiers := make(map[uint32]string)
	heaps := make(map[uint32]uint16)
	var previousSequence uint64
	for _, event := range log.Events {
		if event.Sequence == 0 || event.Sequence <= previousSequence {
			return nil, errors.New(
				"GHC event source sequence is repeated or reversed",
			)
		}
		previousSequence = event.Sequence
		if size, fixed := map[uint16]int{9: 0, 10: 0, 25: 6, 26: 4, 27: 6, 28: 6, 32: 8, 43: 16, 51: 12, 52: 38, 53: 58, 54: 0}[event.Type]; fixed &&
			len(event.Payload) != size {
			return nil, errors.New(
				"GHC event payload differs from its native schema",
			)
		}
		p := event.Payload
		switch event.Type {
		case 25:
			id, kind := binary.BigEndian.Uint32(
				p,
			), binary.BigEndian.Uint16(
				p[4:],
			)
			if _, exists := capsets[id]; exists || kind < 1 || kind > 3 {
				return nil, errors.New("reused or invalid GHC capability set")
			}
			capsets[id] = kind
		case 27:
			id, capability := binary.BigEndian.Uint32(
				p,
			), binary.BigEndian.Uint16(
				p[4:],
			)
			if assignments[id] == nil {
				assignments[id] = make(map[uint16]bool)
			}
			assignments[id][capability] = true
		case 32:
			id, value := binary.BigEndian.Uint32(
				p,
			), binary.BigEndian.Uint32(
				p[4:],
			)
			if _, exists := processIDs[id]; exists || value != pid {
				return nil, errors.New(
					"GHC eventlog process identity differs from attestation",
				)
			}
			processIDs[id] = value
		case 29:
			if len(p) < 4 {
				return nil, errors.New("short GHC runtime identifier")
			}
			id := binary.BigEndian.Uint32(p)
			if _, exists := identifiers[id]; exists {
				return nil, errors.New("duplicate GHC runtime identifier")
			}
			identifiers[id] = string(p[4:])
		case 52:
			id, gens := binary.BigEndian.Uint32(
				p,
			), binary.BigEndian.Uint16(
				p[4:],
			)
			if _, exists := heaps[id]; exists || gens == 0 {
				return nil, errors.New(
					"invalid or duplicate GHC heap generation count",
				)
			}
			heaps[id] = gens
		case 43:
			id, seconds, nanoseconds := binary.BigEndian.Uint32(
				p,
			), binary.BigEndian.Uint64(
				p[4:12],
			), binary.BigEndian.Uint32(
				p[12:],
			)
			if seconds > math.MaxInt64 || nanoseconds >= 1_000_000_000 ||
				event.TimestampNS > math.MaxInt64 {
				return nil, errors.New("invalid GHC wall-clock anchor")
			}
			result.WallAnchors = append(
				result.WallAnchors,
				GHCWallAnchor{
					Event:       event,
					ClockDomain: id,
					WallUTC: time.Unix(int64(seconds), int64(nanoseconds)).
						UTC(),
					ReadSkewUpperNS: event.TimestampNS,
				},
			)
		}
	}
	if len(processIDs) != 1 {
		return nil, errors.New("GHC eventlog lacks one native process identity")
	}
	for id := range processIDs {
		result.ProcessCapset = id
	}
	result.RTSIdentifier = identifiers[result.ProcessCapset]
	if capsets[result.ProcessCapset] != 2 ||
		!strings.HasPrefix(result.RTSIdentifier, "GHC-9.6.7 ") ||
		len(heaps) != 1 ||
		heaps[result.ProcessCapset] == 0 ||
		len(result.WallAnchors) == 0 {
		return nil, errors.New(
			"GHC native metadata does not match the pinned process/heap/runtime profile",
		)
	}
	result.Generations = heaps[result.ProcessCapset]
	for _, anchor := range result.WallAnchors {
		shared := false
		for capability := range assignments[anchor.ClockDomain] {
			shared = shared || assignments[result.ProcessCapset][capability]
		}
		if capsets[anchor.ClockDomain] != 3 || !shared {
			return nil, errors.New(
				"GHC wall anchor belongs to another clock domain",
			)
		}
	}
	type pending struct {
		start   *GHCEvent
		sync    *GHCEvent
		stats   *GHCEvent
		end     *GHCEvent
		live    *GHCEvent
		ordinal uint64
	}
	active := make(map[uint16]*pending)
	finish := func(capability uint16, p *pending) error {
		if p == nil {
			return nil
		}
		if p.start == nil || p.end == nil ||
			p.end.TimestampNS < p.start.TimestampNS ||
			!assignments[result.ProcessCapset][capability] {
			return errors.New("unpaired native GHC collection")
		}
		if p.sync == nil && p.stats == nil && p.live == nil {
			result.Workers = append(result.Workers, GHCWorkerParticipation{
				Capability: capability, Ordinal: p.ordinal,
				Start: *p.start, End: *p.end,
			})
			return nil
		}
		if p.sync == nil || p.stats == nil ||
			p.sync.TimestampNS < p.end.TimestampNS ||
			p.stats.TimestampNS < p.sync.TimestampNS {
			return errors.New(
				"unpaired native GHC collection statistics/synchronization",
			)
		}
		heap, gen := binary.BigEndian.Uint32(
			p.stats.Payload,
		), binary.BigEndian.Uint16(
			p.stats.Payload[4:],
		)
		if heap != result.ProcessCapset || gen >= result.Generations ||
			!assignments[heap][capability] ||
			p.end.TimestampNS < p.start.TimestampNS {
			return errors.New(
				"GHC collection changes heap, capability, generation or native order",
			)
		}
		major := gen == result.Generations-1
		if major != (p.live != nil) {
			return errors.New(
				"GHC major/minor collection has contradictory live-memory membership",
			)
		}
		collection := GHCCollection{
			Capability: capability,
			Ordinal:    p.ordinal,
			HeapCapset: heap,
			Generation: gen,
			Major:      major,
			Start:      *p.start,
			GlobalSync: *p.sync,
			Statistics: *p.stats,
			End:        *p.end,
			DurationNS: p.end.TimestampNS - p.start.TimestampNS,
		}
		if p.live != nil {
			if binary.BigEndian.Uint32(p.live.Payload) != heap ||
				p.live.TimestampNS < p.stats.TimestampNS {
				return errors.New(
					"GHC live-memory observation is not after its own collection",
				)
			}
			value := binary.BigEndian.Uint64(p.live.Payload[4:])
			collection.LiveBytes = &value
			collection.LiveEvent = p.live
			result.MajorCollections++
		} else {
			result.MinorCollections++
		}
		result.Collections = append(result.Collections, collection)
		return nil
	}
	for i := range log.Events {
		event := &log.Events[i]
		if event.Type != 9 && event.Type != 10 && event.Type != 51 &&
			event.Type != 53 && event.Type != 54 {
			continue
		}
		if event.Capability == 65535 {
			return nil, errors.New("GHC collection event has no capability")
		}
		p := active[event.Capability]
		switch event.Type {
		case 9:
			ordinal := uint64(1)
			if p != nil {
				if err := finish(event.Capability, p); err != nil {
					return nil, err
				}
				ordinal = p.ordinal + 1
			}
			active[event.Capability] = &pending{start: event, ordinal: ordinal}
		case 54:
			if p == nil || p.sync != nil || p.stats != nil || p.end != nil {
				return nil, errors.New(
					"GHC global sync lacks its own active collection",
				)
			}
			p.sync = event
		case 53:
			if p == nil || p.sync == nil || p.stats != nil || p.end != nil {
				return nil, errors.New(
					"GHC statistics lack their own active collection",
				)
			}
			p.stats = event
		case 10:
			if p == nil || p.end != nil || (p.sync != nil && p.stats == nil) {
				return nil, errors.New(
					"GHC end lacks its own collection statistics",
				)
			}
			p.end = event
		case 51:
			if p == nil || p.end == nil || p.live != nil {
				return nil, errors.New(
					"GHC live data lack a unique completed collection",
				)
			}
			p.live = event
		}
	}
	for capability, p := range active {
		if err := finish(capability, p); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(result.Collections, func(a, b GHCCollection) int {
		if a.Start.TimestampNS < b.Start.TimestampNS {
			return -1
		}
		if a.Start.TimestampNS > b.Start.TimestampNS {
			return 1
		}
		if a.Capability < b.Capability {
			return -1
		}
		if a.Capability > b.Capability {
			return 1
		}
		return 0
	})
	for i := range result.Workers {
		worker := &result.Workers[i]
		for j, collection := range result.Collections {
			if worker.Capability != collection.Capability &&
				worker.Start.TimestampNS <= collection.End.TimestampNS &&
				collection.Start.TimestampNS <= worker.End.TimestampNS {
				worker.OverlappingCollections = append(
					worker.OverlappingCollections,
					uint64(j),
				)
			}
		}
		if len(worker.OverlappingCollections) == 0 {
			return nil, errors.New(
				"GHC worker participation lacks a process collection",
			)
		}
	}
	slices.SortFunc(result.Workers, func(a, b GHCWorkerParticipation) int {
		if a.Start.TimestampNS < b.Start.TimestampNS {
			return -1
		}
		if a.Start.TimestampNS > b.Start.TimestampNS {
			return 1
		}
		if a.Capability < b.Capability {
			return -1
		}
		if a.Capability > b.Capability {
			return 1
		}
		return 0
	})
	return result, nil
}
