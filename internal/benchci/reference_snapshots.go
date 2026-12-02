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
	"math/big"
	"strconv"
	"strings"
	"time"
)

// ReferenceSnapshot keeps the actual TookSnapshot edge. The pinned V2InMemory
// completion encloses writing and closing state, table and metadata files; it
// does not establish the local durable-sync boundary used by Dingo snapshots.
// Nanosecond bounds retain subnanosecond precision in the original seconds.
type ReferenceSnapshot struct {
	Observation      ReferenceObservation `json:"observation"`
	Point            *ReferencePoint      `json:"point"`
	Completed        bool                 `json:"completed"`
	Seconds          json.RawMessage      `json:"seconds"`
	DurationLowerNS  int64                `json:"duration_lower_ns"`
	DurationUpperNS  int64                `json:"duration_upper_ns"`
	Start            *UTCMembership       `json:"start"`
	End              *UTCMembership       `json:"end"`
	CompletionInside bool                 `json:"completion_inside"`
	Unavailable      string               `json:"unavailable"`
}

// ReduceReferenceSnapshots counts only completed writes and preserves optional
// starts separately. A scheduled request cannot become a completed snapshot.
func ReduceReferenceSnapshots(
	observations []ReferenceObservation,
	source UTCBound,
	window UTCWindow,
) ([]ReferenceSnapshot, error) {
	var result []ReferenceSnapshot
	var name string
	var generation, sequence uint64
	for _, observation := range observations {
		if observation.Namespace != "ChainDB.LedgerEvent.Snapshot.TookSnapshot" {
			continue
		}
		if observation.Source == "" || observation.Generation == 0 ||
			observation.Sequence == 0 ||
			observation.UTC.IsZero() ||
			(name != "" && (name != observation.Source || generation != observation.Generation || sequence >= observation.Sequence)) {
			return nil, errors.New(
				"snapshot observations cross process identity or source order",
			)
		}
		name, generation, sequence = observation.Source, observation.Generation, observation.Sequence
		fields, err := referenceObject(
			observation.Fields["enclosedTime"],
			"edge",
		)
		if err != nil {
			return nil, err
		}
		row := ReferenceSnapshot{Observation: observation}
		if raw, present := observation.Fields["tip"]; present {
			var text string
			if err := json.Unmarshal(raw, &text); err != nil {
				return nil, err
			}
			point, err := ParseReferenceSnapshotPoint(text)
			if err != nil {
				return nil, err
			}
			row.Point = &point
		}
		var label string
		if json.Unmarshal(fields["edge"], &label) == nil {
			if label != "Starting" {
				return nil, errors.New("unknown reference snapshot edge")
			}
			result = append(result, row)
			continue
		}
		if err = validateReferenceValue(fields["edge"], "number"); err != nil {
			return nil, err
		}
		text := string(fields["edge"])
		if len(text) > 128 {
			return nil, errors.New(
				"snapshot duration exceeds numeric reader budget",
			)
		}
		if position := strings.IndexAny(text, "eE"); position >= 0 {
			exponent, err := strconv.ParseInt(text[position+1:], 10, 32)
			if err != nil || exponent < -1024 || exponent > 1024 {
				return nil, errors.New(
					"snapshot duration exponent exceeds numeric reader budget",
				)
			}
		}
		seconds, ok := new(big.Rat).SetString(string(fields["edge"]))
		if !ok || seconds.Sign() < 0 {
			return nil, errors.New("invalid reference snapshot duration")
		}
		scaled := new(big.Rat).Mul(seconds, big.NewRat(1_000_000_000, 1))
		lower, remainder := new(big.Int), new(big.Int)
		lower.QuoRem(scaled.Num(), scaled.Denom(), remainder)
		upper := new(big.Int).Set(lower)
		if remainder.Sign() != 0 {
			upper.Add(upper, big.NewInt(1))
		}
		if !lower.IsInt64() || !upper.IsInt64() {
			return nil, errors.New(
				"reference snapshot duration exceeds nanosecond range",
			)
		}
		row.Completed, row.Seconds = true, append(
			json.RawMessage(nil),
			fields["edge"]...)
		row.DurationLowerNS, row.DurationUpperNS = lower.Int64(), upper.Int64()
		if !source.valid() || !window.Clock.valid() {
			row.Unavailable = "UTC clock not qualified for snapshot write windows"
			result = append(result, row)
			continue
		}
		end, err := QualifyUTCOccurrence(observation.UTC, source, window)
		if err != nil {
			return nil, err
		}
		start := UTCMembership{
			Earliest: end.Earliest.Add(-time.Duration(row.DurationUpperNS)),
			Latest:   end.Latest.Add(-time.Duration(row.DurationLowerNS)),
		}
		start.Location = classifyUTCInterval(start, window)
		row.Start, row.End = &start, &end
		row.CompletionInside = end.Location == "inside"
		result = append(result, row)
	}
	return result, nil
}

// GHCSnapshotLiveData retains actual major-GC heap measurements alongside every
// uncertain or outside-window row. Values remain GHC-specific, in bytes.
type GHCSnapshotLiveData struct {
	Collection            uint64              `json:"collection"`
	LiveBytes             uint64              `json:"live_bytes"`
	Timing                GHCCollectionTiming `json:"timing"`
	SnapshotRelation      string              `json:"snapshot_relation"`
	SnapshotCompletions   []uint64            `json:"snapshot_completions"`
	IOSnapshotRelation    string              `json:"io_snapshot_relation"`
	IOSnapshotCompletions []uint64            `json:"io_snapshot_completions"`
}

const ioSnapshotAnalysisExtension = 5 * time.Second

// correlateGHCLiveWithSnapshots retains both the actual half-open snapshot
// write window and IO's window through five seconds after completion.
// Boundary overlaps remain ambiguous.
func correlateGHCLiveWithSnapshots(
	analysis *GHCCollections,
	timings []GHCCollectionTiming,
	snapshots []ReferenceSnapshot,
) ([]GHCSnapshotLiveData, error) {
	if analysis == nil || len(timings) != len(analysis.Collections) {
		return nil, errors.New(
			"GHC snapshot correlation lacks the complete collection population",
		)
	}
	var result []GHCSnapshotLiveData
	for i, collection := range analysis.Collections {
		if timings[i].Collection != uint64(i) ||
			timings[i].NativeDurationNS != collection.DurationNS {
			return nil, errors.New(
				"GHC snapshot timing differs from its native collection",
			)
		}
		if !collection.Major {
			continue
		}
		if collection.LiveBytes == nil || collection.LiveEvent == nil {
			return nil, errors.New(
				"major GHC snapshot sample lacks native live memory",
			)
		}
		row := GHCSnapshotLiveData{
			Collection:         uint64(i),
			LiveBytes:          *collection.LiveBytes,
			Timing:             timings[i],
			SnapshotRelation:   "outside",
			IOSnapshotRelation: "outside",
		}
		if row.Timing.Live == nil {
			row.SnapshotRelation = "unqualified"
			row.IOSnapshotRelation = "unqualified"
			result = append(result, row)
			continue
		}
		for _, snapshot := range snapshots {
			if !snapshot.Completed {
				continue
			}
			if snapshot.Start == nil || snapshot.End == nil {
				return nil, errors.New(
					"qualified GHC live data cannot join an unqualified snapshot window",
				)
			}
			live := row.Timing.Live
			actualOverlap := !live.Latest.Before(snapshot.Start.Earliest) &&
				live.Earliest.Before(snapshot.End.Latest)
			if actualOverlap {
				row.SnapshotCompletions = append(
					row.SnapshotCompletions,
					snapshot.Observation.Sequence,
				)
				if !live.Earliest.Before(snapshot.Start.Latest) &&
					live.Latest.Before(snapshot.End.Earliest) {
					row.SnapshotRelation = "during"
				} else if row.SnapshotRelation != "during" {
					row.SnapshotRelation = "boundary"
				}
			}
			extendedEarliest := snapshot.End.Earliest.Add(
				ioSnapshotAnalysisExtension,
			)
			extendedLatest := snapshot.End.Latest.Add(
				ioSnapshotAnalysisExtension,
			)
			if live.Latest.Before(snapshot.Start.Earliest) ||
				!live.Earliest.Before(extendedLatest) {
				continue
			}
			row.IOSnapshotCompletions = append(
				row.IOSnapshotCompletions,
				snapshot.Observation.Sequence,
			)
			if !live.Earliest.Before(snapshot.Start.Latest) &&
				live.Latest.Before(extendedEarliest) {
				row.IOSnapshotRelation = "during"
			} else if row.IOSnapshotRelation != "during" {
				row.IOSnapshotRelation = "boundary"
			}
		}
		result = append(result, row)
	}
	return result, nil
}
