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
	"math"
	"time"
)

// GHCCollectionHostTiming maps native GHC events into the shared Linux clock.
// Absolute UTC qualification is independent and remains in GHCCollectionTiming.
type GHCCollectionHostTiming struct {
	Collection       uint64          `json:"collection"`
	NativeDurationNS uint64          `json:"native_duration_ns,string"`
	Start            HostMembership  `json:"start"`
	End              HostMembership  `json:"end"`
	Live             *HostMembership `json:"live"`
	Inside           bool            `json:"inside"`
}

// QualifyGHCHostCollections preserves runtime anchor read skew while joining
// processes whose boot and time namespace have already been verified by the
// recording reader. No NTP error is introduced into a common-host clock join.
func QualifyGHCHostCollections(
	analysis *GHCCollections,
	model HostClockModel,
	window HostWindow,
) ([]GHCCollectionHostTiming, error) {
	if analysis == nil || analysis.PID == 0 || len(analysis.WallAnchors) == 0 {
		return nil, errors.New("missing native GHC host-clock anchors")
	}
	var rows []GHCCollectionHostTiming
	for i, collection := range analysis.Collections {
		start, err := boundGHCHostEvent(
			collection.Start,
			analysis.WallAnchors,
			model,
			window,
		)
		if err != nil {
			return nil, err
		}
		end, err := boundGHCHostEvent(
			collection.End,
			analysis.WallAnchors,
			model,
			window,
		)
		if err != nil {
			return nil, err
		}
		row := GHCCollectionHostTiming{
			Collection:       uint64(i),
			NativeDurationNS: collection.DurationNS,
			Start:            start,
			End:              end,
			Inside: start.Location == "inside" &&
				end.Location == "inside",
		}
		if collection.LiveEvent != nil {
			live, err := boundGHCHostEvent(
				*collection.LiveEvent,
				analysis.WallAnchors,
				model,
				window,
			)
			if err != nil {
				return nil, err
			}
			row.Live = &live
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func boundGHCHostEvent(
	event GHCEvent,
	anchors []GHCWallAnchor,
	model HostClockModel,
	window HostWindow,
) (HostMembership, error) {
	var earliest, latest time.Time
	if event.TimestampNS > math.MaxInt64 {
		return HostMembership{}, errors.New(
			"native GHC host-clock event overflows",
		)
	}
	for i, anchor := range anchors {
		if anchor.Event.TimestampNS > math.MaxInt64 ||
			anchor.ReadSkewUpperNS > math.MaxInt64 ||
			anchor.ReadSkewUpperNS != anchor.Event.TimestampNS ||
			anchor.WallUTC.IsZero() {
			return HostMembership{}, errors.New(
				"invalid native GHC host-clock anchor",
			)
		}
		// GHC reads the wall clock before its elapsed clock. Initialization bounds
		// the intervening read skew, which cannot be assumed to be zero.
		if _, err := model.Occurrence(anchor.WallUTC, anchor.WallUTC.Add(time.Duration(anchor.ReadSkewUpperNS)), window); err != nil {
			return HostMembership{}, err
		}
		nominal := anchor.WallUTC.Add(
			time.Duration(
				int64(event.TimestampNS) - int64(anchor.Event.TimestampNS),
			),
		)
		upper := nominal.Add(time.Duration(anchor.ReadSkewUpperNS))
		if i == 0 || nominal.After(earliest) {
			earliest = nominal
		}
		if i == 0 || upper.Before(latest) {
			latest = upper
		}
	}
	if len(anchors) == 0 || latest.Before(earliest) {
		return HostMembership{}, errors.New(
			"GHC host-clock anchors contradict their read bounds",
		)
	}
	return model.Occurrence(earliest, latest, window)
}

// ReferenceSnapshotHostTiming retains native completed-write boundaries in the
// same Linux clock as the GHC rows. It does not assert durable fsync completion.
type ReferenceSnapshotHostTiming struct {
	Sequence         uint64         `json:"sequence"`
	Start            HostMembership `json:"start"`
	End              HostMembership `json:"end"`
	CompletionInside bool           `json:"completion_inside"`
}

// QualifyReferenceHostSnapshots maps completed writes, preserving both duration
// rounding bounds. Starting edges remain in the original snapshot population.
func QualifyReferenceHostSnapshots(
	snapshots []ReferenceSnapshot,
	model HostClockModel,
	window HostWindow,
) ([]ReferenceSnapshotHostTiming, error) {
	var rows []ReferenceSnapshotHostTiming
	for _, snapshot := range snapshots {
		if !snapshot.Completed {
			continue
		}
		if snapshot.DurationLowerNS < 0 ||
			snapshot.DurationUpperNS < snapshot.DurationLowerNS {
			return nil, errors.New("invalid native snapshot duration bounds")
		}
		at := snapshot.Observation.UTC
		end, err := model.Occurrence(at, at, window)
		if err != nil {
			return nil, err
		}
		start, err := model.Occurrence(
			at.Add(-time.Duration(snapshot.DurationUpperNS)),
			at.Add(-time.Duration(snapshot.DurationLowerNS)),
			window,
		)
		if err != nil {
			return nil, err
		}
		rows = append(
			rows,
			ReferenceSnapshotHostTiming{
				Sequence:         snapshot.Observation.Sequence,
				Start:            start,
				End:              end,
				CompletionInside: end.Location == "inside",
			},
		)
	}
	return rows, nil
}

// GHCHostSnapshotLiveData retains every major collection, including ambiguous
// snapshot boundaries and samples outside the measurement window.
type GHCHostSnapshotLiveData struct {
	Collection            uint64                  `json:"collection"`
	LiveBytes             uint64                  `json:"live_bytes"`
	Timing                GHCCollectionHostTiming `json:"timing"`
	SnapshotRelation      string                  `json:"snapshot_relation"`
	SnapshotCompletions   []uint64                `json:"snapshot_completions"`
	IOSnapshotRelation    string                  `json:"io_snapshot_relation"`
	IOSnapshotCompletions []uint64                `json:"io_snapshot_completions"`
}

func correlateGHCHostSnapshots(
	analysis *GHCCollections,
	timings []GHCCollectionHostTiming,
	snapshots []ReferenceSnapshotHostTiming,
) ([]GHCHostSnapshotLiveData, error) {
	if analysis == nil || len(timings) != len(analysis.Collections) {
		return nil, errors.New(
			"host snapshot correlation lacks complete GHC population",
		)
	}
	var rows []GHCHostSnapshotLiveData
	for i, collection := range analysis.Collections {
		timing := timings[i]
		if timing.Collection != uint64(i) ||
			timing.NativeDurationNS != collection.DurationNS {
			return nil, errors.New(
				"GHC host timing differs from native collection",
			)
		}
		if !collection.Major {
			continue
		}
		if collection.LiveBytes == nil || collection.LiveEvent == nil ||
			timing.Live == nil {
			return nil, errors.New(
				"major GHC host-clock collection lacks live event",
			)
		}
		row := GHCHostSnapshotLiveData{
			Collection:         uint64(i),
			LiveBytes:          *collection.LiveBytes,
			Timing:             timing,
			SnapshotRelation:   "outside",
			IOSnapshotRelation: "outside",
		}
		live := timing.Live
		for _, snapshot := range snapshots {
			extendedEarliest, err := distributionAdd(
				snapshot.End.EarliestNS,
				int64(ioSnapshotAnalysisExtension),
			)
			if err != nil {
				return nil, err
			}
			extendedLatest, err := distributionAdd(
				snapshot.End.LatestNS,
				int64(ioSnapshotAnalysisExtension),
			)
			if err != nil {
				return nil, err
			}
			actualOverlap := live.LatestNS >= snapshot.Start.EarliestNS &&
				live.EarliestNS < snapshot.End.LatestNS
			if actualOverlap {
				row.SnapshotCompletions = append(
					row.SnapshotCompletions,
					snapshot.Sequence,
				)
				if live.EarliestNS >= snapshot.Start.LatestNS &&
					live.LatestNS < snapshot.End.EarliestNS {
					row.SnapshotRelation = "during"
				} else if row.SnapshotRelation != "during" {
					row.SnapshotRelation = "boundary"
				}
			}
			if live.LatestNS < snapshot.Start.EarliestNS ||
				live.EarliestNS >= extendedLatest {
				continue
			}
			row.IOSnapshotCompletions = append(
				row.IOSnapshotCompletions,
				snapshot.Sequence,
			)
			if live.EarliestNS >= snapshot.Start.LatestNS &&
				live.LatestNS < extendedEarliest {
				row.IOSnapshotRelation = "during"
			} else if row.IOSnapshotRelation != "during" {
				row.IOSnapshotRelation = "boundary"
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}
