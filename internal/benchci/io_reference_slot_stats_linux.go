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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"
)

// IOReferenceSlotStats retains the final per-slot boundaries after replaying
// locli's overwrite semantics. Missing sequential boundaries remain nil and
// are omitted from their CDF population. BlockGap belongs to every slot.
type IOReferenceSlotStats struct {
	StartedSeconds          *string `json:"started_seconds"`
	StartedUnavailable      string  `json:"started_unavailable"`
	BlockContextSeconds     *string `json:"block_context_seconds"`
	BlockContextUnavailable string  `json:"block_context_unavailable"`
	LedgerStateSeconds      *string `json:"ledger_state_seconds"`
	LedgerStateUnavailable  string  `json:"ledger_state_unavailable"`
	LedgerViewSeconds       *string `json:"ledger_view_seconds"`
	LedgerViewUnavailable   string  `json:"ledger_view_unavailable"`
	LeadingSeconds          *string `json:"leading_seconds"`
	LeadingUnavailable      string  `json:"leading_unavailable"`
	BlockGap                *uint64 `json:"block_gap"`
}

func ioReferenceSlotStartLateness(
	schedule SlotClockSchedule,
	slot uint64,
	started time.Time,
) (*string, string, error) {
	if started.IsZero() {
		return nil, "", nil
	}
	system, ok := new(big.Int).SetString(
		schedule.SystemStartPicoseconds,
		10,
	)
	if !ok {
		return nil, "", errors.New(
			"IO reference slot start has an invalid system start",
		)
	}
	if len(schedule.Eras) == 0 {
		return nil, "reference slot calendar lacks pinned locli fixed slot geometry", nil
	}
	fixed := schedule.Eras[0].SlotLengthMS
	if schedule.Eras[0].BeginSlot != 0 || fixed == 0 {
		return nil, "reference slot calendar does not reproduce pinned locli fixed slot geometry", nil
	}
	covered := false
	for _, era := range schedule.Eras {
		begin, ok := new(big.Int).SetString(era.BeginPicoseconds, 10)
		if !ok || begin.Sign() < 0 || era.SlotLengthMS == 0 {
			return nil, "", errors.New(
				"IO reference slot start has invalid era geometry",
			)
		}
		expected := new(big.Int).Mul(
			new(big.Int).SetUint64(era.BeginSlot),
			new(big.Int).SetUint64(fixed),
		)
		expected.Mul(expected, big.NewInt(1_000_000_000))
		if era.SlotLengthMS != fixed || begin.Cmp(expected) != 0 {
			return nil, "reference slot calendar does not reproduce pinned locli fixed slot geometry", nil
		}
		covered = covered || slot >= era.BeginSlot &&
			(era.EndSlot == nil || slot < *era.EndSlot)
	}
	if !covered {
		return nil, "", fmt.Errorf(
			"reference slot %d is %w",
			slot,
			errSlotClockCoverage,
		)
	}
	offset := new(big.Int).Mul(
		new(big.Int).SetUint64(slot),
		new(big.Int).SetUint64(fixed),
	)
	offset.Mul(offset, big.NewInt(1_000_000_000))
	scheduled := new(big.Int).Add(system, offset)
	observed := new(big.Int).Add(
		new(big.Int).Mul(
			big.NewInt(started.Unix()),
			big.NewInt(1_000_000_000_000),
		),
		new(big.Int).Mul(
			big.NewInt(int64(started.Nanosecond())),
			big.NewInt(1000),
		),
	)
	delta := new(big.Int).Sub(observed, scheduled)
	value := new(big.Rat).SetFrac(
		delta,
		big.NewInt(1_000_000_000_000),
	).RatString()
	return &value, "", nil
}

type ioReferenceTimelineSlot struct {
	started, blockContext   time.Time
	ledgerState, ledgerView time.Time
	leading                 time.Time
	blockGap                uint64
}

func ioReferenceObservationSlot(o ReferenceObservation) (uint64, error) {
	if o.ForgeContext != nil {
		return o.ForgeContext.Slot, nil
	}
	var slot uint64
	if err := json.Unmarshal(o.Fields["slot"], &slot); err != nil {
		return 0, err
	}
	return slot, nil
}

func ioReferenceSystemStartRelation(
	schedule SlotClockSchedule,
	at time.Time,
) (int, error) {
	system, ok := new(big.Int).SetString(
		schedule.SystemStartPicoseconds,
		10,
	)
	if !ok || at.IsZero() || len(schedule.Eras) == 0 ||
		schedule.Eras[0].BeginSlot != 0 {
		return 0, errors.New("invalid IO reference timeline clock")
	}
	observation := new(big.Int).Mul(
		big.NewInt(at.UnixNano()),
		big.NewInt(1000),
	)
	return observation.Cmp(system), nil
}

func ioReferenceDuration(
	from, to time.Time,
) (*string, string) {
	if from.IsZero() || to.IsZero() {
		return nil, ""
	}
	fromNS := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(from.Unix()), big.NewInt(1_000_000_000)),
		big.NewInt(int64(from.Nanosecond())),
	)
	toNS := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(to.Unix()), big.NewInt(1_000_000_000)),
		big.NewInt(int64(to.Nanosecond())),
	)
	delta := new(big.Int).Sub(toNS, fromNS)
	if delta.Sign() < 0 {
		return nil,
			"reference UTC boundaries are reversed; native monotonic spans remain separate"
	}
	value := new(big.Rat).SetFrac(delta, big.NewInt(1_000_000_000)).RatString()
	return &value, ""
}

func ioReferenceSlotStats(
	node NodeResources,
	accepted []IOSlotCadenceSlot,
	schedule SlotClockSchedule,
) (string, string, error) {
	if len(node.Reference) == 0 {
		return "", "complete ordered reference observations were not recorded", nil
	}
	rows := slices.Clone(node.Reference)
	slices.SortFunc(rows, func(a, b ReferenceObservation) int {
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	for i, row := range rows {
		if row.Source != node.Name || row.Generation == 0 || row.Sequence == 0 ||
			i > 0 && (rows[i-1].Sequence >= row.Sequence ||
				rows[i-1].Generation != row.Generation) {
			return "", "", errors.New(
				"IO reference slot timeline crosses source order or generation",
			)
		}
		if row.UTC.IsZero() {
			return "",
				"complete ordered reference observations lack a UTC timestamp",
				nil
		}
	}
	relation, err := ioReferenceSystemStartRelation(schedule, rows[0].UTC)
	if err != nil {
		return "", "", err
	}
	currentSlot := uint64(0)
	if relation >= 0 {
		currentSlot, err = ioSlotAt(schedule, rows[0].UTC)
		if err != nil {
			return "", "", err
		}
	}
	timeline := map[uint64]*ioReferenceTimelineSlot{
		currentSlot: {},
	}
	lastBlockSlot := uint64(0)
	blockNumber := uint64(0)
	extend := func(slot uint64) error {
		if slot <= currentSlot {
			return nil
		}
		if slot-currentSlot-1 >= 1000 {
			return errors.New("IO reference timeline slot gap is at least 1000")
		}
		for next := currentSlot + 1; next <= slot; next++ {
			if next < lastBlockSlot {
				return errors.New("IO reference timeline block slot is in the future")
			}
			timeline[next] = &ioReferenceTimelineSlot{
				blockGap: next - lastBlockSlot,
			}
			if next == math.MaxUint64 {
				break
			}
		}
		currentSlot = slot
		return nil
	}
	existing := func(slot uint64) (*ioReferenceTimelineSlot, error) {
		if slot > currentSlot {
			return nil, errors.New(
				"IO reference forge event names a future timeline slot",
			)
		}
		result := timeline[slot]
		if result == nil {
			return nil, errors.New(
				"IO reference forge event names an unrepresented past slot",
			)
		}
		return result, nil
	}
	for _, row := range rows {
		relation, err := ioReferenceSystemStartRelation(schedule, row.UTC)
		if err != nil {
			return "", "", err
		}
		if relation < 0 {
			continue
		}
		switch row.Namespace {
		case "Resources":
			slot, err := ioSlotAt(schedule, row.UTC)
			if err != nil {
				return "", "", err
			}
			if err = extend(slot); err != nil {
				return "", "", err
			}
			if _, err = existing(slot); err != nil {
				return "", "", err
			}
		case "Forge.Loop.StartLeadershipCheck":
			slot, err := ioReferenceObservationSlot(row)
			if err != nil {
				return "", "", err
			}
			if err = extend(slot); err != nil {
				return "", "", err
			}
			state, err := existing(slot)
			if err != nil {
				return "", "", err
			}
			state.started = row.UTC
		case "Forge.Loop.BlockContext":
			slot, err := ioReferenceObservationSlot(row)
			if err != nil {
				return "", "", err
			}
			state, err := existing(slot)
			if err != nil {
				return "", "", err
			}
			var nextBlockNumber uint64
			if row.ForgeContext != nil {
				nextBlockNumber = row.ForgeContext.BlockNumber
			} else if err = json.Unmarshal(
				row.Fields["blockNo"],
				&nextBlockNumber,
			); err != nil {
				return "", "", err
			}
			changed := nextBlockNumber != blockNumber
			if changed {
				state.blockGap = 0
				lastBlockSlot = currentSlot
			} else {
				head, err := existing(currentSlot)
				if err != nil {
					return "", "", err
				}
				state.blockGap = head.blockGap
			}
			blockNumber = nextBlockNumber
			state.blockContext = row.UTC
		case "Forge.Loop.LedgerState", "Forge.Loop.LedgerView",
			"Forge.Loop.NodeIsLeader", "Forge.Loop.NodeNotLeader":
			slot, err := ioReferenceObservationSlot(row)
			if err != nil {
				return "", "", err
			}
			state, err := existing(slot)
			if err != nil {
				return "", "", err
			}
			switch row.Namespace {
			case "Forge.Loop.LedgerState":
				state.ledgerState = row.UTC
			case "Forge.Loop.LedgerView":
				state.ledgerView = row.UTC
			case "Forge.Loop.NodeIsLeader", "Forge.Loop.NodeNotLeader":
				state.leading = row.UTC
			}
		}
	}
	for i := range accepted {
		slot := &accepted[i]
		state := timeline[slot.Slot]
		if state == nil {
			return "", fmt.Sprintf(
				"reference timeline does not contain accepted slot %d",
				slot.Slot,
			), nil
		}
		result := &IOReferenceSlotStats{}
		gap := state.blockGap
		result.BlockGap = &gap
		result.StartedSeconds, result.StartedUnavailable, err = ioReferenceSlotStartLateness(schedule, slot.Slot, state.started)
		if err != nil {
			return "", "", err
		}
		result.BlockContextSeconds, result.BlockContextUnavailable = ioReferenceDuration(state.started, state.blockContext)
		result.LedgerStateSeconds, result.LedgerStateUnavailable = ioReferenceDuration(state.blockContext, state.ledgerState)
		result.LedgerViewSeconds, result.LedgerViewUnavailable = ioReferenceDuration(state.ledgerState, state.ledgerView)
		leadingBase := state.ledgerView
		if leadingBase.IsZero() {
			leadingBase = state.started
		}
		result.LeadingSeconds, result.LeadingUnavailable = ioReferenceDuration(leadingBase, state.leading)
		slot.ReferenceSlotStats = result
	}
	return "reference_slot_stats_timeline", "", nil
}
