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
	"fmt"
	"math/big"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/cbor"
	lsq "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// EraSlotClock preserves the geometry of one queried era. Relative times are
// decimal picoseconds, while the protocol's slot length is in milliseconds.
// Empty eras at epoch-zero hard forks remain explicit rather than fabricated
// into periods with nonzero duration.
type EraSlotClock struct {
	Index            uint64  `json:"index"`
	BeginSlot        uint64  `json:"begin_slot,string"`
	EndSlot          *uint64 `json:"end_slot,string"`
	BeginEpoch       uint64  `json:"begin_epoch,string"`
	BeginPicoseconds string  `json:"begin_picoseconds"`
	EndPicoseconds   *string `json:"end_picoseconds"`
	EpochLength      uint64  `json:"epoch_length,string"`
	SlotLengthMS     uint64  `json:"slot_length_ms,string"`
}

// SlotClockSchedule derives calendar slot boundaries from lossless queried
// replies. It does not assert the measuring host's absolute UTC accuracy.
type SlotClockSchedule struct {
	Wire                   experiment.LedgerClockWire `json:"wire"`
	SystemStartPicoseconds string                     `json:"system_start_unix_picoseconds"`
	Eras                   []EraSlotClock             `json:"eras"`
}

// SlotStartBounds encloses one calendar boundary at nanosecond resolution.
// SummaryIndex is the native array position, not an asserted ledger era ID.
// A subnanosecond remainder widens the bound instead of being truncated.
type SlotStartBounds struct {
	Slot         uint64    `json:"slot,string"`
	SummaryIndex uint64    `json:"summary_index"`
	Earliest     time.Time `json:"earliest"`
	Latest       time.Time `json:"latest"`
}

func decodeClockInteger(raw []byte) (*big.Int, error) {
	if len(raw) == 0 || len(raw) == 1 && (raw[0] == 0xf6 || raw[0] == 0xf7) {
		return nil, errors.New("missing ledger clock integer")
	}
	var value big.Int
	n, err := cbor.Decode(raw, &value)
	if err != nil {
		return nil, err
	}
	if n != len(raw) {
		return nil, errors.New("trailing ledger clock integer data")
	}
	return &value, nil
}

func clockTimespan(value any) (*big.Int, error) {
	if value == nil {
		return nil, errors.New("missing era clock timespan")
	}
	raw, err := cbor.Encode(value)
	if err != nil {
		return nil, err
	}
	result, err := decodeClockInteger(raw)
	if err != nil {
		return nil, err
	}
	if result.Sign() < 0 {
		return nil, errors.New("negative era clock timespan")
	}
	return result, nil
}

// DecodeSlotClock verifies calendar fields, source units and every adjacent era
// boundary. A last finite forecast horizon stays finite; it cannot supply slot
// geometry beyond the node's actual reply.
func DecodeSlotClock(
	wire experiment.LedgerClockWire,
) (*SlotClockSchedule, error) {
	if len(wire.SystemStartCBOR) > 4096 ||
		len(wire.EraHistoryCBOR) > 1024*1024 {
		return nil, errors.New("ledger clock reply exceeds reader budget")
	}
	var start []cbor.RawMessage
	n, err := cbor.Decode(wire.SystemStartCBOR, &start)
	if err != nil || n != len(wire.SystemStartCBOR) || len(start) != 3 {
		return nil, errors.New("invalid ledger system-start tuple")
	}
	year, err := decodeClockInteger(start[0])
	if err != nil {
		return nil, err
	}
	day, err := decodeClockInteger(start[1])
	if err != nil {
		return nil, err
	}
	pico, err := decodeClockInteger(start[2])
	if err != nil {
		return nil, err
	}
	dayPico := big.NewInt(86_400_000_000_000_000)
	if !year.IsInt64() || year.Int64() < 1 || year.Int64() > 9999 ||
		!day.IsInt64() ||
		day.Int64() < 1 ||
		day.Int64() > 366 ||
		pico.Sign() < 0 ||
		pico.Cmp(dayPico) >= 0 {
		return nil, errors.New("invalid ledger system-start calendar fields")
	}
	first := time.Date(int(year.Int64()), 1, 1, 0, 0, 0, 0, time.UTC)
	days := time.Date(int(year.Int64())+1, 1, 1, 0, 0, 0, 0, time.UTC).
		Sub(first) /
		(24 * time.Hour)
	if day.Int64() > int64(days) {
		return nil, errors.New("system-start day exceeds its calendar year")
	}
	midnight := first.AddDate(0, 0, int(day.Int64()-1))
	absolute := new(
		big.Int,
	).Mul(big.NewInt(midnight.Unix()), big.NewInt(1_000_000_000_000))
	absolute.Add(absolute, pico)
	if _, _, err := clockPicosecondsBounds(absolute); err != nil {
		return nil, err
	}
	var history []lsq.EraHistoryResult
	n, err = cbor.Decode(wire.EraHistoryCBOR, &history)
	if err != nil {
		return nil, err
	}
	if n != len(wire.EraHistoryCBOR) || len(history) == 0 || len(history) > 64 {
		return nil, errors.New("invalid ledger era-history population")
	}
	result := &SlotClockSchedule{
		Wire: experiment.LedgerClockWire{
			SystemStartCBOR: append([]byte(nil), wire.SystemStartCBOR...),
			EraHistoryCBOR:  append([]byte(nil), wire.EraHistoryCBOR...),
		},
		SystemStartPicoseconds: absolute.String(),
	}
	var previousEnd *big.Int
	var previousSlot, previousEpoch int
	for i, era := range history {
		begin, err := clockTimespan(era.Begin.Timespan)
		if err != nil {
			return nil, err
		}
		if era.Begin.SlotNo < 0 || era.Begin.EpochNo < 0 ||
			era.Params.SlotLength <= 0 ||
			era.Params.EpochLength <= 0 {
			return nil, errors.New("invalid era clock bound or geometry")
		}
		if i == 0 &&
			(begin.Sign() != 0 || era.Begin.SlotNo != 0 || era.Begin.EpochNo != 0) {
			return nil, errors.New(
				"era clock history does not begin at network origin",
			)
		}
		if i > 0 &&
			(previousEnd == nil || begin.Cmp(previousEnd) != 0 || previousSlot != era.Begin.SlotNo || previousEpoch != era.Begin.EpochNo) {
			return nil, errors.New("era clock boundaries are not contiguous")
		}
		row := EraSlotClock{
			Index:            uint64(i),
			BeginSlot:        uint64(era.Begin.SlotNo),
			BeginEpoch:       uint64(era.Begin.EpochNo),
			BeginPicoseconds: begin.String(),
			EpochLength:      uint64(era.Params.EpochLength),
			SlotLengthMS:     uint64(era.Params.SlotLength),
		}
		if era.End.Unbounded {
			if i != len(history)-1 {
				return nil, errors.New(
					"unbounded era clock precedes another era",
				)
			}
			previousEnd = nil
		} else {
			end, err := clockTimespan(era.End.Timespan)
			if err != nil {
				return nil, err
			}
			if era.End.SlotNo < 0 || era.End.EpochNo < 0 || era.End.SlotNo < era.Begin.SlotNo || era.End.EpochNo < era.Begin.EpochNo {
				return nil, errors.New("era clock end precedes begin")
			}
			endSlot, endEpoch := uint64(era.End.SlotNo), uint64(era.End.EpochNo)
			delta := endSlot - row.BeginSlot
			duration := new(big.Int).Mul(new(big.Int).SetUint64(delta), new(big.Int).SetUint64(row.SlotLengthMS))
			duration.Mul(duration, big.NewInt(1_000_000_000))
			expected := new(big.Int).Add(begin, duration)
			if end.Cmp(expected) != 0 || endEpoch-row.BeginEpoch != delta/row.EpochLength || i < len(history)-1 && delta%row.EpochLength != 0 {
				return nil, errors.New("era clock duration or epoch geometry is inconsistent")
			}
			endText := end.String()
			row.EndSlot, row.EndPicoseconds = &endSlot, &endText
			previousEnd, previousSlot, previousEpoch = end, era.End.SlotNo, era.End.EpochNo
		}
		result.Eras = append(result.Eras, row)
	}
	return result, nil
}

func clockPicosecondsBounds(pico *big.Int) (time.Time, time.Time, error) {
	lower, remainder := new(big.Int), new(big.Int)
	lower.QuoRem(pico, big.NewInt(1000), remainder)
	if remainder.Sign() < 0 {
		lower.Sub(lower, big.NewInt(1))
		remainder.Add(remainder, big.NewInt(1000))
	}
	upper := new(big.Int).Set(lower)
	if remainder.Sign() != 0 {
		upper.Add(upper, big.NewInt(1))
	}
	if !lower.IsInt64() || !upper.IsInt64() {
		return time.Time{}, time.Time{}, errors.New(
			"slot calendar boundary exceeds nanosecond range",
		)
	}
	return time.Unix(0, lower.Int64()).
			UTC(),
		time.Unix(0, upper.Int64()).
			UTC(),
		nil
}

var errSlotClockCoverage = errors.New("outside queried era-clock coverage")

// SlotStart uses the matching era's actual begin time and slot geometry,
// including Byron/Shelley slot-length changes and empty bootstrap eras.
func (s SlotClockSchedule) SlotStart(slot uint64) (SlotStartBounds, error) {
	system, ok := new(big.Int).SetString(s.SystemStartPicoseconds, 10)
	if !ok {
		return SlotStartBounds{}, errors.New("invalid slot-clock system start")
	}
	for _, era := range s.Eras {
		if slot < era.BeginSlot || era.EndSlot != nil && slot >= *era.EndSlot {
			continue
		}
		begin, ok := new(big.Int).SetString(era.BeginPicoseconds, 10)
		if !ok || begin.Sign() < 0 || era.SlotLengthMS == 0 {
			return SlotStartBounds{}, errors.New("invalid slot-clock era")
		}
		delta := new(
			big.Int,
		).Mul(new(big.Int).SetUint64(slot-era.BeginSlot), new(big.Int).SetUint64(era.SlotLengthMS))
		delta.Mul(delta, big.NewInt(1_000_000_000))
		absolute := new(big.Int).Add(system, begin)
		absolute.Add(absolute, delta)
		earliest, latest, err := clockPicosecondsBounds(absolute)
		if err != nil {
			return SlotStartBounds{}, err
		}
		return SlotStartBounds{
			Slot:         slot,
			SummaryIndex: era.Index,
			Earliest:     earliest,
			Latest:       latest,
		}, nil
	}
	return SlotStartBounds{}, fmt.Errorf(
		"slot %d is %w",
		slot, errSlotClockCoverage,
	)
}
