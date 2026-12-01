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
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

func slotClockFixture(t *testing.T) (experiment.LedgerClockWire, []any) {
	t.Helper()
	// Two 21,600-slot Byron epochs at 20 seconds, followed by 1-second slots.
	eras := []any{
		[]any{
			[]any{uint64(0), uint64(0), uint64(0)},
			[]any{uint64(864000000000000000), uint64(43200), uint64(2)},
			[]any{uint64(21600), uint64(20000), []any{uint64(1)}, uint64(40)},
		},
		[]any{
			[]any{uint64(864000000000000000), uint64(43200), uint64(2)},
			[]any{uint64(864010000000000000), uint64(43210), uint64(2)},
			[]any{uint64(432000), uint64(1000), []any{uint64(1)}, uint64(40)},
		},
	}
	start, err := cbor.Encode([]any{uint64(2026), uint64(1), uint64(1)})
	require.NoError(t, err)
	history, err := cbor.Encode(eras)
	require.NoError(t, err)
	return experiment.LedgerClockWire{
		SystemStartCBOR: start,
		EraHistoryCBOR:  history,
	}, eras
}

func TestSlotClockUsesEraBoundariesUnitsAndSubnanosecondBounds(t *testing.T) {
	t.Parallel()
	wire, _ := slotClockFixture(t)
	model, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	require.Len(t, model.Eras, 2)
	for _, tc := range []struct {
		slot, era uint64
		at        time.Time
	}{
		{0, 0, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		{43200, 1, time.Date(2026, 1, 11, 0, 0, 0, 0, time.UTC)},
		{43205, 1, time.Date(2026, 1, 11, 0, 0, 5, 0, time.UTC)},
	} {
		boundary, err := model.SlotStart(tc.slot)
		require.NoError(t, err)
		require.Equal(t, tc.era, boundary.SummaryIndex)
		require.Equal(t, tc.at, boundary.Earliest)
		require.Equal(t, tc.at.Add(time.Nanosecond), boundary.Latest)
	}
	_, err = model.SlotStart(43210)
	require.ErrorContains(t, err, "outside queried")
	wire.SystemStartCBOR[0] ^= 1
	require.NotEqual(
		t,
		wire.SystemStartCBOR,
		model.Wire.SystemStartCBOR,
		"schedule must own its retained reply bytes",
	)
}

func TestSlotClockRetainsEmptyBootstrapErasAndUnboundedEnd(t *testing.T) {
	t.Parallel()
	wire, _ := slotClockFixture(t)
	empty := []any{
		[]any{uint64(0), uint64(0), uint64(0)},
		[]any{uint64(0), uint64(0), uint64(0)},
		[]any{uint64(21600), uint64(20000), []any{uint64(1)}, uint64(40)},
	}
	active := []any{
		[]any{uint64(0), uint64(0), uint64(0)},
		nil,
		[]any{uint64(500), uint64(1000), []any{uint64(1)}, uint64(40)},
	}
	var err error
	wire.EraHistoryCBOR, err = cbor.Encode([]any{empty, empty, active})
	require.NoError(t, err)
	model, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	require.Len(t, model.Eras, 3)
	boundary, err := model.SlotStart(7)
	require.NoError(t, err)
	require.EqualValues(t, 2, boundary.SummaryIndex)
	require.Equal(
		t,
		time.Date(2026, 1, 1, 0, 0, 7, 0, time.UTC),
		boundary.Earliest,
	)
	require.Nil(t, model.Eras[2].EndSlot)
}

func TestSlotClockRejectsCorruptCalendarGeometryAndHorizon(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"year", "day", "fraction", "null fraction", "gap", "units", "epoch", "zero slot", "unbounded before successor", "trailing"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wire, eras := slotClockFixture(t)
			var err error
			switch name {
			case "year":
				wire.SystemStartCBOR, err = cbor.Encode(
					[]any{uint64(10000), uint64(1), uint64(0)},
				)
			case "day":
				wire.SystemStartCBOR, err = cbor.Encode(
					[]any{uint64(2026), uint64(366), uint64(0)},
				)
			case "fraction":
				wire.SystemStartCBOR, err = cbor.Encode(
					[]any{uint64(2026), uint64(1), uint64(86400000000000000)},
				)
			case "null fraction":
				wire.SystemStartCBOR, err = cbor.Encode(
					[]any{uint64(2026), uint64(1), nil},
				)
			case "gap":
				eras[1].([]any)[0].([]any)[1] = uint64(43201)
			case "units":
				eras[0].([]any)[2].([]any)[1] = uint64(20)
			case "epoch":
				eras[0].([]any)[1].([]any)[2] = uint64(3)
			case "zero slot":
				eras[0].([]any)[2].([]any)[1] = uint64(0)
			case "unbounded before successor":
				eras[0].([]any)[1] = nil
			case "trailing":
				wire.EraHistoryCBOR = append(wire.EraHistoryCBOR, 0)
			}
			require.NoError(t, err)
			if name == "gap" || name == "units" || name == "epoch" ||
				name == "zero slot" ||
				name == "unbounded before successor" {
				wire.EraHistoryCBOR, err = cbor.Encode(eras)
				require.NoError(t, err)
			}
			model, err := DecodeSlotClock(wire)
			require.Error(t, err)
			require.Nil(t, model)
		})
	}
}

func TestSlotClockPreservesLargePicosecondsAndNegativeUnixRounding(
	t *testing.T,
) {
	t.Parallel()
	wire, eras := slotClockFixture(t)
	// Large picosecond counts retain every digit, including a fractional
	// system start that cannot be represented exactly in binary64.
	eras[0].([]any)[1].([]any)[0] = new(big.Int).SetUint64(864000000000000000)
	var err error
	wire.EraHistoryCBOR, err = cbor.Encode(eras)
	require.NoError(t, err)
	wire.SystemStartCBOR, err = cbor.Encode(
		[]any{uint64(1900), uint64(1), uint64(10000000000000001)},
	)
	require.NoError(t, err)
	model, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	require.Equal(t, "-2208978799999999999999", model.SystemStartPicoseconds)
	require.Equal(t, "864000000000000000", *model.Eras[0].EndPicoseconds)
	boundary, err := model.SlotStart(0)
	require.NoError(t, err)
	require.Equal(
		t,
		time.Date(1900, 1, 1, 2, 46, 40, 0, time.UTC),
		boundary.Earliest,
	)
	require.Equal(t, boundary.Earliest.Add(time.Nanosecond), boundary.Latest)
}
