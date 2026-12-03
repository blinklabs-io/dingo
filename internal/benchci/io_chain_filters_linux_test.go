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
	"testing"

	"github.com/stretchr/testify/require"
)

func ioFilterSchedule() SlotClockSchedule {
	end := uint64(20)
	return SlotClockSchedule{Eras: []EraSlotClock{
		{BeginSlot: 0, EndSlot: &end, BeginEpoch: 0, EpochLength: 10},
		{BeginSlot: 20, BeginEpoch: 2, EpochLength: 20},
	}}
}

func TestIOSlotFiltersUseZeroBasedGenesisCoordinates(t *testing.T) {
	t.Parallel()

	row, err := NewIOSlotFilterRow(
		"slot-20",
		ioFilterSchedule(),
		20,
		2,
		0.5,
		false,
	)
	require.NoError(t, err)
	require.EqualValues(t, 2, row.Epoch)
	require.Zero(t, row.EpochSlot)
	require.Zero(t, row.EpochSafeInt)

	result, err := ApplyIOSlotFilters(
		[]IOSlotFilterRow{row},
		[]IOChainFilter{
			{Kind: IOFilterEpochGEq, Value: 2},
			{Kind: IOFilterEpochSlotLEq, Value: 0},
		},
	)
	require.NoError(t, err)
	require.Len(t, result.Accepted, 1)
	require.Empty(t, result.Excluded)

	result, err = ApplyIOSlotFilters(
		[]IOSlotFilterRow{row},
		[]IOChainFilter{{Kind: IOFilterEpochGEq, Value: 3}},
	)
	require.ErrorIs(t, err, ErrIOEmptySlotPopulation)
	require.Empty(t, result.Accepted)
	require.Len(t, result.Excluded, 1)
	require.Equal(
		t,
		"zero-based epoch=2 is less than 3",
		result.Excluded[0].Decisions[0].Reason,
	)

	result, err = ApplyIOSlotFilters(
		[]IOSlotFilterRow{row},
		[]IOChainFilter{{Kind: IOFilterSlotHasLeaders}},
	)
	require.ErrorIs(t, err, ErrIOEmptySlotPopulation)
	require.Equal(
		t,
		"slot has no leadership checks",
		result.Excluded[0].Decisions[0].Reason,
	)
}

func TestIOSlotCoordinatesKeepGenesisEpochLengthAcrossEras(t *testing.T) {
	t.Parallel()

	epoch, epochSlot, err := IOSlotCoordinates(ioFilterSchedule(), 30)
	require.NoError(t, err)
	require.EqualValues(t, 3, epoch)
	require.Zero(t, epochSlot)
}

func TestIOBlockFiltersUseStrictByteFullness(t *testing.T) {
	t.Parallel()

	rows := []IOBlockFilterRow{
		{
			IOSlotFilterRow:      IOSlotFilterRow{ID: "equal", Slot: 1},
			BodySize:             80,
			MaxBlockBodySize:     100,
			ForgeChainDeltaKnown: true,
			ForgeChainDelta:      1,
		},
		{
			IOSlotFilterRow:      IOSlotFilterRow{ID: "above", Slot: 2},
			BodySize:             81,
			MaxBlockBodySize:     100,
			ForgeChainDeltaKnown: true,
			ForgeChainDelta:      1,
		},
	}
	result, err := ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterByteFullnessGEq, Fraction: 0.8}},
	)
	require.NoError(t, err)
	require.Equal(t, "above", result.Accepted[0].Row.ID)
	require.Equal(t, "equal", result.Excluded[0].Row.ID)
	require.Equal(
		t,
		"body_size=80 is not greater than floor(100*0.8)=80",
		result.Excluded[0].Decisions[0].Reason,
	)

	rows[1].BodySize = 79
	result, err = ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterByteFullnessLEq, Fraction: 0.8}},
	)
	require.NoError(t, err)
	require.Equal(t, "above", result.Accepted[0].Row.ID)
	require.Equal(t, "equal", result.Excluded[0].Row.ID)
}

func TestIOBlockFiltersKeepForgeAndObserverDenominatorsDistinct(t *testing.T) {
	t.Parallel()

	observers := []IOBlockObserver{
		{
			ID:                  "valid",
			ObservationComplete: true,
			Adopted:             true,
			ChainDeltaKnown:     true,
			ChainDelta:          1,
		},
		{
			ID:                  "non-unitary",
			ObservationComplete: true,
			Adopted:             true,
			ChainDeltaKnown:     true,
			ChainDelta:          2,
		},
		{
			ID:                  "not-adopted",
			ObservationComplete: true,
			ChainDeltaKnown:     true,
			ChainDelta:          1,
		},
	}
	row := IOBlockFilterRow{
		IOSlotFilterRow:      IOSlotFilterRow{ID: "block", Slot: 1},
		BodySize:             1,
		MaxBlockBodySize:     1,
		ForgeChainDeltaKnown: true,
		ForgeChainDelta:      1,
		Observers:            observers,
	}
	result, err := ApplyIOBlockFilters(
		[]IOBlockFilterRow{row},
		[]IOChainFilter{
			{Kind: IOFilterSlotHasLeaders},
			{Kind: IOFilterUnitaryChain},
			{Kind: IOFilterMinimumAdoptions, Value: 2},
		},
	)
	require.NoError(t, err)
	require.Len(t, result.Accepted, 1)

	population := ClassifyIOBlockObservers(observers)
	require.Len(t, population.Accepted, 1)
	require.Len(t, population.Excluded, 2)
	require.Equal(t, "non-unitary", population.Excluded[0].Observer.ID)
	require.Equal(
		t,
		"observer_chain_delta=2, want 1",
		population.Excluded[0].Reasons[0],
	)
	require.Equal(t, "not-adopted", population.Excluded[1].Observer.ID)
	require.Contains(
		t,
		population.Excluded[1].Reasons,
		"observer adoption is missing",
	)

	row.ForgeChainDelta = 2
	result, err = ApplyIOBlockFilters(
		[]IOBlockFilterRow{row},
		[]IOChainFilter{{Kind: IOFilterUnitaryChain}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
	require.Len(t, result.Excluded, 1)
	require.Equal(
		t,
		"forge_chain_delta=2, want 1",
		result.Excluded[0].Decisions[0].Reason,
	)
}

func TestIOMinimumAdoptionsCountsOnlyCompleteAdoptedObservers(t *testing.T) {
	t.Parallel()

	row := IOBlockFilterRow{
		IOSlotFilterRow: IOSlotFilterRow{ID: "block"},
		Observers: []IOBlockObserver{
			{
				ID:                  "complete-adopted",
				ObservationComplete: true,
				Adopted:             true,
				ChainDeltaKnown:     true,
				ChainDelta:          1,
			},
			{
				ID:              "incomplete-adopted",
				Adopted:         true,
				ChainDeltaKnown: true,
				ChainDelta:      1,
			},
			{
				ID:                  "complete-not-adopted",
				ObservationComplete: true,
				ChainDeltaKnown:     true,
				ChainDelta:          1,
				CriticalErrors: []string{
					"missing recorded observer adoption",
				},
			},
		},
	}
	result, err := ApplyIOBlockFilters(
		[]IOBlockFilterRow{row},
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 2}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
	require.Equal(
		t,
		"adopted_observers=1 is less than 2",
		result.Excluded[0].Decisions[0].Reason,
	)

	population := ClassifyIOBlockObservers(row.Observers)
	require.Len(t, population.Accepted, 1)
	require.Len(t, population.Excluded, 2)
	require.Equal(
		t,
		"incomplete-adopted",
		population.Excluded[0].Observer.ID,
	)
	require.Contains(
		t,
		population.Excluded[0].Reasons,
		"observer notice/request/fetch is incomplete",
	)
	require.Equal(
		t,
		"complete-not-adopted",
		population.Excluded[1].Observer.ID,
	)
	require.Contains(
		t,
		population.Excluded[1].Reasons,
		"observer adoption is missing",
	)
	require.Contains(
		t,
		population.Excluded[1].Reasons,
		"critical observation errors are present",
	)
}

func TestIOFiltersRejectInvalidAndEmptyRequiredPopulations(t *testing.T) {
	t.Parallel()

	result, err := ApplyIOBlockFilters(nil, nil)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
	require.Empty(t, result.Accepted)
	require.Empty(t, result.Excluded)

	_, err = ApplyIOSlotFilters(
		[]IOSlotFilterRow{{ID: "slot"}},
		[]IOChainFilter{{Kind: IOFilterBlockSizeGEq, Value: 1}},
	)
	require.EqualError(
		t,
		err,
		`IO block predicate "block_size_gte" applied to slot population`,
	)

	_, err = ApplyIOBlockFilters(
		[]IOBlockFilterRow{{
			IOSlotFilterRow: IOSlotFilterRow{ID: "block"},
		}},
		[]IOChainFilter{{Kind: IOFilterByteFullnessGEq, Fraction: 0.5}},
	)
	require.EqualError(
		t,
		err,
		"IO byte-fullness filter lacks max block body size",
	)

	finiteEnd := uint64(10)
	_, _, err = IOSlotCoordinates(
		SlotClockSchedule{Eras: []EraSlotClock{{
			BeginSlot:   0,
			EndSlot:     &finiteEnd,
			EpochLength: 10,
		}}},
		100,
	)
	require.ErrorIs(t, err, errSlotClockCoverage)
	_, err = IOEpochSafeInt(1, 0, 0.5)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrIOEmptySlotPopulation))
}
