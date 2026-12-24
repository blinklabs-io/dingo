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

package forging

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

func synthGenesis(
	slotsPerKES, maxKES int,
	slotLen time.Duration,
	systemStart time.Time,
) *shelley.ShelleyGenesis {
	rat := big.NewRat(int64(slotLen), int64(time.Second))
	return &shelley.ShelleyGenesis{
		SystemStart:       systemStart,
		SlotsPerKESPeriod: slotsPerKES,
		MaxKESEvolutions:  maxKES,
		SlotLength:        common.GenesisRat{Rat: rat},
	}
}

func TestCurrentKESPeriod_FractionalSlotLength(t *testing.T) {
	// A devnet with 50 ms slots advances to period 5 at 50 seconds.
	systemStart := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	genesis := synthGenesis(200, 62, 50*time.Millisecond, systemStart)
	history := hardfork.Summary{
		SystemStart: systemStart,
		Eras: []hardfork.EraSummary{{
			Params: hardfork.EraParams{
				EpochSize:  2000,
				SlotLength: 50 * time.Millisecond,
			},
		}},
	}
	if err := history.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		time time.Duration
		want uint64
	}{
		{"before boundary", 50*time.Second - time.Millisecond, 4},
		{"at boundary", 50 * time.Second, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slot, err := history.TimeToSlot(systemStart.Add(tc.time))
			if err != nil {
				t.Fatal(err)
			}
			got, err := CurrentKESPeriodFromGenesis(genesis, slot)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("got period %d at slot %d, want %d", got, slot, tc.want)
			}
		})
	}
}

func TestCurrentKESPeriod_PeriodBoundaryExclusive(t *testing.T) {
	// At exactly 100 slots elapsed (the start of period 1) we should be in
	// period 1, not 0 or 2.
	got, err := CurrentKESPeriod(100, 100)
	if err != nil {
		t.Fatalf("CurrentKESPeriod: %v", err)
	}
	if got != 1 {
		t.Errorf("got %d, want 1 (exact boundary)", got)
	}
}

func TestCurrentKESPeriod_ZeroSlotsPerKES(t *testing.T) {
	_, err := CurrentKESPeriod(0, 0)
	if err == nil {
		t.Fatal("expected error for zero SlotsPerKESPeriod")
	}
	if !strings.Contains(err.Error(), "slotsPerKESPeriod") {
		t.Errorf("error should mention slotsPerKESPeriod, got: %v", err)
	}
}

func TestCurrentKESPeriod_UsesAbsoluteSlot(t *testing.T) {
	const (
		preprodEpoch299Start = uint64(127_526_400)
		epochSlot            = uint64(385_815)
		slotsPerKESPeriod    = uint64(129_600)
	)

	got, err := CurrentKESPeriod(
		preprodEpoch299Start+epochSlot,
		slotsPerKESPeriod,
	)
	if err != nil {
		t.Fatalf("CurrentKESPeriod: %v", err)
	}
	if got != 986 {
		t.Errorf("got %d, want 986", got)
	}
}

func TestCurrentKESPeriodFromGenesis_NilGenesis(t *testing.T) {
	_, err := CurrentKESPeriodFromGenesis(nil, 0)
	if err == nil {
		t.Fatal("expected error for nil genesis")
	}
}
