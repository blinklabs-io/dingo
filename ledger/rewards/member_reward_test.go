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

package rewards

import (
	"math"
	"math/big"
	"math/rand"
	"testing"
)

func TestMemberRewardCheckedIntegerArithmetic(t *testing.T) {
	type rewardCase struct {
		poolReward, cost, memberStake, poolStake uint64
		margin                                   *big.Rat
	}
	cases := []rewardCase{
		{math.MaxUint64, 0, math.MaxUint64, 1, big.NewRat(0, 1)},
		{math.MaxUint64, 1, 1, math.MaxUint64, big.NewRat(1, 20)},
		{1_000_000, 100, 1, 3, big.NewRat(1, 3)},
		{1_000_000, 100, 10, 3, big.NewRat(1, 1)},
		{1_000_000, 100, 10, 3, big.NewRat(3, 2)},
		{1_000_000, 100, 10, 3, big.NewRat(-1, 2)},
		{1_000_000, 1_000_000, 1, 3, big.NewRat(1, 20)},
		{1_000_000, 100, 0, 3, big.NewRat(1, 20)},
		{1_000_000, 100, 1, 0, big.NewRat(1, 20)},
	}
	rng := rand.New(rand.NewSource(1))
	for range 1000 {
		cases = append(cases, rewardCase{
			poolReward:  rng.Uint64(),
			cost:        rng.Uint64(),
			memberStake: rng.Uint64(),
			poolStake:   rng.Uint64(),
			margin:      big.NewRat(int64(rng.Intn(151)-25), 100),
		})
	}
	for i, tc := range cases {
		got, gotErr := memberRewardChecked(
			tc.poolReward, tc.cost, tc.margin, tc.memberStake, tc.poolStake,
		)
		want := uint64(0)
		var wantErr error
		if tc.poolReward > tc.cost && tc.poolStake > 0 && tc.memberStake > 0 {
			want, wantErr = floorMulChecked(
				new(big.Rat).Sub(oneRat(), tc.margin),
				uintRat(tc.poolReward-tc.cost),
				new(big.Rat).SetFrac(
					new(big.Int).SetUint64(tc.memberStake),
					new(big.Int).SetUint64(tc.poolStake),
				),
			)
		}
		if got != want || (gotErr == nil) != (wantErr == nil) ||
			(gotErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Fatalf("case %d: got (%d, %v), want (%d, %v)", i, got, gotErr, want, wantErr)
		}
	}

	margin := big.NewRat(1, 20)
	allocations := testing.AllocsPerRun(100, func() {
		var err error
		memberRewardBenchmarkSink, err = memberRewardChecked(
			10_000_000_000, 340_000_000, margin, 1_500_000, 10_000_000_000,
		)
		if err != nil {
			panic(err)
		}
	})
	if allocations > 8 {
		t.Fatalf("member reward allocations = %.0f, want at most 8", allocations)
	}
}

func TestPreparedMemberRewardMatchesChecked(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for i := range 1000 {
		poolReward := rng.Uint64()
		cost := rng.Uint64()
		poolStake := rng.Uint64()
		margin := big.NewRat(int64(rng.Intn(151)-25), 100)
		calculator := memberRewardCalculator{
			poolReward: poolReward,
			cost:       cost,
			margin:     margin,
			poolStake:  poolStake,
		}
		for _, memberStake := range []uint64{
			rng.Uint64(), 0, math.MaxUint64, rng.Uint64(),
		} {
			got, gotErr := calculator.reward(memberStake)
			want, wantErr := memberRewardChecked(
				poolReward, cost, margin, memberStake, poolStake,
			)
			if got != want || (gotErr == nil) != (wantErr == nil) ||
				(gotErr != nil && gotErr.Error() != wantErr.Error()) {
				t.Fatalf(
					"case %d stake %d: prepared (%d, %v), checked (%d, %v)",
					i, memberStake, got, gotErr, want, wantErr,
				)
			}
		}
	}
	wideDenominator := new(big.Int).Lsh(big.NewInt(1), 70)
	wideMargin := new(big.Rat).SetFrac(big.NewInt(1), wideDenominator)
	for _, tc := range []struct {
		poolReward, cost, poolStake, memberStake uint64
		margin                                   *big.Rat
	}{
		{math.MaxUint64, 0, math.MaxUint64, math.MaxUint64, big.NewRat(0, 1)},
		{math.MaxUint64, 0, 1, math.MaxUint64, big.NewRat(0, 1)},
		{10_000_000, 0, 100, 25, wideMargin},
	} {
		calculator := memberRewardCalculator{
			poolReward: tc.poolReward,
			cost:       tc.cost,
			margin:     tc.margin,
			poolStake:  tc.poolStake,
		}
		got, gotErr := calculator.reward(tc.memberStake)
		want, wantErr := memberRewardChecked(
			tc.poolReward, tc.cost, tc.margin,
			tc.memberStake, tc.poolStake,
		)
		if got != want || (gotErr == nil) != (wantErr == nil) ||
			(gotErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Fatalf("boundary %+v: prepared (%d, %v), checked (%d, %v)",
				tc, got, gotErr, want, wantErr)
		}
	}

	calculator := memberRewardCalculator{
		poolReward: 10_000_000_000,
		cost:       340_000_000,
		margin:     big.NewRat(1, 20),
		poolStake:  10_000_000_000,
	}
	if _, err := calculator.reward(1_500_000); err != nil {
		t.Fatal(err)
	}
	allocations := testing.AllocsPerRun(100, func() {
		var err error
		memberRewardBenchmarkSink, err = calculator.reward(1_500_000)
		if err != nil {
			panic(err)
		}
	})
	if allocations > 1 {
		t.Fatalf("prepared member reward allocations = %.0f, want at most 1", allocations)
	}
}
