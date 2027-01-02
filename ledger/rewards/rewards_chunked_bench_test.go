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
	"math/big"
	"math/rand"
	"testing"
)

var baseRewardBenchmarkSink map[PoolID]PoolReward

func BenchmarkCalculateBaseRewards3000(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	snapshot, pools := genChunkedSnapshot(rng, 3000, 1)
	rng.Shuffle(len(pools), func(i, j int) {
		pools[i], pools[j] = pools[j], pools[i]
	})
	for i := range pools {
		pools[i] = poolSummaryOf(pools[i])
	}
	params := Parameters{
		MonetaryExpansion:    big.NewRat(3, 1000),
		TreasuryExpansion:    big.NewRat(1, 5),
		Decentralization:     big.NewRat(1, 2),
		PledgeInfluence:      big.NewRat(3, 10),
		ActiveSlotsCoeff:     big.NewRat(1, 20),
		OptimalPoolCount:     1500,
		EpochLength:          432_000,
		MaxLovelaceSupply:    45_000_000_000_000_000,
		ProtocolMajorVersion: 9,
	}
	pots := Pots{Reserves: 13_000_000_000_000_000, Treasury: 500_000_000_000, Fees: 2_000_000_000}
	if _, _, err := CalculateBaseRewards(pots, pools, snapshot.TotalActiveStake, nil, params); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, rewards, err := CalculateBaseRewards(pots, pools, snapshot.TotalActiveStake, nil, params)
		if err != nil {
			b.Fatal(err)
		}
		baseRewardBenchmarkSink = rewards
	}
}

func BenchmarkApplyPoolMemberRewards(b *testing.B) {
	pool := genChunkedPool(rand.New(rand.NewSource(1)), 1, 1000)
	poolReward := PoolReward{PoolReward: 1_000_000_000, LeaderReward: 10_000}
	params := Parameters{
		ProtocolMajorVersion: 12,
		MinPoolMargin:        big.NewRat(1, 10),
	}
	if _, err := ApplyPoolMemberRewards(pool, poolReward, params); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ApplyPoolMemberRewards(pool, poolReward, params); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkApplyPoolMemberRewardsOutputDensity(b *testing.B) {
	pool := genChunkedPool(rand.New(rand.NewSource(1)), 1, 1000)
	params := Parameters{
		ProtocolMajorVersion: 12,
		MinPoolMargin:        big.NewRat(1, 10),
	}
	for _, tc := range []struct {
		name   string
		reward PoolReward
	}{
		{name: "sparse", reward: PoolReward{PoolReward: pool.Cost + 1250}},
		{name: "partial", reward: PoolReward{PoolReward: pool.Cost + 2000}},
		{name: "zero", reward: PoolReward{PoolReward: pool.Cost}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			result, err := ApplyPoolMemberRewards(pool, tc.reward, params)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := ApplyPoolMemberRewards(pool, tc.reward, params); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(result.Rewards)), "rewards/op")
		})
	}
}

func BenchmarkValidateSnapshot(b *testing.B) {
	snapshot, _ := genChunkedSnapshot(rand.New(rand.NewSource(1)), 1, 1000)
	if err := validateSnapshot(snapshot); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := validateSnapshot(snapshot); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkValidateSnapshotShapes measures validateSnapshot allocation across
// pool-size distributions: many uniform pools, and many small pools followed
// by one pool large enough to trigger map sizing.
func BenchmarkValidateSnapshotShapes(b *testing.B) {
	mixed := func() Snapshot {
		rng := rand.New(rand.NewSource(1))
		snapshot, pools := genChunkedSnapshot(rng, 1600, 63)
		large := genChunkedPool(rng, 1600, 64)
		pools = append(pools, large)
		snapshot.Pools = pools
		snapshot.TotalActiveStake += large.DelegatedStake
		return snapshot
	}
	uniform := func() Snapshot {
		snapshot, _ := genChunkedSnapshot(
			rand.New(rand.NewSource(1)), 3000, 400,
		)
		return snapshot
	}
	for _, tc := range []struct {
		name string
		gen  func() Snapshot
	}{
		{"3000pools_400delegators", uniform},
		{"1600pools_63delegators_then_64", mixed},
	} {
		b.Run(tc.name, func(b *testing.B) {
			snapshot := tc.gen()
			if err := validateSnapshot(snapshot); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := validateSnapshot(snapshot); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
