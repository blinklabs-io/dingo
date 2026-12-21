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

// BenchmarkConwayRewardRound compares the existing reward paths on the
// same synthetic million-delegator snapshot. Inputs are resident in both
// cases. Neither path persists account credits.
func BenchmarkConwayRewardRound(b *testing.B) {
	const pools, members = 2_000, 500
	snapshot, _ := genChunkedSnapshot(
		rand.New(rand.NewSource(1)),
		pools,
		members,
	)
	params := Parameters{
		MonetaryExpansion:    big.NewRat(3, 1_000),
		TreasuryExpansion:    big.NewRat(1, 5),
		Decentralization:     big.NewRat(0, 1),
		PledgeInfluence:      big.NewRat(3, 10),
		ActiveSlotsCoeff:     big.NewRat(1, 20),
		OptimalPoolCount:     500,
		EpochLength:          432_000,
		MaxLovelaceSupply:    45_000_000_000_000_000,
		ProtocolMajorVersion: 10,
	}
	pots := Pots{Reserves: 7_000_000_000_000_000, Fees: 60_000_000_000}
	// Scale the small test generator to roughly 22 billion ada of stake.
	const scale = 44_000
	snapshot.TotalActiveStake *= scale
	summaries := make([]Pool, pools)
	for i := range snapshot.Pools {
		p := &snapshot.Pools[i]
		p.TotalBlocks = 21_600
		p.BlocksProduced = 10
		if i < 1_600 {
			p.BlocksProduced++
		}
		p.Cost = 170_000_000
		p.DelegatedStake *= scale
		p.OwnerStake *= scale
		p.Pledge *= scale
		for j := range p.Delegators {
			p.Delegators[j].Stake *= scale
		}
		summaries[i] = poolSummaryOf(*p)
	}
	b.Run("whole", func(b *testing.B) {
		var credits int
		for b.Loop() {
			r, err := Calculate(pots, snapshot, params)
			if err != nil {
				b.Fatal(err)
			}
			credits = len(r.AccountRewards)
		}
		b.ReportMetric(float64(credits), "rewards")
	})
	b.Run("by-pool", func(b *testing.B) {
		var credits int
		for b.Loop() {
			totals, base, err := CalculateBaseRewards(
				pots,
				summaries,
				snapshot.TotalActiveStake,
				nil,
				params,
			)
			if err != nil {
				b.Fatal(err)
			}
			credits = 0
			var effective, unspendable uint64
			for _, p := range snapshot.Pools {
				r, err := ApplyPoolMemberRewards(p, base[p.ID], params)
				if err != nil {
					b.Fatal(err)
				}
				effective += r.Effective
				unspendable += r.Unspendable
				credits += len(r.Rewards)
			}
			if _, _, err := ReconcileRoundTotals(totals, effective, unspendable); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(credits), "rewards")
	})
}
