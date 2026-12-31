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
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// chunkedCredential deterministically derives a unique 28-byte credential
// hash from an index, so a generated snapshot can hold thousands of distinct
// credentials without collisions.
func chunkedCredential(tag uint8, index uint64) Credential {
	var hash [CredentialHashSize]byte
	for i := range 8 {
		hash[CredentialHashSize-1-i] = byte(index >> (8 * i))
	}
	return Credential{Tag: tag, Hash: hash}
}

func chunkedPoolID(index uint64) PoolID {
	var id PoolID
	for i := range 8 {
		id[len(id)-1-i] = byte(index >> (8 * i))
	}
	return id
}

// genChunkedPool builds one pool with numDelegators random delegators (the
// first is also the sole owner, so the leader/owner-exclusion paths in
// ApplyPoolMemberRewards are always exercised). Every delegator is registered
// and eligible; genChunkedPool's caller may flip individual flags for
// prefilter/spendability coverage.
func genChunkedPool(
	rng *rand.Rand,
	poolIndex uint64,
	numDelegators int,
) Pool {
	poolID := chunkedPoolID(poolIndex)
	rewardAccount := chunkedCredential(0, poolIndex<<32)
	owner := chunkedCredential(0, poolIndex<<32|1)

	delegators := make([]Delegator, 0, numDelegators)
	var delegatedStake uint64
	ownerStake := uint64(1_000 + rng.Int63n(9_000))
	delegators = append(delegators, Delegator{
		Credential: owner,
		Stake:      ownerStake,
		Registered: true,
		Eligible:   true,
	})
	delegatedStake += ownerStake
	for i := 1; i < numDelegators; i++ {
		stake := uint64(rng.Int63n(1_000_000) + 1)
		delegators = append(delegators, Delegator{
			Credential: chunkedCredential(0, poolIndex<<32|uint64(i+1)),
			Stake:      stake,
			Registered: rng.Intn(10) != 0, // ~90% registered
			Eligible:   rng.Intn(20) != 0, // ~95% eligible/spendable
		})
		delegatedStake += stake
	}
	margin := big.NewRat(int64(rng.Intn(101)), 100)
	pledge := ownerStake / 2
	if pledge == 0 {
		pledge = 1
	}
	return Pool{
		ID:                      poolID,
		RewardAccount:           rewardAccount,
		Margin:                  margin,
		Pledge:                  pledge,
		Cost:                    uint64(100 + rng.Int63n(1_000)),
		DelegatedStake:          delegatedStake,
		OwnerStake:              ownerStake,
		BlocksProduced:          uint64(rng.Intn(50)),
		TotalBlocks:             500,
		RewardAccountRegistered: true,
		RewardAccountEligible:   rng.Intn(10) != 0,
		Owners: map[Credential]struct{}{
			owner: {},
		},
		Delegators: delegators,
	}
}

func genChunkedSnapshot(
	rng *rand.Rand,
	numPools, delegatorsPerPool int,
) (Snapshot, []Pool) {
	pools := make([]Pool, numPools)
	var totalActive uint64
	for i := range pools {
		pools[i] = genChunkedPool(rng, uint64(i), delegatorsPerPool)
		totalActive += pools[i].DelegatedStake
	}
	return Snapshot{
		Pools:            pools,
		TotalActiveStake: totalActive,
	}, pools
}

func TestValidateSnapshotAllocations(t *testing.T) {
	snapshot, _ := genChunkedSnapshot(rand.New(rand.NewSource(1)), 1, 1000)
	if err := validateSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	allocations := testing.AllocsPerRun(10, func() {
		if err := validateSnapshot(snapshot); err != nil {
			panic(err)
		}
	})
	if allocations > 6500 {
		t.Fatalf(
			"snapshot validation allocated %.0f times, want at most 6500",
			allocations,
		)
	}
}

// Not t.Parallel: testing.AllocsPerRun measures process-wide allocations.
func TestApplyPoolMemberRewardsAllocations(t *testing.T) {
	pool := genChunkedPool(rand.New(rand.NewSource(1)), 1, 1000)
	poolReward := PoolReward{PoolReward: 1_000_000_000, LeaderReward: 10_000}
	params := Parameters{
		ProtocolMajorVersion: 12,
		MinPoolMargin:        big.NewRat(1, 10),
	}
	allocations := testing.AllocsPerRun(10, func() {
		if _, err := ApplyPoolMemberRewards(pool, poolReward, params); err != nil {
			panic(err)
		}
	})
	if allocations > 30 {
		t.Fatalf(
			"pool member rewards allocated %.0f times, want at most 30",
			allocations,
		)
	}
}

func TestSortedPoolDelegatorsStorage(t *testing.T) {
	pool := genChunkedPool(rand.New(rand.NewSource(1)), 1, 1000)
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			if _, err := sortedPoolDelegators(pool); err != nil {
				b.Fatal(err)
			}
		}
	})
	if bytes := result.AllocedBytesPerOp(); bytes > 16*1024 {
		t.Fatalf("sorted delegators used %d temporary bytes, want at most 16 KiB", bytes)
	}
}

func TestApplyPoolMemberRewardsRejectsInvalidDelegators(t *testing.T) {
	t.Parallel()
	delegator := func(index uint64, tag uint8, stake uint64) Delegator {
		return Delegator{
			Credential: chunkedCredential(tag, index),
			Stake:      stake,
		}
	}
	cases := []struct {
		name           string
		delegators     []Delegator
		delegatedStake uint64
		want           string
	}{
		{
			name: "earliest duplicate in input order",
			delegators: []Delegator{
				delegator(3, 0, 1), delegator(2, 0, 1),
				delegator(1, 0, 1), delegator(3, 0, 1),
				delegator(2, 0, 1),
			},
			delegatedStake: 5,
			want: fmt.Sprintf(
				"duplicate delegator %x",
				chunkedCredential(0, 3).Hash,
			),
		},
		{
			name: "tag precedes duplicate",
			delegators: []Delegator{
				delegator(1, 0, 1), delegator(2, 2, 1),
				delegator(3, 0, 1), delegator(3, 0, 1),
			},
			delegatedStake: 4,
			want:           "invalid credential tag 2",
		},
		{
			name: "duplicate precedes tag",
			delegators: []Delegator{
				delegator(1, 0, 1), delegator(3, 0, 1),
				delegator(3, 0, 1), delegator(2, 2, 1),
			},
			delegatedStake: 4,
			want: fmt.Sprintf(
				"duplicate delegator %x",
				chunkedCredential(0, 3).Hash,
			),
		},
		{
			name: "overflow precedes duplicate",
			delegators: []Delegator{
				delegator(1, 0, math.MaxUint64),
				delegator(2, 0, 1), delegator(3, 0, 1),
				delegator(3, 0, 1),
			},
			delegatedStake: math.MaxUint64,
			want:           "delegated stake overflow",
		},
		{
			name: "tag precedes overflow",
			delegators: []Delegator{
				delegator(1, 2, 1),
				delegator(2, 0, math.MaxUint64),
				delegator(3, 0, 1),
			},
			delegatedStake: math.MaxUint64,
			want:           "invalid credential tag 2",
		},
		{
			name: "overflow precedes tag",
			delegators: []Delegator{
				delegator(1, 0, math.MaxUint64),
				delegator(2, 0, 1), delegator(3, 2, 1),
			},
			delegatedStake: math.MaxUint64,
			want:           "delegated stake overflow",
		},
		{
			name: "duplicate precedes overflow",
			delegators: []Delegator{
				delegator(1, 0, 1), delegator(2, 0, 1),
				delegator(2, 0, 1), delegator(3, 0, math.MaxUint64),
			},
			delegatedStake: math.MaxUint64,
			want: fmt.Sprintf(
				"duplicate delegator %x",
				chunkedCredential(0, 2).Hash,
			),
		},
		{
			name: "delegator stake exceeds pool stake",
			delegators: []Delegator{
				delegator(2, 0, 2), delegator(1, 0, 3),
			},
			delegatedStake: 4,
			want:           "delegator stake 5 exceeds delegated stake 4",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := Pool{
				ID:             chunkedPoolID(1),
				DelegatedStake: tc.delegatedStake,
				Delegators:     tc.delegators,
			}
			_, err := ApplyPoolMemberRewards(
				pool,
				PoolReward{PoolID: pool.ID},
				Parameters{ProtocolMajorVersion: 12},
			)
			if !errors.Is(err, ErrInvalidParameters) ||
				!strings.Contains(err.Error(), tc.want) {
				t.Fatalf(
					"want invalid parameters containing %q, got %v",
					tc.want,
					err,
				)
			}
		})
	}
}

// poolSummaryOf strips Delegators/Owners, matching what a caller reading only
// reward_pool_input rows (no reward_stake_input scan) would have for Pass 1.
func poolSummaryOf(pool Pool) Pool {
	summary := pool
	summary.Delegators = nil
	summary.Owners = nil
	return summary
}

type rewardKey struct {
	credential string
	pool       PoolID
	rewardType RewardType
}

func rewardsToMap(rewards []AccountReward) map[rewardKey]uint64 {
	out := make(map[rewardKey]uint64, len(rewards))
	for _, r := range rewards {
		out[rewardKey{r.Credential.Key(), r.PoolID, r.Type}] = r.Amount
	}
	return out
}

func poolRewardsToMap(rewards []PoolReward) map[PoolID]PoolReward {
	out := make(map[PoolID]PoolReward, len(rewards))
	for _, r := range rewards {
		out[r.PoolID] = r
	}
	return out
}

// runChunked drives CalculateBaseRewards + ApplyPoolMemberRewards over pools
// in fixed-size batches (batchSize == 0 means "all pools in one batch"),
// reconstructing a Result-shaped view for comparison against Calculate.
func runChunked(
	t *testing.T,
	pots Pots,
	pools []Pool,
	totalActiveStake uint64,
	params Parameters,
	batchSize int,
) (Pots, map[rewardKey]uint64, map[PoolID]PoolReward, bool) {
	t.Helper()
	summaries := make([]Pool, len(pools))
	for i, p := range pools {
		summaries[i] = poolSummaryOf(p)
	}
	totals, byPool, err := CalculateBaseRewards(
		pots, summaries, totalActiveStake, nil, params,
	)
	require.NoError(t, err)
	if totals.Degenerate {
		return totals.UpdatedPots, nil, nil, true
	}

	size := batchSize
	if size <= 0 {
		size = len(pools)
	}
	allRewards := make(map[rewardKey]uint64)
	poolResults := make(map[PoolID]PoolReward, len(pools))
	var effective, unspendable uint64
	for start := 0; start < len(pools); start += size {
		end := min(start+size, len(pools))
		for _, pool := range pools[start:end] {
			pr, ok := byPool[pool.ID]
			require.True(t, ok, "missing pass-1 result for pool %x", pool.ID)
			res, err := ApplyPoolMemberRewards(pool, pr, params)
			require.NoError(t, err)
			for _, reward := range res.Rewards {
				allRewards[rewardKey{
					reward.Credential.Key(), reward.PoolID, reward.Type,
				}] = reward.Amount
			}
			pr.MemberRewardTotal = res.MemberRewardTotal
			pr.Unspendable = res.Unspendable
			if pr.PoolReward < res.Accounted {
				t.Fatalf(
					"pool %x accounted %d exceeds pool reward %d",
					pool.ID, res.Accounted, pr.PoolReward,
				)
			}
			pr.Undistributed = pr.PoolReward - res.Accounted
			poolResults[pool.ID] = pr
			effective += res.Effective
			unspendable += res.Unspendable
		}
	}
	finalPots, _, err := ReconcileRoundTotals(totals, effective, unspendable)
	require.NoError(t, err)
	return finalPots, allRewards, poolResults, false
}

// TestChunkedRewardSplitMatchesCalculate is the exactness proof required
// before any epoch-boundary reward path may run Pass 1/Pass 2 in separate
// batches instead of one Calculate call: for every generated snapshot and
// every pool-batch grouping, the chunked path must reproduce Calculate's
// pots, every pool output and every account output exactly -- not
// approximately, to the lovelace.
func TestChunkedRewardSplitMatchesCalculate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name              string
		numPools          int
		delegatorsPerPool int
		fullPot           bool
		pledgeLeverage    bool
		poolMinima        bool
	}{
		{"single_pool_few_delegators", 1, 5, false, false, false},
		{"few_pools_many_delegators", 7, 200, false, false, false},
		{"many_small_pools", 60, 3, false, false, false},
		{"full_pot_enabled", 15, 40, true, false, false},
		{"pledge_leverage_enabled", 15, 40, false, true, false},
		{"full_pot_and_pledge_leverage", 25, 25, true, true, false},
		{"zero_stake_pools_mixed_in", 20, 0, false, false, false},
		{"pool_minima", 15, 40, false, false, true},
		{"pool_minima_full_pot", 15, 40, true, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewSource(int64(len(tc.name)) + 1))
			snapshot, pools := genChunkedSnapshot(
				rng, tc.numPools, tc.delegatorsPerPool,
			)
			if tc.delegatorsPerPool == 0 {
				// Every pool has one owner-delegator from genChunkedPool;
				// zero-delegator coverage means BlocksProduced == 0 for a
				// subset of pools instead (calculatePoolRewards's
				// zero-block-count early return), which is the actual
				// zero-contribution case reachable from stored data.
				for i := range pools {
					if i%2 == 0 {
						pools[i].BlocksProduced = 0
					}
				}
			}
			params := Parameters{
				MonetaryExpansion:     big.NewRat(3, 1000),
				TreasuryExpansion:     big.NewRat(1, 5),
				Decentralization:      big.NewRat(1, 2),
				PledgeInfluence:       big.NewRat(3, 10),
				ActiveSlotsCoeff:      big.NewRat(1, 20),
				OptimalPoolCount:      uint64(max(1, tc.numPools/2)),
				EpochLength:           432_000,
				MaxLovelaceSupply:     45_000_000_000_000_000,
				ProtocolMajorVersion:  9,
				FullPotRewardsEnabled: tc.fullPot,
			}
			if tc.pledgeLeverage {
				params.PledgeLeverageEnabled = true
				params.PledgeLeverage = big.NewRat(3, 1)
			}
			if tc.poolMinima {
				// Declared costs run from 100 to 1099 and margins below the
				// floor occur, so both clamps bind for some pools.
				params.ProtocolMajorVersion = 12
				params.MinPoolCost = 600
				params.MinPoolMargin = big.NewRat(1, 4)
			}
			pots := Pots{
				Reserves: 13_000_000_000_000_000,
				Treasury: 500_000_000_000,
				Fees:     2_000_000_000,
			}

			reference, err := Calculate(pots, snapshot, params)
			require.NoError(t, err)
			if tc.poolMinima {
				unclamped := params
				unclamped.MinPoolCost = 0
				unclamped.MinPoolMargin = nil
				without, err := Calculate(pots, snapshot, unclamped)
				require.NoError(t, err)
				require.NotEqual(
					t,
					rewardsToMap(without.AccountRewards),
					rewardsToMap(reference.AccountRewards),
					"the minima must bind for the case to prove the clamp",
				)
			}
			refRewards := rewardsToMap(reference.AccountRewards)
			refPoolRewards := poolRewardsToMap(reference.PoolRewards)

			// genChunkedSnapshot emits pools in ID order. Shuffle them
			// (seeded, so deterministic) so the chunked path is proven
			// independent of input order, including its by-index lookups.
			rng.Shuffle(len(pools), func(i, j int) {
				pools[i], pools[j] = pools[j], pools[i]
			})

			for _, batchSize := range []int{0, 1, 3, len(pools)} {
				t.Run(
					fmt.Sprintf("batch_%d", batchSize),
					func(t *testing.T) {
						t.Parallel()
						pots, rewards, poolResults, degenerate := runChunked(
							t,
							pots,
							pools,
							snapshot.TotalActiveStake,
							params,
							batchSize,
						)
						require.Equal(
							t,
							reference.AvailableRewards == 0 ||
								snapshot.TotalActiveStake == 0,
							degenerate,
						)
						require.Equal(t, reference.UpdatedPots, pots)
						if degenerate {
							return
						}
						require.Equal(t, refRewards, rewards)
						require.Equal(
							t,
							len(refPoolRewards),
							len(poolResults),
						)
						for id, want := range refPoolRewards {
							got, ok := poolResults[id]
							require.True(
								t, ok, "missing pool result for %x", id,
							)
							require.Equal(t, want, got)
						}
					},
				)
			}
		})
	}
}

// TestChunkedRewardSplitExtremeValues exercises the extremes the accounting
// bar names explicitly: the maximum lovelace supply, a margin of exactly 0
// and exactly 1, and a stake of 1 lovelace competing against a
// billion-lovelace delegator in the same pool.
func TestChunkedRewardSplitExtremeValues(t *testing.T) {
	t.Parallel()
	const maxSupply = 45_000_000_000_000_000
	owner := chunkedCredential(0, 1)
	tiny := chunkedCredential(0, 2)
	whale := chunkedCredential(0, 3)
	rewardAccount := chunkedCredential(0, 4)
	poolID := chunkedPoolID(1)

	for _, margin := range []*big.Rat{big.NewRat(0, 1), big.NewRat(1, 1)} {
		t.Run(fmt.Sprintf("margin_%s", margin.RatString()), func(t *testing.T) {
			t.Parallel()
			pool := Pool{
				ID:                      poolID,
				RewardAccount:           rewardAccount,
				Margin:                  margin,
				Pledge:                  1,
				Cost:                    0,
				DelegatedStake:          1_000_000_002,
				OwnerStake:              1,
				BlocksProduced:          21_600,
				TotalBlocks:             21_600,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners: map[Credential]struct{}{
					owner: {},
				},
				Delegators: []Delegator{
					{
						Credential: owner,
						Stake:      1,
						Registered: true,
						Eligible:   true,
					},
					{
						Credential: tiny,
						Stake:      1,
						Registered: true,
						Eligible:   true,
					},
					{
						Credential: whale,
						Stake:      1_000_000_000,
						Registered: true,
						Eligible:   true,
					},
				},
			}
			snapshot := Snapshot{
				Pools:            []Pool{pool},
				TotalActiveStake: pool.DelegatedStake,
			}
			params := Parameters{
				MonetaryExpansion:    big.NewRat(3, 1000),
				TreasuryExpansion:    big.NewRat(1, 5),
				Decentralization:     big.NewRat(0, 1),
				PledgeInfluence:      big.NewRat(3, 10),
				ActiveSlotsCoeff:     big.NewRat(1, 20),
				OptimalPoolCount:     100,
				EpochLength:          432_000,
				MaxLovelaceSupply:    maxSupply,
				ProtocolMajorVersion: 9,
			}
			pots := Pots{Reserves: maxSupply - 1_000_000_000, Fees: 1}

			reference, err := Calculate(pots, snapshot, params)
			require.NoError(t, err)

			for _, batchSize := range []int{0, 1} {
				resultPots, rewards, poolResults, degenerate := runChunked(
					t, pots, []Pool{pool}, snapshot.TotalActiveStake,
					params, batchSize,
				)
				require.False(t, degenerate)
				require.Equal(t, reference.UpdatedPots, resultPots)
				require.Equal(
					t, rewardsToMap(reference.AccountRewards), rewards,
				)
				require.Equal(
					t,
					poolRewardsToMap(reference.PoolRewards)[poolID],
					poolResults[poolID],
				)
			}
		})
	}
}

// TestApplyPoolMemberRewardsRejectsPreAggregateEra proves the guard names the
// exact reason ApplyPoolMemberRewards refuses ProtocolMajorVersion < 3,
// rather than silently reproducing a wrong (non-deduped) split.
func TestApplyPoolMemberRewardsRejectsPreAggregateEra(t *testing.T) {
	t.Parallel()
	pool := Pool{
		ID:                      chunkedPoolID(1),
		RewardAccount:           chunkedCredential(0, 1),
		Margin:                  big.NewRat(1, 10),
		Cost:                    100,
		DelegatedStake:          1000,
		BlocksProduced:          1,
		TotalBlocks:             1,
		RewardAccountRegistered: true,
		RewardAccountEligible:   true,
	}
	poolReward := PoolReward{
		PoolID:       pool.ID,
		PoolReward:   1000,
		LeaderReward: 1000,
	}
	_, err := ApplyPoolMemberRewards(
		pool, poolReward, Parameters{ProtocolMajorVersion: 2},
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "aggregateRewards")
}
