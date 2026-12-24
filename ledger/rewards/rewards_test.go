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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCalculateMatchesShelleyPoolRewardFormula(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	rewardAccount := testCredential(0, 4)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           rewardAccount,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		Parameters{
			MonetaryExpansion: big.NewRat(1, 100),
			TreasuryExpansion: big.NewRat(0, 1),
			Decentralization:  big.NewRat(0, 1),
			PledgeInfluence:   big.NewRat(1, 2),
			ActiveSlotsCoeff:  big.NewRat(1, 10),
			OptimalPoolCount:  10,
			EpochLength:       100,
			MaxLovelaceSupply: 100_010_000,
		},
	)
	require.NoError(t, err)

	require.Equal(t, uint64(1_000_000), result.Incentives)
	require.Equal(t, uint64(1_000_000), result.AvailableRewards)
	require.Equal(t, uint64(83333), result.PoolRewards[0].OptimalReward)
	require.Equal(t, uint64(83333), result.PoolRewards[0].PoolReward)
	require.Equal(t, uint64(46283), result.PoolRewards[0].LeaderReward)
	require.Equal(t, uint64(37049), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(1), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(916_668), result.Undistributed)
	require.Equal(t, uint64(99_916_668), result.UpdatedPots.Reserves)

	require.Len(t, result.AccountRewards, 2)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, rewardAccount, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(46283), result.AccountRewards[0].Amount)
	require.Equal(t, RewardTypeMember, result.AccountRewards[1].Type)
	require.Equal(t, member, result.AccountRewards[1].Credential)
	require.Equal(t, uint64(37049), result.AccountRewards[1].Amount)
}

func TestCalculateScriptCredentialWithOwnerHashStillEarnsMemberReward(
	t *testing.T,
) {
	poolID := testPoolID(1)
	ownerKey := testCredential(0, 2)
	scriptWithOwnerHash := testCredential(1, 2)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(0, 1),
					Pledge:                  0,
					Cost:                    0,
					DelegatedStake:          1_000,
					OwnerStake:              0,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerKey: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerKey,
							Stake:      0,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: scriptWithOwnerHash,
							Stake:      1_000,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeMember, result.AccountRewards[0].Type)
	require.Equal(t, scriptWithOwnerHash, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(66_666), result.AccountRewards[0].Amount)
	require.Equal(t, uint64(66_666), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(0), result.PoolRewards[0].LeaderReward)
}

func TestCalculatePledgeFailureZerosPoolReward(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	owner := testCredential(0, 2)

	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  501,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)
	require.Equal(t, uint64(0), result.PoolRewards[0].PoolReward)
	require.Empty(t, result.AccountRewards)
	require.Equal(t, uint64(1_000_000), result.Undistributed)
	require.Equal(t, uint64(100_000_000), result.UpdatedPots.Reserves)
}

func TestCalculatePoolRewardAtOrBelowCostPaysOnlyLeader(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	leader := testCredential(0, 2)
	member := testCredential(0, 3)

	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           leader,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    100_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						leader: {},
					},
					Delegators: []Delegator{
						{
							Credential: leader,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)

	require.Equal(t, uint64(83_333), result.PoolRewards[0].PoolReward)
	require.Equal(t, uint64(83_333), result.PoolRewards[0].LeaderReward)
	require.Equal(t, uint64(0), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(0), result.PoolRewards[0].Undistributed)
	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, leader, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(83_333), result.AccountRewards[0].Amount)
	require.Equal(t, uint64(83_333), result.EffectiveRewards)
	require.Equal(t, uint64(916_667), result.Undistributed)
	require.Equal(t, uint64(99_916_667), result.UpdatedPots.Reserves)
}

func TestCalculateNoActiveStakeReturnsAvailableRewardsToReserves(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.TreasuryExpansion = big.NewRat(1, 5)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
			Fees:     2_000,
		},
		Snapshot{},
		params,
	)
	require.NoError(t, err)

	require.Equal(t, uint64(2_000), result.TotalRewardPot)
	require.Equal(t, uint64(400), result.TreasuryTax)
	require.Equal(t, uint64(1_600), result.AvailableRewards)
	require.Equal(t, uint64(1_600), result.Undistributed)
	require.Equal(t, uint64(100_001_600), result.UpdatedPots.Reserves)
	require.Equal(t, uint64(410), result.UpdatedPots.Treasury)
	require.Empty(t, result.PoolRewards)
	require.Empty(t, result.AccountRewards)
}

func TestCalculateTreasuryTaxUsesIncentivesAndFees(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	owner := testCredential(0, 2)
	params := testParams()
	params.TreasuryExpansion = big.NewRat(1, 5)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
			Fees:     2_000,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(0, 1),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Equal(t, uint64(1_000_000), result.Incentives)
	require.Equal(t, uint64(1_002_000), result.TotalRewardPot)
	require.Equal(t, uint64(200_400), result.TreasuryTax)
	require.Equal(t, uint64(801_600), result.AvailableRewards)
	require.Equal(t, uint64(200_410), result.UpdatedPots.Treasury)
}

func TestCalculateNetworkEfficiencyIncludesDecentralization(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	owner := testCredential(0, 2)
	params := testParams()
	params.Decentralization = big.NewRat(1, 2)

	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             5,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Equal(t, big.NewRat(5, 1), result.ExpectedBlocks)
	require.Equal(t, big.NewRat(1, 1), result.Efficiency)
	require.Equal(t, uint64(1_000_000), result.Incentives)
}

func TestCalculateNetworkEfficiencyHonorsDecentralizationThreshold(
	t *testing.T,
) {
	poolID := testPoolID(1)
	owner := testCredential(0, 2)
	params := testParams()
	params.Decentralization = big.NewRat(4, 5)
	snapshot := Snapshot{
		TotalActiveStake: 1_000,
		Pools: []Pool{
			{
				ID:                      poolID,
				RewardAccount:           testCredential(0, 4),
				Margin:                  big.NewRat(1, 10),
				Pledge:                  500,
				Cost:                    1_000,
				DelegatedStake:          1_000,
				OwnerStake:              500,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners: map[Credential]struct{}{
					owner: {},
				},
				Delegators: []Delegator{
					{
						Credential: owner,
						Stake:      500,
						Registered: true,
						Eligible:   true,
					},
				},
			},
		},
	}

	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		snapshot,
		params,
	)
	require.NoError(t, err)

	require.Equal(t, big.NewRat(2, 1), result.ExpectedBlocks)
	require.Equal(t, big.NewRat(1, 1), result.Efficiency)
	require.Equal(t, uint64(1_000_000), result.Incentives)
	// The pool has no BlocksProduced set, so it made zero blocks this epoch:
	// it earns nothing at every decentralization value, matching
	// mkPoolRewardInfo's Left. The whole available pot falls through to
	// reserves as undistributed.
	require.Equal(t, uint64(0), result.EffectiveRewards)
	require.Equal(t, uint64(1_000_000), result.Undistributed)
	require.Equal(t, uint64(100_000_000), result.UpdatedPots.Reserves)

	params.Decentralization = big.NewRat(1, 1)
	result, err = Calculate(Pots{Reserves: 100_000_000}, snapshot, params)
	require.NoError(t, err)
	require.Equal(t, big.NewRat(0, 1), result.ExpectedBlocks)
	require.Equal(t, big.NewRat(1, 1), result.Efficiency)
	require.Equal(t, uint64(1_000_000), result.Incentives)
	require.Equal(t, uint64(0), result.EffectiveRewards)
	require.Equal(t, uint64(1_000_000), result.Undistributed)
}

func TestCalculateRoutesUnspendableRewardsToTreasury(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
					},
				},
			},
		},
		babbageParams(),
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 2)
	require.False(t, result.AccountRewards[0].Spendable)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, uint64(46283), result.AccountRewards[0].Amount)
	require.False(t, result.AccountRewards[1].Spendable)
	require.Equal(t, RewardTypeMember, result.AccountRewards[1].Type)
	require.Equal(t, uint64(37049), result.AccountRewards[1].Amount)
	require.Equal(t, uint64(83332), result.Unspendable)
	require.Equal(t, uint64(1), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(916_668), result.Undistributed)
	require.Equal(t, uint64(99_916_668), result.UpdatedPots.Reserves)
	require.Equal(t, uint64(83_342), result.UpdatedPots.Treasury)
}

func TestCalculatePotDeltasMatchReferenceSemantics(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)
	params := babbageParams()
	params.TreasuryExpansion = big.NewRat(1, 5)
	pots := Pots{
		Reserves: 100_000_000,
		Treasury: 10,
		Fees:     2_000,
	}

	result, err := Calculate(
		pots,
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)
	require.Greater(t, result.TreasuryTax, uint64(0))
	require.Greater(t, result.Unspendable, uint64(0))
	require.Greater(t, result.EffectiveRewards, uint64(0))

	// This is the same pot movement expressed by cardano-ledger's
	// oldr <-> sumRewards, Amaru's delta_reserves, and the CF calculator's
	// reserve/treasury adjustment after unspendable rewards are known.
	computedAccountRewards := result.EffectiveRewards + result.Unspendable
	reserveDelta := result.Incentives + computedAccountRewards - result.AvailableRewards
	require.Equal(t, pots.Reserves-reserveDelta, result.UpdatedPots.Reserves)
	require.Equal(
		t,
		pots.Treasury+result.TreasuryTax+result.Unspendable,
		result.UpdatedPots.Treasury,
	)
}

func TestCalculateRejectsRewardsAboveAvailablePot(t *testing.T) {
	t.Parallel()
	poolID := testPoolID(1)
	params := babbageParams()
	params.MaxLovelaceSupply = 1_000
	params.OptimalPoolCount = 1

	// The inconsistent block counts intentionally drive apparent performance
	// above one so the calculated rewards exceed the available pot.
	_, err := Calculate(
		Pots{
			Fees: 1_000_000,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 1),
					Pledge:                  0,
					Cost:                    0,
					DelegatedStake:          1_000,
					OwnerStake:              0,
					BlocksProduced:          20,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners:                  map[Credential]struct{}{},
				},
			},
		},
		params,
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "rewards exceed available pot")
}

func TestCalculatePreBabbageFilteredRewardsReturnToReserves(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)

	require.Empty(t, result.AccountRewards)
	require.Equal(t, uint64(0), result.Unspendable)
	require.Equal(t, uint64(83333), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(1_000_000), result.Undistributed)
	require.Equal(t, uint64(100_000_000), result.UpdatedPots.Reserves)
	require.Equal(t, uint64(10), result.UpdatedPots.Treasury)
}

func TestCalculatePreBabbageFinalUnregisteredRewardsGoToTreasury(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   false,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: true,
							Eligible:   false,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 2)
	require.False(t, result.AccountRewards[0].Spendable)
	require.False(t, result.AccountRewards[1].Spendable)
	require.Equal(t, uint64(83_332), result.Unspendable)
	require.Equal(t, uint64(916_668), result.Undistributed)
	require.Equal(t, uint64(99_916_668), result.UpdatedPots.Reserves)
	require.Equal(t, uint64(83_342), result.UpdatedPots.Treasury)
}

func TestCalculatePreBabbagePrefilteredRewardsIgnoreCurrentRegistration(
	t *testing.T,
) {
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)

	result, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: 10,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: false,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: false,
							Eligible:   true,
						},
					},
				},
			},
		},
		testParams(),
	)
	require.NoError(t, err)

	require.Empty(t, result.AccountRewards)
	require.Equal(t, uint64(0), result.Unspendable)
	require.Equal(t, uint64(83333), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(1_000_000), result.Undistributed)
	require.Equal(t, uint64(100_000_000), result.UpdatedPots.Reserves)
	require.Equal(t, uint64(10), result.UpdatedPots.Treasury)
}

func TestCalculateShelleyFiltersMultipleRewardsForSameCredential(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	shared := testCredential(0, 3)
	poolID := testPoolID(1)

	params := testParams()
	params.ProtocolMajorVersion = 2
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: shared,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, shared, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, uint64(0), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(37_050), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(953_717), result.Undistributed)
	require.Equal(t, uint64(99_953_717), result.UpdatedPots.Reserves)
}

func TestCalculateShelleyFiltersLeaderRewardsByPoolOrder(t *testing.T) {
	t.Parallel()
	shared := testCredential(0, 3)
	ownerA := testCredential(0, 1)
	ownerB := testCredential(0, 2)
	poolA := testPoolID(1)
	poolB := testPoolID(2)

	params := testParams()
	params.ProtocolMajorVersion = 2
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 2_000,
			Pools: []Pool{
				{
					ID:                      poolB,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerB: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerB,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
				{
					ID:                      poolA,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerA: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerA,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, poolA, result.AccountRewards[0].PoolID)
	require.Equal(t, shared, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, poolA, result.PoolRewards[0].PoolID)
	require.Equal(t, uint64(37_050), result.PoolRewards[0].Undistributed)
	require.Equal(t, poolB, result.PoolRewards[1].PoolID)
	require.Equal(t, uint64(83_333), result.PoolRewards[1].Undistributed)
	require.Equal(t, uint64(953_717), result.Undistributed)
	require.Equal(t, uint64(99_953_717), result.UpdatedPots.Reserves)
}

func TestCalculateShelleyFiltersLeaderBeforeLowerPoolMemberReward(
	t *testing.T,
) {
	shared := testCredential(0, 3)
	ownerA := testCredential(0, 1)
	ownerB := testCredential(0, 2)
	poolA := testPoolID(1)
	poolB := testPoolID(2)

	params := testParams()
	params.ProtocolMajorVersion = 2
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 2_000,
			Pools: []Pool{
				{
					ID:                      poolA,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						ownerA: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerA,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
						{
							Credential: shared,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
				{
					ID:                      poolB,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerB: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerB,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, poolB, result.AccountRewards[0].PoolID)
	require.Equal(t, shared, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, uint64(0), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(83_333), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(37_050), result.PoolRewards[1].Undistributed)
	require.Equal(t, uint64(953_717), result.Undistributed)
	require.Equal(t, uint64(99_953_717), result.UpdatedPots.Reserves)
}

func TestCalculateShelleyDropsMemberRewardsForSharedRewardCredentialAcrossPools(
	t *testing.T,
) {
	shared := testCredential(0, 3)
	ownerA := testCredential(0, 1)
	ownerB := testCredential(0, 2)
	poolA := testPoolID(1)
	poolB := testPoolID(2)

	params := testParams()
	params.ProtocolMajorVersion = 2
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 2_000,
			Pools: []Pool{
				{
					ID:                      poolB,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerB: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerB,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: shared,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
				{
					ID:                      poolA,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerA: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerA,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 1)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, poolA, result.AccountRewards[0].PoolID)
	require.Equal(t, shared, result.AccountRewards[0].Credential)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, uint64(0), result.PoolRewards[1].MemberRewardTotal)
	require.Equal(t, uint64(83_333), result.PoolRewards[1].Undistributed)
	require.Equal(t, uint64(953_717), result.Undistributed)
	require.Equal(t, uint64(99_953_717), result.UpdatedPots.Reserves)
}

func TestCalculateAllegraAggregatesMultipleRewardsForSameCredential(
	t *testing.T,
) {
	owner := testCredential(0, 2)
	shared := testCredential(0, 3)
	poolID := testPoolID(1)

	params := testParams()
	params.ProtocolMajorVersion = 3
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: shared,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 2)
	require.Equal(t, RewardTypeLeader, result.AccountRewards[0].Type)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, RewardTypeMember, result.AccountRewards[1].Type)
	require.Equal(t, uint64(37_049), result.AccountRewards[1].Amount)
	require.Equal(t, uint64(37_049), result.PoolRewards[0].MemberRewardTotal)
	require.Equal(t, uint64(1), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(916_668), result.Undistributed)
	require.Equal(t, uint64(99_916_668), result.UpdatedPots.Reserves)
}

func TestCalculateAllegraKeepsSameCredentialRewardsAcrossPools(t *testing.T) {
	t.Parallel()
	shared := testCredential(0, 3)
	ownerA := testCredential(0, 1)
	ownerB := testCredential(0, 2)
	poolA := testPoolID(1)
	poolB := testPoolID(2)

	params := testParams()
	params.ProtocolMajorVersion = 3
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 2_000,
			Pools: []Pool{
				{
					ID:                      poolB,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerB: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerB,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
				{
					ID:                      poolA,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerA: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerA,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Len(t, result.AccountRewards, 2)
	require.Equal(t, poolA, result.AccountRewards[0].PoolID)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, poolB, result.AccountRewards[1].PoolID)
	require.Equal(t, uint64(46_283), result.AccountRewards[1].Amount)
	require.Equal(t, uint64(92_566), result.EffectiveRewards)
	require.Equal(t, uint64(37_050), result.PoolRewards[0].Undistributed)
	require.Equal(t, uint64(37_050), result.PoolRewards[1].Undistributed)
	require.Equal(t, uint64(907_434), result.Undistributed)
	require.Equal(t, uint64(99_907_434), result.UpdatedPots.Reserves)
}

func TestCalculateUsesGlobalBlockTotalWhenPoolTotalsAbsent(t *testing.T) {
	t.Parallel()
	shared := testCredential(0, 3)
	ownerA := testCredential(0, 1)
	ownerB := testCredential(0, 2)
	poolA := testPoolID(1)
	poolB := testPoolID(2)

	params := testParams()
	params.ProtocolMajorVersion = 3
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 2_000,
			Pools: []Pool{
				{
					ID:                      poolB,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerB: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerB,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
				{
					ID:                      poolA,
					RewardAccount:           shared,
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          5,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners: map[Credential]struct{}{
						ownerA: {},
					},
					Delegators: []Delegator{
						{
							Credential: ownerA,
							Stake:      500,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
	require.NoError(t, err)

	require.Equal(t, uint64(10), result.TotalBlocks)
	require.Len(t, result.AccountRewards, 2)
	require.Equal(t, poolA, result.AccountRewards[0].PoolID)
	require.Equal(t, uint64(46_283), result.AccountRewards[0].Amount)
	require.Equal(t, poolB, result.AccountRewards[1].PoolID)
	require.Equal(t, uint64(46_283), result.AccountRewards[1].Amount)
	require.Equal(t, uint64(907_434), result.Undistributed)
	require.Equal(t, uint64(99_907_434), result.UpdatedPots.Reserves)
}

func TestApparentPerformanceHonorsDecentralizationThreshold(t *testing.T) {
	t.Parallel()
	require.Equal(
		t,
		big.NewRat(1, 1),
		apparentPerformance(big.NewRat(4, 5), 1, 100, 0, 10),
	)
	require.Equal(
		t,
		big.NewRat(1, 1),
		apparentPerformance(big.NewRat(1, 1), 1, 100, 0, 10),
	)
	require.Equal(
		t,
		big.NewRat(2, 1),
		apparentPerformance(big.NewRat(0, 1), 10, 100, 2, 10),
	)
}

// TestCalculatePoolRewardZeroBlocksEarnsNothing matches cardano-ledger's
// mkPoolRewardInfo, which returns Left (excluding the pool from reward
// construction entirely) whenever a pool made no blocks in the epoch -
// Cardano.Ledger.Shelley.Rewards.hs, mkPoolRewardInfo. apparentPerformance
// alone does not encode that rule: it returns 1 once d >= 4/5 regardless of
// blocksProduced, matching mkApparentPerformance exactly, so a
// pool with zero blocks earned the pool's optimalReward instead of nothing.
func TestCalculatePoolRewardZeroBlocksEarnsNothing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		decentralized  *big.Rat
		blocksProduced uint64
		wantEarns      bool
	}{
		{
			name:           "zero blocks at d >= 4/5 earns nothing",
			decentralized:  big.NewRat(4, 5),
			blocksProduced: 0,
			wantEarns:      false,
		},
		{
			name:           "zero blocks below d = 4/5 earns nothing (control)",
			decentralized:  big.NewRat(1, 2),
			blocksProduced: 0,
			wantEarns:      false,
		},
		{
			name:           "pool that produced blocks earns at d >= 4/5 (control)",
			decentralized:  big.NewRat(4, 5),
			blocksProduced: 5,
			wantEarns:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			params := testParams()
			params.Decentralization = tc.decentralized
			pool := Pool{
				ID:             testPoolID(1),
				Margin:         big.NewRat(1, 10),
				Pledge:         100,
				Cost:           50,
				DelegatedStake: 1_000,
				OwnerStake:     500,
				BlocksProduced: tc.blocksProduced,
			}

			reward, err := calculatePoolRewards(
				pool,
				1_000_000,
				10_000,
				10_000,
				100,
				params,
			)
			require.NoError(t, err)

			if tc.wantEarns {
				require.NotZero(t, reward.OptimalReward, "optimal reward")
				require.NotZero(t, reward.PoolReward, "pool reward")
				require.NotZero(t, reward.LeaderReward, "leader reward")
			} else {
				require.Zero(t, reward.PoolReward, "pool reward")
				require.Zero(t, reward.LeaderReward, "leader reward")
			}
		})
	}
}

func TestRewardEfficiencyHonorsDecentralizationThreshold(t *testing.T) {
	t.Parallel()
	// Mirrors cardano-ledger's eta shortcut in PulsingReward.startStep:
	// when d >= 0.8, the reward pot is not reduced by observed block count.
	require.Equal(
		t,
		big.NewRat(1, 1),
		rewardEfficiency(0, big.NewRat(10, 1), big.NewRat(4, 5)),
	)
	require.Equal(
		t,
		big.NewRat(1, 1),
		rewardEfficiency(0, big.NewRat(10, 1), big.NewRat(1, 1)),
	)
	require.Equal(
		t,
		big.NewRat(1, 5),
		rewardEfficiency(2, big.NewRat(10, 1), big.NewRat(0, 1)),
	)
}

func TestCalculateRewardPotMatchesCFCalculatorEtaFloorVectors(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.MonetaryExpansion = big.NewRat(3, 1000)
	params.TreasuryExpansion = big.NewRat(0, 1)
	params.Decentralization = big.NewRat(0, 1)
	params.ActiveSlotsCoeff = big.NewRat(1, 1)
	params.EpochLength = 60
	params.MaxLovelaceSupply = 45_000_000_000_000_000

	snapshot := Snapshot{
		TotalActiveStake: 0,
		Pools: []Pool{
			{
				ID:             testPoolID(1),
				RewardAccount:  testCredential(0, 4),
				Margin:         big.NewRat(0, 1),
				BlocksProduced: 59,
				TotalBlocks:    59,
			},
		},
	}

	for _, tc := range []struct {
		name   string
		pots   Pots
		reward uint64
	}{
		{
			name: "exact rational floor",
			pots: Pots{
				Reserves: 35_989_500_000_000_000,
			},
			reward: 106_169_025_000_000,
		},
		{
			name: "fractional result floors before adding fees",
			pots: Pots{
				Reserves: 1_000,
				Fees:     7,
			},
			reward: 9,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := Calculate(tc.pots, snapshot, params)
			require.NoError(t, err)
			require.Equal(t, big.NewRat(59, 60), result.Efficiency)
			require.Equal(t, tc.reward, result.TotalRewardPot)
		})
	}
}

func TestCalculateRewardPotMatchesCFCalculatorEtaBoundaryVectors(t *testing.T) {
	t.Parallel()
	snapshot := Snapshot{
		TotalActiveStake: 0,
		Pools: []Pool{
			{
				ID:             testPoolID(1),
				RewardAccount:  testCredential(0, 4),
				Margin:         big.NewRat(0, 1),
				BlocksProduced: 0,
				TotalBlocks:    0,
			},
		},
	}

	for _, tc := range []struct {
		name           string
		totalBlocks    uint64
		decentralized  *big.Rat
		reward         uint64
		treasuryTax    uint64
		available      uint64
		wantEfficiency *big.Rat
	}{
		{
			name:           "eta one at decentralization threshold",
			decentralized:  big.NewRat(4, 5),
			reward:         3,
			wantEfficiency: big.NewRat(1, 1),
		},
		{
			name:           "eta capped at one when blocks meet expectation",
			totalBlocks:    60,
			decentralized:  big.NewRat(0, 1),
			reward:         3,
			wantEfficiency: big.NewRat(1, 1),
		},
		{
			name:           "treasury cut uses exact ratio floor",
			totalBlocks:    59,
			decentralized:  big.NewRat(0, 1),
			reward:         106_169_025_000_000,
			treasuryTax:    21_233_805_000_000,
			available:      84_935_220_000_000,
			wantEfficiency: big.NewRat(59, 60),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := testParams()
			params.MonetaryExpansion = big.NewRat(3, 1000)
			params.TreasuryExpansion = big.NewRat(0, 1)
			params.Decentralization = tc.decentralized
			params.ActiveSlotsCoeff = big.NewRat(1, 1)
			params.EpochLength = 60
			params.MaxLovelaceSupply = 45_000_000_000_000_000
			pots := Pots{
				Reserves: 1_000,
			}
			if tc.treasuryTax != 0 {
				params.TreasuryExpansion = big.NewRat(1, 5)
				pots.Reserves = 35_989_500_000_000_000
			}

			testSnapshot := snapshot
			testSnapshot.Pools = append([]Pool(nil), snapshot.Pools...)
			testSnapshot.Pools[0].BlocksProduced = tc.totalBlocks
			testSnapshot.Pools[0].TotalBlocks = tc.totalBlocks

			result, err := Calculate(pots, testSnapshot, params)
			require.NoError(t, err)
			require.Equal(t, tc.wantEfficiency, result.Efficiency)
			require.Equal(t, tc.reward, result.TotalRewardPot)
			require.Equal(t, tc.treasuryTax, result.TreasuryTax)
			if tc.available != 0 {
				require.Equal(t, tc.available, result.AvailableRewards)
			}
		})
	}
}

func TestCalculateFloorsExpectedBlocksPerShelleySpec(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.EpochLength = 10
	params.ActiveSlotsCoeff = big.NewRat(1, 3)
	params.Decentralization = big.NewRat(0, 1)
	params.MonetaryExpansion = big.NewRat(1, 1)

	result, err := Calculate(Pots{Reserves: 100}, Snapshot{
		Pools: []Pool{{
			ID:             testPoolID(1),
			RewardAccount:  testCredential(0, 2),
			BlocksProduced: 1,
			TotalBlocks:    1,
		}},
	}, params)
	require.NoError(t, err)
	require.Equal(t, big.NewRat(3, 1), result.ExpectedBlocks)
	require.Equal(t, big.NewRat(1, 3), result.Efficiency)
	require.Equal(t, uint64(33), result.Incentives)
}

func TestCalculateRejectsExpectedBlocksThatFloorToZero(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.EpochLength = 1
	params.ActiveSlotsCoeff = big.NewRat(1, 2)

	_, err := Calculate(Pots{Reserves: 100}, Snapshot{}, params)
	require.ErrorIs(t, err, ErrInvalidParameters)
}

func TestCalculateRejectsInvalidUnitIntervals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*Parameters)
	}{
		{
			name: "monetary expansion",
			mutate: func(params *Parameters) {
				params.MonetaryExpansion = big.NewRat(2, 1)
			},
		},
		{
			name: "treasury expansion",
			mutate: func(params *Parameters) {
				params.TreasuryExpansion = big.NewRat(2, 1)
			},
		},
		{
			name: "decentralization",
			mutate: func(params *Parameters) {
				params.Decentralization = big.NewRat(2, 1)
			},
		},
		{
			name: "active slot coeff",
			mutate: func(params *Parameters) {
				params.ActiveSlotsCoeff = big.NewRat(2, 1)
			},
		},
		{
			name: "active slot coeff is zero",
			mutate: func(params *Parameters) {
				params.ActiveSlotsCoeff = big.NewRat(0, 1)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := testParams()
			tc.mutate(&params)
			_, err := Calculate(Pots{}, Snapshot{}, params)
			require.ErrorIs(t, err, ErrInvalidParameters)
			require.ErrorContains(t, err, tc.name)
		})
	}
}

func TestCalculatePoolRewardRejectsInvalidParameters(t *testing.T) {
	t.Parallel()
	// A pool that reaches the reward arithmetic: non-zero delegated stake and
	// pledge within owner stake, so calculatePoolRewards does not early-return
	// and dereferences params.Decentralization and params.PledgeInfluence.
	pool := Pool{
		ID:             testPoolID(1),
		Margin:         big.NewRat(1, 10),
		Pledge:         500,
		Cost:           100_000,
		DelegatedStake: 1_000,
		OwnerStake:     500,
		BlocksProduced: 10,
		TotalBlocks:    10,
	}
	cases := []struct {
		name    string
		mutate  func(*Parameters)
		message string
	}{
		{
			name:    "missing decentralization",
			mutate:  func(p *Parameters) { p.Decentralization = nil },
			message: "missing decentralization",
		},
		{
			name:    "negative decentralization",
			mutate:  func(p *Parameters) { p.Decentralization = big.NewRat(-1, 2) },
			message: "negative decentralization",
		},
		{
			name:    "decentralization above one",
			mutate:  func(p *Parameters) { p.Decentralization = big.NewRat(2, 1) },
			message: "decentralization greater than one",
		},
		{
			name:    "missing pledge influence",
			mutate:  func(p *Parameters) { p.PledgeInfluence = nil },
			message: "missing pledge influence",
		},
		{
			name:    "negative pledge influence",
			mutate:  func(p *Parameters) { p.PledgeInfluence = big.NewRat(-1, 2) },
			message: "negative pledge influence",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := testParams()
			tc.mutate(&params)
			_, err := CalculatePoolReward(
				pool,
				1_000_000,
				1_000,
				100_000_000,
				10,
				params,
			)
			require.ErrorIs(t, err, ErrInvalidParameters)
			require.ErrorContains(t, err, tc.message)
		})
	}
}

func TestCalculateRejectsInvalidPoolMargins(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		margin *big.Rat
	}{
		{name: "negative", margin: big.NewRat(-1, 10)},
		{name: "above one", margin: big.NewRat(11, 10)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Calculate(
				Pots{},
				Snapshot{
					Pools: []Pool{
						{
							ID:     testPoolID(1),
							Margin: tc.margin,
						},
					},
				},
				testParams(),
			)
			require.ErrorIs(t, err, ErrInvalidParameters)
			require.ErrorContains(t, err, "margin outside [0,1]")
		})
	}
}

func TestCalculateRejectsOwnerStakeAboveDelegatedStake(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 9,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 9,
					OwnerStake:     10,
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "owner stake 10 exceeds delegated stake 9")
}

func TestCalculateRejectsOwnerMissingFromDelegators(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 1,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 1,
					Owners: map[Credential]struct{}{
						owner: {},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "owner")
	require.ErrorContains(t, err, "is not a delegator")
}

func TestCalculateRejectsIncorrectOwnerStake(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 5,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 5,
					OwnerStake:     5,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{Credential: owner, Stake: 4},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "computed owner stake 4")
	require.ErrorContains(t, err, "does not match owner stake 5")
}

func TestCalculateRejectsConflictingCredentialEligibility(t *testing.T) {
	t.Parallel()
	shared := testCredential(0, 3)
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 1,
			Pools: []Pool{
				{
					ID:                    testPoolID(1),
					RewardAccount:         shared,
					RewardAccountEligible: true,
					DelegatedStake:        1,
					Delegators: []Delegator{
						{Credential: shared, Stake: 1, Eligible: false},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "conflicting reward eligibility")
}

func TestCalculateRejectsScriptPoolOwner(t *testing.T) {
	t.Parallel()
	scriptOwner := testCredential(1, 2)
	_, err := Calculate(
		Pots{},
		Snapshot{
			Pools: []Pool{
				{
					ID: testPoolID(1),
					Owners: map[Credential]struct{}{
						scriptOwner: {},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "non-key credential tag")
}

func TestCalculateRejectsInvalidRewardAccountCredentialTag(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			Pools: []Pool{
				{
					ID:            testPoolID(1),
					RewardAccount: testCredential(2, 3),
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "reward account")
	require.ErrorContains(t, err, "invalid credential tag")
}

func TestCalculateRejectsInvalidDelegatorCredentialTag(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 1,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					RewardAccount:  testCredential(0, 3),
					DelegatedStake: 1,
					Delegators: []Delegator{
						{Credential: testCredential(2, 4), Stake: 1},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "delegator")
	require.ErrorContains(t, err, "invalid credential tag")
}

func TestCalculateRejectsDuplicatePoolSnapshotRows(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			Pools: []Pool{
				{ID: testPoolID(1)},
				{ID: testPoolID(1)},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "duplicate pool")
}

// TestCalculateRejectsPoolStakeAboveActiveStake pins the upper half of the
// bound. Pools may sum to less than TotalActiveStake (a pool excluded for
// degraded registration data keeps its delegators' stake in the sigma_a
// denominator; see TestCalculateAcceptsActiveStakeAboveThePoolSet), but never
// to more: that means the pool set and the declared active stake describe
// different boundaries.
func TestCalculateRejectsPoolStakeAboveActiveStake(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 1,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 2,
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(
		t,
		err,
		"total delegated stake 2 exceeds active stake 1",
	)
}

func TestCalculateRejectsTotalBlocksOverflow(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: math.MaxUint64,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: math.MaxUint64 - 1,
					BlocksProduced: math.MaxUint64,
				},
				{
					ID:             testPoolID(2),
					DelegatedStake: 1,
					BlocksProduced: 1,
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "total blocks overflow")
}

func TestCalculateRejectsInconsistentExplicitTotalBlocks(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 2,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 1,
					TotalBlocks:    10,
				},
				{
					ID:             testPoolID(2),
					DelegatedStake: 1,
					TotalBlocks:    11,
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "inconsistent total blocks")
}

func TestCalculateRejectsDuplicatePoolDelegators(t *testing.T) {
	t.Parallel()
	credential := testCredential(0, 2)
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 2,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 2,
					Delegators: []Delegator{
						{Credential: credential, Stake: 1},
						{Credential: credential, Stake: 1},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "duplicate delegator")
}

func TestCalculateRejectsDelegatorInMultiplePools(t *testing.T) {
	t.Parallel()
	credential := testCredential(0, 2)
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 2,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 1,
					Delegators: []Delegator{
						{Credential: credential, Stake: 1},
					},
				},
				{
					ID:             testPoolID(2),
					DelegatedStake: 1,
					Delegators: []Delegator{
						{Credential: credential, Stake: 1},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "duplicate delegator")
	require.ErrorContains(t, err, "in pools")
}

func TestCalculateRejectsDelegatorStakeAbovePoolStake(t *testing.T) {
	t.Parallel()
	_, err := Calculate(
		Pots{},
		Snapshot{
			TotalActiveStake: 2,
			Pools: []Pool{
				{
					ID:             testPoolID(1),
					DelegatedStake: 2,
					Delegators: []Delegator{
						{Credential: testCredential(0, 2), Stake: 3},
					},
				},
			},
		},
		testParams(),
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(
		t,
		err,
		"delegator stake 3 exceeds delegated stake 2",
	)
}

func TestCalculateRejectsReservesAboveMaxSupply(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.MaxLovelaceSupply = 1_000

	_, err := Calculate(
		Pots{
			Reserves: 1_001,
		},
		Snapshot{},
		params,
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "reserves 1001 exceed max supply 1000")
}

func TestCalculateRejectsTreasuryTaxOverflow(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.MonetaryExpansion = big.NewRat(0, 1)
	params.TreasuryExpansion = big.NewRat(1, 1)

	_, err := Calculate(
		Pots{
			Treasury: math.MaxUint64,
			Fees:     1,
		},
		Snapshot{},
		params,
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "treasury tax overflow")
}

func TestCalculateRejectsReserveRefundOverflow(t *testing.T) {
	t.Parallel()
	params := testParams()
	params.MonetaryExpansion = big.NewRat(0, 1)
	params.MaxLovelaceSupply = math.MaxUint64

	_, err := Calculate(
		Pots{
			Reserves: math.MaxUint64,
			Fees:     1,
		},
		Snapshot{},
		params,
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "reserve refund overflow")
}

func TestCalculateRejectsUnspendableTreasuryOverflow(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	poolID := testPoolID(1)
	params := babbageParams()

	_, err := Calculate(
		Pots{
			Reserves: 100_000_000,
			Treasury: math.MaxUint64,
		},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      poolID,
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  500,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              500,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: false,
					RewardAccountEligible:   false,
					Owners: map[Credential]struct{}{
						owner: {},
					},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
						{
							Credential: member,
							Stake:      500,
							Registered: false,
							Eligible:   false,
						},
					},
				},
			},
		},
		params,
	)
	require.ErrorIs(t, err, ErrInvalidParameters)
	require.ErrorContains(t, err, "unspendable treasury overflow")
}

func TestFloorRatCheckedRejectsUint64Overflow(t *testing.T) {
	t.Parallel()
	tooLarge := new(big.Rat).SetInt(
		new(big.Int).Add(
			new(big.Int).SetUint64(math.MaxUint64),
			big.NewInt(1),
		),
	)

	_, err := floorRatChecked(tooLarge)
	require.ErrorIs(t, err, ErrRewardAmountOverflow)
}

func testParams() Parameters {
	return Parameters{
		MonetaryExpansion: big.NewRat(1, 100),
		TreasuryExpansion: big.NewRat(0, 1),
		Decentralization:  big.NewRat(0, 1),
		PledgeInfluence:   big.NewRat(1, 2),
		ActiveSlotsCoeff:  big.NewRat(1, 10),
		OptimalPoolCount:  10,
		EpochLength:       100,
		MaxLovelaceSupply: 100_010_000,
	}
}

func babbageParams() Parameters {
	params := testParams()
	params.ProtocolMajorVersion = 7
	return params
}

func testCredential(tag uint8, fill byte) Credential {
	var hash [CredentialHashSize]byte
	for i := range hash {
		hash[i] = fill
	}
	return Credential{Tag: tag, Hash: hash}
}

func testPoolID(fill byte) PoolID {
	var hash PoolID
	for i := range hash {
		hash[i] = fill
	}
	return hash
}

// --- CIP-23 minimum pool margin ---

// minMarginCalc runs Calculate for a single pool sized to exercise both the
// leader and member margin split. Pledge/owner stake are 100 of 1000 total, so
// the owner fraction (0.1) makes the leader margin term matter; cost 1000 with a
// ~70000 pool reward leaves a large variable reward to split. margin is the
// pool's registered margin; minPoolMargin is the CIP-23 floor (nil = off).
func minMarginCalc(margin, minPoolMargin *big.Rat) (*Result, error) {
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	params := testParams()
	params.MinPoolMargin = minPoolMargin
	return Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      testPoolID(1),
					RewardAccount:           testCredential(0, 4),
					Margin:                  margin,
					Pledge:                  100,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              100,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners:                  map[Credential]struct{}{owner: {}},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      100,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      900,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
}

func minMarginMemberReward(
	t *testing.T,
	result *Result,
	cred Credential,
) uint64 {
	t.Helper()
	for _, r := range result.AccountRewards {
		if r.Credential == cred && r.Type == RewardTypeMember {
			return r.Amount
		}
	}
	return 0
}

// effectiveMargin: max(margin, floor); margin when floor nil; nil margin == 0.
func TestEffectiveMargin(t *testing.T) {
	t.Parallel()
	margin := big.NewRat(1, 50) // 2%
	floor := big.NewRat(1, 10)  // 10%
	require.Zero(t, margin.Cmp(Parameters{}.effectiveMargin(margin)))
	require.Zero(t, margin.Cmp(
		Parameters{MinPoolMargin: big.NewRat(1, 100)}.effectiveMargin(margin)))
	require.Zero(t, floor.Cmp(
		Parameters{MinPoolMargin: floor}.effectiveMargin(margin)))
	require.Zero(
		t,
		floor.Cmp(Parameters{MinPoolMargin: floor}.effectiveMargin(nil)),
	)
	require.Zero(t, new(big.Rat).Cmp(Parameters{}.effectiveMargin(nil)))
}

// A below-floor pool with the feature on splits exactly like an at-floor pool
// with the feature off: the clamp makes it behave as if registered at the floor.
func TestCalculateMinPoolMarginBelowFloorEqualsAtFloor(t *testing.T) {
	t.Parallel()
	floor := big.NewRat(1, 10)
	below := big.NewRat(1, 50)
	member := testCredential(0, 3)

	on, err := minMarginCalc(below, floor)
	require.NoError(t, err)
	atFloor, err := minMarginCalc(floor, nil)
	require.NoError(t, err)

	require.Equal(t,
		atFloor.PoolRewards[0].LeaderReward, on.PoolRewards[0].LeaderReward)
	require.Equal(t,
		minMarginMemberReward(t, atFloor, member),
		minMarginMemberReward(t, on, member))
}

// The clamp shifts the split toward the operator: same total pool reward, higher
// leader share, lower member share than the unfloored baseline.
func TestCalculateMinPoolMarginShiftsSplitTowardOperator(t *testing.T) {
	t.Parallel()
	floor := big.NewRat(1, 10)
	below := big.NewRat(1, 50)
	member := testCredential(0, 3)

	base, err := minMarginCalc(below, nil)
	require.NoError(t, err)
	on, err := minMarginCalc(below, floor)
	require.NoError(t, err)

	require.Equal(t,
		base.PoolRewards[0].PoolReward, on.PoolRewards[0].PoolReward)
	require.Greater(t,
		on.PoolRewards[0].LeaderReward, base.PoolRewards[0].LeaderReward)
	require.Less(t,
		minMarginMemberReward(t, on, member),
		minMarginMemberReward(t, base, member))
}

// A floor at or below the pool's registered margin is a parity no-op.
func TestCalculateMinPoolMarginBelowMarginIsParity(t *testing.T) {
	t.Parallel()
	member := testCredential(0, 3)
	base, err := minMarginCalc(big.NewRat(1, 10), nil)
	require.NoError(t, err)
	on, err := minMarginCalc(big.NewRat(1, 10), big.NewRat(1, 50))
	require.NoError(t, err)
	require.Equal(t,
		base.PoolRewards[0].LeaderReward, on.PoolRewards[0].LeaderReward)
	require.Equal(t,
		minMarginMemberReward(t, base, member),
		minMarginMemberReward(t, on, member))
}

// A MinPoolMargin outside [0,1] is rejected; the inclusive bounds are accepted.
func TestCalculateMinPoolMarginRange(t *testing.T) {
	t.Parallel()
	_, err := minMarginCalc(big.NewRat(1, 50), big.NewRat(3, 2))
	require.ErrorIs(t, err, ErrInvalidParameters)
	_, err = minMarginCalc(big.NewRat(1, 50), big.NewRat(-1, 2))
	require.ErrorIs(t, err, ErrInvalidParameters)
	_, err = minMarginCalc(big.NewRat(1, 50), new(big.Rat))
	require.NoError(t, err)
	_, err = minMarginCalc(big.NewRat(1, 50), big.NewRat(1, 1))
	require.NoError(t, err)
}

// minCostCalc runs the single-pool minMarginCalc fixture, whose declared cost
// is 1000, with the given enacted minimum pool cost.
func minCostCalc(t *testing.T, cost, minPoolCost uint64) *Result {
	t.Helper()
	owner := testCredential(0, 2)
	member := testCredential(0, 3)
	params := testParams()
	params.MinPoolCost = minPoolCost
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{{
				ID:                      testPoolID(1),
				RewardAccount:           testCredential(0, 4),
				Margin:                  big.NewRat(1, 10),
				Pledge:                  100,
				Cost:                    cost,
				DelegatedStake:          1_000,
				OwnerStake:              100,
				BlocksProduced:          10,
				TotalBlocks:             10,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners:                  map[Credential]struct{}{owner: {}},
				Delegators: []Delegator{
					{Credential: owner, Stake: 100, Registered: true, Eligible: true},
					{Credential: member, Stake: 900, Registered: true, Eligible: true},
				},
			}},
		},
		params,
	)
	require.NoError(t, err)
	return result
}

func TestEffectiveCost(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint64(5), Parameters{}.effectiveCost(5))
	require.Equal(t, uint64(5), Parameters{MinPoolCost: 4}.effectiveCost(5))
	require.Equal(t, uint64(5), Parameters{MinPoolCost: 5}.effectiveCost(5))
	require.Equal(t, uint64(6), Parameters{MinPoolCost: 6}.effectiveCost(5))
	require.Equal(t, uint64(6), Parameters{MinPoolCost: 6}.effectiveCost(0))
}

// A pool declaring a cost below the enacted minimum splits exactly like a pool
// declaring the minimum, for both the leader and member shares.
func TestCalculateMinPoolCostBelowMinimumEqualsAtMinimum(t *testing.T) {
	t.Parallel()
	member := testCredential(0, 3)
	const minimum = 5_000

	for _, declared := range []uint64{0, 1_000, minimum - 1} {
		clamped := minCostCalc(t, declared, minimum)
		atMinimum := minCostCalc(t, minimum, 0)
		require.Equal(t,
			atMinimum.PoolRewards[0].LeaderReward,
			clamped.PoolRewards[0].LeaderReward,
			"declared cost %d", declared)
		require.Equal(t,
			minMarginMemberReward(t, atMinimum, member),
			minMarginMemberReward(t, clamped, member),
			"declared cost %d", declared)
	}
}

// A minimum at or below the declared cost changes nothing.
func TestCalculateMinPoolCostAtOrBelowDeclaredIsParity(t *testing.T) {
	t.Parallel()
	member := testCredential(0, 3)
	base := minCostCalc(t, 1_000, 0)
	for _, minimum := range []uint64{1, 999, 1_000} {
		on := minCostCalc(t, 1_000, minimum)
		require.Equal(t,
			base.PoolRewards[0].LeaderReward, on.PoolRewards[0].LeaderReward)
		require.Equal(t,
			minMarginMemberReward(t, base, member),
			minMarginMemberReward(t, on, member))
	}
}

// --- CIP-50 pledge leverage ---

// leveragePoolResult runs Calculate for a single pool sized to exercise the
// CIP-50 pledge-leverage cap. It reuses the shared testParams() economics
// (rho=1/100, a0=1/2, k=10) with Reserves=100_000_000 and
// MaxLovelaceSupply=100_010_000, giving totalCirculation=10_000 and
// AvailableRewards=1_000_000. BlocksProduced==TotalBlocks and
// DelegatedStake==TotalActiveStake make apparentPerformance==1, so
// PoolReward==OptimalReward. enabled toggles the leverage cap; l is L and is
// ignored when disabled.
func leveragePoolResult(
	t *testing.T,
	pledge, ownerStake uint64,
	enabled bool,
	l *big.Rat,
) *Result {
	t.Helper()
	result, err := leverageCalc(pledge, ownerStake, enabled, l)
	require.NoError(t, err)
	return result
}

func leverageCalc(
	pledge, ownerStake uint64,
	enabled bool,
	l *big.Rat,
) (*Result, error) {
	owner := testCredential(0, 2)
	member := testCredential(0, 3)

	params := testParams()
	params.PledgeLeverageEnabled = enabled
	params.PledgeLeverage = l

	return Calculate(
		Pots{Reserves: 100_000_000},
		Snapshot{
			TotalActiveStake: 1_000,
			Pools: []Pool{
				{
					ID:                      testPoolID(1),
					RewardAccount:           testCredential(0, 4),
					Margin:                  big.NewRat(1, 10),
					Pledge:                  pledge,
					Cost:                    1_000,
					DelegatedStake:          1_000,
					OwnerStake:              ownerStake,
					BlocksProduced:          10,
					TotalBlocks:             10,
					RewardAccountRegistered: true,
					RewardAccountEligible:   true,
					Owners:                  map[Credential]struct{}{owner: {}},
					Delegators: []Delegator{
						{
							Credential: owner,
							Stake:      ownerStake,
							Registered: true,
							Eligible:   true,
						},
						{
							Credential: member,
							Stake:      1_000 - ownerStake,
							Registered: true,
							Eligible:   true,
						},
					},
				},
			},
		},
		params,
	)
}

// With pledge fraction p = 100/10_000 = 1/100 and L=5, the leverage cap
// L*p = 1/20 is below min(sigma, z0) = 1/10, so eligible stake sigma' is
// capped at 1/20 (halved), reducing the optimal reward from 70_000 to 34_833.
func TestCalculatePledgeLeverageCapsEligibleStake(t *testing.T) {
	t.Parallel()
	result := leveragePoolResult(t, 100, 100, true, big.NewRat(5, 1))
	require.Equal(t, uint64(34_833), result.PoolRewards[0].OptimalReward)
	require.Equal(t, uint64(34_833), result.PoolRewards[0].PoolReward)
}

// Disabled is the regression guard: the eligible stake and reward match the
// current (pre-CIP-50) formula exactly.
func TestCalculatePledgeLeverageDisabledMatchesBaseline(t *testing.T) {
	t.Parallel()
	result := leveragePoolResult(t, 100, 100, false, nil)
	require.Equal(t, uint64(70_000), result.PoolRewards[0].OptimalReward)
	require.Equal(t, uint64(70_000), result.PoolRewards[0].PoolReward)
}

// A well-pledged pool (here L=100 => L*p = 1, far above z0=1/10) is unaffected
// by the cap and earns the same reward as with the feature disabled.
func TestCalculatePledgeLeverageWellPledgedUnaffected(t *testing.T) {
	t.Parallel()
	result := leveragePoolResult(t, 100, 100, true, big.NewRat(100, 1))
	require.Equal(t, uint64(70_000), result.PoolRewards[0].OptimalReward)
	require.Equal(t, uint64(70_000), result.PoolRewards[0].PoolReward)
}

// A zero-pledge pool earns zero rewards under CIP-50 (L*p = 0 => sigma' = 0),
// a break from the current formula where it would earn 66_666.
func TestCalculatePledgeLeverageZeroPledgeZerosPoolReward(t *testing.T) {
	t.Parallel()
	result := leveragePoolResult(t, 0, 0, true, big.NewRat(5, 1))
	require.Equal(t, uint64(0), result.PoolRewards[0].OptimalReward)
	require.Equal(t, uint64(0), result.PoolRewards[0].PoolReward)
	require.Empty(t, result.AccountRewards)
}

func TestCalculateAllowsPledgeLeverageAcrossReferenceDomain(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		leverage    *big.Rat
		wantDeficit bool
	}{
		{leverage: big.NewRat(0, 1), wantDeficit: true},
		{leverage: big.NewRat(20_000, 1)},
	} {
		result, err := leverageCalc(100, 100, true, tc.leverage)
		require.NoError(t, err, "leverage %s", tc.leverage)
		require.Len(t, result.PoolRewards, 1)
		if tc.wantDeficit {
			require.Positive(t, result.PoolRewards[0].LeaderRewardDeficit,
				"leverage %s must preserve the negative leader reward", tc.leverage)
		} else {
			require.Positive(t, result.PoolRewards[0].PoolReward,
				"leverage %s must produce a positive pool reward", tc.leverage)
		}
	}
}

func TestCalculatePledgeLeverageBelowOne(t *testing.T) {
	t.Parallel()
	pots, snapshot, params := negativeLeaderRewardSnapshot(true)
	result, err := Calculate(pots, snapshot, params)
	require.NoError(t, err)
	require.Len(t, result.NegativeLeaderRewards, 1)
	require.Equal(t, testPoolID(1), result.NegativeLeaderRewards[0].PoolID)
	require.Positive(t, result.NegativeLeaderRewards[0].Amount)
	require.True(t, result.NegativeLeaderRewards[0].Spendable)
	require.Zero(t, result.PoolRewards[0].OptimalReward)
	require.Zero(t, result.PoolRewards[0].PoolReward)
	require.Equal(t, uint64(2_038_395), result.PoolRewards[0].LeaderRewardDeficit)
}

func TestCalculateRejectsNegativePledgeLeverage(t *testing.T) {
	t.Parallel()
	_, err := leverageCalc(100, 100, true, big.NewRat(-1, 2))
	require.ErrorIs(t, err, ErrInvalidParameters)
}

// Enabling the feature without supplying L is rejected rather than silently
// treated as disabled.
func TestCalculateRejectsPledgeLeverageEnabledWithoutValue(t *testing.T) {
	t.Parallel()
	_, err := leverageCalc(100, 100, true, nil)
	require.ErrorIs(t, err, ErrInvalidParameters)
}

// --- CIP-0163 full-pot reward distribution -------------------------------

// TestApportionFullPotSumsToTotal exercises the largest-remainder core: three
// equal base rewards over a pot that does not divide evenly. floor(10*1/3)=3
// for each (sum 9), leaving D=1 lovelace; the remainders are all equal, so the
// tie breaks to the lowest index.
func TestApportionFullPotSumsToTotal(t *testing.T) {
	t.Parallel()
	require.Equal(t, []uint64{4, 3, 3}, ApportionFullPot([]uint64{1, 1, 1}, 10))
}

// TestApportionFullPotLargestRemainderWins: base [2,1,1] over R=10, W=4 gives
// floors [5,2,2] (sum 9, D=1). Remainders are [0,2,2]; the +1 lovelace lands on
// the largest remainder, and the tie between indices 1 and 2 breaks to 1.
func TestApportionFullPotLargestRemainderWins(t *testing.T) {
	t.Parallel()
	require.Equal(t, []uint64{5, 3, 2}, ApportionFullPot([]uint64{2, 1, 1}, 10))
}

// TestApportionFullPotNoRemainder: when R divides exactly by W there is no
// leftover lovelace to allocate.
func TestApportionFullPotNoRemainder(t *testing.T) {
	t.Parallel()
	require.Equal(t, []uint64{10}, ApportionFullPot([]uint64{3}, 10))
	require.Equal(t, []uint64{4, 6}, ApportionFullPot([]uint64{2, 3}, 10))
}

// TestApportionFullPotZeroWeightUnchanged: W==0 returns the base rewards
// unchanged (all zero); the caller returns the pot to reserves.
func TestApportionFullPotZeroWeightUnchanged(t *testing.T) {
	t.Parallel()
	require.Equal(t, []uint64{0, 0}, ApportionFullPot([]uint64{0, 0}, 10))
}

// TestApportionFullPotBigProductNoOverflow: B_i*R overflows uint64 (~1.8e19);
// the big.Int arithmetic keeps it exact.
func TestApportionFullPotBigProductNoOverflow(t *testing.T) {
	t.Parallel()
	const b = uint64(10_000_000_000_000_000) // 1e16
	require.Equal(
		t,
		[]uint64{b, b},
		ApportionFullPot([]uint64{b, b}, 20_000_000_000_000_000),
	)
}

func fullPotTwoPoolSnapshot() Snapshot {
	ownerA := testCredential(0, 0x11)
	memberA := testCredential(0, 0x12)
	ownerB := testCredential(0, 0x21)
	memberB := testCredential(0, 0x22)
	return Snapshot{
		TotalActiveStake: 1_000,
		Pools: []Pool{
			{
				ID:                      testPoolID(0x01),
				RewardAccount:           testCredential(0, 0x13),
				Margin:                  big.NewRat(1, 10),
				Pledge:                  100,
				Cost:                    1_000,
				DelegatedStake:          600,
				OwnerStake:              100,
				BlocksProduced:          6,
				TotalBlocks:             10,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners:                  map[Credential]struct{}{ownerA: {}},
				Delegators: []Delegator{
					{
						Credential: ownerA,
						Stake:      100,
						Registered: true,
						Eligible:   true,
					},
					{
						Credential: memberA,
						Stake:      500,
						Registered: true,
						Eligible:   true,
					},
				},
			},
			{
				ID:                      testPoolID(0x02),
				RewardAccount:           testCredential(0, 0x23),
				Margin:                  big.NewRat(1, 10),
				Pledge:                  50,
				Cost:                    1_000,
				DelegatedStake:          400,
				OwnerStake:              50,
				BlocksProduced:          4,
				TotalBlocks:             10,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners:                  map[Credential]struct{}{ownerB: {}},
				Delegators: []Delegator{
					{
						Credential: ownerB,
						Stake:      50,
						Registered: true,
						Eligible:   true,
					},
					{
						Credential: memberB,
						Stake:      350,
						Registered: true,
						Eligible:   true,
					},
				},
			},
		},
	}
}

func fullPotCalc(t *testing.T, enabled bool) *Result {
	t.Helper()
	params := testParams()
	params.FullPotRewardsEnabled = enabled
	result, err := Calculate(
		Pots{Reserves: 100_000_000},
		fullPotTwoPoolSnapshot(),
		params,
	)
	require.NoError(t, err)
	return result
}

// TestCalculateFullPotDisabledMatchesBaseTotals anchors the shared two-pool
// scenario: with the gate off each pool earns its pre-CIP-0163 base reward.
func TestCalculateFullPotDisabledMatchesBaseTotals(t *testing.T) {
	t.Parallel()
	off := fullPotCalc(t, false)
	require.Equal(t, uint64(41_866), off.PoolRewards[0].PoolReward)
	require.Equal(t, uint64(27_283), off.PoolRewards[1].PoolReward)
}

// TestCalculateFullPotDistributesEntirePot checks that the gate-on pool totals
// are exactly the Hamilton apportionment of the whole pot by base reward, never
// reduce a pool below its base, and sum to the entire available pot, whereas the
// disabled path leaves a large pot-scaling residual.
func TestCalculateFullPotDistributesEntirePot(t *testing.T) {
	t.Parallel()
	off := fullPotCalc(t, false)
	on := fullPotCalc(t, true)
	require.Equal(t, off.AvailableRewards, on.AvailableRewards)

	baseTotals := make([]uint64, len(off.PoolRewards))
	for i, pr := range off.PoolRewards {
		baseTotals[i] = pr.PoolReward
	}
	expected := ApportionFullPot(baseTotals, off.AvailableRewards)

	var onTotal, offTotal uint64
	for i := range on.PoolRewards {
		require.Equal(t, expected[i], on.PoolRewards[i].PoolReward,
			"pool %d scaled total", i)
		require.GreaterOrEqual(t, on.PoolRewards[i].PoolReward, baseTotals[i],
			"full pot must never reduce a pool reward")
		onTotal += on.PoolRewards[i].PoolReward
		offTotal += off.PoolRewards[i].PoolReward
	}
	require.Equal(t, on.AvailableRewards, onTotal,
		"gate on: pool totals sum to the entire pot")
	require.Less(t, offTotal, off.AvailableRewards,
		"gate off: a pot-scaling residual remains")
}

// TestCalculateFullPotResidualIsOnlySplitRounding checks that the only reserves
// inflow left under full pot is the per-pool leader/member split rounding, far
// below the disabled path's pot-scaling residual.
func TestCalculateFullPotResidualIsOnlySplitRounding(t *testing.T) {
	t.Parallel()
	off := fullPotCalc(t, false)
	on := fullPotCalc(t, true)
	accounted := on.EffectiveRewards + on.Unspendable
	require.Equal(t, on.AvailableRewards-accounted, on.Undistributed)
	require.Less(t, on.Undistributed, off.Undistributed)
	require.Less(t, on.UpdatedPots.Reserves, off.UpdatedPots.Reserves)
}

// TestCalculateFullPotNoBaseRewardFallsBackToReserves: with no pool earning a
// base reward (pledge exceeds owner stake => disqualified, W==0), the gate-on
// result is identical to the disabled path — the whole pot returns to reserves.
func TestCalculateFullPotNoBaseRewardFallsBackToReserves(t *testing.T) {
	t.Parallel()
	owner := testCredential(0, 0x11)
	snap := Snapshot{
		TotalActiveStake: 600,
		Pools: []Pool{
			{
				ID:             testPoolID(0x01),
				RewardAccount:  testCredential(0, 0x13),
				Margin:         big.NewRat(1, 10),
				Pledge:         200, // exceeds OwnerStake => disqualified
				Cost:           1_000,
				DelegatedStake: 600,
				OwnerStake:     100,
				BlocksProduced: 10,
				TotalBlocks:    10,
				Owners:         map[Credential]struct{}{owner: {}},
				Delegators: []Delegator{
					{
						Credential: owner,
						Stake:      100,
						Registered: true,
						Eligible:   true,
					},
				},
			},
		},
	}
	run := func(enabled bool) *Result {
		params := testParams()
		params.FullPotRewardsEnabled = enabled
		r, err := Calculate(Pots{Reserves: 100_000_000}, snap, params)
		require.NoError(t, err)
		return r
	}
	on := run(true)
	off := run(false)
	require.Empty(t, on.AccountRewards)
	require.Equal(t, on.AvailableRewards, on.Undistributed)
	require.Equal(t, off.Undistributed, on.Undistributed)
	require.Equal(t, off.UpdatedPots, on.UpdatedPots)
}

// TestCalculateFullPotExcludesZeroBlockPool pins the CIP-0163 interaction with
// mkPoolRewardInfo's Left exclusion: a pool that made no blocks contributes a
// zero base reward B_i, so the largest-remainder apportionment gives it neither
// a floor share (0*R/W == 0) nor a leftover lovelace (its remainder is 0, and
// the D leftovers only ever reach pools with a nonzero remainder, since
// D == sum(rem)/W < the count of such pools). Decentralization is 4/5, where
// apparentPerformance returns 1 regardless of blocksProduced, so without the
// zero-block guard the idle pool would be apportioned a share of the pot.
func TestCalculateFullPotExcludesZeroBlockPool(t *testing.T) {
	t.Parallel()

	snap := fullPotTwoPoolSnapshot()
	idle := &snap.Pools[1]
	idle.BlocksProduced = 0
	forging := snap.Pools[0]

	params := testParams()
	params.FullPotRewardsEnabled = true
	params.Decentralization = big.NewRat(4, 5)
	result, err := Calculate(Pots{Reserves: 100_000_000}, snap, params)
	require.NoError(t, err)

	require.Equal(t, idle.ID, result.PoolRewards[1].PoolID)
	require.Zero(t, result.PoolRewards[1].PoolReward, "idle pool total")
	require.Zero(t, result.PoolRewards[1].LeaderReward, "idle leader reward")
	for _, reward := range result.AccountRewards {
		require.NotEqual(t, idle.ID, reward.PoolID,
			"an idle pool pays neither its operator nor its members")
	}

	// The forging pool is the only nonzero base reward, so the Hamilton
	// apportionment hands it the entire pot rather than leaving the idle
	// pool's would-be share undistributed.
	require.Equal(t, forging.ID, result.PoolRewards[0].PoolID)
	require.Equal(
		t,
		result.AvailableRewards,
		result.PoolRewards[0].PoolReward,
		"forging pool takes the whole pot",
	)
}

// TestCalculateFullPotComposesWithMinPoolMargin verifies that when BOTH CIP-0163
// full-pot distribution and the CIP-23 minimum pool margin are enabled, each
// pool's full-pot-scaled leader reward is computed with the CIP-23 effective
// (floored) margin, not the pool's unfloored registered margin. This guards the
// composition of the two independent reward features (a below-floor pool must
// have its scaled leader split shifted toward the operator by the floor).
func TestCalculateFullPotComposesWithMinPoolMargin(t *testing.T) {
	t.Parallel()
	snap := fullPotTwoPoolSnapshot() // pools register margin 1/10, IDs 0x01 < 0x02
	params := testParams()
	params.FullPotRewardsEnabled = true
	params.MinPoolMargin = big.NewRat(
		1,
		5,
	) // 20% floor, above the pools' 10% margin

	result, err := Calculate(Pots{Reserves: 100_000_000}, snap, params)
	require.NoError(t, err)
	require.Len(t, result.PoolRewards, len(snap.Pools))

	// The two owners hold 100/600 and 50/400 of their pools. A leader gets
	// cost plus the variable reward times margin + (1 - margin) * owner share.
	// At the 20% floor that gives 1/3 and 3/10. At 10% it gives 1/4 and 17/80.
	factors := []struct {
		floorNumerator, floorDivisor           uint64
		registeredNumerator, registeredDivisor uint64
	}{
		{1, 3, 1, 4},
		{3, 10, 17, 80},
	}
	for i, pr := range result.PoolRewards {
		pool := snap.Pools[i]
		variable := pr.PoolReward - pool.Cost
		factor := factors[i]
		floored := pool.Cost + variable*factor.floorNumerator/factor.floorDivisor
		unfloored := pool.Cost + variable*factor.registeredNumerator/factor.registeredDivisor
		require.Equal(t, floored, pr.LeaderReward,
			"pool %d scaled leader must use the CIP-23 effective margin", i)
		require.Greater(t, pr.LeaderReward, unfloored,
			"pool %d floor must raise the leader share above the registered margin", i)
	}
}
