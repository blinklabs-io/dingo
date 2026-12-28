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

package nodeadapter

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestOgmiosRewardsProvenanceKeepsThePoolsThatMadeBlocks(t *testing.T) {
	t.Parallel()
	producer := rewards.PoolID{1}
	idle := rewards.PoolID{2}
	member := rewards.Credential{Tag: 1, Hash: [28]byte{3}}
	gone := rewards.Credential{Tag: 0, Hash: [28]byte{4}}
	state, backend := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"provenance": &epochengine.RewardProvenance{
			Pots: rewards.Pots{Reserves: 9, Fees: 7},
			Snapshot: rewards.Snapshot{
				TotalActiveStake: 0,
				Pools: []rewards.Pool{
					{
						ID: producer, DelegatedStake: 600, BlocksProduced: 3,
						Delegators: []rewards.Delegator{
							{Credential: member, Stake: 600},
							{Credential: gone, Stake: 0},
						},
					},
					{ID: idle, DelegatedStake: 400},
				},
			},
			Result: &rewards.Result{
				TotalCirculation: 1_200,
				Incentives:       5,
				TreasuryTax:      2,
				TotalRewardPot:   12,
				Efficiency:       big.NewRat(1, 1),
				PoolRewards: []rewards.PoolReward{
					{PoolID: idle},
					{PoolID: producer, PoolReward: 8, LeaderReward: 3},
				},
			},
		},
	})
	got, err := state.RewardsProvenance(t.Context())
	require.NoError(t, err)
	require.Equal(t, ogmios.RewardsProvenance{
		TotalStake:   1_200,
		ActiveStake:  1,
		Fees:         7,
		Incentives:   5,
		TreasuryTax:  2,
		TotalRewards: 12,
		Efficiency:   big.NewRat(1, 1),
		StakePools: []ogmios.PoolRewardsProvenance{{
			ID:            lcommon.NewBlake2b224(producer[:]),
			RelativeStake: big.NewRat(1, 2),
			BlocksMade:    3,
			TotalRewards:  8,
			LeaderReward:  3,
			Delegators: []ogmios.Delegator{{
				Credential: ogmios.StakeCredential{Script: true, Hash: member.Hash},
				Stake:      600,
			}},
		}},
	}, got)
	asked := backend.view(0).asked
	query, ok := asked[len(asked)-1].(*ledger.RewardsProvenanceQuery)
	require.True(t, ok)
	require.Equal(t, uint64(45_000_000_000_000_000), query.MaxLovelaceSupply)
}

func TestOgmiosRewardsProvenanceIsUnavailableInByron(t *testing.T) {
	t.Parallel()
	state, _ := acquireTip(t, map[string]any{"era": eras.ByronEraDesc.Id})
	_, err := state.RewardsProvenance(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
}
