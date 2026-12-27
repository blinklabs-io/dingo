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
	"context"
	"fmt"
	"math/big"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ogmiosMaxLovelaceSupply is the maximum supply Ogmios computes rewards
// provenance with on every network, whatever the genesis says.
const ogmiosMaxLovelaceSupply = 45_000_000_000_000_000

func (s *ogmiosLedgerState) RewardsProvenance(
	ctx context.Context,
) (ogmios.RewardsProvenance, error) {
	var ret ogmios.RewardsProvenance
	if _, err := s.shelleyEra(ctx); err != nil {
		return ret, err
	}
	result, err := s.query(ctx, &ledger.RewardsProvenanceQuery{
		MaxLovelaceSupply: ogmiosMaxLovelaceSupply,
	})
	if err != nil {
		return ret, err
	}
	provenance, ok := result.(*epochengine.RewardProvenance)
	if !ok || provenance == nil || provenance.Result == nil {
		return ret, fmt.Errorf("rewards provenance query answered %T", result)
	}
	calc := provenance.Result
	ret = ogmios.RewardsProvenance{
		TotalStake: calc.TotalCirculation,
		// The ledger keeps the snapshot's active stake non-zero, so an empty
		// snapshot reports one lovelace.
		ActiveStake:  max(provenance.Snapshot.TotalActiveStake, 1),
		Fees:         provenance.Pots.Fees,
		Incentives:   calc.Incentives,
		TreasuryTax:  calc.TreasuryTax,
		TotalRewards: calc.TotalRewardPot,
		Efficiency:   calc.Efficiency,
	}
	earned := make(map[rewards.PoolID]rewards.PoolReward, len(calc.PoolRewards))
	for _, reward := range calc.PoolRewards {
		earned[reward.PoolID] = reward
	}
	for _, pool := range provenance.Snapshot.Pools {
		// The ledger computes no reward information for a pool that made no
		// blocks, so Ogmios leaves it out.
		if pool.BlocksProduced == 0 {
			continue
		}
		entry := ogmios.PoolRewardsProvenance{
			ID:           lcommon.NewBlake2b224(pool.ID[:]),
			BlocksMade:   pool.BlocksProduced,
			TotalRewards: earned[pool.ID].PoolReward,
			LeaderReward: earned[pool.ID].LeaderReward,
		}
		if calc.TotalCirculation > 0 {
			entry.RelativeStake = new(big.Rat).SetFrac(
				new(big.Int).SetUint64(pool.DelegatedStake),
				new(big.Int).SetUint64(calc.TotalCirculation),
			)
		}
		for _, delegator := range pool.Delegators {
			// The ledger's active stake holds no zero entries.
			if delegator.Stake == 0 {
				continue
			}
			var hash [28]byte
			copy(hash[:], delegator.Credential.Hash[:])
			entry.Delegators = append(entry.Delegators, ogmios.Delegator{
				Credential: ogmios.StakeCredential{
					Script: delegator.Credential.Tag ==
						lcommon.CredentialTypeScriptHash,
					Hash: hash,
				},
				Stake: delegator.Stake,
			})
		}
		ret.StakePools = append(ret.StakePools, entry)
	}
	return ret, nil
}
