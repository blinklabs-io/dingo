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

package ogmios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// RewardsProvenance is the reward calculation carried out during the state's
// epoch, which the next epoch boundary applies.
type RewardsProvenance struct {
	// TotalStake is the circulation: the maximum supply less the reserves.
	TotalStake uint64
	// ActiveStake is the stake delegated in the snapshot the rewards are
	// calculated from.
	ActiveStake uint64
	// Fees are the fees the calculation distributes.
	Fees uint64
	// Incentives are what the calculation takes from the reserves.
	Incentives uint64
	// TreasuryTax is the treasury's cut of the reward pot.
	TreasuryTax uint64
	// TotalRewards is the reward pot: the incentives plus the fees.
	TotalRewards uint64
	// Efficiency is the blocks made over the blocks expected.
	Efficiency *big.Rat
	// StakePools are the pools that made blocks, in any order.
	StakePools []PoolRewardsProvenance
}

// PoolRewardsProvenance is one pool's part in a reward calculation.
type PoolRewardsProvenance struct {
	ID lcommon.Blake2b224
	// RelativeStake is the pool's stake over the total stake.
	RelativeStake *big.Rat
	BlocksMade    uint64
	// TotalRewards is what the pool earned before the leader takes its cut.
	TotalRewards uint64
	LeaderReward uint64
	// Delegators are the credentials delegating to the pool, in any order.
	Delegators []Delegator
}

// Delegator is a credential's stake in a reward calculation's snapshot.
type Delegator struct {
	Credential StakeCredential
	Stake      uint64
}

func (l *ledgerState) rewardsProvenance(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "rewardsProvenance"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		provenance, err := state.RewardsProvenance(ctx)
		if err != nil {
			return nil, err
		}
		return encodeRewardsProvenance(provenance), nil
	})
}

func encodeRewardsProvenance(p RewardsProvenance) map[string]any {
	pools := make(map[string]any, len(p.StakePools))
	for _, pool := range p.StakePools {
		delegators := slices.Clone(pool.Delegators)
		slices.SortFunc(delegators, func(a, b Delegator) int {
			return compareStakeCredential(a.Credential, b.Credential)
		})
		encoded := make([]map[string]any, 0, len(delegators))
		for _, delegator := range delegators {
			from := "verificationKey"
			if delegator.Credential.Script {
				from = "script"
			}
			encoded = append(encoded, map[string]any{
				"credential": hex.EncodeToString(delegator.Credential.Hash[:]),
				"from":       from,
				"stake":      lovelaceJSON(delegator.Stake),
			})
		}
		pools[lcommon.PoolId(pool.ID).String()] = map[string]any{
			"relativeStake": NewRatio(pool.RelativeStake),
			"blocksMade":    pool.BlocksMade,
			"totalRewards":  lovelaceJSON(pool.TotalRewards),
			"leaderReward":  lovelaceJSON(pool.LeaderReward),
			"delegators":    encoded,
		}
	}
	return map[string]any{
		"totalStake":   lovelaceJSON(p.TotalStake),
		"activeStake":  lovelaceJSON(p.ActiveStake),
		"fees":         lovelaceJSON(p.Fees),
		"incentives":   lovelaceJSON(p.Incentives),
		"treasuryTax":  lovelaceJSON(p.TreasuryTax),
		"totalRewards": lovelaceJSON(p.TotalRewards),
		"efficiency":   NewRatio(p.Efficiency),
		"stakePools":   pools,
	}
}
