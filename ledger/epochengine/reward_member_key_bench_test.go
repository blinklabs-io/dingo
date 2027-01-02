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

package epochengine

import (
	"encoding/binary"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/rewards"
)

var rewardMemberStakeBenchSink uint64

func TestRewardMemberStakeKeysAllocationBound(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	poolKey := make([]byte, rewards.CredentialHashSize)
	poolKey[0] = 1
	stakeInputs := make([]*models.RewardStakeInput, 1000)
	for i := range stakeInputs {
		key := make([]byte, rewards.CredentialHashSize)
		binary.BigEndian.PutUint64(key[20:], uint64(i+1))
		stakeInputs[i] = &models.RewardStakeInput{
			PoolKeyHash: poolKey, StakingKey: key, Stake: 1,
		}
	}
	stakeInputs[998].Owner = true
	params := rewards.Parameters{
		ProtocolMajorVersion: 12, MinPoolMargin: big.NewRat(0, 1),
	}
	margin := big.NewRat(0, 1)
	amount, err := rewards.MemberRewardWithParameters(
		1_000_000, 0, margin, 1, 1000, params,
	)
	if err != nil {
		t.Fatal(err)
	}
	poolInputs := []*models.RewardPoolInput{{
		PoolKeyHash: poolKey, DelegatedStake: 1000,
		Margin: &types.Rat{Rat: margin},
	}}
	poolOutputs := []*models.RewardPoolOutput{{
		PoolKeyHash: poolKey, TotalReward: 1_000_000,
	}}
	accountOutputs := []*models.RewardAccountOutput{{
		PoolKeyHash: poolKey, StakingKey: stakeInputs[0].StakingKey,
		RewardType: string(rewards.RewardTypeMember), Amount: types.Uint64(amount),
	}}
	allocs := testing.AllocsPerRun(10, func() {
		if !PrecomputedRewardAccountAmountsMatchInputs(
			poolInputs, poolOutputs, stakeInputs, accountOutputs, params,
		) {
			panic("reward member amount rejected")
		}
	})
	if allocs > 20 {
		t.Fatalf("reward member map allocated %.0f times, want at most 20", allocs)
	}
	// The zero-padded 27-byte hash aliases poolKey, so it must be skipped
	// rather than overwrite the stake of the referenced member.
	stakeInputs[999].PoolKeyHash = poolKey[:27]
	stakeInputs[999].StakingKey = stakeInputs[0].StakingKey
	stakeInputs[999].Stake = 500
	if !PrecomputedRewardAccountAmountsMatchInputs(
		poolInputs, poolOutputs, stakeInputs, accountOutputs, params,
	) {
		t.Fatal("malformed pool hash stake changed the member amount")
	}
}

func BenchmarkRewardMemberStakeKeys(b *testing.B) {
	inputs := make([]*models.RewardStakeInput, 100_000)
	for i := range inputs {
		pool := make([]byte, rewards.CredentialHashSize)
		binary.BigEndian.PutUint64(pool[20:], uint64(i/1000))
		stake := make([]byte, rewards.CredentialHashSize)
		binary.BigEndian.PutUint64(stake[20:], uint64(i+1))
		inputs[i] = &models.RewardStakeInput{PoolKeyHash: pool, StakingKey: stake, Stake: 1}
	}
	b.Run("strings", func(b *testing.B) {
		type key struct{ pool, cred string }
		b.ReportAllocs()
		for b.Loop() {
			stakes := make(map[key]uint64, len(inputs))
			for _, input := range inputs {
				cred, _ := rewards.NewCredential(input.CredentialTag, input.StakingKey)
				stakes[key{string(input.PoolKeyHash), cred.Key()}] = uint64(input.Stake)
			}
			var total uint64
			for _, input := range inputs {
				cred, _ := rewards.NewCredential(input.CredentialTag, input.StakingKey)
				total += stakes[key{string(input.PoolKeyHash), cred.Key()}]
			}
			rewardMemberStakeBenchSink = total
		}
	})
	b.Run("fixed", func(b *testing.B) {
		type key struct {
			pool rewards.PoolID
			cred rewards.Credential
		}
		b.ReportAllocs()
		for b.Loop() {
			stakes := make(map[key]uint64, len(inputs))
			for _, input := range inputs {
				cred, _ := rewards.NewCredential(input.CredentialTag, input.StakingKey)
				var pool rewards.PoolID
				copy(pool[:], input.PoolKeyHash)
				stakes[key{pool, cred}] = uint64(input.Stake)
			}
			var total uint64
			for _, input := range inputs {
				cred, _ := rewards.NewCredential(input.CredentialTag, input.StakingKey)
				var pool rewards.PoolID
				copy(pool[:], input.PoolKeyHash)
				total += stakes[key{pool, cred}]
			}
			rewardMemberStakeBenchSink = total
		}
	})
}
