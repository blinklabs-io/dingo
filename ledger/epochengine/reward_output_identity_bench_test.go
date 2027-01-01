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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/rewards"
)

var rewardOutputsCompleteBenchSink bool
var rewardOutputsCompleteBenchErrSink error

func TestPrecomputedRewardOutputsCompleteOrderedStorage(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	poolKey := make([]byte, rewards.CredentialHashSize)
	poolKey[len(poolKey)-1] = 1
	poolOutputs := []*models.RewardPoolOutput{{
		PoolKeyHash: poolKey, TotalReward: 128, MemberRewardTotal: 128,
	}}
	accountOutputs := make([]*models.RewardAccountOutput, 128)
	for i := range accountOutputs {
		key := make([]byte, rewards.CredentialHashSize)
		binary.BigEndian.PutUint64(key[20:], uint64(i+1))
		accountOutputs[i] = &models.RewardAccountOutput{
			StakingKey: key, PoolKeyHash: poolKey,
			RewardType: string(rewards.RewardTypeMember), Amount: 1,
		}
	}
	allocs := testing.AllocsPerRun(10, func() {
		complete, err := PrecomputedRewardOutputsComplete(poolOutputs, accountOutputs, false)
		if err != nil || !complete {
			panic("ordered reward outputs rejected")
		}
	})
	if allocs != 0 {
		t.Fatalf("ordered reward outputs allocated %.0f times, want none", allocs)
	}
	accountOutputs[1], accountOutputs[2] = accountOutputs[2], accountOutputs[1]
	if complete, err := PrecomputedRewardOutputsComplete(poolOutputs, accountOutputs, false); err != nil || !complete {
		t.Fatalf("out-of-order reward outputs rejected: complete=%t, err=%v", complete, err)
	}
	accountOutputs[len(accountOutputs)-1] = accountOutputs[0]
	if complete, err := PrecomputedRewardOutputsComplete(poolOutputs, accountOutputs, false); err != nil || complete {
		t.Fatalf("non-adjacent duplicate accepted: complete=%t, err=%v", complete, err)
	}
}

func BenchmarkPrecomputedRewardOutputsComplete(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("outputs=%d", size), func(b *testing.B) {
			poolKey := make([]byte, rewards.CredentialHashSize)
			poolKey[len(poolKey)-1] = 1
			poolOutputs := []*models.RewardPoolOutput{{
				PoolKeyHash:       poolKey,
				TotalReward:       types.Uint64(size),
				MemberRewardTotal: types.Uint64(size),
			}}
			accountOutputs := make([]*models.RewardAccountOutput, size)
			for i := range accountOutputs {
				stakeKey := make([]byte, rewards.CredentialHashSize)
				binary.BigEndian.PutUint64(stakeKey[20:], uint64(i+1))
				accountOutputs[i] = &models.RewardAccountOutput{
					StakingKey:  stakeKey,
					PoolKeyHash: poolKey,
					RewardType:  string(rewards.RewardTypeMember),
					Amount:      1,
				}
			}
			complete, err := PrecomputedRewardOutputsComplete(
				poolOutputs, accountOutputs, false,
			)
			if err != nil || !complete {
				b.Fatalf("incomplete reward outputs: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				rewardOutputsCompleteBenchSink,
					rewardOutputsCompleteBenchErrSink =
					PrecomputedRewardOutputsComplete(
						poolOutputs, accountOutputs, false,
					)
			}
		})
	}
}
