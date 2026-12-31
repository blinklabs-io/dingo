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
