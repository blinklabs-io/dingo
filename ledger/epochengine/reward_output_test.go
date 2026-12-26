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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/stretchr/testify/require"
)

var rewardOutputTestSink []*models.RewardAccountOutput

// Not t.Parallel: testing.AllocsPerRun measures process-wide allocations.
func TestRewardAccountOutputsBatchStorage(t *testing.T) {
	input := []rewards.AccountReward{
		{
			Credential: rewards.Credential{Hash: [28]byte{1}},
			PoolID:     rewards.PoolID{3},
			Type:       rewards.RewardTypeMember,
			Amount:     10,
			Spendable:  true,
		},
		{
			Credential: rewards.Credential{Hash: [28]byte{2}, Tag: 1},
			PoolID:     rewards.PoolID{4},
			Type:       rewards.RewardTypeLeader,
			Amount:     20,
		},
	}
	got := rewardAccountOutputs(5, 100, 200, input)
	require.Len(t, got, 2)
	for i, output := range got {
		require.Equal(t, input[i].Credential.Hash[:], output.StakingKey)
		require.Equal(t, input[i].PoolID[:], output.PoolKeyHash)
		require.Equal(t, input[i].Credential.Tag, output.CredentialTag)
		require.Equal(t, string(input[i].Type), output.RewardType)
		require.Equal(t, uint64(input[i].Amount), uint64(output.Amount))
		require.Equal(t, input[i].Spendable, output.Spendable)
		require.Equal(t, uint64(5), output.Epoch)
		require.Equal(t, uint64(100), output.CapturedSlot)
		require.Equal(t, uint64(200), output.BoundarySlot)
		require.Len(t, output.StakingKey, rewards.CredentialHashSize)
		require.Equal(t, len(output.StakingKey), cap(output.StakingKey))
		require.Len(t, output.PoolKeyHash, rewards.CredentialHashSize)
		require.Equal(t, len(output.PoolKeyHash), cap(output.PoolKeyHash))
	}
	got[0].ID = 42
	require.Zero(t, got[1].ID)
	got[0].StakingKey[0] = 9
	got[0].PoolKeyHash[0] = 9
	require.Equal(t, byte(1), input[0].Credential.Hash[0])
	require.Equal(t, byte(3), input[0].PoolID[0])
	require.Equal(t, byte(2), got[1].StakingKey[0])
	require.Equal(t, byte(4), got[1].PoolKeyHash[0])

	allocs := testing.AllocsPerRun(20, func() {
		rewardOutputTestSink = rewardAccountOutputs(5, 100, 200, input)
	})
	require.LessOrEqual(t, allocs, float64(5))
}
