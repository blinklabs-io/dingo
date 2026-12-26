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

package ledger

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// Not t.Parallel: AllocsPerRun measures process-wide allocations.
func TestRewardOutputStagingBoundsKeyAllocations(t *testing.T) {
	const count = 1000
	ls, _, release := newRewardBenchmarkLedger(t, 100_000_000)
	defer release()
	outputs := make([]*models.RewardAccountOutput, count)
	for i := range outputs {
		key := bytes.Repeat([]byte{byte(i)}, 28)
		outputs[i] = &models.RewardAccountOutput{
			Epoch: 4, StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{7}, 28),
			RewardType: "member", Spendable: true, CapturedSlot: 200,
		}
	}
	ldb := ls.ledgerDB()
	allocs := testing.AllocsPerRun(5, func() {
		txn := ldb.Begin(context.Background(), true)
		if err := ldb.SaveRewardAccountOutputs(outputs, txn); err != nil {
			panic(err)
		}
		txn.Release()
	})
	require.Less(t, allocs, 2000.0, "staging must not clone four key buffers per output")

	txn := ldb.Begin(t.Context(), true)
	defer txn.Release()
	require.NoError(t, ldb.SaveRewardAccountOutputs(outputs[:1], txn))
	batch := ls.utxoSetBatches[txn]
	require.Len(t, batch.rewardDerived, 1)
	require.Len(t, batch.rewardOutputs, 1)
	derived := batch.rewardDerived[0].Accounts[0]
	eligible := &batch.rewardOutputs[0].Output
	wantKey := bytes.Clone(outputs[0].StakingKey)
	wantPool := bytes.Clone(outputs[0].PoolKeyHash)
	outputs[0].StakingKey[0] ^= 0xff
	outputs[0].PoolKeyHash[0] ^= 0xff
	require.Equal(t, wantKey, derived.StakingKey)
	require.Equal(t, wantKey, eligible.StakingKey)
	require.Equal(t, wantPool, derived.PoolKeyHash)
	require.Equal(t, wantPool, eligible.PoolKeyHash)
	derived.StakingKey[0] ^= 0xff
	derived.PoolKeyHash[0] ^= 0xff
	require.Equal(t, wantKey, eligible.StakingKey)
	require.Equal(t, wantPool, eligible.PoolKeyHash)
}
