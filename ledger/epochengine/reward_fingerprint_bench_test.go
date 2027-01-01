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
)

var rewardFingerprintBenchSink string

func TestRewardPoolOutputFingerprintBytesAndAllocations(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	largeNum := new(big.Int).Lsh(big.NewInt(1), 80)
	largeDenom := new(big.Int).Add(largeNum, big.NewInt(1))
	outputs := []*models.RewardPoolOutput{
		{PoolKeyHash: []byte{0, 0xff}, Epoch: 3, TotalReward: 9, ApparentPerformance: &types.Rat{Rat: big.NewRat(-3, 2)}},
		{PoolKeyHash: []byte{1}, Epoch: 2, LeaderReward: 1, ApparentPerformance: &types.Rat{Rat: big.NewRat(3, 1)}},
		{PoolKeyHash: []byte{2}, Epoch: 1},
		{PoolKeyHash: []byte{3}, ApparentPerformance: &types.Rat{Rat: new(big.Rat).SetFrac(largeNum, largeDenom)}},
	}
	const want = "b83cd1126399ad8dd6a7373dcc9cb0a620eb458ee55a634f0423ba04b4dcf484"
	if got := RewardPoolOutputFingerprint(outputs); got != want {
		t.Fatalf("fingerprint changed: got %s, want %s", got, want)
	}
	ratio := &types.Rat{Rat: big.NewRat(1, 2)}
	outputs = make([]*models.RewardPoolOutput, 128)
	for i := range outputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key[20:], uint64(i))
		outputs[i] = &models.RewardPoolOutput{
			PoolKeyHash: key, Epoch: 100,
			TotalReward: types.Uint64(i + 1), ApparentPerformance: ratio,
		}
	}
	allocs := testing.AllocsPerRun(10, func() {
		rewardFingerprintBenchSink = RewardPoolOutputFingerprint(outputs)
	})
	if allocs > 300 {
		t.Fatalf("fingerprint allocated %.0f times, want at most 300", allocs)
	}
}

func BenchmarkRewardPoolOutputFingerprint3000(b *testing.B) {
	outputs := make([]*models.RewardPoolOutput, 3000)
	ratio := &types.Rat{Rat: big.NewRat(1, 2)}
	for i := range outputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key[20:], uint64(len(outputs)-i))
		outputs[i] = &models.RewardPoolOutput{
			PoolKeyHash: key, Epoch: 100, OptimalReward: types.Uint64(i + 1),
			TotalReward: types.Uint64(i + 2), ApparentPerformance: ratio,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rewardFingerprintBenchSink = RewardPoolOutputFingerprint(outputs)
	}
}
