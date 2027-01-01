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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/rewards"
)

var rewardPoolOutputBenchSink []*models.RewardPoolOutput

func TestRewardPoolOutputsAllocationBound(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	input := make([]rewards.PoolReward, 256)
	for i := range input {
		binary.BigEndian.PutUint64(input[i].PoolID[20:], uint64(i))
	}
	allocs := testing.AllocsPerRun(10, func() {
		rewardPoolOutputBenchSink = rewardPoolOutputs(4, 100, 200, input)
	})
	if allocs > 3 {
		t.Fatalf("pool outputs allocated %.0f times, want at most 3", allocs)
	}
	for i, output := range rewardPoolOutputBenchSink {
		if got := binary.BigEndian.Uint64(output.PoolKeyHash[20:]); got != uint64(i) {
			t.Fatalf("pool %d hash decoded as %d", i, got)
		}
		if cap(output.PoolKeyHash) != rewards.CredentialHashSize {
			t.Fatalf("pool %d hash capacity is %d", i, cap(output.PoolKeyHash))
		}
	}
}

func BenchmarkRewardPoolOutputs3000(b *testing.B) {
	input := make([]rewards.PoolReward, 3000)
	for i := range input {
		binary.BigEndian.PutUint64(input[i].PoolID[20:], uint64(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rewardPoolOutputBenchSink = rewardPoolOutputs(4, 100, 200, input)
	}
}

func BenchmarkRewardPoolOutputsChunk(b *testing.B) {
	input := make([]rewards.PoolReward, 1000)
	for i := range input {
		binary.BigEndian.PutUint64(input[i].PoolID[20:], uint64(i))
	}
	b.Run("per_pool", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var outputs []*models.RewardPoolOutput
			for i := range input {
				outputs = append(outputs, rewardPoolOutputs(4, 100, 200, input[i:i+1])...)
			}
			rewardPoolOutputBenchSink = outputs
		}
	})
	b.Run("buffer", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buffer := newRewardPoolOutputBuffer(len(input))
			for i, reward := range input {
				buffer.set(i, 4, 100, 200, reward)
			}
			rewardPoolOutputBenchSink = buffer.outputs
		}
	})
}
