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

var rewardInputFingerprintBenchSink string

func TestRewardPrecomputeInputFingerprintBytesAndAllocations(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	round := benchmarkRewardInputFingerprintRound(5)
	round.PoolInputs[0].Margin = nil
	largeNum := new(big.Int).Lsh(big.NewInt(1), 80)
	largeDenom := new(big.Int).Add(largeNum, big.NewInt(1))
	round.PoolInputs[1].Margin = &types.Rat{Rat: new(big.Rat).SetFrac(largeNum, largeDenom)}
	round.PoolInputs[2].Margin = &types.Rat{Rat: big.NewRat(-3, 2)}
	// Integral margins take the IsInt path: no denominator is written.
	round.PoolInputs[3].Margin = &types.Rat{Rat: big.NewRat(0, 1)}
	round.PoolInputs[4].Margin = &types.Rat{Rat: big.NewRat(1, 1)}
	engine := &Engine{}
	const want = "2c83d17b6d0c6e214a42045f2b914e51993368574105acf1fb0aa864cf4d7d12"
	if got := engine.rewardPrecomputeInputFingerprint(round); got != want {
		t.Fatalf("fingerprint changed: got %s, want %s", got, want)
	}
	round = benchmarkRewardInputFingerprintRound(128)
	allocs := testing.AllocsPerRun(10, func() {
		rewardInputFingerprintBenchSink = engine.rewardPrecomputeInputFingerprint(round)
	})
	if allocs > 100 {
		t.Fatalf("fingerprint allocated %.0f times, want at most 100", allocs)
	}
}

func benchmarkRewardInputFingerprintRound(count int) *StakeRewardPrecomputeRound {
	round := &StakeRewardPrecomputeRound{
		Pots:           &models.RewardAdaPots{Epoch: 10, Treasury: 1000, Reserves: 2000},
		RewardSnapshot: &models.RewardSnapshot{Epoch: 10, SnapshotType: "mark", TotalPoolCount: uint64(count)},
		PoolInputs:     make([]*models.RewardPoolInput, count),
		BlockCounts:    make(map[string]uint64, count),
	}
	margin := &types.Rat{Rat: big.NewRat(1, 2)}
	for i := range round.PoolInputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key[20:], uint64(i))
		round.PoolInputs[i] = &models.RewardPoolInput{
			PoolKeyHash: key, RewardAccount: key, Margin: margin,
			Epoch: 10, DelegatorCount: 100, Pledge: types.Uint64(i + 1),
		}
		round.BlockCounts[string(key)] = uint64(i % 10)
	}
	return round
}

func BenchmarkRewardPrecomputeInputFingerprint3000(b *testing.B) {
	round := benchmarkRewardInputFingerprintRound(3000)
	engine := &Engine{}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rewardInputFingerprintBenchSink = engine.rewardPrecomputeInputFingerprint(round)
	}
}
