// Copyright 2027 Blink Labs Software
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

package snapshot

import (
	"encoding/binary"
	"testing"
)

var dedupeBenchmarkSink []StakeInput

// Not t.Parallel: AllocsPerRun measures process-wide allocation counters.
func TestDedupeStakeInputsAllocationBound(t *testing.T) {
	inputs := make([]StakeInput, 100)
	wantStake := make(map[uint32]uint64, 80)
	for i := range inputs {
		key := make([]byte, 28)
		keyID := uint32((i * 79) % 80)
		binary.BigEndian.PutUint32(key[24:], keyID)
		inputs[i] = StakeInput{
			StakingKey: key, PoolKeyHash: key, Stake: uint64(i + 1),
		}
		wantStake[keyID] = uint64(i + 1)
	}
	allocs := testing.AllocsPerRun(10, func() {
		dedupeBenchmarkSink = dedupeStakeInputs(inputs)
	})
	if allocs > 5 {
		t.Fatalf(
			"deduplication allocated %.0f times for %d rows",
			allocs,
			len(inputs),
		)
	}
	if len(dedupeBenchmarkSink) != len(wantStake) {
		t.Fatalf("got %d unique credentials, want %d", len(dedupeBenchmarkSink), len(wantStake))
	}
	for _, input := range dedupeBenchmarkSink {
		keyID := binary.BigEndian.Uint32(input.StakingKey[24:])
		if input.Stake != wantStake[keyID] {
			t.Fatalf("credential %d: got stake %d, want %d", keyID, input.Stake, wantStake[keyID])
		}
	}
}

func BenchmarkDedupeStakeInputs100000(b *testing.B) {
	inputs := make([]StakeInput, 100000)
	for i := range inputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key[24:], uint32((i*7919)%80000))
		inputs[i] = StakeInput{
			StakingKey:  key,
			PoolKeyHash: key,
			Stake:       uint64(i + 1),
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dedupeBenchmarkSink = dedupeStakeInputs(inputs)
	}
}
