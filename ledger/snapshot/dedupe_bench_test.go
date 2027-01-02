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
	for i := range inputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key[24:], uint32((i*79)%len(inputs)))
		inputs[i] = StakeInput{StakingKey: key, PoolKeyHash: key}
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
}

func BenchmarkDedupeStakeInputs100000(b *testing.B) {
	inputs := make([]StakeInput, 100000)
	for i := range inputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key[24:], uint32((i*7919)%len(inputs)))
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
