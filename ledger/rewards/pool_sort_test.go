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

package rewards

import (
	"math/rand"
	"sort"
	"testing"
)

func TestSortPoolsByIDMatchesHexOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	pools := make([]Pool, 256)
	for i := range pools {
		if _, err := rng.Read(pools[i].ID[:]); err != nil {
			t.Fatal(err)
		}
	}
	pools[0].ID = PoolID{}
	for i := range pools[1].ID {
		pools[1].ID[i] = 0xff
	}
	pools[2].ID[0] = 0x0f
	pools[3].ID[0] = 0x10

	want := append([]Pool(nil), pools...)
	sort.Slice(want, func(i, j int) bool {
		return want[i].ID.String() < want[j].ID.String()
	})
	got := append([]Pool(nil), pools...)
	sortPoolsByID(got)
	for i := range want {
		if got[i].ID != want[i].ID {
			t.Fatalf("pool %d: got %s, want %s", i, got[i].ID, want[i].ID)
		}
	}
}

func BenchmarkSortRewardPools(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	pools := make([]Pool, 1000)
	for i := range pools {
		if _, err := rng.Read(pools[i].ID[:]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ordered := append([]Pool(nil), pools...)
		sortPoolsByID(ordered)
	}
}
