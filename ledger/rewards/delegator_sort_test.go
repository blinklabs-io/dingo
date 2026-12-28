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

func randomDelegators(n int) []Delegator {
	rng := rand.New(rand.NewSource(7))
	delegators := make([]Delegator, n)
	for i := range delegators {
		d := &delegators[i]
		d.Credential.Tag = uint8(rng.Intn(2))
		// A small hash alphabet forces shared prefixes and equal keys.
		for j := range d.Credential.Hash {
			d.Credential.Hash[j] = byte(rng.Intn(3))
		}
		d.Stake = uint64(i)
	}
	return delegators
}

func TestSortDelegatorsByCredentialMatchesKeyOrder(t *testing.T) {
	t.Parallel()
	delegators := randomDelegators(512)
	// Same algorithm as the production sort, so ties land identically.
	want := append([]Delegator(nil), delegators...)
	sort.Slice(want, func(i, j int) bool {
		return want[i].Credential.Key() < want[j].Credential.Key()
	})
	got := append([]Delegator(nil), delegators...)
	sortDelegatorsByCredential(got)
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delegator %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestCompareCredentialsMatchesKeyOrder(t *testing.T) {
	t.Parallel()
	delegators := randomDelegators(128)
	for _, a := range delegators {
		for _, b := range delegators {
			ka, kb := a.Credential.Key(), b.Credential.Key()
			want := 0
			if ka < kb {
				want = -1
			} else if ka > kb {
				want = 1
			}
			if got := compareCredentials(a.Credential, b.Credential); got != want {
				t.Fatalf("compare %q %q: got %d, want %d", ka, kb, got, want)
			}
		}
	}
}

func TestSortDelegatorsByCredentialAllocationsDoNotGrowWithComparisons(
	t *testing.T,
) {
	// Not t.Parallel: testing.AllocsPerRun measures process-wide allocation.
	delegators := randomDelegators(256)
	scratch := make([]Delegator, len(delegators))
	allocs := testing.AllocsPerRun(20, func() {
		copy(scratch, delegators)
		sortDelegatorsByCredential(scratch)
	})
	// sort.Slice itself allocates a few times; per-comparison Key strings
	// would add thousands.
	if allocs > 4 {
		t.Fatalf("sort allocated %v times for %d delegators", allocs, len(delegators))
	}
}

func BenchmarkSortDelegatorsByCredential(b *testing.B) {
	delegators := randomDelegators(1000)
	scratch := make([]Delegator, len(delegators))
	b.ReportAllocs()
	for b.Loop() {
		copy(scratch, delegators)
		sortDelegatorsByCredential(scratch)
	}
}
