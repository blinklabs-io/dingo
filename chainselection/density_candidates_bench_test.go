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

package chainselection

import (
	"strconv"
	"testing"
	"time"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

var benchmarkDensityCandidates []densityCandidate

func BenchmarkDensityCandidatesSort(b *testing.B) {
	for _, count := range []int{0, 1, 10, 50, 200} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs := NewChainSelector(ChainSelectorConfig{
				StaleTipThreshold: time.Hour,
			})
			point := []ocommon.Point{{Slot: 1, Hash: []byte{1}}}
			for i := range count {
				id := newTestConnectionId(i + 100)
				cs.peerTips[id] = &PeerChainTip{
					ConnectionId:   id,
					LastUpdated:    time.Now(),
					observedPoints: point,
				}
			}
			if got := len(cs.densityCandidatesLocked()); got != count {
				b.Fatalf("candidate count: got %d, want %d", got, count)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cs.mutex.RLock()
				benchmarkDensityCandidates = cs.densityCandidatesLocked()
				cs.mutex.RUnlock()
			}
		})
	}
}

// Not t.Parallel: testing.AllocsPerRun measures process-wide allocation.
func TestDensityCandidatesSortAllocations(t *testing.T) {
	cs := NewChainSelector(ChainSelectorConfig{StaleTipThreshold: time.Hour})
	point := []ocommon.Point{{Slot: 1, Hash: []byte{1}}}
	for i := range 50 {
		id := newTestConnectionId(i + 100)
		cs.peerTips[id] = &PeerChainTip{
			ConnectionId:   id,
			LastUpdated:    time.Now(),
			observedPoints: point,
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		cs.mutex.RLock()
		candidates := cs.densityCandidatesLocked()
		cs.mutex.RUnlock()
		if len(candidates) != 50 {
			t.Fatal("candidate count changed")
		}
	})
	if allocs > 600 {
		t.Fatalf("density sorting allocated %.0f objects for 50 peers", allocs)
	}
	candidates := cs.densityCandidatesLocked()
	for i := 1; i < len(candidates); i++ {
		if candidates[i-1].connId.String() > candidates[i].connId.String() {
			t.Fatalf("density candidates out of order at index %d", i)
		}
	}
}
