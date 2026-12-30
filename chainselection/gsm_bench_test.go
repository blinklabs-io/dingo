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

	ouroboros "github.com/blinklabs-io/gouroboros"
)

func gsmSnapshotPeerFixture(count int) *ChainSelector {
	peers := make([]ouroboros.ConnectionId, count)
	for i := range peers {
		peers[i] = newTestConnectionId(i + 1000)
	}
	return NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 5,
		ChainSyncConnections: func() []ouroboros.ConnectionId {
			return peers
		},
	})
}

func BenchmarkGSMSnapshotPeers(b *testing.B) {
	for _, count := range []int{1, 10, 50, 200} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs := gsmSnapshotPeerFixture(count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cs.mutex.RLock()
				snapshot := cs.gsmSnapshotLocked()
				cs.mutex.RUnlock()
				if len(snapshot.peers) != count {
					b.Fatal("snapshot peer count changed")
				}
			}
		})
	}
}

// Not t.Parallel: testing.AllocsPerRun measures process-wide allocation.
func TestGSMSnapshotPeerSortAllocations(t *testing.T) {
	cs := gsmSnapshotPeerFixture(50)
	allocs := testing.AllocsPerRun(100, func() {
		cs.mutex.RLock()
		snapshot := cs.gsmSnapshotLocked()
		cs.mutex.RUnlock()
		if len(snapshot.peers) != 50 {
			t.Fatal("snapshot peer count changed")
		}
	})
	if allocs > 600 {
		t.Fatalf("GSM snapshot allocated %.0f objects for 50 peers", allocs)
	}
	cs.mutex.RLock()
	snapshot := cs.gsmSnapshotLocked()
	cs.mutex.RUnlock()
	for i := 1; i < len(snapshot.peers); i++ {
		if snapshot.peers[i-1].connId.String() > snapshot.peers[i].connId.String() {
			t.Fatalf("GSM snapshot peers out of order at index %d", i)
		}
	}
}
