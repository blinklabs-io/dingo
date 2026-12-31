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
)

var benchmarkGSMSnapshot gsmSnapshot

func BenchmarkGSMSnapshot(b *testing.B) {
	for _, count := range []int{0, 1, 4, 16, 64} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs := NewChainSelector(ChainSelectorConfig{StaleTipThreshold: time.Hour})
			for i := range count {
				id := newTestConnectionId(i + 100)
				cs.peerTips[id] = &PeerChainTip{ConnectionId: id, LastUpdated: time.Now()}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkGSMSnapshot = cs.gsmSnapshotLocked()
			}
		})
	}
}

func TestGSMSnapshotPeerCapacity(t *testing.T) {
	cs := NewChainSelector(ChainSelectorConfig{StaleTipThreshold: time.Hour})
	for i := range 3 {
		id := newTestConnectionId(i + 100)
		cs.peerTips[id] = &PeerChainTip{ConnectionId: id, LastUpdated: time.Now()}
	}
	snapshot := cs.gsmSnapshotLocked()
	if len(snapshot.peers) != 3 || cap(snapshot.peers) != 3 {
		t.Fatalf("peer slice: len %d, cap %d, want 3 and 3", len(snapshot.peers), cap(snapshot.peers))
	}
}
