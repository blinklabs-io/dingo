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

	ouroboros "github.com/blinklabs-io/gouroboros"
)

var benchmarkGSMConnections []ouroboros.ConnectionId

func BenchmarkGSMConnections(b *testing.B) {
	for _, count := range []int{0, 1, 4, 16, 64} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs := NewChainSelector(ChainSelectorConfig{StaleTipThreshold: time.Hour})
			for i := range count {
				id := newTestConnectionId(i + 100)
				cs.peerTips[id] = &PeerChainTip{ConnectionId: id}
				cs.deliveredPeerTips[id] = cs.peerTips[id]
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkGSMConnections = cs.gsmConnectionsLocked()
			}
		})
	}
}

func TestGSMConnectionsDeduplicateWithoutMap(t *testing.T) {
	cs := NewChainSelector(ChainSelectorConfig{StaleTipThreshold: time.Hour})
	for i := range 16 {
		id := newTestConnectionId(i + 100)
		cs.peerTips[id] = &PeerChainTip{ConnectionId: id}
		cs.deliveredPeerTips[id] = cs.peerTips[id]
	}
	allocs := testing.AllocsPerRun(100, func() {
		conns := cs.gsmConnectionsLocked()
		if len(conns) != 16 {
			t.Fatalf("connection count: got %d, want 16", len(conns))
		}
	})
	if allocs > 6 {
		t.Fatalf("GSM connection collection allocated %.0f objects", allocs)
	}
}
