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

var benchmarkCorroborationCount int

func BenchmarkCorroborationSeen(b *testing.B) {
	for _, count := range []int{1, 10, 50, 200} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs := NewChainSelector(ChainSelectorConfig{GenesisMode: true, SecurityParam: 20, MinCorroboratingPeers: 1, StaleTipThreshold: time.Hour})
			var candidate ouroboros.ConnectionId
			var candidateTip *PeerChainTip
			for i := range count {
				id := newTestConnectionId(i + 100)
				tip := &PeerChainTip{ConnectionId: id, LastUpdated: time.Now()}
				cs.peerTips[id] = tip
				if i == 0 {
					candidate, candidateTip = id, tip
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkCorroborationCount = cs.corroboratingPeersIncludingCandidatesLocked(candidate, candidateTip)
			}
		})
	}
}

func TestCorroborationCommittedPeersAvoidSeenMap(t *testing.T) {
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:           true,
		SecurityParam:         20,
		MinCorroboratingPeers: 1,
		StaleTipThreshold:     time.Hour,
	})
	var candidate ouroboros.ConnectionId
	var candidateTip *PeerChainTip
	for i := range 50 {
		id := newTestConnectionId(i + 100)
		tip := &PeerChainTip{ConnectionId: id, LastUpdated: time.Now()}
		cs.peerTips[id] = tip
		if i == 0 {
			candidate, candidateTip = id, tip
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		if got := cs.corroboratingPeersIncludingCandidatesLocked(candidate, candidateTip); got != 0 {
			t.Fatalf("unexpected corroborators: %d", got)
		}
	})
	if allocs > 4 {
		t.Fatalf("committed-peer corroboration allocated %.0f objects", allocs)
	}
}
