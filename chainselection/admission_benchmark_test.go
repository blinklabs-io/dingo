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
	"bytes"
	"strconv"
	"testing"

	"github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

const admissionCostPeerCount = 10

func admissionCostFixture(
	historySize int,
) (*ChainSelector, PeerTipUpdateEvent) {
	cs := NewChainSelector(ChainSelectorConfig{
		SecurityParam:             2160,
		DisableEventSubscriptions: true,
	})
	var measured PeerTipUpdateEvent
	for i := range admissionCostPeerCount {
		connID := newTestConnectionId(100 + i)
		point := ocommon.Point{Slot: uint64(10_000 + i), Hash: []byte("tip")}
		tip := ochainsync.Tip{Point: point, BlockNumber: uint64(10_000 + i)}
		history := make([]ochainsync.Tip, historySize)
		for j := range history {
			history[j] = tip
		}
		cs.peerTips[connID] = &PeerChainTip{
			ConnectionId:       connID,
			Tip:                tip,
			ObservedTip:        tip,
			observedTipSet:     true,
			observedTipHistory: history,
		}
		update := PeerTipUpdateEvent{
			ConnectionId: connID,
			AdmissionID:  1,
			Tip: ochainsync.Tip{
				Point: ocommon.Point{
					Slot: tip.Point.Slot + 1,
					Hash: []byte("next"),
				},
				BlockNumber: tip.BlockNumber + 1,
			},
			ObservedTip: ochainsync.Tip{
				Point: ocommon.Point{
					Slot: tip.Point.Slot + 1,
					Hash: []byte("next"),
				},
				BlockNumber: tip.BlockNumber + 1,
			},
		}
		if i == admissionCostPeerCount-1 {
			measured = update
			continue
		}
		if !cs.PreparePeerTipAdmission(update) {
			panic("failed to stage admission cost fixture")
		}
	}
	return cs, measured
}

func measurePreparePeerTipAdmissionAllocs(historySize int) float64 {
	cs, update := admissionCostFixture(historySize)
	admissionID := uint64(1)
	return testing.AllocsPerRun(20, func() {
		admissionID++
		update.AdmissionID = admissionID
		if !cs.PreparePeerTipAdmission(update) {
			panic("failed to prepare measured admission")
		}
		cs.mutex.Lock()
		delete(cs.pendingPeerTips, update.ConnectionId)
		delete(cs.pendingPeerTipFrontiers, update.ConnectionId)
		cs.mutex.Unlock()
	})
}

// Not t.Parallel: testing.AllocsPerRun is a process-wide measurement.
func TestPreparePeerTipAdmissionCostDoesNotScaleWithCommittedHistory(
	t *testing.T,
) {
	withoutHistory := measurePreparePeerTipAdmissionAllocs(0)
	withHistory := measurePreparePeerTipAdmissionAllocs(2161)
	require.LessOrEqual(t, withHistory, withoutHistory+20,
		"staging must not clone the committed k+1 header history")
}

func BenchmarkPreparePeerTipAdmission(b *testing.B) {
	cs, update := admissionCostFixture(2161)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		update.AdmissionID = uint64(i + 2)
		if !cs.PreparePeerTipAdmission(update) {
			b.Fatal("failed to prepare measured admission")
		}
		cs.mutex.Lock()
		delete(cs.pendingPeerTips, update.ConnectionId)
		delete(cs.pendingPeerTipFrontiers, update.ConnectionId)
		cs.mutex.Unlock()
	}
}

func BenchmarkRebuildPendingPeerTipAdmissions(b *testing.B) {
	cs, _ := admissionCostFixture(2161)
	benchmarkRebuildPendingPeerTipAdmissions(b, cs)
}

func BenchmarkRebuildPendingPeerTipAdmissionsMaxBacklog(b *testing.B) {
	benchmarkRebuildPendingPeerTipAdmissions(b, maxBacklogAdmissionFixture(b))
}

func BenchmarkRebuildPendingPeerTipAdmissionsMaxBacklogNonzeroGeneration(b *testing.B) {
	cs := maxBacklogAdmissionFixture(b)
	for _, pending := range cs.pendingPeerTips {
		for i := range pending {
			pending[i].update.HeaderCryptoVerificationGeneration = 1
		}
	}
	cs.config.HeaderCryptoVerificationGenerationCurrent = func(generation uint64) bool {
		return generation == 1
	}
	benchmarkRebuildPendingPeerTipAdmissions(b, cs)
}

func maxBacklogAdmissionFixture(b *testing.B) *ChainSelector {
	cs, _ := admissionCostFixture(2161)
	cs.mutex.RLock()
	maxAdmissions := cs.pendingPeerTipAdmissionLimitLocked()
	cs.mutex.RUnlock()
	for peer := range admissionCostPeerCount - 1 {
		connID := newTestConnectionId(100 + peer)
		baseBlock := uint64(10_000 + peer)
		for admissionID := uint64(1); admissionID <= uint64(maxAdmissions); admissionID++ {
			block := baseBlock + admissionID
			update := PeerTipUpdateEvent{
				ConnectionId: connID,
				AdmissionID:  admissionID,
				Tip: ochainsync.Tip{
					Point:       ocommon.Point{Slot: block, Hash: []byte("next")},
					BlockNumber: block,
				},
				ObservedTip: ochainsync.Tip{
					Point:       ocommon.Point{Slot: block, Hash: []byte("next")},
					BlockNumber: block,
				},
			}
			if !cs.PreparePeerTipAdmission(update) {
				b.Fatal("failed to build pending-admission benchmark fixture")
			}
		}
	}
	return cs
}

func benchmarkRebuildPendingPeerTipAdmissions(b *testing.B, cs *ChainSelector) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cs.mutex.Lock()
		cs.rebuildPendingAdmissionStateLocked()
		cs.mutex.Unlock()
	}
}

func BenchmarkCloneFarTipClaims(b *testing.B) {
	for _, count := range []int{1, 50, 200} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			claims := make(map[ouroboros.ConnectionId]farTipClaim, count)
			for i := range count {
				claims[newTestConnectionId(i+300)] = farTipClaim{
					hash: bytes.Repeat([]byte{byte(i)}, 32),
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if len(cloneFarTipClaims(claims)) != count {
					b.Fatal("claim count changed")
				}
			}
		})
	}
}

func TestCloneFarTipClaimsAllocationBound(t *testing.T) {
	const count = 50
	claims := make(map[ouroboros.ConnectionId]farTipClaim, count)
	for i := range count {
		claims[newTestConnectionId(i+300)] = farTipClaim{
			hash: bytes.Repeat([]byte{byte(i)}, 32),
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		if len(cloneFarTipClaims(claims)) != count {
			t.Fatal("claim count changed")
		}
	})
	require.LessOrEqual(t, allocs, float64(10))
}
