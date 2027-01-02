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

package ledger

import (
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
)

// headerEpochForecast is an epoch past the published epoch cache that header
// verification computed from chain data before the ledger reached it. It is
// never published, so no snapshot reader sees that epoch.
//
// It is current only while the cache it extends is the published one, the era
// and transition state it was computed under hold, and no block has been
// removed from the chain. A rollback therefore discards it and the next
// verification recomputes the nonce from the chain that remains.
type headerEpochForecast struct {
	base []models.Epoch
	// cache is base with the forecast epoch appended. Both are immutable.
	cache       []models.Epoch
	eraID       uint
	transition  hardfork.TransitionInfo
	withdrawals uint64
}

// headerEpochCache returns the epochs header verification resolves against:
// snapshot's epoch cache, extended by the current forecast if there is one.
func (ls *LedgerState) headerEpochCache(
	snapshot *consensusSnapshot,
) []models.Epoch {
	forecast := ls.headerForecast.Load()
	if forecast == nil ||
		!sameEpochCache(forecast.base, snapshot.epochCache) ||
		forecast.eraID != snapshot.currentEra.Id ||
		forecast.transition != snapshot.transitionInfo ||
		forecast.withdrawals != ls.chain.BlockWithdrawalGeneration() {
		return snapshot.epochCache
	}
	return forecast.cache
}

// headerEpochForSlot is epochForSlot for header verification, which also sees
// the forecast epoch.
func (ls *LedgerState) headerEpochForSlot(slot uint64) (models.Epoch, error) {
	snapshot := ls.loadConsensusSnapshot()
	if snapshot == nil {
		return ls.epochForSlot(slot)
	}
	return epochForSlotInCache(ls.headerEpochCache(snapshot), slot)
}

// sameEpochCache reports whether a and b are the same published epoch cache.
// Published caches are immutable and replaced on change.
func sameEpochCache(a, b []models.Epoch) bool {
	return len(a) == len(b) && len(a) > 0 && &a[0] == &b[0]
}

// appendForecastEpoch returns base followed by epoch without touching base.
func appendForecastEpoch(base []models.Epoch, epoch models.Epoch) []models.Epoch {
	return append(slices.Clip(base), epoch)
}
