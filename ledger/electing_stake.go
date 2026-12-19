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
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrLeaderStakeSnapshotUnavailable reports that the stake distribution
// electing leaders at a slot cannot be read: the slot lies in an epoch the
// ledger has not reached, or the distribution is missing, empty, pruned,
// reconstructed after its boundary, or has no usable denominator. It never
// means the pool is ineligible.
var ErrLeaderStakeSnapshotUnavailable = errLeaderStakeSnapshotUnavailable

// ElectingPoolStake returns the pool's stake in the distribution that elects
// leaders at slot: the same snapshot, and the same choice between the mark
// snapshot and a Mithril-imported active distribution, that header
// verification checks a block from that pool at that slot against. A pool
// absent from a populated distribution has zero stake and no error.
func (ls *LedgerState) ElectingPoolStake(
	slot uint64,
	poolKeyHash lcommon.PoolKeyHash,
) (uint64, error) {
	epochCache := ls.epochCacheSnapshot()
	epoch, err := epochForSlotInCache(epochCache, slot)
	if err != nil {
		return 0, fmt.Errorf(
			"%w: slot %d: %w",
			ErrLeaderStakeSnapshotUnavailable,
			slot,
			err,
		)
	}
	snap := ls.resolveElectingSnapshotAtSlot(
		slot, epoch.EpochId, poolKeyHash, epochCache, nil,
	)
	if snap.selErr != nil {
		return 0, snap.selErr
	}
	if snap.rowErr != nil {
		return 0, fmt.Errorf("lookup pool stake: %w", snap.rowErr)
	}
	if snap.row != nil && snap.row.TotalStake > 0 {
		if snap.kind == models.PoolStakeSnapshotTypeActive &&
			snap.row.StakeDenominator == 0 {
			return 0, fmt.Errorf(
				"%w: epoch %d active distribution has no denominator",
				ErrLeaderStakeSnapshotUnavailable,
				snap.epoch,
			)
		}
		// A mark row reconstructed after its boundary cannot say which pools
		// that boundary elected; header verification trusts it only under the
		// explicit SkipLeaderStakeThresholdCheck override.
		if !ls.config.SkipLeaderStakeThresholdCheck &&
			ls.shouldSkipPostMithrilMarkEligibilityWithCache(
				snap.row, snap.epoch, snap.epochCache,
			) {
			return 0, fmt.Errorf(
				"%w: epoch %d mark snapshot was reconstructed after its "+
					"boundary (captured slot %d)",
				ErrLeaderStakeSnapshotUnavailable,
				snap.epoch,
				snap.row.CapturedSlot,
			)
		}
		return uint64(snap.row.TotalStake), nil
	}
	// The reference distribution is always populated, so an empty one is a
	// dingo-side gap and absence from it says nothing about the pool.
	if ls.poolSnapshotPruned(snap.epoch, snap.kind) {
		return 0, fmt.Errorf(
			"%w: %w: epoch %d %s snapshot",
			ErrLeaderStakeSnapshotUnavailable,
			errPoolSnapshotPruned,
			snap.epoch,
			snap.kind,
		)
	}
	total, err := ls.ledgerDB().GetTotalActiveStake(
		snap.epoch,
		snap.kind,
		nil,
	)
	if err != nil {
		return 0, fmt.Errorf("lookup total active stake: %w", err)
	}
	if total == 0 {
		return 0, fmt.Errorf(
			"%w: epoch %d %s snapshot is empty",
			ErrLeaderStakeSnapshotUnavailable,
			snap.epoch,
			snap.kind,
		)
	}
	return 0, nil
}

// NextEpochElectingPoolStake returns the pool's stake in the mark snapshot that
// elects leaders for the epoch after the ledger's current one. That snapshot is
// captured at the current epoch's start, so it is readable before the next
// epoch begins. A pool with no row in it has no stake to bind, so the answer
// is an error and not zero.
func (ls *LedgerState) NextEpochElectingPoolStake(
	poolKeyHash lcommon.PoolKeyHash,
) (uint64, error) {
	epochCache := ls.epochCacheSnapshot()
	if len(epochCache) == 0 {
		return 0, fmt.Errorf(
			"%w: the ledger has no epoch",
			ErrLeaderStakeSnapshotUnavailable,
		)
	}
	next := epochCache[len(epochCache)-1].EpochId + 1
	snapshotEpoch := leaderStakeSnapshotEpochInCache(next, epochCache)
	row, err := ls.ledgerDB().GetPoolStakeSnapshot(
		snapshotEpoch,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		nil,
	)
	if err != nil {
		return 0, fmt.Errorf("lookup pool stake: %w", headerStateLookupErr(err))
	}
	if row == nil || row.TotalStake == 0 {
		return 0, fmt.Errorf(
			"%w: pool has no stake in the mark snapshot of epoch %d",
			ErrLeaderStakeSnapshotUnavailable,
			snapshotEpoch,
		)
	}
	return uint64(row.TotalStake), nil
}
