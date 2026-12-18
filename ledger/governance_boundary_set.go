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

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
)

// GovernanceBoundaryReader serves the Conway epoch boundary snapshots from a
// live UTxO set that keeps them.
type GovernanceBoundaryReader interface {
	// GovernanceBoundarySnapshotAt returns the boundary snapshot of epoch as
	// a rollback to *at would leave it, or as it is now when at is nil.
	GovernanceBoundarySnapshotAt(
		epoch uint64,
		at *uint64,
	) (*models.GovernanceBoundarySnapshot, bool, error)
}

// governanceBoundaryReader returns the set's boundary snapshots, or nil when
// the ledger's set does not serve them or has stopped following the ledger.
func (ls *LedgerState) governanceBoundaryReader() GovernanceBoundaryReader {
	if ls.utxoSetFailed.Load() {
		return nil
	}
	r, ok := ls.config.UtxoSet.(GovernanceBoundaryReader)
	if !ok {
		return nil
	}
	return r
}

// saveGovernanceBoundarySnapshot stages snapshot for the live UTxO set in
// txn, journaled at its boundary slot so that a rollback below the boundary
// removes it. Without txn it is applied at once.
func (ls *LedgerState) saveGovernanceBoundarySnapshot(
	snapshot *models.GovernanceBoundarySnapshot,
	txn ledgerdb.Txn,
) error {
	if snapshot == nil {
		return nil
	}
	ls.stageLedgerChanges(txn, LedgerChanges{
		GovernanceBoundaries: []models.GovernanceBoundarySnapshot{*snapshot},
	})
	return nil
}

// boundarySnapshot returns the boundary snapshot of epoch as a rollback to
// *asOf would leave it, or as it is now when asOf is nil. ok is false when
// the live UTxO set does not hold it.
func (ls *LedgerState) boundarySnapshot(
	epoch models.Epoch,
	asOf *uint64,
) (*models.GovernanceBoundarySnapshot, bool, error) {
	if r := ls.governanceBoundaryReader(); r != nil {
		snapshot, ok, err := r.GovernanceBoundarySnapshotAt(epoch.EpochId, asOf)
		if err != nil {
			return nil, false, fmt.Errorf(
				"read governance boundary snapshot of epoch %d: %w",
				epoch.EpochId, err,
			)
		}
		if ok && snapshot != nil && snapshot.Epoch == epoch.EpochId {
			return snapshot, true, nil
		}
	}
	if epoch.EpochId == 0 && epoch.StartSlot == 0 {
		return genesisBoundarySnapshot(epoch), true, nil
	}
	return nil, false, nil
}

// genesisBoundarySnapshot stands in for the boundary the genesis epoch never
// had. A chain that starts in Conway starts its DRep pulser complete over an
// empty snapshot, with the genesis enact state: the epoch has no DRep or pool
// stake, no DRep registrations in the pulser, and nothing ratified, expired
// or delayed. Nothing is enacted before the first boundary, so the
// committee, constitution and protocol parameters the queries read live are
// the genesis ones.
func genesisBoundarySnapshot(
	epoch models.Epoch,
) *models.GovernanceBoundarySnapshot {
	pools := []models.PoolStakeEntry{}
	var dormant uint64
	return &models.GovernanceBoundarySnapshot{
		Epoch:                    epoch.EpochId,
		BoundarySlot:             epoch.StartSlot,
		DRepDistribution:         []models.DRepStakeDistributionEntry{},
		SPODistribution:          &pools,
		SPODistributionDelegated: true,
		DormantDRepEpochs:        &dormant,
		// The ledger's encoding of no DRep registrations: an empty map.
		DRepState:     []byte{0xa0},
		ProposalVotes: []models.GovernanceBoundaryProposalVotes{},
	}
}

// GovernanceBoundarySnapshotAtSlot returns the boundary snapshot of the epoch
// holding slot as the chain stood at slot, which is what a local state query
// acquired at slot reads. It returns nil for a slot before any epoch or in a
// pre-Conway epoch. For a Conway-or-later epoch whose snapshot the live UTxO
// set does not hold, because the boundary lies below the rollback window or
// was never rebuilt, it returns an error wrapping
// models.ErrGovernanceBoundarySnapshotNotRetained; callers must not
// substitute another epoch's snapshot or live voting state.
func (ls *LedgerState) GovernanceBoundarySnapshotAtSlot(
	slot uint64,
) (*models.GovernanceBoundarySnapshot, error) {
	epochs, err := ls.ledgerDB().GetEpochs(nil)
	if err != nil {
		return nil, fmt.Errorf("list epochs for slot %d: %w", slot, err)
	}
	var epoch *models.Epoch
	for i := range epochs {
		e := &epochs[i]
		if e.StartSlot <= slot &&
			(epoch == nil || e.StartSlot > epoch.StartSlot) {
			epoch = e
		}
	}
	if epoch == nil || epoch.EraId < eras.ConwayEraDesc.Id {
		return nil, nil
	}
	notRetained := fmt.Errorf(
		"%w %d (slot %d)",
		models.ErrGovernanceBoundarySnapshotNotRetained,
		epoch.EpochId,
		slot,
	)
	if slot >= epoch.StartSlot+uint64(epoch.LengthInSlots) {
		// The epoch holding slot has not begun.
		return nil, notRetained
	}
	snapshot, ok, err := ls.boundarySnapshot(*epoch, &slot)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, notRetained
	}
	return snapshot, nil
}
