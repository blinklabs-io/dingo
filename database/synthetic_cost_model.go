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

package database

import (
	"fmt"
	"strconv"
)

// SyntheticV2CostModelSyncKey is the durable sync_state marker key backing
// LedgerState.syntheticV2CostModel: whether the
// PlutusV2 cost model currently in force is still HardForkBabbage's
// fabricated default rather than real governance/protocol-update data.
// Shared between ledger (which writes it during forward processing) and
// this package (which reads/resets it during rollback/truncate) so both
// agree on the exact same marker regardless of which caller performs the
// truncation.
const SyntheticV2CostModelSyncKey = "synthetic_v2_cost_model"

// SyntheticV2CostModelClearedEpochSyncKey is the durable sync_state marker
// key recording the earliest confirmed epoch of a real PlutusV2 cost-model
// write from CIP-1694 governance enactment or a pre-Conway protocol-parameter
// update. Later confirmations preserve the epoch. The value is stored as a
// decimal string, and an empty value means no confirmation is recorded.
const SyntheticV2CostModelClearedEpochSyncKey = "synthetic_v2_cost_model_cleared_epoch"

// SyntheticV2CostModelClearedEpoch reads the durable marker and reports the
// earliest confirmed epoch of a real PlutusV2 cost-model write, whether a
// confirmation is recorded, and any read or parse error. An empty marker
// returns epoch 0 and cleared false.
func SyntheticV2CostModelClearedEpoch(
	d *Database,
	txn *Txn,
) (epoch uint64, cleared bool, err error) {
	marker, err := d.GetSyncState(SyntheticV2CostModelClearedEpochSyncKey, txn)
	if err != nil {
		return 0, false, err
	}
	if marker == "" {
		return 0, false, nil
	}
	epoch, err = strconv.ParseUint(marker, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf(
			"parse synthetic PlutusV2 cost model cleared-epoch marker %q: %w",
			marker,
			err,
		)
	}
	return epoch, true, nil
}

// RecomputeSyntheticV2CostModelMarkerAfterTruncate clears both
// SyntheticV2CostModelSyncKey and SyntheticV2CostModelClearedEpochSyncKey
// when rollbackSlot is before the earliest confirmed epoch. At or after
// that epoch, both markers survive because the first confirmation still
// applies. With both keys absent, the ledger compares the surviving PlutusV2
// cost model with the fabricated default. That fallback also covers a real
// model that was already in force when the first marker was written.
//
// The SQL rewind in lifecycle.RewindMetadata calls this helper. The LedgerDB
// set reverts its own markers during rollback.
func RecomputeSyntheticV2CostModelMarkerAfterTruncate(
	d *Database,
	txn *Txn,
	rollbackSlot uint64,
) error {
	if d.pparamsFromSource() {
		// The set holds both markers and reverts them in its own rollback.
		return nil
	}
	clearedEpoch, cleared, err := SyntheticV2CostModelClearedEpoch(d, txn)
	if err != nil {
		return fmt.Errorf(
			"read synthetic PlutusV2 cost model cleared-epoch marker: %w",
			err,
		)
	}
	if !cleared {
		return nil
	}
	rollbackEpoch, err := EpochBySlot(d, rollbackSlot, txn)
	if err != nil {
		return fmt.Errorf(
			"map rollback slot %d to epoch: %w",
			rollbackSlot,
			err,
		)
	}
	if clearedEpoch <= rollbackEpoch.EpochId {
		// The rollback doesn't cross the epoch that confirmed real data --
		// still valid for the surviving chain.
		return nil
	}
	// Rolling back to before the confirming epoch: the confirmation no
	// longer applies to the surviving chain (which may resync onto a fork
	// that never re-enacts it), so undo both markers -- deleting the
	// boolean rather than forcing it to "true". Forcing "true" would assert
	// synthetic even for a chain whose real model has been in force since
	// long before the confirming epoch (reachable on a database that
	// predates these markers: the first later real update still records a
	// clearedEpoch, even though the model was already real). Deleting
	// instead defers to the same absent-marker fallback
	// ledger.resolveSyntheticV2CostModel already uses for exactly that
	// case: it re-derives from the live PlutusV2 cost model itself,
	// correctly yielding "true" for the fabricated default and "false" for
	// any other value, real or not.
	if err := d.DeleteSyncState(
		SyntheticV2CostModelClearedEpochSyncKey, txn,
	); err != nil {
		return fmt.Errorf(
			"clear synthetic PlutusV2 cost model cleared-epoch marker: %w",
			err,
		)
	}
	if err := d.DeleteSyncState(
		SyntheticV2CostModelSyncKey, txn,
	); err != nil {
		return fmt.Errorf(
			"clear synthetic PlutusV2 cost model marker: %w",
			err,
		)
	}
	return nil
}
