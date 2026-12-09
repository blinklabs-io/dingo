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

package blockfrost

import (
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/blinklabs-io/dingo/database"
)

// scriptLockedBase is the script-locked supply as of a settled slot: one more
// than a stability window behind the tip, so no rollback can change what the
// slots up to it hold. Summing the supply reads every script-addressed output
// ever created to find the live ones (about 12M rows for 0.56M live on
// Preview, 8-17 s), while the outputs added and spent since a recent slot are
// a few thousand rows.
type scriptLockedBase struct {
	mu    sync.Mutex
	valid bool
	slot  uint64
	total uint64
}

// scriptLockedSupply returns the lovelace held in live script-addressed
// outputs in txn's snapshot: the settled base plus what the slots after it
// added, less what they spent. A rollback deletes the rows of the slots it
// undoes, and it never reaches the base, so the change read after one is that
// of the chain the snapshot holds. The base moves forward once the tip is a
// further stability window ahead, by the change between the two settled
// slots, so the full sum runs only for the first request.
func (a *NodeAdapter) scriptLockedSupply(txn *database.Txn) (uint64, error) {
	meta := a.db().Metadata()
	tip, err := a.dataTip()
	if err != nil {
		return 0, err
	}
	window := a.ledgerState.StabilityWindow()
	if window == 0 || tip.Point.Slot <= window {
		return meta.GetScriptLockedSupply(txn.Metadata())
	}
	settled := tip.Point.Slot - window
	base := &a.scriptLocked
	base.mu.Lock()
	defer base.mu.Unlock()
	switch {
	case !base.valid || base.slot > settled:
		// Without a base, or with one ahead of the settled slot after the
		// tip moved back, derive the base from the full sum.
		full, err := meta.GetScriptLockedSupply(txn.Metadata())
		if err != nil {
			return 0, err
		}
		added, spent, err := meta.GetScriptLockedSupplyChange(
			settled, math.MaxUint64, txn.Metadata(),
		)
		if err != nil {
			return 0, err
		}
		total, err := applyLockedChange(full, spent, added)
		if err != nil {
			return 0, err
		}
		base.valid, base.slot, base.total = true, settled, total
	case settled-base.slot >= window:
		added, spent, err := meta.GetScriptLockedSupplyChange(
			base.slot, settled, txn.Metadata(),
		)
		if err != nil {
			return 0, err
		}
		total, err := applyLockedChange(base.total, added, spent)
		if err != nil {
			return 0, err
		}
		base.slot, base.total = settled, total
	}
	added, spent, err := meta.GetScriptLockedSupplyChange(
		base.slot, math.MaxUint64, txn.Metadata(),
	)
	if err != nil {
		return 0, err
	}
	return applyLockedChange(base.total, added, spent)
}

// applyLockedChange returns total plus added less removed, refusing a result
// outside uint64: either would mean the rows disagree with the base.
func applyLockedChange(total, added, removed uint64) (uint64, error) {
	if added > math.MaxUint64-total {
		return 0, errors.New("script-locked supply overflows")
	}
	total += added
	if removed > total {
		return 0, fmt.Errorf(
			"script-locked supply change removes %d from %d", removed, total,
		)
	}
	return total - removed, nil
}
