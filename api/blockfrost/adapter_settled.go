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
	"context"
	"errors"
	"log/slog"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// immutablePointAt returns the ledger's immutable point, k blocks behind its
// applied tip: no rollback reaches a slot at or before it.
func (a *NodeAdapter) immutablePointAt(
	ctx context.Context,
) (ocommon.Point, bool, error) {
	if a.immutablePoint != nil {
		return a.immutablePoint(ctx)
	}
	return a.ledgerState.ImmutablePoint(ctx)
}

// settledSlot returns the newest slot whose rows no rollback can change and
// txn's snapshot holds: the ledger's immutable point, or the IndexerDB tip in
// txn when that is older. ok is false while there is no immutable point, and
// then nothing may be treated as settled. Callers use the settled slot only to
// skip re-reading history, so a point the ledger cannot resolve (no chain,
// no security parameter, a tip whose block it cannot find) leaves them
// reading everything rather than failing the request.
func (a *NodeAdapter) settledSlot(
	ctx context.Context,
	txn *database.Txn,
) (uint64, bool, error) {
	point, found, err := a.immutablePointAt(ctx)
	if err != nil {
		if !errors.Is(err, ledger.ErrImmutablePointUnconfigured) {
			slog.Debug(
				"no immutable point; reading history in full",
				"component", "blockfrost",
				"error", err,
			)
		}
		return 0, false, nil
	}
	if !found {
		return 0, false, nil
	}
	tip, err := a.dataTipAt(txn)
	if err != nil {
		return 0, false, err
	}
	return min(point.Slot, tip.Point.Slot), true, nil
}
