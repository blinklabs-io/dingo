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

package epochengine

import (
	"context"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
)

// ResolveInEpochRewardRound resolves the per-pool reward round the boundary
// into newEpoch will apply, from the state of the epoch being closed, so a
// host can compute its chunks while the epoch's blocks are indexed. It
// reports false for a round the boundary does not take from the per-pool
// precompute: a Byron epoch, a replayed round, a round whose basis reaches
// into Byron and every round the precompute declines.
//
// The round's outputs are stamped with boundarySlot as their captured slot,
// the slot the boundary computes them at, so a rollback below the boundary
// deletes them with the rest of the round's rows.
func (e *Engine) ResolveInEpochRewardRound(
	ctx context.Context,
	txn ledgerdb.Txn,
	newEpoch uint64,
	boundarySlot uint64,
) (*StakeRewardPrecomputeRound, bool, error) {
	if newEpoch == 0 {
		return nil, false, nil
	}
	ended, err := e.ledgerDB().GetEpoch(newEpoch-1, txn)
	if err != nil || ended == nil || ended.EraId == eras.ByronEraDesc.Id {
		return nil, false, err
	}
	replay, err := e.ReplaysPreviousStakeRewardRound(txn, newEpoch)
	if err != nil || replay {
		return nil, false, err
	}
	byronPerformance, byronSnapshot, _, err := e.byronBasisRound(txn, newEpoch)
	if err != nil || byronPerformance || byronSnapshot {
		return nil, false, err
	}
	return e.ResolveStakeRewardPrecomputeRoundInTxn(
		ctx, txn, newEpoch, boundarySlot, boundarySlot, false,
	)
}
