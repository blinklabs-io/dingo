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
	"context"
	"errors"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
)

// RewardsProvenanceQuery asks a ledger query view for the reward calculation
// carried out during the epoch of its point, recomputed with MaxLovelaceSupply
// as maxLL. It is answered with an *epochengine.RewardProvenance.
//
// No LocalStateQuery query carries this: the node's GetRewardProvenance
// answers a constant, and a client reads the calculation from the whole epoch
// state, which Dingo does not hold in that form.
type RewardsProvenanceQuery struct {
	MaxLovelaceSupply uint64
}

// queryRewardsProvenance answers RewardsProvenanceQuery for the epoch at's
// point is in. The calculation's inputs are fixed when that epoch begins, so
// any point in it reads the same answer. Rollback removes them, and retention
// pruning removes the per-credential stake rows, which are rebuilt on demand
// as the boundary rebuilds them. It fails with ErrQueryNotAnswered when an
// input is not held or cannot be rebuilt.
func (ls *LedgerState) queryRewardsProvenance(
	ctx context.Context,
	q *RewardsProvenanceQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	_, epoch, err := ls.epochAtPoint(at, txn)
	if err != nil {
		return nil, err
	}
	if epoch == nil {
		return nil, ErrHistoricalStateUnavailable
	}
	provenance, err := ls.engine().RewardProvenance(
		ctx, txn, epoch.EpochId, q.MaxLovelaceSupply,
	)
	if errors.Is(err, epochengine.ErrRewardProvenanceUnavailable) {
		return nil, queryNotAnswered(
			"RewardsProvenance",
			"the inputs of its epoch's reward calculation ("+err.Error()+")",
		)
	}
	return provenance, err
}
