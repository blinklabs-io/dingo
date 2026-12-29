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

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// queryShelleyPoolDistr2 answers GetPoolDistr2, the stake distribution across
// block-producing pools.
//
// cardano-cli sends this while computing a leadership schedule, having chosen
// it over the deprecated GetPoolDistr once node-to-client protocol version 21
// is negotiated.
//
// The distribution itself is read by PoolStakeDistribution, which the UTxO RPC
// ReadState handler shares; this function is only the adaptation of that result
// into the node-to-client reply shape. Keeping the read in one place is what
// stops the two surfaces reporting different VRF keys or different snapshots
// for the same chain.
//
// at is Query's pinned point (unpinned = live); PoolStakeDistribution
// resolves it to the historical epoch whose mark snapshot governed that
// slot.
func (ls *LedgerState) queryShelleyPoolDistr2(ctx context.Context, q *olocalstatequery.ShelleyPoolDistr2Query,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	// The reference node hands the ledger the empty set for SNothing
	// (GetPoolDistr2 in Ouroboros/Consensus/Shelley/Ledger/Query.hs), and the
	// ledger reads the empty set as every pool, so SJust of the empty set
	// asks for every pool too. PoolStakeDistribution reads an empty non-nil
	// filter as no pools, so an empty set maps to the nil filter.
	requested, _ := q.PoolFilter()
	var poolFilter []lcommon.PoolKeyHash
	if len(requested) > 0 {
		poolFilter = make([]lcommon.PoolKeyHash, 0, len(requested))
		for _, poolId := range requested {
			poolFilter = append(poolFilter, lcommon.PoolKeyHash(poolId))
		}
	}

	dist, err := ls.PoolStakeDistribution(ctx, poolFilter, at, txn)
	if err != nil {
		return nil, err
	}

	tagged, err := ls.queryRatioTagged(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	// From the Dijkstra era each entry also carries the pool's BLS key
	// state, as frozen in the snapshot with its stake.
	withBlsKey, err := ls.queryReplyEraAtLeast(
		ctx, at, txn, eras.DijkstraEraDesc.Id,
	)
	if err != nil {
		return nil, err
	}
	pools := make(map[ledger.PoolId]poolStakeEntry, len(dist.Pools))
	for _, pool := range dist.Pools {
		pools[ledger.PoolId(pool.PoolKeyHash)] = poolStakeEntry{
			Fraction:   queryRatio{rat: pool.StakeFraction.Rat, tagged: tagged},
			Stake:      pool.Stake,
			VrfHash:    pool.VrfKeyHash,
			WithBlsKey: withBlsKey,
			BlsKey:     pool.BlsKey,
		}
	}
	// Client.GetPoolDistr2 decodes the wire reply into a
	// StakeDistribution2Result, a one-field struct around the distribution,
	// so the reply is a one-element slice holding the distribution's own two
	// fields. Returning a struct would let its own StructAsArray encoding
	// nest inside this slice's, producing a spurious extra array layer that
	// no real NtC client can decode.
	return []any{[]any{pools, dist.TotalActiveStake}}, nil
}

// queryShelleyPoolDistr answers the legacy GetPoolDistr query. Its distribution
// is the same point-aware stake snapshot as GetPoolDistr2; the older reply
// carries only each pool's fraction and VRF hash. Unlike GetPoolDistr2, Just
// the empty set asks for no pools: the reference node filtered by set
// membership, so it maps to an empty non-nil filter.
func (ls *LedgerState) queryShelleyPoolDistr(
	ctx context.Context,
	q *olocalstatequery.ShelleyPoolDistrQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	var requested []ledger.PoolId
	all := len(q.Pools) == 0
	if !all {
		requested = q.Pools[0].Items()
	}
	var poolFilter []lcommon.PoolKeyHash
	if !all {
		poolFilter = make([]lcommon.PoolKeyHash, 0, len(requested))
		for _, poolID := range requested {
			poolFilter = append(poolFilter, lcommon.PoolKeyHash(poolID))
		}
	}
	dist, err := ls.PoolStakeDistribution(ctx, poolFilter, at, txn)
	if err != nil {
		return nil, err
	}
	tagged, err := ls.queryRatioTagged(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	result := make(map[ledger.PoolId]poolFractionEntry, len(dist.Pools))
	for _, pool := range dist.Pools {
		result[ledger.PoolId(pool.PoolKeyHash)] = poolFractionEntry{
			Fraction: queryRatio{rat: pool.StakeFraction.Rat, tagged: tagged},
			VrfHash:  pool.VrfKeyHash,
		}
	}
	// PoolDistrResult is a one-field StructAsArray in gOuroboros, matching the
	// result wrapper consumed by the legacy client method.
	return []any{result}, nil
}

// queryShelleyStakeDistribution2 answers GetStakeDistribution2, which replaces
// GetStakeDistribution from node-to-client protocol version 21. cardano-node
// answers both from poolsByTotalStakeFraction, so this reads the same live
// reconstruction as queryShelleyStakeDistribution -- not the mark snapshot
// GetPoolDistr2 reads -- and takes each StakeFraction over total circulating
// supply. Unlike GetStakeDistribution, the reply also carries each pool's
// stake and the total delegated stake across the reported pools.
//
// Client.GetStakeDistribution2 decodes the reply into a StakeDistribution2Result,
// a one-field struct around the distribution, so the result is a one-element
// slice holding the distribution's own two fields.
func (ls *LedgerState) queryShelleyStakeDistribution2(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	live, err := ls.liveStakeDistribution(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	tagged, err := ls.queryRatioTagged(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	pools := make(map[ledger.PoolId]poolStakeEntry, len(live.pools))
	for _, pool := range live.pools {
		pools[ledger.PoolId(pool.poolKeyHash)] = poolStakeEntry{
			Fraction: live.fraction(pool.stake, tagged),
			Stake:    pool.stake,
			VrfHash:  pool.vrfKeyHash,
			// The ledger's IndividualPoolStake writes the BLS key as a
			// fourth element only when the pool has one.
			WithBlsKey: pool.blsKey != nil,
			BlsKey:     pool.blsKey,
		}
	}
	return []any{[]any{pools, live.totalActiveStake}}, nil
}
