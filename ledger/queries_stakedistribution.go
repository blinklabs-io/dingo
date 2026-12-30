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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// queryShelleyStakeDistribution answers GetStakeDistribution: the stake
// distribution across every block-producing pool as of right now (or, for a
// pinned at, as of that exact point) -- NOT the periodic mark/set/go
// snapshot GetPoolDistr2 (queryShelleyPoolDistr2) answers from.
//
// These are two genuinely different real cardano-node queries, confirmed
// against cardano-ledger source: GetPoolDistr2 answers from
// SnapShot.ssStakeMarkPoolDistr, the frozen "set" snapshot leader election
// actually uses (dingo's own praos.StakeSnapshotEpoch, PoolStakeDistribution
// below), but GetStakeDistribution answers from poolsByTotalStakeFraction,
// which explicitly reads currentSnapshot -- cardano-ledger's own doc comment
// for it: "we do not want to use one of the regular snapshots, but rather the
// most recent ledger state." Routing both queries through
// PoolStakeDistribution's mark[epoch-1] snapshot (as this function used to)
// made GetStakeDistribution silently omit any pool that registered or first
// delegated after that snapshot was captured -- confirmed live against a real
// Preview cardano-node: 36 real pools reported by cardano-node were completely
// absent from dingo's reply for no reason other than this snapshot lag.
//
// Unlike GetPoolDistr2, this query has no pool filter on the wire, so
// every pool holding live stake is reported.
//
// It does NOT reuse PoolStakeDistribution's own StakeFraction (taken over
// TotalActiveStake, the sum of delegated stake): a real cardano-node's
// GetStakeDistribution reply uses total circulating supply as its
// denominator instead, confirmed against real cardano-node's raw wire bytes
// -- see totalCirculatingSupply's doc comment for
// the full story and why GetPoolDistr2 must not make the same change. That
// denominator logic is unchanged by this function's move to the mark snapshot
// -- only the numerator (which pools, and how much stake each holds) moved off
// the mark snapshot.
//
// at is Query's pinned point (unpinned = live). A pinned at reads the
// reserves row in effect as of at.Slot (GetNetworkStateAsOfSlot) and
// reconstructs pool stakes as of that same slot, so a correct historical
// numerator is paired with the reserves that were genuinely true at that
// same point rather than whatever is live now.
func (ls *LedgerState) queryShelleyStakeDistribution(ctx context.Context, at QueryPoint,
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
	results := make(map[ledger.PoolId]poolFractionEntry, len(live.pools))
	for _, pool := range live.pools {
		results[ledger.PoolId(pool.poolKeyHash)] = poolFractionEntry{
			Fraction: live.fraction(pool.stake, tagged),
			VrfHash:  pool.vrfKeyHash,
		}
	}
	// Client.GetStakeDistribution decodes the wire reply directly into a
	// StakeDistributionResult (client.go's runQuery does a plain cbor.Decode
	// with no extra wrapping), so the one field must be the top-level array
	// element here. Returning a struct would let its own StructAsArray
	// encoding nest inside this slice's, producing a spurious extra array
	// layer that no real NtC client can decode.
	return []any{results}, nil
}

// livePoolStake is one pool of a liveStakeDistribution.
type livePoolStake struct {
	poolKeyHash lcommon.PoolKeyHash
	stake       uint64
	vrfKeyHash  ledger.Blake2b256
	// blsKey is the pool's registered BLS key state in force at the queried
	// point, nil for a keyless pool and before the Dijkstra era.
	blsKey *olocalstatequery.BlsKeyState
}

// liveStakeDistribution is dingo's equivalent of cardano-ledger's
// poolsByTotalStakeFraction: pool stake reconstructed from live (or
// pinned-slot) delegation and UTxO state rather than an epoch snapshot, with
// each fraction taken over total circulating supply. GetStakeDistribution
// and GetStakeDistribution2 both answer from it.
type liveStakeDistribution struct {
	// pools is ordered by pool key hash and holds only pools with at least
	// one delegator. The reference node drops a pool nobody delegates to but
	// reports a pool whose delegators hold no lovelace, at zero stake.
	pools []livePoolStake
	// totalActiveStake is the sum of delegated stake across the reconstructed
	// pools, clamped to one because the GetStakeDistribution2 reply types it
	// as a NonZero Coin.
	totalActiveStake uint64
	circulation      *big.Int
}

func (d *liveStakeDistribution) fraction(stake uint64, tagged bool) queryRatio {
	return queryRatio{
		rat: new(big.Rat).SetFrac(
			new(big.Int).SetUint64(stake),
			d.circulation,
		),
		tagged: tagged,
	}
}

// liveStakeDistribution reconstructs the distribution as of at, with the
// pinning semantics queryShelleyStakeDistribution documents.
func (ls *LedgerState) liveStakeDistribution(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (*liveStakeDistribution, error) {
	if txn == nil {
		txn = ls.ledgerDB().Begin(ctx, false)
		defer txn.Release()
	}

	var targetSlot uint64
	if at.pinned() {
		targetSlot = at.Slot
	} else {
		tip, err := ls.ledgerDB().GetTip(txn)
		if err != nil {
			return nil, err
		}
		targetSlot = tip.Point.Slot
	}
	epoch, found, err := ls.resolveAsOfEpoch(txn, at)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errEpochNotResolved(at)
	}

	calc := snapshot.NewCalculator(ls.ledgerDBContext(ctx), ls.config.Logger)
	live, err := calc.CalculateStakeDistributionInTxn(
		ctx, txn, targetSlot,
	)
	if err != nil {
		// Epoch data may not be synced yet for the requested slot (early
		// sync, or a chain that has applied no blocks yet): there is simply
		// no stake to report, not a real failure -- same reasoning and same
		// sentinel as GetLedgerPeerSnapshot's identical early-sync case
		// (queryLedgerPeerSnapshot).
		if errors.Is(err, types.ErrNoEpochData) {
			live = &snapshot.StakeDistribution{}
		} else {
			return nil, err
		}
	}

	var networkStateAsOfSlot *uint64
	if at.pinned() {
		slotCopy := at.Slot
		networkStateAsOfSlot = &slotCopy
	}
	totalCirculatingSupply, err := ls.totalCirculatingSupply(
		epoch,
		networkStateAsOfSlot,
		true,
		txn,
	)
	if err != nil {
		return nil, err
	}

	keyHashes := make([]lcommon.PoolKeyHash, 0, len(live.PoolStakes))
	var totalActiveStake uint64
	for pkh, stake := range live.PoolStakes {
		if live.DelegatorCount[pkh] == 0 {
			continue
		}
		keyHashes = append(keyHashes, pkh)
		if totalActiveStake > ^uint64(0)-stake {
			return nil, errors.New("total live pool stake overflow")
		}
		totalActiveStake += stake
	}
	if totalActiveStake == 0 {
		totalActiveStake = 1
	}
	// Sorted before the VRF lookup so both the reported order and the
	// omission warnings below are a function of the reconstructed stake
	// alone rather than of Go's randomised map iteration -- same reasoning
	// as PoolStakeDistribution's identical sort.
	slices.SortFunc(keyHashes, func(a, b lcommon.PoolKeyHash) int {
		return bytes.Compare(a.Bytes(), b.Bytes())
	})

	// A pinned caller's stake is reconstructed at targetSlot, so its VRF key
	// is the registration in force at that slot. A live caller is told the key
	// header validation requires of a block at the tip, which is the electing
	// snapshot's.
	var vrfByPool map[lcommon.PoolKeyHash]ledger.Blake2b256
	if at.pinned() {
		vrfByPool, err = ls.poolVrfKeyHashes(ctx, keyHashes, &targetSlot, txn)
	} else {
		vrfByPool, err = ls.electingPoolVrfKeyHashes(
			ctx, keyHashes, targetSlot, epoch, txn,
		)
	}
	if err != nil {
		return nil, err
	}

	blsByPool, err := ls.livePoolBlsKeys(ctx, keyHashes, at, targetSlot, txn)
	if err != nil {
		return nil, err
	}

	dist := &liveStakeDistribution{
		pools:            make([]livePoolStake, 0, len(keyHashes)),
		totalActiveStake: totalActiveStake,
		circulation:      new(big.Int).SetUint64(totalCirculatingSupply),
	}
	for _, pkh := range keyHashes {
		stake := live.PoolStakes[pkh]
		vrf, ok := vrfByPool[pkh]
		if !ok {
			// Same reasoning as PoolStakeDistribution's identical omission:
			// a pool holding stake with no registration on record cannot be
			// given a VRF key hash, and a zero one reads as a real key. Omit
			// it and log/count it rather than fail the whole query over one
			// pool.
			ls.metrics.incPoolStakeDistributionOmittedPool()
			ls.config.Logger.Warn(
				"omitting pool with live stake but no registration",
				"pool", hex.EncodeToString(pkh.Bytes()),
				"stake", stake,
				"component", "ledger",
			)
			continue
		}
		dist.pools = append(dist.pools, livePoolStake{
			poolKeyHash: pkh,
			stake:       stake,
			vrfKeyHash:  vrf,
			blsKey:      blsByPool[string(pkh.Bytes())],
		})
	}
	return dist, nil
}

// livePoolBlsKeys returns the BLS key state of each pool's registration in
// force at targetSlot, as the ledger's current snapshot carries it into
// GetStakeDistribution2. Before the Dijkstra era no pool has one. A key with
// no stored registration epoch is left out, as GetStakePoolState leaves it.
func (ls *LedgerState) livePoolBlsKeys(
	ctx context.Context,
	keyHashes []lcommon.PoolKeyHash,
	at QueryPoint,
	targetSlot uint64,
	txn ledgerdb.Txn,
) (map[string]*olocalstatequery.BlsKeyState, error) {
	if len(keyHashes) == 0 {
		return nil, nil
	}
	dijkstra, err := ls.queryReplyEraAtLeast(
		ctx, at, txn, eras.DijkstraEraDesc.Id,
	)
	if err != nil || !dijkstra {
		return nil, err
	}
	epoch, err := ls.ledgerDB().GetEpochBySlot(targetSlot, txn)
	if err != nil {
		return nil, fmt.Errorf("epoch of slot %d: %w", targetSlot, err)
	}
	if epoch == nil {
		return nil, nil
	}
	effective, err := ls.ledgerDB().GetPoolRegistrationsEffectiveForEpoch(
		keyHashes,
		epoch.StartSlot,
		epoch.EpochId,
		targetSlot,
		txn,
	)
	if err != nil {
		return nil, err
	}
	byPool := make(map[string]*olocalstatequery.BlsKeyState)
	for _, reg := range effective {
		if len(reg.LeiosKeyPublic) == 0 ||
			reg.LeiosKeyRegistrationEpoch == nil {
			continue
		}
		byPool[string(reg.PoolKeyHash)] = &olocalstatequery.BlsKeyState{
			Key:          bytes.Clone(reg.LeiosKeyPublic),
			RegisteredIn: *reg.LeiosKeyRegistrationEpoch,
		}
	}
	return byPool, nil
}
