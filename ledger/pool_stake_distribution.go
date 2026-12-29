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
	"maps"
	"math"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// stakeSnapshotRetentionEpochs mirrors ledger/snapshot/rotation.go's pool
// mark-snapshot pruning window (cleanupOldSnapshots' currentEpoch-3 default
// window): rows older than that are physically deleted, so a historical
// stake-distribution query pinned further back than this cannot be
// reconstructed. Not shared as an exported constant from ledger/snapshot
// because that package does not itself export it; kept in sync by comment
// reference rather than by import to avoid coupling this query path to
// snapshot rotation internals.
const stakeSnapshotRetentionEpochs = 3

// ErrPoolStakeDistributionLimitExceeded reports that a bounded distribution
// contains more pools than its caller can retain.
var ErrPoolStakeDistributionLimitExceeded = errors.New(
	"pool stake distribution limit exceeded",
)

// checkAsOfEpochRecency rejects a historical epoch already outside the pool
// mark-snapshot retention window, or ahead of the live epoch.
//
// The window is checked on the derived mark-snapshot epoch
// (praos.StakeSnapshotEpoch(targetEpoch), i.e. targetEpoch-1), not on
// targetEpoch itself: cleanupOldSnapshots' default retention floor
// (liveEpoch-stakeSnapshotRetentionEpochs) is a floor on snapshot epochs,
// and the snapshot a query at targetEpoch needs is one epoch further back
// than targetEpoch. Comparing targetEpoch directly against that floor is
// off by the same one-epoch shift: at liveEpoch 6, targetEpoch 3 resolves
// to snapshot epoch 2, which the floor (6-3=3) has already pruned, but
// 6-3=3 is not > 3 so the un-shifted comparison wrongly accepted it.
//
// The window applies in every storage mode: the LedgerDB prunes the same way
// in each, and a point older than the rows it holds is refused, as the
// reference node refuses it.
func checkAsOfEpochRecency(targetEpoch, liveEpoch uint64) error {
	return checkAsOfSnapshotRecency(
		targetEpoch,
		praos.StakeSnapshotEpoch(targetEpoch),
		liveEpoch,
	)
}

// checkAsOfSnapshotRecency is checkAsOfEpochRecency for a caller that has
// already resolved the mark snapshot epoch its read needs. After an empty-epoch
// gap that is the snapshot frozen at the ledger epoch label, which no boundary
// job has pruned however far the live epoch has advanced.
func checkAsOfSnapshotRecency(
	targetEpoch, snapshotEpoch, liveEpoch uint64,
) error {
	if targetEpoch > liveEpoch {
		return fmt.Errorf(
			"%w: as-of epoch %d is ahead of the live epoch (%d)",
			ErrHistoricalStateUnavailable,
			targetEpoch,
			liveEpoch,
		)
	}
	if liveEpoch < stakeSnapshotRetentionEpochs {
		// cleanupOldSnapshots itself does nothing below this floor (its own
		// currentEpoch < 3 guard) -- nothing has ever been pruned yet.
		return nil
	}
	deleteBeforeEpoch := liveEpoch - stakeSnapshotRetentionEpochs
	if snapshotEpoch < deleteBeforeEpoch {
		return fmt.Errorf(
			"%w: as-of epoch %d (mark snapshot epoch %d) is outside the "+
				"retained pool-snapshot window (rows below epoch %d have "+
				"been pruned) behind the live epoch (%d)",
			ErrHistoricalStateUnavailable,
			targetEpoch,
			snapshotEpoch,
			deleteBeforeEpoch,
			liveEpoch,
		)
	}
	return nil
}

// verifyStakeDistributionRetentionOnly checks the same retention floors
// PoolStakeDistribution enforces, without materializing anything
// PoolStakeDistribution actually reads: VerifyPointQueryable previously
// called PoolStakeDistribution(nil, at, txn) -- the unfiltered form --
// purely to see whether it returned an error, discarding the result. That
// reads the whole mark-snapshot and runs
// totalCirculatingSupply's as-of-slot reconstruction, real work on every
// pinned Acquire that a client issuing GetPoolDistr2 afterward then pays
// for a second time, and one that never asks for stake distribution at all
// (e.g. GetEpochNo) pays for once with nothing to show for it.
//
// Two independent floors, not one: checkAsOfEpochRecency covers the
// mark-snapshot pruning window, but PoolStakeDistribution (both directly,
// and via queryShelleyStakeDistribution) also calls totalCirculatingSupply
// with asOfSlot=at.Slot for a pinned at, which separately requires a
// network_state row at or before that slot -- rejecting with
// ErrHistoricalStateUnavailable when none exists (see that function's doc
// comment). Checking only the epoch floor accepts a point both
// GetPoolDistr2 and GetStakeDistribution still reject, because no
// network_state row happened to cover that slot even though the epoch
// itself was recent enough -- reopening the bare "handleQuery returns that
// error, connection drops" failure this whole change exists to close.
// Checking only that a covering row exists (not reading genesis config or
// computing a value) keeps this as cheap as the epoch check.
//
// The network_state floor is gated on the exact same condition
// totalCirculatingSupply itself gates its GetNetworkStateAsOfSlot read on:
// an unconditional gate would reject a point every real query would have
// happily answered whenever ls.config.CardanoNodeConfig is nil or its
// ShelleyGenesis carries no MaxLovelaceSupply -- totalCirculatingSupply
// itself never reaches GetNetworkStateAsOfSlot in that case, falling back
// to totalActiveStake instead, so requiring a network_state row here
// unconditionally would be stricter than what PoolStakeDistribution
// actually needs.
func (ls *LedgerState) verifyStakeDistributionRetentionOnly(
	txn ledgerdb.Txn,
	at QueryPoint,
) error {
	targetEpoch, found, err := ls.resolveAsOfEpoch(txn, at)
	if err != nil {
		return err
	}
	if !found {
		return errEpochNotResolved(at)
	}
	liveEpoch, _, err := ls.resolveAsOfEpoch(txn, QueryPoint{})
	if err != nil {
		return err
	}
	targetSnapshotEpoch, err := ls.leaderStakeSnapshotEpochInTxn(
		txn, targetEpoch,
	)
	if err != nil {
		return err
	}
	if err := checkAsOfSnapshotRecency(
		targetEpoch,
		targetSnapshotEpoch,
		liveEpoch,
	); err != nil {
		return err
	}
	if at.pinned() && ls.circulatingSupplyGenesis() != nil {
		metaTxn := txn
		state, err := ls.ledgerDB().GetNetworkStateAsOfSlot(at.Slot, metaTxn)
		if err != nil {
			return err
		}
		if state == nil {
			return fmt.Errorf(
				"%w: circulating supply as of slot %d cannot be "+
					"reconstructed -- no network_state row exists at or "+
					"before that slot",
				ErrHistoricalStateUnavailable,
				at.Slot,
			)
		}
	}
	return nil
}

// PoolStakeShare is one pool's entry in the active stake distribution.
type PoolStakeShare struct {
	PoolKeyHash lcommon.PoolKeyHash
	// Stake is this pool's stake in the snapshot, in lovelace.
	Stake uint64
	// StakeFraction is Stake over PoolStakeDistribution.TotalActiveStake. It
	// is a share of the whole snapshot even when a filter was applied, so a
	// filtered distribution's fractions sum to less than one.
	StakeFraction *cbor.Rat
	// VrfKeyHash is the key block validation will hold this pool to.
	VrfKeyHash ledger.Blake2b256
	// BlsKey is the pool's BLS key and the epoch it was registered in, as
	// the snapshot froze them, or nil when the pool had no key or the
	// snapshot holds no registration epoch for it.
	BlsKey *olocalstatequery.BlsKeyState
}

// PoolStakeDistribution is the stake distribution across block-producing pools
// as of SnapshotEpoch.
type PoolStakeDistribution struct {
	// Tip is the chain tip read inside the same transaction as the stake rows.
	// It is what the distribution was evaluated against, so a caller reporting
	// a "the state as of" point must use this rather than sampling the tip
	// again afterwards: between the two reads the chain can advance, and across
	// an epoch boundary the later tip names an epoch whose snapshot is not the
	// one these rows came from.
	Tip ochainsync.Tip
	// SnapshotEpoch names the mark snapshot the distribution was read from,
	// which is the snapshot this node elects leaders from rather than live
	// stake.
	SnapshotEpoch uint64
	// TotalActiveStake is the whole snapshot's total, clamped to a minimum of
	// one. The clamp is inherited from totalActiveStake, where it exists
	// because cardano clients decode this as a NonZero value; see its doc
	// comment. It is the denominator every StakeFraction is taken over.
	TotalActiveStake uint64
	// TotalCirculatingSupply is genesis MaxLovelaceSupply minus the live
	// reserves pot, clamped the same way as TotalActiveStake. It is a
	// different total from TotalActiveStake -- see totalCirculatingSupply's
	// doc comment for why GetStakeDistribution, and only GetStakeDistribution,
	// needs this one instead.
	TotalCirculatingSupply uint64
	// Pools is ordered by PoolKeyHash. Callers that place this in a repeated
	// protobuf field or any other ordered encoding depend on that: without it
	// the order is Go map iteration order, so two identical requests against
	// an unchanged snapshot would differ.
	Pools []PoolStakeShare
}

// PoolStakeDistribution reads the active stake distribution across
// block-producing pools.
//
// The distribution comes from the mark snapshot at praos.StakeSnapshotEpoch,
// the same one leader election reads, rather than from live stake. A caller
// checking a leadership schedule against the node would otherwise be told they
// lead slots the node will not let them mint.
//
// Only pools with at least one delegator are reported; see
// delegatedStakeByPool.
//
// poolFilter restricts which pools are reported. A nil filter reports every
// delegated pool in the snapshot. A non-nil filter reports only the pools it
// names, which for an empty non-nil filter is no pools at all -- the
// distinction matters because the legacy GetPoolDistr reads Just the empty
// set as no pools. Callers whose empty set means every pool, as
// GetPoolDistr2's and UTxO RPC ReadState's do, pass nil. Filtering never
// renormalises: TotalActiveStake stays the whole snapshot's total and each
// fraction stays a share of it.
//
// A pool holding snapshot stake with no registration on record is omitted
// rather than reported with a zero VRF key hash, which would read as a real
// key. Its stake stays in TotalActiveStake, so every reported pool's own
// fraction is unaffected by the omission.
//
// at pins the distribution to the historical point instead of
// live-right-now: unpinned means live (the existing default). A pinned at
// resolves to the epoch that governed that slot and uses that epoch's mark
// snapshot instead of the live tip's -- this is a real historical
// reconstruction, not an approximation, because the mark snapshot is already
// persisted per-epoch for leader election. checkAsOfEpochRecency rejects a
// historical epoch already outside the mark-snapshot retention window
// (ledger/snapshot's pool-snapshot pruning), since those rows are physically
// gone. at.Slot ahead of the transaction tip is rejected directly (not just by
// epoch): GetEpochBySlot can resolve a future slot within the live epoch to
// that same live epoch, which would otherwise let a future-slot pin silently
// pass as "live epoch, therefore fine" despite naming a point that has not
// happened yet.
//
// txn reuses an already-open transaction (Query's point-validation
// transaction, when called through it) rather than opening a fresh one, so
// a pinned call's point-validation and this read share one consistent
// snapshot -- nil opens and releases one internally, for a caller (a
// direct, unpinned RPC handler) with no such transaction of its own.
func (ls *LedgerState) PoolStakeDistribution(
	ctx context.Context,
	poolFilter []lcommon.PoolKeyHash,
	at QueryPoint,
	txn ledgerdb.Txn,
) (*PoolStakeDistribution, error) {
	return ls.poolStakeDistribution(ctx, poolFilter, at, txn, 0)
}

// PoolStakeDistributionBounded reads a distribution only when its snapshot
// holds at most maxPools rows, which bounds the pools reported. A zero or
// negative maxPools means unbounded.
func (ls *LedgerState) PoolStakeDistributionBounded(
	ctx context.Context,
	poolFilter []lcommon.PoolKeyHash,
	at QueryPoint,
	txn ledgerdb.Txn,
	maxPools int,
) (*PoolStakeDistribution, error) {
	return ls.poolStakeDistribution(ctx, poolFilter, at, txn, maxPools)
}

func (ls *LedgerState) poolStakeDistribution(
	ctx context.Context,
	poolFilter []lcommon.PoolKeyHash,
	at QueryPoint,
	txn ledgerdb.Txn,
	maxPools int,
) (*PoolStakeDistribution, error) {
	// The per-pool stakes, their total, and the epoch naming the snapshot they
	// come from all have to come from one view: read separately, an epoch
	// boundary landing in between would produce fractions that do not sum to
	// one, or a distribution belonging to an epoch other than the one this
	// query resolved.
	if txn == nil {
		// A read opened before the boundary job writes mark[epoch] never
		// sees it.
		if err := ls.WaitEpochBoundaryJob(ctx); err != nil {
			return nil, err
		}
		txn = ls.ledgerDB().Begin(ctx, false)
		defer txn.Release()
	}

	// The tip comes from this transaction rather than the in-memory
	// consensus snapshot; see epochAtTip for why.
	tip, err := ls.ledgerDB().GetTip(txn)
	if err != nil {
		return nil, err
	}
	if at.pinned() && at.Slot > tip.Point.Slot {
		return nil, fmt.Errorf(
			"%w: as-of slot %d is ahead of the current tip (slot %d)",
			ErrHistoricalStateUnavailable,
			at.Slot,
			tip.Point.Slot,
		)
	}
	epoch, found, err := ls.resolveAsOfEpoch(txn, at)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errEpochNotResolved(at)
	}
	snapshotEpoch, err := ls.leaderStakeSnapshotEpochInTxn(txn, epoch)
	if err != nil {
		return nil, err
	}
	if at.pinned() {
		// Unpinned, so always found=true (see resolveAsOfEpoch's doc
		// comment) -- not checked here.
		liveEpoch, _, err := ls.resolveAsOfEpoch(txn, QueryPoint{})
		if err != nil {
			return nil, err
		}
		if err := checkAsOfSnapshotRecency(
			epoch,
			snapshotEpoch,
			liveEpoch,
		); err != nil {
			return nil, err
		}
	}

	// A filter is bounded by the caller, so only the pools it names are read;
	// loading the whole snapshot to discard most of it is work the request did
	// not ask for. This is the same split queryShelleyStakeSnapshots makes, and
	// for the same reason -- the unfiltered path, which is the one
	// cardano-cli's leadership schedule takes, still gets the single bulk read
	// rather than one query per pool.
	var snapshots []*models.PoolStakeSnapshot
	if poolFilter == nil {
		if maxPools > 0 && maxPools < math.MaxInt {
			snapshots, err = ls.ledgerDB().GetPoolStakeSnapshotsByEpochBounded(
				snapshotEpoch,
				snapshotTypeMark,
				maxPools+1,
				txn,
			)
		} else {
			snapshots, err = ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
				snapshotEpoch,
				snapshotTypeMark,
				txn,
			)
		}
	} else {
		hashes := make([][]byte, 0, len(poolFilter))
		for _, pkh := range poolFilter {
			hashes = append(hashes, pkh.Bytes())
		}
		snapshots, err = ls.ledgerDB().GetPoolStakeSnapshotsForPools(
			snapshotEpoch,
			snapshotTypeMark,
			hashes,
			txn,
		)
	}
	if err != nil {
		return nil, err
	}
	// The bound counts snapshot rows, including the undelegated ones dropped
	// below: the bounded read cannot tell whether rows past its limit are
	// delegated, so a snapshot over the bound is refused even when fewer
	// pools would be reported.
	if maxPools > 0 && len(snapshots) > maxPools {
		return nil, fmt.Errorf(
			"%w: pool count exceeds %d",
			ErrPoolStakeDistributionLimitExceeded,
			maxPools,
		)
	}
	stakeByPool := delegatedStakeByPool(snapshots)
	blsKeyByPool := snapshotBlsKeys(snapshots)

	// Via the shared helper rather than the store directly: it clamps a zero
	// total up to one, which matters because the node-to-client reply types
	// this field as a NonZero Coin and cardano-cli's decoder rejects zero
	// outright. A chain whose first snapshot has not been taken yet would
	// otherwise produce a reply the caller cannot decode at all.
	//
	// Note this total does not come from the rows read above. For a mark
	// snapshot GetTotalActiveStake prefers epoch_summary.total_active_stake
	// when that row is marked ready, falling back to summing the snapshot rows
	// only when it is not -- so the fractions below are a ratio across two
	// tables, and one transaction makes that pair consistent rather than equal.
	//
	// They are equal by construction: snapshot rotation writes both in the same
	// transaction from one calculation, the summary's total being the running
	// sum of the very PoolStakes the rows are built from. The one thing that
	// separates them is cleanupOldSnapshots, which prunes snapshot rows below
	// currentEpoch-3 while deliberately retaining every epoch_summary row --
	// and snapshotEpoch here is praos.StakeSnapshotEpoch, currentEpoch-1, which
	// is always inside that retained window. Moving either bound breaks the
	// equality, which is what
	// TestQueryShelleyPoolDistr2_TotalMatchesRowsWhenSummaryIsReady is for.
	totalActiveStake, err := ls.totalActiveStake(snapshotEpoch, true, txn)
	if err != nil {
		return nil, err
	}
	// Read inside the same transaction as everything else here so a caller
	// combining this with per-pool Stake gets one consistent view, the same
	// reason totalActiveStake is read from txn rather than a fresh one.
	//
	// asOfSlot names at.Slot itself, not some epoch-boundary approximation:
	// a pinned at already carries the exact slot the caller asked about, so
	// reserves are read as of that precise point rather than "the start of
	// the epoch it falls in."
	var networkStateAsOfSlot *uint64
	if at.pinned() {
		slot := at.Slot
		networkStateAsOfSlot = &slot
	}
	totalCirculatingSupply, err := ls.totalCirculatingSupply(
		snapshotEpoch,
		networkStateAsOfSlot,
		true,
		txn,
	)
	if err != nil {
		return nil, err
	}

	keyHashes, err := poolKeyHashesFromStakeByPool(stakeByPool)
	if err != nil {
		return nil, err
	}
	// Sorted before the VRF lookup so both the reported order and the
	// omission warnings below are a function of the snapshot alone rather than
	// of Go's randomised map iteration.
	slices.SortFunc(keyHashes, func(a, b lcommon.PoolKeyHash) int {
		return bytes.Compare(a.Bytes(), b.Bytes())
	})

	// The key reported is the one header validation requires of a block at
	// this point: the electing snapshot's, which a re-registration after the
	// capture does not change until a later snapshot carries it.
	vrfSlot := tip.Point.Slot
	if at.pinned() {
		vrfSlot = at.Slot
	}
	vrfByPool, err := ls.electingPoolVrfKeyHashes(
		ctx, keyHashes, vrfSlot, epoch, txn,
	)
	if err != nil {
		return nil, err
	}

	dist := &PoolStakeDistribution{
		Tip:                    tip,
		SnapshotEpoch:          snapshotEpoch,
		TotalActiveStake:       totalActiveStake,
		TotalCirculatingSupply: totalCirculatingSupply,
		Pools:                  make([]PoolStakeShare, 0, len(keyHashes)),
	}
	for _, pkh := range keyHashes {
		stake := stakeByPool[string(pkh.Bytes())]
		vrf, ok := vrfByPool[pkh]
		if !ok {
			// A pool holding snapshot stake with no registration on record
			// cannot be given a VRF key hash, and reporting it with a zero one
			// is no better, since that reads as a real key. So it is left out
			// and the omission is logged rather than inferred.
			//
			// Omitting it costs less than it appears to. Its stake stays in
			// TotalActiveStake, so the reported fractions sum to slightly less
			// than one -- but a caller computing a leadership schedule checks
			// its OWN fraction, which is its stake over that same unchanged
			// total and so is unaffected by another pool being absent.
			//
			// Failing instead would cost far more. An error here does not fail
			// one query: it aborts the LocalStateQuery protocol, the node drops
			// the connection, and cardano-cli reports only a closed bearer --
			// the exact opaque failure operators reported for cardano-cli
			// leadership-schedule. Worse, the unfiltered form of this query
			// covers every pool in the snapshot, so one unregistered pool
			// anywhere on the chain would break leadership-schedule for every
			// operator rather than for the one pool concerned. The same
			// reasoning keeps chainDepStateLabNonce serving a slightly stale
			// value instead of aborting.
			//
			// Also counted on a metric, not just logged: a WARN line is easy to
			// miss in normal operation, and this specific omission is what let
			// a real cross-node comparison against cardano-node go unnoticed
			// until a manual diff was run. A rising or persistently nonzero
			// value here is visible to an operator's existing alerting without
			// one.
			ls.metrics.incPoolStakeDistributionOmittedPool()
			ls.config.Logger.Warn(
				"omitting pool with snapshot stake but no registration",
				"pool", hex.EncodeToString(pkh.Bytes()),
				"stake", stake,
				"epoch", snapshotEpoch,
				"component", "ledger",
			)
			continue
		}
		dist.Pools = append(dist.Pools, PoolStakeShare{
			PoolKeyHash:   pkh,
			Stake:         stake,
			StakeFraction: stakeFraction(stake, totalActiveStake),
			VrfKeyHash:    vrf,
			BlsKey:        blsKeyByPool[string(pkh.Bytes())],
		})
	}
	return dist, nil
}

// delegatedStakeByPool indexes the stake of each snapshot pool that has at
// least one delegator. The snapshot also holds a row for every registered pool
// nobody delegates to, but the reference node builds the pool distribution
// from aggregated delegations intersected with pool parameters, so such a pool
// is absent there rather than present at zero. A pool whose delegators hold no
// lovelace is delegated to and stays in at zero. Undelegated rows carry no
// stake, so dropping them leaves TotalActiveStake unchanged.
func delegatedStakeByPool(
	snapshots []*models.PoolStakeSnapshot,
) map[string]uint64 {
	byPool := make(map[string]uint64, len(snapshots))
	for _, snapshot := range snapshots {
		if snapshot == nil || snapshot.DelegatorCount == 0 {
			continue
		}
		byPool[string(snapshot.PoolKeyHash)] = uint64(snapshot.TotalStake)
	}
	return byPool
}

// snapshotBlsKeys indexes the BLS key state each snapshot row froze. The
// ledger's key state always carries its registration epoch, so a key whose
// row has none is left out rather than reported with an invented epoch.
func snapshotBlsKeys(
	snapshots []*models.PoolStakeSnapshot,
) map[string]*olocalstatequery.BlsKeyState {
	byPool := make(map[string]*olocalstatequery.BlsKeyState)
	for _, snapshot := range snapshots {
		if snapshot == nil || len(snapshot.LeiosKeyPublic) == 0 ||
			snapshot.LeiosKeyRegistrationEpoch == nil {
			continue
		}
		byPool[string(snapshot.PoolKeyHash)] = &olocalstatequery.BlsKeyState{
			Key:          bytes.Clone(snapshot.LeiosKeyPublic),
			RegisteredIn: *snapshot.LeiosKeyRegistrationEpoch,
		}
	}
	return byPool
}

func poolKeyHashesFromStakeByPool(
	stakeByPool map[string]uint64,
) ([]lcommon.PoolKeyHash, error) {
	keyHashes := make([]lcommon.PoolKeyHash, 0, len(stakeByPool))
	for hash := range stakeByPool {
		keyHash, err := lcommon.NewBlake2b224Checked([]byte(hash))
		if err != nil {
			return nil, fmt.Errorf(
				"pool stake distribution snapshot pool key: %w",
				err,
			)
		}
		keyHashes = append(keyHashes, lcommon.PoolKeyHash(keyHash))
	}
	return keyHashes, nil
}

// stakeFraction expresses a pool's share of the active stake. A snapshot with
// no stake at all — which is the state a chain is in before its first snapshot
// is taken — yields zero rather than dividing by it.
func stakeFraction(stake, total uint64) *cbor.Rat {
	if total == 0 {
		return &cbor.Rat{Rat: big.NewRat(0, 1)}
	}
	return &cbor.Rat{
		Rat: new(big.Rat).SetFrac(
			new(big.Int).SetUint64(stake),
			new(big.Int).SetUint64(total),
		),
	}
}

// electingPoolVrfKeyHashes resolves, per pool, the VRF key hash header
// validation holds a block from that pool at slot to
// (electingVrfKeyHashAtSlot). A pool with no registration is absent from the
// result.
//
// A pool whose registration history cannot place the electing snapshot's key,
// and a pool without a snapshot row while no epoch is known yet (so no
// re-registration can be pending), is reported with its latest registration
// instead: omitting it would hide a registered pool from every caller.
func (ls *LedgerState) electingPoolVrfKeyHashes(
	ctx context.Context,
	keyHashes []lcommon.PoolKeyHash,
	slot, epochId uint64,
	txn ledgerdb.Txn,
) (map[lcommon.PoolKeyHash]ledger.Blake2b256, error) {
	out := make(map[lcommon.PoolKeyHash]ledger.Blake2b256, len(keyHashes))
	if len(keyHashes) == 0 {
		return out, nil
	}
	epochCache := ls.epochCacheSnapshot()
	fromSnapshot, err := ls.electingSnapshotVrfKeyHashes(
		slot, epochId, epochCache, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("pool stake distribution: %w", err)
	}
	var latest []lcommon.PoolKeyHash
	for _, pkh := range keyHashes {
		if vrf, ok := fromSnapshot[pkh]; ok {
			out[pkh] = vrf
			continue
		}
		vrf, ok, err := ls.electingVrfKeyHashAtSlot(
			ctx, pkh, slot, epochId, epochCache, txn,
		)
		switch {
		case errors.Is(err, models.ErrPoolNotFound):
			continue
		case errors.Is(err, errVrfKeyRegistrationHistoryUnavailable),
			errors.Is(err, errEpochCacheEmpty):
			latest = append(latest, pkh)
			continue
		case err != nil:
			return nil, fmt.Errorf("pool stake distribution: %w", err)
		}
		if ok {
			out[pkh] = ledger.Blake2b256(vrf)
		}
	}
	if len(latest) > 0 {
		fallback, err := ls.poolVrfKeyHashes(ctx, latest, nil, txn)
		if err != nil {
			return nil, err
		}
		maps.Copy(out, fallback)
	}
	return out, nil
}

// electingSnapshotVrfKeyHashes reads, in one query, the VRF key hashes that
// the snapshot electing slot carries on its own rows. It selects the snapshot
// the way electingVrfKeyHashAtSlot does and keeps only the rows that function
// would answer from directly (a capture slot and a well-formed key), so a
// pool missing here is resolved per pool with the same result. Without the
// bulk read an unfiltered distribution costs one snapshot query per pool.
func (ls *LedgerState) electingSnapshotVrfKeyHashes(
	slot, epochId uint64,
	epochCache []models.Epoch,
	txn ledgerdb.Txn,
) (map[lcommon.PoolKeyHash]ledger.Blake2b256, error) {
	snapEpoch := epochId
	kind := models.PoolStakeSnapshotTypeActive
	if slot == 0 || slot != ls.mithrilLedgerSlot {
		useImportedActive, err := ls.shouldUseImportedActivePoolDistributionAtSlot(
			slot, epochId, epochCache,
		)
		if err != nil {
			return nil, nil //nolint:nilerr // reported per pool below
		}
		if !useImportedActive {
			snapEpoch = leaderStakeSnapshotEpochInCache(epochId, epochCache)
			kind = models.PoolStakeSnapshotTypeMark
		}
	}
	rows, err := ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		snapEpoch, kind, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("read electing snapshot VRF keys: %w", err)
	}
	out := make(map[lcommon.PoolKeyHash]ledger.Blake2b256, len(rows))
	for _, row := range rows {
		if row == nil || row.CapturedSlot == 0 ||
			len(row.PoolKeyHash) != len(lcommon.PoolKeyHash{}) ||
			len(row.VrfKeyHash) != len(ledger.Blake2b256{}) {
			continue
		}
		out[lcommon.PoolKeyHash(row.PoolKeyHash)] = ledger.Blake2b256(
			row.VrfKeyHash,
		)
	}
	return out, nil
}

// poolVrfKeyHashes looks up the VRF key hash each pool was registered with,
// from the pool registrations rather than the electing snapshot. It serves a
// pinned GetStakeDistribution, whose stake is reconstructed from delegation
// state at asOfSlot, so each pool is paired with the key registered at that
// slot (registeredPoolVrfKeyHashAsOfSlot). A nil asOfSlot resolves the latest
// registration (registeredPoolVrfKeyHash). Callers reporting the key a block
// must carry use electingPoolVrfKeyHashes instead.
func (ls *LedgerState) poolVrfKeyHashes(
	ctx context.Context,
	keyHashes []lcommon.PoolKeyHash,
	asOfSlot *uint64,
	txn ledgerdb.Txn,
) (map[lcommon.PoolKeyHash]ledger.Blake2b256, error) {
	out := make(map[lcommon.PoolKeyHash]ledger.Blake2b256, len(keyHashes))
	if len(keyHashes) == 0 {
		return out, nil
	}
	pools, err := ls.ledgerDB().GetPools(ctx, keyHashes, txn)
	if err != nil {
		return nil, err
	}
	for _, pool := range pools {
		var vrfKeyHash lcommon.Blake2b256
		var ok bool
		var err error
		if asOfSlot != nil {
			vrfKeyHash, ok, err = registeredPoolVrfKeyHashAsOfSlot(
				&pool,
				*asOfSlot,
			)
		} else {
			vrfKeyHash, ok, err = registeredPoolVrfKeyHash(&pool)
		}
		if err != nil {
			return nil, fmt.Errorf("pool stake distribution: %w", err)
		}
		if !ok {
			continue
		}
		poolKeyHash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
		if err != nil {
			return nil, fmt.Errorf(
				"pool stake distribution registered pool key: %w",
				err,
			)
		}
		pkh := lcommon.PoolKeyHash(poolKeyHash)
		out[pkh] = ledger.Blake2b256(vrfKeyHash)
	}
	return out, nil
}
