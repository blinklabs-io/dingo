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

package koiosparity

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// DingoEpochData holds epoch-level aggregates read directly from Dingo's database.
type DingoEpochData struct {
	TotalActiveStake string // lovelace decimal string (matches Koios format)
	// TotalPoolCount is epoch_summary.total_pool_count: the number of pools
	// in the distribution the mark pool_stake_snapshot rows for this epoch
	// were written from (rotation.go sets both from the same
	// StakeDistribution), so it is how many of those rows must be readable
	// for the set to be complete. Deliberately not RewardSnapshot's
	// TotalPoolCount, which counts the reduced reward distribution with
	// degraded pools already excluded.
	TotalPoolCount uint64
	// BoundarySlot is epoch_summary.boundary_slot: the slot the epoch
	// transition into this epoch resolved ledger state at. It is the slot
	// GetPoolsRetiredByEpoch resolves each pool's latest certificate as of,
	// so the departure question is answered against the same point in the
	// chain the epoch's own pool set was captured at. Zero when the row
	// predates the column or was never stamped, which reads as "no boundary
	// to resolve against" rather than slot 0.
	BoundarySlot uint64
	Fees         string // lovelace decimal string; empty when reward_ada_pots row absent
	// TotalRewards is reward_ada_pots.rewards for this epoch alone: a fresh
	// per-epoch FLOW value (rewards.Result.TotalRewardPot, overwritten every
	// epoch — see ledger/epochengine/reward_calculation.go, where each round
	// writes it, and ledger/rewards/rewards.go's Pots type, which carries no "rewards" field
	// forward between epochs). Koios's /totals.reward, by contrast, is a
	// monotonically increasing cumulative accumulator (verified against live
	// preview data — see CompareEpochTotals), not a per-epoch snapshot. Since
	// Dingo has no stored aggregate matching that cumulative quantity, and this
	// checker does not compute cross-epoch aggregates on Dingo's behalf (that
	// belongs in Dingo's own schema, not the checker), TotalRewards is kept for
	// reference only and is not compared against /totals.reward.
	TotalRewards string // lovelace decimal string from reward_ada_pots.rewards; empty when absent
	Treasury     string // lovelace decimal string from reward_ada_pots.treasury; empty when absent
	Reserves     string // lovelace decimal string from reward_ada_pots.reserves; empty when absent

	// RewardAdaPotsPresent distinguishes "no reward_ada_pots row for this
	// epoch" from "row exists with legitimately empty/zero values" — an empty
	// Fees/TotalRewards/Treasury/Reserves string is not itself a reliable
	// missing-data signal. On live chainsync, epoch_summary.SnapshotReady is
	// only ever set true after reward_ada_pots is written in the same
	// transaction (see ledger/chainsync.go's processEpochRollover), so the two
	// should always agree; a bootstrap-from-snapshot import, however, can set
	// SnapshotReady=true without ever writing reward_ada_pots for that epoch,
	// which is exactly the case this flag lets the comparer detect instead of
	// silently skipping the treasury/reserves/fees comparison.
	RewardAdaPotsPresent bool
}

// DingoRewardSnapshotSummary holds the reward_snapshot completeness fields
// checkEpoch's paramEpochPositiveStakeProven route needs. See
// GetRewardSnapshot on RewardParitySource for what the two fields prove.
type DingoRewardSnapshotSummary struct {
	// TotalPoolCount is reward_snapshot.total_pool_count: the number of
	// pools reward_pool_input actually holds rows for at this epoch boundary
	// -- the reduced, positive-stake set rewardStakeDistribution and any
	// degraded-registration exclusion left behind (rotation.go's
	// buildRewardStateInputs) -- unlike epoch_summary.TotalPoolCount, which
	// counts every delegated pool regardless of stake and can never equal
	// this on a network with any zero-stake-but-delegated pool.
	TotalPoolCount uint64
	// ExcludedActiveStake is reward_snapshot.excluded_active_stake: nonzero
	// when a degraded pool's stake was excluded from reward_pool_input.
	// ExcludedActiveStakeKnown is false for a snapshot
	// captured before that tracking existed, meaning "unknown", not "known
	// zero" -- see models.RewardSnapshot.ExcludedActiveStake's doc comment.
	// A caller must treat unknown the same as nonzero: proving completeness
	// from TotalPoolCount alone would silently re-admit the degraded-pool gap.
	ExcludedActiveStake      uint64
	ExcludedActiveStakeKnown bool
}

// DingoPoolEpochData holds per-pool reward-input data assembled for one Koios
// reporting epoch. It is built from up to three separate Dingo rows spread
// across two different reward_pool_input epochs plus one reward_pool_output
// epoch — see GetPoolEpochDataMap's doc comment and README.md's "Epoch
// alignment" section for the full derivation of why a
// single same-numbered row cannot supply every field.
type DingoPoolEpochData struct {
	// StakePresent distinguishes "no reward_pool_input row yet at the 'stake
	// epoch' (K-1)" from "row exists with legitimately zero/empty
	// DelegatedStake/DelegatorCount" — mirrors ParamsPresent/
	// MemberRewardPresent below. Without this flag a pool present only in
	// the param-epoch or output query (e.g. a freshly registered pool whose
	// stake-epoch row hasn't landed yet) would get a bare zero-value stub
	// from GetPoolEpochDataMap, and ComparePoolEpoch would compare that zero
	// against Koios's real figures as a false value_mismatch instead of
	// reporting the row as genuinely missing. See ComparePoolEpoch, which
	// must never silently treat StakePresent == false as a comparison pass.
	StakePresent bool
	// DelegatedStake/DelegatorCount/FixedCost/Margin come from
	// reward_pool_input at the "stake epoch" (Koios epoch K's K-1): the mark
	// stake distribution Praos actually used as K's active-stake/
	// reward-calculation basis. A mark snapshot records the pool parameters
	// as of its own boundary, and those are the ones in force for the epoch
	// that snapshot is the basis for, so cost and margin align here rather
	// than with BlocksProduced at the param epoch.
	DelegatedStake string // lovelace decimal string
	DelegatorCount uint64
	FixedCost      string // lovelace decimal string (reward_pool_input.cost)
	Margin         string // rational string (e.g. "1/10"); empty when null

	// ParamsPresent distinguishes "no reward_pool_input row yet at the
	// 'param epoch' (K+1)" from "row exists with a legitimately zero
	// BlocksProduced" — see ComparePoolEpoch, which must never silently
	// treat the former as a comparison pass. It covers BlocksProduced only;
	// FixedCost/Margin presence follows StakePresent.
	ParamsPresent bool
	// BlocksProduced comes from reward_pool_input at the "param epoch"
	// (K+1): that row's BlocksProduced describes the epoch immediately
	// before it (K), because buildRewardStateInputs
	// (ledger/snapshot/rotation.go) stamps it from evt.PreviousEpoch at
	// capture time, not from the row's own Epoch.
	BlocksProduced uint64

	// MemberRewardPresent distinguishes "no reward_pool_output row yet at the
	// stake epoch (K-1)" — reward calculation not finished for this
	// pool/epoch — from "row exists with a genuinely empty/zero
	// MemberRewardTotal". See CompareMemberRewards: neither absence may be
	// silently treated as a comparison pass.
	MemberRewardPresent bool
	// MemberRewardTotal is reward_pool_output.member_reward_total (lovelace
	// decimal string) at the stake epoch (K-1) — reward_pool_output and the
	// reward_pool_input row it was computed alongside always share the same
	// Epoch value in Dingo's schema (see reward_calculation.go's
	// StakeRewardEpochsForNewEpoch: both are read/written at
	// epochs.snapshot).
	MemberRewardTotal string
	// PoolUnspendable is reward_pool_output.unspendable at the stake epoch:
	// every reward the calculation attributed to this pool and the ledger
	// then withheld, member and leader alike. Zero is the case that makes
	// MemberRewardTotal usable as the comparable quantity on its own — with
	// nothing withheld, the pool's member total is its spendable member total
	// by construction.
	PoolUnspendable uint64

	// SpendableMemberRewardPresent reports that reward_account_output rows
	// exist for the stake epoch at all, which is what makes a per-pool
	// spendable sum meaningful: a pool with no rows then genuinely earned no
	// spendable member reward, rather than the table having been pruned out
	// from under the read (the IndexerDB keeps every epoch's rows; the
	// LedgerDB keeps only its reward window).
	SpendableMemberRewardPresent bool
	// SpendableMemberRewardTotal is the sum of reward_account_output.amount
	// over the stake epoch's member rows the ledger actually credits —
	// spendable and not guarded by CIP-0163 expiry, the same pair
	// ApplyStakeRewards tests before crediting. It is compared with the sum of
	// Koios's per-account member reward rows for the pool (CompareMemberRewards),
	// not with pool_history.member_rewards, which is a cached total that can
	// include rewards the ledger forfeited.
	//
	// reward_pool_output.member_reward_total is deliberately not that
	// quantity: Result.addReward (ledger/rewards/rewards.go) accumulates it
	// from every member reward the calculation produced, spendable or not, so
	// the two differ by exactly the pool's unspendable member rewards — a
	// reward computed for a credential the ledger correctly never credits.
	// Comparing it against the credited rewards reported a value_mismatch for
	// any pool holding one, against a ledger that was right.
	//
	// Subtracting reward_pool_output.unspendable from member_reward_total
	// would not be equivalent: that column accumulates unspendable leader
	// rewards too.
	SpendableMemberRewardTotal string

	// RewardsPending reports that the node has NOT yet reached the boundary at
	// which this stake epoch's rewards are applied, taken from the tip and
	// reward_pool_output.boundary_slot — or, for a pool with no
	// reward_pool_output row yet, from the start slot of the epoch the rewards
	// are applied into.
	//
	// Before that boundary the per-account spendable flags are provisional: a
	// reward computed for a credential that deregisters in the meantime is
	// still marked spendable, and only the application flips it. Koios reports
	// rewards that were actually distributed, so comparing earlier makes Dingo
	// read high by the forfeitures that have not happened yet. A
	// difference before the boundary is a timing statement, not a divergence.
	//
	// The sense is deliberately negative so the zero value compares strictly.
	// A source that cannot establish the boundary must not silently downgrade
	// a real divergence to a lag; reporting a spurious mismatch is safer than
	// hiding a true one.
	RewardsPending bool
}

const rewardTypeMember = "member"

// StakeAddressFromCredential converts a reward-account credential — as
// stored on models.RewardAccountOutput/RewardStakeInput (StakingKey +
// CredentialTag) — to its bech32 stake address ("stake1…"/"stake_test1…").
// credentialTag must be one of models.CredentialTagFromUint64's two values:
// 0 (key hash) or 1 (script hash); see that function's doc comment for the
// 0/1 meaning.
//
// network selects the address network ID: mainnet encodes
// lcommon.AddressNetworkMainnet and preview/preprod encode
// lcommon.AddressNetworkTestnet; any other network is an error. This mirrors
// api/blockfrost/adapter.go's stakeAddressFromCredential exactly (same
// lcommon.NewAddressFromParts call with paymentAddr=nil), reimplemented here
// rather than imported: the api package is a much larger dependency edge
// (importing it would pull the whole Blockfrost adapter surface into
// koiosparity) for one 12-line helper, and koios-parity must not gain an HTTP
// client for the Dingo side of any comparison regardless of the underlying
// address logic being identical. See README.md's direct-storage invariant.
func StakeAddressFromCredential(
	network string,
	stakingKey []byte,
	credentialTag uint8,
) (string, error) {
	var networkID uint8
	switch network {
	case "mainnet":
		networkID = lcommon.AddressNetworkMainnet
	case "preview", "preprod":
		networkID = lcommon.AddressNetworkTestnet
	default:
		return "", fmt.Errorf(
			"unsupported network %q for stake address",
			network,
		)
	}
	addrType := uint8(lcommon.AddressTypeNoneKey)
	switch credentialTag {
	case 0:
		// key hash; addrType already set above.
	case 1:
		addrType = lcommon.AddressTypeNoneScript
	default:
		return "", fmt.Errorf(
			"unsupported stake credential tag: %d",
			credentialTag,
		)
	}
	addr, err := lcommon.NewAddressFromParts(
		addrType,
		networkID,
		nil,
		stakingKey,
	)
	if err != nil {
		return "", fmt.Errorf("build stake address: %w", err)
	}
	return addr.String(), nil
}

// PoolKeyHashHex converts a pool bech32 ID ("pool1…") to its lower-hex
// 28-byte key hash. The hex string matches the keys in GetPoolEpochDataMap.
func PoolKeyHashHex(bech32 string) (string, error) {
	poolID, err := lcommon.NewPoolIdFromBech32(bech32)
	if err != nil {
		return "", fmt.Errorf("decode pool bech32 %q: %w", bech32, err)
	}
	return hex.EncodeToString(poolID[:]), nil
}

// PoolKeyHashHexToBech32 is the inverse of PoolKeyHashHex: it converts a
// lower-hex 28-byte pool key hash (as returned by GetPoolEpochDataMap) back
// to a bech32 "pool1…" string. Used so pool_only_dingo mismatches store a
// bech32 value in PoolBech32 rather than a raw hex string.
func PoolKeyHashHexToBech32(keyHex string) (string, error) {
	b, err := hex.DecodeString(keyHex)
	if err != nil {
		return "", fmt.Errorf("decode hex pool key hash %q: %w", keyHex, err)
	}
	if len(b) != 28 {
		return "", fmt.Errorf(
			"pool key hash: expected 28 bytes, got %d",
			len(b),
		)
	}
	var pid lcommon.PoolId
	copy(pid[:], b)
	return pid.String(), nil
}

// RewardParitySource is the read-only view of Dingo's committed reward state
// that the parity checker needs, independent of how that view is obtained.
//
// DatabaseSource implements it by reading the live node database through its
// typed stores — the in-process observer's narrow "reward-parity source"
// adapter,
// built entirely from already-committed reward-calculation state
// (reward_pool_input, reward_pool_output, reward_stake_input,
// reward_account_output, epoch_summary, reward_ada_pots) with no export, no
// second Dingo sync, and no new permanent parity-only table.
//
// CheckEpoch operates against this interface, keeping comparison logic
// independent of DatabaseSource's typed-store implementation.
//
// GetRewardAccountOutputs is included even though today's comparisons
// (compare.go) are pool-level only — the per-account exact-parity comparison
// needs the full committed per-account view, and this interface is the
// place that decision has to be made once, so a later per-account comparison
// does not need a second, incompatible source
// abstraction.
type RewardParitySource interface {
	// GetLatestEpoch returns the highest epoch number Dingo has committed an
	// epoch_summary row for (the node's own current/most-recent epoch, not
	// necessarily "safely closed" — callers needing a closed epoch should
	// use GetLatestEpoch()-1 or the epoch named by an
	// event.EpochTransitionEvent's PreviousEpoch field instead).
	GetLatestEpoch(ctx context.Context) (uint64, error)
	// GetEpochData returns epoch-level aggregates for the given epoch, or
	// nil, nil when Dingo has not yet recorded a ready epoch_summary row for
	// it.
	GetEpochData(ctx context.Context, epoch uint64) (*DingoEpochData, error)
	// GetPoolEpochDataMap returns per-pool reward data assembled for Koios
	// reporting epoch koiosEpoch — see DatabaseSource.GetPoolEpochDataMap's doc
	// comment for the stakeEpoch/paramEpoch derivation every implementation
	// must honor identically.
	GetPoolEpochDataMap(
		ctx context.Context,
		stakeEpoch, paramEpoch uint64,
	) (map[string]*DingoPoolEpochData, error)
	// GetPoolStakeSnapshotMembers returns the set of pool key hashes (hex)
	// present in the mark pool_stake_snapshot for epoch, which is written on
	// every epoch transition regardless of reward-input availability (see
	// ledger/snapshot/rotation.go's saveSnapshotInTxn). It is therefore the
	// per-pool evidence of whether a pool was still in the pool set at that
	// epoch, which epoch_summary.SnapshotReady cannot provide: that flag is
	// epoch-level and is set even when the whole reward-input bundle was
	// skipped, and buildRewardStateInputs deliberately omits a degraded
	// active pool from reward_pool_input while keeping it here.
	GetPoolStakeSnapshotMembers(
		ctx context.Context,
		epoch uint64,
	) (map[string]struct{}, error)
	// GetPoolsRetiredByEpoch returns the set of pool key hashes (hex) whose
	// effective retirement, resolved as of boundarySlot, takes effect at or
	// before epoch. It is the second, independent route to the departure
	// proof GetPoolStakeSnapshotMembers provides: pool_stake_snapshot is
	// pruned to currentEpoch-3, while pool_registration/pool_retirement are
	// retained for the life of the database, so an observer trailing the
	// node has only this one left.
	//
	// Membership in this set is positive per-pool evidence rather than
	// absence from a set, so it needs no completeness argument. Both
	// implementations must apply the same cancellation rule
	// MetadataStore.GetPoolKeyHashesRetiredByEpoch documents: a registration
	// filed after the retirement puts the pool back, and treating a bare
	// "retirement certificate exists" as departure would downgrade a real
	// missing-input ERROR to informational.
	GetPoolsRetiredByEpoch(
		ctx context.Context,
		epoch uint64,
		boundarySlot uint64,
	) (map[string]struct{}, error)
	// GetRewardSnapshot returns the mark reward_snapshot completeness fields
	// for epoch, or nil, nil when no such row exists. checkEpoch uses it to
	// prove the K+1 reward-input set is the network's complete
	// positive-stake pool set: reward_snapshot.TotalPoolCount
	// is written by ledger/snapshot/rotation.go's buildRewardStateInputs
	// from exactly the set reward_pool_input holds rows for, unlike
	// epoch_summary.TotalPoolCount (GetEpochData/DingoEpochData), which
	// counts every delegated pool regardless of stake. reward_snapshot rows
	// are retained for the life of the database (never pruned by
	// Manager.cleanupOldSnapshots), so this proof survives the same
	// snapshot-retention window that closes GetPoolStakeSnapshotMembers for
	// a trailing observer.
	GetRewardSnapshot(
		ctx context.Context,
		epoch uint64,
	) (*DingoRewardSnapshotSummary, error)
	// GetProtocolParams returns the protocol parameters in force for epoch,
	// resolved from the `pparams` row that actually applies to it and
	// decoded as the era the `epoch` table records for that epoch — see
	// DatabaseSource.GetProtocolParams for why neither the epoch nor the era can be
	// matched naively. Returns nil, nil when no row resolves, which the
	// comparison reports rather than treating as nothing to compare.
	GetProtocolParams(
		ctx context.Context,
		epoch uint64,
	) (*DingoProtocolParams, error)
	// GetRewardAccountOutputs returns every per-account reward calculation
	// output row Dingo committed for epoch. Not yet consumed by any
	// comparison (that belongs to the per-account comparison); exposed now so
	// the source abstraction does not have to be revisited to add it later.
	GetRewardAccountOutputs(
		ctx context.Context,
		epoch uint64,
	) ([]*models.RewardAccountOutput, error)
	// GetProposalDepositRefunds returns the governance proposal deposits that
	// were credited to a reward account when epoch refundEpoch began: those of
	// proposals enacted or dropped at that boundary whose return account was
	// registered. A deposit returned to the treasury because the account was
	// not registered is absent, as it is from Koios's proposal_refund rows.
	// Koios reporting epoch K pairs with refundEpoch K+1: Koios files a
	// credit made at the K to K+1 boundary under earned_epoch K. See
	// ProposalDepositRefunds.Pending for when the result is still incomplete.
	GetProposalDepositRefunds(
		ctx context.Context,
		refundEpoch uint64,
	) (ProposalDepositRefunds, error)
	// GetEarliestAvailableEpoch returns the earliest Koios reporting epoch
	// this node could plausibly have genuine, locally computed
	// reward-calculation state for, derived from its own Mithril bootstrap
	// boundary. A Mithril-bootstrapped node has no ledger
	// history before that boundary by construction — epochs 0-1 are not the
	// only ones that can never have local data; every epoch through the
	// bootstrap boundary itself is in the same position, regardless of
	// whether Koios (which has full protocol history) has real reference
	// data for them.
	//
	// ok is false when no Mithril boundary is recorded at all (a
	// non-Mithril, genesis-synced node), and when a recorded boundary slot
	// falls inside no epoch the node's own epoch table describes, which
	// names no epoch to bound against — callers must then apply no lower
	// bound beyond the existing preStakingThroughEpoch floor, leaving
	// behavior exactly as it was before this method existed. A boundary
	// that is recorded but unreadable, empty, or otherwise malformed is an
	// error, not ok = false. When ok is true, epoch is the
	// first Koios reporting epoch a caller should ever attempt to compare;
	// every epoch below it should be treated the same way a pre-staking
	// epoch is treated today (a recorded PASS with nothing compared, not a
	// hard mismatch).
	GetEarliestAvailableEpoch(
		ctx context.Context,
	) (epoch uint64, ok bool, err error)
}

var _ RewardParitySource = (*DatabaseSource)(nil)

// DatabaseSource is the in-process reward-parity source: it reads
// Dingo's committed reward-calculation state directly from a live, running
// *database.Database via read-only transactions against the existing
// MetadataStore accessors (GetEpochSummary, GetRewardAdaPots,
// GetRewardPoolInputs, GetRewardPoolOutputs, GetRewardAccountOutputs) — the
// same tables reward_calculation.go/ledger/snapshot's rotation.go already
// populate at every epoch boundary. It opens no second database connection,
// requires no export step, and adds no new table.
//
// Retention: the LedgerDB keeps reward_pool_output, reward_account_output,
// reward_stake_input and pool_stake_snapshot only for the window
// snapshot.RewardStateRetainedFrom names. Reward history older than that is
// API data, held by the IndexerDB. A source built with WithIndexerDB reads
// the reward state from the IndexerDB and can compare any epoch. A source
// reading the ledger alone reports the window through RewardStateRetainedFrom,
// and the check records an epoch whose stake epoch lies below it as
// NOT_CHECKED rather than reading the absent rows as a mismatch.
type DatabaseSource struct {
	db *database.Database
	// ldb is the LedgerDB the ledger state reads go through, so they see
	// what the ledger sees: the live UTxO set's answer in set mode.
	ldb ledgerdb.LedgerDB
	// rewards is what the reward state reads go through: ldb, or the
	// IndexerDB set by WithIndexerDB.
	rewards ledgerdb.LedgerDB
	// history is the database the transaction sample reads: db itself, or
	// the IndexerDB set by WithIndexerDB.
	history *database.Database
	// historyTrails records that history and rewards are filled behind db,
	// so a closed epoch is read only once history's tip covers it.
	historyTrails bool
	// retainedFrom is the highest LedgerDB retention floor read so far. A
	// rollback can move the tip back across a boundary, but it restores no
	// pruned rows, so the floor never moves down.
	retainedFrom atomic.Uint64
}

// NewDatabaseSource wraps an already-open, in-process *database.Database as
// a RewardParitySource. db must not be nil.
func NewDatabaseSource(db *database.Database) (*DatabaseSource, error) {
	if db == nil {
		return nil, errors.New(
			"koiosparity: DatabaseSource requires a non-nil database",
		)
	}
	return NewDatabaseSourceWithLedgerDB(db, dbadapter.New(db))
}

// NewDatabaseSourceWithLedgerDB is NewDatabaseSource reading ledger state
// through ldb, the LedgerDB the node's ledger reads through, rather than the
// metadata store directly. Neither may be nil.
func NewDatabaseSourceWithLedgerDB(
	db *database.Database,
	ldb ledgerdb.LedgerDB,
) (*DatabaseSource, error) {
	if db == nil || ldb == nil {
		return nil, errors.New(
			"koiosparity: DatabaseSource requires a non-nil database and LedgerDB",
		)
	}
	return &DatabaseSource{db: db, ldb: ldb, rewards: ldb, history: db}, nil
}

// WithIndexerDB makes the reward state and transaction sample reads go to
// indexer, the IndexerDB of an API node, which holds them for every epoch;
// the LedgerDB keeps the reward state only for its own window and holds no
// transaction history. Reads of current ledger state (tip, epochs, protocol
// parameters, pool certificates, governance) stay on the ledger. The
// IndexerDB is filled asynchronously, so a read of an epoch its tip has not
// passed is ErrRewardHistoryPending or ErrTransactionHistoryPending. A nil
// indexer leaves the source unchanged.
func (s *DatabaseSource) WithIndexerDB(
	indexer *database.Database,
) *DatabaseSource {
	if indexer == nil {
		return s
	}
	s.history = indexer
	s.rewards = dbadapter.New(indexer)
	s.historyTrails = true
	return s
}

// ErrRewardHistoryPending reports that the IndexerDB the reward state reads
// has not applied the boundary that closes the epoch yet. The observer defers
// the epoch (Observer.deferForHistory) rather than failing it.
var ErrRewardHistoryPending = errors.New(
	"koiosparity: reward history has not reached the end of the epoch",
)

// RewardStateRetainedFrom returns the first stake epoch whose reward outputs
// the source still holds. bounded is false for a source reading the
// IndexerDB, which holds every epoch. Otherwise the floor follows the
// ledger's tip, which is never behind the boundary the LedgerDB last pruned
// at, so every epoch at or above the floor is still held.
func (s *DatabaseSource) RewardStateRetainedFrom(
	ctx context.Context,
) (epoch uint64, bounded bool, err error) {
	if s.historyTrails {
		return 0, false, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	txn := s.ldb.Begin(ctx, false)
	defer txn.Release()
	tip, err := s.ldb.GetTip(txn)
	if err != nil {
		return 0, false, fmt.Errorf("tip lookup: %w", err)
	}
	if len(tip.Point.Hash) > 0 {
		tipEpoch, err := s.ldb.GetEpochBySlot(tip.Point.Slot, txn)
		if err != nil {
			return 0, false, fmt.Errorf(
				"epoch for tip slot %d: %w", tip.Point.Slot, err,
			)
		}
		if tipEpoch != nil {
			floor := snapshot.RewardStateRetainedFrom(tipEpoch.EpochId)
			for {
				prev := s.retainedFrom.Load()
				if floor <= prev ||
					s.retainedFrom.CompareAndSwap(prev, floor) {
					break
				}
			}
		}
	}
	return s.retainedFrom.Load(), true, nil
}

// rewardHistoryReady returns ErrRewardHistoryPending until the IndexerDB the
// reward state reads has applied the boundary into the epoch after epoch:
// the reward inputs a check of epoch reads are captured there.
func (s *DatabaseSource) rewardHistoryReady(
	ctx context.Context,
	epoch uint64,
) error {
	if !s.historyTrails {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ltxn := s.ldb.Begin(ctx, false)
	defer ltxn.Release()
	next, err := s.ldb.GetEpoch(epoch+1, ltxn)
	if err != nil {
		return fmt.Errorf("epoch lookup %d: %w", epoch+1, err)
	}
	if next == nil {
		return fmt.Errorf(
			"%w: epoch %d has not closed", ErrRewardHistoryPending, epoch,
		)
	}
	txn := s.history.Transaction(ctx, false)
	defer txn.Release()
	tip, err := s.history.GetTip(txn)
	if err != nil {
		return fmt.Errorf("epoch %d reward history tip: %w", epoch, err)
	}
	if len(tip.Point.Hash) == 0 || tip.Point.Slot < next.StartSlot {
		return fmt.Errorf(
			"%w: epoch %d closes at slot %d, reward history tip is at slot %d",
			ErrRewardHistoryPending,
			epoch, next.StartSlot, tip.Point.Slot,
		)
	}
	return nil
}

// GetLatestEpoch returns the highest epoch number Dingo has committed an
// epoch_summary row for.
func (s *DatabaseSource) GetLatestEpoch(ctx context.Context) (uint64, error) {
	// database.Txn/the metadata store's MetadataStore accessors take no
	// context.Context of their own (types.Txn is Commit/Rollback only, and
	// every GetX(..., types.Txn) signature in
	// database/plugin/metadata/store.go is context-free) — there is no
	// context-aware transaction/accessor option to thread ctx into here, so
	// a query already in flight cannot be interrupted mid-call. What this
	// check does provide: bailing out before opening a new transaction if
	// ctx is already done, so an Observer.Stop-driven shutdown racing this
	// call doesn't start fresh DB work only to discard the result.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	txn := s.ldb.Begin(ctx, false)
	defer txn.Release()
	summary, err := s.ldb.GetLatestEpochSummary(txn)
	if err != nil {
		return 0, fmt.Errorf("get latest epoch summary: %w", err)
	}
	if summary == nil {
		return 0, errors.New("koiosparity: no epoch_summary rows found")
	}
	return summary.Epoch, nil
}

// GetEarliestAvailableEpoch implements RewardParitySource by resolving this
// node's own Mithril bootstrap boundary (the mithril_ledger_slot sync-state
// key mithril/sync_import.go writes at import time, surfaced at the
// database-package level as MithrilTrustBoundarySlotStrict/GetEpochBySlot)
// into the first Koios reporting epoch this node could
// plausibly have genuinely computed local reward state for: one past the
// epoch that slot falls in, since the epoch containing (and every epoch
// before) the boundary slot was inherited from the Mithril snapshot rather
// than computed by this node's own epoch-transition reward calculation.
//
// MithrilTrustBoundarySlotStrict, not MithrilTrustBoundarySlot: a boundary
// that exists but cannot be read or parsed — including one recorded with an
// empty value — must surface as an error here rather than as ok = false,
// which callers apply no bound for. Reading a malformed boundary as an
// absent one would restore the earlier unbounded behavior on exactly the
// node whose boundary could not be confirmed.
func (s *DatabaseSource) GetEarliestAvailableEpoch(
	ctx context.Context,
) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	txn := s.db.Transaction(ctx, false)
	defer txn.Release()
	slot, err := s.db.ImportedLedgerStateBoundarySlotStrict(txn)
	if err != nil {
		return 0, false, fmt.Errorf("mithril trust boundary: %w", err)
	}
	if slot == 0 {
		return 0, false, nil
	}
	ltxn := s.ldb.Begin(ctx, false)
	defer ltxn.Release()
	boundaryEpoch, err := s.ldb.GetEpochBySlot(slot, ltxn)
	if err != nil {
		return 0, false, fmt.Errorf(
			"epoch for mithril boundary slot %d: %w",
			slot,
			err,
		)
	}
	if boundaryEpoch == nil {
		return 0, false, nil
	}
	return boundaryEpoch.EpochId + 1, true, nil
}

// ProposalDepositRefunds is what RewardParitySource.GetProposalDepositRefunds
// read for one refund epoch.
type ProposalDepositRefunds struct {
	Refunds []governance.ProposalDepositRefund
	// Pending reports that the tip has not reached the start of the refund
	// epoch, so the boundary that journals these refunds has not been applied
	// and Refunds is not yet final. It is independent of
	// DingoPoolEpochData.RewardsPending: refunds for Koios earned epoch K are
	// journaled when K+1 begins, a full epoch before the member and leader
	// rewards of the same earned epoch are applied. A missing refund-epoch row
	// reads as pending; an unknown tip leaves it false, so the comparison
	// stays strict rather than downgrading a divergence on incomplete
	// metadata.
	Pending bool
}

// GetProposalDepositRefunds implements RewardParitySource from the proposal
// and reward-credit journal tables the epoch boundary wrote.
func (s *DatabaseSource) GetProposalDepositRefunds(
	ctx context.Context,
	refundEpoch uint64,
) (ProposalDepositRefunds, error) {
	var out ProposalDepositRefunds
	// See GetLatestEpoch's comment on why ctx is only checked up front.
	if err := ctx.Err(); err != nil {
		return out, err
	}
	txn := s.ldb.Begin(ctx, false)
	defer txn.Release()
	tip, err := s.ldb.GetTip(txn)
	if err != nil {
		return out, fmt.Errorf("tip lookup: %w", err)
	}
	// As in GetPoolEpochDataMap, a genuine tip always carries a block hash.
	if len(tip.Point.Hash) > 0 && tip.Point.Slot > 0 {
		epoch, err := s.ldb.GetEpoch(refundEpoch, txn)
		if err != nil {
			return out, fmt.Errorf("epoch lookup %d: %w", refundEpoch, err)
		}
		out.Pending = epoch == nil || tip.Point.Slot < epoch.StartSlot
	}
	proposals, err := s.ldb.GetGovernanceProposalsRefundedAt(
		refundEpoch,
		txn,
	)
	if err != nil {
		return out, fmt.Errorf(
			"governance proposals refunded at epoch %d: %w",
			refundEpoch,
			err,
		)
	}
	var credits []*models.AccountRewardDelta
	for _, slot := range governance.ProposalDepositRefundSlots(
		proposals,
		refundEpoch,
	) {
		slotCredits, err := s.ldb.GetPostSnapshotRewardCreditEvents(
			slot,
			txn,
		)
		if err != nil {
			return out, fmt.Errorf(
				"reward credits at slot %d: %w",
				slot,
				err,
			)
		}
		credits = append(credits, slotCredits...)
	}
	out.Refunds, err = governance.MatchProposalDepositRefunds(
		proposals,
		refundEpoch,
		credits,
	)
	return out, err
}

// GetEpochData returns epoch-level aggregates for the given epoch, or nil,
// nil if Dingo has no ready epoch_summary row for it — see
// RewardParitySource's doc comment.
func (s *DatabaseSource) GetEpochData(
	ctx context.Context,
	epoch uint64,
) (*DingoEpochData, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.rewards.Begin(ctx, false)
	defer txn.Release()

	summary, err := s.rewards.GetEpochSummary(epoch, txn)
	if err != nil {
		return nil, fmt.Errorf("epoch_summary epoch %d: %w", epoch, err)
	}
	if summary == nil || !summary.SnapshotReady {
		// SnapshotReady == false: a partial/placeholder row Dingo will
		// repair later — treat identically to "not yet ready", matching
		// DatabaseSource.GetEpochData.
		return nil, nil
	}

	data := &DingoEpochData{
		TotalActiveStake: strconv.FormatUint(
			uint64(summary.TotalActiveStake),
			10,
		),
		TotalPoolCount: summary.TotalPoolCount,
		BoundarySlot:   summary.BoundarySlot,
	}

	pots, err := s.rewards.GetRewardAdaPots(epoch, txn)
	if err != nil {
		return nil, fmt.Errorf("reward_ada_pots epoch %d: %w", epoch, err)
	}
	if pots != nil {
		data.Fees = strconv.FormatUint(uint64(pots.Fees), 10)
		data.TotalRewards = strconv.FormatUint(uint64(pots.Rewards), 10)
		data.Treasury = strconv.FormatUint(uint64(pots.Treasury), 10)
		data.Reserves = strconv.FormatUint(uint64(pots.Reserves), 10)
		data.RewardAdaPotsPresent = true
	}
	return data, nil
}

// snapshotTypeMark is the pool_stake_snapshot/reward_snapshot type the parity
// comparison reads; Dingo writes the boundary capture under this name.
const snapshotTypeMark = "mark"

// GetPoolStakeSnapshotMembers implements RewardParitySource by reading the
// mark pool_stake_snapshot rows for epoch.
func (s *DatabaseSource) GetPoolStakeSnapshotMembers(
	ctx context.Context,
	epoch uint64,
) (map[string]struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.rewards.Begin(ctx, false)
	defer txn.Release()
	rows, err := s.rewards.GetPoolStakeSnapshotsByEpoch(
		epoch,
		snapshotTypeMark,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"pool_stake_snapshot epoch %d: %w",
			epoch,
			err,
		)
	}
	members := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		members[hex.EncodeToString(row.PoolKeyHash)] = struct{}{}
	}
	return members, nil
}

// GetPoolsRetiredByEpoch implements RewardParitySource through the metadata
// store's own GetPoolKeyHashesRetiredByEpoch, so the in-process observer
// resolves departure from the same query as the metadata store rather than a
// second copy of the certificate-ordering rules.
func (s *DatabaseSource) GetPoolsRetiredByEpoch(
	ctx context.Context,
	epoch uint64,
	boundarySlot uint64,
) (map[string]struct{}, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.ldb.Begin(ctx, false)
	defer txn.Release()
	keyHashes, err := s.ldb.GetPoolKeyHashesRetiredByEpoch(
		epoch,
		boundarySlot,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"pool_retirement through epoch %d: %w",
			epoch,
			err,
		)
	}
	retired := make(map[string]struct{}, len(keyHashes))
	for _, keyHash := range keyHashes {
		retired[hex.EncodeToString(keyHash)] = struct{}{}
	}
	return retired, nil
}

// GetRewardSnapshot implements RewardParitySource by reading the mark
// reward_snapshot row for epoch directly through the metadata store's own
// GetRewardSnapshot -- see RewardParitySource's doc comment for why this
// table, not epoch_summary, is the source of the K+1 completeness proof.
func (s *DatabaseSource) GetRewardSnapshot(
	ctx context.Context,
	epoch uint64,
) (*DingoRewardSnapshotSummary, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.rewards.Begin(ctx, false)
	defer txn.Release()
	row, err := s.rewards.GetRewardSnapshot(
		epoch,
		snapshotTypeMark,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("reward_snapshot epoch %d: %w", epoch, err)
	}
	if row == nil {
		return nil, nil
	}
	out := &DingoRewardSnapshotSummary{
		TotalPoolCount: row.TotalPoolCount,
	}
	if row.ExcludedActiveStake != nil {
		out.ExcludedActiveStake = uint64(*row.ExcludedActiveStake)
		out.ExcludedActiveStakeKnown = true
	}
	return out, nil
}

// GetPoolEpochDataMap returns per-pool reward data assembled for Koios
// reporting epoch K, keyed by pool-key-hash hex. Dingo's reward_pool_input/
// reward_pool_output rows do not use Koios's epoch numbering uniformly across
// fields, so the caller must resolve and pass two distinct Dingo epoch
// numbers rather than K itself:
//
//   - stakeEpoch (K-1): the mark stake distribution actually used as Praos's
//     active-stake/reward-calculation basis for K. reward_pool_input's
//     DelegatedStake/DelegatorCount/Margin/FixedCost and
//     reward_pool_output's MemberRewardTotal are all read at this epoch;
//     ledger/epochengine/reward_calculation.go computes both from the same
//     snapshot, so input and output share one Epoch.
//   - paramEpoch (K+1): reward_pool_input's BlocksProduced is captured onto
//     the row for the epoch *after* the one it describes (see
//     ledger/snapshot/rotation.go's buildRewardStateInputs, which stamps it
//     from evt.PreviousEpoch, not from the row's own Epoch). Only
//     BlocksProduced is read there; Margin/FixedCost are stake-epoch fields.
//
// See koiosStakeEpoch/koiosParamEpoch in check.go and README.md's "Epoch
// alignment" section for the full derivation.
//
// A pool present in only one of the two reward_pool_input reads still gets an
// entry; StakePresent/ParamsPresent/MemberRewardPresent record which pieces
// are available so ComparePoolEpoch never mistakes "not yet computed" for
// "compared and equal". ctx is checked before the reads start.
func (s *DatabaseSource) GetPoolEpochDataMap(
	ctx context.Context,
	stakeEpoch, paramEpoch uint64,
) (map[string]*DingoPoolEpochData, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.rewards.Begin(ctx, false)
	defer txn.Release()

	// The tip decides whether this stake epoch's rewards have been applied
	// yet; see DingoPoolEpochData.RewardsPending. A read failure is reported
	// rather than guessed at, and an empty tip leaves tipKnown false, so the
	// comparison stays strict rather than downgrading a possible divergence on
	// incomplete metadata.
	var tipSlot uint64
	tipKnown := false
	tip, tipErr := s.rewards.GetTip(txn)
	if tipErr != nil {
		return nil, fmt.Errorf("tip lookup: %w", tipErr)
	}
	// GetTip reports sql.ErrNoRows as a zero Tip with a nil error, so a nil
	// error alone would accept slot 0 as a real tip and mark every epoch
	// pending. A genuine tip always carries a block hash.
	if len(tip.Point.Hash) > 0 && tip.Point.Slot > 0 {
		tipSlot = tip.Point.Slot
		tipKnown = true
	}

	epochRewardsPending := false
	if tipKnown {
		applyEpoch, err := s.rewards.GetEpoch(stakeEpoch+3, txn)
		if err != nil {
			return nil, fmt.Errorf(
				"epoch lookup %d: %w", stakeEpoch+3, err,
			)
		}
		if applyEpoch == nil {
			epochRewardsPending = true
		} else {
			epochRewardsPending = tipSlot < applyEpoch.StartSlot
		}
	}

	stakeInputs, err := s.rewards.GetRewardPoolInputs(stakeEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"reward_pool_input stake epoch %d: %w",
			stakeEpoch,
			err,
		)
	}
	m := make(map[string]*DingoPoolEpochData, len(stakeInputs))
	for _, inp := range stakeInputs {
		data := &DingoPoolEpochData{
			StakePresent:   true,
			DelegatedStake: strconv.FormatUint(uint64(inp.DelegatedStake), 10),
			DelegatorCount: inp.DelegatorCount,
			FixedCost:      strconv.FormatUint(uint64(inp.Cost), 10),
		}
		if inp.Margin != nil && inp.Margin.Rat != nil {
			data.Margin = inp.Margin.String()
		}
		m[hex.EncodeToString(inp.PoolKeyHash)] = data
	}

	paramInputs, err := s.rewards.GetRewardPoolInputs(paramEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"reward_pool_input param epoch %d: %w",
			paramEpoch,
			err,
		)
	}
	for _, inp := range paramInputs {
		key := hex.EncodeToString(inp.PoolKeyHash)
		data, ok := m[key]
		if !ok {
			data = &DingoPoolEpochData{}
			m[key] = data
		}
		data.ParamsPresent = true
		if inp.BlocksProduced != nil {
			data.BlocksProduced = *inp.BlocksProduced
		}
	}

	outputs, err := s.rewards.GetRewardPoolOutputs(stakeEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"reward_pool_output epoch %d: %w",
			stakeEpoch,
			err,
		)
	}
	for _, out := range outputs {
		key := hex.EncodeToString(out.PoolKeyHash)
		data, ok := m[key]
		if !ok {
			data = &DingoPoolEpochData{}
			m[key] = data
		}
		data.MemberRewardPresent = true
		data.MemberRewardTotal = strconv.FormatUint(
			uint64(out.MemberRewardTotal),
			10,
		)
		data.PoolUnspendable = uint64(out.Unspendable)
		data.RewardsPending = tipKnown && tipSlot < out.BoundarySlot
	}

	// The comparable member-reward quantity, formed the same way DatabaseSource
	// forms it — see DatabaseSource.GetPoolEpochDataMap for why
	// reward_pool_output.member_reward_total is not it, and why presence is
	// established epoch-wide rather than per pool.
	accountOutputs, err := s.rewards.GetRewardAccountOutputs(
		stakeEpoch,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"reward_account_output epoch %d: %w",
			stakeEpoch,
			err,
		)
	}
	if len(accountOutputs) > 0 {
		totals := make(map[string]uint64, len(m))
		for _, out := range accountOutputs {
			if out == nil || out.RewardType != rewardTypeMember {
				continue
			}
			// ApplyStakeRewards credits a reward only when it is spendable
			// and not guarded by CIP-0163 expiry; anything else was computed
			// and withheld, and Koios never reports it.
			if !out.Spendable || out.Guarded {
				continue
			}
			totals[hex.EncodeToString(out.PoolKeyHash)] += uint64(out.Amount)
		}
		for key, total := range totals {
			data, ok := m[key]
			if !ok {
				data = &DingoPoolEpochData{}
				m[key] = data
			}
			data.SpendableMemberRewardTotal = strconv.FormatUint(total, 10)
		}
		for _, data := range m {
			data.SpendableMemberRewardPresent = true
			if data.SpendableMemberRewardTotal == "" {
				data.SpendableMemberRewardTotal = "0"
			}
		}
	}
	if epochRewardsPending {
		for _, data := range m {
			if !data.MemberRewardPresent {
				data.RewardsPending = true
			}
		}
	}
	return m, nil
}

// GetProtocolParams implements RewardParitySource against the live,
// in-process metadata store. It mirrors DatabaseSource.GetProtocolParams exactly:
// resolve the epoch's era from the `epoch` row first, then let
// MetadataStore.GetPParams pick the latest parameter row at or before the
// epoch within that era (its query is already `epoch <= ? AND era_id = ?`
// ordered newest-first), then decode with that era's decoder. Both reads run
// under one read transaction so a rollover committing between them cannot
// hand back a row whose era disagrees with the era that selected it.
func (s *DatabaseSource) GetProtocolParams(
	ctx context.Context,
	epoch uint64,
) (*DingoProtocolParams, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.ldb.Begin(ctx, false)
	defer txn.Release()

	epochRow, err := s.ldb.GetEpoch(epoch, txn)
	if err != nil {
		return nil, fmt.Errorf("epoch %d: %w", epoch, err)
	}
	if epochRow == nil {
		return nil, nil
	}
	rows, err := s.ldb.GetPParamsRows(epoch, epochRow.EraId, txn)
	if err != nil {
		return nil, fmt.Errorf("pparams epoch %d: %w", epoch, err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	out, err := decodeProtocolParams(
		rows[0].Cbor,
		epochRow.EraId,
		rows[0].Epoch,
	)
	if err != nil {
		return nil, err
	}
	// See isSyntheticV2CostModel's doc comment:
	// the durable cleared-epoch marker is the same one
	// ledger.queryShelleyCurrentProtocolParams reads for its own historical
	// path, read here directly via the database package rather than
	// a separate raw-SQL copy since this source already holds a
	// live *database.Database.
	syncTxn := s.db.Transaction(ctx, false)
	defer syncTxn.Release()
	clearedEpoch, cleared, err := database.SyntheticV2CostModelClearedEpoch(
		s.db, syncTxn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"synthetic v2 cost model cleared epoch: %w", err,
		)
	}
	v2, hasV2 := out.CostModels["PlutusV2"]
	out.SyntheticV2CostModel = isSyntheticV2CostModel(
		v2, hasV2, epoch, clearedEpoch, cleared,
	)
	return out, nil
}

// GetRewardAccountOutputs returns every per-account reward calculation
// output row Dingo committed for epoch, straight from reward_account_output
// — the same committed state the per-account comparison will consume.
func (s *DatabaseSource) GetRewardAccountOutputs(
	ctx context.Context,
	epoch uint64,
) ([]*models.RewardAccountOutput, error) {
	// See GetLatestEpoch's comment: no context-aware transaction/accessor
	// exists to thread ctx into further, so this only guards against
	// starting new work after ctx is already done.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txn := s.rewards.Begin(ctx, false)
	defer txn.Release()
	rows, err := s.rewards.GetRewardAccountOutputs(epoch, txn)
	if err != nil {
		return nil, fmt.Errorf("reward_account_output epoch %d: %w", epoch, err)
	}
	return rows, nil
}
