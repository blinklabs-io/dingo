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

package models

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/blinklabs-io/dingo/database/types"
)

// RewardStakeCalculationVersion identifies the stake-accounting algorithm
// used to produce persisted live stake and consensus snapshots. Bump it when
// changing that calculation so upgrades cannot trust older values.
//
// Version 2: RewardSnapshot.TotalActiveStake carries the full observed
// reward-stake total (the sigma_a denominator) rather than the total of the
// pools that survived degraded-registration exclusion, so a version 1 row
// understates the denominator for any epoch that excluded a pool.
// Version 3: Dijkstra snapshots follow enactment and include boundary credits.
// Warm prototype genesis staking receives initial rewards; pools retain deposits.
const RewardStakeCalculationVersion uint = 3

// RewardAdaPots captures the reward-related ADA pots at an epoch boundary.
type RewardAdaPots struct {
	ID       uint
	Epoch    uint64
	Treasury types.Uint64
	Reserves types.Uint64
	Fees     types.Uint64
	Rewards  types.Uint64
	// ImportedEpochFees is the fee pot a Mithril bootstrap collected for this
	// row's own epoch up to and including its anchor block
	// (UTxOState.utxosFees minus SnapShots.ssFee at import time; see
	// seedImportedRewardBasis). A live-computed row never sets it. It exists
	// because this epoch's locally stored transactions only cover slots
	// after CapturedSlot: RewardEpochFees adds it to a post-anchor local sum
	// instead of summing the whole epoch, which would silently omit the
	// fees collected before the anchor. Nil means the row was computed live
	// or imported by a release predating this field; either way the
	// whole-epoch local sum applies.
	ImportedEpochFees *types.Uint64
	CapturedSlot      uint64
}

// RewardSnapshot captures reward-calculation snapshot metadata for an epoch.
type RewardSnapshot struct {
	ID               uint
	Epoch            uint64
	SnapshotType     string
	TotalActiveStake types.Uint64
	// ExcludedActiveStake is the portion of TotalActiveStake contributed by
	// pools excluded from reward_pool_input for degraded registration data
	// (see snapshot.buildRewardStateInputs). It lets reward calculation
	// verify reward_pool_input's stake sum against TotalActiveStake exactly
	// instead of only checking it does not exceed the total, closing a gap
	// where a proportionally reduced (rather than merely incomplete) input
	// set passed the same bound silently. Nil means the
	// snapshot predates this tracking: the exclusion, if any, is unknown, so
	// only the non-exceeding bound can still be checked.
	ExcludedActiveStake *types.Uint64
	TotalPoolCount      uint64
	TotalDelegators     uint64
	CapturedSlot        uint64
	BoundarySlot        uint64
	EpochNonce          []byte
	ProtocolVersion     uint
	// Authoritative marks a snapshot captured inside the ledger epoch-rollover
	// write transaction at the SNAP point (CaptureEpochBoundarySnapshot).
	// Defaults to false, so rows written before the column existed read as
	// provisional.
	Authoritative bool
	// CalculationVersion ties authoritative Mark metadata to the stake
	// calculation that produced its accompanying pool snapshots.
	CalculationVersion uint
}

// ImportedPoolBlockCount records how many blocks one pool minted during one
// epoch, taken from a bootstrap snapshot's NewEpochState BlocksMade rather
// than counted from blocks this node applied.
//
// A bootstrapped node holds no block history below its trust anchor, so for
// the epochs preceding the anchor it cannot count blocks at all. Pool reward
// performance is beta/sigma_a with beta the pool's share of the blocks minted
// in the performance epoch, so those epochs have no performance without these
// rows -- and an absent count is not zero blocks, it is an unknown the reward
// round must decline rather than distribute.
type ImportedPoolBlockCount struct {
	PoolKeyHash    []byte
	Epoch          uint64
	BlocksProduced uint64
	CapturedSlot   uint64
}

// RewardPoolInput captures per-pool inputs needed by reward calculation.
type RewardPoolInput struct {
	Margin                     *types.Rat
	PoolKeyHash                []byte
	RewardAccount              []byte
	BlocksProduced             *uint64
	TotalBlocksInEpoch         *uint64
	ID                         uint
	Epoch                      uint64
	Pledge                     types.Uint64
	DelegatedStake             types.Uint64
	OwnerStake                 types.Uint64
	Cost                       types.Uint64
	DelegatorCount             uint64
	RewardAccountCredentialTag uint8
	CapturedSlot               uint64
	BoundarySlot               uint64
}

// RewardStakeInput captures per-credential stake at the reward snapshot.
type RewardStakeInput struct {
	PoolKeyHash   []byte
	StakingKey    []byte
	ID            uint
	Epoch         uint64
	CredentialTag uint8
	Stake         types.Uint64
	Owner         bool
	Registered    bool
	CapturedSlot  uint64
	BoundarySlot  uint64
}

// RewardLiveStake is the live per-stake-credential aggregate maintained for a
// reward and leader-election snapshot consumers. UtxoStake and RewardStake are stored
// separately so rollback/account-reward repair can refresh only the affected
// credential while TotalStake remains directly queryable.
type RewardLiveStake struct {
	PoolKeyHash   []byte
	StakingKey    []byte
	ID            uint
	CredentialTag uint8
	UtxoStake     types.Uint64
	RewardStake   types.Uint64
	TotalStake    types.Uint64
	Registered    bool
	// PoolDelegation* records the certificate order used to derive PoolKeyHash.
	// It is rollback/rebuild bookkeeping; snapshot consumers select eligible
	// pools independently at the requested slot.
	PoolDelegationSlot       uint64
	PoolDelegationBlockIndex uint64
	PoolDelegationCertIndex  uint32
	UpdatedSlot              uint64
	// CalculationVersion is set by every rebuild and incremental update. Zero
	// denotes rows created before calculation provenance was introduced.
	CalculationVersion uint
}

// RewardPoolOutput captures per-pool reward calculation output for an epoch.
type RewardPoolOutput struct {
	ApparentPerformance *types.Rat
	PoolKeyHash         []byte
	ID                  uint
	Epoch               uint64
	OptimalReward       types.Uint64
	TotalReward         types.Uint64
	LeaderReward        types.Uint64
	// LeaderRewardDeficit preserves the magnitude of a negative leader reward.
	LeaderRewardDeficit types.Uint64
	MemberRewardTotal   types.Uint64
	OwnerStake          types.Uint64
	Undistributed       types.Uint64
	Unspendable         types.Uint64
	CapturedSlot        uint64
	BoundarySlot        uint64
}

// RewardLikelihoodState is the non-myopic pool-ranking state installed by a
// completed reward update. BoundarySlot is when the state became visible.
type RewardLikelihoodState struct {
	ID           uint
	Epoch        uint64
	RewardPot    types.Uint64
	CapturedSlot uint64
	BoundarySlot uint64
	Complete     bool
}

// RewardPoolLikelihood stores one pool's cumulative 100-point log-likelihood
// distribution for a RewardLikelihoodState. LogWeights contains 100 IEEE-754
// binary32 values in network byte order.
type RewardPoolLikelihood struct {
	ID                  uint
	Epoch               uint64
	PoolKeyHash         []byte
	LogWeights          []byte
	PerformanceEstimate float64
}

// RewardAccountOutput captures per-account reward calculation output.
type RewardAccountOutput struct {
	StakingKey    []byte
	PoolKeyHash   []byte
	RewardType    string
	ID            uint
	Epoch         uint64
	CredentialTag uint8
	Amount        types.Uint64
	Spendable     bool
	// Guarded records that CIP-0163 account expiry prevented this otherwise
	// spendable reward from being credited.
	Guarded      bool
	CapturedSlot uint64
	BoundarySlot uint64
}

// RewardTypePoolDepositRefund is the RewardAccountOutput.RewardType of a
// pool deposit refunded to its reward account when the pool retires, as
// db-sync's reward table names it. Only the account reward history returns
// such rows; their Epoch is the retirement epoch rather than a snapshot epoch.
const RewardTypePoolDepositRefund = "refund"

// RewardCreditRound records a reward snapshot applied at an epoch boundary.
// It remains indexed until rollback crosses that boundary; the folded flag on
// reward_account_output rows tracks which account balances already include
// those credits.
type RewardCreditRound struct {
	SnapshotEpoch uint64 `json:"snapshot_epoch"`
	BoundarySlot  uint64 `json:"boundary_slot"`
}

// StakeRewardSourcePrefix namespaces the sync_state keys and the journal
// source hashes of the stake-reward round.
const StakeRewardSourcePrefix = "dingo:stake-reward:"

// RewardStakeInputsPendingKey is the sync_state key listing the snapshots
// whose reward_stake_input rows the ledger has not finished writing.
const RewardStakeInputsPendingKey = StakeRewardSourcePrefix +
	"stake-inputs-pending"

// RewardPrecomputeCursorPrefix prefixes the sync_state keys holding the
// reward precompute cursor of each snapshot epoch.
const RewardPrecomputeCursorPrefix = StakeRewardSourcePrefix +
	"precompute-cursor:"

// StakeRewardSourceHash is the account_reward_delta tx_hash of the credit a
// reward_account_output row produces, which makes crediting it idempotent.
func StakeRewardSourceHash(
	epoch uint64,
	poolKeyHash []byte,
	credentialTag uint8,
	stakingKey []byte,
	rewardType string,
) []byte {
	h := sha256.New()
	h.Write([]byte(StakeRewardSourcePrefix)) //nolint:errcheck
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], epoch)
	h.Write(buf[:])                //nolint:errcheck
	h.Write(poolKeyHash)           //nolint:errcheck
	h.Write([]byte{credentialTag}) //nolint:errcheck
	h.Write(stakingKey)            //nolint:errcheck
	h.Write([]byte(rewardType))    //nolint:errcheck
	return h.Sum(nil)
}

// PendingRewardCreditRoundsKey is the legacy sync_state key migrated into
// the reward_credit_round table.
const PendingRewardCreditRoundsKey = "dingo:reward-credit:pending-rounds" //nolint:gosec // a sync_state key, not a credential

// RewardCreditJournalWatermarkKey is the sync_state key holding the first
// reward round snapshot epoch whose folded credits write no account_reward_delta
// row, as a decimal string. The folded reward_account_output row records such a
// credit. The key is written once, by the first fold that omits a journal row,
// and a store without it journals every credit.
const RewardCreditJournalWatermarkKey = "dingo:reward-credit:journal-free-from-epoch" //nolint:gosec // a sync_state key, not a credential

// RewardEligibilityRecheckKey is the sync_state key holding the credentials
// whose account registration a rollback restored, as a JSON list of
// StakeCredentialRef. A reward round precomputed before that rollback read
// their registration before it was restored, so the boundary that applies the
// round re-reads it.
const RewardEligibilityRecheckKey = "dingo:reward-credit:eligibility-recheck"
