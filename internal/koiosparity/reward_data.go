// Copyright 2025 Blink Labs Software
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
	"encoding/hex"
	"fmt"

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

// rewardTypeMember is the reward_account_output.reward_type value Dingo writes
// for a delegator's share of a pool reward, as opposed to the operator's
// "leader" row. Matches Koios /account_reward_history's own "member" type.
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
