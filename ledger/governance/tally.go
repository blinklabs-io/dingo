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

package governance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"sort"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ProposalTally captures the aggregated vote totals for a governance
// proposal across DReps, stake pools, and the constitutional committee.
// Stake values are lovelace; CC counts are member counts.
type ProposalTally struct {
	// Proposal identity
	ProposalID uint
	ActionType uint8

	// DRep tallies (stake-weighted, lovelace)
	DRepYesStake     uint64
	DRepNoStake      uint64
	DRepAbstainStake uint64
	DRepTotalStake   uint64

	// SPO tallies (stake-weighted, lovelace)
	SPOYesStake     uint64
	SPONoStake      uint64
	SPOAbstainStake uint64
	SPOTotalStake   uint64

	// CC tallies (member counts)
	CCYesCount     int
	CCNoCount      int
	CCAbstainCount int
	CCTotalCount   int // active, seated, authorized members
}

// TallyContext carries the inputs needed to tally a proposal.
// StakeEpoch is the epoch whose "mark" snapshot provides the SPO stake
// distribution. The boundary tick passes stakeEpochFor(newEpoch), which
// resolves to newEpoch itself; the mid-epoch ratifiability check passes
// predictedBoundaryStakeEpochFor(currentEpoch), which is a different and
// necessarily older snapshot. Both doc comments explain why.
type TallyContext struct {
	DB           ledgerdb.LedgerDB
	Txn          ledgerdb.Txn
	StakeEpoch   uint64
	CurrentEpoch uint64
	// ActiveProposalEpoch selects the proposal set RATIFY tallies. At an
	// epoch boundary this is PrevEpoch, while voting eligibility is checked
	// against CurrentEpoch.
	ActiveProposalEpoch *uint64
	// MajorVersion is the current protocol major version after ENACT.
	// SPO non-voter semantics use it to distinguish Conway bootstrap
	// from post-bootstrap ratification.
	MajorVersion   uint
	CommitteeState *CommitteeVotingState
	// DRepState and SPOState carry the proposal-independent voting
	// denominators (DRep voting power, pool stake snapshot) so they are
	// computed once per epoch tick and reused across every proposal's
	// tally. When nil, the tally functions lazily load them, preserving
	// standalone behavior. ProcessEpoch precomputes both before the
	// proposal loop, mirroring CommitteeState.
	DRepState *DRepVotingState
	SPOState  *SPOVotingState
	// DelegatorInactivityOn mirrors the CIP-0163 reward-account inactivity
	// gate (ledger LedgerStateConfig.DelegatorInactivityEnabled) into the
	// lazy tallyDRepVotes fallback path (used when DRepState is nil, i.e.
	// standalone/test callers). ProcessEpoch always uses the precomputed
	// DRepState instead, loaded with this same gate.
	DelegatorInactivityOn bool
}

// CommitteeVotingState is the ratification view of the seated CC. A member
// counts in the denominator only while its cold credential is seated, its term
// is current, and it has an active hot-key authorization.
type CommitteeVotingState struct {
	CommitteePresent      bool
	ActiveMemberCount     int
	MemberHotCredentials  []string
	HotCredentialPresence map[string]struct{}
}

// LoadCommitteeVotingState builds the current voting view of the CC by
// intersecting the seated committee membership table with the latest
// hot-key authorization certificates. Authorizations for removed or
// expired cold credentials are ignored.
func LoadCommitteeVotingState(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
) (*CommitteeVotingState, error) {
	if db == nil {
		return nil, errors.New("nil database")
	}
	members, err := db.GetCommitteeMembers(ctx, txn)
	if err != nil {
		return nil, fmt.Errorf("get seated committee members: %w", err)
	}
	// Collect non-expired cold credentials so we can batch-check
	// resignation status. A member remains active through ExpiresEpoch
	// (matching Cardano-ledger: currentEpoch <= termEpoch).
	coldCredentials := make([]models.CommitteeCredential, 0, len(members))
	for _, member := range members {
		if member.ExpiresEpoch < currentEpoch {
			continue
		}
		coldCredentials = append(coldCredentials, models.CommitteeCredential{
			CredentialTag: member.ColdCredentialTag,
			Credential:    member.ColdCredHash,
			TermStartSlot: member.TermStartSlot,
		})
	}
	// Resigned members must be excluded from the CC denominator per
	// CIP-1694; otherwise they act as implicit No votes because they
	// cannot cast a vote (no active hot-key authorization) but would
	// still occupy a slot in ActiveMemberCount.
	resigned, err := db.GetResignedCommitteeMembers(ctx, coldCredentials, txn)
	if err != nil {
		return nil, fmt.Errorf("get resigned committee members: %w", err)
	}
	seated := make(map[string]struct{}, len(coldCredentials))
	for _, credential := range coldCredentials {
		if resigned[credential.Key()] {
			continue
		}
		seated[credential.Key()] = struct{}{}
	}

	authorized, err := db.GetActiveCommitteeMembers(ctx, txn)
	if err != nil {
		return nil, fmt.Errorf("get active cc hot credentials: %w", err)
	}
	memberHotCredentials := make([]string, 0, len(authorized))
	hotCredentialPresence := make(map[string]struct{}, len(authorized))
	for _, member := range authorized {
		coldCredential := models.CommitteeCredential{
			CredentialTag: member.ColdCredentialTag,
			Credential:    member.ColdCredential,
		}
		if _, ok := seated[coldCredential.Key()]; !ok {
			continue
		}
		hotCredential := models.CommitteeCredential{
			CredentialTag: member.HotCredentialTag,
			Credential:    member.HotCredential,
		}.Key()
		memberHotCredentials = append(memberHotCredentials, hotCredential)
		hotCredentialPresence[hotCredential] = struct{}{}
	}

	return &CommitteeVotingState{
		CommitteePresent:      len(members) > 0,
		ActiveMemberCount:     len(memberHotCredentials),
		MemberHotCredentials:  memberHotCredentials,
		HotCredentialPresence: hotCredentialPresence,
	}, nil
}

// TallyProposal computes the current tally for a single proposal. The
// tally excludes votes from voters who are no longer active (expired
// DReps, resigned CC members, retired pools) per the "live" view at
// the time of tallying.
func TallyProposal(
	ctx context.Context,
	tc *TallyContext,
	proposal *models.GovernanceProposal,
) (*ProposalTally, error) {
	if tc == nil || tc.DB == nil {
		return nil, errors.New("nil tally context")
	}
	if proposal == nil {
		return nil, errors.New("nil proposal")
	}
	tally := &ProposalTally{
		ProposalID: proposal.ID,
		ActionType: proposal.ActionType,
	}

	votes, err := tc.DB.GetGovernanceVotes(ctx, proposal.ID, tc.Txn)
	if err != nil {
		return nil, fmt.Errorf("get votes: %w", err)
	}

	// Partition votes by voter type for downstream tally functions.
	var drepVotes, spoVotes, ccVotes []*models.GovernanceVote
	for _, v := range votes {
		switch v.VoterType {
		case models.VoterTypeDRep:
			drepVotes = append(drepVotes, v)
		case models.VoterTypeSPO:
			spoVotes = append(spoVotes, v)
		case models.VoterTypeCC:
			ccVotes = append(ccVotes, v)
		}
	}

	if err := tallyDRepVotes(ctx, tc, drepVotes, tally); err != nil {
		return nil, fmt.Errorf("tally drep votes: %w", err)
	}
	if err := tallySPOVotes(ctx, tc, spoVotes, tally); err != nil {
		return nil, fmt.Errorf("tally spo votes: %w", err)
	}
	if err := tallyCCVotes(ctx, tc, ccVotes, tally); err != nil {
		return nil, fmt.Errorf("tally cc votes: %w", err)
	}

	return tally, nil
}

// DRepVotingState is the proposal-independent DRep voting view for an
// epoch tick: the active DReps, their stake-weighted voting power, and
// the predefined AlwaysAbstain / AlwaysNoConfidence powers. DRep voting
// power is a function of the stake snapshot, not of any individual
// proposal, so this is computed once per epoch and reused across every
// proposal's tally. Recomputing it per proposal ran the heavy
// account/utxo voting-power aggregation once for every active proposal;
// on a freshly Mithril-restored database at an epoch boundary with many
// active proposals that stalled the epoch rollover (and therefore the
// whole ledger) for hours.
type DRepVotingState struct {
	// Dreps are the active-at-epoch regular DReps (active flag set and
	// not expired by inactivity).
	Dreps []*models.Drep
	// Powers maps StakeCredentialRef.MapKey() to stake-weighted voting
	// power for every entry in Dreps.
	Powers map[string]uint64
	// AbstainPower / NoConfidencePower are the predefined DRep option
	// powers (AlwaysAbstain / AlwaysNoConfidence).
	AbstainPower      uint64
	NoConfidencePower uint64
}

// loadDRepStakeDistribution freezes the complete boundary distribution before
// DRep and delegator inactivity filters are applied. The completed Conway
// pulser carries this distribution alongside the separately frozen DRep state;
// applying either inactivity gate here would change the public ledger state.
func loadDRepStakeDistribution(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	activeProposalEpoch uint64,
) ([]models.DRepStakeDistributionEntry, error) {
	if db == nil {
		return nil, errors.New("nil database")
	}
	dreps, err := db.GetActiveDreps(ctx, txn)
	if err != nil {
		return nil, fmt.Errorf("get active dreps: %w", err)
	}
	refs := make([]models.StakeCredentialRef, len(dreps))
	for i, drep := range dreps {
		refs[i] = models.StakeCredentialRef{
			Tag: drep.CredentialTag,
			Key: drep.Credential,
		}
	}
	powers := make(map[string]uint64)
	if len(refs) > 0 {
		powers, err = db.GetDRepVotingPowerBatch(ctx, refs, 0, txn)
		if err != nil {
			return nil, fmt.Errorf("batch drep stake distribution: %w", err)
		}
	}
	virtual, err := db.GetDRepVotingPowerByType(ctx, []uint64{
		models.DrepTypeAlwaysAbstain,
		models.DrepTypeAlwaysNoConfidence,
	}, 0, txn)
	if err != nil {
		return nil, fmt.Errorf("predefined drep stake distribution: %w", err)
	}
	deposits, err := activeProposalDepositDRepPowerAtEpochs(
		ctx, db, txn, activeProposalEpoch, 0,
	)
	if err != nil {
		return nil, fmt.Errorf("active proposal deposit stake distribution: %w", err)
	}
	// A deposit is credited through its return account's delegation, so it
	// marks its DRep delegated; a zero amount must not create an entry.
	for key, amount := range deposits.Credential {
		if amount == 0 {
			continue
		}
		powers[key], err = addUint64(powers[key], amount)
		if err != nil {
			return nil, fmt.Errorf("drep stake distribution deposits: %w", err)
		}
	}
	for _, credit := range []struct {
		drepType uint64
		amount   uint64
	}{
		{models.DrepTypeAlwaysAbstain, deposits.Abstain},
		{models.DrepTypeAlwaysNoConfidence, deposits.NoConfidence},
	} {
		if credit.amount == 0 {
			continue
		}
		virtual[credit.drepType], err = addUint64(
			virtual[credit.drepType], credit.amount,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"predefined drep %d stake distribution deposits: %w",
				credit.drepType, err,
			)
		}
	}

	ret := make([]models.DRepStakeDistributionEntry, 0, len(dreps)+2)
	for _, drep := range dreps {
		ref := models.NewStakeCredentialRef(
			drep.CredentialTag,
			drep.Credential,
		)
		// Presence, not stake, decides membership: the reference pulser
		// inserts a DRep for every delegating account, adding its stake,
		// so a DRep whose delegators hold nothing is listed at 0 and only
		// one nobody delegates to is absent.
		stake, delegated := powers[ref.MapKey()]
		if !delegated {
			continue
		}
		ret = append(ret, models.DRepStakeDistributionEntry{
			Credential:    append([]byte(nil), drep.Credential...),
			Stake:         stake,
			DRepType:      drep.CredentialTag,
			CredentialTag: drep.CredentialTag,
		})
	}
	sort.Slice(ret, func(i, j int) bool {
		if ret[i].DRepType != ret[j].DRepType {
			return ret[i].DRepType < ret[j].DRepType
		}
		return bytes.Compare(ret[i].Credential, ret[j].Credential) < 0
	})
	if stake, delegated := virtual[models.DrepTypeAlwaysAbstain]; delegated {
		ret = append(ret, models.DRepStakeDistributionEntry{
			DRepType: uint8(models.DrepTypeAlwaysAbstain), //nolint:gosec // protocol enum is 2
			Stake:    stake,
		})
	}
	stake, delegated := virtual[models.DrepTypeAlwaysNoConfidence]
	if delegated {
		ret = append(ret, models.DRepStakeDistributionEntry{
			DRepType: uint8(models.DrepTypeAlwaysNoConfidence), //nolint:gosec // protocol enum is 3
			Stake:    stake,
		})
	}
	return ret, nil
}

func loadDRepVotingState(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
	activeProposalEpoch uint64,
	delegatorInactivityOn bool,
) (*DRepVotingState, error) {
	return loadDRepVotingStateWithExpiries(
		ctx, db, txn, currentEpoch, activeProposalEpoch,
		delegatorInactivityOn, nil,
	)
}

// loadDRepVotingStateWithExpiries computes the proposal-independent DRep
// voting view, using expiryOverride for DReps whose expiry changes at the
// boundary. The delegator inactivity gate filters both voting power queries.
func loadDRepVotingStateWithExpiries(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
	activeProposalEpoch uint64,
	delegatorInactivityOn bool,
	expiryOverride map[string]uint64,
) (*DRepVotingState, error) {
	if db == nil {
		return nil, errors.New("nil database")
	}
	// expiryEpoch encodes the CIP-0163 gate for the voting-power queries:
	// 0 = off (byte-identical SQL/args), >0 = exclude accounts whose
	// expiration_epoch is nonzero and less than expiryEpoch.
	var expiryEpoch uint64
	if delegatorInactivityOn {
		expiryEpoch = currentEpoch
	}
	allDreps, err := db.GetActiveDreps(ctx, txn)
	if err != nil {
		return nil, fmt.Errorf("get active dreps: %w", err)
	}

	// GetActiveDreps filters by the `active` flag (cleared only on
	// deregistration); expired-by-inactivity DReps still return active
	// and would inflate the tally denominator. Skip any whose
	// expiry_epoch has passed. A zero expiry_epoch means the DRep has
	// never had activity recorded and is treated as unexpired.
	dreps := make([]*models.Drep, 0, len(allDreps))
	for _, drep := range allDreps {
		if !drepActiveAtEpoch(drep, currentEpoch, expiryOverride) {
			continue
		}
		dreps = append(dreps, drep)
	}

	powers := make(map[string]uint64)
	if len(dreps) > 0 {
		// Batch-fetch voting power for all active DReps in one query to
		// avoid the N+1 round-trip that the per-DRep lookup produced.
		creds := make([]models.StakeCredentialRef, len(dreps))
		for i, drep := range dreps {
			creds[i] = models.StakeCredentialRef{
				Tag: drep.CredentialTag,
				Key: drep.Credential,
			}
		}
		powers, err = db.GetDRepVotingPowerBatch(ctx, creds, expiryEpoch, txn)
		if err != nil {
			return nil, fmt.Errorf("batch drep voting power: %w", err)
		}
	}

	virtualPowers, err := db.GetDRepVotingPowerByType(ctx,
		[]uint64{
			models.DrepTypeAlwaysAbstain,
			models.DrepTypeAlwaysNoConfidence,
		},
		expiryEpoch,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("predefined drep voting power: %w", err)
	}

	// CIP-1694: an active governance proposal's own deposit still counts as
	// part of the depositor's active voting stake, so it must be folded into
	// its return account's delegated DRep voting power here (see
	// ActiveProposalDepositDRepPower's doc comment).
	depositPower, err := activeProposalDepositDRepPowerAtEpochs(ctx,
		db, txn, activeProposalEpoch, expiryEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("active proposal deposit voting power: %w", err)
	}
	for key, amount := range depositPower.Credential {
		sum, err := addUint64(powers[key], amount)
		if err != nil {
			return nil, fmt.Errorf(
				"drep voting power with active proposal deposits: %w", err,
			)
		}
		powers[key] = sum
	}
	noConfidencePower, err := addUint64(
		virtualPowers[models.DrepTypeAlwaysNoConfidence],
		depositPower.NoConfidence,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"no-confidence voting power with active proposal deposits: %w",
			err,
		)
	}
	return &DRepVotingState{
		Dreps:             dreps,
		Powers:            powers,
		AbstainPower:      virtualPowers[models.DrepTypeAlwaysAbstain],
		NoConfidencePower: noConfidencePower,
	}, nil
}

// addUint64 returns a+b, or an error instead of wrapping when the sum
// would overflow uint64. Stake values are lovelace amounts; ADA's fixed
// ~45B supply keeps real sums far below the limit, but ratification
// arithmetic must fail closed on corrupt or adversarial snapshot data
// rather than silently wrap into an incorrect tally.
func addUint64(a, b uint64) (uint64, error) {
	if b > ^uint64(0)-a {
		return 0, fmt.Errorf("stake sum overflows uint64: %d + %d", a, b)
	}
	return a + b, nil
}

// tallyDRepVotes sums voting power for regular DReps and the predefined
// AlwaysAbstain / AlwaysNoConfidence DRep options. Non-voting regular
// DReps are not counted toward any bucket. The proposal-independent
// voting power is taken from tc.DRepState when present (precomputed
// once per epoch by ProcessEpoch); otherwise it is loaded lazily.
//
// Every DRepTotalStake addition below runs before the corresponding
// DRepYes/No/AbstainStake addition for the same power value, so
// DRepTotalStake stays >= every bucket at all times: its addUint64 check
// always fires first (or ties) whenever a bucket-specific addition would
// have overflowed. The per-bucket checks are kept anyway as defense in
// depth against a future reordering of this function, not because they are
// independently reachable today.
func tallyDRepVotes(
	ctx context.Context,
	tc *TallyContext,
	votes []*models.GovernanceVote,
	tally *ProposalTally,
) error {
	state := tc.DRepState
	if state == nil {
		var err error
		activeProposalEpoch := tc.CurrentEpoch
		if tc.ActiveProposalEpoch != nil {
			activeProposalEpoch = *tc.ActiveProposalEpoch
		}
		state, err = loadDRepVotingState(ctx,
			tc.DB, tc.Txn, tc.CurrentEpoch, activeProposalEpoch,
			tc.DelegatorInactivityOn,
		)
		if err != nil {
			return err
		}
	}

	if len(state.Dreps) > 0 {
		// Index votes by full DRep credential identity for O(1) lookup.
		voteByCred := make(map[string]uint8, len(votes))
		for _, v := range votes {
			ref := models.StakeCredentialRef{
				Tag: v.VoterCredentialTag,
				Key: v.VoterCredential,
			}
			voteByCred[ref.MapKey()] = v.Vote
		}

		for _, drep := range state.Dreps {
			ref := models.StakeCredentialRef{
				Tag: drep.CredentialTag,
				Key: drep.Credential,
			}
			power := state.Powers[ref.MapKey()]
			var err error
			tally.DRepTotalStake, err = addUint64(tally.DRepTotalStake, power)
			if err != nil {
				return fmt.Errorf("drep total stake: %w", err)
			}

			vote, voted := voteByCred[ref.MapKey()]
			if !voted {
				continue
			}
			switch vote {
			case models.VoteYes:
				tally.DRepYesStake, err = addUint64(tally.DRepYesStake, power)
				if err != nil {
					return fmt.Errorf("drep yes stake: %w", err)
				}
			case models.VoteNo:
				tally.DRepNoStake, err = addUint64(tally.DRepNoStake, power)
				if err != nil {
					return fmt.Errorf("drep no stake: %w", err)
				}
			case models.VoteAbstain:
				tally.DRepAbstainStake, err = addUint64(
					tally.DRepAbstainStake, power,
				)
				if err != nil {
					return fmt.Errorf("drep abstain stake: %w", err)
				}
			}
		}
	}

	abstainPower := state.AbstainPower
	noConfidencePower := state.NoConfidencePower
	virtualPower, err := addUint64(abstainPower, noConfidencePower)
	if err != nil {
		return fmt.Errorf("drep virtual power: %w", err)
	}
	tally.DRepTotalStake, err = addUint64(tally.DRepTotalStake, virtualPower)
	if err != nil {
		return fmt.Errorf("drep total stake: %w", err)
	}
	tally.DRepAbstainStake, err = addUint64(
		tally.DRepAbstainStake,
		abstainPower,
	)
	if err != nil {
		return fmt.Errorf("drep abstain stake: %w", err)
	}
	if noConfidencePower > 0 {
		if lcommon.GovActionType(tally.ActionType) ==
			lcommon.GovActionTypeNoConfidence {
			tally.DRepYesStake, err = addUint64(
				tally.DRepYesStake, noConfidencePower,
			)
			if err != nil {
				return fmt.Errorf("drep yes stake: %w", err)
			}
		} else {
			tally.DRepNoStake, err = addUint64(
				tally.DRepNoStake, noConfidencePower,
			)
			if err != nil {
				return fmt.Errorf("drep no stake: %w", err)
			}
		}
	}
	return nil
}

// tallySPOVotes computes SPO yes/no/abstain stake against the pool
// stake distribution snapshot at StakeEpoch, applying the CIP-1694
// non-voter and reward-account delegation rules:
//
//   - Pools with an explicit vote in `votes` use that vote.
//   - Pools without an explicit vote on HardForkInitiation count as
//     implicit No, regardless of protocol version or reward-account
//     delegation.
//   - During Conway bootstrap, pools without an explicit vote on any
//     other action count as Abstain.
//   - After bootstrap, pools without an explicit vote fall back to the auto-vote
//     pre-computed at snapshot capture time
//     (PoolStakeSnapshot.RewardAccountAutoVote):
//     Abstain        → SPOAbstainStake (excluded from the active
//     denominator via SPOYesRatio).
//     NoConfidence   → Yes for NoConfidence actions, No for any
//     other action type (mirrors the DRep
//     AlwaysNoConfidence handling).
//   - Any other delegation (regular DRep, no DRep set, deregistered
//     reward account, etc.) maps to None at snapshot time; the pool's
//     stake remains in SPOTotalStake and counts as implicit no under
//     CIP-1694 (in the denominator, not the numerator).
//
// Reading the auto-vote off the snapshot row makes the tally
// snapshot-correct: a pool that re-delegates its reward account or
// changes its reward account between StakeEpoch and the ratification
// epoch does not retroactively shift the tally, matching
// cardano-ledger's ssDelegations/ssDReps semantics.
// SPOVotingState is the proposal-independent SPO voting view for an
// epoch tick: the pool stake distribution snapshot ("mark" at
// StakeEpoch) and its total stake. Like DRepVotingState it is computed
// once per epoch and reused across every proposal's tally.
type SPOVotingState struct {
	// Dist is the pool stake snapshot rows, each carrying the pool's
	// voting stake and its pre-resolved reward-account auto-vote. Active
	// proposal deposits are overlaid here for RATIFY only; persisted mark
	// snapshots continue to contain leader-election stake.
	Dist []*models.PoolStakeSnapshot
	// TotalStake is the sum of every snapshot row's stake.
	TotalStake               uint64
	proposalDepositsIncluded bool
}

// InPoolDistribution reports whether the pool of a mark snapshot row is in
// the ledger's pool distribution, which calculatePoolDistr builds from the
// delegations and so holds a pool only when a credential delegates to it,
// at zero stake when its delegators hold nothing. A row with stake has a
// delegator even when it carries no delegator count.
func InPoolDistribution(row *models.PoolStakeSnapshot) bool {
	return row != nil && (row.DelegatorCount > 0 || row.TotalStake > 0)
}

// LoadSPOVotingState reads the "mark" pool stake snapshot for stakeEpoch
// and sums its total stake.
func LoadSPOVotingState(
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	stakeEpoch uint64,
) (*SPOVotingState, error) {
	if db == nil {
		return nil, errors.New("nil database")
	}
	dist, err := db.GetPoolStakeSnapshotsByEpoch(
		stakeEpoch,
		"mark",
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get pool stake snapshot: %w", err)
	}
	var total uint64
	for _, s := range dist {
		total, err = addUint64(total, uint64(s.TotalStake))
		if err != nil {
			return nil, fmt.Errorf("spo total stake: %w", err)
		}
	}
	return &SPOVotingState{Dist: dist, TotalStake: total}, nil
}

func includeActiveProposalDepositsInSPOVotingState(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
	expiryEpoch uint64,
	state *SPOVotingState,
) error {
	if state == nil {
		return errors.New("nil SPO voting state")
	}
	if state.proposalDepositsIncluded {
		return nil
	}
	deposits, err := activeProposalDepositsByReturnCredential(ctx,
		db, txn, currentEpoch,
	)
	if err != nil {
		return err
	}
	if len(deposits) == 0 {
		state.proposalDepositsIncluded = true
		return nil
	}
	accounts, err := accountsForProposalDeposits(ctx, db, txn, deposits)
	if err != nil {
		return err
	}

	rowsByPool := make(map[string]*models.PoolStakeSnapshot, len(state.Dist))
	for _, row := range state.Dist {
		if !InPoolDistribution(row) {
			continue
		}
		if _, ok := rowsByPool[string(row.PoolKeyHash)]; !ok {
			rowsByPool[string(row.PoolKeyHash)] = row
		}
	}
	depositsByPool := make(map[string]uint64)
	for credential, deposit := range deposits {
		account := accounts[credential]
		if account == nil ||
			!proposalDepositAccountActive(account, expiryEpoch) ||
			len(account.Pool) == 0 {
			continue
		}
		poolKey := string(account.Pool)
		poolRow, hasVotingStake := rowsByPool[poolKey]
		if !hasVotingStake || poolRow == nil {
			// The Conway pulser adds proposal deposits only to a pool already
			// present in the snapshot voting distribution.
			continue
		}
		depositsByPool[poolKey], err = addUint64(
			depositsByPool[poolKey], deposit.Amount,
		)
		if err != nil {
			return fmt.Errorf("sum proposal deposits by SPO: %w", err)
		}
	}

	additionalStake := uint64(0)
	updatedPoolStake := make(map[string]uint64, len(depositsByPool))
	for poolKey, amount := range depositsByPool {
		poolRow := rowsByPool[poolKey]
		if poolRow == nil {
			return fmt.Errorf(
				"SPO voting pool %x disappeared from the distribution",
				[]byte(poolKey),
			)
		}
		additionalStake, err = addUint64(additionalStake, amount)
		if err != nil {
			return fmt.Errorf(
				"sum proposal deposits for SPO distribution: %w",
				err,
			)
		}
		updatedPoolStake[poolKey], err = addUint64(
			uint64(poolRow.TotalStake), amount,
		)
		if err != nil {
			return fmt.Errorf(
				"SPO voting stake with proposal deposits: %w",
				err,
			)
		}
	}
	updatedTotalStake, err := addUint64(state.TotalStake, additionalStake)
	if err != nil {
		return fmt.Errorf(
			"SPO total voting stake with proposal deposits: %w",
			err,
		)
	}
	for poolKey, amount := range updatedPoolStake {
		poolRow := rowsByPool[poolKey]
		if poolRow == nil {
			return fmt.Errorf(
				"SPO voting pool %x disappeared from the distribution",
				[]byte(poolKey),
			)
		}
		poolRow.TotalStake = types.Uint64(amount)
	}
	state.TotalStake = updatedTotalStake
	state.proposalDepositsIncluded = true
	return nil
}

// includeProposalDeposits adds the deposits of the proposals pending in the
// tally's epoch to state, once.
func (tc *TallyContext) includeProposalDeposits(
	ctx context.Context,
	state *SPOVotingState,
) error {
	if tc.DB == nil {
		return nil
	}
	activeProposalEpoch := tc.CurrentEpoch
	if tc.ActiveProposalEpoch != nil {
		activeProposalEpoch = *tc.ActiveProposalEpoch
	}
	expiryEpoch := uint64(0)
	if tc.DelegatorInactivityOn {
		expiryEpoch = tc.CurrentEpoch
	}
	if err := includeActiveProposalDepositsInSPOVotingState(ctx,
		tc.DB,
		tc.Txn,
		activeProposalEpoch,
		expiryEpoch,
		state,
	); err != nil {
		return fmt.Errorf(
			"active proposal deposit SPO voting power: %w", err,
		)
	}
	return nil
}

func tallySPOVotes(
	ctx context.Context,
	tc *TallyContext,
	votes []*models.GovernanceVote,
	tally *ProposalTally,
) error {
	state := tc.SPOState
	if state == nil {
		var err error
		state, err = LoadSPOVotingState(tc.DB, tc.Txn, tc.StakeEpoch)
		if err != nil {
			return err
		}
		tc.SPOState = state
	}
	if err := tc.includeProposalDeposits(ctx, state); err != nil {
		return err
	}

	dist := state.Dist
	tally.SPOTotalStake = state.TotalStake
	if len(dist) == 0 {
		return nil
	}

	// Explicit vote precedence: build a pool-keyed view first so we
	// can short-circuit the auto-vote branch for pools that did vote.
	voteByPool := make(map[string]uint8, len(votes))
	for _, v := range votes {
		voteByPool[string(v.VoterCredential)] = v.Vote
	}

	actionType := lcommon.GovActionType(tally.ActionType)
	isHardForkInitiation := actionType ==
		lcommon.GovActionTypeHardForkInitiation
	inBootstrap := tc.MajorVersion == bootstrapProtocolVersion
	isNoConfidenceAction := actionType ==
		lcommon.GovActionTypeNoConfidence

	for _, s := range dist {
		stake := uint64(s.TotalStake)
		var err error

		if v, voted := voteByPool[string(s.PoolKeyHash)]; voted {
			switch v {
			case models.VoteYes:
				tally.SPOYesStake, err = addUint64(tally.SPOYesStake, stake)
				if err != nil {
					return fmt.Errorf("spo yes stake: %w", err)
				}
			case models.VoteNo:
				tally.SPONoStake, err = addUint64(tally.SPONoStake, stake)
				if err != nil {
					return fmt.Errorf("spo no stake: %w", err)
				}
			case models.VoteAbstain:
				tally.SPOAbstainStake, err = addUint64(
					tally.SPOAbstainStake, stake,
				)
				if err != nil {
					return fmt.Errorf("spo abstain stake: %w", err)
				}
			}
			continue
		}

		// The reference RATIFY rule applies non-voter semantics before
		// consulting reward-account defaults. HardForkInitiation always
		// keeps silent-pool stake in the active denominator as implicit No.
		if isHardForkInitiation {
			continue
		}
		// During Conway bootstrap, every other silent pool is Abstain and
		// therefore excluded from the active SPO denominator.
		if inBootstrap {
			tally.SPOAbstainStake, err = addUint64(
				tally.SPOAbstainStake, stake,
			)
			if err != nil {
				return fmt.Errorf("spo abstain stake: %w", err)
			}
			continue
		}

		// Only trust RewardAccountAutoVote when the row is flagged
		// as resolved after the action/version-specific non-voter rules
		// above. Unresolved rows (Mithril-imported set/go rotations, or
		// rows written by pre-CIP-1694 code) then fall back to
		// PoolRewardAccountAutoVoteNone — implicit no — so stale or
		// never-computed values can never silently bucket stake into
		// Abstain or NoConfidence.
		if !s.RewardAccountAutoVoteResolved {
			continue
		}
		switch s.RewardAccountAutoVote {
		case models.PoolRewardAccountAutoVoteAbstain:
			tally.SPOAbstainStake, err = addUint64(tally.SPOAbstainStake, stake)
			if err != nil {
				return fmt.Errorf("spo abstain stake: %w", err)
			}
		case models.PoolRewardAccountAutoVoteNoConfidence:
			if isNoConfidenceAction {
				tally.SPOYesStake, err = addUint64(tally.SPOYesStake, stake)
				if err != nil {
					return fmt.Errorf("spo yes stake: %w", err)
				}
			} else {
				tally.SPONoStake, err = addUint64(tally.SPONoStake, stake)
				if err != nil {
					return fmt.Errorf("spo no stake: %w", err)
				}
			}
		case models.PoolRewardAccountAutoVoteNone:
			// No auto-vote: pool contributes only to SPOTotalStake
			// (implicit no under CIP-1694).
		}
	}
	return nil
}

// tallyCCVotes counts per-member votes restricted to currently active,
// seated, hot-key-authorized CC members.
func tallyCCVotes(
	ctx context.Context,
	tc *TallyContext,
	votes []*models.GovernanceVote,
	tally *ProposalTally,
) error {
	committeeState := tc.CommitteeState
	if committeeState == nil {
		var err error
		committeeState, err = LoadCommitteeVotingState(ctx,
			tc.DB, tc.Txn, tc.CurrentEpoch,
		)
		if err != nil {
			return err
		}
	}
	tally.CCTotalCount = committeeState.ActiveMemberCount

	votesByHotCredential := make(map[string]uint8, len(votes))
	for _, vote := range votes {
		credentialKey := models.CommitteeCredential{
			CredentialTag: vote.VoterCredentialTag,
			Credential:    vote.VoterCredential,
		}.Key()
		if _, ok := committeeState.HotCredentialPresence[credentialKey]; ok {
			votesByHotCredential[credentialKey] = vote.Vote
		}
	}

	for _, hotCredential := range committeeState.MemberHotCredentials {
		// Distinguish "no vote cast" from VoteNo. Both vote, voted are
		// needed because models.VoteNo is the zero value of uint8 and
		// would otherwise count every non-voting active CC member as
		// a No vote, inflating CCNoCount.
		vote, voted := votesByHotCredential[hotCredential]
		if !voted {
			continue
		}
		switch vote {
		case models.VoteYes:
			tally.CCYesCount++
		case models.VoteNo:
			tally.CCNoCount++
		case models.VoteAbstain:
			tally.CCAbstainCount++
		}
	}
	return nil
}

// DRepYesRatio returns yesStake / (totalActiveStake - abstainStake) per
// CIP-1694. Non-voting active DReps count implicitly against the proposal
// (in the denominator but not the numerator). Returns zero if every active
// DRep abstained or there is no active DRep stake.
func (t *ProposalTally) DRepYesRatio() *big.Rat {
	return ratioOf(
		t.DRepYesStake,
		saturatingSub(t.DRepTotalStake, t.DRepAbstainStake),
	)
}

// SPOYesRatio returns yesStake / (totalStake - abstainStake) per CIP-1694.
// Non-voting active pools count implicitly against the proposal.
func (t *ProposalTally) SPOYesRatio() *big.Rat {
	return ratioOf(
		t.SPOYesStake,
		saturatingSub(t.SPOTotalStake, t.SPOAbstainStake),
	)
}

// CCYesRatio returns yesCount / (totalActiveCount - abstainCount) per
// CIP-1694. Non-voting active CC members count implicitly against the
// proposal.
func (t *ProposalTally) CCYesRatio() *big.Rat {
	// #nosec G115 -- CC member counts bounded by CC size (< 100).
	yes := uint64(t.CCYesCount)
	// #nosec G115 -- same bound.
	denom := saturatingSub(
		uint64(t.CCTotalCount),
		uint64(t.CCAbstainCount),
	)
	return ratioOf(yes, denom)
}

func ratioOf(num, denom uint64) *big.Rat {
	if denom == 0 {
		return new(big.Rat)
	}
	return new(big.Rat).SetFrac(
		new(big.Int).SetUint64(num),
		new(big.Int).SetUint64(denom),
	)
}

// saturatingSub returns a-b, or 0 when b > a. Guards the ratio
// denominators against a malformed tally where abstain would exceed
// the total (which should never happen but is cheap to defend against).
func saturatingSub(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}
