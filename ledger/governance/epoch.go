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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"sort"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// slowGovernanceTallyThreshold bounds how long the per-epoch governance
// tally is expected to take. Beyond it, ProcessEpoch logs a warning so
// an unexpectedly slow (or pathological) tally surfaces in operator logs
// instead of presenting as a silent stalled epoch rollover.
const slowGovernanceTallyThreshold = 30 * time.Second

// ErrMissingCurrentBoundarySPOState reports that the RATIFY phase has no SPO
// stake distribution to tally against: EpochInput.CurrentBoundarySPOState was
// nil, the mark[NewEpoch] fallback read returned no rows, and mark[NewEpoch-1]
// does hold pool stake -- so the chain has SPO stake and this boundary's copy
// of it is simply unavailable.
//
// A real epoch rollover reaches this whenever
// LedgerState.SetCurrentBoundarySPOStakeHook is not installed and the chain
// already carries a mark[NewEpoch-1], because mark[NewEpoch] is written at
// the end of the same rollover, after RATIFY. Tallying anyway would put zero
// in the SPO denominator and silently refuse every SPO-gated action forever,
// so the boundary fails loudly instead.
//
// The previous boundary's mark is what makes the empty read a contradiction,
// so a boundary with no earlier mark is outside this guard: an un-wired
// caller there tallies zero and ratifies nothing with no error, even when
// live delegation would have cleared the threshold. ledger's
// TestHardForkInitiation_NeverRatifiesWithoutCurrentBoundaryHook pins that
// residual case.
var ErrMissingCurrentBoundarySPOState = errors.New(
	"no same-boundary SPO stake distribution for the RATIFY tally",
)

// EpochInput collects the inputs needed at an epoch boundary
// to drive the governance state machine.
type EpochInput struct {
	DB        ledgerdb.LedgerDB
	Txn       ledgerdb.Txn
	Logger    *slog.Logger
	PrevEpoch uint64 // epoch being closed out
	NewEpoch  uint64 // epoch being opened
	// Slot at which enactment/ratification records its effect. The
	// boundary slot is used so rollback-to-slot-N-1 correctly reverts
	// this tick's changes.
	BoundarySlot uint64
	// PrevEpochStartSlot is the first slot of PrevEpoch. It bounds the
	// committee certificates a member newly seated at this boundary keeps;
	// see EnactmentContext.PrevEpochStartSlot.
	PrevEpochStartSlot uint64
	// PParams coming out of the legacy (Byron) pparam-update pass.
	// Enactment may mutate and return a new pparams.
	PParams  lcommon.ProtocolParameters
	UpdateFn func(lcommon.ProtocolParameters, any) (lcommon.ProtocolParameters, error)
	// ConwayGenesis supplies the initial committee quorum threshold
	// used until a live per-committee quorum is persisted in state.
	// Nil falls back to the hardcoded default.
	ConwayGenesis *conway.ConwayGenesis
	// DelegatorInactivityOn mirrors LedgerStateConfig.DelegatorInactivityEnabled
	// (CIP-0163): when true, the DRep voting-power denominator excludes
	// reward accounts whose expiration_epoch is nonzero and stale relative
	// to NewEpoch. Defaults false (gate off), keeping the tally
	// byte-identical to the pre-CIP behavior.
	DelegatorInactivityOn bool
	// CurrentBoundarySPOState, when non-nil, is the SPO pool-stake voting
	// state for stakeEpochFor(NewEpoch) -- which is NewEpoch itself, per
	// stakeEpochFor's doc comment -- supplied by the caller instead of being
	// loaded from the persisted "mark" pool_stake_snapshot table.
	//
	// The persisted mark[NewEpoch] row does not exist yet at this point in a
	// real epoch-rollover transaction: it is written only at the very end of
	// the rollover (ledger's epochSnapshotHook), after this RATIFY phase
	// runs, because the write needs the new epoch's nonce and post-enactment
	// protocol version. A real caller (ledger/chainsync.go) must therefore
	// supply the same-boundary distribution it already computed earlier in
	// the same transaction (or reconstructed the same way the persisted row
	// will be) rather than let this fall through to LoadSPOVotingState, which
	// would silently see zero rows and zero stake for every SPO-gated action
	// at every boundary.
	//
	// Nil is correct only for a standalone/test caller that seeds
	// mark[NewEpoch] directly. When it is nil and that row is empty while
	// the previous boundary's mark holds stake, ProcessEpoch fails the
	// boundary with ErrMissingCurrentBoundarySPOState rather than tally a
	// zero SPO denominator.
	//
	// EvaluateRatifiableHardForkInitiation does not take this route at all:
	// it reads mark[CurrentEpoch], a different and already-committed
	// snapshot, because the one this field carries does not exist until the
	// boundary runs. See predictedBoundaryStakeEpochFor.
	CurrentBoundarySPOState *SPOVotingState
	// DeferRatification returns the RATIFY step as EpochOutput.Ratification
	// instead of running it in Txn. It needs CurrentBoundarySPOState: the
	// fallback reads mark[NewEpoch], which the boundary writes later in the
	// same transaction, so a later read would see rows RATIFY must not.
	DeferRatification bool
	// TallyUnevaluated also tallies each active proposal RATIFY does not
	// hold to its thresholds, for RatificationDecision.Tallies. RATIFY reads
	// none of these tallies, so a caller that does not record them leaves
	// it unset and pays nothing for them.
	TallyUnevaluated bool
	// BoundarySPOStateDeferred lets DeferRatification defer without
	// CurrentBoundarySPOState: the caller computes mark[NewEpoch] after the
	// boundary and sets it with RatificationPlan.SetBoundarySPOState before
	// Decide.
	BoundarySPOStateDeferred bool
	// preBumpDRepExpiry holds DRep expiries from before the boundary's
	// dormancy bump; ProcessEpoch sets it for RATIFY.
	preBumpDRepExpiry map[string]uint64
	// preBumpActiveDRepCount is the number of DReps eligible to vote in
	// NewEpoch under preBumpDRepExpiry, counted from the same load. It is
	// set only when RATIFY runs in the boundary transaction; a deferred
	// Decide recounts from its own snapshot.
	preBumpActiveDRepCount    int
	hasPreBumpActiveDRepCount bool
	// preBumpDormantDRepEpochs is the DRep dormancy streak before the
	// boundary's bump, which the stored expiries count and the ledger's
	// DRep registrations do not.
	preBumpDormantDRepEpochs uint64
	// PendingTreasuryDonations is PrevEpoch's treasury donation total, which
	// the caller moves into the treasury after ProcessEpoch returns. The
	// RATIFY pass counts it, because Conway's EPOCH rule adds donations to
	// the treasury before it seeds the next RATIFY state; this boundary's
	// ENACT does not.
	PendingTreasuryDonations uint64
	// SaveBoundarySnapshot, when set, receives the boundary's governance
	// snapshot once RATIFY has run, in the transaction that applies the
	// decision. A deferred RATIFY calls it from the transaction that applies
	// the deferred decision, after the boundary has committed.
	SaveBoundarySnapshot func(
		context.Context,
		*models.GovernanceBoundarySnapshot,
		ledgerdb.Txn,
	) error
}

// EpochOutput reports what happened during the tick so the
// caller can persist updated pparams and emit metrics.
type EpochOutput struct {
	UpdatedPParams    lcommon.ProtocolParameters
	PParamsChanged    bool
	EnactedCount      int
	RatifiedCount     int
	ExpiredCount      int
	DroppedCount      int
	OrphanedCount     int
	HardForkInitiated bool
	// PlutusV2CostModelWritten is true when any proposal enacted this tick
	// explicitly specified a PlutusV2 cost model, per
	// EnactmentResult.PlutusV2CostModelWritten. See that field's doc
	// comment for why this must come from the enacted update itself rather
	// than from comparing UpdatedPParams's value before and after.
	PlutusV2CostModelWritten bool
	// Ratification is set when EpochInput.DeferRatification was: RATIFY has
	// not run, and RatifiedCount and ExpiredCount are zero.
	Ratification *RatificationPlan
}

// ProcessEpoch runs the ordered governance tick at an epoch
// boundary: enact proposals ratified in the previous epoch, drop proposals
// whose expiry was applied at an earlier boundary, ratify proposals from the
// preceding epoch, then mark failed overdue proposals expired. ENACT precedes
// RATIFY so it uses the updated purpose roots and protocol parameters.
func ProcessEpoch(
	ctx context.Context,
	in *EpochInput,
) (*EpochOutput, error) {
	if in == nil {
		return nil, errors.New("nil governance epoch input")
	}
	out := &EpochOutput{UpdatedPParams: in.PParams}

	conwayPParams, err := conwayGovernanceProtocolParameters(in.PParams)
	if err != nil {
		return nil, err
	}
	if conwayPParams == nil {
		// Pre-Conway: nothing to do, governance state machine is
		// not yet active.
		return out, nil
	}
	// Conway path requires database access for proposal lookups and
	// an UpdateFn for parameter-change enactment. A missing DB or
	// UpdateFn here would surface as a nil pointer panic deep inside
	// EnactProposal or in.DB.GetRatifiedGovernanceProposals; fail fast
	// with a descriptive error instead. A nil Txn would let each DB
	// call open its own transaction, which could leave the tick half-
	// applied on error (e.g., enacted proposal marked as enacted but
	// its side effects not persisted), so require it too.
	if in.DB == nil {
		return nil, errors.New("nil governance epoch database")
	}
	if in.Txn == nil {
		return nil, errors.New("nil governance epoch transaction")
	}
	if in.UpdateFn == nil {
		return nil, errors.New("nil governance epoch pparams update fn")
	}

	// --- ENACTMENT ----------------------------------------------------
	initialNetworkState, err := in.DB.GetNetworkState(in.Txn)
	if err != nil {
		return nil, fmt.Errorf("get initial network state: %w", err)
	}
	var treasuryWithdrawalRemaining uint64
	if initialNetworkState != nil {
		treasuryWithdrawalRemaining = uint64(initialNetworkState.Treasury)
	}
	enactCtx := &EnactmentContext{
		DB:                             in.DB,
		Txn:                            in.Txn,
		Epoch:                          in.NewEpoch,
		Slot:                           in.BoundarySlot,
		PrevEpochStartSlot:             in.PrevEpochStartSlot,
		PParams:                        in.PParams,
		UpdateFn:                       in.UpdateFn,
		TreasuryWithdrawalRemaining:    treasuryWithdrawalRemaining,
		TreasuryWithdrawalRemainingSet: true,
	}
	// A boundary transaction can commit before the separate tip advance. If
	// restart replays that boundary, stake-reward application first rewrites
	// the absolute network-state pot row, so proposals already marked enacted
	// at this exact boundary must replay their treasury side effects.
	replayedEnacted, err := in.DB.GetEnactedGovernanceProposalsAt(
		ctx,
		in.NewEpoch,
		in.BoundarySlot,
		in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get boundary-enacted proposals: %w", err)
	}
	ratified, err := in.DB.GetRatifiedGovernanceProposals(
		ctx,
		in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get ratified proposals: %w", err)
	}
	// The SQL tie-breaker orders proposals by transaction hash when they
	// share a ratification slot. Parameter-change descendants must enact
	// after their ancestors so later updates are applied over earlier ones,
	// matching the order used to ratify the chain.
	replayedEnacted = orderParameterChangeChains(replayedEnacted)
	ratified = orderParameterChangeChains(ratified)
	applyEnactmentResult := func(
		proposal *models.GovernanceProposal,
		res *EnactmentResult,
		replay bool,
	) {
		if !replay {
			out.EnactedCount++
		}
		if res.PParamsChanged {
			out.UpdatedPParams = res.UpdatedPParams
			out.PParamsChanged = true
			if lcommon.GovActionType(proposal.ActionType) ==
				lcommon.GovActionTypeHardForkInitiation {
				out.HardForkInitiated = true
			}
		}
		if res.PlutusV2CostModelWritten {
			out.PlutusV2CostModelWritten = true
		}
	}
	enactProposal := func(
		proposal *models.GovernanceProposal,
		replay bool,
	) (bool, error) {
		// Legacy databases can contain proposals ratified before the current
		// deterministic enactability checks existed. Classify those known
		// semantic failures before EnactProposal performs any writes. Once this
		// preflight succeeds, every EnactProposal error is operational and must
		// abort the enclosing epoch transaction.
		if !replay {
			if _, err := ratificationEnactmentPrecondition(
				out.UpdatedPParams,
				in.UpdateFn,
				proposal,
				enactCtx.TreasuryWithdrawalRemaining,
			); err != nil {
				if err := in.DB.ClearGovernanceProposalRatification(
					ctx,
					proposal.TxHash,
					proposal.ActionIndex,
					in.BoundarySlot,
					in.Txn,
				); err != nil {
					return false, fmt.Errorf(
						"return deterministically non-enactable proposal %s#%d to pending: %w",
						shortHash(proposal.TxHash),
						proposal.ActionIndex,
						err,
					)
				}
				proposal.RatifiedEpoch = nil
				proposal.RatifiedSlot = nil
				if in.Logger != nil {
					in.Logger.Warn(
						"governance proposal failed deterministic enactment preflight; returned it to pending",
						"component",
						"governance",
						"tx_hash",
						shortHash(proposal.TxHash),
						"action_index",
						proposal.ActionIndex,
						"error",
						err,
						"epoch",
						in.NewEpoch,
					)
				}
				return false, nil
			}
		}

		candidatePParams, err := cloneGovernanceProtocolParameters(
			out.UpdatedPParams,
		)
		if err != nil {
			return false, fmt.Errorf("clone enactment pparams: %w", err)
		}
		enactCtx.PParams = candidatePParams

		res, err := EnactProposal(ctx, enactCtx, proposal)
		if err != nil {
			operation := "enact proposal"
			if replay {
				// A replay restores the side effects of a proposal already durably
				// marked enacted at this boundary. It is fatal for the same reason
				// as an operational error after successful preflight: continuing
				// would commit an enacted marker without its effects.
				operation = "replay enacted proposal"
			}
			return false, fmt.Errorf(
				"%s %s#%d: %w",
				operation,
				shortHash(proposal.TxHash),
				proposal.ActionIndex,
				err,
			)
		}
		applyEnactmentResult(proposal, res, replay)
		return true, nil
	}
	successfullyEnacted := append(
		make(
			[]*models.GovernanceProposal,
			0,
			len(replayedEnacted)+len(ratified),
		),
		replayedEnacted...,
	)
	for _, proposal := range replayedEnacted {
		if _, err := enactProposal(proposal, true); err != nil {
			return nil, err
		}
	}
	for _, proposal := range ratified {
		enacted, err := enactProposal(
			proposal,
			false,
		)
		if err != nil {
			return nil, err
		}
		if enacted {
			successfullyEnacted = append(successfullyEnacted, proposal)
		}
	}

	// --- DROP (deposit return for proposals expired in a prior epoch) --
	//
	// cardano-ledger does not return an expired governance action's deposit
	// in the same epoch it is detected as expired. Its RATIFY rule flags an
	// action expired when `gasExpiresAfter < reCurrentEpoch`, and the pulser
	// carrying that verdict was seeded with the *previous* boundary's epoch
	// (Conway Rules/Epoch.hs `setFreshDRepPulsingState eNo`), so the removal
	// and refund land one full boundary after the epoch that expired it --
	// the same one-epoch delay ratification has before enactment above.
	//
	// The `expired_epoch < NewEpoch` bound inside the query below is what
	// enforces the delay, not this step's position ahead of EXPIRY: a
	// boundary reprocessed after a commit crash reruns EXPIRY's writes from
	// the first pass, so ordering alone would let the rerun drop them in the
	// epoch that expired them (refunding an epoch early inflated
	// the very next mark snapshot's total active stake by the deposit amount
	// for any refund landing on a delegated, still-registered account).
	replayedDropped, err := in.DB.GetDroppedGovernanceProposalsAt(
		ctx,
		in.NewEpoch,
		in.BoundarySlot,
		in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get boundary-dropped proposals: %w", err)
	}
	droppable, err := in.DB.GetExpiredAwaitingDropGovernanceProposals(
		ctx,
		in.NewEpoch,
		in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get expired-awaiting-drop proposals: %w", err)
	}
	dropProposal := func(p *models.GovernanceProposal, replay bool) error {
		if err := refundProposalDeposit(
			ctx,
			in.DB,
			in.Txn,
			p,
			in.BoundarySlot,
		); err != nil {
			return fmt.Errorf(
				"refund dropped proposal deposit %s#%d: %w",
				shortHash(p.TxHash),
				p.ActionIndex,
				err,
			)
		}
		if replay {
			return nil
		}
		droppedEpoch := in.NewEpoch
		droppedSlot := in.BoundarySlot
		p.DroppedEpoch = &droppedEpoch
		p.DroppedSlot = &droppedSlot
		if err := in.DB.SetGovernanceProposal(ctx, p, in.Txn); err != nil {
			return fmt.Errorf("mark dropped: %w", err)
		}
		out.DroppedCount++
		return nil
	}
	for _, p := range replayedDropped {
		if err := dropProposal(p, true); err != nil {
			return nil, err
		}
	}
	for _, p := range droppable {
		if err := dropProposal(p, false); err != nil {
			return nil, err
		}
	}
	// --- ENACTMENT- AND DROP-DRIVEN SUBTREE REMOVAL -----------------------
	// Enactment advances a purpose chain: descendants of the enacted action
	// remain valid, while competing siblings and their descendants are
	// removed before RATIFY considers the remaining proposals. A dropped
	// action leaves the proposals set with its whole subtree (Conway
	// Rules/Epoch.hs proposalsApplyEnactment), including children proposed
	// while it was expired but still a member, and every one is refunded now.
	orphanCount, err := removeOrphanedProposals(
		ctx,
		in.DB,
		in.Txn,
		successfullyEnacted,
		nil,
		droppable,
		in.PrevEpoch,
		in.NewEpoch,
		in.BoundarySlot,
		in.Logger,
	)
	if err != nil {
		return nil, fmt.Errorf("remove orphaned proposals: %w", err)
	}
	out.OrphanedCount = orphanCount
	// RATIFY reads the DRep expiries from before this boundary's dormancy
	// bump (Epoch.lagda.md passes the pre-bump state to RATIFIES; the bump
	// only reaches the output state). Capture them here: a deferred Decide
	// runs against a snapshot that already holds the bump.
	preBumpExpiry, preBumpActive, err := snapshotDRepExpiries(
		ctx, in.DB, in.Txn, in.NewEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("snapshot drep expiries: %w", err)
	}
	preBumpDormant, err := in.DB.GetDormantDRepEpochs(ctx, in.Txn)
	if err != nil {
		return nil, fmt.Errorf("get dormant DRep epochs: %w", err)
	}
	if err := BumpDormantDRepExpiryAtEpochBoundary(
		ctx, in.DB, in.NewEpoch, in.BoundarySlot, in.Txn,
	); err != nil {
		return nil, fmt.Errorf("extend dormant DRep expiries: %w", err)
	}

	// Conway seeds RATIFY from the treasury the whole EPOCH rule leaves
	// (setFreshDRepPulsingState: `ensTreasuryL .~ epochState ^. treasuryL`).
	// By then applyEnactedWithdrawals has paid registered destinations only,
	// and EPOCH has added the epoch's donations and unclaimed deposit refunds
	// (`casTreasuryL <>~ (utxosDonation <> fold unclaimed)`). The pot row
	// already reflects this boundary's ENACT, DROP and removal refunds; the
	// caller adds the donations after ProcessEpoch returns. The seed is read
	// here, in the boundary transaction, because a deferred Decide reads a
	// snapshot that also holds the boundary's later pot writes.
	ratifyState, err := in.DB.GetNetworkState(in.Txn)
	if err != nil {
		return nil, fmt.Errorf("get ratification network state: %w", err)
	}
	var ratificationTreasury uint64
	if ratifyState != nil {
		ratificationTreasury = uint64(ratifyState.Treasury)
	}
	if ratificationTreasury > ^uint64(0)-in.PendingTreasuryDonations {
		return nil, errors.New(
			"ratification treasury with pending donations overflows",
		)
	}
	ratificationTreasury += in.PendingTreasuryDonations

	plan := &RatificationPlan{
		in:                      *in,
		out:                     *out,
		conwayPParams:           conwayPParams,
		treasuryRemaining:       ratificationTreasury,
		boundaryTxn:             in.Txn,
		boundaryActiveDRepCount: preBumpActive,
	}
	plan.in.Txn = nil
	plan.in.preBumpDRepExpiry = preBumpExpiry
	plan.in.preBumpDormantDRepEpochs = preBumpDormant
	deferring := in.DeferRatification &&
		(in.CurrentBoundarySPOState != nil || in.BoundarySPOStateDeferred)
	if !deferring {
		plan.in.preBumpActiveDRepCount = preBumpActive
		plan.in.hasPreBumpActiveDRepCount = true
	}
	if deferring {
		out.Ratification = plan
		return out, nil
	}
	decision, err := plan.Decide(ctx, in.Txn)
	if err != nil {
		return nil, err
	}
	expiredOrphanCount, err := plan.Apply(
		ctx,
		decision,
		in.Txn,
	)
	if err != nil {
		return nil, err
	}
	out.RatifiedCount = len(decision.Ratified)
	out.ExpiredCount = len(decision.Expired)
	out.OrphanedCount += expiredOrphanCount
	return out, nil
}

// RatificationPlan is what RATIFY at one boundary takes from the boundary
// itself: the epoch input, the post-enactment protocol parameters and the
// RATIFY treasury seed. Every other RATIFY input is read
// through the transaction handed to Decide.
type RatificationPlan struct {
	in            EpochInput
	out           EpochOutput
	conwayPParams *conway.ConwayProtocolParameters
	// treasuryRemaining is read in the boundary transaction. A deferred
	// Decide reads a snapshot that already holds the boundary's later pot
	// writes, such as the epoch's donations, so a RATIFY seed derived from
	// the pots belongs here, not in Decide.
	treasuryRemaining uint64
	// boundaryTxn is the boundary transaction, and boundaryActiveDRepCount the
	// voter count counted in it under the pre-bump expiries. A Decide in that
	// transaction reuses the count; one in any other transaction reads its own
	// snapshot, which may hold DReps registered after the boundary.
	boundaryTxn             ledgerdb.Txn
	boundaryActiveDRepCount int
}

// Epoch returns the epoch whose opening boundary the plan ratifies at.
func (p *RatificationPlan) Epoch() uint64 { return p.in.NewEpoch }

// SetBoundarySPOState supplies mark[Epoch()] when the boundary deferred it.
func (p *RatificationPlan) SetBoundarySPOState(state *SPOVotingState) {
	p.in.CurrentBoundarySPOState = state
}

// BoundarySlot returns the slot of the boundary the plan ratifies at.
func (p *RatificationPlan) BoundarySlot() uint64 { return p.in.BoundarySlot }

// Decide computes the plan's RATIFY and EXPIRY verdicts without writing.
// txn must observe the ledger state the boundary transaction committed and
// nothing later, which a read transaction pinned before the next write
// commits provides.
func (p *RatificationPlan) Decide(
	ctx context.Context,
	txn ledgerdb.Txn,
) (*RatificationDecision, error) {
	in := p.in
	if in.BoundarySPOStateDeferred && in.CurrentBoundarySPOState == nil {
		return nil, errors.New("ratification plan has no boundary SPO state")
	}
	in.Txn = txn
	if txn != nil && txn == p.boundaryTxn {
		in.preBumpActiveDRepCount = p.boundaryActiveDRepCount
		in.hasPreBumpActiveDRepCount = true
	}
	out := p.out
	return decideRatification(
		ctx,
		&in,
		&out,
		p.conwayPParams,
		p.treasuryRemaining,
	)
}

// Apply writes a decision's ratified and expired marks at the plan's boundary
// slot, and marks the expired actions' descendants, through txn. It returns
// the number of descendants marked.
func (p *RatificationPlan) Apply(
	ctx context.Context,
	decision *RatificationDecision,
	txn ledgerdb.Txn,
) (int, error) {
	in := p.in
	in.Txn = txn
	return applyRatification(ctx, &in, decision)
}

// RatificationDecision is one boundary's RATIFY and EXPIRY verdicts: which
// pending actions are accepted and which are classified expired.
type RatificationDecision struct {
	Ratified            []*models.GovernanceProposal
	Expired             []*models.GovernanceProposal
	ActiveProposalCount int
	BoundarySnapshot    *models.GovernanceBoundarySnapshot
	// Tallies holds, in RATIFY's order, the tally and verdict of every
	// proposal RATIFY held to its thresholds and, when
	// EpochInput.TallyUnevaluated was set, the tally of every other active
	// proposal with the reason RATIFY did not evaluate it.
	Tallies         []ProposalRatification
	activeProposals []models.GovernanceProposal
}

// ProposalRatification is one proposal's RATIFY evaluation at a boundary.
type ProposalRatification struct {
	ProposalID  uint
	TxHash      []byte
	ActionIndex uint32
	Tally       ProposalTally
	// Evaluated reports whether RATIFY held the proposal to its
	// thresholds; Decision is the zero value when it did not.
	Evaluated bool
	Decision  RatifyDecision
	// Accepted reports whether RATIFY accepted the proposal: the
	// thresholds were met and its enactment precondition held.
	Accepted bool
	// Reason is why RATIFY did not accept the proposal, empty when it did.
	Reason string
}

// Why RATIFY did not hold an active proposal to its thresholds.
const (
	RatifySkipParentNotRoot = "parent is not the purpose's enacted root"
	RatifySkipUndecodable   = "governance action does not decode"
	RatifySkipDelayed       = "delayed by an action accepted earlier at this boundary"
	// RatifyEnactmentPrecondition is the reason for a proposal that met
	// its thresholds but whose enactment precondition failed.
	RatifyEnactmentPrecondition = "enactment precondition failed"
)

// decideRatification computes the RATIFY and EXPIRY verdicts for the boundary
// into in.NewEpoch without writing: every read goes through in.Txn, so the
// decision depends only on the state that transaction observes.
func decideRatification(
	ctx context.Context,
	in *EpochInput,
	out *EpochOutput,
	conwayPParams *conway.ConwayProtocolParameters,
	treasuryRemaining uint64,
) (*RatificationDecision, error) {
	verdicts := &RatificationDecision{}
	// RATIFY uses the preceding epoch's pulser state, which includes actions
	// expiring at this boundary. Querying at PrevEpoch preserves the database's
	// canonical proposal order for both current and final-boundary candidates.
	stillActive, err := in.DB.GetActiveGovernanceProposals(
		ctx,
		in.PrevEpoch, in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get active proposals: %w", err)
	}
	verdicts.ActiveProposalCount = len(stillActive)
	// Apply mutates proposal lifecycle fields, including on a retry after a
	// rolled-back write, so retain the boundary set as independent values.
	verdicts.activeProposals = make(
		[]models.GovernanceProposal,
		len(stillActive),
	)
	for i, proposal := range stillActive {
		verdicts.activeProposals[i] = *proposal
	}
	// --- RATIFICATION -------------------------------------------------
	//
	// The inputs assembled below (TallyContext, activeDRepCount,
	// rootsByPurpose, committeeState, ccQuorum, conwayPParams,
	// majorVersion, ccInNoConfidence) feed ShouldRatify. A parallel
	// build for HardForkInitiation specifically exists in
	// EvaluateRatifiableHardForkInitiation (governance/stability.go),
	// which runs the same check mid-epoch to surface upcoming
	// transitions before the boundary tick fires. Adding a new
	// ratification input here without updating the mid-epoch path
	// will silently make the two answers diverge — keep them in sync.
	tallyCtx := &TallyContext{
		DB:                    in.DB,
		Txn:                   in.Txn,
		StakeEpoch:            stakeEpochFor(in.NewEpoch),
		CurrentEpoch:          in.NewEpoch,
		ActiveProposalEpoch:   &in.PrevEpoch,
		DelegatorInactivityOn: in.DelegatorInactivityOn,
	}

	// Active set changes as we ratify; snapshot once. The boundary counted
	// it from the same DRep load that captured the pre-bump expiries.
	activeDRepCount, err := in.activeDRepCountForRatify(ctx)
	if err != nil {
		return nil, fmt.Errorf("count active dreps: %w", err)
	}

	// Pre-fetch the enacted chain root for each chained purpose. Parameter
	// changes are non-delaying: RATIFY stages each accepted action's enact
	// state and advances that purpose root so an eligible child can be
	// evaluated later in this pass.
	// Querying by purpose (not bare action type) lets NoConfidence
	// and UpdateCommittee share the same committee-purpose root.
	rootsByPurpose := make(
		map[govActionPurpose]*models.GovernanceProposal,
		len(chainedPurposes),
	)
	for _, p := range chainedPurposes {
		root, err := in.DB.GetLastEnactedGovernanceProposal(
			ctx,
			purposeActionTypes(p),
			in.Txn,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get current root for purpose %d: %w", p, err,
			)
		}
		rootsByPurpose[p] = root
	}

	committeeState, err := LoadCommitteeVotingState(
		ctx,
		in.DB, in.Txn, in.NewEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("load committee voting state: %w", err)
	}
	tallyCtx.CommitteeState = committeeState
	activeCCCount := committeeState.ActiveMemberCount
	ccInNoConfidence := committeeNoConfidenceState(
		rootsByPurpose[purposeCommittee],
	)

	// Precompute the proposal-independent DRep and SPO voting
	// denominators once per epoch tick and reuse them across every
	// proposal's tally. DRep voting power and the pool stake snapshot do
	// not change while the RATIFY loop runs, so loading them per proposal
	// (as the lazy path inside the tally functions does) just repeats the
	// heavy account/utxo voting-power query for every active proposal.
	// On a freshly Mithril-restored database at an epoch boundary with
	// many active proposals, that repetition stalled the epoch rollover —
	// and the entire ledger pipeline behind it — for hours.
	//
	// Skip the loads entirely when there are no active proposals: the
	// RATIFY loop below never calls TallyProposal, so this heavy read
	// would be pure overhead (and a needless failure surface) on a no-op
	// epoch boundary.
	drepDistribution, err := loadDRepStakeDistribution(
		ctx,
		in.DB,
		in.Txn,
		in.PrevEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("load boundary drep stake distribution: %w", err)
	}
	dormant := in.preBumpDormantDRepEpochs
	verdicts.BoundarySnapshot = &models.GovernanceBoundarySnapshot{
		Epoch:             in.NewEpoch,
		BoundarySlot:      in.BoundarySlot,
		DRepDistribution:  drepDistribution,
		DormantDRepEpochs: &dormant,
	}
	drepState := &DRepVotingState{}
	spoState := &SPOVotingState{}
	if len(stillActive) > 0 {
		drepState, err = loadDRepVotingStateWithExpiries(
			ctx,
			in.DB, in.Txn, in.NewEpoch, in.PrevEpoch,
			in.DelegatorInactivityOn,
			in.preBumpDRepExpiry,
		)
		if err != nil {
			return nil, fmt.Errorf("load drep voting state: %w", err)
		}
		tallyCtx.DRepState = drepState
		if in.CurrentBoundarySPOState != nil {
			// See CurrentBoundarySPOState's doc comment: stakeEpochFor
			// always resolves to NewEpoch, whose mark row this same
			// transaction has not written yet, so the caller-supplied
			// same-boundary distribution takes priority over the DB read.
			spoState = in.CurrentBoundarySPOState
		} else {
			spoState, err = LoadSPOVotingState(in.DB, in.Txn, tallyCtx.StakeEpoch)
			if err != nil {
				return nil, fmt.Errorf("load spo voting state: %w", err)
			}
			// An empty mark[NewEpoch] is not a tally input: tallySPOVotes
			// returns early on it, leaving a zero SPO denominator that
			// refuses every SPO-gated action. On a chain that has active
			// pools it means only one thing -- the same-boundary hook was
			// never installed, so the row RATIFY needs is still unwritten
			// -- and the node would diverge from the network without
			// logging anything. Fail the boundary instead.
			//
			// Gated on the previous boundary's mark holding stake, because
			// that is what makes the empty read a contradiction rather
			// than a fact: a chain whose pools have never held snapshot
			// stake has nothing to tally under any wiring. A standalone
			// caller that seeded mark[NewEpoch] itself has rows here and
			// never reaches this check.
			if len(spoState.Dist) == 0 && in.NewEpoch > 0 {
				prev, err := LoadSPOVotingState(
					in.DB, in.Txn, in.NewEpoch-1,
				)
				if err != nil {
					return nil, fmt.Errorf(
						"load previous spo voting state: %w", err,
					)
				}
				if len(prev.Dist) > 0 {
					return nil, fmt.Errorf(
						"%w: mark[%d] is empty while mark[%d] holds %d "+
							"pools and EpochInput.CurrentBoundarySPOState "+
							"is nil (see "+
							"LedgerState.SetCurrentBoundarySPOStakeHook)",
						ErrMissingCurrentBoundarySPOState,
						tallyCtx.StakeEpoch,
						in.NewEpoch-1,
						len(prev.Dist),
					)
				}
			}
		}
		tallyCtx.SPOState = spoState
	}

	// Per the Conway spec, RATIFY operates on post-ENACT state. If the
	// enactment loop mutated pparams (e.g., ParameterChange or
	// HardForkInitiation), refresh the Conway pparams view so major
	// version and threshold reads reflect the updated values.
	if out.PParamsChanged {
		updatedConwayPParams, err := conwayGovernanceProtocolParameters(
			out.UpdatedPParams,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"resolve updated governance pparams: %w",
				err,
			)
		}
		if updatedConwayPParams == nil {
			return nil, fmt.Errorf(
				"governance pparams update returned pre-Conway type %T",
				out.UpdatedPParams,
			)
		}
		conwayPParams = updatedConwayPParams
	}
	// Keep RATIFY's staged protocol parameters local; only the later ENACT
	// boundary may publish them as the ledger's active parameters.
	ratificationPParams := out.UpdatedPParams

	majorVersion := conwayPParams.ProtocolVersion.Major
	// RATIFY uses the post-ENACT protocol version for both threshold
	// selection and action-specific SPO non-voter semantics.
	tallyCtx.MajorVersion = majorVersion
	// Computed after ENACT and reused across the RATIFY loop. The
	// RATIFY loop marks proposals but does not enact committee state.
	ccQuorum, err := conwayRatifyQuorum(
		ctx,
		in.Logger, in.DB, in.Txn, in.ConwayGenesis,
	)
	if err != nil {
		return nil, fmt.Errorf("get committee quorum: %w", err)
	}
	committee, err := in.DB.GetCommitteeMembers(ctx, in.Txn)
	if err != nil {
		return nil, fmt.Errorf("get post-enactment committee: %w", err)
	}
	constitution, err := in.DB.GetConstitution(in.Txn)
	if err != nil {
		return nil, fmt.Errorf("get post-enactment constitution: %w", err)
	}
	postEnactmentPParams, err := cbor.Encode(conwayPParams)
	if err != nil {
		return nil, fmt.Errorf("encode post-enactment pparams: %w", err)
	}
	verdicts.BoundarySnapshot.PostEnactmentPParams = postEnactmentPParams
	verdicts.BoundarySnapshot.Committee = governanceCommitteeMembers(committee)
	verdicts.BoundarySnapshot.CommitteeQuorum = ccQuorum.RatString()
	verdicts.BoundarySnapshot.Constitution = cloneConstitution(constitution)
	verdicts.BoundarySnapshot.PurposeRoots = governancePurposeRoots(
		rootsByPurpose,
	)

	// Accepted withdrawals consume this budget immediately, even though they
	// are not enacted until a later boundary.
	ratificationTreasuryRemaining := treasuryRemaining

	stillActive = orderParameterChangeChains(stillActive)
	sort.SliceStable(stillActive, func(i, j int) bool {
		return govActionPriority(stillActive[i]) <
			govActionPriority(stillActive[j])
	})

	// Log the tally scale before the loop so an unexpectedly slow or
	// stalled tally is visible in operator logs (a hang shows a
	// "starting" line with no matching completion) rather than
	// presenting as a silent stalled epoch rollover.
	tallyStart := time.Now()
	if in.Logger != nil && len(stillActive) > 0 {
		in.Logger.Info(
			"governance epoch tally starting",
			"component", "governance",
			"epoch", in.NewEpoch,
			"active_proposals", len(stillActive),
			"active_dreps", len(drepState.Dreps),
			"pool_snapshot_rows", len(spoState.Dist),
		)
	}

	// Resolved on the first rootless chained proposal and reused: the
	// trust boundary cannot change and stillActive is not mutated by the
	// loop, so genesis-synced tallies without such proposals pay nothing.
	var (
		bootstrapChecked bool
		bootstrapped     bool
		activeKeys       map[string]struct{}
	)
	recordUnevaluated := func(
		proposal *models.GovernanceProposal,
		reason string,
	) error {
		if !in.TallyUnevaluated {
			return nil
		}
		tally, err := TallyProposal(ctx, tallyCtx, proposal)
		if err != nil {
			return fmt.Errorf("tally unevaluated proposal: %w", err)
		}
		verdicts.Tallies = append(verdicts.Tallies, ProposalRatification{
			ProposalID:  proposal.ID,
			TxHash:      slices.Clone(proposal.TxHash),
			ActionIndex: proposal.ActionIndex,
			Tally:       *tally,
			Reason:      reason,
		})
		return nil
	}
	for i, proposal := range stillActive {
		actionType := lcommon.GovActionType(proposal.ActionType)
		purpose := govActionPurposeOf(actionType)

		// Parent chain check: look up the root by purpose so that,
		// e.g., an UpdateCommittee validates against the most recent
		// enacted committee-purpose action (which may be a
		// NoConfidence).
		var root *models.GovernanceProposal
		if purpose != purposeNone {
			root = rootsByPurpose[purpose]
		}
		if !validateParentChain(proposal, root) {
			// A chained proposal whose parent is neither the purpose
			// root nor an active or stored proposal means the snapshot
			// root was never seeded. Genesis-synced nodes derive roots
			// from their own enactments and keep the skip.
			if root == nil && proposal.ParentTxHash != nil &&
				purpose != purposeNone {
				if !bootstrapChecked {
					var err error
					bootstrapped, err = isMithrilBootstrapped(
						in.DB, in.Txn,
					)
					if err != nil {
						return nil, fmt.Errorf(
							"read Mithril trust boundary: %w", err,
						)
					}
					bootstrapChecked = true
				}
				if bootstrapped {
					if activeKeys == nil {
						activeKeys = activeProposalKeys(stillActive)
					}
					if err := checkMissingEnactedRoot(
						ctx, in.DB, in.Txn, proposal, root, activeKeys,
					); err != nil {
						return nil, err
					}
				}
			}
			if err := recordUnevaluated(
				proposal, RatifySkipParentNotRoot,
			); err != nil {
				return nil, err
			}
			continue
		}

		tally, err := TallyProposal(ctx, tallyCtx, proposal)
		if err != nil {
			return nil, fmt.Errorf("tally: %w", err)
		}
		// Decode the action once for every action-specific ratification
		// predicate. ParameterChange uses the touched parameter groups for
		// threshold selection in both Conway and Dijkstra, while
		// UpdateCommittee checks proposed member expiries against the current
		// epoch and committee term limit.
		action, decodeErr := decodeGovActionForPParams(
			proposal.GovActionCbor,
			proposal.ActionType,
			ratificationPParams,
		)
		if decodeErr != nil {
			if in.Logger != nil {
				in.Logger.Error(
					"skipping proposal: failed to decode governance action",
					"tx_hash",
					shortHash(proposal.TxHash),
					"action_index",
					proposal.ActionIndex,
					"action_type",
					proposal.ActionType,
					"error",
					decodeErr,
					"component",
					"governance",
				)
			}
			if err := recordUnevaluated(
				proposal, RatifySkipUndecodable,
			); err != nil {
				return nil, err
			}
			continue
		}
		var parameterChange lcommon.ParameterChangeGovAction
		if lcommon.GovActionType(proposal.ActionType) ==
			lcommon.GovActionTypeParameterChange {
			a, ok := action.(lcommon.ParameterChangeGovAction)
			if !ok {
				if in.Logger != nil {
					in.Logger.Error(
						"skipping proposal: decoded action is not a parameter change",
						"tx_hash",
						shortHash(proposal.TxHash),
						"action_index",
						proposal.ActionIndex,
						"got_type",
						fmt.Sprintf("%T", action),
						"component",
						"governance",
					)
				}
				if err := recordUnevaluated(
					proposal, RatifySkipUndecodable,
				); err != nil {
					return nil, err
				}
				continue
			}
			parameterChange = a
		}
		decision := ShouldRatify(RatifyInputs{
			Tally:           tally,
			PParams:         conwayPParams,
			ParameterChange: parameterChange,
			GovAction:       action,
			CurrentEpoch:    in.NewEpoch,
			ActiveDRepCount: activeDRepCount,
			ActiveCCCount:   activeCCCount,
			CommitteeAbsent: committeeAbsent(
				rootsByPurpose[purposeCommittee], in.ConwayGenesis,
				committeeState.CommitteePresent,
			),
			CCQuorum:              ccQuorum,
			MajorVersion:          majorVersion,
			CommitteeNoConfidence: ccInNoConfidence,
		})
		verdicts.Tallies = append(verdicts.Tallies, ProposalRatification{
			ProposalID:  proposal.ID,
			TxHash:      slices.Clone(proposal.TxHash),
			ActionIndex: proposal.ActionIndex,
			Tally:       *tally,
			Evaluated:   true,
			Decision:    decision,
			Reason:      decision.FailureReason,
		})
		if !decision.Ratified {
			continue
		}
		nextTreasuryRemaining, enactabilityErr := ratificationEnactmentPrecondition(
			ratificationPParams,
			in.UpdateFn,
			proposal,
			ratificationTreasuryRemaining,
		)
		if enactabilityErr != nil {
			if in.Logger != nil {
				in.Logger.Warn(
					"skipping proposal: enactment precondition failed",
					"component", "governance",
					"tx_hash", shortHash(proposal.TxHash),
					"action_index", proposal.ActionIndex,
					"action_type", proposal.ActionType,
					"error", enactabilityErr,
					"epoch", in.NewEpoch,
				)
			}
			last := &verdicts.Tallies[len(verdicts.Tallies)-1]
			last.Reason = RatifyEnactmentPrecondition
			continue
		}
		// Per CIP-1694, the deposit is returned at enactment (or
		// expiry), not at ratification. EnactProposal handles the
		// refund on the next epoch tick.
		ratifiedEpoch := in.NewEpoch
		ratifiedSlot := in.BoundarySlot
		proposal.RatifiedEpoch = &ratifiedEpoch
		proposal.RatifiedSlot = &ratifiedSlot
		verdicts.Ratified = append(verdicts.Ratified, proposal)
		verdicts.Tallies[len(verdicts.Tallies)-1].Accepted = true
		if purpose == purposeParameterChange {
			ratificationPParams, err = stageRatifiedParameterChange(
				ratificationPParams,
				in.UpdateFn,
				action,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"stage ratified parameter change %s#%d: %w",
					shortHash(proposal.TxHash),
					proposal.ActionIndex,
					err,
				)
			}
			updatedConwayPParams, err := conwayGovernanceProtocolParameters(
				ratificationPParams,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"resolve staged governance pparams: %w",
					err,
				)
			}
			if updatedConwayPParams == nil {
				return nil, fmt.Errorf(
					"staged governance pparams have pre-Conway type %T",
					ratificationPParams,
				)
			}
			conwayPParams = updatedConwayPParams
			majorVersion = conwayPParams.ProtocolVersion.Major
			tallyCtx.MajorVersion = majorVersion
			rootsByPurpose[purpose] = proposal
		}
		ratificationTreasuryRemaining = nextTreasuryRemaining
		// Conway RATIFY accepts nothing after a delaying action (NoConfidence,
		// UpdateCommittee, NewConstitution, HardForkInitiation) in the same
		// pass; only non-delaying actions keep the pass going.
		if isDelayingActionPurpose(purpose) {
			verdicts.BoundarySnapshot.Delayed = true
			for _, rest := range stillActive[i+1:] {
				if err := recordUnevaluated(
					rest, RatifySkipDelayed,
				); err != nil {
					return nil, err
				}
			}
			break
		}
	}

	// --- EXPIRY -------------------------------------------------------
	// RATIFY has now had its final chance to accept each expiring action.
	// Mark only proposals that remain unratified; accepted actions move to
	// ENACT on the next boundary.
	expiring, err := in.DB.GetExpiringGovernanceProposals(
		ctx,
		in.NewEpoch, in.Txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get expiring proposals: %w", err)
	}
	// The query predates this tick's ratified marks, which apply writes.
	ratifiedNow := make(map[string]struct{}, len(verdicts.Ratified))
	for _, p := range verdicts.Ratified {
		ratifiedNow[proposalIdentityKey(p)] = struct{}{}
	}
	for _, p := range expiring {
		if _, ok := ratifiedNow[proposalIdentityKey(p)]; ok {
			continue
		}
		verdicts.Expired = append(verdicts.Expired, p)
	}
	if len(stillActive) > 0 {
		// The pulser adds pending proposal deposits to the pool distribution
		// whether or not any action is put to the pools, so the
		// distribution is completed here rather than left to the tally.
		if err := tallyCtx.includeProposalDeposits(ctx, spoState); err != nil {
			return nil, err
		}
		dist := spoDistributionEntries(spoState.Dist)
		verdicts.BoundarySnapshot.SPODistribution = &dist
		verdicts.BoundarySnapshot.SPODistributionDelegated = true
	}
	verdicts.BoundarySnapshot.RatificationTreasury = ratificationTreasuryRemaining
	verdicts.BoundarySnapshot.Ratified = governanceActionRefs(verdicts.Ratified)
	verdicts.BoundarySnapshot.Expired = governanceActionRefs(verdicts.Expired)

	if in.Logger != nil && len(stillActive) > 0 {
		elapsed := time.Since(tallyStart)
		if elapsed >= slowGovernanceTallyThreshold {
			in.Logger.Warn(
				"governance epoch tally slow",
				"component", "governance",
				"epoch", in.NewEpoch,
				"active_proposals", len(stillActive),
				"active_dreps", len(drepState.Dreps),
				"duration", elapsed.String(),
			)
		} else {
			in.Logger.Debug(
				"governance epoch tally complete",
				"component", "governance",
				"epoch", in.NewEpoch,
				"active_proposals", len(stillActive),
				"duration", elapsed.String(),
			)
		}
	}

	return verdicts, nil
}

// applyRatification writes a decision's ratified and expired marks at the
// boundary slot and marks the expired actions' descendants.
func applyRatification(
	ctx context.Context,
	in *EpochInput,
	decision *RatificationDecision,
) (int, error) {
	for _, proposal := range decision.Ratified {
		if err := in.DB.SetGovernanceProposal(
			ctx,
			proposal, in.Txn,
		); err != nil {
			return 0, fmt.Errorf("mark ratified: %w", err)
		}
	}
	for _, p := range decision.Expired {
		expiredEpoch := in.NewEpoch
		expiredSlot := in.BoundarySlot
		p.ExpiredEpoch = &expiredEpoch
		p.ExpiredSlot = &expiredSlot
		if err := in.DB.SetGovernanceProposal(ctx, p, in.Txn); err != nil {
			return 0, fmt.Errorf("mark expired: %w", err)
		}
	}
	// Remove descendants only for actions that failed RATIFY. Accepted
	// actions remain pending enactment and retain their successor tree.
	replayedExpired, err := in.DB.GetExpiredGovernanceProposalsAt(
		ctx,
		in.NewEpoch,
		in.BoundarySlot,
		in.Txn,
	)
	if err != nil {
		return 0, fmt.Errorf("get boundary-expired proposals: %w", err)
	}
	expiredSeeds := append(
		append(make([]*models.GovernanceProposal, 0,
			len(replayedExpired)+len(decision.Expired)), replayedExpired...),
		decision.Expired...,
	)
	expiredNow := make(map[string]struct{}, len(decision.Expired))
	for _, proposal := range decision.Expired {
		expiredNow[proposalIdentityKey(proposal)] = struct{}{}
	}
	boundaryActive := make(
		[]*models.GovernanceProposal,
		0,
		len(decision.activeProposals),
	)
	for _, proposal := range decision.activeProposals {
		if _, expired := expiredNow[proposalIdentityKey(&proposal)]; expired {
			continue
		}
		if proposal.ExpiresEpoch >= in.NewEpoch &&
			proposal.EnactedEpoch == nil &&
			proposal.ExpiredEpoch == nil &&
			proposal.DeletedSlot == nil {
			// The sweep writes lifecycle fields; keep the decision reusable.
			candidate := proposal
			boundaryActive = append(boundaryActive, &candidate)
		}
	}
	expiredOrphanCount, err := removeOrphanedProposalsFromSet(
		ctx,
		in.DB,
		in.Txn,
		nil,
		expiredSeeds,
		nil,
		boundaryActive,
		in.NewEpoch,
		in.BoundarySlot,
		in.Logger,
	)
	if err != nil {
		return 0, fmt.Errorf("remove expired proposal descendants: %w", err)
	}
	if decision.BoundarySnapshot != nil && in.SaveBoundarySnapshot != nil {
		// A replayed boundary decides no new expirations because its
		// proposals are already marked, and the save replaces the row, so the
		// expirations stored at this boundary are the ones to retain.
		snapshot := *decision.BoundarySnapshot
		snapshot.Expired = boundaryExpiredRefs(
			decision.Expired,
			timeExpiredAt(replayedExpired),
		)
		if err := in.SaveBoundarySnapshot(
			ctx,
			&snapshot,
			in.Txn,
		); err != nil {
			return 0, fmt.Errorf("save governance boundary snapshot: %w", err)
		}
	}
	return expiredOrphanCount, nil
}

// timeExpiredAt keeps the proposals stored as expired at a boundary that
// RATIFY found expired by time (LedgerExpiredEpoch). The boundary also stamps
// the expired mark on every proposal it removes from the proposals set: the
// descendants of the actions expiring now, and the siblings of an enacted
// action and the subtrees of dropped ones, which are refunded at once and so
// carry the drop mark even when their lifetime has also lapsed. The ratify
// state's expired set lists none of those.
func timeExpiredAt(
	stored []*models.GovernanceProposal,
) []*models.GovernanceProposal {
	ret := make([]*models.GovernanceProposal, 0, len(stored))
	for _, p := range stored {
		if p == nil || p.LedgerExpiredEpoch() == nil ||
			p.DroppedEpoch != nil || p.RatifiedEpoch != nil {
			continue
		}
		ret = append(ret, p)
	}
	return ret
}

// boundaryExpiredRefs lists the decided expirations in decision order,
// followed by any other proposal already stored as expired at the boundary.
func boundaryExpiredRefs(
	decided []*models.GovernanceProposal,
	stored []*models.GovernanceProposal,
) []models.GovernanceActionRef {
	all := make([]*models.GovernanceProposal, 0, len(decided)+len(stored))
	all = append(all, decided...)
	all = append(all, stored...)
	seen := make(map[string]struct{}, len(all))
	unique := all[:0:0]
	for _, p := range all {
		if p == nil {
			continue
		}
		key := proposalIdentityKey(p)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, p)
	}
	return governanceActionRefs(unique)
}

func governanceActionRefs(
	proposals []*models.GovernanceProposal,
) []models.GovernanceActionRef {
	refs := make([]models.GovernanceActionRef, 0, len(proposals))
	for _, proposal := range proposals {
		if proposal == nil {
			continue
		}
		refs = append(refs, models.GovernanceActionRef{
			TxHash:      append([]byte(nil), proposal.TxHash...),
			ActionIndex: proposal.ActionIndex,
		})
	}
	return refs
}

func governanceCommitteeMembers(
	members []*models.CommitteeMember,
) []models.GovernanceCommitteeMember {
	ret := make([]models.GovernanceCommitteeMember, 0, len(members))
	for _, member := range members {
		ret = append(ret, models.GovernanceCommitteeMember{
			ColdCredentialTag: member.ColdCredentialTag,
			ColdCredential:    append([]byte(nil), member.ColdCredHash...),
			ExpiresEpoch:      member.ExpiresEpoch,
		})
	}
	return ret
}

func cloneConstitution(
	constitution *models.Constitution,
) *models.GovernanceConstitution {
	if constitution == nil {
		return nil
	}
	return &models.GovernanceConstitution{
		AnchorURL:  constitution.AnchorURL,
		AnchorHash: append([]byte(nil), constitution.AnchorHash...),
		PolicyHash: append([]byte(nil), constitution.PolicyHash...),
	}
}

// governancePurposeRoots records parameter, hard-fork, committee, and
// constitution roots in that order. Nil entries preserve a missing root.
func governancePurposeRoots(
	roots map[govActionPurpose]*models.GovernanceProposal,
) []*models.GovernanceActionRef {
	ret := make([]*models.GovernanceActionRef, 0, len(chainedPurposes))
	for _, purpose := range chainedPurposes {
		proposal := roots[purpose]
		if proposal == nil {
			ret = append(ret, nil)
			continue
		}
		ret = append(ret, &models.GovernanceActionRef{
			TxHash:      append([]byte(nil), proposal.TxHash...),
			ActionIndex: proposal.ActionIndex,
		})
	}
	return ret
}

// orderParameterChangeChains keeps the candidate order, except that a
// parameter change listed before its own parent is moved to immediately after
// that parent. SQL breaks same-slot ties by transaction hash, which is not a
// ledger rule, and imported proposals share their epoch's anchor slot. A child
// is always submitted after its parent and before anything from a later slot,
// so it must not be pushed behind later-slot proposals either: that would let
// a later competing sibling take the purpose root first.
func orderParameterChangeChains(
	proposals []*models.GovernanceProposal,
) []*models.GovernanceProposal {
	parameterChanges := make(map[string]bool)
	for _, proposal := range proposals {
		if lcommon.GovActionType(proposal.ActionType) ==
			lcommon.GovActionTypeParameterChange {
			parameterChanges[proposalIdentityKey(proposal)] = true
		}
	}
	if len(parameterChanges) < 2 {
		return proposals
	}

	ordered := make([]*models.GovernanceProposal, 0, len(proposals))
	emitted := make(map[string]bool, len(proposals))
	waiting := make(map[string][]*models.GovernanceProposal)
	emit := func(proposal *models.GovernanceProposal) {
		stack := []*models.GovernanceProposal{proposal}
		for len(stack) > 0 {
			next := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			ordered = append(ordered, next)
			key := proposalIdentityKey(next)
			emitted[key] = true
			children := waiting[key]
			delete(waiting, key)
			for _, child := range slices.Backward(children) {
				stack = append(stack, child)
			}
		}
	}
	for _, proposal := range proposals {
		parentKey := proposalParentKey(proposal)
		if parameterChanges[proposalIdentityKey(proposal)] &&
			parameterChanges[parentKey] && !emitted[parentKey] {
			waiting[parentKey] = append(waiting[parentKey], proposal)
			continue
		}
		emit(proposal)
	}
	// Only an ancestry cycle, which the chain cannot produce, leaves a
	// proposal waiting here.
	for _, proposal := range proposals {
		if !emitted[proposalIdentityKey(proposal)] {
			ordered = append(ordered, proposal)
		}
	}
	return ordered
}

func cloneGovernanceProtocolParameters(
	pparams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	return eras.CloneGovernanceProtocolParameters(pparams)
}

// ratificationEnactmentPrecondition checks the deterministic failure surfaces
// required before RATIFY may accept a proposal. It also returns the running
// treasury budget after accepting a treasury withdrawal. Database writes are
// deliberately not attempted here. Once this preflight succeeds, an error from
// the later ENACT pass is treated as operational and aborts the epoch.
func ratificationEnactmentPrecondition(
	pparams lcommon.ProtocolParameters,
	updateFn func(lcommon.ProtocolParameters, any) (lcommon.ProtocolParameters, error),
	proposal *models.GovernanceProposal,
	treasuryRemaining uint64,
) (uint64, error) {
	if proposal == nil {
		return treasuryRemaining, errors.New("nil proposal")
	}
	if proposal.Deposit > 0 {
		if _, _, err := rewardAccountStakeCredential(
			proposal.ReturnAddress,
		); err != nil {
			return treasuryRemaining, fmt.Errorf(
				"proposal deposit return: %w",
				err,
			)
		}
	}
	action, err := decodeGovActionForPParams(
		proposal.GovActionCbor,
		proposal.ActionType,
		pparams,
	)
	if err != nil {
		return treasuryRemaining, fmt.Errorf("decode gov action: %w", err)
	}

	switch a := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		candidate, err := cloneGovernanceProtocolParameters(pparams)
		if err != nil {
			return treasuryRemaining, err
		}
		if _, err := updateFn(candidate, a.ParamUpdate); err != nil {
			return treasuryRemaining, fmt.Errorf("apply param update: %w", err)
		}
	case *gdijkstra.DijkstraParameterChangeGovAction:
		candidate, err := cloneGovernanceProtocolParameters(pparams)
		if err != nil {
			return treasuryRemaining, err
		}
		if _, err := updateFn(candidate, a.ParamUpdate); err != nil {
			return treasuryRemaining, fmt.Errorf("apply param update: %w", err)
		}
	case *lcommon.HardForkInitiationGovAction:
		candidate, err := cloneGovernanceProtocolParameters(pparams)
		if err != nil {
			return treasuryRemaining, err
		}
		if _, err := setProtocolVersion(
			candidate,
			a.ProtocolVersion.Major,
			a.ProtocolVersion.Minor,
		); err != nil {
			return treasuryRemaining, fmt.Errorf("schedule hard fork: %w", err)
		}
	case *lcommon.TreasuryWithdrawalGovAction:
		total, err := treasuryWithdrawalTotal(a)
		if err != nil {
			return treasuryRemaining, err
		}
		if total > treasuryRemaining {
			return treasuryRemaining, fmt.Errorf(
				"treasury withdrawal of %d exceeds running ratification budget %d",
				total,
				treasuryRemaining,
			)
		}
		for rewardAddr := range a.Withdrawals {
			if rewardAddr == nil {
				return treasuryRemaining, errors.New(
					"nil treasury withdrawal reward address",
				)
			}
			rewardAddrBytes, err := rewardAddr.Bytes()
			if err != nil {
				return treasuryRemaining, fmt.Errorf(
					"encode treasury withdrawal reward address: %w",
					err,
				)
			}
			if _, _, err := rewardAccountStakeCredential(
				rewardAddrBytes,
			); err != nil {
				return treasuryRemaining, fmt.Errorf(
					"treasury withdrawal reward account: %w",
					err,
				)
			}
		}
		return treasuryRemaining - total, nil
	case *lcommon.UpdateCommitteeGovAction:
		if a.Quorum.Rat == nil || a.Quorum.Sign() < 0 {
			return treasuryRemaining, errors.New(
				"committee quorum must be non-negative",
			)
		}
	case *lcommon.InfoGovAction:
		// RATIFY rejects Info actions before calling this preflight. A legacy
		// row can nevertheless already carry a ratification marker, and the
		// existing ENACT path finalizes that row without action-specific side
		// effects. It is therefore not a deterministic EnactProposal failure.
	case *lcommon.NoConfidenceGovAction,
		*lcommon.NewConstitutionGovAction:
		// These actions have no additional deterministic local precondition.
	default:
		return treasuryRemaining, fmt.Errorf(
			"unsupported gov action type %T",
			action,
		)
	}
	return treasuryRemaining, nil
}

// stakeEpochFor returns the epoch whose "mark" snapshot the SPO
// ratification tally at the boundary into newEpoch must use.
//
// Derived from cardano-ledger's Conway/Rules/Epoch.hs (master and tag
// cardano-ledger-conway-1.16.0.0 agree): SNAP runs first in the EPOCH
// transition, producing snapshots1, and `ssStakeMarkPoolDistr snapshots1`
// seeds the fresh DRep pulser for the epoch the boundary opens
// (`setFreshDRepPulsingState eNo stakePoolDistr`). That pulser is not
// evaluated until RATIFY at the *next* boundary transition -- so upstream's
// RATIFY at the boundary into epoch X consumes the mark captured by SNAP at
// the boundary into X-1.
//
// Dingo does not run an incremental pulser: it makes the ratify decision in
// full at one boundary tick and defers ENACT to the next tick (see
// ProcessEpoch's ENACT-before-RATIFY ordering and its caller in
// ledger/chainsync.go). So dingo's decision at the boundary into M is what
// reproduces upstream's decision at the boundary into M+1 -- which, by the
// rule above, consumes mark[(M+1)-1] = mark[M]. M here is newEpoch: this
// tick's ratify decision, taken at the boundary into newEpoch, must use
// mark[newEpoch].
//
// Confirmed against the Preview Plomin hard fork: mark[742]'s
// SPO yes ratio was 0.6283 (>= the 0.51 pvtHardForkInitiation threshold),
// matching the real network's ratified_epoch=742/enacted_epoch=743; mark[740]
// (0.4779) and mark[741] (0.4757) do not clear the threshold and reproduce
// the observed permanent-stall bug when used instead.
//
// The persisted mark[newEpoch] row is not readable from the
// pool_stake_snapshot table until the very end of the boundary transaction
// that computes this value (it needs the new epoch's nonce and
// post-enactment protocol version, both decided after RATIFY runs) -- see
// EpochInput.CurrentBoundarySPOState, which is how a real epoch-rollover
// caller supplies this same-boundary data instead.
func stakeEpochFor(newEpoch uint64) uint64 {
	return newEpoch
}

// predictedBoundaryStakeEpochFor returns the epoch whose "mark" snapshot
// EvaluateRatifiableHardForkInitiation tallies SPO votes against while
// currentEpoch is still being applied.
//
// It is deliberately not the stakeEpochFor(currentEpoch+1) the boundary it
// predicts will consume. SNAP captures that snapshot at the boundary itself,
// from ledger state that keeps moving until the boundary slot, so no
// mid-epoch caller can read it: LoadSPOVotingState would find no rows and
// tally a zero SPO denominator, which refuses every action. mark[currentEpoch]
// -- written at the boundary that opened the current epoch -- is the most
// recent distribution that is durably committed and can no longer move.
//
// So the mid-epoch answer is an estimate, and that is what makes it advisory:
// votes do freeze at the voting deadline, but the SPO denominator does not,
// and stake moving across the boundary can carry an action over or under its
// threshold after this answer was computed. Preview's Plomin hard fork
// straddled the 0.51 SPO threshold exactly that way --
// mark[741] 0.4757 against mark[742] 0.6283 -- so the mid-epoch check
// published nothing through epoch 741 and the boundary into 742 ratified.
// The boundary decision is the authoritative one; this one only surfaces it
// early when the two snapshots agree.
//
// Estimating mark[currentEpoch+1] from live stake instead would be worse:
// LedgerState.transitionInfo feeds hardfork.BuildSummary, which bounds the
// current era at the announced boundary and appends a successor era, and
// verify_header.go's forecast-horizon gate reads that summary. An estimate
// that can still move before the boundary buys an earlier announcement by
// risking a wrong one, and a wrong era layout is the more damaging error.
func predictedBoundaryStakeEpochFor(currentEpoch uint64) uint64 {
	return currentEpoch
}

// activeDRepCountForRatify returns the boundary's precomputed voter count
// when one was captured, and otherwise counts under the pre-bump expiries.
func (in *EpochInput) activeDRepCountForRatify(
	ctx context.Context,
) (int, error) {
	if in.hasPreBumpActiveDRepCount {
		return in.preBumpActiveDRepCount, nil
	}
	return countActiveDRepsWithExpiries(
		ctx, in.DB, in.Txn, in.NewEpoch, in.preBumpDRepExpiry,
	)
}

// countActiveDRepsWithExpiries is countActiveDReps with stored DRep expiries
// replaced by expiryOverride where it holds the DRep.
func countActiveDRepsWithExpiries(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
	expiryOverride map[string]uint64,
) (int, error) {
	dreps, err := db.GetActiveDreps(ctx, txn)
	if err != nil {
		return 0, err
	}
	active := 0
	for _, drep := range dreps {
		if drepActiveAtEpoch(drep, currentEpoch, expiryOverride) {
			active++
		}
	}
	return active, nil
}

// countActiveDReps returns the number of credential-backed DReps
// eligible to vote in currentEpoch. AlwaysAbstain / AlwaysNoConfidence
// virtual DReps are not counted.
func countActiveDReps(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
) (int, error) {
	dreps, err := db.GetActiveDreps(ctx, txn)
	if err != nil {
		return 0, err
	}
	active := 0
	for _, drep := range dreps {
		if drepActiveAtEpoch(drep, currentEpoch, nil) {
			active++
		}
	}
	return active, nil
}

// drepActiveAtEpoch reports whether drep may vote in currentEpoch.
// expiryOverride, when it holds the DRep, replaces the stored expiry.
func drepActiveAtEpoch(
	drep *models.Drep,
	currentEpoch uint64,
	expiryOverride map[string]uint64,
) bool {
	if drep == nil {
		return false
	}
	expiry := drep.ExpiryEpoch
	if override, ok := expiryOverride[drepExpiryKey(drep)]; ok {
		expiry = override
	}
	return expiry == 0 || expiry >= currentEpoch
}

func drepExpiryKey(drep *models.Drep) string {
	return models.StakeCredentialRef{
		Tag: drep.CredentialTag,
		Key: drep.Credential,
	}.MapKey()
}

// snapshotDRepExpiries returns every registered DRep's stored expiry epoch
// and how many of them may vote in currentEpoch, from one DRep load.
func snapshotDRepExpiries(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	currentEpoch uint64,
) (map[string]uint64, int, error) {
	dreps, err := db.GetActiveDreps(ctx, txn)
	if err != nil {
		return nil, 0, err
	}
	expiries := make(map[string]uint64, len(dreps))
	active := 0
	for _, drep := range dreps {
		if drep == nil {
			continue
		}
		expiries[drepExpiryKey(drep)] = drep.ExpiryEpoch
		if drepActiveAtEpoch(drep, currentEpoch, nil) {
			active++
		}
	}
	return expiries, active, nil
}

func committeeNoConfidenceState(
	committeeRoot *models.GovernanceProposal,
) bool {
	return committeeRoot != nil &&
		lcommon.GovActionType(committeeRoot.ActionType) ==
			lcommon.GovActionTypeNoConfidence
}

func committeeAbsent(
	committeeRoot *models.GovernanceProposal,
	genesis *conway.ConwayGenesis,
	hasStoredMembers bool,
) bool {
	if committeeRoot != nil {
		return lcommon.GovActionType(committeeRoot.ActionType) !=
			lcommon.GovActionTypeUpdateCommittee
	}
	if hasStoredMembers {
		return false
	}
	return genesis == nil
}

func govActionPriority(proposal *models.GovernanceProposal) int {
	if proposal == nil {
		return 7
	}
	actionType := lcommon.GovActionType(proposal.ActionType)
	switch actionType {
	case lcommon.GovActionTypeNoConfidence:
		return 0
	case lcommon.GovActionTypeUpdateCommittee:
		return 1
	case lcommon.GovActionTypeNewConstitution:
		return 2
	case lcommon.GovActionTypeHardForkInitiation:
		return 3
	case lcommon.GovActionTypeParameterChange:
		return 4
	case lcommon.GovActionTypeTreasuryWithdrawal:
		return 5
	case lcommon.GovActionTypeInfo:
		return 6
	default:
		return 7
	}
}

func stageRatifiedParameterChange(
	pparams lcommon.ProtocolParameters,
	updateFn func(lcommon.ProtocolParameters, any) (lcommon.ProtocolParameters, error),
	action lcommon.GovAction,
) (lcommon.ProtocolParameters, error) {
	var update any
	switch parameterChange := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		update = parameterChange.ParamUpdate
	case *gdijkstra.DijkstraParameterChangeGovAction:
		update = parameterChange.ParamUpdate
	default:
		return nil, fmt.Errorf("unexpected parameter-change action %T", action)
	}
	stagedPParams, err := cloneGovernanceProtocolParameters(pparams)
	if err != nil {
		return nil, fmt.Errorf("clone staged protocol parameters: %w", err)
	}
	stagedPParams, err = updateFn(stagedPParams, update)
	if err != nil {
		return nil, fmt.Errorf("apply staged parameter update: %w", err)
	}
	return stagedPParams, nil
}

func isDelayingActionPurpose(purpose govActionPurpose) bool {
	switch purpose {
	case purposeCommittee, purposeConstitution, purposeHardFork:
		return true
	case purposeNone, purposeParameterChange:
		return false
	default:
		return false
	}
}

// refundProposalDeposit returns the proposal deposit to the proposer when
// the return reward account is still registered. If the reward account is
// missing or inactive, the unclaimed deposit returns to the treasury.
func refundProposalDeposit(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	proposal *models.GovernanceProposal,
	slot uint64,
) error {
	return refundProposalDepositFromSource(
		ctx, db, txn, proposal, slot, proposalRewardSourceHash(proposal),
	)
}

func refundProposalDepositFromSource(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	proposal *models.GovernanceProposal,
	slot uint64,
	sourceHash []byte,
) error {
	if proposal == nil || proposal.Deposit == 0 {
		return nil
	}
	if db == nil {
		return errors.New("nil database")
	}
	credentialTag, stakeCredential, err := rewardAccountStakeCredential(
		proposal.ReturnAddress,
	)
	if err != nil {
		return err
	}
	credited, err := CreditRegisteredRewardAccountAfterSnapshot(
		ctx,
		db,
		txn,
		credentialTag,
		stakeCredential,
		proposal.Deposit,
		slot,
		// The proposal tx hash plus action index is the per-event credit
		// discriminator: it keeps two refunds to the same return account in
		// one epoch as distinct journal rows and makes a crash-replayed
		// boundary refund idempotent.
		sourceHash,
	)
	if err != nil {
		return err
	}
	if !credited {
		if err := AddUnclaimedToTreasury(
			db,
			txn,
			proposal.Deposit,
			slot,
		); err != nil {
			return fmt.Errorf(
				"return unclaimed proposal deposit to treasury: %w",
				err,
			)
		}
	}
	return nil
}

// removeOrphanedProposals removes the losing branches of governance purpose
// chains. Descendants of enacted proposals remain eligible to follow the new
// root. Active siblings that share the enacted proposal's former parent and
// purpose are removed with their full subtrees. Expired proposals instead
// remove their own descendant subtrees.
func removeOrphanedProposals(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	enacted []*models.GovernanceProposal,
	expired []*models.GovernanceProposal,
	dropped []*models.GovernanceProposal,
	activeEpoch uint64,
	epoch uint64,
	slot uint64,
	logger *slog.Logger,
) (int, error) {
	active, err := db.GetActiveGovernanceProposals(ctx, activeEpoch, txn)
	if err != nil {
		return 0, fmt.Errorf("get active governance proposals: %w", err)
	}
	return removeOrphanedProposalsFromSet(
		ctx, db, txn, enacted, expired, dropped, active, epoch, slot, logger,
	)
}

func removeOrphanedProposalsFromSet(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	enacted []*models.GovernanceProposal,
	expired []*models.GovernanceProposal,
	dropped []*models.GovernanceProposal,
	active []*models.GovernanceProposal,
	epoch uint64,
	slot uint64,
	logger *slog.Logger,
) (int, error) {
	children := make(map[string][]*models.GovernanceProposal)
	for _, proposal := range active {
		children[proposalParentKey(proposal)] = append(
			children[proposalParentKey(proposal)],
			proposal,
		)
	}
	enactmentSeeds := make([]*models.GovernanceProposal, 0)
	for _, winner := range enacted {
		winnerPurpose := govActionPurposeOf(
			lcommon.GovActionType(winner.ActionType),
		)
		if winnerPurpose == purposeNone {
			continue
		}
		for _, sibling := range children[proposalParentKey(winner)] {
			if govActionPurposeOf(
				lcommon.GovActionType(sibling.ActionType),
			) == winnerPurpose {
				enactmentSeeds = append(enactmentSeeds, sibling)
			}
		}
	}
	expirySeeds := make([]*models.GovernanceProposal, 0, len(expired))
	for _, proposal := range expired {
		expirySeeds = append(
			expirySeeds, children[proposalIdentityKey(proposal)]...,
		)
	}
	dropSeeds := make([]*models.GovernanceProposal, 0, len(dropped))
	for _, proposal := range dropped {
		dropSeeds = append(
			dropSeeds, children[proposalIdentityKey(proposal)]...,
		)
	}

	// cardano-ledger removes competing siblings of an enacted action in the
	// same EPOCH tick as the enactment and unions them with the enacted
	// action's own deposit before calling returnProposalDeposits (Conway
	// Rules/Epoch.hs `allRemovedGovActions`), so an enactment-driven removal
	// refunds now, exactly like the winner's deposit did in EnactProposal.
	// Only the expiry-driven sweep defers deposit return, because the proposal
	// is removed from the tree one boundary after expiry is recorded. The
	// enactment sweep runs first so a proposal reachable both ways follows
	// enactment timing.
	removed := make(map[string]struct{})
	count := 0
	sweep := func(
		seeds []*models.GovernanceProposal,
		refundNow bool,
	) error {
		queue := append(
			make([]*models.GovernanceProposal, 0, len(seeds)), seeds...,
		)
		for len(queue) > 0 {
			proposal := queue[0]
			queue = queue[1:]
			identity := proposalIdentityKey(proposal)
			if _, ok := removed[identity]; ok {
				continue
			}
			removed[identity] = struct{}{}
			expiredEpoch := epoch
			expiredSlot := slot
			proposal.ExpiredEpoch = &expiredEpoch
			proposal.ExpiredSlot = &expiredSlot
			if refundNow {
				if err := refundProposalDeposit(
					ctx,
					db, txn, proposal, slot,
				); err != nil {
					return fmt.Errorf(
						"refund removed proposal deposit %s#%d: %w",
						shortHash(proposal.TxHash),
						proposal.ActionIndex,
						err,
					)
				}
				// Stamping the drop here keeps the refund a single event:
				// the DROP step skips a proposal that already carries
				// dropped_epoch, and a reprocessed boundary replays this
				// refund through GetDroppedGovernanceProposalsAt instead of
				// issuing a second one.
				droppedEpoch := epoch
				droppedSlot := slot
				proposal.DroppedEpoch = &droppedEpoch
				proposal.DroppedSlot = &droppedSlot
			}
			if err := db.SetGovernanceProposal(ctx, proposal, txn); err != nil {
				return fmt.Errorf(
					"mark removed proposal expired %s#%d: %w",
					shortHash(proposal.TxHash), proposal.ActionIndex, err,
				)
			}
			if logger != nil {
				logger.Info(
					"removed competing governance proposal",
					"component", "governance",
					"tx_hash", shortHash(proposal.TxHash),
					"action_index", proposal.ActionIndex,
					"epoch", epoch,
				)
			}
			queue = append(queue, children[identity]...)
			count++
		}
		return nil
	}
	if err := sweep(enactmentSeeds, true); err != nil {
		return count, err
	}
	if err := sweep(expirySeeds, false); err != nil {
		return count, err
	}
	if err := sweep(dropSeeds, true); err != nil {
		return count, err
	}
	return count, nil
}

func proposalIdentityKey(proposal *models.GovernanceProposal) string {
	if proposal == nil {
		return ""
	}
	return fmt.Sprintf("%x#%d", proposal.TxHash, proposal.ActionIndex)
}

func proposalParentKey(proposal *models.GovernanceProposal) string {
	if proposal == nil || len(proposal.ParentTxHash) == 0 ||
		proposal.ParentActionIdx == nil {
		return "root"
	}
	return fmt.Sprintf(
		"%x#%d",
		proposal.ParentTxHash,
		*proposal.ParentActionIdx,
	)
}

func rewardAccountStakeCredential(returnAddress []byte) (uint8, []byte, error) {
	addr, err := lcommon.NewAddressFromBytes(returnAddress)
	if err != nil {
		return 0, nil, fmt.Errorf("decode return reward account: %w", err)
	}
	var credentialTag uint8
	switch addr.Type() {
	case lcommon.AddressTypeNoneKey:
		credentialTag = uint8(lcommon.CredentialTypeAddrKeyHash)
	case lcommon.AddressTypeNoneScript:
		credentialTag = uint8(lcommon.CredentialTypeScriptHash)
	default:
		return 0, nil, fmt.Errorf(
			"return address is not a reward account: address type %d",
			addr.Type(),
		)
	}
	stakeHash := addr.StakeKeyHash()
	return credentialTag, append([]byte(nil), stakeHash[:]...), nil
}

// shortHash returns a hex-encoded prefix of a tx hash for logging.
// Safe when the hash is shorter than 8 bytes (malformed DB rows).
func shortHash(h []byte) string {
	return hex.EncodeToString(h[:min(len(h), 8)])
}

// defaultCCQuorum is the last-resort fallback when Conway genesis is
// unavailable (e.g., pre-Conway networks or in tests). Matches the
// common Conway genesis default so CC-gated actions cannot silently
// auto-approve.
var defaultCCQuorum = big.NewRat(2, 3)

// conwayRatifyQuorum returns the CC quorum used by ShouldRatify. It
// prefers enacted committee state, reads the initial threshold from
// Conway genesis when available, and falls back to the 2/3 default.
func conwayRatifyQuorum(
	ctx context.Context,
	logger *slog.Logger,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	genesis *conway.ConwayGenesis,
) (*big.Rat, error) {
	if db != nil {
		quorum, err := db.GetCommitteeQuorum(ctx, txn)
		if err != nil {
			return nil, err
		}
		if quorum != nil {
			return quorum, nil
		}
	}
	if genesis != nil && genesis.Committee.Threshold != nil &&
		genesis.Committee.Threshold.Rat != nil {
		return genesis.Committee.Threshold.Rat, nil
	}
	if logger != nil {
		logger.Debug(
			"using fallback CC quorum (Conway genesis unavailable)",
			"quorum", "2/3",
			"component", "governance",
		)
	}
	return defaultCCQuorum, nil
}

// EffectiveCommitteeQuorum returns the committee quorum currently in force:
// the enacted threshold when there is one, else the Conway genesis one, else
// the 2/3 default. The result is a copy the caller may modify.
func EffectiveCommitteeQuorum(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	genesis *conway.ConwayGenesis,
) (*big.Rat, error) {
	quorum, err := conwayRatifyQuorum(ctx, nil, db, txn, genesis)
	if err != nil {
		return nil, err
	}
	return new(big.Rat).Set(quorum), nil
}

// spoDistributionEntries lists the voting stake of each pool in the pool
// distribution.
func spoDistributionEntries(
	rows []*models.PoolStakeSnapshot,
) []models.PoolStakeEntry {
	out := make([]models.PoolStakeEntry, 0, len(rows))
	for _, row := range rows {
		if !InPoolDistribution(row) {
			continue
		}
		out = append(out, models.PoolStakeEntry{
			PoolKeyHash: append([]byte(nil), row.PoolKeyHash...),
			Stake:       uint64(row.TotalStake),
		})
	}
	return out
}
