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

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	shelley "github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

var errRestartLedgerPipeline = errors.New(
	"restart ledger pipeline after local state recovery",
)

// restartAfterRecovery is what a processing pass returns once a recovery has
// rewound a rejected block. The pipeline loop restarts on the sentinel alone,
// but manual block processing has no loop: its caller receives this error
// directly, so it must also carry the rejection that caused the rewind.
func (ls *LedgerState) restartAfterRecovery(cause error) error {
	if !ls.config.ManualBlockProcessing {
		return errRestartLedgerPipeline
	}
	return fmt.Errorf("%w: %w", errRestartLedgerPipeline, cause)
}

var errHaltLedgerPipeline = errors.New(
	"persistent tx validation failure after recovery attempts",
)

// errStaleChainIterator is returned by ledgerProcessBlock when a block's
// prev-hash doesn't match the current ledger tip. This signals that the
// chain iterator has been made stale by a concurrent rollback: the iterator's
// nextBlockIndex skipped ahead past the first new fork block and is now
// returning a block that extends a branch we are no longer on. The ledger
// pipeline must restart so its iterator rewinds to the current tip.
var errStaleChainIterator = errors.New(
	"block does not fit chain tip: stale iterator after rollback",
)

type txValidationError struct {
	BlockPoint ocommon.Point
	TxHash     []byte
	Inputs     []lcommon.TransactionInput
	Cause      error
}

func (e *txValidationError) Error() string {
	return fmt.Sprintf(
		"tx %s validation failure at slot %d: %v",
		hex.EncodeToString(e.TxHash),
		e.BlockPoint.Slot,
		e.Cause,
	)
}

func (e *txValidationError) Unwrap() error {
	return e.Cause
}

// maxAtTipRecoveryAttempts caps the depth schedule for recovering from the
// same persistent at-tip validation failure. Each attempt rewinds the primary
// chain progressively deeper to give chainselection room to pick a different
// fork. After the cap, recovery keeps retrying at the deepest rewind depth and
// relies on ChainSync peer rotation to find a valid candidate chain.
const maxAtTipRecoveryAttempts = 3

// maxAtTipRecoveryDescents caps how many consecutive *distinct* at-tip failures
// may fail to advance (each at a slot at or below the previous distinct
// failure) before at-tip recovery declares itself non-converging and stops
// rewinding the primary chain deeper. Distinct failures each reset the
// same-block escalation to attempt 1, so without this bound the escalate-and-cap
// logic never engages and the primary chain is rewound a stability window
// deeper every cycle, falling unboundedly behind the wall clock.
// Once tripped, recovery holds at the ledger tip until the ledger makes forward
// progress past the failing region, relying on ChainSync re-delivery rather
// than a destructive descent that no rewind can fix (e.g. a local
// false-positive validation rejection).
const maxAtTipRecoveryDescents = 2

// maxReplayRecoveryNoProgress caps consecutive unresolved-producer replay
// recoveries that rebuild only to the same (or an older) applied ledger tip.
// The failing block may change and creep forward while the applied high-water
// mark remains fixed, so the ledger tip—not the failure identity—is the
// convergence signal. Once tripped, recovery stops pruning another
// security-parameter window and holds at the applied tip while forcing a fresh
// ChainSync connection.
const maxReplayRecoveryNoProgress = 2

// maxMithrilBoundaryRecoveryRejections bounds how many successful validation
// recovery attempts may refuse a rewind at the Mithril trust boundary without
// advancing the applied ledger tip before the failure is declared
// unrepairable.
//
// The bound covers the whole legal rewind space. A boundary rejection rewinds
// to the applied ledger tip -- the deepest point recovery may reach without
// crossing the anchor -- and asks ChainSync for a fresh intersection, so one
// rejection per scheduled rewind depth exhausts every target the schedule can
// produce, plus one for the capped retry the schedule settles on. Past that,
// every legal target has been replayed and returned the same verdict.
const maxMithrilBoundaryRecoveryRejections = maxAtTipRecoveryAttempts + 1

type mithrilBoundaryRecoveryProgress struct {
	highWaterTipSlot uint64
	rejections       int
	halted           bool
}

type atTipRecoveryAttempt struct {
	BlockPoint ocommon.Point
	TxHash     []byte
	Attempts   int
}

type atTipRecoveryFloor struct {
	Point      ocommon.Point
	BlockIndex uint64
}

func newAtTipRecoveryAttempt(
	validationErr *txValidationError,
) *atTipRecoveryAttempt {
	blockPoint := validationErr.BlockPoint
	blockPoint.Hash = append([]byte(nil), blockPoint.Hash...)
	return &atTipRecoveryAttempt{
		BlockPoint: blockPoint,
		TxHash:     append([]byte(nil), validationErr.TxHash...),
		Attempts:   1,
	}
}

func (a *atTipRecoveryAttempt) matches(
	validationErr *txValidationError,
) bool {
	return a != nil &&
		validationErr.BlockPoint.Slot == a.BlockPoint.Slot &&
		bytes.Equal(validationErr.BlockPoint.Hash, a.BlockPoint.Hash) &&
		bytes.Equal(validationErr.TxHash, a.TxHash)
}

type replayRecoveryCandidate struct {
	Input         lcommon.TransactionInput
	ProducerTx    *models.Transaction
	ProducerBlock models.Block
	RollbackPoint ocommon.Point
	Strategy      string
	// ProducerUnresolved reports that at least one failing input had no
	// resolvable producer, whichever candidate supplied the rollback anchor.
	// It gates the primary-chain rewind; Strategy remains a log label.
	ProducerUnresolved bool
}

type replayRecoveryPendingInput struct {
	Input   lcommon.TransactionInput
	MaxSlot uint64
	// SpentCeiling is the highest slot whose spend counts as applied ledger
	// history. Zero disables the spent-row check. Only the failing
	// transaction's own inputs carry a ceiling: the inputs, collateral, and
	// reference inputs walked from a resolved producer are provenance
	// dependencies, and their spend state says nothing about whether the
	// failing block carries a bad input.
	SpentCeiling uint64
}

type replayRecoveryResolvedProducer struct {
	Input         lcommon.TransactionInput
	ProducerTx    *models.Transaction
	ProducerBlock models.Block
	Tx            lcommon.Transaction
	Strategy      string
}

type replayRecoveryChainIndex struct {
	Txs         map[string]replayRecoveryChainTx
	OldestBlock *models.Block
}

type replayRecoveryChainTx struct {
	Block models.Block
	Tx    lcommon.Transaction
}

func collectReferencedInputs(
	tx lcommon.Transaction,
) []lcommon.TransactionInput {
	var ret []lcommon.TransactionInput
	seen := make(map[string]struct{})
	appendInputs := func(inputs []lcommon.TransactionInput) {
		for _, input := range inputs {
			key := input.String()
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			ret = append(ret, input)
		}
	}
	appendInputs(tx.Inputs())
	appendInputs(tx.Collateral())
	appendInputs(tx.ReferenceInputs())
	return ret
}

func (ls *LedgerState) tryRecoverFromTxValidationError(
	err error,
) (bool, error) {
	var validationErr *txValidationError
	if !errors.As(err, &validationErr) {
		return false, nil
	}
	if isDeterministicTxValidationError(validationErr.Cause) {
		return ls.recoverFromDeterministicTxValidationError(validationErr)
	}
	if ls.IsAtTip() {
		return ls.recoverAtTipFromTxValidationError(validationErr)
	}
	candidate, err := ls.findReplayRecoveryCandidate(validationErr)
	if err != nil {
		return false, err
	}
	if candidate == nil {
		return false, nil
	}
	producerTxHash := candidate.Input.Id().String()
	if candidate.ProducerTx != nil {
		producerTxHash = hex.EncodeToString(candidate.ProducerTx.Hash)
	}
	if ls.recoveryRollbackExceedsMithrilBoundary(candidate.RollbackPoint) {
		if err := ls.rejectReplayRecoveryAtMithrilBoundary(
			validationErr,
			candidate,
			producerTxHash,
		); err != nil {
			return false, err
		}
		return true, nil
	}
	rewindPrimaryChain := candidate.ProducerUnresolved &&
		ls.config.ChainManager != nil
	rewindPoint := candidate.RollbackPoint
	replayHolding := false
	wasReplayHolding := false
	primaryChainAlreadyHeld := false
	var ledgerTip ochainsync.Tip
	if rewindPrimaryChain {
		ls.RLock()
		ledgerTip = ls.currentTip
		ls.RUnlock()
		wasReplayHolding = ls.replayRecoveryHolding
		replayHolding = ls.observeReplayRecoveryTip(ledgerTip.Point.Slot)
		if replayHolding {
			rewindPoint = ledgerTip.Point
			// The applied high-water mark can trail currentTip when a prior
			// slot-based rollback left the tip above durable state. Holding at
			// that decoupled tip repeats the same recovery loop; use the durable
			// floor only when it is also on the current primary chain.
			floor, ok, ferr := ls.durableAppliedFloor()
			if ferr != nil {
				return false, fmt.Errorf(
					"determine durable applied floor for replay hold: %w",
					ferr,
				)
			}
			if ok {
				onChain, ferr := ls.primaryChainContainsPoint(
					context.Background(),
					floor,
				)
				if ferr != nil {
					return false, fmt.Errorf(
						"check durable applied floor on primary chain: %w",
						ferr,
					)
				}
				if onChain && replayHoldUsesDurableFloor(rewindPoint, floor) {
					rewindPoint = floor
				}
			}
			primaryChainAlreadyHeld = ls.chain.Tip().Point.Slot < rewindPoint.Slot
		}
	}
	recoveryAction := "rewinding metadata state"
	if rewindPrimaryChain {
		recoveryAction = "rewinding primary chain and metadata state"
	}
	ls.config.Logger.Warn(
		"detected inconsistent local ledger state during replay, "+recoveryAction,
		"component",
		"ledger",
		"recovery_strategy",
		candidate.Strategy,
		"tx_hash",
		hex.EncodeToString(validationErr.TxHash),
		"failing_block_slot",
		validationErr.BlockPoint.Slot,
		"missing_input",
		candidate.Input.String(),
		"producer_tx_hash",
		producerTxHash,
		"producer_block_slot",
		candidate.ProducerBlock.Slot,
		"rollback_slot",
		rewindPoint.Slot,
		"rollback_hash",
		hex.EncodeToString(rewindPoint.Hash),
		"holding",
		replayHolding,
	)
	if replayHolding {
		ls.metrics.replayRecoveryNonConverging.Inc()
		ls.config.Logger.Warn(
			"replay recovery not converging after unresolved-producer failures, holding at applied ledger tip",
			"component",
			"ledger",
			"tx_hash",
			hex.EncodeToString(validationErr.TxHash),
			"failing_block_slot",
			validationErr.BlockPoint.Slot,
			"ledger_tip_slot",
			ledgerTip.Point.Slot,
			"ledger_tip_hash",
			hex.EncodeToString(ledgerTip.Point.Hash),
			"primary_chain_tip_slot",
			ls.chain.Tip().Point.Slot,
			"primary_chain_already_held",
			primaryChainAlreadyHeld,
			"no_progress_count",
			ls.replayRecoveryNoProgressCount,
			"fallback_rollback_slot",
			candidate.RollbackPoint.Slot,
			"hint",
			"forcing a fresh chainsync intersection; persistent failures may require operator intervention",
		)
		// Peer rotation is the escape mechanism for a held recovery. Publish
		// it before the rollback calls so an unexpected local rollback error
		// cannot suppress the fresh ChainSync intersection.
		ls.publishReplayRecoveryNonConvergingResync(rewindPoint)
	}
	primaryChainRewound := false
	err = ls.withRollbackBoundary(func() error {
		if err := ls.checkReplayRecoveryRollbackFloor(rewindPoint); err != nil {
			return err
		}
		return ls.withDestructiveDatabaseTransition(ls.closeCtx(), func() error {
			if rewindPrimaryChain && !primaryChainAlreadyHeld {
				var rewindErr error
				primaryChainRewound, rewindErr = ls.rewindPrimaryChainForRecoveryResult(
					rewindPoint,
				)
				if rewindErr != nil {
					return fmt.Errorf(
						"rewind primary chain for replay recovery: %w",
						rewindErr,
					)
				}
			}
			// The chain moves first while the rollback anchor is guaranteed to
			// remain available. If metadata synchronization fails, the primary
			// chain is still at a retained point and reconciliation can finish.
			// The cycle that first starts holding at an unchanged tip repairs the
			// metadata the failed block left above it; the cycles that keep
			// holding at that same tip reuse what it restored.
			repairSameTip := replayHolding && !wasReplayHolding &&
				pointMatches(rewindPoint, ledgerTip.Point)
			var rollbackErr error
			if primaryChainRewound {
				// The primary-chain rewind already published undo events before
				// removing its blocks. Do not publish them a second time while
				// synchronizing metadata.
				rollbackErr = ls.rollbackWithBlocks(
					context.Background(),
					rewindPoint,
					nil,
					repairSameTip,
				)
			} else {
				rollbackErr = ls.rollbackAppliedStateWithUndo(
					context.Background(),
					rewindPoint,
					repairSameTip,
				)
			}
			if rollbackErr != nil {
				return fmt.Errorf(
					"rollback ledger state for replay recovery: %w",
					rollbackErr,
				)
			}
			return nil
		})
	})
	if err != nil {
		if errors.Is(err, ErrRollbackBelowUtxoJournal) {
			// The peer's block requires state older than the retained UTxO
			// history. Rotate the ChainSync intersection instead of returning
			// an error that would retry the same peer and target.
			ls.publishReplayRecoveryJournalFloorResync(rewindPoint)
			return true, nil
		}
		return false, err
	}
	// Arm only when the corrective primary-chain rewind actually happened and
	// metadata now sits at that same point. A replay target ahead of the
	// applied tip would otherwise make the audit treat an unapplied gap as a
	// cross-fork continuation and produce false diagnostics.
	if primaryChainRewound &&
		pointMatches(ls.chain.Tip().Point, rewindPoint) &&
		pointMatches(ls.Tip().Point, rewindPoint) {
		ls.armContinuationAudit(ls.lifecycleContext(), rewindPoint, "replay recovery rewind")
	}
	return true, nil
}

func replayHoldUsesDurableFloor(rewindPoint, floor ocommon.Point) bool {
	if rewindPoint.Slot == 0 && len(rewindPoint.Hash) == 0 {
		return false
	}
	return floor.Slot < rewindPoint.Slot ||
		(floor.Slot == rewindPoint.Slot &&
			!bytes.Equal(floor.Hash, rewindPoint.Hash))
}

// checkReplayRecoveryRollbackFloor preserves the refuse-before-chain-moves
// invariant for recovery paths that rewind the primary chain before rolling
// back ledger metadata. The metadata rollback has the same guard, but it is
// too late to protect the primary chain from being truncated first.
func (ls *LedgerState) checkReplayRecoveryRollbackFloor(
	point ocommon.Point,
) error {
	ls.RLock()
	currentTip := ls.currentTip
	ls.RUnlock()
	resolved, err := ls.resolveRollbackTarget(
		context.Background(),
		point,
		currentTip,
	)
	if err != nil {
		return fmt.Errorf("resolve replay recovery rollback target: %w", err)
	}
	belowJournal, err := ls.rollbackBelowUtxoSetJournal(
		resolved,
	)
	if err != nil {
		return fmt.Errorf(
			"check replay recovery rollback against the live UTxO set journal: %w",
			err,
		)
	}
	if belowJournal {
		return fmt.Errorf(
			"replay recovery rollback target slot %d is below the live UTxO set journal: %w",
			resolved.Slot,
			ErrRollbackBelowUtxoJournal,
		)
	}
	return nil
}

// isDeterministicTxValidationError identifies validation failures that cannot
// be repaired by replaying a different local UTxO history: transaction
// structure verdicts, and the reward withdrawal mismatch
// isRewardWithdrawalMismatch classifies below. A
// duplicate input is invalid regardless of which chain produced the input,
// so treating it as an unresolved producer sends recovery down the fallback
// path and can repeatedly rediscover the same rejected block.
//
// Every Shelley-family era delegates the rule to
// shelley.UtxoValidateNoDuplicateInputs and therefore reports
// shelley.DuplicateInputError for a duplicated regular, collateral, or
// reference input. Byron permits a repeated input, but its size, input-index
// and unknown-attribute limits are the same kind of verdict: they read only
// the transaction and the protocol parameters, so they must not fall through
// to state-dependent producer resolution either.
//
// lcommon.MalformedReferenceScriptsError and
// lcommon.MalformedScriptWitnessesError are the same class: both are raised
// by common.ValidatePlutusScriptsWellFormed, which decodes only the failing
// transaction's own witness scripts and output/collateral-return script refs
// (plus any sub-transaction outputs) against the era's protocol-major
// version. It never resolves a UTxO through LedgerState/LedgerView, so no
// local replay of a different UTxO history -- and no depth of rewind -- can
// change its verdict. Left unclassified, this error fell through both the
// at-tip and behind-tip branches (neither finds a missing-input producer to
// resolve, since there is none), returned (false, nil) from
// tryRecoverFromTxValidationError, and let the raw error propagate to the
// generic pipeline-restart path with the ledger tip unchanged: the pipeline
// re-read and re-failed the identical block forever with no rewind, no peer
// rotation, and no halt (observed live on a preview sync: 138 identical
// "block processing failed, restarting pipeline" warnings for one
// transaction over 46+ minutes).
//
// Deterministic is not the same as correct. The Shelley-family rule
// deduplicates unconditionally while the CBOR decoder leaves untagged
// pre-Conway array fields unchecked, so a canonical pre-Conway block can carry
// a wire-level duplicate cardano-node coalesces and this verdict rejects
// (preview slot 1462320). Recovery must stay non-terminal for that duplicate
// verdict for exactly that reason.
//
// A missing redeemer is deterministic for every script purpose, spending
// included. Four rules report it at the gouroboros v0.205.7 pin, all as the
// one common type; the conway and babbage names are aliases of
// lcommon.MissingRedeemerForScriptError rather than distinct types, so
// matching the common type covers all of them. Each of the four either fails
// outright on an input it could not resolve or skips that input, so an
// incomplete UTxO window can only withhold a redeemer requirement, never
// invent one:
//
//   - script.ValidateRequiredRedeemers, behind babbage/conway/dijkstra
//     UtxoValidateRequiredRedeemers, builds a script.TxScriptView for the top
//     level first, and ResolveTxInputs stops at the first unresolved input,
//     so the rule returns InputResolutionError or ReferenceInputResolutionError
//     instead of a verdict. Its Dijkstra sub-transaction levels resolve
//     through resolveBodyInputs instead, which skips what it cannot resolve
//     and leaves the failure to UtxoValidateBadInputsUtxo. At v0.205.7 it
//     derives purposes from script.ScriptPurposes and reports every tag, not
//     spend alone.
//   - common.ValidateScriptWitnesses, behind UtxoValidateScriptWitnesses,
//     skips an unresolved regular input rather than failing, so an incomplete
//     UTxO window can only withhold a spend requirement, never invent one; an
//     unresolved reference input is ReferenceInputResolutionError.
//   - dijkstra.validateDijkstraPlutusRedeemers, reached from both
//     dijkstra.UtxoValidateRedeemerAndScriptWitnesses and
//     dijkstra.UtxoValidatePlutusScripts, which ValidateTxDijkstra runs. The
//     first builds its levels with dijkstraWitnessRuleLevels, which skips an
//     unresolved consumed input and returns ReferenceInputResolutionError for
//     an unresolved reference input; the second builds them with
//     dijkstraScriptLevels, whose ResolveTxInputs fails on the first
//     unresolved input of either kind.
//   - Dingo's own validateConwayRequiredPlutusRedeemers reads
//     resolveConwayScriptInputs, which fails with InputResolutionError on the
//     first unresolved regular input and ReferenceInputResolutionError on the
//     first unresolved reference input.
//
// A resolved input is addressed by producing transaction hash and output
// index, so it yields exactly the output its producer wrote, script bit and
// reference script included. Replaying a different local UTxO history can
// therefore only add resolutions, and all four rules index redeemers by
// position in the transaction's own sorted input list rather than by position
// among the resolved subset, Dijkstra sub-transaction levels included. The
// verdict is monotone under resolution: no local history removes a
// missing-redeemer rejection, so no replay repairs one.
//
// The genuinely state-dependent cases carry their own types --
// InputResolutionError, ReferenceInputResolutionError, and
// shelley.BadInputsUtxoError -- which this function does not classify, so they
// keep taking the producer-resolution rewind. conway.ExtraRedeemerError is
// also left unclassified, because one Go type carries emitters of both kinds
// and errors.AsType cannot tell them apart. Every Conway-era emitter is
// decided by the transaction alone: common.ValidateExtraneousRedeemers,
// behind conway.UtxoValidateExtraneousRedeemers, takes no LedgerState, and
// Dingo's validateTxPlutusConwayWithContext reads only inputs that
// resolveConwayScriptInputs already resolved. The Dijkstra emitter is
// state-dependent: dijkstraWitnessRuleLevels skips a consumed input it cannot
// resolve, so dijkstraRequiredPlutusPurposes never derives that spend purpose
// and validateDijkstraPlutusRedeemers reads the transaction's legitimate spend
// redeemer as extra, a verdict that resolving the input removes. A
// Conway-era extra-redeemer rejection therefore still takes the
// producer-resolution rewind although no replay repairs it. Babbage and
// Alonzo UtxoValidateExtraneousRedeemers return common.ExtraneousRedeemerError
// from the same transaction-only bounds check, which is likewise
// unclassified. A false-positive malformed-
// script verdict must also stay non-terminal: recovery rewinds and asks chain
// selection for another candidate rather than halting, so a locally mistaken
// rejection still leaves the node able to follow a chain a peer later offers.
func isDeterministicTxValidationError(err error) bool {
	if _, ok := errors.AsType[shelley.DuplicateInputError](err); ok {
		return true
	}
	if _, ok := errors.AsType[conway.PlutusScriptFailedError](err); ok {
		return true
	}
	if missing, ok := errors.AsType[lcommon.MissingRedeemerForScriptError](err); ok {
		// Enumerated rather than matched on the type alone so that a redeemer
		// tag added upstream trips the exhaustive linter here and gets its own
		// classification decision instead of inheriting this one.
		switch missing.Tag {
		case lcommon.RedeemerTagSpend,
			lcommon.RedeemerTagMint,
			lcommon.RedeemerTagCert,
			lcommon.RedeemerTagReward,
			lcommon.RedeemerTagVoting,
			lcommon.RedeemerTagProposing,
			lcommon.RedeemerTagGuarding:
			return true
		}
	}
	if _, ok := errors.AsType[lcommon.MalformedReferenceScriptsError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.MalformedScriptWitnessesError](err); ok {
		return true
	}
	if isRewardWithdrawalMismatch(err) {
		return true
	}
	if isConwayGovPredFailureError(err) {
		return true
	}
	if _, ok := errors.AsType[eras.TxTooLargeByronError](err); ok {
		return true
	}
	if _, ok := errors.AsType[eras.UnknownAttributesByronError](err); ok {
		return true
	}
	if _, ok := errors.AsType[eras.InputIndexByronError](err); ok {
		return true
	}
	_, ok := errors.AsType[eras.UnknownAddressAttributesByronError](err)
	return ok
}

// isConwayGovPredFailureError identifies final governance predicate verdicts
// whose validation rules do not resolve transaction inputs. State access and
// availability errors are deliberately excluded.
func isConwayGovPredFailureError(err error) bool {
	if errorIsType[conway.CommitteeExpiryEpochUnavailableError](err) ||
		errorIsType[conway.ConstitutionLookupError](err) ||
		errorIsType[conway.MalformedConstitutionError](err) ||
		errorIsType[conway.CommitteeMemberLookupError](err) ||
		errorIsType[conway.CommitteeStateUnavailableError](err) {
		return false
	}
	return errorIsType[conway.ProtocolParameterUpdateEmptyError](err) ||
		errorIsType[conway.ProtocolParameterUpdateFieldZeroError](err) ||
		errorIsType[conway.ConwayProtocolParameterUpdateError](err) ||
		errorIsType[conway.CommitteeMemberAlreadyExpiredError](err) ||
		errorIsType[conway.EmptyTreasuryWithdrawalsError](err) ||
		errorIsType[conway.ZeroTreasuryWithdrawalAmountError](err) ||
		errorIsType[conway.BootstrapDisallowedGovActionError](err) ||
		errorIsType[conway.WrongNetworkProposalAddressError](err) ||
		errorIsType[conway.MalformedGovActionError](err) ||
		errorIsType[conway.ConflictingCommitteeUpdateError](err) ||
		errorIsType[conway.InvalidGuardrailsScriptHashError](err) ||
		errorIsType[conway.BadHardForkProtocolVersionError](err) ||
		errorIsType[conway.ProposalDepositIncorrectError](err) ||
		errorIsType[conway.ProposalReturnAccountDoesNotExistError](err) ||
		errorIsType[conway.TreasuryWithdrawalReturnAccountsDoNotExistError](err) ||
		errorIsType[conway.UnknownGovActionIdError](err) ||
		errorIsType[conway.UnknownVoterError](err) ||
		errorIsType[conway.VotingOnExpiredGovActionError](err) ||
		errorIsType[conway.BootstrapVotingRestrictionError](err) ||
		errorIsType[conway.StakePoolVotingRestrictionError](err) ||
		errorIsType[conway.CCVotingRestrictionError](err) ||
		errorIsType[conway.UnelectedCommitteeVoterError](err)
}

func errorIsType[T error](err error) bool {
	_, ok := errors.AsType[T](err)
	return ok
}

// isRewardWithdrawalMismatch reports whether a validation failure is a
// disagreement between a block's withdrawal amount and this node's reward
// account state. Two layers report it. The sqlstore withdrawal write returns
// models.ErrRewardWithdrawalExceedsBalance when the applied amount is larger
// than the persisted balance, and the Shelley-family UTxO rule returns
// shelley.IncorrectWithdrawalAmountError when the amount does not satisfy the
// era's required relationship to that balance at all -- which under the
// exact-amount rule includes an amount below the balance, the shape observed
// on Preprod. Both are classified here because a reward balance
// is derived from epoch-boundary accounting rather than from the UTxO window
// the producer-recovery path rebuilds, so no local replay can change either
// verdict. Classification is all they share: only the narrower
// isRewardWithdrawalStateDivergence may become terminal.
func isRewardWithdrawalMismatch(err error) bool {
	if isRewardWithdrawalStateDivergence(err) {
		return true
	}
	_, ok := errors.AsType[shelley.IncorrectWithdrawalAmountError](err)
	return ok
}

// isRewardWithdrawalStateDivergence reports whether a reward withdrawal
// mismatch came from this node's own persisted state rather than from a
// verdict about a peer's block, which is the only form that may halt the
// pipeline.
//
// The two sources are not distinguishable by comparing amounts, only by where
// they are raised. shelley.UtxoValidateWithdrawals reads the same persisted
// balance the withdrawal write later reads (LedgerView.RewardAccountBalance
// selects account.reward, as does applyTransactionWithdrawals) and returns
// shelley.IncorrectWithdrawalAmountError for every amount that fails the era's
// relationship to it. A block whose withdrawal amount is simply wrong is
// therefore reported exactly like a correct block this node's reward
// accounting disagrees with, so that error cannot prove divergence: a peer
// redelivering one crafted block would otherwise reach errHaltLedgerPipeline,
// which no retry clears. It gets the ordinary deterministic disposition
// instead -- rewind, one fresh intersection, then repeat rejection without
// further peer rotation -- and the resulting lack of tip progress is what
// trackPipelineProgress escalates.
//
// models.ErrRewardWithdrawalExceedsBalance is raised by the withdrawal write
// itself, after validation has already accepted the amount against that same
// row (or with validation disabled, on blocks this node has already accepted
// as trusted). The two layers disagreeing about one balance is a property of
// local state, not of the block, so it is the state-specific source.
// LedgerDelta.apply wraps it in a *txValidationError so it reaches this
// classification.
func isRewardWithdrawalStateDivergence(err error) bool {
	return errors.Is(err, models.ErrRewardWithdrawalExceedsBalance)
}

// deterministicTxRecoveryLatch records the single fresh-intersection request
// already spent on one failing block at one applied ledger tip. Keyed on the
// failing block and transaction as well as the tip, so a different rejected
// block on a newly selected branch gets its own peer rotation instead of
// inheriting a latch that was never about it -- the same identity the sibling
// at-tip escalation keys on (atTipRecoveryAttempt.matches).
type deterministicTxRecoveryLatch struct {
	TipSlot    uint64
	BlockPoint ocommon.Point
	TxHash     []byte
}

func newDeterministicTxRecoveryLatch(
	tipSlot uint64,
	validationErr *txValidationError,
) *deterministicTxRecoveryLatch {
	blockPoint := validationErr.BlockPoint
	blockPoint.Hash = append([]byte(nil), blockPoint.Hash...)
	return &deterministicTxRecoveryLatch{
		TipSlot:    tipSlot,
		BlockPoint: blockPoint,
		TxHash:     append([]byte(nil), validationErr.TxHash...),
	}
}

func (l *deterministicTxRecoveryLatch) matches(
	tipSlot uint64,
	validationErr *txValidationError,
) bool {
	return l != nil &&
		tipSlot <= l.TipSlot &&
		validationErr.BlockPoint.Slot == l.BlockPoint.Slot &&
		bytes.Equal(validationErr.BlockPoint.Hash, l.BlockPoint.Hash) &&
		bytes.Equal(validationErr.TxHash, l.TxHash)
}

// deterministicTxRecoveryResyncSpentLocked reports whether the one fresh
// ChainSync intersection for this failing block at this applied tip has
// already been requested. Callers hold at least the read lock.
func (ls *LedgerState) deterministicTxRecoveryResyncSpentLocked(
	tipSlot uint64,
	validationErr *txValidationError,
) bool {
	return ls.deterministicTxRecoveryResync.matches(tipSlot, validationErr)
}

// markDeterministicTxRecoveryResync records the fresh-intersection request.
// The latch is written under the write lock because resetDeterministicTxRecovery
// clears it from inside the tip-advance critical section in
// ledgerProcessBlocksFromSource, so both sides of the field use the same lock
// rather than relying on the two callers staying on one goroutine.
func (ls *LedgerState) markDeterministicTxRecoveryResync(
	tipSlot uint64,
	validationErr *txValidationError,
) {
	ls.Lock()
	defer ls.Unlock()
	ls.deterministicTxRecoveryResync = newDeterministicTxRecoveryLatch(
		tipSlot,
		validationErr,
	)
}

// recoverFromDeterministicTxValidationError drops a primary-chain block that
// contains a transaction with a deterministic structural error. The ledger
// tip is the last applied good point; rewinding both stores to it rejects the
// branch and lets ChainSync obtain a fresh intersection. This is deliberately
// separate from unresolved-input recovery: the latter is state-dependent and
// still needs producer resolution and the security-parameter fallback.
//
// Structural rejection is normally not terminal. Rejecting the chain that
// contains a block this node believes is invalid, and continuing to reject it,
// is the response
// tryRecoverFromHeaderValidationError already gives a block whose deferred
// header checks fail (see header_validation_recovery.go): a local
// false-positive verdict must leave the node able to follow a chain a peer
// later offers. What is bounded is peer rotation, not the rejection -- a
// repeat rejection of the same failing block at the same applied tip rewinds
// again but does not request another fresh intersection, because chain
// selection has already been given its alternate-branch opportunity for that
// block and further rotations only close connections. Repeated rejections
// therefore make no tip progress, which is what the pipeline's own
// no-progress accounting (trackPipelineProgress / ledgerPipelineBackoff)
// escalates and exports as dingo_ledger_pipeline_stuck. Whether a validation
// failure should ever become terminal, and what terminal must report, is
// a separate concern from this path. A repeated reward withdrawal mismatch
// that this node's own state reported (isRewardWithdrawalStateDivergence) is
// the exception: the withdrawal write refusing an amount validation already
// accepted against the same balance is a fact about local state, not about the
// block, so retrying that state would wedge the pipeline. The validation-rule
// sibling, shelley.IncorrectWithdrawalAmountError, is a verdict about a peer's
// block and stays non-terminal for the same reason the duplicate-input verdict
// does.
func (ls *LedgerState) recoverFromDeterministicTxValidationError(
	validationErr *txValidationError,
) (bool, error) {
	if ls.chain == nil || ls.config.ChainManager == nil {
		return false, nil
	}

	ls.RLock()
	ledgerTip := ls.currentTip
	resyncSpent := ls.deterministicTxRecoveryResyncSpentLocked(
		ledgerTip.Point.Slot,
		validationErr,
	)
	ls.RUnlock()
	if resyncSpent && isRewardWithdrawalStateDivergence(validationErr.Cause) {
		if ls.config.Logger != nil {
			ls.config.Logger.Error(
				"replay recovery found a repeated reward withdrawal mismatch; halting instead of retrying indefinitely",
				"component",
				"ledger",
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"error",
				validationErr.Cause,
				"hint",
				"local reward-account state disagrees with the chain; repair or resync the node before restarting",
			)
		}
		return false, fmt.Errorf(
			"repeated reward withdrawal mismatch: %w (%w)",
			errHaltLedgerPipeline,
			validationErr.Cause,
		)
	}
	rewindPoint := ledgerTip.Point
	if !ls.recoveryRewindTargetPrecedes(rewindPoint, validationErr.BlockPoint) {
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"deterministic transaction validation rejected a block at or behind the ledger tip; no rewind target precedes it",
				"component",
				"ledger",
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"ledger_tip_slot",
				rewindPoint.Slot,
				"error",
				validationErr.Cause,
			)
		}
		return false, nil
	}
	if ls.recoveryRollbackExceedsMithrilBoundary(rewindPoint) {
		return false, nil
	}

	// Chain selection can abandon the ledger tip between the snapshot above
	// and the rewind. If the point is already gone, the rejected block was
	// removed by that chain choice and the pipeline can safely restart.
	if err := ls.chain.ValidateRollback(context.Background(), rewindPoint); err != nil &&
		errors.Is(err, chain.ErrRollbackPointNotOnChain) {
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"chain selection moved the primary chain off the deterministic transaction recovery point; the rejected block is already gone",
				"component",
				"ledger",
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"rewind_target_slot",
				rewindPoint.Slot,
				"error",
				err,
			)
		}
		return true, nil
	}

	if ls.config.Logger != nil {
		ls.config.Logger.Warn(
			"deterministic transaction validation rejected a block on the primary chain; rewinding so chain selection can offer another candidate",
			"component",
			"ledger",
			"tx_hash",
			hex.EncodeToString(validationErr.TxHash),
			"failing_block_slot",
			validationErr.BlockPoint.Slot,
			"rewind_target_slot",
			rewindPoint.Slot,
			"rewind_target_hash",
			hex.EncodeToString(rewindPoint.Hash),
			"error",
			validationErr.Cause,
		)
	}
	yielded := false
	err := ls.withRollbackBoundary(func() error {
		if err := ls.checkReplayRecoveryRollbackFloor(rewindPoint); err != nil {
			return err
		}
		return ls.withDestructiveDatabaseTransition(ls.closeCtx(), func() error {
			if err := ls.rewindPrimaryChainForRecovery(rewindPoint); err != nil {
				if errors.Is(err, chain.ErrRollbackPointNotOnChain) {
					yielded = true
					return nil
				}
				return fmt.Errorf(
					"rewind primary chain after deterministic transaction validation failure: %w",
					err,
				)
			}
			// The first rejection of this block at this tip repairs the metadata
			// the failed apply left above it; the redelivery that the resync
			// latch already records reuses what that repair restored.
			if err := ls.rollbackWithBlocks(
				context.Background(),
				rewindPoint,
				nil,
				!resyncSpent && pointMatches(rewindPoint, ledgerTip.Point),
			); err != nil {
				return fmt.Errorf(
					"rollback ledger state after deterministic transaction validation failure: %w",
					err,
				)
			}
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	if yielded {
		return true, nil
	}
	if resyncSpent {
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"deterministic transaction validation rejected the same block again at the same applied tip; rejecting the branch without rotating peers",
				"component",
				"ledger",
				"tx_hash",
				hex.EncodeToString(validationErr.TxHash),
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"ledger_tip_slot",
				rewindPoint.Slot,
				"hint",
				"peers are serving a transaction this node rejects; the pipeline keeps rejecting it and reports no tip progress",
			)
		}
		return true, nil
	}
	ls.markDeterministicTxRecoveryResync(rewindPoint.Slot, validationErr)
	if ls.config.EventBus != nil {
		ls.config.EventBus.Publish(
			event.ChainsyncResyncEventType,
			event.NewEvent(
				event.ChainsyncResyncEventType,
				event.ChainsyncResyncEvent{
					Reason: event.
						ChainsyncResyncReasonDeterministicTxValidationRecovery,
					Point: rewindPoint,
				},
			),
		)
	}
	return true, nil
}

// resetDeterministicTxRecovery clears the one-resync latch only after the
// ledger advances beyond the tip at which the deterministic rejection was
// recorded. Replaying up to that same tip is not evidence that a valid branch
// was found. Called from the tip-advance critical section in
// ledgerProcessBlocksFromSource, so it takes no lock of its own; the paired
// write goes through markDeterministicTxRecoveryResync.
func (ls *LedgerState) resetDeterministicTxRecovery(newTipSlot uint64) {
	if ls.deterministicTxRecoveryResync == nil ||
		newTipSlot <= ls.deterministicTxRecoveryResync.TipSlot {
		return
	}
	ls.deterministicTxRecoveryResync = nil
}

// observeReplayRecoveryTip records the applied tip seen immediately before an
// unresolved-producer fallback. Recovery is non-converging when repeated
// attempts fail to exceed the first observed high-water mark, even if peers
// offer different failing blocks at slightly higher slots each cycle.
func (ls *LedgerState) observeReplayRecoveryTip(tipSlot uint64) bool {
	if !ls.replayRecoveryTipTracked {
		ls.replayRecoveryTipTracked = true
		ls.replayRecoveryHighWaterSlot = tipSlot
		return false
	}
	if tipSlot <= ls.replayRecoveryHighWaterSlot {
		ls.replayRecoveryNoProgressCount++
	} else {
		ls.replayRecoveryHighWaterSlot = tipSlot
		ls.replayRecoveryNoProgressCount = 0
		ls.replayRecoveryHolding = false
	}
	if ls.replayRecoveryNoProgressCount >= maxReplayRecoveryNoProgress {
		ls.replayRecoveryHolding = true
	}
	return ls.replayRecoveryHolding
}

// resetReplayRecoveryNonProgress clears a replay hold only after block
// application advances beyond the high-water mark that recovery could not
// cross. Replaying blocks back up to that exact point is not progress.
func (ls *LedgerState) resetReplayRecoveryNonProgress(newTipSlot uint64) {
	if !ls.replayRecoveryTipTracked ||
		newTipSlot <= ls.replayRecoveryHighWaterSlot {
		return
	}
	ls.replayRecoveryTipTracked = false
	ls.replayRecoveryHighWaterSlot = 0
	ls.replayRecoveryNoProgressCount = 0
	ls.replayRecoveryHolding = false
}

func (ls *LedgerState) publishReplayRecoveryNonConvergingResync(
	point ocommon.Point,
) {
	ls.publishReplayRecoveryResync(
		point,
		event.ChainsyncResyncReasonReplayRecoveryNonConverging,
	)
}

func (ls *LedgerState) publishReplayRecoveryJournalFloorResync(
	point ocommon.Point,
) {
	ls.publishReplayRecoveryResync(
		point,
		event.ChainsyncResyncReasonRollbackBelowUtxoSetJournal,
	)
}

func (ls *LedgerState) publishReplayRecoveryResync(
	point ocommon.Point,
	reason string,
) {
	if ls.config.EventBus == nil {
		return
	}
	var activeConnId ouroboros.ConnectionId
	if ls.config.GetActiveConnectionFunc != nil {
		if connId := ls.config.GetActiveConnectionFunc(); connId != nil {
			activeConnId = *connId
		}
	}
	ls.config.EventBus.Publish(
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				ConnectionId: activeConnId,
				Reason:       reason,
				Point:        point,
			},
		),
	)
}

// rollbackPrimaryChainInSecurityParamWindows reaches a deep corrective rewind
// by applying a sequence of ordinary, security-parameter-bounded rollbacks.
// Each step therefore preserves ChainRollbackEvent's k-bounded contract and
// bounds the blocks retained for event delivery. A failure leaves the chain at
// the last committed intermediate point; startup/live reconciliation can then
// replay or finish rolling metadata back to that valid primary-chain tip.
//
// It reports whether any step actually committed. Several refusals precede the
// first truncation, and telling them apart from a partial descent is what lets
// a caller know the primary chain is exactly as it found it.
//
// Every step's target is read from the chain's live tip (Chain.PointAtDepth),
// not from a schedule computed once at entry. Nothing serialises this descent
// against chain growth -- it holds transactionEventMutex while blockfetch
// appends under chainsyncMutex -- so a schedule fixed up front goes stale as
// soon as one block lands: the next target is then window+n below the tip
// Chain.Rollback measures fork depth against, and the whole rewind is refused
// for exceeding K. Recovery once recomputed the same doomed descent on every
// pipeline restart for nine hours and never truncated the chain at all. Reading
// the tip per step makes each rollback K-bounded by construction however far
// the chain has moved.
func (ls *LedgerState) rollbackPrimaryChainInSecurityParamWindows(
	point ocommon.Point,
) (bool, error) {
	securityParam := ls.SecurityParam()
	if securityParam <= 0 {
		return false, chain.ErrSecurityParamNotConfigured
	}
	var pending pendingPublishes
	defer pending.flush()
	pending.drainChain(ls.chain)
	if err := ls.settlePriorRollbackIntent(
		ls.lifecycleContext(), &pending,
	); err != nil {
		return false, err
	}
	// Keep every Undo enqueue and its corresponding chain truncation atomic
	// with respect to a block-apply commit's AfterCommit Apply publication.
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	ls.transactionEventMutex.Lock()
	defer ls.transactionEventMutex.Unlock()

	// Refuse to truncate anything toward a target the chain does not hold:
	// the descent commits each step as it goes, so discovering the target is
	// unreachable part-way leaves the chain shortened for nothing.
	//
	// This has to establish primary-chain membership, not store presence. A
	// store lookup passes for a target the store still holds but the chain
	// has abandoned -- the retained-index shape rollbackPointBlock documents
	// -- and the descent then commits every intermediate step before
	// Chain.Rollback refuses the final one with ErrRollbackPointNotOnChain,
	// which is the outcome this check exists to prevent.
	// Chain.ValidateRollback runs the chain's own membership check.
	//
	// Its over-K refusal is the one outcome that must not stop the descent:
	// a recovery target deeper than the security parameter is precisely what
	// this function windows, and every step is validated again on its own.
	// A target below the immutable tip is joined to that over-K refusal when
	// it is deeper than K, and no window reaches it, so it still stops here.
	if err := ls.chain.ValidateRollback(context.Background(), point); err != nil &&
		(!errors.Is(err, chain.ErrRollbackExceedsSecurityParam) ||
			errors.Is(err, database.ErrRollbackBelowImmutableTip)) {
		return false, fmt.Errorf("validate recovery target: %w", err)
	}
	window := uint64(securityParam) //nolint:gosec // positive, checked above
	var (
		committed          bool
		haveLastStep       bool
		lastStepSlot       uint64
		overKRetries       int
		conflictRetries    int
		nonConvergingSteps int
	)
	for {
		if ls.beforeWindowedRewindStep != nil {
			ls.beforeWindowedRewindStep()
		}
		tip := ls.chain.Tip()
		if tip.Point.Slot == point.Slot &&
			bytes.Equal(tip.Point.Hash, point.Hash) {
			return committed, nil
		}
		if tip.Point.Slot < point.Slot {
			return committed, fmt.Errorf(
				"primary chain tip slot %d is behind recovery target slot %d",
				tip.Point.Slot,
				point.Slot,
			)
		}
		// The step target is the deepest legal one: exactly a security
		// parameter behind the current tip, or the recovery point itself once
		// that is the nearer of the two. A chain shorter than the window holds
		// no such point and may be replaced whole.
		next := point
		windowPoint, found, err := ls.chain.PointAtDepth(
			context.Background(),
			window,
		)
		if err != nil {
			return committed, fmt.Errorf(
				"lookup intermediate recovery point at depth %d: %w",
				window,
				err,
			)
		}
		if found && windowPoint.Slot > point.Slot {
			next = windowPoint
		}
		final := next.Slot == point.Slot &&
			bytes.Equal(next.Hash, point.Hash)
		stepErr := func(err error) error {
			if final {
				return fmt.Errorf(
					"rollback primary chain to recovery point: %w",
					err,
				)
			}
			return fmt.Errorf(
				"rollback primary chain to intermediate point at slot %d: %w",
				next.Slot,
				err,
			)
		}
		// Validate, then emit undo events, before each truncation: emitting
		// without it would tell subscribers to undo blocks a failed rewind
		// leaves applied. See validateAndEmitRollbackUndo.
		//
		// Blocks landing between the tip read and either of the two calls
		// below puts this step over K by however many arrived, and
		// re-reading the tip is what clears it. The retry is only taken
		// while nothing has been emitted, so a ledger.tx consumer is never
		// told to undo the same block twice.
		//
		// This is local corrective recovery, not a peer rollback, so each
		// step is measured from the live tip: the chain's cumulative bound
		// would otherwise refuse every step past K of the highest tip.
		if err := ls.chain.ResetRollbackAnchorToTip(); err != nil {
			return committed, stepErr(err)
		}
		emitted, err := ls.validateAndEmitRollbackUndoEmitted(ls.lifecycleContext(), next)
		if err != nil {
			if errors.Is(err, errRollbackIntentConflict) &&
				conflictRetries < maxWindowedRewindRetries {
				conflictRetries++
				if settleErr := ls.settleIntentReleasingRewindLocks(
					&pending,
				); settleErr != nil {
					return committed, stepErr(settleErr)
				}
				continue
			}
			if errors.Is(err, chain.ErrRollbackExceedsSecurityParam) &&
				overKRetries < maxWindowedRewindRetries {
				overKRetries++
				continue
			}
			return committed, stepErr(err)
		}
		if _, err := ls.chain.RollbackDeferred(context.Background(), next); err != nil {
			if !emitted &&
				errors.Is(err, chain.ErrRollbackExceedsSecurityParam) &&
				overKRetries < maxWindowedRewindRetries {
				overKRetries++
				continue
			}
			return committed, stepErr(err)
		}
		committed = true
		if final {
			return committed, nil
		}
		overKRetries = 0
		conflictRetries = 0
		// Each committed step must land below the previous one. It will not
		// when the chain grew by at least the window the step just covered,
		// and a descent that never gains on its target would otherwise
		// truncate and re-truncate the chain for as long as peers keep
		// serving blocks.
		if haveLastStep && next.Slot >= lastStepSlot {
			nonConvergingSteps++
			if nonConvergingSteps > maxWindowedRewindNonConvergingSteps {
				return committed, fmt.Errorf(
					"%w: target slot %d, step slot %d, chain tip slot %d",
					errRecoveryRewindNotConverging,
					point.Slot,
					next.Slot,
					tip.Point.Slot,
				)
			}
		} else {
			nonConvergingSteps = 0
		}
		haveLastStep = true
		lastStepSlot = next.Slot
	}
}

var errAtTipRecoveryFloorAdvanced = errors.New(
	"at-tip recovery floor advanced before rollback",
)

// At-tip recovery must make one bounded rollback. A series of individually
// bounded steps can discard more than K blocks in total.
func (ls *LedgerState) rollbackPrimaryChainWithinSecurityParam(
	point ocommon.Point,
) (bool, error) {
	var pending pendingPublishes
	defer pending.flush()
	pending.drainChain(ls.chain)
	if err := ls.settlePriorRollbackIntent(
		ls.lifecycleContext(), &pending,
	); err != nil {
		return false, err
	}
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	ls.transactionEventMutex.Lock()
	defer ls.transactionEventMutex.Unlock()
	// Block additions and competing rollbacks cannot move the chain between
	// the Undo enqueue and the truncation while the mutation barrier is held.
	var tipBefore ocommon.Point
	if _, err := ls.chain.RollbackDeferredWithPreflight(
		context.Background(), point,
		func() error {
			tipBefore = ls.chain.Tip().Point
			bounded, err := ls.clampAtTipRecoveryToImmutableFloor(point)
			if err != nil {
				return err
			}
			if !pointMatches(bounded, point) {
				return fmt.Errorf(
					"%w: target slot %d, current floor slot %d",
					errAtTipRecoveryFloorAdvanced, point.Slot, bounded.Slot,
				)
			}
			// The clamp above is this path's own cumulative bound across
			// retries, so the chain's peer-facing anchor is released only
			// once a target inside it is known.
			if err := ls.chain.ResetRollbackAnchorToTip(); err != nil {
				return err
			}
			return ls.validateAndEmitRollbackUndo(ls.lifecycleContext(), point)
		},
	); err != nil {
		return false, fmt.Errorf("rollback primary chain within K: %w", err)
	}
	return !pointMatches(tipBefore, ls.chain.Tip().Point), nil
}

// errRecoveryRewindNotConverging reports a windowed rewind whose committed
// steps stopped gaining on their target because the primary chain was being
// extended at least as fast as the descent moved. Like an over-K refusal it
// leaves recovery with no reachable rewind, so rewindPrimaryChainForRecovery
// counts it against the same terminal budget.
var errRecoveryRewindNotConverging = errors.New(
	"recovery rewind is not gaining on its target",
)

// maxWindowedRewindRetries bounds consecutive retries after a rollback is
// refused for exceeding K. A successful step resets this budget.
const maxWindowedRewindRetries = 3

// maxWindowedRewindNonConvergingSteps bounds consecutive committed steps that
// fail to move the rewind target closer. It is independent of the retry
// budget, so transient over-K refusals cannot consume this convergence budget.
const maxWindowedRewindNonConvergingSteps = 3

// maxRecoveryRewindRejections bounds how many consecutive recovery rewinds may
// be refused for exceeding the security parameter at an applied ledger tip
// that never advances, before the failure is declared unrepairable.
//
// A refusal here is not a verdict about a block, it is the recovery itself
// being impossible: the rewind that would reject the branch cannot be
// performed. Restarting the pipeline re-derives it against a chain the peer has
// only extended further from the pinned applied tip, so the depth that must be
// rolled back grows monotonically and a rewind already beyond K never comes
// back into range on its own. That is what makes the loop unrecoverable rather
// than merely slow: 1150 restarts across nine hours as first reported, and 97
// attempts over twenty minutes in the live Preview reproduction, with the
// stuck-pipeline watchdog correctly announcing the failure as deterministic
// throughout.
//
// The applied tip is the convergence signal, as it is for the Mithril boundary
// sibling. The rewind target itself is recomputed every attempt and differs
// every time (intermediate points 1768501, 1774034, 1773427, 1779454, 1782037,
// 1769017 in that run), so there is no failing target to key on and no failure
// identity that could be allowed to rearm the budget.
const maxRecoveryRewindRejections = 3

type recoveryRewindProgress struct {
	highWaterTipSlot uint64
	rejections       int
	halted           bool
}

// observeRecoveryRewindRejection tallies one recovery rewind refused for
// exceeding K and reports whether the budget is spent. Runs on the ledger
// pipeline goroutine, like its at-tip, replay, and Mithril siblings, so the
// tally needs no lock of its own.
func (ls *LedgerState) observeRecoveryRewindRejection(
	tipSlot uint64,
) (int, bool) {
	if ls.recoveryRewind == nil ||
		tipSlot > ls.recoveryRewind.highWaterTipSlot {
		ls.recoveryRewind = &recoveryRewindProgress{
			highWaterTipSlot: tipSlot,
			rejections:       1,
		}
	} else {
		ls.recoveryRewind.rejections++
	}
	rejections := ls.recoveryRewind.rejections
	if rejections > maxRecoveryRewindRejections {
		ls.recoveryRewind.halted = true
	}
	return rejections, ls.recoveryRewind.halted
}

// resetRecoveryRewindRejections clears the tally once the applied ledger tip
// advances past the high-water mark the refusals could not cross. The node is
// following the chain again, so a later refusal is a different situation and
// starts with a fresh budget.
func (ls *LedgerState) resetRecoveryRewindRejections(newTipSlot uint64) {
	if ls.recoveryRewind == nil ||
		newTipSlot <= ls.recoveryRewind.highWaterTipSlot {
		return
	}
	ls.recoveryRewind = nil
}

// rewindPrimaryChainForRecovery is the windowed rewind every recovery path
// takes, plus the one classification a pipeline restart cannot help with.
//
// A rewind the chain refuses for exceeding K, or for reaching below the
// ImmutableDB tip, leaves recovery with no legal target at all, so the caller's error would otherwise return to
// ledgerProcessBlocks as an ordinary retryable failure and be recomputed on
// the next restart, forever. Once the refusal has repeated at an applied tip
// that never moved, it is reported as errHaltLedgerPipeline: the node stops,
// says so once at ERROR with the terminal gauge set, and leaves the decision
// to an operator instead of spinning at the backoff interval.
func (ls *LedgerState) rewindPrimaryChainForRecovery(
	point ocommon.Point,
) error {
	_, err := ls.rewindPrimaryChainForRecoveryResult(point)
	return err
}

func (ls *LedgerState) rewindPrimaryChainForRecoveryResult(
	point ocommon.Point,
) (bool, error) {
	return ls.rewindPrimaryChainForRecoveryWithRollback(
		point, ls.rollbackPrimaryChainInSecurityParamWindows,
	)
}

func (ls *LedgerState) rewindPrimaryChainAtTipForRecovery(
	point ocommon.Point,
) error {
	_, err := ls.rewindPrimaryChainForRecoveryWithRollback(
		point, ls.rollbackPrimaryChainWithinSecurityParam,
	)
	return err
}

func (ls *LedgerState) rewindPrimaryChainForRecoveryWithRollback(
	point ocommon.Point,
	rollback func(ocommon.Point) (bool, error),
) (bool, error) {
	// This is the funnel every recovery truncation of the primary chain
	// passes through, and it runs outside the rollback path that arms and
	// disarms the continuation audit. A window armed before it describes
	// blocks the rewind may delete, and armContinuationAudit carries a
	// surviving window's producers into the next window, so the window is
	// dropped for the duration rather than left to outlive the blocks that
	// recorded it. Dropping it first is what keeps a rearm racing the
	// truncation from carrying producers forward out of a window the rewind
	// is in the middle of invalidating.
	//
	// Reading the outgoing window and clearing the pointer is one critical
	// section. Split, an arm between the two is overwritten by the clear and
	// then replaced by the older window the restore puts back -- a window
	// describing a fork point the node has already moved off.
	//
	// The lock is not held across the rewind itself. The descent commits a
	// chain truncation per step under transactionEventMutex, and parking
	// every chainsync rollback behind it for that long is a worse trade than
	// the two states the gap leaves, both of which settleAuditAfterRewind
	// resolves from the published pointer afterwards.
	prior, gen := ls.takeContinuationAuditForRewind()
	tipBefore := ls.chain.Tip().Point
	committed, err := rollback(point)
	ls.settleAuditAfterRewind(
		prior,
		gen,
		committed || primaryChainTipRegressed(tipBefore, ls.chain.Tip().Point),
		point,
	)
	if err == nil ||
		(!errors.Is(err, chain.ErrRollbackExceedsSecurityParam) &&
			!errors.Is(err, errRecoveryRewindNotConverging) &&
			!errors.Is(err, database.ErrRollbackBelowImmutableTip)) {
		return committed, err
	}
	ls.RLock()
	tipSlot := ls.currentTip.Point.Slot
	ls.RUnlock()
	rejections, exhausted := ls.observeRecoveryRewindRejection(tipSlot)
	if !exhausted {
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"recovery rewind refused for exceeding the security parameter or reaching below the immutable tip",
				"component",
				"ledger",
				"rewind_target_slot",
				point.Slot,
				"ledger_tip_slot",
				tipSlot,
				"primary_chain_tip_slot",
				ls.chain.Tip().Point.Slot,
				"rejections",
				rejections,
				"error",
				err,
			)
		}
		return committed, err
	}
	if ls.config.Logger != nil {
		ls.config.Logger.Error(
			"recovery rewind cannot be performed and repeating it is not advancing the ledger tip, halting ledger pipeline",
			"component",
			"ledger",
			"rewind_target_slot",
			point.Slot,
			"ledger_tip_slot",
			tipSlot,
			"primary_chain_tip_slot",
			ls.chain.Tip().Point.Slot,
			"rejections",
			rejections,
			"error",
			err,
			"hint",
			"the node has stopped following the chain; the rewind recovery needs is deeper than the security parameter allows or removes blocks already in the ImmutableDB, so restarting the pipeline reproduces it -- investigate the rejected block or resync the node",
		)
	}
	return committed, fmt.Errorf("%w (%w)", errHaltLedgerPipeline, err)
}

// takeContinuationAuditForRewind clears the audit window and returns what it
// held, as one transition, with the pointer generation the clear left behind.
// See rewindPrimaryChainForRecovery.
func (ls *LedgerState) takeContinuationAuditForRewind() (
	*continuationAuditWindow,
	uint64,
) {
	ls.continuationAuditMutex.Lock()
	defer ls.continuationAuditMutex.Unlock()
	prior := ls.continuationAudit.Load()
	ls.publishContinuationAudit(nil)
	return prior, ls.continuationAuditGen
}

// settleAuditAfterRewind decides what the audit window should be once a
// recovery rewind has returned, from the pointer as it stands now rather than
// from the one the rewind cleared.
//
// Three outcomes, in the order they are tested:
//
// A window armed while the rewind ran is kept, unless the rewind truncated its
// fork point away. That window describes the chain the arming rollback left,
// which is newer than anything this function could restore. But a fork point
// above the rewind target names a block the rewind deleted, so the window
// describes a chain that no longer exists and is dropped instead; the next
// rollback arms a fresh one.
//
// Otherwise the window the rewind cleared is restored, but only when nothing
// was truncated. Several refusals precede the descent's first truncation -- an
// unconfigured security parameter, a target the chain does not hold, a tip
// already at or behind the target -- and on those the window still describes
// the chain unchanged, so discarding it would cost the audit its coverage for
// nothing. The descent commits each step as it goes, so a partially committed
// rewind still counts as truncated.
//
// truncated is the descent's own report that a step committed, widened by a
// primary-chain tip that regressed while the rewind ran: the descent is not the
// only path that truncates, and a window restored over another path's rollback
// would hold producers for blocks that path deleted. It is deliberately not a
// plain tip comparison. Nothing serialises this rewind against blockfetch, so
// the tip also moves forward underneath it, and a forward move deletes nothing
// -- reading it as a truncation discarded a still-valid window and cost the
// audit its coverage for an ordinary append.
//
// gen is the pointer generation the clear left behind, and it is what makes
// the restore safe. A nil pointer does not mean "still cleared by this
// rewind": a chainsync rollback whose ledger tip did not reach its point
// truncates the chain and then disarms, as do a truncation whose ledger
// rollback failed and the divergence reconciler's rewind to a common ancestor,
// and any of them can land after the post-rewind tip read and before this lock
// is taken. truncated is then computed from a tip read that
// predates that truncation, and the restore put back a window whose fork point
// the rollback had just deleted -- over a disarm that was deliberate. A
// generation that has moved says some other owner has decided what the pointer
// should be, and this rewind does not get to undo it.
func (ls *LedgerState) settleAuditAfterRewind(
	prior *continuationAuditWindow,
	gen uint64,
	truncated bool,
	target ocommon.Point,
) {
	ls.continuationAuditMutex.Lock()
	defer ls.continuationAuditMutex.Unlock()
	if armed := ls.continuationAudit.Load(); armed != nil {
		if truncated &&
			(armed.forkPoint.Slot > target.Slot ||
				(armed.forkPoint.Slot == target.Slot &&
					!bytes.Equal(armed.forkPoint.Hash, target.Hash))) {
			ls.publishContinuationAudit(nil)
		}
		return
	}
	if prior == nil || truncated || ls.continuationAuditGen != gen {
		return
	}
	ls.publishContinuationAudit(prior)
}

// primaryChainTipRegressed reports whether the primary chain tip moved back, or
// onto a different block at the same slot, between two reads. A tip that only
// moved forward is an append: it adds blocks above an audit window's fork point
// and deletes nothing, so it is not a truncation.
func primaryChainTipRegressed(before, after ocommon.Point) bool {
	if after.Slot < before.Slot {
		return true
	}
	return after.Slot == before.Slot &&
		!bytes.Equal(after.Hash, before.Hash)
}

func (ls *LedgerState) recoveryRollbackExceedsMithrilBoundary(
	point ocommon.Point,
) bool {
	ls.RLock()
	defer ls.RUnlock()
	return ls.mithrilLedgerSlot > 0 && point.Slot < ls.mithrilLedgerSlot
}

func (ls *LedgerState) rejectReplayRecoveryAtMithrilBoundary(
	validationErr *txValidationError,
	candidate *replayRecoveryCandidate,
	producerTxHash string,
) error {
	return ls.rejectRecoveryAtMithrilBoundary(
		"replay recovery rollback exceeds Mithril trust boundary",
		validationErr,
		func(mithrilLedgerSlot uint64, rewindPoint ocommon.Point) {
			ls.config.Logger.Warn(
				"detected replay recovery below Mithril trust boundary, rejecting peer chain",
				"component",
				"ledger",
				"recovery_strategy",
				candidate.Strategy,
				"tx_hash",
				hex.EncodeToString(validationErr.TxHash),
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"missing_input",
				candidate.Input.String(),
				"producer_tx_hash",
				producerTxHash,
				"producer_block_slot",
				candidate.ProducerBlock.Slot,
				"rollback_slot",
				candidate.RollbackPoint.Slot,
				"rollback_hash",
				hex.EncodeToString(candidate.RollbackPoint.Hash),
				"mithril_ledger_slot",
				mithrilLedgerSlot,
				"rewind_target_slot",
				rewindPoint.Slot,
				"rewind_target_hash",
				hex.EncodeToString(rewindPoint.Hash),
			)
		},
	)
}

// resetAtTipRecoveryDescent clears the non-convergence descent tracking once
// the ledger has made forward progress past the failing region. Called from the
// block-apply success path when the tip advances beyond the last recorded
// at-tip failure slot, so a later, unrelated at-tip failure starts with a fresh
// recovery budget instead of inheriting a stale hold, same-failure rewind
// depth, or spent epoch-boundary crossing. Same-tip replay preserves both schedules. Runs on the ledger pipeline
// goroutine, the same goroutine that mutates these fields during recovery, so
// no additional locking is required.
func (ls *LedgerState) resetAtTipRecoveryDescent(newTipSlot uint64) {
	if ls.atTipRecoveryLastFailSlot == 0 {
		return
	}
	if newTipSlot <= ls.atTipRecoveryLastFailSlot {
		return
	}
	ls.atTipRecoveryLastFailSlot = 0
	ls.atTipRecoveryDescentCount = 0
	ls.atTipRecoveryHolding = false
	ls.atTipRecoveryCrossedEpochStart = 0
	ls.lastAtTipRecovery = nil
	ls.atTipRecoveryFloor = nil
}

func (ls *LedgerState) clampAtTipRecoveryToImmutableFloor(
	point ocommon.Point,
) (ocommon.Point, error) {
	securityParam := ls.config.ChainManager.SecurityParam()
	if securityParam <= 0 {
		return ocommon.Point{}, chain.ErrSecurityParamNotConfigured
	}
	tip := ls.chain.Tip().Point
	var tipBlockIndex uint64
	if !pointMatches(tip, ocommon.Point{}) {
		tipBlock, err := database.BlockByPoint(
			context.Background(), ls.db, tip,
		)
		if err != nil {
			return ocommon.Point{}, fmt.Errorf(
				"read primary chain tip for at-tip recovery: %w", err,
			)
		}
		tipBlockIndex = tipBlock.ID
	}
	k := uint64(securityParam) //nolint:gosec // positive, checked above
	currentFloorIndex := uint64(0)
	if tipBlockIndex > k {
		currentFloorIndex = tipBlockIndex - k
	}
	if ls.atTipRecoveryFloor == nil {
		floorPoint := ocommon.Point{}
		if currentFloorIndex > 0 {
			var found bool
			var err error
			floorPoint, found, err = ls.chain.PointAtDepthFrom(
				context.Background(), tip, k,
			)
			if err != nil {
				return ocommon.Point{}, fmt.Errorf(
					"read immutable point for at-tip recovery: %w", err,
				)
			}
			if !found {
				return ocommon.Point{}, errors.New(
					"primary tip changed before at-tip recovery floor was read",
				)
			}
		}
		ls.atTipRecoveryFloor = &atTipRecoveryFloor{
			Point:      floorPoint,
			BlockIndex: currentFloorIndex,
		}
	}
	floor := ls.atTipRecoveryFloor
	if tipBlockIndex < floor.BlockIndex {
		return ocommon.Point{}, fmt.Errorf(
			"%w: primary chain tip index %d is below immutable at-tip recovery floor %d",
			errHaltLedgerPipeline, tipBlockIndex, floor.BlockIndex,
		)
	}
	if floor.BlockIndex > 0 {
		canonical, found, lookupErr := ls.chain.PointAtDepthFrom(
			context.Background(), tip, tipBlockIndex-floor.BlockIndex,
		)
		if lookupErr != nil {
			return ocommon.Point{}, fmt.Errorf(
				"check immutable at-tip recovery floor: %w", lookupErr,
			)
		}
		if !found || !pointMatches(canonical, floor.Point) {
			return ocommon.Point{}, fmt.Errorf(
				"%w: immutable at-tip recovery floor is no longer on the primary chain",
				errHaltLedgerPipeline,
			)
		}
	}
	if currentFloorIndex > floor.BlockIndex {
		currentFloor, found, lookupErr := ls.chain.PointAtDepthFrom(
			context.Background(), tip, k,
		)
		if lookupErr != nil {
			return ocommon.Point{}, fmt.Errorf(
				"read current at-tip recovery floor: %w", lookupErr,
			)
		}
		if !found {
			return ocommon.Point{}, errors.New(
				"current at-tip recovery floor is unavailable",
			)
		}
		floor = &atTipRecoveryFloor{
			Point: currentFloor, BlockIndex: currentFloorIndex,
		}
		ls.atTipRecoveryFloor = floor
	}
	if tipBlockIndex == 0 {
		return ocommon.Point{}, nil
	}
	if point.Slot == 0 && len(point.Hash) == 0 {
		return floor.Point, nil
	}
	target, err := database.BlockByPoint(context.Background(), ls.db, point)
	if err != nil {
		return ocommon.Point{}, fmt.Errorf("read at-tip recovery target: %w", err)
	}
	if target.ID < floor.BlockIndex ||
		(target.ID == floor.BlockIndex && !pointMatches(point, floor.Point)) {
		return floor.Point, nil
	}
	return point, nil
}

func (ls *LedgerState) recoverAtTipFromTxValidationError(
	validationErr *txValidationError,
) (bool, error) {
	if ls.chain == nil || ls.config.ChainManager == nil {
		return false, nil
	}
	// Determine the rewind target. On the first attempt, rewind to the
	// authoritative ledger tip — the simplest case where chainselection
	// can re-pick from another peer with a compatible chain. On
	// subsequent attempts the same (block, tx) failure means the
	// rewind-to-tip didn't help: peers keep replaying the same losing
	// fork because chainselection's intersection point is still on it.
	// Rewind progressively deeper to expose a wider candidate set, up
	// to the era's stability window, then enforce the immutable K-block
	// floor before mutating the primary chain.
	isSameFailure := ls.lastAtTipRecovery != nil &&
		ls.lastAtTipRecovery.matches(validationErr)
	attempts := 1
	if isSameFailure {
		attempts = ls.lastAtTipRecovery.Attempts + 1
		if attempts > maxAtTipRecoveryAttempts {
			ls.config.Logger.Warn(
				"at-tip recovery exhausted scheduled rewind attempts, retrying with deepest rewind",
				"component",
				"ledger",
				"failing_slot",
				validationErr.BlockPoint.Slot,
				"failing_block_hash",
				hex.EncodeToString(
					validationErr.BlockPoint.Hash,
				),
				"tx_hash",
				hex.EncodeToString(validationErr.TxHash),
				"attempts",
				attempts,
			)
			attempts = maxAtTipRecoveryAttempts
		}
	}
	// Track non-convergence across DISTINCT failures. Each distinct (block,
	// tx) failure resets the same-block escalation above to attempt 1, so a
	// descending series would otherwise rewind the primary chain a stability
	// window deeper every cycle without ever hitting the escalation cap. When
	// a distinct failure does not advance beyond the previous distinct
	// failure's slot, count it as a descent; once enough accumulate, latch
	// into a hold-at-tip mode that suppresses deep rewinds. The latch clears
	// only when the ledger makes forward progress (see
	// resetAtTipRecoveryDescent, called from the block-apply success path).
	if !isSameFailure {
		if ls.atTipRecoveryLastFailSlot != 0 &&
			validationErr.BlockPoint.Slot <= ls.atTipRecoveryLastFailSlot {
			ls.atTipRecoveryDescentCount++
		} else {
			ls.atTipRecoveryDescentCount = 0
			ls.atTipRecoveryHolding = false
		}
		ls.atTipRecoveryLastFailSlot = validationErr.BlockPoint.Slot
	}
	if ls.atTipRecoveryDescentCount >= maxAtTipRecoveryDescents {
		ls.atTipRecoveryHolding = true
	}
	ls.lastAtTipRecovery = newAtTipRecoveryAttempt(validationErr)
	ls.lastAtTipRecovery.Attempts = attempts
	ls.RLock()
	ledgerTip := ls.currentTip
	ls.RUnlock()
	chainTip := ls.chain.Tip()
	// Compute the rewind target. The stability window is measured in slots;
	// the K-block floor below bounds the actual rollback depth.
	// While holding (non-converging descent detected), deep rewinds are
	// suppressed entirely: we rewind only to the ledger tip so the primary
	// chain stops descending and ChainSync can re-deliver, avoiding the
	// unbounded staircase of repeated rewinds.
	rewindPoint := ledgerTip.Point
	if attempts > 1 && !ls.atTipRecoveryHolding {
		stabilityWindow := ls.calculateStabilityWindow()
		// depth grows linearly so the final attempt reaches the full
		// stability window: (attempts-1)/(maxAttempts-1) of the window.
		depth := stabilityWindow * uint64(attempts-1) /
			uint64(maxAtTipRecoveryAttempts-1)
		if depth > 0 && depth < ledgerTip.Point.Slot {
			rewindSlot := ledgerTip.Point.Slot - depth
			deeperPoint, lookupErr := ls.findRewindPoint(rewindSlot)
			if lookupErr == nil {
				rewindPoint = deeperPoint
			} else {
				ls.config.Logger.Warn(
					"deep rewind lookup failed, using ledger tip",
					"component", "ledger",
					"target_slot", rewindSlot,
					"error", lookupErr.Error(),
				)
			}
		}
	}
	rewindPoint = ls.clampRecoveryRewindToEpochBoundary(
		rewindPoint,
		ledgerTip.Point,
		validationErr,
		attempts,
	)
	// Never target a point below the live UTxO set's journal. The set prunes
	// its journal one stability window behind the highest tip the node
	// reached, while each escalating attempt rewinds a further stability
	// window below the *already lowered* tip -- so successive attempts walk
	// past a floor that does not come back down with the tip.
	//
	// Fall back to the ledger tip, which is always at or above the floor and
	// is what attempt 1 uses. Recovery keeps its non-destructive lever -- a
	// fresh intersection so peer rotation can offer a different candidate
	// chain -- and loses only a rewind that could not have repaired anything.
	belowJournal, floorErr := ls.rollbackBelowUtxoSetJournal(
		rewindPoint,
	)
	if floorErr != nil {
		ls.config.Logger.Error(
			"failed to read the live UTxO set journal, using ledger tip as the rewind target",
			"component",
			"ledger",
			"rewind_target_slot",
			rewindPoint.Slot,
			"error",
			floorErr.Error(),
		)
		rewindPoint = ledgerTip.Point
	} else if belowJournal {
		ls.metrics.atTipRecoveryJournalFloorClamped.Inc()
		ls.config.Logger.Warn(
			"at-tip recovery rewind target is below the live UTxO set journal, holding at ledger tip instead",
			"component", "ledger",
			"tx_hash", hex.EncodeToString(validationErr.TxHash),
			"failing_block_slot", validationErr.BlockPoint.Slot,
			"requested_rewind_slot", rewindPoint.Slot,
			"ledger_tip_slot", ledgerTip.Point.Slot,
			"attempt", attempts,
		)
		rewindPoint = ledgerTip.Point
	}
	boundedPoint, boundErr := ls.clampAtTipRecoveryToImmutableFloor(rewindPoint)
	if boundErr != nil {
		return false, boundErr
	}
	if !pointMatches(boundedPoint, rewindPoint) {
		ls.config.Logger.Warn(
			"at-tip recovery target crosses immutable K-block boundary",
			"requested_slot", rewindPoint.Slot,
			"bounded_slot", boundedPoint.Slot,
			"security_param", ls.config.ChainManager.SecurityParam(),
		)
	}
	rewindPoint = boundedPoint
	if ls.recoveryRollbackExceedsMithrilBoundary(rewindPoint) {
		if err := ls.rejectAtTipRecoveryAtMithrilBoundary(
			validationErr,
			ledgerTip,
			chainTip,
			rewindPoint,
			attempts,
		); err != nil {
			return false, err
		}
		return true, nil
	}
	if ls.atTipRecoveryHolding {
		ls.metrics.atTipRecoveryNonConverging.Inc()
		ls.config.Logger.Warn(
			"at-tip recovery not converging across distinct validation failures, holding at ledger tip instead of rewinding primary chain deeper",
			"component",
			"ledger",
			"tx_hash",
			hex.EncodeToString(validationErr.TxHash),
			"failing_block_slot",
			validationErr.BlockPoint.Slot,
			"ledger_tip_slot",
			ledgerTip.Point.Slot,
			"ledger_tip_hash",
			hex.EncodeToString(ledgerTip.Point.Hash),
			"primary_chain_tip_slot",
			chainTip.Point.Slot,
			"descent_count",
			ls.atTipRecoveryDescentCount,
			"hint",
			"local ledger validation likely diverging from the network; operator intervention may be required",
		)
	}
	ls.config.Logger.Warn(
		"validation failure after reaching tip, rewinding primary chain",
		"component", "ledger",
		"tx_hash", hex.EncodeToString(validationErr.TxHash),
		"failing_block_slot", validationErr.BlockPoint.Slot,
		"ledger_tip_slot", ledgerTip.Point.Slot,
		"ledger_tip_hash", hex.EncodeToString(ledgerTip.Point.Hash),
		"primary_chain_tip_slot", chainTip.Point.Slot,
		"primary_chain_tip_hash", hex.EncodeToString(chainTip.Point.Hash),
		"rewind_target_slot", rewindPoint.Slot,
		"attempt", attempts,
		"holding", ls.atTipRecoveryHolding,
	)
	// The first recovery at a tip may need to repair metadata left behind by
	// the failed block. Repeating the same failure at the same tip does not:
	// the first repair already restored every UTxO above that tip, while
	// re-running it would turn the retry loop into a full database rollback.
	repairSameTip := !isSameFailure &&
		pointMatches(rewindPoint, ledgerTip.Point)
	err := ls.withRollbackBoundary(func() error {
		if err := ls.checkReplayRecoveryRollbackFloor(rewindPoint); err != nil {
			return err
		}
		return ls.withDestructiveDatabaseTransition(ls.closeCtx(), func() error {
			if err := ls.rewindPrimaryChainAtTipForRecovery(
				rewindPoint,
			); err != nil {
				return fmt.Errorf(
					"rewind primary chain after validation failure: %w",
					err,
				)
			}
			// Roll back the ledger metadata state to the rewind point. Without
			// this, the chain is pruned to rewindPoint but the UTxO database
			// still reflects the failing block's post-apply state — consumed
			// inputs stay consumed, created outputs stay created. When peers
			// re-deliver the block we just rewound past, ledger validation
			// looks up its inputs, finds them already marked consumed, and
			// fails UtxoValidateBadInputsUtxo and
			// UtxoValidateValueNotConservedUtxo ("bad input(s)" and "value not
			// conserved (consumed 0)") again, looping the recovery indefinitely
			// until process restart. Primary-chain rollback only touches the
			// chain store — the matching ledger rollback must be explicit.
			//
			// Match on the rule names above, not on the number the wrapped error
			// prints. That number is this era's index into the upstream
			// gouroboros validation-rule slice, so it shifts whenever upstream
			// inserts or reorders a rule -- twice in recent memory: v0.202.5
			// inserted UtxoValidateRequiredRedeemers (22/24 became 29/32) and
			// v0.202.6 inserted UtxoValidateCurrentTreasuryValue at index 0,
			// shifting everything by one again (29/32 became 30/33). On the
			// currently pinned v0.202.6 they print as rule 30 and rule 33, but
			// treat that as a fact about the pin rather than about the rules, and
			// re-measure after any gouroboros bump instead of trusting this line.
			// Stale numbers here have twice pointed diagnosis at the wrong root
			// cause.
			if err := ls.rollbackWithBlocks(
				context.Background(),
				rewindPoint,
				nil,
				repairSameTip,
			); err != nil {
				return fmt.Errorf(
					"rollback ledger state after validation failure: %w",
					err,
				)
			}
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	if ls.config.EventBus != nil {
		ls.config.EventBus.Publish(
			event.ChainsyncResyncEventType,
			event.NewEvent(
				event.ChainsyncResyncEventType,
				event.ChainsyncResyncEvent{
					Reason: event.ChainsyncResyncReasonLiveTxValidationRecovery,
					Point:  rewindPoint,
				},
			),
		)
	}
	return true, nil
}

func (ls *LedgerState) rejectAtTipRecoveryAtMithrilBoundary(
	validationErr *txValidationError,
	ledgerTip ochainsync.Tip,
	chainTip ochainsync.Tip,
	requestedRewindPoint ocommon.Point,
	attempts int,
) error {
	return ls.rejectRecoveryAtMithrilBoundary(
		"at-tip recovery rollback exceeds Mithril trust boundary",
		validationErr,
		func(mithrilLedgerSlot uint64, rewindPoint ocommon.Point) {
			ls.config.Logger.Warn(
				"at-tip validation recovery would cross Mithril trust boundary, rejecting peer chain",
				"component",
				"ledger",
				"tx_hash",
				hex.EncodeToString(validationErr.TxHash),
				"failing_block_slot",
				validationErr.BlockPoint.Slot,
				"failing_block_hash",
				hex.EncodeToString(validationErr.BlockPoint.Hash),
				"ledger_tip_slot",
				ledgerTip.Point.Slot,
				"ledger_tip_hash",
				hex.EncodeToString(ledgerTip.Point.Hash),
				"primary_chain_tip_slot",
				chainTip.Point.Slot,
				"primary_chain_tip_hash",
				hex.EncodeToString(chainTip.Point.Hash),
				"requested_rewind_slot",
				requestedRewindPoint.Slot,
				"requested_rewind_hash",
				hex.EncodeToString(requestedRewindPoint.Hash),
				"mithril_ledger_slot",
				mithrilLedgerSlot,
				"rewind_target_slot",
				rewindPoint.Slot,
				"rewind_target_hash",
				hex.EncodeToString(rewindPoint.Hash),
				"attempt",
				attempts,
			)
		},
	)
}

// observeMithrilBoundaryRejection tallies consecutive successful boundary
// recovery attempts that do not advance the applied ledger high-water mark and
// reports whether the legal rewind space is exhausted.
//
// This is the repairability decision for a validation failure, and it is
// deliberately not a list of error types. Recovery has exactly
// one lever for any validation rule: rewind below the failing block and replay,
// so the ledger re-derives the state that block reads. The Mithril trust
// boundary is a hard floor on that lever -- blocks at or below
// mithrilLedgerSlot were accepted on certificate evidence rather than replay,
// so their state cannot be re-derived at all. When the failing block sits only
// a short distance past the anchor, every target the rewind schedule produces
// falls inside the protected window and is refused; the only legal target left
// is the applied ledger tip, which each refusal already rewinds to. Once that
// has been replayed for every scheduled depth and the same failure comes back,
// no local history remains that could change the verdict, whatever rule
// rejected the block -- a Conway rule 45 delegation failure against imported
// account state reaches this point exactly as a structural error would.
//
// The escape a refusal offers is peer rotation, and that is what makes the loop
// unbounded rather than merely slow: it cannot help when the block is
// canonical, because the next peer serves the same block. Deepening the rewind
// to the anchor itself is not an alternative -- it costs a full replay of the
// protected window and still reads the same imported state.
//
// The applied tip is the convergence signal rather than the failing block or
// transaction identity. Replay can encounter different, slowly advancing
// failures while rebuilding to the same applied tip; rearming the budget on
// each identity would let that sequence retry forever.
//
// Runs on the ledger pipeline goroutine, like its at-tip and replay siblings,
// so the tally needs no additional locking. Callers record an attempt only
// after the local rewind succeeds, so a rollback mechanics error cannot consume
// the validation-recovery budget.
func (ls *LedgerState) observeMithrilBoundaryRejection(
	tipSlot uint64,
) (int, bool) {
	if ls.mithrilBoundaryRecovery == nil ||
		tipSlot > ls.mithrilBoundaryRecovery.highWaterTipSlot {
		ls.mithrilBoundaryRecovery = &mithrilBoundaryRecoveryProgress{
			highWaterTipSlot: tipSlot,
			rejections:       1,
		}
	} else {
		ls.mithrilBoundaryRecovery.rejections++
	}
	rejections := ls.mithrilBoundaryRecovery.rejections
	if rejections > maxMithrilBoundaryRecoveryRejections {
		ls.mithrilBoundaryRecovery.halted = true
	}
	return rejections, ls.mithrilBoundaryRecovery.halted
}

// resetMithrilBoundaryRejections clears the boundary-rejection tally once the
// applied ledger tip advances beyond the high-water mark the refusals could
// not cross. Peer rotation found a chain this node can follow, so the trust
// window is no longer wedged and a later failure starts with a fresh budget.
func (ls *LedgerState) resetMithrilBoundaryRejections(newTipSlot uint64) {
	if ls.mithrilBoundaryRecovery == nil ||
		newTipSlot <= ls.mithrilBoundaryRecovery.highWaterTipSlot {
		return
	}
	ls.mithrilBoundaryRecovery = nil
}

func (ls *LedgerState) rejectRecoveryAtMithrilBoundary(
	errContext string,
	validationErr *txValidationError,
	logRejection func(mithrilLedgerSlot uint64, rewindPoint ocommon.Point),
) error {
	ls.RLock()
	mithrilLedgerSlot := ls.mithrilLedgerSlot
	rewindPoint := ls.currentTip.Point
	ls.RUnlock()
	if ls.config.ChainManager == nil {
		return fmt.Errorf(
			"%s: %w",
			errContext,
			ErrRollbackExceedsMithrilBoundary,
		)
	}
	if ls.mithrilBoundaryRecovery != nil &&
		ls.mithrilBoundaryRecovery.halted {
		return fmt.Errorf("%s: %w", errContext, errHaltLedgerPipeline)
	}
	logRejection(mithrilLedgerSlot, rewindPoint)
	if err := ls.withRollbackBoundary(func() error {
		if err := ls.checkReplayRecoveryRollbackFloor(rewindPoint); err != nil {
			return err
		}
		return ls.withDestructiveDatabaseTransition(ls.closeCtx(), func() error {
			if err := ls.rewindPrimaryChainForRecovery(rewindPoint); err != nil {
				return fmt.Errorf(
					"rewind primary chain to Mithril trust boundary: %w",
					err,
				)
			}
			return nil
		})
	}); err != nil {
		return err
	}
	rejections, exhausted := ls.observeMithrilBoundaryRejection(
		rewindPoint.Slot,
	)
	if exhausted {
		ls.metrics.incMithrilTrustWindowUnrepairable()
		ls.config.Logger.Error(
			"validation failure inside the Mithril trust window cannot be repaired by replaying local history, halting ledger pipeline",
			"component",
			"ledger",
			"tx_hash",
			hex.EncodeToString(validationErr.TxHash),
			"failing_block_slot",
			validationErr.BlockPoint.Slot,
			"failing_block_hash",
			hex.EncodeToString(validationErr.BlockPoint.Hash),
			"ledger_tip_slot",
			rewindPoint.Slot,
			"ledger_tip_hash",
			hex.EncodeToString(rewindPoint.Hash),
			"mithril_ledger_slot",
			mithrilLedgerSlot,
			"boundary_rejections",
			rejections,
			"error",
			validationErr.Cause,
			"hint",
			"the node has stopped following the chain; the state this block needs was established at or before the Mithril anchor and cannot be re-derived without crossing it, so re-bootstrap from a newer Mithril snapshot or resync from genesis",
		)
		return fmt.Errorf("%s: %w", errContext, errHaltLedgerPipeline)
	}
	var pending pendingPublishes
	defer pending.flush()
	ls.chainsyncMutex.Lock()
	ls.resetChainsyncResyncState(&pending)
	ls.setChainsyncState(SyncingChainsyncState)
	ls.chainsyncMutex.Unlock()
	if ls.config.EventBus != nil {
		var activeConnId ouroboros.ConnectionId
		if ls.config.GetActiveConnectionFunc != nil {
			if connId := ls.config.GetActiveConnectionFunc(); connId != nil {
				activeConnId = *connId
			}
		}
		ls.config.EventBus.Publish(
			event.ChainsyncResyncEventType,
			event.NewEvent(
				event.ChainsyncResyncEventType,
				event.ChainsyncResyncEvent{
					ConnectionId: activeConnId,
					Reason: event.
						ChainsyncResyncReasonRollbackExceedsMithril,
					Point: rewindPoint,
				},
			),
		)
	}
	return nil
}

// clampRecoveryRewindToEpochBoundary keeps an at-tip recovery rewind from
// discarding an epoch rollover that has already completed. When the ledger
// tip or the failing block is in the current epoch and the target lies before
// that epoch's start slot, re-delivery would recompute the whole rollover
// before reaching the same failing block, so the target moves to the first
// block at or after the boundary, or to the ledger tip when none is applied.
// The failing block counts because the rollover commits before the first
// block of the epoch applies, leaving the tip in the previous epoch. The final
// scheduled attempt may cross the boundary once per epoch until the ledger
// applies past the failing block, so a failure that only a different
// pre-boundary history can repair still gets the deepest rewind. Any lookup failure holds at the ledger tip.
func (ls *LedgerState) clampRecoveryRewindToEpochBoundary(
	rewindPoint ocommon.Point,
	ledgerTip ocommon.Point,
	validationErr *txValidationError,
	attempts int,
) ocommon.Point {
	ls.RLock()
	boundary := ls.currentEpoch.StartSlot
	ls.RUnlock()
	if boundary == 0 ||
		max(ledgerTip.Slot, validationErr.BlockPoint.Slot) < boundary ||
		rewindPoint.Slot >= boundary ||
		pointMatches(rewindPoint, ledgerTip) {
		return rewindPoint
	}
	logger := ls.config.Logger.With(
		"component", "ledger",
		"failing_block_slot", validationErr.BlockPoint.Slot,
		"epoch_boundary_slot", boundary,
		"requested_rewind_slot", rewindPoint.Slot,
		"ledger_tip_slot", ledgerTip.Slot,
		"attempt", attempts,
	)
	if attempts >= maxAtTipRecoveryAttempts &&
		ls.atTipRecoveryCrossedEpochStart != boundary {
		ls.atTipRecoveryCrossedEpochStart = boundary
		logger.Warn(
			"at-tip recovery rewinding across epoch boundary, the rollover will be recomputed",
		)
		return rewindPoint
	}
	clamped := ledgerTip
	block, err := database.FirstBlockAtOrAfterSlot(
		ls.lifecycleContext(), ls.db, boundary,
	)
	if err == nil && block.Slot <= ledgerTip.Slot {
		clamped = ocommon.Point{Slot: block.Slot, Hash: block.Hash}
	} else if err != nil {
		logger.Warn(
			"epoch boundary block lookup failed, using ledger tip",
			"error", err.Error(),
		)
	}
	ls.metrics.atTipRecoveryEpochBoundaryClamped.Inc()
	logger.Warn(
		"at-tip recovery rewind target is below the completed epoch boundary, clamping to avoid recomputing the rollover",
		"clamped_rewind_slot", clamped.Slot,
	)
	return clamped
}

// findRewindPoint returns the highest committed chain point at or
// below targetSlot, used to compute deeper rewind anchors during
// at-tip validation recovery. Falls back to slot 0 if no earlier
// committed block can be located.
func (ls *LedgerState) findRewindPoint(
	targetSlot uint64,
) (ocommon.Point, error) {
	if ls.chain == nil {
		return ocommon.Point{Slot: targetSlot}, nil
	}
	block, err := database.BlockBeforeSlot(
		context.Background(),
		ls.db,
		targetSlot+1,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return ocommon.Point{}, nil
		}
		return ocommon.Point{}, err
	}
	return ocommon.Point{Slot: block.Slot, Hash: block.Hash}, nil
}

func (ls *LedgerState) findReplayRecoveryCandidate(
	validationErr *txValidationError,
) (*replayRecoveryCandidate, error) {
	chainIndex, err := ls.buildReplayRecoveryChainIndex(
		validationErr.BlockPoint,
	)
	if err != nil {
		return nil, err
	}
	var candidate *replayRecoveryCandidate
	var unresolvedInputs []lcommon.TransactionInput
	pendingInputs := make(
		[]replayRecoveryPendingInput,
		0,
		len(validationErr.Inputs),
	)
	// The failing batch's transaction is discarded before recovery runs, so
	// only spends at or below the applied ledger tip are committed history. A
	// spend above it is local state that a rollback repairs. The
	// durable floor bounds it too: a slot-based rollback can leave currentTip
	// above the state that was durably applied.
	ls.RLock()
	spentCeiling := ls.currentTip.Point.Slot
	ls.RUnlock()
	floor, ok, err := ls.durableAppliedFloor()
	if err != nil {
		return nil, fmt.Errorf(
			"determine durable applied floor for replay recovery: %w",
			err,
		)
	}
	if ok {
		spentCeiling = min(spentCeiling, floor.Slot)
	}
	failingSlot := validationErr.BlockPoint.Slot
	if spentCeiling >= failingSlot {
		spentCeiling = 0
		if failingSlot > 0 {
			spentCeiling = failingSlot - 1
		}
	}
	for _, input := range validationErr.Inputs {
		pendingInputs = append(pendingInputs, replayRecoveryPendingInput{
			Input:        input,
			MaxSlot:      validationErr.BlockPoint.Slot,
			SpentCeiling: spentCeiling,
		})
	}
	seenInputs := make(map[string]struct{})
	expandedTxs := make(map[string]struct{})
	for len(pendingInputs) > 0 {
		pending := pendingInputs[0]
		pendingInputs = pendingInputs[1:]
		inputKey := pending.Input.String()
		if _, ok := seenInputs[inputKey]; ok {
			continue
		}
		seenInputs[inputKey] = struct{}{}
		resolved, present, err := ls.resolveReplayRecoveryProducer(
			pending,
			chainIndex,
		)
		if err != nil {
			return nil, err
		}
		if present {
			// Nothing to repair for this input; it is still in the UTxO set.
			continue
		}
		if resolved == nil {
			unresolvedInputs = append(unresolvedInputs, pending.Input)
			continue
		}
		rollbackPoint, err := ls.replayRecoveryParentPoint(
			resolved.ProducerBlock,
		)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				// The transaction metadata identifies a producer, but its
				// parent is outside the locally retained chain. Treat the
				// provenance as unresolved so the bounded security-parameter
				// fallback can choose a safe local anchor.
				if ls.config.Logger != nil {
					ls.config.Logger.Warn(
						"replay recovery producer parent is missing from the local block store",
						"component",
						"ledger",
						"producer_block_hash",
						hex.EncodeToString(resolved.ProducerBlock.Hash),
						"producer_block_slot",
						resolved.ProducerBlock.Slot,
						"producer_parent_hash",
						hex.EncodeToString(resolved.ProducerBlock.PrevHash),
					)
				}
				unresolvedInputs = append(unresolvedInputs, resolved.Input)
				continue
			}
			return nil, err
		}
		if candidate == nil ||
			resolved.ProducerBlock.Slot < candidate.ProducerBlock.Slot {
			candidate = &replayRecoveryCandidate{
				Input:         resolved.Input,
				ProducerTx:    resolved.ProducerTx,
				ProducerBlock: resolved.ProducerBlock,
				RollbackPoint: rollbackPoint,
				Strategy:      resolved.Strategy,
			}
		}
		if resolved.Tx == nil {
			continue
		}
		txKey := string(resolved.Tx.Hash().Bytes())
		if _, ok := expandedTxs[txKey]; ok {
			continue
		}
		expandedTxs[txKey] = struct{}{}
		for _, depInput := range collectReferencedInputs(resolved.Tx) {
			pendingInputs = append(pendingInputs, replayRecoveryPendingInput{
				Input:   depInput,
				MaxSlot: resolved.ProducerBlock.Slot,
			})
		}
	}
	if len(unresolvedInputs) > 0 {
		fallbackCandidate, err := ls.replayRecoveryFallbackCandidate(
			validationErr.BlockPoint,
			unresolvedInputs,
		)
		if err != nil {
			return nil, err
		}
		if fallbackCandidate != nil && (candidate == nil ||
			fallbackCandidate.ProducerBlock.Slot < candidate.ProducerBlock.Slot) {
			candidate = fallbackCandidate
		} else if candidate != nil {
			// The deeper known producer keeps the rollback anchor, but an
			// input with no resolvable provenance still requires the primary
			// chain rewind. Keyed on the surviving candidate rather than on
			// fallbackCandidate, which is nil whenever the bounded fallback
			// found no retained anchor.
			candidate.ProducerUnresolved = true
		}
	}
	return candidate, nil
}

func (ls *LedgerState) buildReplayRecoveryChainIndex(
	failingPoint ocommon.Point,
) (*replayRecoveryChainIndex, error) {
	failingBlock, err := database.BlockByPoint(
		context.Background(),
		ls.db,
		failingPoint,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return &replayRecoveryChainIndex{
				Txs: make(map[string]replayRecoveryChainTx),
			}, nil
		}
		return nil, fmt.Errorf(
			"lookup failing block %x at slot %d for replay recovery: %w",
			failingPoint.Hash,
			failingPoint.Slot,
			err,
		)
	}
	index := &replayRecoveryChainIndex{
		Txs: make(map[string]replayRecoveryChainTx),
	}
	if failingBlock.ID <= database.BlockInitialIndex {
		return index, nil
	}
	const maxReplayRecoveryScanBlocks = 4096
	scanned := 0
	for blockIndex := failingBlock.ID - 1; ; blockIndex-- {
		if scanned >= maxReplayRecoveryScanBlocks {
			break
		}
		block, err := ls.ledgerDB().BlockByIndex(blockIndex, nil)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				if blockIndex == database.BlockInitialIndex {
					break
				}
				continue
			}
			return nil, fmt.Errorf(
				"lookup block %d during replay recovery scan: %w",
				blockIndex,
				err,
			)
		}
		if block.Slot >= failingPoint.Slot {
			if blockIndex == database.BlockInitialIndex {
				break
			}
			continue
		}
		index.OldestBlock = &block
		decodedBlock, err := block.Decode()
		if err != nil {
			ls.config.Logger.Debug(
				"skipping undecodable block during replay recovery scan",
				"component", "ledger",
				"block_slot", block.Slot,
				"block_hash", hex.EncodeToString(block.Hash),
				"error", err,
			)
			if blockIndex == database.BlockInitialIndex {
				break
			}
			scanned++
			continue
		}
		for _, tx := range decodedBlock.Transactions() {
			txKey := string(tx.Hash().Bytes())
			if _, ok := index.Txs[txKey]; ok {
				continue
			}
			index.Txs[txKey] = replayRecoveryChainTx{
				Block: block,
				Tx:    tx,
			}
		}
		scanned++
		if blockIndex == database.BlockInitialIndex {
			break
		}
	}
	return index, nil
}

// replayRecoverySpentBy reports whether input was an output of the live UTxO
// set that a block at or below ceiling consumed. The set records no spend
// slot, so the answer is read from its journal: the producer applied at or
// below ceiling, the output live once its producer applied, and no longer live
// at ceiling. An output never live, though its producer applied, is state the
// set lost, which a rollback to the producer repairs; the answer is then
// false. The one exception is an output of a transaction that failed phase-2
// validation, which never created it: no rollback makes it spendable.
//
// Where the journal no longer reaches the producer, no rollback to it can run
// either, so an output that is gone is a bad input the failing block carries,
// as the reference ledger reports any input absent from its UTxO set.
func (ls *LedgerState) replayRecoverySpentBy(
	input lcommon.TransactionInput,
	ceiling uint64,
) (bool, error) {
	set := ls.readSet(nil)
	index, indexOK := set.(TxIndexReader)
	history, historyOK := set.(UtxoSetHistory)
	if !indexOK || !historyOK || ls.utxoSetFailed.Load() {
		return false, errLiveUtxoSetUnavailable
	}
	txID := input.Id().Bytes()
	entry, err := index.TxIndexEntry(txID)
	if err != nil {
		return false, fmt.Errorf("read the producer of %s: %w", input, err)
	}
	if entry == nil || entry.Slot > ceiling {
		// An output not yet produced at ceiling cannot be spent by then.
		return false, nil
	}
	liveAt := func(slot uint64) (bool, error) {
		view, err := history.UtxoSetAt(ocommon.Point{Slot: slot})
		if err != nil {
			return false, err
		}
		defer view.Close()
		_, live, err := view.Get(txID, input.Index())
		return live, err
	}
	beyondJournal := func(err error) (bool, error) {
		if !errors.Is(err, ErrUtxoAsOfUnavailable) {
			return false, fmt.Errorf(
				"read %s from the live UTxO set's journal: %w", input, err,
			)
		}
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"replay recovery input is absent and its producer is "+
					"older than the live UTxO set's journal: treating it "+
					"as a bad input",
				"component", "ledger",
				"input", input.String(),
				"producer_slot", entry.Slot,
				"spent_ceiling", ceiling,
			)
		}
		return true, nil
	}
	liveAtCeiling, err := liveAt(ceiling)
	if err != nil {
		return beyondJournal(err)
	}
	if liveAtCeiling {
		return false, nil
	}
	produced, err := liveAt(entry.Slot)
	if err != nil {
		return beyondJournal(err)
	}
	if produced || !entry.Valid {
		return true, nil
	}
	// A later transaction of the producer's own block can consume the output,
	// which the set's state after that block then never shows.
	return ls.replayRecoveryBlockConsumes(entry.BlockHash, input)
}

// replayRecoveryBlockConsumes reports whether a transaction of the stored
// block with hash consumes input. A block the store no longer holds, or one
// that does not decode, answers false, leaving the input to its producer's
// provenance as the chain scan does.
func (ls *LedgerState) replayRecoveryBlockConsumes(
	hash []byte,
	input lcommon.TransactionInput,
) (bool, error) {
	block, err := database.BlockByHash(context.Background(), ls.db, hash)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the producer block of %s: %w", input, err)
	}
	decoded, err := block.Decode()
	if err != nil {
		ls.config.Logger.Debug(
			"skipping undecodable producer block during replay recovery",
			"component", "ledger",
			"block_hash", hex.EncodeToString(hash),
			"error", err,
		)
		return false, nil
	}
	for _, tx := range decoded.Transactions() {
		for _, consumed := range tx.Consumed() {
			if consumed.Index() == input.Index() &&
				consumed.Id() == input.Id() {
				return true, nil
			}
		}
	}
	return false, nil
}

// resolveReplayRecoveryProducer locates the block that produced pending.Input.
//
// The bool reports that the input is present in the UTxO set or was consumed
// by applied ledger history, which is a different answer from a nil producer:
// present means nothing about this input needs repairing, while a nil producer
// with present false means the input is missing and its producer could not be
// found either.
func (ls *LedgerState) resolveReplayRecoveryProducer(
	pending replayRecoveryPendingInput,
	chainIndex *replayRecoveryChainIndex,
) (*replayRecoveryResolvedProducer, bool, error) {
	present, err := ls.utxoExists(
		pending.Input.Id().Bytes(),
		pending.Input.Index(),
	)
	if err != nil && !errors.Is(err, database.ErrUtxoNotFound) {
		return nil, false, fmt.Errorf(
			"lookup validation input %s: %w",
			pending.Input.String(),
			err,
		)
	}
	if present {
		// The input is in the UTxO set, so there is no provenance gap here
		// whatever the transaction failed on. Reported as present rather than
		// as a nil producer so the caller does not fold it into
		// unresolvedInputs, which is what let a failure with nothing missing
		// -- a script data hash mismatch, say -- drive a rewind that could
		// never fix it.
		return nil, true, nil
	}
	if pending.SpentCeiling != 0 {
		// An output consumed at or below SpentCeiling was spent by a block
		// the ledger has applied. Rolling back to its producer cannot make it
		// spendable, so it is a bad input, not a provenance gap.
		spent, err := ls.replayRecoverySpentBy(
			pending.Input, pending.SpentCeiling,
		)
		if err != nil {
			return nil, false, fmt.Errorf(
				"lookup spent validation input %s: %w",
				pending.Input.String(),
				err,
			)
		}
		if spent {
			return nil, true, nil
		}
	}
	producerTx, err := ls.ledgerDB().GetTransactionByHash(
		context.Background(),
		pending.Input.Id().Bytes(),
		nil,
	)
	if err != nil {
		return nil, false, fmt.Errorf(
			"lookup producer tx %s: %w",
			pending.Input.Id().String(),
			err,
		)
	}
	if producerTx != nil && len(producerTx.BlockHash) > 0 {
		producerBlock, err := database.BlockByHash(
			context.Background(),
			ls.db,
			producerTx.BlockHash,
		)
		switch {
		case err == nil:
			if producerBlock.Slot >= pending.MaxSlot {
				return nil, false, nil
			}
			tx := ls.replayRecoveryResolveTxFromBlock(
				producerBlock,
				pending.Input.Id().Bytes(),
				chainIndex,
			)
			return &replayRecoveryResolvedProducer{
				Input:         pending.Input,
				ProducerTx:    producerTx,
				ProducerBlock: producerBlock,
				Tx:            tx,
				Strategy:      "metadata",
			}, false, nil
		case errors.Is(err, models.ErrBlockNotFound):
			// The transaction index names a producer block the block store
			// no longer holds, the same dangling reference a pruned prefix
			// leaves on a producer's parent. Fall through to the tx blob
			// and, failing that, report the input as unresolved so the
			// bounded fallback picks a retained anchor.
			if ls.config.Logger != nil {
				ls.config.Logger.Warn(
					"replay recovery producer block is missing from the local block store",
					"component",
					"ledger",
					"producer_tx_hash",
					hex.EncodeToString(producerTx.Hash),
					"producer_block_hash",
					hex.EncodeToString(producerTx.BlockHash),
					"producer_block_slot",
					producerTx.Slot,
				)
			}
		default:
			return nil, false, fmt.Errorf(
				"lookup producer block %x: %w",
				producerTx.BlockHash,
				err,
			)
		}
	}
	producerBlock, found, err := ls.replayRecoveryBlockFromTxBlob(
		pending.Input.Id().Bytes(),
	)
	if err != nil {
		return nil, false, err
	}
	if found {
		if producerBlock.Slot >= pending.MaxSlot {
			return nil, false, nil
		}
		tx := ls.replayRecoveryResolveTxFromBlock(
			producerBlock,
			pending.Input.Id().Bytes(),
			chainIndex,
		)
		return &replayRecoveryResolvedProducer{
			Input:         pending.Input,
			ProducerBlock: producerBlock,
			Tx:            tx,
			Strategy:      "tx-blob",
		}, false, nil
	}
	if chainIndex != nil {
		chainTx, ok := chainIndex.Txs[string(pending.Input.Id().Bytes())]
		if ok && chainTx.Block.Slot < pending.MaxSlot {
			return &replayRecoveryResolvedProducer{
				Input:         pending.Input,
				ProducerBlock: chainTx.Block,
				Tx:            chainTx.Tx,
				Strategy:      "chain-scan",
			}, false, nil
		}
	}
	return nil, false, nil
}

func (ls *LedgerState) replayRecoveryResolveTxFromBlock(
	block models.Block,
	txHash []byte,
	chainIndex *replayRecoveryChainIndex,
) lcommon.Transaction {
	if chainIndex != nil {
		chainTx, ok := chainIndex.Txs[string(txHash)]
		if ok && bytes.Equal(chainTx.Block.Hash, block.Hash) {
			return chainTx.Tx
		}
	}
	decodedBlock, err := block.Decode()
	if err != nil {
		ls.config.Logger.Debug(
			"skipping undecodable producer block during replay recovery",
			"component", "ledger",
			"block_slot", block.Slot,
			"block_hash", hex.EncodeToString(block.Hash),
			"error", err,
		)
		return nil
	}
	for _, tx := range decodedBlock.Transactions() {
		if bytes.Equal(tx.Hash().Bytes(), txHash) {
			return tx
		}
	}
	return nil
}

func (ls *LedgerState) replayRecoveryFallbackCandidate(
	failingPoint ocommon.Point,
	inputs []lcommon.TransactionInput,
) (*replayRecoveryCandidate, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	failingBlock, err := database.BlockByPoint(
		context.Background(),
		ls.db,
		failingPoint,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf(
			"lookup failing block %x at slot %d for replay fallback: %w",
			failingPoint.Hash,
			failingPoint.Slot,
			err,
		)
	}
	if failingBlock.ID <= database.BlockInitialIndex {
		return nil, nil
	}
	rewindBlocks := ls.SecurityParam()
	if rewindBlocks <= 0 {
		return nil, nil
	}
	targetIndex := database.BlockInitialIndex
	if failingBlock.ID > uint64(rewindBlocks) {
		targetIndex = failingBlock.ID - uint64(rewindBlocks)
	}
	// Anchor no higher than the durable applied floor. Only use the floor when
	// it belongs to the current primary chain; a stale fork floor must not be
	// used to roll the primary chain onto the abandoned branch.
	if floorIndex, ok, err := ls.durableAppliedFloorAnchorIndex(); err != nil {
		return nil, err
	} else if ok && floorIndex < targetIndex {
		targetIndex = floorIndex
	}
	anchorBlock, err := ls.ledgerDB().BlockByIndex(targetIndex, nil)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			// A pruned prefix can put the security-parameter target below
			// the retained block store. There is no safe local anchor to
			// return in that case; let the caller continue without replay
			// recovery rather than inventing a rollback point.
			return nil, nil
		}
		return nil, fmt.Errorf(
			"lookup replay fallback block %d: %w",
			targetIndex,
			err,
		)
	}
	rollbackPoint, err := ls.replayRecoveryParentPoint(anchorBlock)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			// The retained anchor itself has no retained parent. Without a
			// real parent point, rolling back would require guessing across
			// the retention or trust boundary.
			return nil, nil
		}
		return nil, err
	}
	return &replayRecoveryCandidate{
		Input:              inputs[0],
		ProducerBlock:      anchorBlock,
		RollbackPoint:      rollbackPoint,
		Strategy:           "security-param-fallback",
		ProducerUnresolved: true,
	}, nil
}

// durableAppliedFloorAnchorIndex returns the block index of the durable
// applied floor when that point is present on the current primary chain.
func (ls *LedgerState) durableAppliedFloorAnchorIndex() (uint64, bool, error) {
	floor, ok, err := ls.durableAppliedFloor()
	if err != nil || !ok {
		return 0, false, err
	}
	onChain, err := ls.primaryChainContainsPoint(context.Background(), floor)
	if err != nil || !onChain {
		return 0, false, err
	}
	floorBlock, err := database.BlockByPoint(context.Background(), ls.db, floor)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return floorBlock.ID, true, nil
}

func (ls *LedgerState) replayRecoveryBlockFromTxBlob(
	txHash []byte,
) (models.Block, bool, error) {
	txn := ls.db.BlobTxn(false)
	if txn == nil {
		return models.Block{}, false, nil
	}
	defer txn.Rollback() //nolint:errcheck
	// The store the transaction was opened on, not whichever is installed
	// now: the handle below only means anything to that store, and the
	// transaction's pin is what keeps it alive for this call. Reading
	// ls.db.Blob() separately could pair a handle from one installation with
	// a store from another across a concurrent SetBlobStore.
	blob := txn.BlobStore()
	if blob == nil || txn.Blob() == nil {
		return models.Block{}, false, nil
	}

	txData, err := blob.GetTx(txn.Blob(), txHash)
	if err != nil {
		if errors.Is(err, dbtypes.ErrBlobKeyNotFound) {
			return models.Block{}, false, nil
		}
		return models.Block{}, false, fmt.Errorf(
			"lookup tx blob %s: %w",
			hex.EncodeToString(txHash),
			err,
		)
	}

	var point ocommon.Point
	switch {
	case database.IsTxOffsetStorage(txData):
		offset, err := database.DecodeTxOffset(txData)
		if err != nil {
			return models.Block{}, false, fmt.Errorf(
				"decode tx offset for %s: %w",
				hex.EncodeToString(txHash),
				err,
			)
		}
		point = ocommon.NewPoint(offset.BlockSlot, offset.BlockHash[:])
	case database.IsTxCborPartsStorage(txData):
		parts, err := database.DecodeTxCborParts(txData)
		if err != nil {
			return models.Block{}, false, fmt.Errorf(
				"decode tx parts for %s: %w",
				hex.EncodeToString(txHash),
				err,
			)
		}
		point = ocommon.NewPoint(parts.BlockSlot, parts.BlockHash[:])
	default:
		return models.Block{}, false, nil
	}

	block, err := database.BlockByPoint(context.Background(), ls.db, point)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			// The tx blob offset names a block the block store no longer
			// holds. Report it as not found rather than as an error, so the
			// caller treats the input as unresolved.
			if ls.config.Logger != nil {
				ls.config.Logger.Warn(
					"replay recovery tx blob names a block missing from the local block store",
					"component",
					"ledger",
					"tx_hash",
					hex.EncodeToString(txHash),
					"block_slot",
					point.Slot,
					"block_hash",
					hex.EncodeToString(point.Hash),
				)
			}
			return models.Block{}, false, nil
		}
		return models.Block{}, false, fmt.Errorf(
			"lookup producer block from tx blob %s: %w",
			hex.EncodeToString(txHash),
			err,
		)
	}
	return block, true, nil
}

func (ls *LedgerState) replayRecoveryParentPoint(
	block models.Block,
) (ocommon.Point, error) {
	// The genesis predecessor is encoded as an all-zero hash, not an empty
	// one, so a length check alone lets the first block after genesis fall
	// through to a lookup for a block that cannot exist. Rolling back to
	// origin is what the callers already do with the zero point.
	if block.Slot == 0 || isGenesisPrevHash(block.PrevHash) {
		return ocommon.Point{}, nil
	}
	parentBlock, err := database.BlockByHash(
		context.Background(),
		ls.db,
		block.PrevHash,
	)
	if err != nil {
		return ocommon.Point{}, fmt.Errorf(
			"lookup parent block for replay recovery at slot %d: %w",
			block.Slot,
			err,
		)
	}
	return ocommon.NewPoint(parentBlock.Slot, parentBlock.Hash), nil
}

// isGenesisPrevHash reports whether a block's PrevHash refers to the genesis
// predecessor rather than to a stored block. Decoded blocks may carry no hash
// at all; forged blocks carry an all-zero Blake2b-256 hash. Any other length
// is malformed and is deliberately not treated as genesis, so it surfaces as a
// failed parent lookup rather than being silently rolled back to origin.
func isGenesisPrevHash(prevHash []byte) bool {
	if len(prevHash) == 0 {
		return true
	}
	if len(prevHash) != lcommon.Blake2b256Size {
		return false
	}
	for _, b := range prevHash {
		if b != 0 {
			return false
		}
	}
	return true
}
