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

package ledger

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"net"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	gleios "github.com/blinklabs-io/gouroboros/ledger/leios"
)

// ErrNilDecodedOutput is returned when a decoded UTxO output is nil.
var ErrNilDecodedOutput = errors.New("nil decoded output")

// ErrUtxoAlreadyConsumed is returned when a UTxO has been consumed by a pending transaction.
var ErrUtxoAlreadyConsumed = errors.New("UTxO already consumed")

// ErrNotImplemented marks LedgerView stubs that are not implemented yet.
var ErrNotImplemented = errors.New("not implemented")

// ErrLedgerViewStorageFault marks an error recorded by a boolean
// LedgerState predicate (IsStakeCredentialRegistered, IsPoolRegistered,
// IsRewardAccountRegistered, GovActionExists) when its underlying storage
// lookup fails for a reason other than "not found". gouroboros's
// common.LedgerState interface returns only a bool from these predicates, so
// a genuine storage fault (a timeout, a lost connection) cannot propagate
// through the interface and would otherwise silently become a false
// (unregistered/does-not-exist) verdict that the calling ledger rule cannot
// distinguish from the real thing. Every ValidateTxFunc/EvaluateTxFunc call
// site that builds a LedgerView must check storageFaultOrErr after the rule
// returns, and prefer this fault over whatever verdict the rule produced from
// the false negative.
var ErrLedgerViewStorageFault = errors.New("ledger view storage fault")

type LedgerView struct {
	ctx context.Context
	ls  *LedgerState
	txn ledgerdb.Txn
	// Committee proposal resolution must use the same immutable consensus
	// publication as the validation that owns this view.
	committeeEpoch       uint64
	committeePParams     lcommon.ProtocolParameters
	committeeStatePinned bool
	// intraBlockUtxos tracks outputs created by earlier transactions in the same block.
	intraBlockUtxos map[utxoref.Key]lcommon.Utxo
	// consumedUtxos tracks inputs consumed by pending mempool transactions.
	consumedUtxos map[utxoref.Key]struct{}
	// pendingState holds the pending or already selected transactions that
	// change ledger state beyond the UTxO set. validationState layers them
	// over this view; the view's own reads never consult it.
	pendingState *utxoref.StateOverlay
	// poolShareMu guards poolShare.
	poolShareMu sync.Mutex
	// poolShare keeps the committed pool histories the view's pool reads
	// take, for the later reads of its validation, when sharePoolHistory
	// set it. See poolHistoryShare.
	poolShare *poolHistoryShare
	// utxoMemoMu guards utxoMemo. Production views are built per transaction
	// or query and used from one goroutine; the lock keeps a future shared
	// view safe at negligible cost next to the database read it saves.
	utxoMemoMu sync.Mutex
	// utxoMemo caches successful UtxoById database resolutions for the
	// lifetime of this view. Era rules resolve the same input from several
	// independent call sites while validating one transaction (60 reads for
	// 4 distinct refs on a Preprod fixture). Misses, decode errors and
	// ErrNilDecodedOutput are never cached, and the memo is consulted only
	// after consumedUtxos and intraBlockUtxos, so an overlay entry added
	// between calls still takes precedence. Every caller shares the cached
	// Output and must not mutate it. Lazily allocated; never shared across
	// views.
	utxoMemo map[utxoref.Key]lcommon.Utxo
	// mirPendingMu guards mirPending.
	mirPendingMu sync.Mutex
	// mirPending holds what the MIR certificates stored from epochStartSlot
	// on have accumulated, built by the first MIR state query. A MIR
	// certificate is stored only after the transaction carrying it
	// validates, and every validation path builds one view per transaction,
	// so the stored set cannot change during a view's lifetime. A view that
	// outlives a MIR write would answer from stale totals. Never shared
	// across views.
	mirPending *mirPendingState
	// prefetchedUtxos holds the live UTxOs a block's transactions reference,
	// resolved with one batch query before the first transaction is
	// validated (see prefetchBlockUtxos). It is owned by block application,
	// shared read-only by that block's per-transaction views, and consulted
	// only after the overlays and the memo. Block application deletes a
	// transaction's inputs and collateral, including those of Dijkstra
	// sub-transactions, once that transaction is applied, so a later
	// transaction cannot be answered with an output that is already spent.
	// A miss falls through to the database read.
	prefetchedUtxos map[utxoref.Key]lcommon.Utxo
	// skipPhase2Validation is set for accepted block replay, where
	// the producer's isValid flag is authoritative for Phase-2 results.
	// Currently unreachable from production: ledgerProcessBlock's sole
	// caller (ledger/state.go) hardcodes skipPhase2Validation=false,
	// because Phase 2 always evaluates whenever per-tx validation runs at all.
	// Retained rather than deleted because it is a narrower, more targeted
	// mechanism than the coarse shouldValidateBlock=false gate TrustedReplay
	// currently uses to skip per-tx validation (phase 1 and phase 2 together):
	// a future TrustedReplay caller that wants phase-1 UTXO checks re-run while
	// still trusting the producer's isValid flag for phase 2 has this already
	// built, wired through every era's phase2ValidationSkipper call site, and
	// tested (TestLedgerViewSkipPhase2Validation and the per-era skip tests) --
	// only the production call site's hardcoded false needs to change to use
	// it.
	skipPhase2Validation bool
	// horizonAnchorSlot is the slot the era forecast horizon is measured
	// from when this view converts slots to time. Block application sets it
	// to the applied block's immediate predecessor, which is what the
	// reference implementation ticks from; the published tip trails that by
	// up to a whole block batch during replay. Zero leaves the published tip
	// in charge, which is correct for every caller with no applied block in
	// hand (mempool validation, standalone evaluation).
	horizonAnchorSlot uint64
	// forecastBasisSlot is the slot the ledger rules are validating at, set
	// by extendForecastFrom when forecastBasisSet is true. SlotToTime extends
	// the era history linearly past it, as cardano-ledger's
	// unsafeLinearExtendEpochInfo does for Alonzo's OutsideForecast check and
	// Plutus script contexts. Views without a basis stay bounded by the
	// forecast horizon.
	forecastBasisSlot uint64
	forecastBasisSet  bool
	// epochStartSlot is the current epoch's start slot, pinned from the same
	// snapshot pp was captured from at every real validation/evaluation call
	// site (see the pinCommitteeState call sites in state.go). IsVrfKeyInUse
	// reads this rather than calling ls.loadConsensusSnapshot() live: a
	// validation operation can run long enough that the writer publishes a
	// newer snapshot -- and therefore a new epoch boundary -- in the
	// meantime, which would let the deferral check for one certificate
	// disagree with the check for another certificate in the same
	// transaction or block, or with itself if IsVrfKeyInUse or
	// PoolCurrentState were called more than once against the same input.
	// This mirrors why syntheticV2CostModel below is pinned rather than
	// read live. Zero is a safe default for callers with no meaningful
	// current epoch (a bare view built outside real validation).
	epochStartSlot uint64
	// syntheticV2CostModel is pinned from the same snapshot pparams (pp) was
	// captured from -- see pinSyntheticV2CostModel and
	// SyntheticV2CostModelInEffect. It must not be re-read live from
	// ls.loadConsensusSnapshot() at query time: a validation operation can
	// run long enough (evaluating scripts) that the writer publishes a
	// newer snapshot in the meantime, which would let this disagree with pp
	// -- the exact protocol parameters this operation is actually
	// evaluating against.
	syntheticV2CostModel bool
	// byronParamsFromBlock is set for block application, where a Byron
	// block's rules must read the parameters its update state adopted for
	// the block's own epoch, passed as pparams. ByronProtocolParameters then
	// refuses rather than answer with the parameters adopted as of the tip,
	// which belong to an earlier epoch once a block crosses a boundary.
	byronParamsFromBlock bool
	// storageErr is the first non-not-found storage error observed by one of
	// this view's boolean LedgerState predicates. It is sticky: only the
	// first recorded error is kept, matching the single LedgerView built per
	// ValidateTxFunc/EvaluateTxFunc call. See ErrLedgerViewStorageFault.
	storageErr error
	// preverifiedSignatures is a transaction-bound result of parallel witness
	// verification during replay or live block application. Era validation still
	// runs the signature rule, including witness-presence and input-witness
	// checks, and the binding in gouroboros rejects a result for any other
	// transaction body or witness set.
	preverifiedSignatures *lcommon.PreverifiedSignatures
}

// PreverifiedSignatures exposes a transaction-bound signature result to the
// era validation composition. A nil result selects inline verification.
func (lv *LedgerView) PreverifiedSignatures() *lcommon.PreverifiedSignatures {
	return lv.preverifiedSignatures
}

// EvaluationContext returns the context governing this ledger operation.
func (lv *LedgerView) EvaluationContext() context.Context {
	if lv.ctx == nil {
		return context.Background()
	}
	return lv.ctx
}

// recordStorageErr records the first non-not-found error observed by a
// boolean LedgerState predicate on this view. Later calls are no-ops: the
// first fault is the one that could have skewed the earliest rule verdict,
// and every call site treats presence, not identity, as the signal.
func (lv *LedgerView) recordStorageErr(err error) {
	if lv.storageErr == nil {
		lv.storageErr = err
	}
}

func (lv *LedgerView) storageFault(format string, err error) error {
	wrapped := fmt.Errorf(format, err)
	lv.recordStorageErr(wrapped)
	return wrapped
}

// StorageErr returns the first non-not-found storage error recorded by a
// boolean LedgerState predicate on this view, or nil. A ValidateTxFunc or
// EvaluateTxFunc call site must prefer this over the rule's own return value
// -- see storageFaultOrErr.
func (lv *LedgerView) StorageErr() error {
	return lv.storageErr
}

// storageFaultOrErr returns lv's recorded storage fault, wrapped as
// ErrLedgerViewStorageFault, when one was recorded; otherwise it returns
// ruleErr unchanged. A LedgerView predicate that swallowed a genuine storage
// error into a false/not-found verdict already corrupted the rule's verdict
// by the time ValidateTxFunc/EvaluateTxFunc returns, so the fault always
// takes precedence over ruleErr -- including replacing a nil ruleErr, the
// case where the false negative caused the rule to wrongly accept.
func storageFaultOrErr(lv *LedgerView, ruleErr error) error {
	if lv == nil {
		return ruleErr
	}
	if faultErr := lv.StorageErr(); faultErr != nil {
		return fmt.Errorf("%w: %w", ErrLedgerViewStorageFault, faultErr)
	}
	return ruleErr
}

// pinSyntheticV2CostModel records whether the PlutusV2 cost model was still
// synthetic in the same snapshot pp (passed to ValidateTxFunc/EvaluateTxFunc
// alongside this view) was captured from. Every call site that pins
// committee state alongside pp also pins this.
func (lv *LedgerView) pinSyntheticV2CostModel(inEffect bool) *LedgerView {
	lv.syntheticV2CostModel = inEffect
	return lv
}

// extendForecastFrom makes SlotToTime extend the era history linearly past
// slot when the ledger is in the Alonzo era, and leaves it bounded otherwise.
// ledgerEraID is the ledger's era, whose rules the reference applies to every
// transaction it validates, not the era of the transaction's encoding.
//
// The era matters because the extended epoch info reaches the Plutus script
// context only in Alonzo. Its LEDGERS rule and mempool build every
// transaction's context through unsafeLinearExtendEpochInfo
// (Cardano.Ledger.Alonzo.Rules.Ledgers, Cardano.Ledger.Alonzo), while
// Babbage's LEDGERS rule, which Conway and Dijkstra reuse, and the shared
// mempool defaultApplyTxWithValidation pass the bounded HFC epoch info, so a
// validity bound past the horizon fails translation there
// (TimeTranslationPastHorizon) and the transaction is rejected. A bounded view
// rejects it here too.
func (lv *LedgerView) extendForecastFrom(
	ledgerEraID uint,
	slot uint64,
) *LedgerView {
	if ledgerEraID != alonzo.EraIdAlonzo {
		return lv
	}
	lv.forecastBasisSlot = slot
	lv.forecastBasisSet = true
	return lv
}

func (lv *LedgerView) pinCommitteeState(
	epoch uint64,
	pparams lcommon.ProtocolParameters,
) *LedgerView {
	lv.committeeEpoch = epoch
	lv.committeePParams = pparams
	lv.committeeStatePinned = true
	return lv
}

func (lv *LedgerView) SkipPhase2Validation() bool {
	return lv.skipPhase2Validation
}

// MinPoolMargin forwards the CIP-23 minimum pool margin from the underlying
// ledger state so that a *LedgerView (the value passed to ValidateTx*) satisfies
// the eras.MinPoolMarginProvider interface. Without this, the Dijkstra
// pool-margin-floor certificate rule would never see the configured floor.
func (lv *LedgerView) MinPoolMargin() *big.Rat {
	return lv.ls.MinPoolMargin()
}

// var _ eras.MinPoolMarginProvider = (*LedgerView)(nil) makes any future drift
// in the MinPoolMarginProvider method signature a compile error instead of a
// silent runtime no-op for the CIP-23 pool-margin-floor certificate rule.
var _ eras.MinPoolMarginProvider = (*LedgerView)(nil)

// SignatureResultCache forwards the underlying LedgerState's
// SignatureResultCache, so a *LedgerView satisfies
// eras.SignatureResultCacheProvider. Returns nil for a bare-constructed
// LedgerView with no ls (test-only).
func (lv *LedgerView) SignatureResultCache() *eras.SignatureResultCache {
	if lv.ls == nil {
		return nil
	}
	return lv.ls.SignatureResultCache()
}

var _ eras.SignatureResultCacheProvider = (*LedgerView)(nil)

// PlutusEvalContextCache forwards the underlying LedgerState's shared
// PlutusEvalContextCache so that a *LedgerView (the value passed to
// ValidateTx*/EvaluateTx*) satisfies eras.PlutusEvalContextCacheProvider.
// Returns nil for a bare-constructed LedgerView with no ls (test-only),
// which era script evaluation already treats as "no cache available".
func (lv *LedgerView) PlutusEvalContextCache() *eras.PlutusEvalContextCache {
	if lv.ls == nil {
		return nil
	}
	return lv.ls.PlutusEvalContextCache()
}

// var _ eras.PlutusEvalContextCacheProvider = (*LedgerView)(nil) makes any
// future drift in the PlutusEvalContextCacheProvider method signature a
// compile error instead of a silent fallback to uncached EvalContext
// construction.
var _ eras.PlutusEvalContextCacheProvider = (*LedgerView)(nil)

// Phase2ResultCache forwards the underlying LedgerState's Phase2ResultCache,
// so a *LedgerView satisfies eras.Phase2ResultCacheProvider. Returns nil for
// a bare-constructed LedgerView with no ls (test-only).
func (lv *LedgerView) Phase2ResultCache() *eras.Phase2ResultCache {
	if lv.ls == nil {
		return nil
	}
	return lv.ls.Phase2ResultCache()
}

var _ eras.Phase2ResultCacheProvider = (*LedgerView)(nil)

// mirPendingState is the move instantaneous rewards state the stored
// certificates of the current epoch have accumulated.
type mirPendingState struct {
	// credits holds the per-credential pending rewards, the reference's
	// iRReserves and iRTreasury.
	credits map[epochengine.MIRPendingKey]*big.Int
	// totals is the sum of credits per pot.
	totals [2]*big.Int
	// transfers is the net pot-to-pot transfer into each pot, the
	// reference's deltaReserves and deltaTreasury.
	transfers [2]*big.Int
}

// PendingInstantaneousRewards returns the instantaneous rewards pending for
// cred in the pot named by source (0 reserves, 1 treasury): the distributions
// committed earlier in the current epoch folded the way the reference folds
// them, or nil when there are none. From Alonzo a repeated distribution adds
// to the pending amount; before it the later one replaces it. The gouroboros
// DELEG rule reads it in both eras.
//
// The range is open-ended because a transaction's certificates are stored
// only after it validates and a rollback deletes them, so everything stored
// in the epoch precedes the transaction being validated.
func (lv *LedgerView) PendingInstantaneousRewards(
	source uint,
	cred lcommon.Credential,
) (*big.Int, error) {
	if cred.CredType > math.MaxUint8 {
		// No stored reward carries a tag this wide.
		return nil, nil
	}
	state, err := lv.mirPendingState()
	if err != nil {
		return nil, err
	}
	total, ok := state.credits[epochengine.MIRPendingKey{
		Pot:        source,
		Tag:        uint8(cred.CredType), // #nosec G115 -- bounded above
		Credential: string(cred.Credential[:]),
	}]
	if !ok {
		return nil, nil
	}
	return new(big.Int).Set(total), nil
}

// InstantaneousRewardsTotal returns the sum of the instantaneous rewards
// pending for stake credentials in the pot named by source, folded as
// PendingInstantaneousRewards folds them.
func (lv *LedgerView) InstantaneousRewardsTotal(
	source uint,
) (*big.Int, error) {
	if source > epochengine.MIRPotTreasury {
		return nil, fmt.Errorf("invalid MIR source pot: %d", source)
	}
	state, err := lv.mirPendingState()
	if err != nil {
		return nil, err
	}
	return new(big.Int).Set(state.totals[source]), nil
}

// InstantaneousPotTransfer returns the net pot-to-pot transfer pending into
// the pot named by source this epoch: positive for funds moved in from the
// opposite pot, negative for funds moved out. Transfers exist only from
// Alonzo.
func (lv *LedgerView) InstantaneousPotTransfer(
	source uint,
) (*big.Int, error) {
	if source > epochengine.MIRPotTreasury {
		return nil, fmt.Errorf("invalid MIR source pot: %d", source)
	}
	state, err := lv.mirPendingState()
	if err != nil {
		return nil, err
	}
	return new(big.Int).Set(state.transfers[source]), nil
}

func (lv *LedgerView) mirPendingState() (*mirPendingState, error) {
	lv.mirPendingMu.Lock()
	defer lv.mirPendingMu.Unlock()
	if lv.mirPending == nil {
		state, err := lv.loadMIRPending()
		if err != nil {
			return nil, err
		}
		lv.mirPending = state
	}
	return lv.mirPending, nil
}

// mirRewardsAdditive reports whether a repeated distribution to one
// credential adds to the pending amount (from Alonzo, Map.unionWith (<>))
// rather than replacing it (before, Map.union). The protocol parameters the
// view was pinned with decide it; a view without them falls back to the era
// of the epoch the view was pinned to, the same gate the epoch boundary
// applies. A typed-nil parameter pointer counts as absent: the era types'
// ProtocolMajorVersion dereferences its receiver. A view with neither fails
// closed: folding the wrong way accepts or rejects certificates the reference
// does not, so no default is assumed.
func (lv *LedgerView) mirRewardsAdditive() (bool, error) {
	if versioned, ok := lv.committeePParams.(interface {
		ProtocolMajorVersion() uint
	}); ok && !isNilPointer(versioned) {
		return lcommon.MirTransferAllowed(versioned.ProtocolMajorVersion()), nil
	}
	if lv.ls != nil {
		if epoch, err := lv.epochForSlot(lv.epochStartSlot); err == nil {
			return epoch.EraId >= alonzo.EraIdAlonzo, nil
		}
	}
	return false, errors.New(
		"MIR rewards fold is unknown: the view has no pinned protocol " +
			"parameters or epoch era",
	)
}

func isNilPointer(v any) bool {
	value := reflect.ValueOf(v)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

// loadMIRPending reads the MIR certificates stored in the current epoch once
// and folds them into per-credential rewards, per-pot totals and net pot
// transfers. Rewards without an amount carry no credential credit and are
// skipped.
func (lv *LedgerView) loadMIRPending() (*mirPendingState, error) {
	effects, err := lv.ledgerDB().GetMIRCertsInSlotRange(
		lv.EvaluationContext(), lv.epochStartSlot, math.MaxInt64, lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get MIR certs in slot range: %w", err)
	}
	additive, err := lv.mirRewardsAdditive()
	if err != nil {
		return nil, err
	}
	state := &mirPendingState{
		credits: make(map[epochengine.MIRPendingKey]*big.Int),
		totals:  [2]*big.Int{new(big.Int), new(big.Int)},
		transfers: [2]*big.Int{
			new(big.Int), new(big.Int),
		},
	}
	for _, effect := range effects {
		if effect.Pot > epochengine.MIRPotTreasury {
			return nil, fmt.Errorf("invalid MIR source pot: %d", effect.Pot)
		}
		if effect.OtherPot > 0 {
			amount := new(big.Int).SetUint64(effect.OtherPot)
			state.transfers[effect.Pot].Sub(state.transfers[effect.Pot], amount)
			state.transfers[1-effect.Pot].Add(
				state.transfers[1-effect.Pot], amount,
			)
			continue
		}
		for _, reward := range effect.Rewards {
			if reward.Amount == nil {
				continue
			}
			if _, err := lcommon.NewBlake2b224Checked(
				reward.Credential,
			); err != nil {
				return nil, fmt.Errorf("MIR reward credential: %w", err)
			}
			key := epochengine.MIRPendingKey{
				Pot:        effect.Pot,
				Tag:        reward.CredentialTag,
				Credential: string(reward.Credential),
			}
			total, ok := state.credits[key]
			switch {
			case !ok:
				state.credits[key] = new(big.Int).Set(reward.Amount)
				state.totals[effect.Pot].Add(
					state.totals[effect.Pot], reward.Amount,
				)
			case additive:
				total.Add(total, reward.Amount)
				state.totals[effect.Pot].Add(
					state.totals[effect.Pot], reward.Amount,
				)
			default:
				state.totals[effect.Pot].Sub(state.totals[effect.Pot], total)
				total.Set(reward.Amount)
				state.totals[effect.Pot].Add(
					state.totals[effect.Pot], reward.Amount,
				)
			}
		}
	}
	return state, nil
}

// The gouroboros DELEG rule discovers this capability with a runtime type
// assertion and, without it, rejects a negative delta an earlier transaction
// covers, so signature drift must fail to build.
var _ lcommon.PendingInstantaneousRewardsState = (*LedgerView)(nil)

// The Conway committee certificate and voter rules discover this capability
// with a runtime type assertion and fail closed when it misses, so signature
// drift would silently reject every transaction whose validation performs a
// committee credential lookup rather than fail to build.
//
// eras.CommitteeCredentialState has the same method set as gouroboros
// ledger/common.CommitteeCredentialState, so this also proves *LedgerView
// satisfies the upstream capability. Point it at the upstream type once the
// gouroboros pin exports it.
var (
	_ eras.CommitteeCredentialState = (*LedgerView)(nil)
	_ lcommon.CommitteeVotingState  = (*LedgerView)(nil)
)

// gouroboros ledger/common.CommitteeHotCredentialMembers is
// the optional plural capability that lets upstream committee-vote
// validation resolve every cold credential currently authorizing a shared
// hot credential, rather than the single arbitrary witness
// CommitteeHotCredentialMember can express. Without it, a vote cast under a
// hot credential two cold credentials share can be wrongly rejected as
// unknown when one sharer's authorization is touched by the same
// transaction and the singular fallback happened to report that one.
var _ lcommon.CommitteeHotCredentialMembers = (*LedgerView)(nil)

// Keep the optional Conway governance capability wired to the concrete view
// used for transaction validation. Without this interface, gouroboros falls
// back to weaker existence-only proposal ancestry checks.
var _ lcommon.GovPurposeRootsState = (*LedgerView)(nil)

// The Conway reward-withdrawal rule discovers this capability with a runtime
// type assertion on the *LedgerView passed to ValidateTx*. On protocol versions
// 10 and 11 a failed assertion rejects every affected withdrawal
// (DRepDelegationStateUnavailableError), so signature drift here is a
// consensus-level break. Make it a compile error instead.
var _ lcommon.DRepDelegationState = (*LedgerView)(nil)

// PPUP and MIR rules discover these optional capabilities through the
// transaction-scoped LedgerView passed to ValidateTx.
var (
	_ lcommon.GenesisDelegationState                    = (*LedgerView)(nil)
	_ lcommon.ClassicProtocolParameterUpdateWindowState = (*LedgerView)(nil)
)

// Byron redeem and bootstrap witness verification asserts this capability at
// runtime and fails the transaction when it is absent, so drift in
// ByronProtocolMagic would reject every Byron transaction carrying those
// witnesses rather than fail to build.
var _ eras.ByronProtocolMagicProvider = (*LedgerView)(nil)

// Byron minimum-fee and maximum-size validation read the adopted Byron
// protocol parameters through this capability. Pin it to the concrete
// validation view so interface drift fails at build time instead of disabling
// the rules.
var _ eras.ByronProtocolParametersProvider = (*LedgerView)(nil)

// UtxoValidateValueNotConservedUtxo discovers this capability with a runtime
// type assertion and, unlike the assertions above, degrades rather than fails
// when it misses: a failed assertion silently refunds a legacy stake
// deregistration at the current KeyDeposit instead of the deposit actually
// recorded at registration. Value conservation then passes on the wrong
// number for every credential registered under a different KeyDeposit, with
// no error anywhere. A missed assertion is therefore invisible at runtime,
// which is exactly why it has to be a compile error here.
var _ lcommon.StakeCredentialDepositState = (*LedgerView)(nil)

var (
	_ lcommon.DijkstraBlsProofDomainState     = (*LedgerView)(nil)
	_ lcommon.DijkstraBlsKeyEncodingState     = (*LedgerView)(nil)
	_ lcommon.DijkstraHeaderHashEncodingState = (*LedgerView)(nil)
)

// DijkstraBlsProofDomain returns the immutable pool-proof policy shared by
// block application, mempool validation, and transaction evaluation.
func (lv *LedgerView) DijkstraBlsProofDomain() lcommon.DijkstraBlsProofDomain {
	return lv.ls.config.DijkstraBlsProofDomain
}

// DijkstraBlsKeyEncoding returns the immutable pool-key encoding shared by
// block application, mempool validation, and transaction evaluation.
func (lv *LedgerView) DijkstraBlsKeyEncoding() lcommon.DijkstraBlsKeyEncoding {
	return lv.ls.config.DijkstraBlsKeyEncoding
}

// DijkstraHeaderHashEncoding returns the immutable header identity used by
// header validation and predecessor-link checks.
func (lv *LedgerView) DijkstraHeaderHashEncoding() lcommon.DijkstraHeaderHashEncoding {
	return lv.ls.config.DijkstraHeaderHashEncoding
}

func (lv *LedgerView) NetworkId() uint {
	if lv.ls.config.CardanoNodeConfig == nil {
		return 0
	}
	genesis := lv.ls.config.CardanoNodeConfig.ShelleyGenesis()
	if genesis == nil {
		// no config, definitely not mainnet
		return 0
	}
	networkName := genesis.NetworkId
	if networkName == "Mainnet" {
		return 1
	}
	return 0
}

func (lv *LedgerView) ByronProtocolMagic() (uint32, error) {
	return lv.ls.ByronProtocolMagic()
}

func (lv *LedgerView) ByronProtocolParameters() (
	*eras.ByronProtocolParameters,
	error,
) {
	if lv.byronParamsFromBlock {
		return nil, errByronBlockParamsNotPassed
	}
	return lv.ls.ByronProtocolParameters()
}

// errByronBlockParamsNotPassed reports a Byron block applied without its
// adopted protocol parameters.
var errByronBlockParamsNotPassed = errors.New(
	"byron block application must pass the block's adopted protocol parameters",
)

func (lv *LedgerView) UtxoById(
	utxoId lcommon.TransactionInput,
) (lcommon.Utxo, error) {
	key := utxoref.ForInput(utxoId)
	// Check consumed UTxOs first (spent by pending mempool TX)
	if lv.consumedUtxos != nil {
		if _, ok := lv.consumedUtxos[key]; ok {
			return lcommon.Utxo{}, fmt.Errorf(
				"utxo %s: %w",
				key,
				ErrUtxoAlreadyConsumed,
			)
		}
	}
	// Check intra-block/overlay UTxOs (outputs from earlier txs)
	if lv.intraBlockUtxos != nil {
		if utxo, ok := lv.intraBlockUtxos[key]; ok {
			return utxo, nil
		}
	}
	// Consult the memo only after both overlays, so an overlay entry added
	// between calls on this view still takes precedence. The memo shares
	// the same key as consumedUtxos/intraBlockUtxos, so no second key needs
	// to be computed here.
	lv.utxoMemoMu.Lock()
	if lv.utxoMemo != nil {
		if utxo, ok := lv.utxoMemo[key]; ok {
			lv.utxoMemoMu.Unlock()
			return utxo, nil
		}
	}
	lv.utxoMemoMu.Unlock()

	if utxo, ok := lv.prefetchedUtxos[key]; ok {
		return utxo, nil
	}

	lv.ls.utxoByRefReads.Add(1)
	utxo, err := lv.ls.utxoByRefForValidation(utxoId.Id().Bytes(),
		utxoId.Index(),
		lv.txn,
	)
	if err != nil {
		if !errors.Is(err, database.ErrUtxoNotFound) {
			lv.recordStorageErr(err)
		}
		// Not memoized: a ref that is missing now may resolve later.
		return lcommon.Utxo{}, err
	}
	tmpOutput, err := utxo.Decode()
	if err != nil {
		lv.recordStorageErr(err)
		return lcommon.Utxo{}, err
	}
	if tmpOutput == nil {
		err := fmt.Errorf(
			"decoded output is nil for utxo %s#%d: %w",
			utxoId.Id().String(),
			utxoId.Index(),
			ErrNilDecodedOutput,
		)
		lv.recordStorageErr(err)
		return lcommon.Utxo{}, err
	}
	result := lcommon.Utxo{
		Id:     utxoId,
		Output: tmpOutput,
	}
	lv.utxoMemoMu.Lock()
	if lv.utxoMemo == nil {
		lv.utxoMemo = make(map[utxoref.Key]lcommon.Utxo, 4)
	}
	lv.utxoMemo[key] = result
	lv.utxoMemoMu.Unlock()
	return result, nil
}

func (lv *LedgerView) PoolRegistration(
	pkh lcommon.PoolKeyHash,
) ([]lcommon.PoolRegistrationCertificate, error) {
	registrations, err := lv.ledgerDB().GetPoolRegistrations(pkh, lv.txn)
	if err != nil {
		return nil, lv.storageFault("get pool registrations: %w", err)
	}
	return registrations, nil
}

func (lv *LedgerView) StakeRegistration(
	stakingKey []byte,
) ([]lcommon.StakeRegistrationCertificate, error) {
	// stakingKey = lcommon.NewBlake2b224(stakingKey)
	registrations, err := lv.ledgerDB().GetStakeRegistrationsByCredential(
		0, stakingKey, lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get stake registrations: %w", err)
	}
	return registrations, nil
}

// StakeRegistrationByCredential returns stake registration certificates for the
// full stake credential identity, preserving key/script credential separation.
func (lv *LedgerView) StakeRegistrationByCredential(
	cred lcommon.Credential,
) ([]lcommon.StakeRegistrationCertificate, error) {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return nil, err
	}
	registrations, err := lv.ledgerDB().GetStakeRegistrationsByCredential(
		credentialTag,
		cred.Credential[:],
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get stake registrations: %w", err)
	}
	return registrations, nil
}

// validationState returns the state an era validator reads: the view itself,
// or the view with the pending transactions' withdrawals, certificates,
// deposits and proposals applied.
func (lv *LedgerView) validationState(
	resolve utxoref.ProtocolParametersResolver,
	generation uint64,
) (lcommon.LedgerState, error) {
	return lv.pendingState.View(lv, resolve, generation)
}

// IsStakeCredentialRegistered checks if a stake credential is currently registered
func (lv *LedgerView) IsStakeCredentialRegistered(
	cred lcommon.Credential,
) bool {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return false
	}
	account, err := lv.ledgerDB().GetAccountByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		false,
		lv.txn,
	)
	if err != nil {
		if !errors.Is(err, models.ErrAccountNotFound) {
			lv.ls.config.Logger.Error(
				"failed to get account for stake credential",
				"component", "ledger",
				"credential", cred.Hash().String(),
				"error", err,
			)
			lv.recordStorageErr(fmt.Errorf(
				"get account for stake credential %s: %w",
				cred.Hash().String(),
				err,
			))
		}
		return false
	}
	return account != nil && account.Active
}

// StakeCredentialDeposit returns the registration deposit currently held for
// a registered stake credential. The account lookup preserves the live
// registration semantics used by IsStakeCredentialRegistered, while the
// registration history carries the deposit actually paid rather than the
// current protocol-parameter value.
func (lv *LedgerView) StakeCredentialDeposit(
	cred lcommon.Credential,
) (*uint64, error) {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return nil, err
	}
	account, err := lv.ledgerDB().GetAccountByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		false,
		lv.txn,
	)
	if errors.Is(err, models.ErrAccountNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, lv.storageFault("get stake credential account: %w", err)
	}
	if account == nil || !account.Active {
		return nil, nil
	}
	history, err := lv.ledgerDB().GetAccountRegistrationHistoryByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		1,
		0,
		"desc",
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get stake registration history: %w", err)
	}
	importRegistration, err := lv.ledgerDB().
		GetAccountImportRegistrationByCredential(
			lv.EvaluationContext(),
			credentialTag,
			cred.Credential[:],
			lv.txn,
		)
	if err != nil {
		return nil, lv.storageFault("get imported stake registration: %w", err)
	}
	// The import baseline represents state after the snapshot point. Treat it
	// as the latest registration when no certificate history is newer, without
	// exposing a fabricated transaction through the public history API.
	if importRegistration != nil &&
		(len(history) == 0 || importRegistration.AddedSlot >= history[0].AddedSlot) {
		return importRegistration.Deposit, nil
	}
	if len(history) == 0 || history[0].Action != "registered" {
		return nil, nil
	}
	// A NULL deposit_amount reaches here as a nil Deposit and must stay nil:
	// the registration was ingested without a computable deposit, so the
	// recorded value is unknown and value conservation has to fall back to the
	// current KeyDeposit. A recorded zero is a non-nil zero and is returned as
	// an authoritative zero -- the devnet's "keyDeposit": 0 makes that the
	// normal case there, so the two must not be conflated.
	return history[0].Deposit, nil
}

// sharePoolHistory makes the view's pool reads share the committed pool
// histories they take, for a view that serves one transaction's validation
// and is then dropped: no block commits while it is in use, and a batch the
// set applies meanwhile makes the reads after it read the set again. See
// poolHistoryShare. A view kept across commits must not share them.
func (lv *LedgerView) sharePoolHistory() *LedgerView {
	lv.poolShareMu.Lock()
	defer lv.poolShareMu.Unlock()
	lv.poolShare = newPoolHistoryShare(lv.txn)
	return lv
}

// ledgerDB returns the ledger's LedgerDB for the view's reads. When the view
// shares pool histories, its pool reads in the view's transaction take them
// from its share.
func (lv *LedgerView) ledgerDB() ledgerdb.LedgerDB {
	db := lv.ls.ledgerDB()
	lv.poolShareMu.Lock()
	share := lv.poolShare
	lv.poolShareMu.Unlock()
	if share == nil {
		return db
	}
	s, ok := db.(stagingLedgerDB)
	if !ok {
		return db
	}
	s.poolShare = share
	return s
}

// PoolCurrentState returns the epoch-effective pool registration certificate
// and the epoch of any pending retirement for the given pool key hash. It reads
// the pool's stored current state, never its certificate history. The pending
// retirement is the newest retirement certificate in chain order, replaced by a
// later one whatever its epoch and cancelled by a later registration, as the
// POOL rule's psRetiring insert and delete do.
func (lv *LedgerView) PoolCurrentState(
	pkh lcommon.PoolKeyHash,
) (*lcommon.PoolRegistrationCertificate, *uint64, error) {
	status, err := lv.ledgerDB().GetPoolStatus(pkh, lv.txn)
	if err != nil {
		return nil, nil, lv.storageFault("get pool status: %w", err)
	}
	if !status.Active {
		return nil, nil, nil
	}
	var currentReg *lcommon.PoolRegistrationCertificate
	regs, err := lv.ledgerDB().GetPoolRegistrationsEffectiveForEpoch(
		[]lcommon.PoolKeyHash{pkh},
		lv.epochStartSlot,
		lv.committeeEpoch,
		math.MaxInt64,
		lv.txn,
	)
	if err != nil {
		return nil, nil, lv.storageFault(
			"get epoch-effective pool registration: %w", err,
		)
	}
	if len(regs) > 0 {
		currentReg, err = lv.poolStateCertificate(
			&models.Pool{PoolKeyHash: regs[0].PoolKeyHash}, &regs[0],
		)
		if err != nil {
			return nil, nil, lv.storageFault(
				"decode stored pool registration: %w", err,
			)
		}
	}
	return currentReg, status.RetirementEpoch, nil
}

// PoolPendingParameters returns the pool parameters registered for the pool
// but not yet in effect, or nil when there are none, satisfying gouroboros'
// optional common.PendingPoolParametersState capability.
//
// The pending parameters are the pool's newest registration in chain order,
// made after the epoch began on top of the epoch-effective registration that
// PoolCurrentState reports: a re-registration of a registered pool takes
// effect at the next epoch boundary, as the POOL rule's psFutureStakePoolParams
// insert does, and the local state query reports the same row as the future
// parameters. The Dijkstra needed-witness rule (poolOwnersWitnessRequired in
// cardano-ledger's Dijkstra UTxO module) compares a re-registration with these
// parameters, or with the current ones when none are pending, to exempt the
// owners from witnessing a BLS-key-only update. Without this capability
// gouroboros fails closed and requires the owners for every re-registration.
// It also fails closed, with an error that is not a storage fault, when the
// parameters the rule would compare with come from a row whose relay port or
// metadata presence is unknown (models.PoolRegistration.PresenceKnown).
func (lv *LedgerView) PoolPendingParameters(
	pkh lcommon.PoolKeyHash,
) (*lcommon.PoolRegistrationCertificate, error) {
	status, err := lv.ledgerDB().GetPoolStatus(pkh, lv.txn)
	if err != nil {
		return nil, lv.storageFault("get pool status: %w", err)
	}
	if !status.Active {
		return nil, nil
	}
	effective, err := lv.ledgerDB().GetPoolRegistrationsEffectiveForEpoch(
		[]lcommon.PoolKeyHash{pkh},
		lv.epochStartSlot,
		lv.committeeEpoch,
		math.MaxInt64,
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault(
			"get epoch-effective pool registration: %w", err,
		)
	}
	if len(effective) == 0 {
		return nil, nil
	}
	// GetPool reads the state this transaction sees, staged certificates
	// included; an as-of-slot read refuses while the block holds staged
	// changes.
	pool, err := lv.ledgerDB().GetPool(
		lv.EvaluationContext(), pkh, true, lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get latest pool registration: %w", err)
	}
	if pool == nil {
		return nil, nil
	}
	latest, _, _, ok := latestPoolRegistration(pool)
	// Registrations the set serves carry no row ID, and sameRegistrationRow
	// then compares content without the relays: a pool registered and
	// re-registered with other relays in one block has two rows it cannot
	// tell apart. The relays are compared too, so a pending relay change is
	// reported; rows equal in every compared parameter give the witness
	// rule the same verdict whichever one it reads. Rows are not treated as
	// one when either one's presence is unknown: a content comparison cannot
	// tell them apart then, as with a snapshot's current and staged rows at
	// one slot, and a known pending row must be the one compared. A single
	// row of unknown presence fails closed below whichever branch it takes.
	if !ok ||
		(sameRegistrationRow(latest, &effective[0]) &&
			samePoolRelays(latest.Relays, effective[0].Relays) &&
			latest.PresenceKnown() && effective[0].PresenceKnown()) ||
		latest.AddedSlot < lv.epochStartSlot {
		// The rule compares the certificate with the current parameters.
		if !effective[0].PresenceKnown() {
			return nil, poolPresenceUnknownError(pkh)
		}
		return nil, nil
	}
	if !latest.PresenceKnown() {
		return nil, poolPresenceUnknownError(pkh)
	}
	pending, err := lv.poolStateCertificate(
		&models.Pool{PoolKeyHash: pkh[:]}, latest,
	)
	if err != nil {
		return nil, lv.storageFault(
			"decode stored pending pool registration: %w", err,
		)
	}
	return pending, nil
}

// poolPresenceUnknownError reports that the parameters the owner-witness
// rule would compare with come from a row written before the presence
// migration that cannot tell a relay port 0 from no port, or metadata with an
// empty URL and an empty hash from none. The rebuilt parameters may then
// differ from the registered ones, so the comparison cannot be established
// from stored data. It is not a storage fault: gouroboros' rule treats any
// error as requiring the owner witnesses, which is the safe verdict.
func poolPresenceUnknownError(pkh lcommon.PoolKeyHash) error {
	return fmt.Errorf(
		"pool %x: stored parameters do not record relay port or metadata presence",
		pkh[:],
	)
}

// poolStateCertificate rebuilds a registration row as the pool parameters
// the ledger state holds, which name the reward account by its credential:
// the stored credential type is restored, as poolRegistrationCertificate
// keeps only the hash and gouroboros' owner-witness rule compares both. The
// row keeps no network id; every accepted registration names the node's
// network, which the POOL rule checks.
func (lv *LedgerView) poolStateCertificate(
	pool *models.Pool,
	reg *models.PoolRegistration,
) (*lcommon.PoolRegistrationCertificate, error) {
	cert, err := poolRegistrationCertificate(pool, reg)
	if err != nil {
		return nil, err
	}
	if err := cert.SetRewardAccountCredential(lcommon.Credential{
		CredType:   uint(reg.RewardAccountCredentialTag),
		Credential: lcommon.CredentialHash(cert.RewardAccount),
	}, lv.NetworkId()); err != nil {
		return nil, fmt.Errorf("pool reward account credential: %w", err)
	}
	return cert, nil
}

// samePoolRelays reports whether a and b list the same relays in the same
// order, as the ledger's relay sequence compares them.
func samePoolRelays(a, b []models.PoolRegistrationRelay) bool {
	return slices.EqualFunc(a, b, func(x, y models.PoolRegistrationRelay) bool {
		return ((x.Type == nil && y.Type == nil) ||
			(x.Type != nil && y.Type != nil && *x.Type == *y.Type)) &&
			x.Port == y.Port &&
			x.HasPort() == y.HasPort() &&
			x.Hostname == y.Hostname &&
			sameRelayIP(x.Ipv4, y.Ipv4) &&
			sameRelayIP(x.Ipv6, y.Ipv6)
	})
}

func sameRelayIP(a, b *net.IP) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// latestPoolRegistration selects the pool's most recent registration row,
// returning its slot and certificate ID alongside it.
func latestPoolRegistration(
	pool *models.Pool,
) (reg *models.PoolRegistration, slot uint64, certID uint, ok bool) {
	var latestIdx int
	var registrationIndex uint
	for i, candidate := range pool.Registration {
		// Use CertificateID for deterministic disambiguation when slots are equal
		if candidate.AddedSlot > slot ||
			(candidate.AddedSlot == slot && candidate.CertificateID > certID) ||
			(candidate.AddedSlot == slot && candidate.CertificateID == certID &&
				candidate.RegistrationIndex > registrationIndex) {
			slot = candidate.AddedSlot
			certID = candidate.CertificateID
			registrationIndex = candidate.RegistrationIndex
			latestIdx = i
		}
	}
	if len(pool.Registration) == 0 {
		return nil, 0, 0, false
	}
	return &pool.Registration[latestIdx], slot, certID, true
}

// PoolLatestEvents returns a pool's latest registration and the target epoch
// of its latest retirement certificate unless a later registration cancels
// it. The latest retirement is the one most recently added by (AddedSlot,
// CertificateID), not the largest epoch: a later retirement replaces the
// prior schedule even when it moves the target earlier.
func PoolLatestEvents(pool *models.Pool) (*models.PoolRegistration, *uint64) {
	latest, regSlot, regCertID, hasReg := latestPoolRegistration(pool)
	var pending *uint64
	var retIdx int
	var retSlot uint64
	var retCertID uint
	hasRet := false
	for i, r := range pool.Retirement {
		if !hasRet || r.AddedSlot > retSlot ||
			(r.AddedSlot == retSlot && r.CertificateID > retCertID) {
			retSlot, retCertID, retIdx, hasRet = r.AddedSlot, r.CertificateID, i, true
		}
	}
	superseded := hasReg &&
		(regSlot > retSlot || (regSlot == retSlot && regCertID > retCertID))
	if hasRet && !superseded {
		epoch := pool.Retirement[retIdx].Epoch
		pending = &epoch
	}
	return latest, pending
}

// poolRegistrationCertificate rebuilds the registration certificate from the
// pool row and one of its registration rows.
func poolRegistrationCertificate(
	pool *models.Pool,
	reg *models.PoolRegistration,
) (*lcommon.PoolRegistrationCertificate, error) {
	operator, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
	if err != nil {
		return nil, fmt.Errorf("pool current state operator: %w", err)
	}
	vrfKeyHash, err := lcommon.NewBlake2b256Checked(reg.VrfKeyHash)
	if err != nil {
		return nil, fmt.Errorf("pool current state VRF key hash: %w", err)
	}
	rewardAccount, err := lcommon.NewBlake2b224Checked(reg.RewardAccount)
	if err != nil {
		return nil, fmt.Errorf("pool current state reward account: %w", err)
	}
	cert := lcommon.PoolRegistrationCertificate{
		CertType:   uint(lcommon.CertificateTypePoolRegistration),
		Operator:   lcommon.PoolKeyHash(operator),
		VrfKeyHash: lcommon.VrfKeyHash(vrfKeyHash),
		Pledge:     uint64(reg.Pledge),
		Cost:       uint64(reg.Cost),
	}
	if reg.Margin != nil {
		cert.Margin = cbor.Rat{Rat: reg.Margin.Rat}
	}
	cert.RewardAccount = lcommon.AddrKeyHash(rewardAccount)
	for _, owner := range reg.Owners {
		ownerKeyHash, err := lcommon.NewBlake2b224Checked(owner.KeyHash)
		if err != nil {
			return nil, fmt.Errorf(
				"pool current state owner key hash: %w",
				err,
			)
		}
		cert.PoolOwners = append(
			cert.PoolOwners,
			lcommon.AddrKeyHash(ownerKeyHash),
		)
	}
	for _, relay := range reg.Relays {
		r := lcommon.PoolRelay{}
		if relay.Type != nil {
			r.Type = *relay.Type
		}
		// The ledger's port may be 0, so the stored presence flag, not the
		// value, tells a port 0 from none.
		if relay.HasPort() {
			port := uint32(relay.Port) // #nosec G115
			r.Port = &port
		}
		// A name relay always carries its hostname, which the ledger allows
		// to be empty. A row written before the relay-type migration has no
		// type and infers a name relay from a non-empty hostname:
		// SingleHostName with a port, else MultiHostName, which never carries
		// one (multi_host_name = (2, dns_name)). A SingleHostName with a null
		// port (port / nil) wrote the same untyped row, so PortPresenceKnown
		// reports that row as unknown.
		nameRelay := relay.Type != nil &&
			(*relay.Type == lcommon.PoolRelayTypeSingleHostName ||
				*relay.Type == lcommon.PoolRelayTypeMultiHostName)
		if nameRelay || relay.Hostname != "" {
			if relay.Type == nil {
				r.Type = lcommon.PoolRelayTypeSingleHostName
				if !relay.HasPort() {
					r.Type = lcommon.PoolRelayTypeMultiHostName
				}
			}
			hostname := relay.Hostname
			r.Hostname = &hostname
		} else if relay.Ipv4 != nil || relay.Ipv6 != nil {
			r.Type = lcommon.PoolRelayTypeSingleHostAddress
			r.Ipv4 = relay.Ipv4
			r.Ipv6 = relay.Ipv6
		}
		cert.Relays = append(cert.Relays, r)
	}
	// The ledger allows metadata with an empty URL and an empty hash, so
	// the stored presence flag, not the values, tells it from none.
	if reg.HasMetadata() {
		cert.PoolMetadata = &lcommon.PoolMetadata{
			Url:  reg.MetadataUrl,
			Hash: lcommon.PoolMetadataHash(reg.MetadataHash),
		}
	}
	return &cert, nil
}

// consensusSnapshot is the consensus view this view's transaction validates
// against: the one registered for a rollback-only validation transaction, so
// a fork candidate that crosses an epoch boundary is never checked against
// the incumbent chain's epoch cache, and the live one otherwise.
func (lv *LedgerView) consensusSnapshot() *consensusSnapshot {
	if snapshot := lv.ls.validationConsensus(lv.txn); snapshot != nil {
		return snapshot
	}
	return lv.ls.loadConsensusSnapshot()
}

// epochForSlot resolves slot against the epoch cache of consensusSnapshot.
func (lv *LedgerView) epochForSlot(slot uint64) (models.Epoch, error) {
	snapshot := lv.consensusSnapshot()
	if snapshot == nil {
		return models.Epoch{}, errors.New(
			"epoch cache snapshot not yet published",
		)
	}
	return epochForSlotInCache(snapshot.epochCache, slot)
}

// EpochForSlot returns the epoch containing the given slot, satisfying
// gouroboros' optional common.EpochState capability.
//
// Several ledger rules are expressed relative to the current epoch and degrade
// to a weaker check when the ledger state cannot supply one. Without this the
// pool-deposit decision cannot tell a retired pool from a registered one, so a
// registration for an already-retired pool is charged no deposit and the
// transaction fails value conservation by exactly that amount;
// the retirement-epoch bound on pool retirement certificates is
// skipped for the same reason.
func (lv *LedgerView) EpochForSlot(slot uint64) (uint64, error) {
	epoch, err := lv.epochForSlot(slot)
	if err != nil {
		return 0, err
	}
	return epoch.EpochId, nil
}

// A view that loses this capability does not fail: the retirement-epoch bound
// and the pool-deposit decision silently take their degraded paths.
var _ lcommon.EpochState = (*LedgerView)(nil)

func (lv *LedgerView) GenesisDelegateKeyHashes(
	slot uint64,
) ([]lcommon.Blake2b224, error) {
	return lv.ls.genesisDelegateKeyHashes(slot, lv.txn)
}

func (lv *LedgerView) GenesisDelegateForGenesisKey(
	genesisKeyHash lcommon.Blake2b224,
	slot uint64,
) (lcommon.Blake2b224, bool, error) {
	return lv.ls.genesisDelegateForGenesisKey(
		genesisKeyHash,
		slot,
		lv.txn,
	)
}

// The gouroboros DELEG rule discovers this capability with a runtime type
// assertion and rejects a genesis key delegation certificate as undecidable
// without it, so signature drift must fail to build.
var _ lcommon.GenesisDelegationRegistryState = (*LedgerView)(nil)

// CurrentGenesisDelegations returns the genesis delegation map in force at
// slot, one entry per genesis key in genesis key order.
func (lv *LedgerView) CurrentGenesisDelegations(
	slot uint64,
) ([]lcommon.GenesisDelegation, error) {
	state, err := lv.ls.genesisDelegState(slot, lv.txn)
	if err != nil {
		return nil, err
	}
	ret := make([]lcommon.GenesisDelegation, 0, len(state.Current))
	for genesisKey, pair := range state.Current {
		ret = append(ret, lcommon.GenesisDelegation{
			GenesisKeyHash:  genesisKey,
			DelegateKeyHash: pair.Delegate,
			VrfKeyHash:      pair.Vrf,
		})
	}
	slices.SortFunc(ret, func(a, b lcommon.GenesisDelegation) int {
		return bytes.Compare(a.GenesisKeyHash[:], b.GenesisKeyHash[:])
	})
	return ret, nil
}

// FutureGenesisDelegations returns the delegations certified in the last
// stability window that are not yet in force at slot, ordered by the slot
// they take effect and then by genesis key. A later certificate for the same
// genesis key in the same slot has already replaced the earlier one.
func (lv *LedgerView) FutureGenesisDelegations(
	slot uint64,
) ([]lcommon.GenesisDelegation, error) {
	state, err := lv.ls.genesisDelegState(slot, lv.txn)
	if err != nil {
		return nil, err
	}
	keys := make([]futureGenesisDelegKey, 0, len(state.Future))
	for key := range state.Future {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b futureGenesisDelegKey) int {
		if c := cmp.Compare(a.Slot, b.Slot); c != 0 {
			return c
		}
		return bytes.Compare(a.Genesis[:], b.Genesis[:])
	})
	ret := make([]lcommon.GenesisDelegation, 0, len(keys))
	for _, key := range keys {
		pair := state.Future[key]
		ret = append(ret, lcommon.GenesisDelegation{
			GenesisKeyHash:  key.Genesis,
			DelegateKeyHash: pair.Delegate,
			VrfKeyHash:      pair.Vrf,
		})
	}
	return ret, nil
}

// The gouroboros DELEG rule bounds a MIR certificate by the last stability
// window of its epoch through this capability and rejects it as undecidable
// without it, so signature drift must fail to build.
var _ lcommon.StabilityWindowState = (*LedgerView)(nil)

// NextEpochFirstSlot returns the first slot of the epoch after the one that
// contains slot, from the epoch cache, which holds Byron epochs too.
func (lv *LedgerView) NextEpochFirstSlot(slot uint64) (uint64, error) {
	epoch, err := lv.epochForSlot(slot)
	if err != nil {
		return 0, fmt.Errorf("epoch for slot %d: %w", slot, err)
	}
	length := uint64(epoch.LengthInSlots)
	if epoch.StartSlot > math.MaxUint64-length {
		return 0, errors.New("epoch end slot overflows")
	}
	return epoch.StartSlot + length, nil
}

// StabilityWindow returns the stability window in slots, ceil(3k/f), which
// every Shelley-family era takes from Shelley genesis.
func (lv *LedgerView) StabilityWindow() (uint64, error) {
	if lv.ls.config.CardanoNodeConfig == nil {
		return 0, errors.New("unable to get cardano node config")
	}
	return lv.ls.genesisDelegationWindow()
}

// The gouroboros DELEG rule bounds a MIR certificate by the pot net of what
// earlier certificates in the epoch moved through this capability and rejects
// it as undecidable without it, so signature drift must fail to build.
var _ lcommon.InstantaneousRewardsTotalsState = (*LedgerView)(nil)

func (lv *LedgerView) GenesisUpdateQuorum() (uint, error) {
	return lv.ls.GenesisUpdateQuorum()
}

func (lv *LedgerView) ProtocolParameterUpdateWindow(
	slot uint64,
) (uint64, uint64, error) {
	return lv.ls.ProtocolParameterUpdateWindow(slot)
}

// IsPoolRegistered checks if a pool is currently registered
func (lv *LedgerView) IsPoolRegistered(pkh lcommon.PoolKeyHash) bool {
	reg, _, err := lv.PoolCurrentState(pkh)
	if err != nil {
		// PoolCurrentState already converts models.ErrPoolNotFound into a
		// nil error, so any error reaching here is a genuine storage fault.
		lv.ls.config.Logger.Error(
			"failed to get pool",
			"component", "ledger",
			"pool_key_hash", pkh.String(),
			"error", err,
		)
		lv.recordStorageErr(fmt.Errorf(
			"get pool %s: %w",
			pkh.String(),
			err,
		))
		return false
	}
	return reg != nil
}

// IsVrfKeyInUse checks if a VRF key hash is registered by another pool.
// Returns (inUse, owningPoolId, error).
//
// A key is claimed by the registration effective as of the start of the
// current epoch, and also by a pool's latest deferred re-registration: that
// update is held until the next boundary (cardano-ledger's
// psFutureStakePoolParams) but its VRF key is already in psVRFKeyHashes, so
// another pool cannot register it. The pool's prior key stays reserved until
// the boundary. The effective owner is reported first. See GetPoolByVrfKeyHash.
// The epoch boundary used is lv.epochStartSlot, pinned once at view
// construction -- not re-read from the live consensus snapshot here, per
// epochStartSlot's field doc comment.
func (lv *LedgerView) IsVrfKeyInUse(
	vrfKeyHash lcommon.Blake2b256,
) (bool, lcommon.PoolKeyHash, error) {
	pool, err := lv.ledgerDB().GetPoolByVrfKeyHash(
		lv.EvaluationContext(),
		vrfKeyHash.Bytes(),
		lv.epochStartSlot,
		lv.txn,
	)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"get pool by VRF key hash: %w", err,
		)
	}
	if pool == nil {
		return lv.IsFutureVrfKeyInUse(vrfKeyHash)
	}
	poolKeyHash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"decode stored VRF key owner pool key hash: %w",
			err,
		)
	}
	return true, lcommon.PoolKeyHash(poolKeyHash), nil
}

// IsFutureVrfKeyInUse checks the VRF key retained by a pool's latest deferred
// parameter update in the view's current epoch.
func (lv *LedgerView) IsFutureVrfKeyInUse(
	vrfKeyHash lcommon.Blake2b256,
) (bool, lcommon.PoolKeyHash, error) {
	pool, err := lv.ledgerDB().GetFuturePoolByVrfKeyHash(
		lv.EvaluationContext(),
		vrfKeyHash.Bytes(),
		lv.epochStartSlot,
		lv.txn,
	)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"get future pool by VRF key hash: %w", err,
		)
	}
	if pool == nil {
		return false, lcommon.PoolKeyHash{}, nil
	}
	poolKeyHash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"decode stored future VRF key owner pool key hash: %w",
			err,
		)
	}
	return true, lcommon.PoolKeyHash(poolKeyHash), nil
}

// IsBlsKeyInUse reports whether an active or deferred pool registration
// claims the given BLS voting public key.
func (lv *LedgerView) IsBlsKeyInUse(
	publicKey []byte,
) (bool, lcommon.PoolKeyHash, error) {
	pool, err := lv.ledgerDB().GetPoolByLeiosKey(
		lv.EvaluationContext(),
		publicKey,
		lv.epochStartSlot,
		lv.txn,
	)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"get pool by BLS key: %w", err,
		)
	}
	if pool == nil {
		pool, err = lv.ledgerDB().GetFuturePoolByLeiosKey(
			lv.EvaluationContext(),
			publicKey,
			lv.epochStartSlot,
			lv.txn,
		)
		if err != nil {
			return false, lcommon.PoolKeyHash{}, lv.storageFault(
				"get future pool by BLS key: %w", err,
			)
		}
	}
	if pool == nil {
		return false, lcommon.PoolKeyHash{}, nil
	}
	poolKeyHash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
	if err != nil {
		return false, lcommon.PoolKeyHash{}, lv.storageFault(
			"decode stored BLS key owner pool key hash: %w", err,
		)
	}
	return true, lcommon.PoolKeyHash(poolKeyHash), nil
}

// SlotToTime returns the current time for a given slot based on known epochs.
//
// This is the converter transaction validation sees: the OutsideForecast rule
// and every Plutus script context convert the transaction's validity interval
// through it. The era history is measured from this view's horizon anchor, so
// a block being applied is judged against its own predecessor rather than a
// tip that has not been published yet. When the view has a forecast basis,
// slots past it are extended linearly as cardano-ledger does (see
// SlotTimeConverter.SlotToTimeExtendedFrom), so a validity bound past the
// forecast horizon still translates.
func (lv *LedgerView) SlotToTime(slot uint64) (time.Time, error) {
	if lv.forecastBasisSet {
		return lv.ls.SlotToTimeExtendedFrom(
			lv.horizonAnchorSlot,
			lv.forecastBasisSlot,
			slot,
		)
	}
	return lv.ls.SlotToTimeWithHorizonFrom(lv.horizonAnchorSlot, slot)
}

// TimeToSlot returns the slot number for a given time based on known epochs
func (lv *LedgerView) TimeToSlot(t time.Time) (uint64, error) {
	return lv.ls.TimeToSlot(t)
}

// CalculateRewards calculates rewards for the given stake keys.
// TODO: implement reward calculation. Requires reward formulas from the
// Cardano Shelley formal specification and integration with stake snapshots.
func (lv *LedgerView) CalculateRewards(
	adaPots lcommon.AdaPots,
	rewardSnapshot lcommon.RewardSnapshot,
	rewardParams lcommon.RewardParameters,
) (*lcommon.RewardCalculationResult, error) {
	return nil, ErrNotImplemented
}

// GetAdaPots returns the current Ada pots, or a zero AdaPots when they cannot
// be produced.
//
// It exists to satisfy common.RewardState, which gives it no way to report an
// error, so an unavailable value is indistinguishable here from genuinely
// zero pots. A storage fault is recorded on the view, so a caller that checks
// StorageErr after validation sees the fault rather than the verdict the zero
// pots produced. Every caller that can handle the difference must use
// GetAdaPotsWithError.
func (lv *LedgerView) GetAdaPots() lcommon.AdaPots {
	adaPots, err := lv.GetAdaPotsWithError()
	if err != nil {
		return lcommon.AdaPots{}
	}
	return adaPots
}

// GetAdaPotsWithError returns the current reserves and treasury from the
// network state. The rewards pot is not tracked and stays zero. A view with
// no database cannot answer and returns ErrNotImplemented.
func (lv *LedgerView) GetAdaPotsWithError() (lcommon.AdaPots, error) {
	if lv.ls == nil || lv.ls.db == nil {
		return lcommon.AdaPots{}, ErrNotImplemented
	}
	treasury, reserves, err := lv.ls.engine().ReadNetworkState(lv.txn)
	if err != nil {
		return lcommon.AdaPots{}, lv.storageFault("read ada pots: %w", err)
	}
	return lcommon.AdaPots{Reserves: reserves, Treasury: treasury}, nil
}

// GetRewardSnapshot returns the current reward snapshot.
// TODO: implement reward snapshot retrieval. Requires per-stake-credential
// reward tracking which is not yet stored in the database.
func (lv *LedgerView) GetRewardSnapshot(
	epoch uint64,
) (lcommon.RewardSnapshot, error) {
	return lcommon.RewardSnapshot{}, ErrNotImplemented
}

// UpdateAdaPots updates the Ada pots.
// TODO: implement Ada pots update. Requires Ada pots storage in the database.
func (lv *LedgerView) UpdateAdaPots(adaPots lcommon.AdaPots) error {
	return ErrNotImplemented
}

// IsRewardAccountRegistered checks if a reward account is registered
func (lv *LedgerView) IsRewardAccountRegistered(
	cred lcommon.Credential,
) bool {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return false
	}
	account, err := lv.ledgerDB().GetAccountByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		false,
		lv.txn,
	)
	if err != nil {
		if !errors.Is(err, models.ErrAccountNotFound) {
			lv.ls.config.Logger.Error(
				"failed to get account for reward account",
				"component", "ledger",
				"credential", cred.Hash().String(),
				"error", err,
			)
			lv.recordStorageErr(fmt.Errorf(
				"get account for reward account %s: %w",
				cred.Hash().String(),
				err,
			))
		}
		return false
	}
	return account != nil && account.Active
}

// RewardAccountBalance returns the current reward balance for a stake credential.
// Missing and inactive reward accounts are represented by a nil balance, as
// required by the gouroboros reward-state contract. A registered account with
// a zero balance returns a non-nil pointer to zero.
func (lv *LedgerView) RewardAccountBalance(
	cred lcommon.Credential,
) (*uint64, error) {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return nil, err
	}
	account, err := lv.ledgerDB().GetAccountByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		false,
		lv.txn,
	)
	if errors.Is(err, models.ErrAccountNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, lv.storageFault("get reward account: %w", err)
	}
	if account == nil {
		return nil, nil
	}
	pending, err := lv.ls.pendingRewardCredit(
		lv.txn, credentialTag, cred.Credential[:],
	)
	if err != nil {
		return nil, lv.storageFault("get pending reward credit: %w", err)
	}
	balance, overflow := epochengine.AddRewardUint64(uint64(account.Reward), pending)
	if overflow {
		return nil, lv.storageFault(
			"decode stored reward account balance: %w",
			errors.New("balance overflows uint64"),
		)
	}
	return &balance, nil
}

// CostModels returns which Plutus language versions have cost
// models defined in the current protocol parameters.
//
// NOTE: lcommon.CostModel is currently struct{} in gouroboros
// (a placeholder type). The returned map values carry no cost
// parameter data -- callers use map membership to check version
// availability. When gouroboros extends CostModel with real
// fields, this function should be updated to populate them
// from the raw []int64 cost parameters.
//
// Map keys use PlutusLanguage encoding: PlutusV1=1, PlutusV2=2,
// PlutusV3=3, corresponding to cost model map keys 0, 1, 2.
func (lv *LedgerView) CostModels() map[lcommon.PlutusLanguage]lcommon.CostModel {
	pp := lv.ls.GetCurrentPParams()
	if pp == nil {
		return map[lcommon.PlutusLanguage]lcommon.CostModel{}
	}
	return extractCostModelsFromPParams(pp)
}

// SyntheticV2CostModelInEffect reports whether the PlutusV2 cost model
// currently in force is still HardForkBabbage's fabricated default rather
// than real governance/protocol-update data -- see
// LedgerState.syntheticV2CostModel. ledger/eras validation code (which cannot
// import this package) type-asserts its lcommon.LedgerState parameter against a
// locally declared interface with this exact method signature to reach it
// without a package cycle.
//
// Returns the value pinSyntheticV2CostModel recorded, not a live read of
// ls.loadConsensusSnapshot() -- see syntheticV2CostModel's field doc
// comment for why a live read would be unsound here. A *LedgerView this
// wasn't called on (e.g. a test constructing one directly) reports false,
// matching the field's zero value.
func (lv *LedgerView) SyntheticV2CostModelInEffect() bool {
	return lv.syntheticV2CostModel
}

// costModelsProvider is an optional interface implemented by
// era-specific protocol parameter types that expose raw cost
// model data as map[uint][]int64.
type costModelsProvider interface {
	GetCostModels() map[uint][]int64
}

// extractCostModelsFromPParams returns which Plutus language
// versions are present in the protocol parameters.
//
// It first tries the costModelsProvider interface, then falls
// back to type-asserting concrete era types. The raw []int64
// values are not stored in the returned CostModel because the
// upstream type is currently struct{}. When gouroboros adds
// fields to CostModel, populate them here from rawModels.
func extractCostModelsFromPParams(
	pp lcommon.ProtocolParameters,
) map[lcommon.PlutusLanguage]lcommon.CostModel {
	if pp == nil {
		return map[lcommon.PlutusLanguage]lcommon.CostModel{}
	}
	rawModels := extractRawCostModels(pp)
	if rawModels == nil {
		return map[lcommon.PlutusLanguage]lcommon.CostModel{}
	}
	result := make(
		map[lcommon.PlutusLanguage]lcommon.CostModel,
		len(rawModels),
	)
	for version := range rawModels {
		if version > 2 {
			continue
		}
		//nolint:gosec
		plutusLang := lcommon.PlutusLanguage(version + 1)
		// TODO: populate CostModel with rawModels[version]
		// when gouroboros extends the type beyond struct{}.
		result[plutusLang] = lcommon.CostModel{}
	}
	return result
}

// extractRawCostModels retrieves the raw cost model data from
// protocol parameters. It tries the costModelsProvider interface
// first, then falls back to type assertions for known era types.
//
// A concrete-typed nil (pp holding e.g. a nil *conway.ConwayProtocolParameters)
// still matches its type's case below; every case guards against nil before
// dereferencing, matching withoutSyntheticV2CostModel's identical guard.
func extractRawCostModels(
	pp lcommon.ProtocolParameters,
) map[uint][]int64 {
	if pp == nil {
		return nil
	}
	// Prefer the interface if the type implements it.
	if provider, ok := pp.(costModelsProvider); ok {
		return provider.GetCostModels()
	}
	// Fall back to concrete era type assertions.
	switch p := pp.(type) {
	case *alonzo.AlonzoProtocolParameters:
		if p == nil {
			return nil
		}
		return p.CostModels
	case *babbage.BabbageProtocolParameters:
		if p == nil {
			return nil
		}
		return p.CostModels
	case *conway.ConwayProtocolParameters:
		if p == nil {
			return nil
		}
		return p.CostModels
	case *dijkstra.DijkstraProtocolParameters:
		if p == nil {
			return nil
		}
		return p.CostModels
	default:
		return nil
	}
}

// withoutSyntheticV2CostModel returns pp unchanged unless synthetic is true,
// in which case it returns a shallow copy with the PlutusV2 cost model (map
// key 1) removed.
//
// See LedgerState.syntheticV2CostModel: the real
// struct backing pp always carries HardForkBabbage's fabricated PlutusV2
// cost model once real data hasn't yet replaced it, because internal script
// validation needs it (a real V2 script can arrive before a real update
// does). This is called only at the LocalStateQuery reply boundary, so a
// caller asking "what are the current protocol parameters" sees only what
// the chain has actually committed to -- matching what a real cardano-node
// reports during the same window -- without touching the live struct
// internal validation still reads.
//
// The shallow copy (`modified := *p`) is safe: it produces a new struct
// value referencing the original's other fields, then replaces only
// CostModels with a freshly built map, so the original -- still reachable
// from ls.currentPParams / the published snapshot -- is never mutated.
//
// logger receives a warning when synthetic is true but pp's concrete type
// matches none of the cases below: unlike every other branch, that combination
// returns pp unfiltered, silently reintroducing the extra PlutusV2 cost model
// in the reply for a future era type
// this switch hasn't been taught yet. logger may be nil (e.g. in tests that
// don't care about this diagnostic).
func withoutSyntheticV2CostModel(
	pp lcommon.ProtocolParameters,
	synthetic bool,
	logger *slog.Logger,
) lcommon.ProtocolParameters {
	if !synthetic {
		return pp
	}
	// A concrete-typed nil (pp holding e.g. a nil *conway.ConwayProtocolParameters)
	// still matches its type's case below; guard every case before
	// dereferencing rather than relying on the interface-level pp == nil
	// check callers already do elsewhere in this file.
	switch p := pp.(type) {
	case *alonzo.AlonzoProtocolParameters:
		if p == nil {
			return pp
		}
		modified := *p
		modified.CostModels = withoutV2CostModelKey(p.CostModels)
		return &modified
	case *babbage.BabbageProtocolParameters:
		if p == nil {
			return pp
		}
		modified := *p
		modified.CostModels = withoutV2CostModelKey(p.CostModels)
		return &modified
	case *conway.ConwayProtocolParameters:
		if p == nil {
			return pp
		}
		modified := *p
		modified.CostModels = withoutV2CostModelKey(p.CostModels)
		return &modified
	case *dijkstra.DijkstraProtocolParameters:
		if p == nil {
			return pp
		}
		modified := *p
		modified.CostModels = withoutV2CostModelKey(p.CostModels)
		return &modified
	default:
		if logger != nil {
			logger.Warn(
				"synthetic PlutusV2 cost model filter does not recognize this protocol-parameters type; returning it unfiltered",
				"component", "ledger",
				"type", fmt.Sprintf("%T", pp),
			)
		}
		return pp
	}
}

// withoutV2CostModelKey returns a new map holding every entry of m except
// the PlutusV2 key (1).
func withoutV2CostModelKey(
	m map[uint][]int64,
) map[uint][]int64 {
	if m == nil {
		return nil
	}
	out := make(map[uint][]int64, len(m))
	for k, v := range m {
		if k == 1 {
			continue
		}
		out[k] = v
	}
	return out
}

// CommitteeStateAvailable reports whether this view can authoritatively answer
// committee credential queries for its snapshot.
//
// Persisted history establishes authority even after every member is removed.
// An explicitly empty Conway genesis committee is also authoritative, though
// genesis initialization has no members to persist. Without either source,
// an empty store alone cannot establish non-membership.
func (lv *LedgerView) CommitteeStateAvailable() (bool, error) {
	if lv == nil || lv.ls == nil || lv.ls.db == nil {
		return false, nil
	}
	// Include-deleted rather than the seated set, so an authoritatively empty
	// committee after a NoConfidence enactment still reports available.
	// GetCommitteeAuthorizedCount is not a substitute for either: it counts
	// only members with a hot key, so a seated committee that has authorized
	// no hot keys would report zero.
	members, err := lv.ledgerDB().GetCommitteeMembersIncludeDeleted(
		lv.EvaluationContext(),
		lv.txn,
	)
	if err != nil {
		return false, lv.storageFault("get committee members: %w", err)
	}
	if len(members) > 0 {
		return true, nil
	}
	if cfg := lv.ls.config.CardanoNodeConfig; cfg != nil {
		genesis := cfg.ConwayGenesis()
		return genesis != nil && len(genesis.Committee.Members) == 0, nil
	}
	return false, nil
}

// CommitteeMember preserves the legacy hash-only contract. It returns nil
// when key and script credentials with the same hash are both members rather
// than choosing one by iteration order.
func (lv *LedgerView) CommitteeMember(
	coldKey lcommon.Blake2b224,
) (*lcommon.CommitteeMember, error) {
	keyCredential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: coldKey,
	}
	keyMember, err := lv.legacyCommitteeCredentialMember(keyCredential)
	if err != nil {
		return nil, err
	}
	if keyMember == nil {
		keyMember, err = lv.proposedCommitteeMember(keyCredential)
		if err != nil {
			return nil, err
		}
	}
	scriptCredential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: coldKey,
	}
	scriptMember, err := lv.legacyCommitteeCredentialMember(scriptCredential)
	if err != nil {
		return nil, err
	}
	if scriptMember == nil {
		scriptMember, err = lv.proposedCommitteeMember(scriptCredential)
		if err != nil {
			return nil, err
		}
	}
	if keyMember != nil && scriptMember != nil {
		return nil, nil
	}
	if keyMember != nil {
		return keyMember, nil
	}
	return scriptMember, nil
}

// legacyCommitteeCredentialMember returns the first seated term for a tagged
// credential. The hash-only CommitteeMember API must preserve this behavior;
// successor resolution belongs only to CommitteeCredentialMember.
func (lv *LedgerView) legacyCommitteeCredentialMember(
	coldCredential lcommon.Credential,
) (*lcommon.CommitteeMember, error) {
	coldTag, err := models.CredentialTagFromUint(coldCredential.CredType)
	if err != nil {
		return nil, fmt.Errorf("invalid committee cold credential: %w", err)
	}
	dbMembers, err := lv.ledgerDB().
		GetCommitteeMembers(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return nil, lv.storageFault("get committee members: %w", err)
	}
	for _, found := range dbMembers {
		if found == nil {
			continue
		}
		storedCold, err := lv.decodeStoredCommitteeCredential(
			"cold", found.ColdCredentialTag, found.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		if storedCold.CredType != uint(coldTag) ||
			storedCold.Credential != coldCredential.Credential {
			continue
		}
		member := &lcommon.CommitteeMember{
			ColdKey:     coldCredential.Credential,
			ExpiryEpoch: found.ExpiresEpoch,
		}
		if err := lv.populateCommitteeMemberStatus(
			coldCredential, found.TermStartSlot, member,
		); err != nil {
			return nil, err
		}
		return member, nil
	}
	return nil, nil
}

// CommitteeCredentialMember resolves a committee member by full tagged cold
// credential identity: its latest seated term, or else a potential future
// member that a pending UpdateCommittee proposal would add.
//
// A seated member's resignation stays in force for as long as it is seated,
// even while a pending proposal would re-elect it: cardano-ledger keeps a
// seated member's committee state across every epoch boundary, and GOVCERT
// rejects any further certificate from a resigned cold credential
// (ConwayCommitteeHasPreviouslyResigned).
func (lv *LedgerView) CommitteeCredentialMember(
	coldCredential lcommon.Credential,
) (*lcommon.CommitteeMember, error) {
	coldTag, err := models.CredentialTagFromUint(coldCredential.CredType)
	if err != nil {
		return nil, fmt.Errorf("invalid committee cold credential: %w", err)
	}
	dbMembers, err := lv.ledgerDB().
		GetCommitteeMembers(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return nil, lv.storageFault("get committee members: %w", err)
	}
	var found *models.CommitteeMember
	for _, member := range dbMembers {
		if member == nil {
			continue
		}
		storedCold, err := lv.decodeStoredCommitteeCredential(
			"cold", member.ColdCredentialTag, member.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		if storedCold.CredType == uint(coldTag) &&
			storedCold.Credential == coldCredential.Credential {
			if found == nil || member.TermStartSlot > found.TermStartSlot ||
				(member.TermStartSlot == found.TermStartSlot && member.AddedSlot > found.AddedSlot) ||
				(member.TermStartSlot == found.TermStartSlot && member.AddedSlot == found.AddedSlot && member.ID > found.ID) {
				found = member
			}
		}
	}
	if found == nil {
		return lv.proposedCommitteeMember(coldCredential)
	}
	member := &lcommon.CommitteeMember{
		ColdKey:     coldCredential.Credential,
		ExpiryEpoch: found.ExpiresEpoch,
	}
	if err := lv.populateCommitteeMemberStatus(
		coldCredential,
		found.TermStartSlot,
		member,
	); err != nil {
		return nil, err
	}
	return member, nil
}

// populateCommitteeMemberStatus fills in resignation and hot-key authorization
// from the certificates recorded at or after windowStartSlot, the first slot
// from which cardano-ledger still holds this credential's committee state. A
// resignation ends the credential's certificates within that window, so it
// takes precedence over any authorization.
func (lv *LedgerView) populateCommitteeMemberStatus(
	coldCredential lcommon.Credential,
	windowStartSlot uint64,
	member *lcommon.CommitteeMember,
) error {
	coldTag, err := models.CredentialTagFromUint(coldCredential.CredType)
	if err != nil {
		return fmt.Errorf("invalid committee cold credential: %w", err)
	}
	resigned, err := lv.ledgerDB().IsCommitteeMemberResigned(
		lv.EvaluationContext(),
		coldTag,
		coldCredential.Credential[:],
		windowStartSlot,
		lv.txn,
	)
	if err != nil {
		return lv.storageFault("check committee member resignation: %w", err)
	}
	member.Resigned = resigned
	if resigned {
		return nil
	}
	authorization, err := lv.ledgerDB().GetCommitteeMember(
		lv.EvaluationContext(),
		coldTag,
		coldCredential.Credential[:],
		windowStartSlot,
		lv.txn,
	)
	if err != nil && !errors.Is(err, models.ErrCommitteeMemberNotFound) {
		return lv.storageFault("get committee hot credential: %w", err)
	}
	if authorization != nil {
		_, hotCredential, err := lv.decodeStoredCommitteeAuthorization(
			authorization,
		)
		if err != nil {
			return err
		}
		member.HotKey = &hotCredential.Credential
	}
	return nil
}

func (lv *LedgerView) proposedCommitteeMember(
	coldCredential lcommon.Credential,
) (*lcommon.CommitteeMember, error) {
	_, pparams := lv.committeeSnapshot()
	// GOVCERT's isPotentialFutureMember reads the whole proposals set, which
	// keeps an expired UpdateCommittee until the boundary that drops it.
	proposals, err := lv.ledgerDB().GetGovernanceProposalSet(
		lv.EvaluationContext(),
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get governance proposal set: %w", err)
	}
	// NoConfidence and UpdateCommittee chain off the same committee root, so
	// the root must be the latest enacted member of the pair. Querying only
	// UpdateCommittee returns a stale root once a NoConfidence is enacted,
	// which drops every pending member chained off it.
	root, err := lv.ledgerDB().GetLastEnactedGovernanceProposal(
		lv.EvaluationContext(),
		governancePurposeActionTypes(
			uint8(lcommon.GovActionTypeUpdateCommittee),
		),
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get committee proposal root: %w", err)
	}
	member, termStart, err := governance.ResolveCommitteeProposal(
		proposals, root, coldCredential, pparams,
	)
	if err != nil {
		return nil, lv.storageFault(
			"decode stored committee proposal: %w", err,
		)
	}
	if member != nil {
		// A credential that is not seated holds committee state only for the
		// current epoch: cardano-ledger drops it at every boundary (Conway
		// EPOCH, updateCommitteeState), including a resignation.
		if err := lv.populateCommitteeMemberStatus(
			coldCredential,
			max(termStart, lv.epochStartSlot),
			member,
		); err != nil {
			return nil, err
		}
	}
	return member, nil
}

func (lv *LedgerView) committeeSnapshot() (
	uint64,
	lcommon.ProtocolParameters,
) {
	if lv.committeeStatePinned {
		return lv.committeeEpoch, lv.committeePParams
	}
	state := lv.consensusSnapshot()
	return state.currentEpoch.EpochId, state.currentPParams
}

// CommitteeHotCredentialMember resolves a committee authorization by exact
// tagged hot credential identity, preferring a seated member.
//
// Deliberately not filtered by term expiry. The Conway GOV rule resolves a
// committee voter against the authorization map, which excludes only resigned
// members, and its protocol-version-11 elected-voter gate intersects committee
// membership by cold credential alone. Expiry is applied later, in the RATIFY
// tally and in the committeeMinSize active count, so skipping an expired
// member here would raise UnknownVoterError on a vote cardano-ledger accepts.
// A resigned member is excluded, matching the upstream authorization set.
//
// A cold credential that is not seated authorizes a hot credential only for
// the rest of the epoch its authorization was recorded in; see
// committeeHotAuthorizations.
func (lv *LedgerView) CommitteeHotCredentialMember(
	hotCredential lcommon.Credential,
) (*lcommon.CommitteeMember, error) {
	authorizations, err := lv.committeeHotAuthorizations(hotCredential, true)
	if err != nil || len(authorizations) == 0 {
		return nil, err
	}
	return authorizations[0].member, nil
}

// CommitteeHotCredentialMembers returns every current cold-credential
// authorization for this exact tagged hot credential. The Conway certificate
// overlay uses the full set when same-transaction certificates move one shared
// hot credential without invalidating another cold credential's authorization.
func (lv *LedgerView) CommitteeHotCredentialMembers(
	hotCredential lcommon.Credential,
) ([]*lcommon.CommitteeMember, error) {
	authorizations, err := lv.committeeHotAuthorizations(hotCredential, false)
	if err != nil {
		return nil, err
	}
	members := make([]*lcommon.CommitteeMember, 0, len(authorizations))
	for _, authorization := range authorizations {
		members = append(members, authorization.member)
	}
	return members, nil
}

// CommitteeHotCredentialColdCredentials returns every cold credential whose
// committee state currently authorizes this exact tagged hot credential,
// seated or not and regardless of expiry, omitting resigned members. It
// implements the lookup half of gOuroboros common.CommitteeVotingState; the
// PV11 elected-voter rule applies the enacted-committee filter through
// CommitteeCredentialIsElected.
func (lv *LedgerView) CommitteeHotCredentialColdCredentials(
	hotCredential lcommon.Credential,
) ([]lcommon.Credential, error) {
	authorizations, err := lv.committeeHotAuthorizations(hotCredential, false)
	if err != nil {
		return nil, err
	}
	ret := make([]lcommon.Credential, 0, len(authorizations))
	for _, authorization := range authorizations {
		ret = append(ret, authorization.cold)
	}
	return ret, nil
}

type committeeHotAuthorization struct {
	cold   lcommon.Credential
	member *lcommon.CommitteeMember
}

func (lv *LedgerView) decodeStoredCommitteeCredential(
	role string,
	tag uint8,
	hash []byte,
) (lcommon.Credential, error) {
	if _, err := models.CredentialTagFromUint(uint(tag)); err != nil {
		return lcommon.Credential{}, lv.storageFault(
			"decode stored committee "+role+" credential: %w",
			fmt.Errorf("credential tag: %w", err),
		)
	}
	checked, err := lcommon.NewBlake2b224Checked(hash)
	if err != nil {
		return lcommon.Credential{}, lv.storageFault(
			"decode stored committee "+role+" credential: %w",
			fmt.Errorf("credential hash: %w", err),
		)
	}
	return lcommon.Credential{
		CredType:   uint(tag),
		Credential: checked,
	}, nil
}

func (lv *LedgerView) decodeStoredCommitteeAuthorization(
	authorization *models.AuthCommitteeHot,
) (lcommon.Credential, lcommon.Credential, error) {
	cold, err := lv.decodeStoredCommitteeCredential(
		"cold", authorization.ColdCredentialTag, authorization.ColdCredential,
	)
	if err != nil {
		return lcommon.Credential{}, lcommon.Credential{}, err
	}
	hot, err := lv.decodeStoredCommitteeCredential(
		"hot", authorization.HotCredentialTag, authorization.HotCredential,
	)
	if err != nil {
		return lcommon.Credential{}, lcommon.Credential{}, err
	}
	return cold, hot, nil
}

// committeeHotAuthorizations returns the cold credentials whose committee
// state currently authorizes hotCredential, seated members first.
//
// cardano-ledger keeps one csCommitteeCreds entry per cold credential and, at
// every epoch boundary, replaces the map with its intersection with the
// enacted committee (Conway EPOCH, updateCommitteeState). A seated member's
// entry is its latest certificate of the current term. A cold credential that
// is not seated has an entry only because GOVCERT accepted a certificate
// naming a pending UpdateCommittee member, and that entry is dropped at the
// next boundary. Its authorization therefore counts only when it was recorded
// at or after the current epoch's first slot and no resignation followed it.
func (lv *LedgerView) committeeHotAuthorizations(
	hotCredential lcommon.Credential,
	firstOnly bool,
) ([]committeeHotAuthorization, error) {
	hotTag, err := models.CredentialTagFromUint(hotCredential.CredType)
	if err != nil {
		return nil, fmt.Errorf("invalid committee hot credential: %w", err)
	}
	type coldKey struct {
		tag  uint8
		hash lcommon.Blake2b224
	}
	var ret []committeeHotAuthorization
	seen := make(map[coldKey]struct{})
	seatedAuthorizations, err := lv.ledgerDB().GetActiveCommitteeMembers(
		lv.EvaluationContext(),
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get active committee hot credentials: %w", err)
	}
	for _, authorization := range seatedAuthorizations {
		if authorization == nil {
			continue
		}
		cold, storedHot, err := lv.decodeStoredCommitteeAuthorization(
			authorization,
		)
		if err != nil {
			return nil, err
		}
		if storedHot.CredType != uint(hotTag) ||
			storedHot.Credential != hotCredential.Credential {
			continue
		}
		key := coldKey{
			tag:  authorization.ColdCredentialTag,
			hash: cold.Credential,
		}
		if _, ok := seen[key]; ok {
			continue
		}
		member, err := lv.CommitteeCredentialMember(cold)
		if err != nil {
			return nil, err
		}
		if member == nil || member.Resigned || member.HotKey == nil ||
			*member.HotKey != hotCredential.Credential {
			continue
		}
		seen[key] = struct{}{}
		ret = append(ret, committeeHotAuthorization{cold: cold, member: member})
		if firstOnly {
			return ret, nil
		}
	}
	seated, err := lv.ledgerDB().
		GetCommitteeMembers(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return nil, lv.storageFault("get committee members: %w", err)
	}
	seatedColds := make(map[coldKey]struct{}, len(seated))
	for _, member := range seated {
		if member == nil {
			continue
		}
		storedCold, err := lv.decodeStoredCommitteeCredential(
			"cold", member.ColdCredentialTag, member.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		seatedColds[coldKey{
			tag:  member.ColdCredentialTag,
			hash: storedCold.Credential,
		}] = struct{}{}
	}
	authorizations, err := lv.ledgerDB().GetCommitteeHotAuthorizationsSince(
		lv.EvaluationContext(),
		lv.epochStartSlot,
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get committee hot credentials: %w", err)
	}
	for _, authorization := range authorizations {
		if authorization == nil {
			continue
		}
		cold, storedHot, err := lv.decodeStoredCommitteeAuthorization(
			authorization,
		)
		if err != nil {
			return nil, err
		}
		if storedHot.CredType != uint(hotTag) ||
			storedHot.Credential != hotCredential.Credential {
			continue
		}
		key := coldKey{
			tag:  authorization.ColdCredentialTag,
			hash: cold.Credential,
		}
		if _, ok := seatedColds[key]; ok {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		resigned, err := lv.ledgerDB().IsCommitteeMemberResigned(
			lv.EvaluationContext(),
			authorization.ColdCredentialTag,
			authorization.ColdCredential,
			authorization.AddedSlot,
			lv.txn,
		)
		if err != nil {
			return nil, lv.storageFault(
				"check committee member resignation: %w", err,
			)
		}
		if resigned {
			continue
		}
		hotKey := hotCredential.Credential
		seen[key] = struct{}{}
		ret = append(ret, committeeHotAuthorization{
			cold: cold,
			member: &lcommon.CommitteeMember{
				ColdKey: cold.Credential,
				HotKey:  &hotKey,
			},
		})
		if firstOnly {
			return ret, nil
		}
	}
	return ret, nil
}

// CommitteeCredentialIsElected reports whether an exact tagged cold credential
// is seated in the enacted committee of this view's snapshot. It implements
// the membership half of gOuroboros common.CommitteeVotingState. Expired
// members stay seated until an enacted action removes them, and members that
// appear only in pending UpdateCommittee proposals are not elected, matching
// cardano-ledger's authorizedElectedHotCommitteeCredentials.
func (lv *LedgerView) CommitteeCredentialIsElected(
	coldCredential lcommon.Credential,
) (bool, error) {
	coldTag, err := models.CredentialTagFromUint(coldCredential.CredType)
	if err != nil {
		return false, fmt.Errorf("invalid committee cold credential: %w", err)
	}
	members, err := lv.ledgerDB().
		GetCommitteeMembers(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return false, lv.storageFault("get elected committee members: %w", err)
	}
	for _, member := range members {
		if member == nil {
			continue
		}
		storedCold, err := lv.decodeStoredCommitteeCredential(
			"cold", member.ColdCredentialTag, member.ColdCredHash,
		)
		if err != nil {
			return false, err
		}
		if storedCold.CredType == uint(coldTag) &&
			storedCold.Credential == coldCredential.Credential {
			return true, nil
		}
	}
	return false, nil
}

// CommitteeMembers returns all seated committee members.
//
// Resolution runs off the single GetCommitteeMembers load rather than calling
// CommitteeCredentialMember per seat, which would reload the whole set for
// every member. Resignations are fetched for the whole set in one query.
func (lv *LedgerView) CommitteeMembers() ([]lcommon.CommitteeMember, error) {
	dbMembers, err := lv.ledgerDB().
		GetCommitteeMembers(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return nil, lv.storageFault("get committee members: %w", err)
	}
	// A credential is (tag, hash). Several rows for one credential are its
	// successive terms, and only the latest is seated. Counting hashes alone
	// would drop a re-elected member as if it were an alias.
	type credentialKey struct {
		tag  uint8
		hash string
	}
	latest := make(map[credentialKey]*models.CommitteeMember, len(dbMembers))
	order := make([]credentialKey, 0, len(dbMembers))
	tagsByHash := make(map[string]map[uint8]struct{}, len(dbMembers))
	for _, m := range dbMembers {
		if m == nil {
			continue
		}
		storedCold, err := lv.decodeStoredCommitteeCredential(
			"cold", m.ColdCredentialTag, m.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		key := credentialKey{
			tag:  m.ColdCredentialTag,
			hash: string(storedCold.Credential[:]),
		}
		if tagsByHash[key.hash] == nil {
			tagsByHash[key.hash] = make(map[uint8]struct{}, 1)
		}
		tagsByHash[key.hash][key.tag] = struct{}{}
		found, ok := latest[key]
		if !ok {
			latest[key] = m
			order = append(order, key)
			continue
		}
		if m.TermStartSlot > found.TermStartSlot ||
			(m.TermStartSlot == found.TermStartSlot && m.AddedSlot > found.AddedSlot) ||
			(m.TermStartSlot == found.TermStartSlot && m.AddedSlot == found.AddedSlot && m.ID > found.ID) {
			latest[key] = m
		}
	}

	credentials := make([]models.CommitteeCredential, 0, len(order))
	for _, key := range order {
		found := latest[key]
		if found == nil {
			continue
		}
		credentials = append(credentials, models.CommitteeCredential{
			CredentialTag: found.ColdCredentialTag,
			Credential:    found.ColdCredHash,
			TermStartSlot: found.TermStartSlot,
		})
	}
	resigned, err := lv.ledgerDB().GetResignedCommitteeMembers(
		lv.EvaluationContext(),
		credentials,
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get resigned committee members: %w", err)
	}

	members := make([]lcommon.CommitteeMember, 0, len(order))
	for _, key := range order {
		found := latest[key]
		if found == nil {
			continue
		}
		// Validate before the ambiguity filter, or a malformed hash seated
		// under both tags is dropped silently instead of failing.
		coldCredential, err := lv.decodeStoredCommitteeCredential(
			"cold", found.ColdCredentialTag, found.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		// The legacy list shape cannot carry a credential tag, so a hash
		// seated under both tags stays ambiguous and is omitted rather than
		// aliasing a key member onto a script member.
		if len(tagsByHash[key.hash]) != 1 {
			continue
		}
		member := &lcommon.CommitteeMember{
			ColdKey:     coldCredential.Credential,
			ExpiryEpoch: found.ExpiresEpoch,
		}
		credentialKey := models.CommitteeCredential{
			CredentialTag: found.ColdCredentialTag,
			Credential:    found.ColdCredHash,
		}.Key()
		member.Resigned = resigned[credentialKey]
		if member.Resigned {
			// A re-election may replace a resigned term before enactment.
			proposed, err := lv.proposedCommitteeMember(coldCredential)
			if err != nil {
				return nil, err
			}
			if proposed != nil {
				members = append(members, *proposed)
				continue
			}
			members = append(members, *member)
			continue
		}
		authorization, err := lv.ledgerDB().GetCommitteeMember(
			lv.EvaluationContext(),
			found.ColdCredentialTag,
			found.ColdCredHash,
			found.TermStartSlot,
			lv.txn,
		)
		if err != nil && !errors.Is(err, models.ErrCommitteeMemberNotFound) {
			return nil, lv.storageFault("get committee hot credential: %w", err)
		}
		if authorization != nil {
			_, hotCredential, err := lv.decodeStoredCommitteeAuthorization(
				authorization,
			)
			if err != nil {
				return nil, err
			}
			member.HotKey = &hotCredential.Credential
		}
		members = append(members, *member)
	}
	return members, nil
}

// drepRegistrationDeposit resolves the deposit reported to gouroboros for a
// DRep registration.
//
// A recorded deposit -- including a recorded zero -- is authoritative and is
// passed through unchanged. When nothing is recorded, this reports the DRep
// deposit under the current era and protocol parameters instead of the
// absence.
//
// The absence is not a harmless nil. gouroboros fails closed on it: a
// DeregistrationDrepCertificate against a registration with Deposit == nil
// returns DRepDepositStateInconsistentError, so the block is rejected and a
// node that reaches it stops making progress. The reference ledger's DRepState
// carries a non-optional deposit, so a registration without one is a state
// only this implementation can produce -- and it does: InsertDrepIfAbsent
// (ledger/governance/processing.go, the vote-replay recovery path) writes an
// active drep row and no registration_drep row at all when a valid DRep vote
// proves a credential exists but the metadata row was lost. That DRep is
// active, can be deregistered, and has no recorded deposit.
//
// Reporting the current parameter is the same answer the write path would have
// recorded: it runs the era's certificate-deposit function over the same
// registration certificate type that ledger.calculateCertificateDeposit does,
// so the value equals what a registration applied now would store. Absence is
// still reported when the current era charges no DRep deposit, which leaves
// gouroboros to fail closed rather than inventing a zero refund.
//
// The substitution is logged because it is not free. The recorded deposit is
// historical and this one is current, so the two agree only while dRepDeposit
// has not changed since the DRep registered. If it has, gouroboros compares
// the block's refund against the wrong expected value and reports
// CertificateRefundIncorrectError, which reads as a bad block rather than as
// the local state gap it actually is. The log line is what keeps that
// distinguishable from a node serving a genuinely recorded deposit.
func (lv *LedgerView) drepRegistrationDeposit(
	credential lcommon.Blake2b224,
	recorded *uint64,
) *uint64 {
	if recorded != nil {
		return recorded
	}
	deposit, ok := lv.currentDRepDeposit()
	if !ok {
		return nil
	}
	if lv.ls != nil && lv.ls.config.Logger != nil {
		lv.ls.config.Logger.Warn(
			"registered DRep has no recorded registration deposit; substituting the current protocol parameter",
			"component",
			"ledger",
			"drep_credential",
			hex.EncodeToString(credential[:]),
			"substituted_deposit",
			deposit,
		)
	}
	return &deposit
}

// currentDRepDeposit returns the DRep registration deposit under the current
// era and protocol parameters, read from a single published consensus
// snapshot so the era and the parameters cannot be torn apart. The second
// return is false when there is no current DRep deposit to report.
//
// Whether the era carries a DRep deposit is decided by asking the protocol
// parameters for one, not by inferring it from what the era's
// certificate-deposit function happens to return. CertDepositShelley through
// CertDepositBabbage have no *RegistrationDrepCertificate case and fall
// through to "default: return 0, nil", so a pre-Conway snapshot would
// otherwise yield (0, true) and hand gouroboros a fabricated zero refund
// where it must fail closed instead.
//
// drepDepositParams is the same capability
// conway.UtxoValidateCertificateDeposits asserts to obtain the deposit it
// compares against, so this guard admits exactly the eras whose parameters
// that rule can read, and a future era gains it by implementing the accessor
// rather than by being added to a list here.
func (lv *LedgerView) currentDRepDeposit() (uint64, bool) {
	snapshot := lv.consensusSnapshot()
	if snapshot == nil || snapshot.currentPParams == nil ||
		snapshot.currentEra.CertDepositFunc == nil {
		return 0, false
	}
	if _, ok := snapshot.currentPParams.(drepDepositParams); !ok {
		return 0, false
	}
	deposit, err := snapshot.currentEra.CertDepositFunc(
		&lcommon.RegistrationDrepCertificate{},
		snapshot.currentPParams,
	)
	if err != nil {
		return 0, false
	}
	return deposit, true
}

// drepDepositParams is implemented by the protocol parameters of every era
// that charges a DRep registration deposit. It mirrors the assertion
// conway.UtxoValidateCertificateDeposits makes to read drepDeposit, so the
// two agree on which eras have one.
type drepDepositParams interface {
	DRepDepositAmount() *big.Int
}

// DRepRegistration returns a DRep registration by credential.
// Returns nil if the credential is not registered as an active DRep.
func (lv *LedgerView) DRepRegistration(
	credential lcommon.Credential,
) (*lcommon.DRepRegistration, error) {
	credentialTag, err := models.CredentialTagFromUint(credential.CredType)
	if err != nil {
		return nil, err
	}
	drep, err := lv.ledgerDB().GetDrepByCredential(
		lv.EvaluationContext(),
		credentialTag,
		credential.Credential[:],
		false,
		lv.txn,
	)
	if err != nil {
		if errors.Is(err, models.ErrDrepNotFound) {
			return nil, nil
		}
		return nil, lv.storageFault("get drep: %w", err)
	}
	deposit, err := lv.ledgerDB().GetDrepLastRegistrationDeposit(
		lv.EvaluationContext(),
		drep.CredentialTag,
		credential.Credential[:],
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get drep last registration deposit: %w", err)
	}
	reg := &lcommon.DRepRegistration{
		Credential: credential,
		Deposit: lv.drepRegistrationDeposit(
			credential.Credential,
			deposit,
		),
	}
	if drep.AnchorURL != "" || len(drep.AnchorHash) > 0 {
		if len(drep.AnchorHash) != 32 {
			return nil, lv.storageFault(
				"decode stored DRep anchor: %w",
				fmt.Errorf(
					"hash length %d, want 32",
					len(drep.AnchorHash),
				),
			)
		}
		var dataHash [32]byte
		copy(dataHash[:], drep.AnchorHash)
		reg.Anchor = &lcommon.GovAnchor{
			Url:      drep.AnchorURL,
			DataHash: dataHash,
		}
	}
	return reg, nil
}

// DRepRegistrations returns all active DRep registrations.
func (lv *LedgerView) DRepRegistrations() ([]lcommon.DRepRegistration, error) {
	dreps, err := lv.ledgerDB().
		GetActiveDreps(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return nil, lv.storageFault("get active dreps: %w", err)
	}
	// One batched read rather than a deposit query per DRep, because
	// mainnet has thousands of active DReps, and scoped to the same active
	// credential set fetched above so registration history left behind by
	// DReps that have since deregistered cannot grow this. A credential
	// with no registration row is absent from the map and reads back as
	// the zero value, matching the singular form above.
	//
	// This method is not itself on the validation path: gouroboros
	// declares it on common.DRepState but the Conway rules reach DRep
	// state only through the singular DRepRegistration, and nothing in
	// either tree calls the plural form outside gouroboros's own test
	// mocks. The batching bounds the cost of a caller that does appear
	// rather than one that exists today.
	deposits, err := lv.ledgerDB().GetDrepLastRegistrationDeposits(
		lv.EvaluationContext(),
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get drep last registration deposits: %w", err)
	}
	registrations := make([]lcommon.DRepRegistration, 0, len(dreps))
	for _, drep := range dreps {
		credential, err := lcommon.NewBlake2b224Checked(drep.Credential)
		if err != nil {
			return nil, lv.storageFault(
				"decode stored DRep registrations credential: %w", err,
			)
		}
		deposit, ok := deposits[models.DrepDepositKey(
			drep.CredentialTag,
			drep.Credential,
		)]
		var depositPtr *uint64
		if ok {
			depositPtr = new(deposit)
		}
		reg := lcommon.DRepRegistration{
			Credential: lcommon.Credential{
				CredType:   uint(drep.CredentialTag),
				Credential: lcommon.Blake2b224(credential),
			},
			Deposit: lv.drepRegistrationDeposit(
				credential,
				depositPtr,
			),
		}
		if drep.AnchorURL != "" || len(drep.AnchorHash) > 0 {
			if len(drep.AnchorHash) != 32 {
				return nil, lv.storageFault(
					"decode stored DRep anchor: %w",
					fmt.Errorf(
						"hash length %d, want 32",
						len(drep.AnchorHash),
					),
				)
			}
			var dataHash [32]byte
			copy(dataHash[:], drep.AnchorHash)
			reg.Anchor = &lcommon.GovAnchor{
				Url:      drep.AnchorURL,
				DataHash: dataHash,
			}
		}
		registrations = append(registrations, reg)
	}
	return registrations, nil
}

// DRepDelegation returns the DRep that the given stake credential is
// vote-delegated to, or nil when the credential is not registered or is not
// delegated to any DRep. It satisfies gouroboros' common.DRepDelegationState,
// which the ledger rules use to validate reward withdrawals on protocol
// versions 10 and 11 (a withdrawal from a credential not delegated to a DRep
// is rejected).
func (lv *LedgerView) DRepDelegation(
	cred lcommon.Credential,
) (*lcommon.Drep, error) {
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return nil, err
	}
	account, err := lv.ledgerDB().GetAccountByCredential(
		lv.EvaluationContext(),
		credentialTag,
		cred.Credential[:],
		false,
		lv.txn,
	)
	if err != nil {
		if errors.Is(err, models.ErrAccountNotFound) {
			return nil, nil
		}
		return nil, lv.storageFault("get account for drep delegation: %w", err)
	}
	if account == nil {
		return nil, nil
	}
	var (
		drepType   int
		credential []byte
	)
	switch account.DrepType {
	case models.DrepTypeAddrKeyHash:
		if len(account.Drep) == 0 {
			return nil, nil
		}
		drepType = lcommon.DrepTypeAddrKeyHash
		credential = account.Drep
	case models.DrepTypeScriptHash:
		if len(account.Drep) == 0 {
			return nil, lv.storageFault(
				"decode stored DRep delegation credential: %w",
				errors.New("script credential is empty"),
			)
		}
		drepType = lcommon.DrepTypeScriptHash
		credential = account.Drep
	case models.DrepTypeAlwaysAbstain,
		models.DrepTypeAlwaysNoConfidence:
		if len(account.Drep) != 0 {
			return nil, lv.storageFault(
				"decode stored DRep delegation: %w",
				fmt.Errorf("type %d carries a credential", account.DrepType),
			)
		}
		if account.DrepType == models.DrepTypeAlwaysAbstain {
			drepType = lcommon.DrepTypeAbstain
		} else {
			drepType = lcommon.DrepTypeNoConfidence
		}
	default:
		return nil, lv.storageFault(
			"decode stored DRep delegation: %w",
			fmt.Errorf("unknown type %d", account.DrepType),
		)
	}
	if credential != nil {
		checked, err := lcommon.NewBlake2b224Checked(credential)
		if err != nil {
			return nil, lv.storageFault(
				"decode stored DRep delegation credential: %w", err,
			)
		}
		credential = checked[:]
	}
	return &lcommon.Drep{
		Type:       drepType,
		Credential: credential,
	}, nil
}

// Constitution returns the enacted constitution: its anchor URL, anchor
// hash, and optional guardrails policy hash.
//
// Constitution state that is missing or malformed fails closed with
// governance.ErrConstitutionUnavailable; a constitution store that cannot
// be read at all returns the wrapped store error. Neither reports an
// empty-but-valid constitution, which gouroboros' guardrails rule would
// read as "no guardrails script required".
func (lv *LedgerView) Constitution() (*lcommon.Constitution, error) {
	constitution, err := lv.ledgerDB().GetConstitution(lv.txn)
	if err != nil {
		return nil, lv.storageFault("get constitution: %w", err)
	}
	ret, err := governance.ConstitutionFromModel(constitution)
	if err != nil {
		return nil, lv.storageFault("decode stored constitution: %w", err)
	}
	return ret, nil
}

// TreasuryValue returns the treasury value visible to this ledger view. A view
// used for transaction validation carries the same database transaction as the
// rest of that validation, so epoch-boundary pot changes and rollback are read
// from one atomic ledger snapshot.
func (lv *LedgerView) TreasuryValue() (uint64, error) {
	if lv == nil || lv.ls == nil || lv.ls.db == nil {
		return 0, errors.New(
			"treasury network state is unavailable: ledger view is not initialized",
		)
	}

	var (
		state *models.NetworkState
		err   error
	)
	state, err = lv.ledgerDB().GetNetworkState(lv.txn)
	if err != nil {
		return 0, lv.storageFault("get treasury network state: %w", err)
	}
	if state == nil {
		return 0, lv.storageFault(
			"get treasury network state: %w",
			errors.New("network state is unavailable"),
		)
	}
	return uint64(state.Treasury), nil
}

// GovActionById returns a governance action by its ID.
// Returns nil if the governance action does not exist.
func (lv *LedgerView) GovActionById(
	id lcommon.GovActionId,
) (*lcommon.GovActionState, error) {
	txn := lv.txn
	if txn == nil {
		txn = lv.ledgerDB().BeginLedgerOnly(lv.EvaluationContext(), false)
		defer txn.Release()
	}
	proposal, err := lv.ledgerDB().GetGovernanceProposal(
		lv.EvaluationContext(),
		id.TransactionId[:],
		id.GovActionIdx,
		txn,
	)
	if err != nil {
		if errors.Is(err, models.ErrGovernanceProposalNotFound) {
			return nil, nil
		}
		return nil, lv.storageFault("get governance proposal: %w", err)
	}
	// The Conway GOV rule resolves votes and parents against the proposals
	// set, which loses an expired action only when EPOCH removes it one
	// boundary after RATIFY classified it (DroppedEpoch). The expiry mark
	// itself must not hide it: a vote is refused by gasExpiresAfter
	// arithmetic on ExpirySlot, and a child may still name it as parent.
	if proposal.DroppedEpoch != nil {
		return nil, nil
	}
	// The current enacted root must remain resolvable because content-aware
	// rules compare a new action with its predecessor. Older enacted actions
	// must not be returned: ancestry validation would otherwise mistake them
	// for pending members of the purpose tree.
	if proposal.EnactedEpoch != nil {
		isRoot, err := lv.governanceProposalIsPurposeRoot(proposal, txn)
		if err != nil {
			return nil, err
		}
		if !isRoot {
			return nil, nil
		}
	}
	action, err := governance.DecodeGovActionForPParams(
		proposal.GovActionCbor,
		proposal.ActionType,
		lv.ls.GetCurrentPParams(),
	)
	if err != nil {
		return nil, lv.storageFault(
			"decode stored governance proposal action: %w", err,
		)
	}
	var expirySlot uint64
	if proposal.EnactedEpoch == nil {
		expirySlot, err = lv.governanceProposalExpirySlot(proposal, txn)
		if err != nil {
			return nil, err
		}
	}
	return &lcommon.GovActionState{
		ActionId:   id,
		ActionType: lcommon.GovActionType(proposal.ActionType),
		ExpirySlot: expirySlot,
		Action:     action,
	}, nil
}

func (lv *LedgerView) governanceProposalIsPurposeRoot(
	proposal *models.GovernanceProposal,
	txn ledgerdb.Txn,
) (bool, error) {
	actionTypes := governancePurposeActionTypes(proposal.ActionType)
	if len(actionTypes) == 0 {
		return false, nil
	}
	root, err := lv.ledgerDB().GetLastEnactedGovernanceProposal(
		lv.EvaluationContext(),
		actionTypes,
		txn,
	)
	if err != nil {
		return false, lv.storageFault(
			"get governance proposal purpose root: %w", err,
		)
	}
	return root != nil &&
		root.ActionIndex == proposal.ActionIndex &&
		bytes.Equal(root.TxHash, proposal.TxHash), nil
}

func governancePurposeActionTypes(actionType uint8) []uint8 {
	switch lcommon.GovActionType(actionType) {
	case lcommon.GovActionTypeParameterChange:
		return []uint8{uint8(lcommon.GovActionTypeParameterChange)}
	case lcommon.GovActionTypeHardForkInitiation:
		return []uint8{uint8(lcommon.GovActionTypeHardForkInitiation)}
	case lcommon.GovActionTypeNoConfidence,
		lcommon.GovActionTypeUpdateCommittee:
		return []uint8{
			uint8(lcommon.GovActionTypeNoConfidence),
			uint8(lcommon.GovActionTypeUpdateCommittee),
		}
	case lcommon.GovActionTypeNewConstitution:
		return []uint8{uint8(lcommon.GovActionTypeNewConstitution)}
	case lcommon.GovActionTypeTreasuryWithdrawal,
		lcommon.GovActionTypeInfo:
		return nil
	default:
		return nil
	}
}

// GovPurposeRoots returns the latest enacted action for each CIP-1694
// governance purpose. A non-nil result with nil fields means Dingo has
// authoritatively determined that the corresponding purpose has no root.
func (lv *LedgerView) GovPurposeRoots() (*lcommon.GovPurposeRoots, error) {
	txn := lv.txn
	if txn == nil {
		txn = lv.ledgerDB().BeginLedgerOnly(lv.EvaluationContext(), false)
		defer txn.Release()
	}
	parameterChange, err := lv.governancePurposeRoot(
		governancePurposeActionTypes(
			uint8(lcommon.GovActionTypeParameterChange),
		),
		txn,
	)
	if err != nil {
		return nil, lv.storageFault("get parameter-change purpose root: %w", err)
	}
	hardFork, err := lv.governancePurposeRoot(
		governancePurposeActionTypes(
			uint8(lcommon.GovActionTypeHardForkInitiation),
		),
		txn,
	)
	if err != nil {
		return nil, lv.storageFault("get hard-fork purpose root: %w", err)
	}
	committee, err := lv.governancePurposeRoot(
		governancePurposeActionTypes(
			uint8(lcommon.GovActionTypeNoConfidence),
		),
		txn,
	)
	if err != nil {
		return nil, lv.storageFault("get committee purpose root: %w", err)
	}
	constitution, err := lv.governancePurposeRoot(
		governancePurposeActionTypes(
			uint8(lcommon.GovActionTypeNewConstitution),
		),
		txn,
	)
	if err != nil {
		return nil, lv.storageFault("get constitution purpose root: %w", err)
	}
	return &lcommon.GovPurposeRoots{
		PParamUpdate: parameterChange,
		HardFork:     hardFork,
		Committee:    committee,
		Constitution: constitution,
	}, nil
}

func (lv *LedgerView) governancePurposeRoot(
	actionTypes []uint8,
	txn ledgerdb.Txn,
) (*lcommon.GovActionId, error) {
	proposal, err := lv.ledgerDB().GetLastEnactedGovernanceProposal(
		lv.EvaluationContext(),
		actionTypes,
		txn,
	)
	if err != nil {
		return nil, err
	}
	if proposal == nil {
		return nil, nil
	}
	if len(proposal.TxHash) != len(lcommon.Blake2b256{}) {
		return nil, lv.storageFault(
			"decode stored governance proposal root: %w",
			fmt.Errorf(
				"transaction hash length %d, want %d",
				len(proposal.TxHash),
				len(lcommon.Blake2b256{}),
			),
		)
	}
	var transactionID lcommon.Blake2b256
	copy(transactionID[:], proposal.TxHash)
	return &lcommon.GovActionId{
		TransactionId: transactionID,
		GovActionIdx:  proposal.ActionIndex,
	}, nil
}

func (lv *LedgerView) governanceProposalExpirySlot(
	proposal *models.GovernanceProposal,
	txn ledgerdb.Txn,
) (uint64, error) {
	if proposal.ExpiresEpoch < proposal.ProposedEpoch {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			fmt.Errorf(
				"expiry epoch %d precedes proposed epoch %d",
				proposal.ExpiresEpoch,
				proposal.ProposedEpoch,
			),
		)
	}
	epoch, err := lv.ledgerDB().GetEpoch(proposal.ProposedEpoch, txn)
	if err != nil {
		return 0, lv.storageFault(
			"get governance proposal epoch: %w",
			fmt.Errorf("epoch %d: %w", proposal.ProposedEpoch, err),
		)
	}
	if epoch == nil {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			fmt.Errorf("epoch %d not found", proposal.ProposedEpoch),
		)
	}
	if epoch.LengthInSlots == 0 {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			fmt.Errorf("epoch %d has zero length", proposal.ProposedEpoch),
		)
	}
	epochDelta := proposal.ExpiresEpoch - proposal.ProposedEpoch
	if epochDelta == math.MaxUint64 {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			errors.New("expiry slot overflows"),
		)
	}
	epochCount := epochDelta + 1
	epochLength := uint64(epoch.LengthInSlots)
	if epochCount > math.MaxUint64/epochLength {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			errors.New("expiry slot overflows"),
		)
	}
	span := epochCount * epochLength
	if epoch.StartSlot > math.MaxUint64-(span-1) {
		return 0, lv.storageFault(
			"decode stored governance proposal expiry: %w",
			errors.New("expiry slot overflows"),
		)
	}
	return epoch.StartSlot + span - 1, nil
}

// GovActionExists returns whether a governance action exists.
func (lv *LedgerView) GovActionExists(id lcommon.GovActionId) bool {
	proposal, err := lv.ledgerDB().GetGovernanceProposal(
		lv.EvaluationContext(),
		id.TransactionId[:],
		id.GovActionIdx,
		lv.txn,
	)
	if err != nil {
		if !errors.Is(err, models.ErrGovernanceProposalNotFound) {
			govActionID := fmt.Sprintf(
				"%s#%d",
				hex.EncodeToString(id.TransactionId[:]),
				id.GovActionIdx,
			)
			lv.ls.config.Logger.Error(
				"failed to get governance proposal",
				"component", "ledger",
				"gov_action_id", govActionID,
				"error", err,
			)
			lv.recordStorageErr(fmt.Errorf(
				"get governance proposal %s: %w",
				govActionID,
				err,
			))
		}
		return false
	}
	// Voting procedures may target only members of the proposals set.
	// GovActionById also resolves the current enacted purpose root for
	// content-aware predecessor rules, so it cannot be used as the existence
	// predicate here.
	return proposal.EnactedEpoch == nil && proposal.DroppedEpoch == nil
}

// StakeDistribution represents the stake distribution at an epoch boundary.
// Used for leader election in Ouroboros Praos.
type StakeDistribution struct {
	Epoch      uint64            // Epoch this snapshot is for
	PoolStakes map[string]uint64 // poolKeyHash (hex) -> total stake
	TotalStake uint64            // Sum of all pool stakes
}

// GetStakeDistribution returns the mark stake distribution at the requested
// snapshot epoch. Callers choose the Praos-active epoch before calling.
func (lv *LedgerView) GetStakeDistribution(
	epoch uint64,
) (*StakeDistribution, error) {
	snapshots, err := lv.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		epoch,
		"mark",
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get pool stake snapshots: %w", err)
	}

	dist := &StakeDistribution{
		Epoch:      epoch,
		PoolStakes: make(map[string]uint64),
	}

	for _, s := range snapshots {
		poolKey := hex.EncodeToString(s.PoolKeyHash)
		stake := uint64(s.TotalStake)
		dist.PoolStakes[poolKey] = stake
		dist.TotalStake += stake
	}

	return dist, nil
}

// GetLeiosKeys returns the Dijkstra/Leios BLS key frozen with each named pool's
// Mark stake snapshot for epoch. A pool absent from the result has no captured
// key. A key is aged against the committee epoch the snapshot selects (epoch
// plus one), matching the reference ledger. The returned keys are raw; callers
// must verify proof of possession before treating a key as usable.
func (lv *LedgerView) GetLeiosKeys(
	epoch uint64,
	poolKeyHashes []lcommon.PoolKeyHash,
) (map[string]*lcommon.LeiosKey, error) {
	out := make(map[string]*lcommon.LeiosKey, len(poolKeyHashes))
	if len(poolKeyHashes) == 0 {
		return out, nil
	}
	rawPoolKeyHashes := make([][]byte, 0, len(poolKeyHashes))
	for _, poolKeyHash := range poolKeyHashes {
		rawPoolKeyHashes = append(
			rawPoolKeyHashes,
			append([]byte(nil), poolKeyHash[:]...),
		)
	}
	snapshots, err := lv.ledgerDB().GetPoolStakeSnapshotsForPools(
		epoch,
		models.PoolStakeSnapshotTypeMark,
		rawPoolKeyHashes,
		lv.txn,
	)
	if err != nil {
		return nil, lv.storageFault("get pool stake snapshots: %w", err)
	}
	maxKeyAgeEpochs, err := lv.ls.maxLeiosKeyAgeEpochs()
	if err != nil {
		return nil, fmt.Errorf("resolve maximum Leios key age: %w", err)
	}
	// Mark[epoch] selects the committee for epoch+1, and the key age bound
	// applies to that committee epoch.
	committeeEpoch := epoch + 1
	for _, snapshot := range snapshots {
		if len(snapshot.LeiosKeyPublic) == 0 ||
			len(snapshot.LeiosKeyPossessionProof) == 0 {
			continue
		}
		// Reference ledger state carries a registration epoch with each BLS key.
		// A snapshot without that epoch cannot establish key eligibility.
		registrationEpoch := snapshot.LeiosKeyRegistrationEpoch
		if registrationEpoch == nil ||
			*registrationEpoch > epoch ||
			committeeEpoch-*registrationEpoch >= maxKeyAgeEpochs {
			continue
		}
		out[hex.EncodeToString(snapshot.PoolKeyHash)] = &lcommon.LeiosKey{
			PublicKey: append(
				[]byte(nil), snapshot.LeiosKeyPublic...,
			),
			PossessionProof: append(
				[]byte(nil), snapshot.LeiosKeyPossessionProof...,
			),
		}
	}
	return out, nil
}

// maxLeiosKeyAgeEpochs returns how many epochs a Leios voting key is
// honoured after its registration, by gOuroboros's MaxKeyAgeEpochs from the
// Shelley genesis KES parameters. The rule measures the epoch in which the
// committee's snapshot was taken; every epoch in which a Leios key can be
// registered or snapshotted is post-Byron, where the epoch length is the
// Shelley genesis one, so the current era's length is that epoch's length.
func (ls *LedgerState) maxLeiosKeyAgeEpochs() (uint64, error) {
	if ls.config.CardanoNodeConfig == nil {
		return 0, errors.New("cardano configuration unavailable")
	}
	genesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if genesis == nil || genesis.MaxKESEvolutions <= 0 {
		return 0, errors.New("invalid MaxKESEvolutions")
	}
	slotsPerKESPeriod := ls.SlotsPerKESPeriod()
	slotsPerEpoch := ls.SlotsPerEpoch()
	if slotsPerKESPeriod == 0 || slotsPerEpoch == 0 {
		return 0, errors.New("invalid KES-period or epoch length")
	}
	return gleios.MaxKeyAgeEpochs(
		uint64(genesis.MaxKESEvolutions),
		slotsPerKESPeriod,
		slotsPerEpoch,
	)
}

// GetPoolStake returns the stake for a specific pool from the snapshot.
// Returns 0 if the pool has no stake in the snapshot.
func (lv *LedgerView) GetPoolStake(
	epoch uint64,
	poolKeyHash []byte,
) (uint64, error) {
	snapshot, err := lv.ledgerDB().GetPoolStakeSnapshot(
		epoch,
		"mark",
		poolKeyHash,
		lv.txn,
	)
	if err != nil {
		return 0, lv.storageFault("get pool stake snapshot: %w", err)
	}
	if snapshot == nil {
		return 0, nil
	}
	return uint64(snapshot.TotalStake), nil
}

// GetTotalActiveStake returns the total stake from the requested mark snapshot.
func (lv *LedgerView) GetTotalActiveStake(epoch uint64) (uint64, error) {
	total, err := lv.ledgerDB().GetTotalActiveStake(
		epoch,
		"mark",
		lv.txn,
	)
	if err != nil {
		return 0, lv.storageFault("get total active stake: %w", err)
	}
	return total, nil
}

// GetDRepVotingPower returns the voting power for a DRep by summing the
// current stake of all delegated accounts, approximated from live UTxO
// balance plus reward-account balance.
//
// TODO: Accept an epoch parameter and use epoch-based stake snapshots
// for accurate voting power. The current implementation approximates
// voting power using current live balances.
func (lv *LedgerView) GetDRepVotingPower(
	credentialTag uint8,
	drepCredential []byte,
) (uint64, error) {
	// expiryEpoch 0: this point-in-time API query is not gated by the
	// CIP-0163 epoch-boundary tally (see ledger/governance for that path).
	power, err := lv.ledgerDB().GetDRepVotingPower(
		lv.EvaluationContext(),
		credentialTag,
		drepCredential,
		0,
		lv.txn,
	)
	if err != nil {
		return 0, lv.storageFault("get drep voting power: %w", err)
	}
	// Fold in any active governance proposal's deposit escrowed to a return
	// account delegating to this DRep, matching the deposit-inclusive tally
	// governance uses for ratification and the
	// Blockfrost adapter's DRep voting-power reads (CIP-1694).
	drepDepositPower, _, err := governance.ActiveProposalDepositDRepPower(
		lv.EvaluationContext(),
		lv.ledgerDB(),
		lv.txn,
		lv.ls.CurrentEpoch(),
		0,
	)
	if err != nil {
		return 0, lv.storageFault(
			"get active proposal deposit voting power: %w", err,
		)
	}
	power += drepDepositPower[models.StakeCredentialRef{
		Tag: credentialTag,
		Key: drepCredential,
	}.MapKey()]
	return power, nil
}

// GetCommitteeAuthorizedCount returns the number of seated, non-resigned
// committee members that hold a current hot-key authorization. Members
// without a hot key are not counted and term expiry is not applied.
func (lv *LedgerView) GetCommitteeAuthorizedCount() (int, error) {
	count, err := lv.ledgerDB().
		GetCommitteeAuthorizedCount(lv.EvaluationContext(), lv.txn)
	if err != nil {
		return 0, lv.storageFault("get committee authorized count: %w", err)
	}
	return count, nil
}
