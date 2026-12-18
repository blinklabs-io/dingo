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

package ouroboros

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// Shelley through Babbage rejections are ApplyTxErr values: the era index
// and a list of ShelleyLedgerPredFailure
// (eras/shelley/impl/src/Cardano/Ledger/Shelley/Rules/Ledger.hs, encoder
// at "instance EncCBOR (ShelleyLedgerPredFailure era)").
//
// Every constructor tag below is read from the EncCBOR instance at
// cardano-ledger 2c33b4f858c0e62b300d121996a479f505d8c0e5, which ships
// cardano-ledger-conway 1.24, the minimum cardano-node 11.2 requires
// (cardano-node.cabal at 11.2.4). A Mismatch is the nested record
// [supplied, expected] (libs/cardano-ledger-core/src/Cardano/Ledger/
// BaseTypes.hs, EncCBOR Mismatch); these eras encode it with To, where
// Conway splices the group. Sets carry no tag 258 and lists and sets switch
// to indefinite length above ledgerLengthThreshold.

// ShelleyUtxowPredFailure constructors
// (Shelley/Rules/Utxow.hs, EncCBOR ShelleyUtxowPredFailure). The constants
// in gouroboros ledger/error.go for tags 5 onward skip
// MIRInsufficientGenesisSigsUTXOW and so differ by one.
const (
	preConwayUtxowInvalidWitnesses           = 0
	preConwayUtxowMissingVKeyWitnesses       = 1
	preConwayUtxowMissingScriptWitnesses     = 2
	preConwayUtxowScriptWitnessNotValidating = 3
	preConwayUtxowUtxoFailure                = 4
	preConwayUtxowMIRInsufficientGenesisSigs = 5
	preConwayUtxowMissingTxBodyMetadataHash  = 6
	preConwayUtxowMissingTxMetadata          = 7
	preConwayUtxowConflictingMetadataHash    = 8
	preConwayUtxowExtraneousScriptWitnesses  = 10
)

// ShelleyUtxoPredFailure, AllegraUtxoPredFailure and AlonzoUtxoPredFailure
// constructors (Shelley/Rules/Utxo.hs:237-247,
// Allegra/Rules/Utxo.hs:346-358, Alonzo/Rules/Utxo.hs:658-696).
const (
	preConwayUtxoBadInputs               = 0
	preConwayUtxoExpiredOrValidity       = 1
	preConwayUtxoMaxTxSize               = 2
	preConwayUtxoInputSetEmpty           = 3
	preConwayUtxoFeeTooSmall             = 4
	preConwayUtxoValueNotConserved       = 5
	preConwayUtxoOutputTooSmall          = 6
	preConwayUtxoWrongNetwork            = 8
	preConwayUtxoWrongNetworkWithdrawal  = 9
	preConwayUtxoOutputBootAddrAttrs     = 10
	preConwayUtxoOutputTooBig            = 12
	preConwayUtxoInsufficientCollateral  = 13
	preConwayUtxoScriptsNotPaid          = 14
	preConwayUtxoExUnitsTooBig           = 15
	preConwayUtxoCollateralContainsNonAd = 16
	preConwayUtxoWrongNetworkInTxBody    = 17
	preConwayUtxoOutsideForecast         = 18
	preConwayUtxoTooManyCollateral       = 19
	preConwayUtxoNoCollateralInputs      = 20
)

// BabbageUtxoPredFailure constructors that Alonzo lacks
// (Babbage/Rules/Utxo.hs:566-571).
const (
	preConwayBabbageIncorrectTotalCollateral = 2
	preConwayBabbageNonDisjointRefInputs     = 4
)

// BabbageUtxowPredFailure constructors that Alonzo lacks
// (Babbage/Rules/Utxow.hs:166-172).
const (
	preConwayBabbageMalformedScriptWitnesses = 3
	preConwayBabbageMalformedReferenceScript = 4
)

// ShelleyLedgerPredFailure constructors outside UTXOW (Shelley/Rules/
// Ledger.hs, EncCBOR ShelleyLedgerPredFailure), ShelleyDelegsPredFailure
// DelplFailure (Delegs.hs), ShelleyDelplPredFailure (Delpl.hs), the DELEG
// failures (Deleg.hs, EncCBOR ShelleyDelegPredFailure) and POOL failures
// (Pool.hs, EncCBOR ShelleyPoolPredFailure), and the PPUP failures
// (Ppup.hs, EncCBOR ShelleyPpupPredFailure).
const (
	preConwayLedgerDelegs                = 1
	preConwayLedgerWithdrawalsMissing    = 2
	preConwayLedgerWithdrawalsIncomplete = 3
	preConwayDelegsDelpl                 = 1
	preConwayDelplPool                   = 0
	preConwayDelplDeleg                  = 1

	preConwayDelegAlreadyRegistered    = 0
	preConwayDelegNotRegistered        = 1
	preConwayDelegNonZeroBalance       = 2
	preConwayDelegDelegationImpossible = 3
	preConwayDelegGenesisKeyNotMapped  = 5
	preConwayDelegDuplicateGenesisDel  = 6
	preConwayDelegDuplicateGenesisVRF  = 9
	preConwayDelegInsufficientForMIR   = 7
	preConwayDelegMIRTooLate           = 8
	preConwayDelegMIRTransferDisabled  = 11
	preConwayDelegMIRNegativesDisabled = 12
	preConwayDelegInsufficientTransfer = 13
	preConwayDelegMIRNegativeUpdate    = 14
	preConwayDelegDelegateeNotReg      = 16

	preConwayPoolNotRegistered   = 0
	preConwayPoolRetirementEpoch = 1
	preConwayPoolCostTooLow      = 3
	preConwayPoolWrongNetwork    = 4
	preConwayPoolMetadataTooBig  = 5
	preConwayPoolVRFRegistered   = 6

	preConwayPpupNonGenesis      = 0
	preConwayPpupWrongEpoch      = 1
	preConwayPpupCannotFollow    = 2
	preConwayUtxoUpdateFailure   = 7
	preConwayUtxosUpdateFailure  = 2
	preConwayUtxosTagMismatch    = 0
	preConwayAlonzoPPViewHashes  = 4
	preConwayTagPassedUnexpected = 0
	preConwayTagFailedUnexpected = 1
	preConwayPlutusFailure       = 1
)

func isPreConwayEra(era uint16) bool {
	switch era {
	case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary,
		gledger.EraIdAlonzo, gledger.EraIdBabbage:
		return true
	}
	return false
}

// marshalPreConwayApplyTxErr encodes the rejection as the Shelley..Babbage
// ApplyTxErr. Those eras have no constructor that carries the text of a
// failure the ledger does not name, and cardano-node's mempool returns only
// ledger failures, so a cause with no ledger encoding is left out rather
// than given an invented one. Most such causes are checks gouroboros makes
// beside the ledger failure for the same condition, such as a redeemer with
// no Plutus script beside the missing script, and that failure is in the
// reply. A rejection none of whose causes is representable has nothing the
// node would report, and is not encodable.
func marshalPreConwayApplyTxErr(era uint16, err error) ([]byte, error) {
	// The mempool wraps the validator's join, so a wrapped join is split
	// on this era's failures; the Conway matcher would keep it whole
	// when none of its causes is also a Conway failure.
	causes := mergeMissingVKeyWitnesses(ledgerTxSubmissionCauses(
		err,
		func(cause error) bool {
			_, ok, _ := preConwayLedgerFailure(era, cause)
			return ok
		},
	))
	causes = mergeScriptWitnessFailures(causes)
	failures := make([]any, 0, len(causes))
	// A failure whose data is outside the wire domain is left out like an
	// unrepresentable one, so its siblings still reach the client.
	var firstEncErr error
	for _, cause := range causes {
		failure, ok, encErr := preConwayLedgerFailure(era, cause)
		if encErr != nil {
			if firstEncErr == nil {
				firstEncErr = encErr
			}
			continue
		}
		if !ok {
			continue
		}
		if several, isSeveral := failure.(ledgerFailures); isSeveral {
			failures = append(failures, several...)
			continue
		}
		failures = append(failures, failure)
	}
	if len(failures) == 0 {
		if firstEncErr != nil {
			return nil, firstEncErr
		}
		return nil, errors.New(
			"transaction rejection cause is not representable as a ledger failure",
		)
	}
	// LEDGER checks withdrawals, runs DELEGS, then UTXOW, whose own checks
	// precede the UTXO rule it calls, which ends in UTXOS
	// (Shelley/Rules/Ledger.hs ledgerTransition, Alonzo/Rules/Utxow.hs
	// alonzoStyleWitness, Babbage/Rules/Utxow.hs babbageUtxowTransition).
	// gouroboros joins its rules in another order, so the failures are
	// grouped by the rule that reports them; within a rule they keep the
	// validator's order.
	slices.SortStableFunc(failures, func(a, b any) int {
		return preConwayFailureLayer(era, a) - preConwayFailureLayer(era, b)
	})
	return cbor.Encode([]any{[]any{era, ledgerList(failures)}})
}

// preConwayFailureLayer ranks an encoded ShelleyLedgerPredFailure by the
// rule that reports it, in LEDGER's order: withdrawals, DELEGS, UTXOW,
// UTXO, UTXOS.
func preConwayFailureLayer(era uint16, failure any) int {
	const (
		withdrawals = iota
		delegs
		utxow
		utxo
		utxos
	)
	tagged := func(v any) (int, any, bool) {
		items, ok := v.([]any)
		if !ok || len(items) == 0 {
			return 0, nil, false
		}
		tag, ok := items[0].(int)
		if !ok {
			return 0, nil, false
		}
		var body any
		if len(items) > 1 {
			body = items[1]
		}
		return tag, body, true
	}
	tag, body, ok := tagged(failure)
	if !ok {
		return utxow
	}
	switch tag {
	case preConwayLedgerDelegs:
		return delegs
	case preConwayLedgerWithdrawalsMissing, preConwayLedgerWithdrawalsIncomplete:
		return withdrawals
	}
	// UtxowFailure: find the UTXO failure inside the era's UTXOW failure.
	tag, body, ok = tagged(body)
	if !ok {
		return utxow
	}
	switch era {
	case gledger.EraIdBabbage:
		if tag != gledger.BabbageUtxowUtxoFailure {
			return utxow
		}
		// A Babbage UTXO failure embeds the Alonzo ones.
		if tag, inner, ok := tagged(body); ok &&
			tag == gledger.BabbageUtxoAlonzoInBabbage {
			body = inner
		}
	case gledger.EraIdAlonzo:
		if tag != gledger.AlonzoUtxowShelleyInAlonzo {
			return utxow
		}
		if tag, body, ok = tagged(body); !ok ||
			tag != preConwayUtxowUtxoFailure {
			return utxow
		}
	default:
		if tag != preConwayUtxowUtxoFailure {
			return utxow
		}
		// Shelley, Allegra and Mary run PPUP inside UTXO.
		return utxo
	}
	if tag, _, ok := tagged(body); ok && tag == gledger.UtxoFailureUtxosFailure {
		return utxos
	}
	return utxo
}

// mergeScriptWitnessFailures folds the per-script missing and extraneous
// script witness causes into one each: the ledger reports one set of
// missing (validateMissingScripts) and one of extraneous scripts.
func mergeScriptWitnessFailures(causes []error) []error {
	var missing, extra []lcommon.ScriptHash
	merged := make([]error, 0, len(causes))
	for _, cause := range causes {
		if e, ok := errorValue[lcommon.MissingScriptWitnessesError](cause); ok {
			if len(missing) == 0 {
				merged = append(merged, cause)
			}
			missing = append(missing, e.ScriptHash)
			continue
		}
		if e, ok := errorValue[lcommon.ExtraneousScriptWitnessesError](cause); ok {
			if len(extra) == 0 {
				merged = append(merged, cause)
			}
			extra = append(extra, e.ScriptHash)
			continue
		}
		merged = append(merged, cause)
	}
	for i, cause := range merged {
		switch {
		case isErrorValue[lcommon.MissingScriptWitnessesError](cause):
			merged[i] = &scriptHashSet{hashes: missing, err: cause}
		case isErrorValue[lcommon.ExtraneousScriptWitnessesError](cause):
			merged[i] = &scriptHashSet{hashes: extra, err: cause, extraneous: true}
		}
	}
	return merged
}

func isErrorValue[T error](err error) bool {
	_, ok := errorValue[T](err)
	return ok
}

// scriptHashSet is the full set of scripts of one missing or extraneous
// script witness failure.
type scriptHashSet struct {
	hashes     []lcommon.ScriptHash
	err        error
	extraneous bool
}

func (e *scriptHashSet) Error() string { return e.err.Error() }
func (e *scriptHashSet) Unwrap() error { return e.err }

func preConwayLedgerFailure(era uint16, cause error) (any, bool, error) {
	if failure, ok, err := preConwayUtxowFailure(era, cause); ok || err != nil {
		return failure, ok, err
	}
	if failure, ok, err := preConwayLedgerRuleFailure(era, cause); ok || err != nil {
		return failure, ok, err
	}
	body, ok, err := preConwayUtxoFailure(era, cause)
	if !ok || err != nil {
		return nil, ok, err
	}
	return []any{gledger.ApplyTxErrorUtxowFailure, body}, true, nil
}

// preConwayLedgerRuleFailure encodes the failures LEDGER and the rules
// below it report outside UTXOW: withdrawals that do not drain their
// accounts, certificate failures, and protocol parameter update failures,
// the last wrapped in UTXO.
func preConwayLedgerRuleFailure(era uint16, cause error) (any, bool, error) {
	if e, ok := errors.AsType[*eras.WithdrawalsError](cause); ok {
		return preConwayWithdrawalsFailure(e)
	}
	if body, ok := preConwayDelegFailure(cause); ok {
		return preConwayDelegsFailure(preConwayDelplDeleg, body), true, nil
	}
	if body, ok := preConwayPoolFailure(cause); ok {
		return preConwayDelegsFailure(preConwayDelplPool, body), true, nil
	}
	if body, ok := preConwayPpupFailure(cause); ok {
		return preConwayUpdateFailure(era, body), true, nil
	}
	if body, ok, err := preConwayUtxosFailure(cause); ok || err != nil {
		if err != nil {
			return nil, true, err
		}
		return []any{
			gledger.ApplyTxErrorUtxowFailure,
			preConwayUtxoLayer(
				era,
				preConwayAlonzoUtxoBody(
					era,
					[]any{gledger.UtxoFailureUtxosFailure, body},
				),
			),
		}, true, nil
	}
	return nil, false, nil
}

// preConwayDelegsFailure wraps a DELEG or POOL failure in DelplFailure and
// DelegsFailure.
func preConwayDelegsFailure(delpl int, body []any) any {
	return []any{
		preConwayLedgerDelegs,
		[]any{preConwayDelegsDelpl, []any{delpl, body}},
	}
}

// preConwayWithdrawalsFailure encodes withdrawals that do not drain their
// accounts as LEDGER does before it runs DELEGS
// (Shelley/Rules/Ledger.hs, testIncompleteAndMissingWithdrawals): the
// withdrawals from missing accounts, then the incomplete ones as a map from
// the account to the Mismatch of the amount withdrawn and the balance
// (Cardano/Ledger/State/Account.hs, categorizeWithdrawals).
func preConwayWithdrawalsFailure(e *eras.WithdrawalsError) (any, bool, error) {
	type entry struct {
		account lcommon.Address
		value   any
	}
	encode := func(entries []entry) (cbor.RawMessage, error) {
		slices.SortStableFunc(entries, func(a, b entry) int {
			return compareRewardAccount(a.account, b.account)
		})
		pairs := make([][2]any, 0, len(entries))
		for _, item := range entries {
			account, err := item.account.Bytes()
			if err != nil {
				return nil, fmt.Errorf("local-tx-submission: encode address: %w", err)
			}
			pairs = append(pairs, [2]any{account, item.value})
		}
		return ledgerMap(pairs)
	}
	var failures ledgerFailures
	if len(e.Missing) > 0 {
		missing := make([]entry, 0, len(e.Missing))
		for _, w := range e.Missing {
			missing = append(missing, entry{w.Account, w.Amount})
		}
		withdrawals, err := encode(missing)
		if err != nil {
			return nil, true, err
		}
		failures = append(failures, []any{preConwayLedgerWithdrawalsMissing, withdrawals})
	}
	if len(e.Incomplete) > 0 {
		incomplete := make([]entry, 0, len(e.Incomplete))
		for _, w := range e.Incomplete {
			incomplete = append(incomplete, entry{w.Account, []any{w.Amount, w.Balance}})
		}
		withdrawals, err := encode(incomplete)
		if err != nil {
			return nil, true, err
		}
		failures = append(failures, []any{preConwayLedgerWithdrawalsIncomplete, withdrawals})
	}
	if len(failures) == 0 {
		return nil, false, nil
	}
	return failures, true, nil
}

func preConwayDelegFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[shelley.StakeKeyAlreadyRegisteredError](cause); ok {
		return []any{preConwayDelegAlreadyRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.StakeKeyNotRegisteredError](cause); ok {
		return []any{preConwayDelegNotRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.StakeKeyNonZeroAccountBalanceError](cause); ok {
		return []any{preConwayDelegNonZeroBalance, e.Balance}, true
	}
	if e, ok := errorValue[shelley.DelegateUnregisteredStakeCredentialError](cause); ok {
		return []any{preConwayDelegDelegationImpossible, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.DelegateToUnregisteredPoolError](cause); ok {
		return []any{preConwayDelegDelegateeNotReg, e.PoolKeyHash.Bytes()}, true
	}
	if e, ok := errorValue[shelley.GenesisKeyNotInMappingError](cause); ok {
		return []any{preConwayDelegGenesisKeyNotMapped, e.GenesisKeyHash.Bytes()}, true
	}
	if e, ok := errorValue[shelley.DuplicateGenesisDelegateError](cause); ok {
		return []any{preConwayDelegDuplicateGenesisDel, e.DelegateKeyHash.Bytes()}, true
	}
	if e, ok := errorValue[shelley.DuplicateGenesisVRFError](cause); ok {
		return []any{preConwayDelegDuplicateGenesisVRF, e.VrfKeyHash.Bytes()}, true
	}
	return preConwayMIRFailure(cause)
}

// preConwayMIRFailure encodes the DELEG failures of a MIR certificate
// (Deleg.hs, delegTransition and checkSlotNotTooLate). Each Mismatch is the
// supplied value, then the expected one, and the pot is 0 for the reserves
// and 1 for the treasury (MIRPot). A coin outside the ledger's domain has
// no encoding.
func preConwayMIRFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[shelley.MIRCertificateTooLateinEpochError](cause); ok {
		return []any{preConwayDelegMIRTooLate, []any{e.Slot, e.Cutoff}}, true
	}
	if _, ok := errorValue[shelley.MIRTransferNotCurrentlyAllowedError](cause); ok {
		return []any{preConwayDelegMIRTransferDisabled}, true
	}
	if _, ok := errorValue[shelley.MIRNegativesNotCurrentlyAllowedError](cause); ok {
		return []any{preConwayDelegMIRNegativesDisabled}, true
	}
	if _, ok := errorValue[shelley.MIRProducesNegativeUpdateError](cause); ok {
		return []any{preConwayDelegMIRNegativeUpdate}, true
	}
	if e, ok := errorValue[shelley.InsufficientForInstantaneousRewardsError](cause); ok {
		required, err := ledgerCoin(e.Required, "instantaneous rewards")
		if err != nil {
			return nil, false
		}
		available, err := ledgerCoin(e.Available, "instantaneous rewards pot")
		if err != nil {
			return nil, false
		}
		return []any{
			preConwayDelegInsufficientForMIR,
			e.Source,
			[]any{required, available},
		}, true
	}
	if e, ok := errorValue[shelley.InsufficientForTransferError](cause); ok {
		available, err := ledgerCoin(e.Available, "instantaneous rewards pot")
		if err != nil {
			return nil, false
		}
		return []any{
			preConwayDelegInsufficientTransfer,
			e.Source,
			[]any{e.Amount, available},
		}, true
	}
	return nil, false
}

func preConwayPoolFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[shelley.StakePoolNotRegisteredOnKeyError](cause); ok {
		return []any{preConwayPoolNotRegistered, e.PoolKeyHash.Bytes()}, true
	}
	if e, ok := errorValue[shelley.StakePoolRetirementWrongEpochError](cause); ok {
		// Two Mismatch values encoded as three fields: the current epoch
		// the retirement must follow, the supplied epoch, and the last
		// epoch it may name (POOL rule, RetirePool).
		return []any{
			preConwayPoolRetirementEpoch,
			e.CurrentEpoch,
			e.Supplied,
			e.LimitEpoch,
		}, true
	}
	if e, ok := errorValue[shelley.StakePoolCostTooLowError](cause); ok {
		return []any{preConwayPoolCostTooLow, e.Supplied, e.Min}, true
	}
	if e, ok := errorValue[shelley.WrongNetworkPoolError](cause); ok {
		// The ledger's network precedes the reward account's.
		return []any{
			preConwayPoolWrongNetwork,
			e.Expected,
			e.Supplied,
			e.PoolKeyHash.Bytes(),
		}, true
	}
	if e, ok := errorValue[shelley.PoolMetadataHashTooBigError](cause); ok {
		return []any{preConwayPoolMetadataTooBig, e.PoolKeyHash.Bytes(), e.Supplied}, true
	}
	if e, ok := errorValue[shelley.VrfKeyHashAlreadyRegisteredError](cause); ok {
		return []any{
			preConwayPoolVRFRegistered,
			e.PoolKeyHash.Bytes(),
			e.VrfKeyHash.Bytes(),
		}, true
	}
	return nil, false
}

// preConwayPpupFailure encodes the PPUP failures: a proposer outside the
// genesis delegation map (the proposed genesis keys, then the map's), a
// proposal for the wrong epoch (current epoch, proposed epoch, then the
// VotingPeriod: 0 for this epoch, 1 for the next) and a protocol version
// that cannot follow the current one.
func preConwayPpupFailure(cause error) ([]any, bool) {
	if e, ok := errors.AsType[*eras.NonGenesisUpdateError](cause); ok {
		return []any{
			preConwayPpupNonGenesis,
			[]any{
				preConwaySet(sortedHashes(e.Proposed)),
				preConwaySet(sortedHashes(e.Genesis)),
			},
		}, true
	}
	if e, ok := errorValue[lcommon.ProtocolParameterUpdateEpochError](cause); ok {
		period := 0
		if e.ForNextEpoch {
			period = 1
		}
		return []any{preConwayPpupWrongEpoch, e.Current, e.Proposed, period}, true
	}
	if e, ok := errorValue[lcommon.ProtocolParameterUpdateVersionError](cause); ok {
		return []any{
			preConwayPpupCannotFollow,
			[]any{e.ProposedMajor, e.ProposedMinor},
		}, true
	}
	return nil, false
}

// preConwayUpdateFailure wraps a PPUP failure: UpdateFailure tag 7 of the
// Shelley, Allegra and Mary UTXO rule, and in Alonzo and Babbage the
// UTXOS UpdateFailure tag 2 inside UtxosFailure tag 7.
func preConwayUpdateFailure(era uint16, ppup []any) any {
	var body any
	switch era {
	case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary:
		body = []any{preConwayUtxoUpdateFailure, ppup}
	default:
		body = preConwayAlonzoUtxoBody(era, []any{
			gledger.UtxoFailureUtxosFailure,
			[]any{preConwayUtxosUpdateFailure, ppup},
		})
	}
	return []any{gledger.ApplyTxErrorUtxowFailure, preConwayUtxoLayer(era, body)}
}

// preConwayUtxosFailure encodes the phase-2 failures Alonzo and Babbage
// report from UTXOS: ValidationTagMismatch with the description of why the
// transaction's is-valid flag is wrong (Alonzo/Rules/Utxos.hs:353).
func preConwayUtxosFailure(cause error) (any, bool, error) {
	if failure, ok := preConwayCollectErrors(cause); ok {
		return failure, true, nil
	}
	_, noScripts := errorValue[lcommon.InvalidIsValidFlagError](cause)
	if _, ok := errorValue[lcommon.UnexpectedPlutusScriptSuccessError](cause); ok || noScripts {
		// A transaction declared invalid with no script to run passes the
		// scripts it runs, all none of them.
		return []any{
			preConwayUtxosTagMismatch,
			false,
			[]any{preConwayTagPassedUnexpected},
		}, true, nil
	}
	if scriptFailure, ok := errorValue[lcommon.PlutusScriptFailedError](cause); ok {
		var reconstructor plutusFailureReconstructor
		if !errors.As(cause, &reconstructor) {
			return nil, false, nil
		}
		reconstruction, err := reconstructor.PlutusFailureReconstruction()
		if err != nil {
			return nil, true, fmt.Errorf(
				"local-tx-submission: encode Plutus failure reconstruction: %w",
				err,
			)
		}
		message := scriptFailure.Error()
		if scriptFailure.Err != nil {
			message = scriptFailure.Err.Error()
		}
		return []any{
			preConwayUtxosTagMismatch,
			true,
			[]any{
				preConwayTagFailedUnexpected,
				[]any{[]any{preConwayPlutusFailure, message, reconstruction}},
			},
		}, true, nil
	}
	return nil, false, nil
}

// preConwayShelleyUtxowFailure wraps a Shelley UTXOW failure the way the era's
// UTXOW rule embeds it: ShelleyInAlonzo tag 0 in Alonzo, and that inside
// AlonzoInBabbage tag 1 in Babbage (Alonzo/Rules/Utxow.hs:181,
// Babbage/Rules/Utxow.hs:168).
func preConwayShelleyUtxowFailure(era uint16, failure any) any {
	switch era {
	case gledger.EraIdAlonzo:
		return []any{gledger.AlonzoUtxowShelleyInAlonzo, failure}
	case gledger.EraIdBabbage:
		return []any{
			gledger.BabbageUtxowAlonzoInBabbage,
			[]any{gledger.AlonzoUtxowShelleyInAlonzo, failure},
		}
	}
	return failure
}

// preConwayUtxowFailure encodes the failures UTXOW reports itself: the
// Shelley witness and metadata failures (Shelley/Rules/Utxow.hs:200-224)
// and Babbage's malformed script failures
// (Babbage/Rules/Utxow.hs:170-171).
func preConwayUtxowFailure(era uint16, cause error) (any, bool, error) {
	shelleyUtxow := func(constructor int, fields ...any) (any, bool, error) {
		return []any{
			gledger.ApplyTxErrorUtxowFailure,
			preConwayShelleyUtxowFailure(
				era,
				append([]any{constructor}, fields...),
			),
		}, true, nil
	}
	if era == gledger.EraIdAlonzo || era == gledger.EraIdBabbage {
		if failure, ok := preConwayAlonzoUtxowFailure(cause); ok {
			if era == gledger.EraIdBabbage {
				failure = []any{gledger.BabbageUtxowAlonzoInBabbage, failure}
			}
			return []any{gledger.ApplyTxErrorUtxowFailure, failure}, true, nil
		}
	}
	if e, ok := errors.AsType[*eras.MissingVKeyWitnessesError](cause); ok {
		return shelleyUtxow(
			preConwayUtxowMissingVKeyWitnesses,
			preConwaySet(sortedHashes(e.KeyHashes)),
		)
	}
	if e, ok := errors.AsType[*eras.InvalidWitnessesError](cause); ok {
		vkeys := make([]any, 0, len(e.VKeys))
		for _, vkey := range e.VKeys {
			vkeys = append(vkeys, vkey)
		}
		return shelleyUtxow(preConwayUtxowInvalidWitnesses, ledgerList(vkeys))
	}
	if e, ok := errors.AsType[*eras.NativeScriptsFailedError](cause); ok {
		return shelleyUtxow(
			preConwayUtxowScriptWitnessNotValidating,
			preConwaySet(sortedHashes(e.ScriptHashes)),
		)
	}
	if e, ok := errors.AsType[*scriptHashSet](cause); ok {
		constructor := preConwayUtxowMissingScriptWitnesses
		if e.extraneous {
			constructor = preConwayUtxowExtraneousScriptWitnesses
		}
		return shelleyUtxow(
			constructor,
			preConwaySet(sortedHashes(e.hashes)),
		)
	}
	if e, ok := errorValue[lcommon.MissingTransactionAuxiliaryDataHashError](cause); ok {
		return shelleyUtxow(
			preConwayUtxowMissingTxBodyMetadataHash,
			e.Hash.Bytes(),
		)
	}
	if e, ok := errorValue[lcommon.MissingTransactionMetadataError](cause); ok {
		return shelleyUtxow(preConwayUtxowMissingTxMetadata, e.Hash.Bytes())
	}
	if e, ok := errors.AsType[*eras.MIRInsufficientGenesisSigsError](cause); ok {
		return shelleyUtxow(
			preConwayUtxowMIRInsufficientGenesisSigs,
			preConwaySet(sortedHashes(e.Signatures)),
		)
	}
	if e, ok := errorValue[lcommon.ConflictingMetadataHashError](cause); ok {
		return shelleyUtxow(
			preConwayUtxowConflictingMetadataHash,
			[]any{e.Supplied.Bytes(), e.Expected.Bytes()},
		)
	}
	if era == gledger.EraIdBabbage {
		babbageUtxow := func(constructor int, hashes []lcommon.ScriptHash) (any, bool, error) {
			return []any{
				gledger.ApplyTxErrorUtxowFailure,
				[]any{
					constructor,
					preConwaySet(sortedHashes(hashes)),
				},
			}, true, nil
		}
		if e, ok := errorValue[lcommon.MalformedScriptWitnessesError](cause); ok {
			return babbageUtxow(
				preConwayBabbageMalformedScriptWitnesses,
				e.ScriptHashes,
			)
		}
		if e, ok := errorValue[lcommon.MalformedReferenceScriptsError](cause); ok {
			return babbageUtxow(
				preConwayBabbageMalformedReferenceScript,
				e.ScriptHashes,
			)
		}
	}
	return nil, false, nil
}

// preConwayUtxoLayer wraps a UTXO predicate failure in the era's UTXOW
// failure: Shelley UtxoFailure tag 4 (Shelley/Rules/Utxow.hs:200-203), or in
// Babbage UtxoFailure tag 2 (Babbage/Rules/Utxow.hs:169).
func preConwayUtxoLayer(era uint16, body any) any {
	if era == gledger.EraIdBabbage {
		return []any{gledger.BabbageUtxowUtxoFailure, body}
	}
	return preConwayShelleyUtxowFailure(
		era,
		[]any{preConwayUtxowUtxoFailure, body},
	)
}

// preConwayAlonzoUtxoBody wraps a failure of the Shelley..Alonzo UTXO
// predicate failures for the era: Babbage embeds the Alonzo failures with
// AlonzoInBabbageUtxoPredFailure tag 1 (Babbage/Rules/Utxo.hs:568).
func preConwayAlonzoUtxoBody(era uint16, body []any) any {
	if era == gledger.EraIdBabbage {
		return []any{gledger.BabbageUtxoAlonzoInBabbage, body}
	}
	return body
}

// preConwayUtxoFailure encodes the UTXO failures of the era wrapped in the
// ApplyTxErr UTXOW layer.
func preConwayUtxoFailure(era uint16, cause error) (any, bool, error) {
	body, ok, err := preConwayUtxoBody(era, cause)
	if !ok || err != nil {
		return nil, ok, err
	}
	return preConwayUtxoLayer(era, body), true, nil
}

func preConwayHasValue(era uint16) bool {
	return era != gledger.EraIdShelley && era != gledger.EraIdAllegra
}

func preConwayUtxoBody(era uint16, cause error) (any, bool, error) {
	alonzoBody := func(constructor int, fields ...any) (any, bool, error) {
		return preConwayAlonzoUtxoBody(
			era,
			append([]any{constructor}, fields...),
		), true, nil
	}
	if fee, ok := errorValue[shelley.FeeTooSmallUtxoError](cause); ok {
		provided, err := ledgerCoin(fee.Provided, "provided fee")
		if err != nil {
			return nil, true, err
		}
		minimum, err := ledgerCoin(fee.Min, "minimum fee")
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(preConwayUtxoFeeTooSmall, []any{provided, minimum})
	}
	if isInputSetEmpty(cause) {
		return alonzoBody(preConwayUtxoInputSetEmpty)
	}
	if e, ok := errorValue[shelley.BadInputsUtxoError](cause); ok {
		return alonzoBody(
			preConwayUtxoBadInputs,
			preConwaySet(sortedTxIns(e.Inputs)),
		)
	}
	if e, ok := errorValue[shelley.MaxTxSizeUtxoError](cause); ok {
		return alonzoBody(preConwayUtxoMaxTxSize, []any{e.TxSize, e.MaxTxSize})
	}
	if e, ok := errorValue[shelley.ValueNotConservedUtxoError](cause); ok &&
		!preConwayHasValue(era) && !isErrorValue[*eras.ValueNotConservedError](cause) {
		// Shelley and Allegra values are lovelace only, which the rule's
		// own failure carries.
		consumed, err := ledgerCoin(e.Consumed, "consumed value")
		if err != nil {
			return nil, true, err
		}
		produced, err := ledgerCoin(e.Produced, "produced value")
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(
			preConwayUtxoValueNotConserved,
			[]any{consumed, produced},
		)
	}
	if e, ok := errors.AsType[*eras.ValueNotConservedError](cause); ok {
		consumed, produced, err := preConwayValues(era, e)
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(
			preConwayUtxoValueNotConserved,
			[]any{consumed, produced},
		)
	}
	if e, ok := errorValue[shelley.ExpiredUtxoError](cause); ok &&
		era == gledger.EraIdShelley {
		// ExpiredUTxO (Mismatch RelLTEQ SlotNo): the ttl, then the slot
		// (Shelley/Rules/Utxo.hs, validateTimeToLive).
		return alonzoBody(preConwayUtxoExpiredOrValidity, []any{e.Ttl, e.Slot})
	}
	if e, ok := errors.AsType[*eras.OutsideValidityIntervalError](cause); ok &&
		era != gledger.EraIdShelley {
		// OutsideValidityIntervalUTxO ValidityInterval SlotNo
		// (Allegra/Rules/Utxo.hs, validateOutsideValidityIntervalUTxO).
		return alonzoBody(
			preConwayUtxoExpiredOrValidity,
			[]any{
				strictMaybe(e.InvalidBefore),
				strictMaybe(e.InvalidHereafter),
			},
			e.Slot,
		)
	}
	if e, ok := errorValue[shelley.WrongNetworkError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs, compareLedgerAddr)
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(preConwayUtxoWrongNetwork, e.NetId, preConwaySet(addrs))
	}
	if e, ok := errorValue[shelley.WrongNetworkWithdrawalError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs, compareRewardAccount)
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(
			preConwayUtxoWrongNetworkWithdrawal,
			e.NetId,
			preConwaySet(addrs),
		)
	}
	if e, ok := errorValue[shelley.OutputBootAddrAttrsTooBigError](cause); ok {
		outs, err := preConwayTxOuts(e.Outputs)
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(preConwayUtxoOutputBootAddrAttrs, outs)
	}
	if failure, ok, err := preConwayOutputSizeFailure(era, cause); ok || err != nil {
		return failure, ok, err
	}
	if era == gledger.EraIdShelley || era == gledger.EraIdAllegra ||
		era == gledger.EraIdMary {
		return nil, false, nil
	}
	return preConwayAlonzoUtxoBody2(era, cause)
}

// preConwayOutputSizeFailure encodes the minimum and maximum output size
// failures. Shelley, Allegra, Mary and Alonzo report the offending outputs
// (Shelley/Rules/Utxo.hs:243, Allegra/Rules/Utxo.hs:353,358,
// Alonzo/Rules/Utxo.hs:670,680); Alonzo reports each too-big output as
// (serialized size, limit, output). Babbage replaces the minimum output
// failure with BabbageOutputTooSmallUTxO, which pairs each output with its
// minimum (Babbage/Rules/Utxo.hs:570).
func preConwayOutputSizeFailure(era uint16, cause error) (any, bool, error) {
	if e, ok := errors.AsType[*eras.OutputTooSmallError](cause); ok &&
		era == gledger.EraIdBabbage {
		entries := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			out, err := ledgerTxOut(entry.Output)
			if err != nil {
				return nil, true, err
			}
			entries = append(entries, []any{out, entry.MinCoin})
		}
		return []any{
			gledger.BabbageUtxoOutputTooSmallUTxO,
			ledgerList(entries),
		}, true, nil
	}
	if e, ok := errorValue[shelley.OutputTooSmallUtxoError](cause); ok &&
		era != gledger.EraIdBabbage {
		outs, err := preConwayTxOuts(e.Outputs)
		if err != nil {
			return nil, true, err
		}
		return []any{preConwayUtxoOutputTooSmall, outs}, true, nil
	}
	if e, ok := errors.AsType[*eras.OutputTooBigError](cause); ok &&
		(era == gledger.EraIdAlonzo || era == gledger.EraIdBabbage) {
		entries := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			out, err := ledgerTxOut(entry.Output)
			if err != nil {
				return nil, true, err
			}
			entries = append(entries, []any{entry.Size, e.MaxValueSize, out})
		}
		return preConwayAlonzoUtxoBody(
			era,
			[]any{preConwayUtxoOutputTooBig, ledgerList(entries)},
		), true, nil
	}
	if e, ok := errorValue[mary.OutputTooBigUtxoError](cause); ok &&
		era == gledger.EraIdMary {
		outs, err := preConwayTxOuts(e.Outputs)
		if err != nil {
			return nil, true, err
		}
		return []any{preConwayUtxoOutputTooBig, outs}, true, nil
	}
	return nil, false, nil
}

// preConwayAlonzoUtxoBody2 encodes the Alonzo and Babbage UTXO failures that
// Shelley, Allegra and Mary lack.
func preConwayAlonzoUtxoBody2(era uint16, cause error) (any, bool, error) {
	alonzoBody := func(constructor int, fields ...any) (any, bool, error) {
		return preConwayAlonzoUtxoBody(
			era,
			append([]any{constructor}, fields...),
		), true, nil
	}
	if e, ok := errorValue[alonzo.InsufficientCollateralError](cause); ok {
		// InsufficientCollateral DeltaCoin Coin: the balance, then the
		// required collateral (Alonzo/Rules/Utxo.hs, validateInsufficientCollateral).
		return alonzoBody(
			preConwayUtxoInsufficientCollateral,
			e.Provided,
			e.Required,
		)
	}
	if e, ok := errors.AsType[*eras.CollateralValueError](cause); ok {
		value, err := ledgerValue(e.Value, "collateral value")
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(preConwayUtxoCollateralContainsNonAd, value)
	}
	if e, ok := errorValue[alonzo.ExUnitsTooBigUtxoError](cause); ok {
		// Mismatch RelLTEQ OrdExUnits: the total, then the limit.
		return alonzoBody(
			preConwayUtxoExUnitsTooBig,
			[]any{ledgerExUnits(e.TotalExUnits), ledgerExUnits(e.MaxTxExUnits)},
		)
	}
	if e, ok := errorValue[lcommon.WrongTransactionNetworkIdError](cause); ok {
		// Mismatch RelEQ Network: the body's network, then the ledger's
		// (validateWrongNetworkInTxBody).
		return alonzoBody(
			preConwayUtxoWrongNetworkInTxBody,
			[]any{e.TxNetworkId, e.LedgerNetworkId},
		)
	}
	if slot, ok := outsideForecastSlot(cause); ok {
		return alonzoBody(preConwayUtxoOutsideForecast, slot)
	}
	if e, ok := errorValue[babbage.TooManyCollateralInputsError](cause); ok {
		return alonzoBody(
			preConwayUtxoTooManyCollateral,
			[]any{e.Provided, e.Max},
		)
	}
	if e, ok := errorValue[alonzo.TooManyCollateralInputsError](cause); ok {
		// Mismatch RelLTEQ Word16: the count, then the limit.
		return alonzoBody(
			preConwayUtxoTooManyCollateral,
			[]any{e.Provided, e.Max},
		)
	}
	if _, ok := errorValue[alonzo.NoCollateralInputsError](cause); ok {
		return alonzoBody(preConwayUtxoNoCollateralInputs)
	}
	if e, ok := errors.AsType[*eras.ScriptsNotPaidError](cause); ok {
		// ScriptsNotPaidUTxO (UTxO era): the collateral outputs by input.
		pairs := make([][2]any, 0, len(e.Utxos))
		for _, utxo := range e.Utxos {
			out, err := ledgerTxOut(utxo.Output)
			if err != nil {
				return nil, true, err
			}
			pairs = append(pairs, [2]any{
				[]any{utxo.Id.Id().Bytes(), utxo.Id.Index()},
				out,
			})
		}
		utxo, err := ledgerMap(pairs)
		if err != nil {
			return nil, true, err
		}
		return alonzoBody(preConwayUtxoScriptsNotPaid, utxo)
	}
	if era != gledger.EraIdBabbage {
		return nil, false, nil
	}
	if e, ok := errorValue[babbage.IncorrectTotalCollateralFieldError](cause); ok {
		return []any{
			preConwayBabbageIncorrectTotalCollateral,
			e.Provided,
			e.TotalCollateral,
		}, true, nil
	}
	if e, ok := errorValue[babbage.NonDisjointRefInputsError](cause); ok {
		// NonEmpty TxIn is a list.
		return []any{
			preConwayBabbageNonDisjointRefInputs,
			ledgerList(sortedTxIns(e.Inputs)),
		}, true, nil
	}
	return nil, false, nil
}

func preConwayTxOuts(outputs []lcommon.TransactionOutput) (any, error) {
	outs := make([]any, 0, len(outputs))
	for _, output := range outputs {
		out, err := ledgerTxOut(output)
		if err != nil {
			return nil, err
		}
		outs = append(outs, out)
	}
	return ledgerList(outs), nil
}

// preConwayValues encodes the consumed and produced values of a
// ValueNotConservedUTxO: a Coin in Shelley and Allegra, a MaryValue after
// (Shelley/Rules/Utxo.hs, validateValueNotConservedUTxO).
func preConwayValues(
	era uint16,
	e *eras.ValueNotConservedError,
) (any, any, error) {
	if !preConwayHasValue(era) {
		consumed, err := ledgerCoin(e.Consumed.Coin, "consumed value")
		if err != nil {
			return nil, nil, err
		}
		produced, err := ledgerCoin(e.Produced.Coin, "produced value")
		if err != nil {
			return nil, nil, err
		}
		return consumed, produced, nil
	}
	consumed, err := ledgerValue(e.Consumed, "consumed value")
	if err != nil {
		return nil, nil, err
	}
	produced, err := ledgerValue(e.Produced, "produced value")
	if err != nil {
		return nil, nil, err
	}
	return consumed, produced, nil
}

// preConwaySet encodes a set below protocol version 9: no tag 258, and an
// indefinite-length list above the ledger length threshold
// (Binary/Encoding/Encoder.hs encodeSet).
func preConwaySet(items []any) any {
	return ledgerList(items)
}

// AlonzoUtxowPredFailure constructors (Alonzo/Rules/Utxow.hs, EncCBOR
// AlonzoUtxowPredFailure), which Babbage embeds with
// AlonzoInBabbageUtxowPredFailure.
const (
	preConwayAlonzoMissingRedeemers      = 1
	preConwayAlonzoMissingRequiredDatums = 2
	preConwayAlonzoNotAllowedSupplement  = 3
	preConwayAlonzoUnspendableNoDatum    = 6
	preConwayAlonzoExtraRedeemers        = 7
)

// preConwayAlonzoUtxowFailure encodes the AlonzoUtxowPredFailure the
// Alonzo and Babbage witness rules report beyond the Shelley ones, in the
// order missingRequiredDatums and hasExactSetOfRedeemers check them.
func preConwayAlonzoUtxowFailure(cause error) ([]any, bool) {
	if e, ok := errors.AsType[*eras.UnspendableNoDatumHashError](cause); ok {
		return []any{
			preConwayAlonzoUnspendableNoDatum,
			preConwaySet(sortedTxIns(e.Inputs)),
		}, true
	}
	if e, ok := errors.AsType[*eras.MissingRequiredDatumsError](cause); ok {
		return []any{
			preConwayAlonzoMissingRequiredDatums,
			preConwaySet(datumHashItems(e.Missing)),
			preConwaySet(datumHashItems(e.Received)),
		}, true
	}
	if e, ok := errors.AsType[*eras.SupplementalDatumsError](cause); ok {
		rejected, ok := errorValue[lcommon.NotAllowedSupplementalDatumsError](e.Err)
		if !ok {
			return nil, false
		}
		hashes := slices.Clone(rejected.DatumHashes)
		slices.SortFunc(hashes, func(a, b lcommon.Blake2b256) int {
			return bytes.Compare(a[:], b[:])
		})
		// The rejected datum hashes, then the accepted ones.
		return []any{
			preConwayAlonzoNotAllowedSupplement,
			preConwaySet(datumHashItems(slices.Compact(hashes))),
			preConwaySet(datumHashItems(e.Acceptable)),
		}, true
	}
	if e, ok := errors.AsType[*eras.MissingRedeemerError](cause); ok &&
		len(e.Purposes) > 0 {
		// NonEmpty (PlutusPurpose AsItem, ScriptHash).
		missing := make([]any, 0, len(e.Purposes))
		for _, purpose := range e.Purposes {
			missing = append(missing, []any{
				[]any{uint(purpose.Tag), purpose.Item},
				purpose.ScriptHash.Bytes(),
			})
		}
		return []any{preConwayAlonzoMissingRedeemers, ledgerList(missing)}, true
	}
	if e, ok := errors.AsType[*eras.ExtraRedeemersError](cause); ok {
		// NonEmpty (PlutusPurpose AsIx): the tag and the index.
		extra := make([]any, 0, len(e.Redeemers))
		for _, key := range e.Redeemers {
			extra = append(extra, []any{uint(key.Tag), key.Index})
		}
		return []any{preConwayAlonzoExtraRedeemers, ledgerList(extra)}, true
	}
	if e, ok := errors.AsType[*eras.ScriptIntegrityHashMismatchError](cause); ok &&
		(e.Supplied != nil || e.Expected != nil) {
		// PPViewHashesDontMatch (Mismatch RelEQ (StrictMaybe
		// ScriptIntegrityHash)): these eras end below protocol version 11,
		// where checkScriptIntegrityHash switches constructor.
		return []any{
			preConwayAlonzoPPViewHashes,
			[]any{strictMaybe(e.Supplied), strictMaybe(e.Expected)},
		}, true
	}
	return nil, false
}

// preConwayCollectErrors encodes the UTXOS CollectErrors failure
// (Alonzo/Rules/Utxos.hs, tag 1) with its CollectError entries
// (Alonzo/Plutus/Context.hs): NoRedeemer, NoCostModel, and BadTranslation
// with the Babbage context error (Babbage/TxInfo.hs).
func preConwayCollectErrors(cause error) (any, bool) {
	var errs []error
	if e, ok := errors.AsType[*eras.CollectErrorsError](cause); ok {
		errs = e.Errs
	} else if e, ok := errors.AsType[*eras.NoCostModelError](cause); ok {
		errs = []error{e}
	} else if e, ok := errors.AsType[*eras.BabbageTranslationError](cause); ok {
		errs = []error{e}
	} else {
		return nil, false
	}
	entries := make([]any, 0, len(errs))
	for _, err := range errs {
		if e, ok := errors.AsType[*eras.NoRedeemerError](err); ok {
			entries = append(entries, []any{
				collectErrorNoRedeemer,
				[]any{uint(e.Tag), e.Item},
			})
			continue
		}
		if e, ok := errors.AsType[*eras.NoCostModelError](err); ok {
			entries = append(entries, []any{collectErrorNoCostModel, e.Language})
			continue
		}
		e, ok := errors.AsType[*eras.BabbageTranslationError](err)
		if !ok {
			return nil, false
		}
		entry, ok := babbageBadTranslation(e)
		if !ok {
			return nil, false
		}
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return nil, false
	}
	return []any{conwayUtxosCollectErrors, ledgerList(entries)}, true
}

// BabbageContextError constructors (Babbage/TxInfo.hs).
const (
	babbageContextByronTxOut       = 0
	babbageContextReferenceScripts = 5
	babbageContextReferenceInputs  = 6
)

func babbageBadTranslation(e *eras.BabbageTranslationError) (any, bool) {
	if e.Redeemers <= 0 {
		return nil, false
	}
	var contextError []any
	switch {
	case len(e.ReferenceInputs) > 0:
		contextError = []any{
			babbageContextReferenceInputs,
			preConwaySet(sortedTxIns(e.ReferenceInputs)),
		}
	default:
		var source []any
		switch {
		case e.Input != nil:
			source = []any{
				txOutSourceInput,
				[]any{e.Input.Id().Bytes(), e.Input.Index()},
			}
		case e.Output != nil:
			source = []any{txOutSourceOutput, *e.Output}
		default:
			return nil, false
		}
		constructor := babbageContextInlineDatumsUnsupported
		switch {
		case e.ReferenceScript:
			constructor = babbageContextReferenceScripts
		case e.Byron:
			constructor = babbageContextByronTxOut
		}
		contextError = []any{constructor, source}
	}
	return []any{collectErrorBadTranslation, contextError}, true
}
