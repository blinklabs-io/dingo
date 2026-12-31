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
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// Constructor tags from the EncCBOR instances in cardano-ledger
// eras/dijkstra/impl/src/Cardano/Ledger/Dijkstra/Rules/{Ledger,Entities,
// Utxo,Gov,GovCert,Pool}.hs.
const (
	dijkstraLedgerEntitiesFailure       = 2
	dijkstraLedgerGovFailure            = 3
	dijkstraLedgerTreasuryValueMismatch = 4
	dijkstraLedgerTxRefScriptsSizeBig   = 5

	dijkstraEntitiesCertsFailure                  = 0
	dijkstraEntitiesDirectDepositAccountsMissing  = 7
	dijkstraEntitiesMissingIntervalAccounts       = 9
	dijkstraEntitiesBalancesOutsideIntervals      = 10
	dijkstraEntitiesMissingStartingAccounts       = 12
	dijkstraEntitiesBalancesOutsideStartIntervals = 13
)

// marshalDijkstraApplyTxErr encodes err as the Dijkstra ApplyTxErr: a list of
// DijkstraMempoolPredFailure, each a LEDGER failure, the mempool text
// failure, or AllInputsAreSpent.
func marshalDijkstraApplyTxErr(err error) ([]byte, error) {
	causes := mergeMissingVKeyWitnesses(
		ledgerTxSubmissionCauses(err, isDijkstraLedgerFailure),
	)
	failures := make([]any, 0, len(causes))
	invalidPrev := map[string]struct{}{}
	for _, cause := range causes {
		failure, ok, err := dijkstraApplyTxFailure(cause)
		if err != nil {
			return nil, err
		}
		if !ok {
			failures = append(
				failures,
				[]any{dijkstraMempoolFailure, cause.Error()},
			)
			continue
		}
		for _, item := range failure {
			if proposal, ok := dijkstraInvalidPrevGovActionId(item); ok {
				if _, seen := invalidPrev[string(proposal)]; seen {
					continue
				}
				invalidPrev[string(proposal)] = struct{}{}
			}
			failures = append(failures, item)
		}
	}
	return cbor.Encode(
		[]any{[]any{gledger.EraIdDijkstra, ledgerList(failures)}},
	)
}

func isDijkstraLedgerFailure(cause error) bool {
	_, ok, _ := dijkstraApplyTxFailure(cause)
	return ok
}

// dijkstraApplyTxFailure encodes cause as the DijkstraMempoolPredFailure
// values cardano-node reports for it. A cause with no exact encoding is not
// matched, so it keeps the mempool-failure text.
func dijkstraApplyTxFailure(cause error) ([]any, bool, error) {
	if _, ok := errors.AsType[*eras.AllInputsSpentError](cause); ok {
		return []any{[]any{dijkstraMempoolAllInputsAreSpent}}, true, nil
	}
	// The MEMPOOL and UTXO rules judge the top-level transaction alone, so
	// its level is known even when it carries sub-transactions.
	if isInputSetEmpty(cause) {
		return dijkstraLedger(dijkstraUtxoFailure(
			[]any{gledger.ConwayUtxoInputSetEmptyUTxO},
		)), true, nil
	}
	if _, ok := errors.AsType[*eras.SubTransactionLevelFailureError](cause); ok {
		return nil, false, nil
	}
	// How the ledger reports a sub-transaction's script failure has not
	// been established.
	if level, ok := errorValue[gdijkstra.PlutusScriptLevelFailedError](cause); ok &&
		level.SubTransactionIndex != nil {
		return nil, false, nil
	}
	if e, ok := errors.AsType[*eras.DijkstraAccountsFailureError](cause); ok {
		failure, ok, err := dijkstraAccountsFailure(e)
		if !ok || err != nil {
			return nil, ok, err
		}
		return dijkstraLedger([]any{dijkstraLedgerEntitiesFailure, failure}),
			true, nil
	}
	// cardano-ledger reports every failing native script, and every missing
	// and every extraneous script, as one set; the Dijkstra rules name only
	// the first, so unless the set is attached the cause keeps its text.
	_, nativeSet := errors.AsType[*eras.NativeScriptsFailedError](cause)
	if (!nativeSet && isErrorValue[conway.NativeScriptFailedError](cause)) ||
		isErrorValue[lcommon.MissingScriptWitnessesError](cause) ||
		isErrorValue[lcommon.ExtraneousScriptWitnessesError](cause) {
		return nil, false, nil
	}
	failure, ok, err := conwayLedgerFailure(cause)
	if !ok || err != nil {
		return nil, ok, err
	}
	conwayFailures := []any{failure}
	if several, ok := failure.(ledgerFailures); ok {
		conwayFailures = several
	}
	ret := make([]any, 0, len(conwayFailures))
	for _, conwayFailure := range conwayFailures {
		translated, ok := dijkstraFromConwayLedgerFailure(conwayFailure)
		if !ok {
			return nil, false, nil
		}
		ret = append(ret, translated)
	}
	return ret, true, nil
}

func dijkstraLedger(failure []any) []any {
	return []any{[]any{dijkstraMempoolLedgerFailure, failure}}
}

func dijkstraUtxoFailure(failure []any) []any {
	return []any{
		dijkstraLedgerUtxowFailure,
		[]any{gledger.ConwayUtxowUtxoFailure, failure},
	}
}

// dijkstraAccountsFailure encodes an ENTITIES account failure. Each map is
// keyed by AccountAddress, whose Ord is the network, then the credential.
func dijkstraAccountsFailure(
	e *eras.DijkstraAccountsFailureError,
) (any, bool, error) {
	var constructor int
	value := func(entry eras.DijkstraAccountEntry) any { return entry.Interval }
	switch {
	case isErrorValue[gdijkstra.DirectDepositAccountsMissingError](e.Err):
		constructor = dijkstraEntitiesDirectDepositAccountsMissing
		value = func(entry eras.DijkstraAccountEntry) any { return entry.Coin }
	case isErrorValue[gdijkstra.MissingAccountsInBalanceIntervalsError](e.Err):
		missing, _ := errorValue[gdijkstra.MissingAccountsInBalanceIntervalsError](e.Err)
		constructor = dijkstraEntitiesMissingIntervalAccounts
		if missing.Starting {
			constructor = dijkstraEntitiesMissingStartingAccounts
		}
	case isErrorValue[gdijkstra.BalancesOutsideAccountBalanceIntervalsError](e.Err):
		outside, _ := errorValue[gdijkstra.BalancesOutsideAccountBalanceIntervalsError](e.Err)
		constructor = dijkstraEntitiesBalancesOutsideIntervals
		if outside.Starting {
			constructor = dijkstraEntitiesBalancesOutsideStartIntervals
		}
		value = func(entry eras.DijkstraAccountEntry) any {
			return []any{entry.Coin, entry.Interval}
		}
	default:
		return nil, false, nil
	}
	type keyed struct {
		account lcommon.Address
		entry   eras.DijkstraAccountEntry
	}
	accounts := make([]keyed, 0, len(e.Accounts))
	for _, entry := range e.Accounts {
		if entry.Interval == nil &&
			constructor != dijkstraEntitiesDirectDepositAccountsMissing {
			return nil, false, nil
		}
		account, err := lcommon.NewAddressFromBytes(entry.Account)
		if err != nil {
			return nil, true, fmt.Errorf(
				"local-tx-submission: decode reward account: %w",
				err,
			)
		}
		accounts = append(accounts, keyed{account: account, entry: entry})
	}
	slices.SortStableFunc(accounts, func(a, b keyed) int {
		return compareRewardAccount(a.account, b.account)
	})
	pairs := make([][2]any, 0, len(accounts))
	for _, account := range accounts {
		pairs = append(pairs, [2]any{account.entry.Account, value(account.entry)})
	}
	encoded, err := ledgerMap(pairs)
	if err != nil {
		return nil, true, err
	}
	return []any{constructor, encoded}, true, nil
}

// dijkstraFromConwayLedgerFailure re-encodes a ConwayLedgerPredFailure as the
// DijkstraMempoolPredFailure for the same failure. Dijkstra renumbers LEDGER,
// moves certificates under ENTITIES, drops two UTXO constructors and encodes
// most Mismatch fields as a nested pair where Conway inlines them, so only
// constructors whose Dijkstra encoding is known are translated.
func dijkstraFromConwayLedgerFailure(failure any) (any, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok {
		return nil, false
	}
	var ledger []any
	switch tag {
	case gledger.ConwayLedgerUtxowFailure:
		if len(fields) != 1 {
			return nil, false
		}
		utxow, ok := dijkstraFromConwayUtxow(fields[0])
		if !ok {
			return nil, false
		}
		ledger = []any{dijkstraLedgerUtxowFailure, utxow}
	case conwayLedgerCertsFailure:
		if len(fields) != 1 {
			return nil, false
		}
		certs, ok := dijkstraFromConwayCerts(fields[0])
		if !ok {
			return nil, false
		}
		ledger = []any{
			dijkstraLedgerEntitiesFailure,
			[]any{dijkstraEntitiesCertsFailure, certs},
		}
	case conwayLedgerGovFailure:
		if len(fields) != 1 {
			return nil, false
		}
		gov, ok := dijkstraFromConwayGov(fields[0])
		if !ok {
			return nil, false
		}
		ledger = []any{dijkstraLedgerGovFailure, gov}
	case conwayLedgerTreasuryValueMismatch:
		// Conway inlines the swapped Mismatch: expected, then supplied.
		if len(fields) != 2 {
			return nil, false
		}
		ledger = []any{
			dijkstraLedgerTreasuryValueMismatch,
			[]any{fields[1], fields[0]},
		}
	case conwayLedgerTxRefScriptsSizeTooBig:
		if len(fields) != 2 {
			return nil, false
		}
		ledger = []any{dijkstraLedgerTxRefScriptsSizeBig, []any{fields[0], fields[1]}}
	case conwayLedgerMempoolFailure:
		if len(fields) != 1 {
			return nil, false
		}
		return []any{dijkstraMempoolFailure, fields[0]}, true
	default:
		return nil, false
	}
	return []any{dijkstraMempoolLedgerFailure, ledger}, true
}

// Conway UTXOW constructors that Dijkstra encodes alike. ConflictingMetadataHash
// (7) and PPViewHashesDontMatch (13) nest their Mismatch in Dijkstra.
var dijkstraSameUtxow = []int{1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18}

func dijkstraFromConwayUtxow(failure any) (any, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok {
		return nil, false
	}
	switch {
	case tag == gledger.ConwayUtxowUtxoFailure:
		if len(fields) != 1 {
			return nil, false
		}
		utxo, ok := dijkstraFromConwayUtxo(fields[0])
		if !ok {
			return nil, false
		}
		return []any{tag, utxo}, true
	case tag == gledger.ConwayUtxowConflictingMetadataHash,
		tag == gledger.ConwayUtxowPPViewHashesDontMatch:
		if len(fields) != 2 {
			return nil, false
		}
		return []any{tag, []any{fields[0], fields[1]}}, true
	case slices.Contains(dijkstraSameUtxow, tag):
		return failure, true
	}
	return nil, false
}

// dijkstraFromConwayUtxo maps a ConwayUtxoPredFailure. Dijkstra drops
// WrongNetworkWithdrawal (8) and OutputTooSmallUTxO (9), so each later
// constructor moves down one, and it nests the Mismatch that Conway inlines,
// unswapped: supplied, then expected. UTXOS is the Conway type
// (Dijkstra/Rules/Utxos.hs); only its ValidationTagMismatch is translated,
// since CollectErrors carries era-specific script context errors.
func dijkstraFromConwayUtxo(failure any) (any, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok {
		return nil, false
	}
	pair := func(newTag int, swapped bool) (any, bool) {
		if len(fields) != 2 {
			return nil, false
		}
		if swapped {
			return []any{newTag, []any{fields[1], fields[0]}}, true
		}
		return []any{newTag, []any{fields[0], fields[1]}}, true
	}
	switch tag {
	case gledger.ConwayUtxoUtxosFailure:
		if len(fields) != 1 {
			return nil, false
		}
		utxos, _, ok := ledgerConstructor(fields[0])
		if !ok || utxos != conwayUtxosValidationTagMismatch {
			return nil, false
		}
		return failure, true
	case gledger.ConwayUtxoBadInputsUTxO,
		gledger.ConwayUtxoOutsideValidityIntervalUTxO,
		gledger.ConwayUtxoInputSetEmptyUTxO,
		gledger.ConwayUtxoWrongNetwork:
		return failure, true
	case gledger.ConwayUtxoMaxTxSizeUTxO,
		gledger.ConwayUtxoValueNotConservedUTxO:
		return pair(tag, false)
	case gledger.ConwayUtxoFeeTooSmallUTxO:
		return pair(tag, true)
	case gledger.ConwayUtxoExUnitsTooBigUTxO,
		gledger.ConwayUtxoWrongNetworkInTxBody,
		gledger.ConwayUtxoTooManyCollateralInputs:
		return pair(tag-1, true)
	case gledger.ConwayUtxoOutputBootAddrAttrsTooBig,
		gledger.ConwayUtxoOutputTooBigUTxO,
		gledger.ConwayUtxoInsufficientCollateral,
		gledger.ConwayUtxoScriptsNotPaidUTxO,
		gledger.ConwayUtxoCollateralContainsNonADA,
		gledger.ConwayUtxoOutsideForecast,
		gledger.ConwayUtxoNoCollateralInputs,
		gledger.ConwayUtxoIncorrectTotalCollateral,
		gledger.ConwayUtxoBabbageOutputTooSmallUTxO,
		gledger.ConwayUtxoBabbageNonDisjointRefInputs:
		return append([]any{tag - 1}, fields...), true
	}
	return nil, false
}

// dijkstraFromConwayCerts maps a ConwayCertsPredFailure. Dijkstra keeps the
// Conway CERTS, CERT and DELEG types, but its POOL and GOVCERT types nest
// some Mismatch fields, and withdrawals move out of CERTS into ENTITIES.
func dijkstraFromConwayCerts(failure any) (any, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok || tag != conwayCertsCertFailure || len(fields) != 1 {
		return nil, false
	}
	certTag, certFields, ok := ledgerConstructor(fields[0])
	if !ok || len(certFields) != 1 {
		return nil, false
	}
	inner, innerFields, ok := ledgerConstructor(certFields[0])
	if !ok {
		return nil, false
	}
	switch certTag {
	case conwayCertDelegFailure:
		return failure, true
	case conwayCertPoolFailure:
		switch inner {
		case shelleyPoolNotRegisteredOnKey,
			shelleyPoolMetadataHashTooBig,
			shelleyPoolVRFKeyHashAlreadyRegistered:
			return failure, true
		}
	case conwayCertGovCertFailure:
		switch inner {
		case conwayGovCertDRepAlreadyRegistered,
			conwayGovCertDRepNotRegistered,
			conwayGovCertCommitteeResigned,
			conwayGovCertCommitteeIsUnknown:
			return failure, true
		case conwayGovCertDRepIncorrectDeposit,
			conwayGovCertDRepIncorrectRefund:
			if len(innerFields) != 2 {
				return nil, false
			}
			return []any{tag, []any{certTag, []any{
				inner,
				[]any{innerFields[0], innerFields[1]},
			}}}, true
		}
	}
	return nil, false
}

// dijkstraFromConwayGov maps a ConwayGovPredFailure. The constructors are
// the same; ProposalDepositIncorrect and ProposalCantFollow nest the Mismatch
// Conway inlines.
func dijkstraFromConwayGov(failure any) (any, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok {
		return nil, false
	}
	switch tag {
	case conwayGovProposalDepositIncorrect:
		if len(fields) != 2 {
			return nil, false
		}
		return []any{tag, []any{fields[0], fields[1]}}, true
	case conwayGovProposalCantFollow:
		if len(fields) != 3 {
			return nil, false
		}
		return []any{tag, fields[0], []any{fields[1], fields[2]}}, true
	}
	return failure, true
}

// dijkstraInvalidPrevGovActionId returns the proposal of a Dijkstra
// InvalidPrevGovActionId failure.
func dijkstraInvalidPrevGovActionId(failure any) (cbor.RawMessage, bool) {
	tag, fields, ok := ledgerConstructor(failure)
	if !ok || tag != dijkstraMempoolLedgerFailure || len(fields) != 1 {
		return nil, false
	}
	// Dijkstra keeps Conway's LEDGER tag for GOV.
	return invalidPrevGovActionIdProposal(fields[0])
}

// ledgerConstructor splits an encoded sum-type value into its tag and
// fields.
func ledgerConstructor(value any) (int, []any, bool) {
	items, ok := value.([]any)
	if !ok || len(items) == 0 {
		return 0, nil, false
	}
	tag, ok := items[0].(int)
	if !ok {
		return 0, nil, false
	}
	return tag, items[1:], true
}
