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

package eras

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// TranslationError is a Conway Plutus script-context failure carrying what
// cardano-node reports for it: Redeemers counts the redeemers whose script
// cannot see the transaction, and the node reports a BadTranslation for the
// first of them. For an inline datum
// under PlutusV1, InlineDatumInput names the first input spent or referenced
// whose output holds one, or else InlineDatumOutput the index of the first
// such output created. Err is the rule's own failure.
type TranslationError struct {
	Redeemers         int
	InlineDatumInput  lcommon.TransactionInput
	InlineDatumOutput *uint32
	Err               error
}

func (e *TranslationError) Error() string { return e.Err.Error() }
func (e *TranslationError) Unwrap() error { return e.Err }

// translationDetail counts the redeemers whose script language cannot see
// the transaction, as collectPlutusScriptsWithContext
// (Alonzo/Plutus/Evaluate.hs) builds one context per needed script and
// reports each failure. A treasury donation is hidden from PlutusV1 and
// PlutusV2; an inline datum from PlutusV1, which the Conway TxInfo
// translates spent inputs, then reference inputs, then outputs for.
func translationDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	if ls == nil {
		return err
	}
	_, donation := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](err)
	// guardConwayFeaturesForPlutusV1V2 (Conway/TxInfo.hs) rejects voting
	// procedures, proposal procedures, a donation and a current treasury
	// value, in that order, before any input is translated. The node then
	// reports the earlier feature, which carries no detail here.
	if len(tx.VotingProcedures()) > 0 || len(tx.ProposalProcedures()) > 0 {
		return err
	}
	if !donation {
		if amount := tx.Donation(); amount != nil && amount.Sign() > 0 {
			return err
		}
		if conwayCurrentTreasuryValuePresent(tx) {
			return err
		}
	}
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err
	}
	detail := &TranslationError{Err: err}
	for _, redeemer := range evaluationRedeemers(
		tx,
		scriptInputs.resolvedInputsMap,
		protocolMajorVersion(pp),
	) {
		if redeemer.purpose == nil {
			continue
		}
		switch redeemerScript(scriptInputs.scripts, redeemer.purpose.ScriptHash()).(type) {
		case lcommon.PlutusV1Script:
			detail.Redeemers++
		case lcommon.PlutusV2Script:
			if donation {
				detail.Redeemers++
			}
		}
	}
	if detail.Redeemers == 0 {
		return err
	}
	if donation {
		return detail
	}
	for _, inputs := range [][]lcommon.TransactionInput{
		tx.Inputs(),
		tx.ReferenceInputs(),
	} {
		sorted := slices.Clone(inputs)
		slices.SortFunc(sorted, func(a, b lcommon.TransactionInput) int {
			return cmp.Or(
				bytes.Compare(a.Id().Bytes(), b.Id().Bytes()),
				cmp.Compare(a.Index(), b.Index()),
			)
		})
		for _, input := range sorted {
			utxo, lookupErr := ls.UtxoById(input)
			if lookupErr != nil || utxo.Output == nil {
				return err
			}
			if utxo.Output.Datum() != nil {
				detail.InlineDatumInput = input
				return detail
			}
		}
	}
	for idx, output := range tx.Outputs() {
		if output != nil && output.Datum() != nil {
			index := uint32(idx) // #nosec G115 -- outputs fit a TxIx
			detail.InlineDatumOutput = &index
			return detail
		}
	}
	return err
}

func isTranslationFailure(err error) bool {
	if _, ok := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.InlineDatumsNotSupportedError](err)
	return ok
}
