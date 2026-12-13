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
// such output created; it is the first output the node fails to translate.
// Err is the rule's own failure.
type TranslationError struct {
	Redeemers         int
	InlineDatumInput  lcommon.TransactionInput
	InlineDatumOutput *uint32
	Err               error
	// first is the failing redeemer the node's collect step reaches first.
	first lcommon.RedeemerKey
}

func (e *TranslationError) Error() string { return e.Err.Error() }
func (e *TranslationError) Unwrap() error { return e.Err }

// NoCostModelError is the NoCostModel failure the UTXOS rule reports when
// collecting the inputs of the transaction's Plutus scripts: Language, counted
// from 0 for PlutusV1, is the language of the first script with a redeemer
// that has no cost model. Err is the rule's own failure.
type NoCostModelError struct {
	Language uint
	Err      error
	// first is the redeemer of the script the node's collect step fails at.
	first lcommon.RedeemerKey
}

func (e *NoCostModelError) Error() string { return e.Err.Error() }
func (e *NoCostModelError) Unwrap() error { return e.Err }

// noCostModelDetail names the language collectPlutusScriptsWithContext
// (Alonzo/Plutus/Evaluate.hs) reports NoCostModel for: that of the first
// script, in collect order, with a redeemer and no cost model. gouroboros
// reports any one missing language, including one only a script with no
// redeemer uses, which the node never looks up; it returns nil then.
func noCostModelDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp *conway.ConwayProtocolParameters,
) error {
	if ls == nil || pp == nil {
		return err
	}
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err
	}
	var detail *NoCostModelError
	for _, redeemer := range evaluationRedeemers(
		tx,
		scriptInputs.resolvedInputsMap,
		pp.ProtocolVersion.Major,
	) {
		if redeemer.purpose == nil {
			continue
		}
		language, isPlutus := lcommon.PlutusScriptVersion(
			redeemerScript(scriptInputs.scripts, redeemer.purpose.ScriptHash()),
		)
		// The same test as gouroboros's UtxoValidateCostModelsPresent.
		if !isPlutus || len(pp.CostModels[language]) > 0 {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   redeemer.redeemer.Tag,
			Index: redeemer.redeemer.Index,
		}
		if detail == nil || collectOrderLess(key, detail.first) {
			detail = &NoCostModelError{Language: language, Err: err, first: key}
		}
	}
	if detail == nil {
		return nil
	}
	return detail
}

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
		case lcommon.PlutusV2Script:
			if !donation {
				continue
			}
		default:
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   redeemer.redeemer.Tag,
			Index: redeemer.redeemer.Index,
		}
		if detail.Redeemers == 0 || collectOrderLess(key, detail.first) {
			detail.first = key
		}
		detail.Redeemers++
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
			if inline, failed := plutusV1TxOutFailure(utxo.Output); failed {
				if !inline {
					return err
				}
				detail.InlineDatumInput = input
				return detail
			}
		}
	}
	for idx, output := range tx.Outputs() {
		if output == nil {
			continue
		}
		if inline, failed := plutusV1TxOutFailure(output); failed {
			if !inline {
				return err
			}
			index := uint32(idx) // #nosec G115 -- outputs fit a TxIx
			detail.InlineDatumOutput = &index
			return detail
		}
	}
	return err
}

// plutusV1TxOutFailure reports whether transTxOutV1 (Babbage/TxInfo.hs)
// rejects an output, and whether for its inline datum: it checks for a
// reference script, then an inline datum, then a Byron address.
func plutusV1TxOutFailure(output lcommon.TransactionOutput) (inline, failed bool) {
	if output.ScriptRef() != nil {
		return false, true
	}
	if output.Datum() != nil {
		return true, true
	}
	if output.Address().Type() == lcommon.AddressTypeByron {
		return false, true
	}
	return false, false
}

func isTranslationFailure(err error) bool {
	if _, ok := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.InlineDatumsNotSupportedError](err)
	return ok
}

// collectOrderLess reports whether collectPlutusScriptsWithContext reaches
// the script of redeemer a before that of b: it follows getConwayScriptsNeeded
// (Conway/UTxO.hs), which lists spending, withdrawal, certificate, minting,
// voting and proposing scripts, each in redeemer index order.
func collectOrderLess(a, b lcommon.RedeemerKey) bool {
	rank := func(tag lcommon.RedeemerTag) int {
		if rank, ok := collectTagOrder[tag]; ok {
			return rank
		}
		return int(tag)
	}
	if rank(a.Tag) != rank(b.Tag) {
		return rank(a.Tag) < rank(b.Tag)
	}
	return a.Index < b.Index
}

var collectTagOrder = map[lcommon.RedeemerTag]int{
	lcommon.RedeemerTagSpend:     0,
	lcommon.RedeemerTagReward:    1,
	lcommon.RedeemerTagCert:      2,
	lcommon.RedeemerTagMint:      3,
	lcommon.RedeemerTagVoting:    4,
	lcommon.RedeemerTagProposing: 5,
}
