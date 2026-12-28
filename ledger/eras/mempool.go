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
	"errors"
	"fmt"
	"slices"
	"strings"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// AllInputsSpentMessage is the text of the Conway MEMPOOL rule's
// ConwayMempoolFailure for a transaction none of whose spending inputs is in
// the UTxO.
const AllInputsSpentMessage = "All inputs are spent. Transaction has probably already been included"

// AllInputsSpentError is the MEMPOOL rule failure for a transaction none of
// whose spending inputs is in the UTxO. Conway reports it as
// ConwayMempoolFailure carrying AllInputsSpentMessage, Dijkstra as
// AllInputsAreSpent.
type AllInputsSpentError struct{}

func (*AllInputsSpentError) Error() string { return AllInputsSpentMessage }

// UnelectedCommitteeVotesError is the Conway MEMPOOL rule failure for votes
// cast below protocol version 11 by committee hot credentials that no elected
// member authorizes. Conway reports it as ConwayMempoolFailure carrying
// Error's text.
type UnelectedCommitteeVotesError struct {
	// Voters are the refused hot credentials in cardano-ledger's order:
	// script hashes before key hashes, then by hash.
	Voters []lcommon.Credential
}

// Error renders the message cardano-node sends, including the Haskell Show
// form of the credential list.
func (e *UnelectedCommitteeVotesError) Error() string {
	voters := make([]string, len(e.Voters))
	for i, voter := range e.Voters {
		format := "KeyHashObj (KeyHash {unKeyHash = \"%x\"})"
		if voter.CredType == lcommon.CredentialTypeScriptHash {
			format = "ScriptHashObj (ScriptHash \"%x\")"
		}
		voters[i] = fmt.Sprintf(format, voter.Credential.Bytes())
	}
	return "Unelected committee members are not allowed to cast votes: [" +
		strings.Join(voters, ",") + "]"
}

// ValidateMempoolTx validates a transaction for mempool admission: the era's
// MEMPOOL rule, then its LEDGER rules (ValidateTxFunc). From Conway on, the
// MEMPOOL rule (Rules/Mempool.hs mempoolTransition) rejects a transaction
// none of whose spending inputs is in ls, and then skips the LEDGER rules, so
// that failure is reported alone. ls must be the mempool's view of the UTxO:
// inputs spent by pooled transactions absent, their outputs present. The rest
// of the check is RevalidateMempoolTx. Block validation runs ValidateTxFunc
// alone and keeps the LEDGER failures.
func ValidateMempoolTx(
	era EraDesc,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	if era.ValidateTxFunc == nil {
		return nil
	}
	if era.Id >= conway.EraIdConway && !anyInputUnspent(tx, ls) {
		return semanticRuleValidationErrorFor(&AllInputsSpentError{})
	}
	return RevalidateMempoolTx(era, tx, slot, ls, pp)
}

// RevalidateMempoolTx validates a transaction the pool already holds, or one
// being selected from it for a block: the MEMPOOL rule's refusal of unelected
// committee votes, then the LEDGER rules. Both sets of failures are reported,
// the MEMPOOL one last, as cardano-node orders them.
func RevalidateMempoolTx(
	era EraDesc,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	if era.ValidateTxFunc == nil {
		return nil
	}
	voteErr := semanticRuleValidationErrorFor(
		validateMempoolCommitteeVoters(tx, slot, ls, pp),
	)
	err := era.ValidateTxFunc(tx, slot, ls, pp)
	if voteErr == nil {
		return err
	}
	// A failure that is not a verdict, such as a forecast past the horizon,
	// must not be joined into one.
	if err != nil && !IsSemanticRuleValidationError(err) {
		return err
	}
	return errors.Join(err, voteErr)
}

// validateMempoolCommitteeVoters applies the MEMPOOL rule's restriction on
// committee voters, which cardano-ledger drops at protocol version 11 where
// GOV takes it over. Unlike GOV, it reads the state before the transaction,
// so the transaction's own certificates do not count, and it also judges a
// phase-2-invalid transaction.
func validateMempoolCommitteeVoters(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	conwayPp, ok := pp.(*conway.ConwayProtocolParameters)
	if !ok ||
		conwayPp.ProtocolVersion.Major >= lcommon.ProtocolVersionVanRossem {
		return nil
	}
	// The upstream PV11 GOV rule is this check, given only one vote and no
	// certificates.
	pv11 := *conwayPp
	pv11.ProtocolVersion.Major = lcommon.ProtocolVersionVanRossem
	var unelected []lcommon.Credential
	for voter, votes := range tx.VotingProcedures() {
		// The upstream rule needs committee state before it looks at the
		// voter's type, so only committee votes may reach it.
		if voter == nil ||
			(voter.Type != lcommon.VoterTypeConstitutionalCommitteeHotKeyHash &&
				voter.Type != lcommon.VoterTypeConstitutionalCommitteeHotScriptHash) {
			continue
		}
		err := conway.UtxoValidateUnelectedCommitteeVoters(
			&conway.ConwayTransaction{
				TxIsValid: true,
				Body: conway.ConwayTransactionBody{
					TxVotingProcedures: lcommon.VotingProcedures{voter: votes},
				},
			},
			slot, ls, &pv11,
		)
		if _, ok := errors.AsType[conway.UnelectedCommitteeVoterError](err); ok {
			unelected = append(unelected, voterCredential(
				voter,
				lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
			))
		} else if err != nil {
			return err
		}
	}
	if len(unelected) == 0 {
		return nil
	}
	slices.SortFunc(unelected, func(a, b lcommon.Credential) int {
		if a.CredType != b.CredType {
			// ScriptHashObj precedes KeyHashObj.
			return int(b.CredType) - int(a.CredType) // #nosec G115 -- 0 or 1
		}
		return bytes.Compare(a.Credential.Bytes(), b.Credential.Bytes())
	})
	return &UnelectedCommitteeVotesError{Voters: unelected}
}

// anyInputUnspent reports whether ls resolves any spending input of tx.
// Reference inputs and collateral do not count. A transaction without
// inputs has none unspent, as the ledger's `any` over an empty set is
// False. A lookup that fails for a storage fault counts as spent; the
// caller's view records the fault and reports it instead of the verdict.
func anyInputUnspent(tx lcommon.Transaction, ls lcommon.LedgerState) bool {
	for _, input := range tx.Inputs() {
		if _, err := ls.UtxoById(input); err == nil {
			return true
		}
	}
	return false
}
