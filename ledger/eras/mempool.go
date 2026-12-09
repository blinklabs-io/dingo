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

// ValidateMempoolTx validates a transaction for mempool admission: the era's
// MEMPOOL rule, then its LEDGER rules (ValidateTxFunc). From Conway on, the
// MEMPOOL rule (Rules/Mempool.hs mempoolTransition) rejects a transaction
// none of whose spending inputs is in ls, and then skips the LEDGER rules, so
// that failure is reported alone. ls must be the mempool's view of the UTxO:
// inputs spent by pooled transactions absent, their outputs present. Block
// validation runs ValidateTxFunc alone and keeps the LEDGER failures.
//
// Conway's MEMPOOL rule also rejects votes by unelected committee members
// below protocol version 11, which is not implemented here.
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
	return era.ValidateTxFunc(tx, slot, ls, pp)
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
