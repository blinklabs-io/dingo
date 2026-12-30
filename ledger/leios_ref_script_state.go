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
	"context"
	"errors"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// leiosRefScriptState resolves the regular inputs of the transaction being
// measured from the overlay of created outputs or from stored state, spent or
// not, and everything else, reference inputs included, through the view.
//
// A transaction that fails script validation consumes only its collateral, so
// an earlier selected transaction may have spent its regular inputs. The
// endorser-block measure counts the scripts those inputs hold, so they must
// resolve even where the view marks them consumed.
type leiosRefScriptState struct {
	view  *LedgerView
	spent map[utxoref.Key]lcommon.Utxo
}

func (s *leiosRefScriptState) UtxoById(
	id lcommon.TransactionInput,
) (lcommon.Utxo, error) {
	if utxo, ok := s.spent[utxoref.ForInput(id)]; ok {
		return utxo, nil
	}
	return s.view.UtxoById(id)
}

// newLeiosRefScriptState resolves tx's regular inputs. An input that exists
// nowhere is left out, as the measure skips an unresolvable regular input.
// A read or decode fault is recorded on view as a storage fault.
func (ls *LedgerState) newLeiosRefScriptState(
	ctx context.Context,
	txn ledgerdb.Txn,
	view *LedgerView,
	tx lcommon.Transaction,
	created map[utxoref.Key]lcommon.Utxo,
) (*leiosRefScriptState, error) {
	inputs := tx.Inputs()
	state := &leiosRefScriptState{
		view:  view,
		spent: make(map[utxoref.Key]lcommon.Utxo, len(inputs)),
	}
	for _, input := range inputs {
		if input == nil {
			continue
		}
		key := utxoref.ForInput(input)
		if utxo, ok := created[key]; ok {
			state.spent[key] = utxo
			continue
		}
		stored, err := ls.utxoIncludingSpent(
			ctx, txn, input.Id().Bytes(), input.Index(),
		)
		if err != nil {
			return nil, view.storageFault("load input state: %w", err)
		}
		if stored == nil {
			continue
		}
		output, err := stored.Decode()
		if err != nil {
			return nil, view.storageFault("decode input state: %w", err)
		}
		if output == nil {
			return nil, view.storageFault(
				"decode input state: %w", errors.New("nil output"),
			)
		}
		state.spent[key] = lcommon.Utxo{Id: input, Output: output}
	}
	return state, nil
}
