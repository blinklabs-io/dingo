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
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gshelley "github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// DecodedUtxosQuery asks a ledger query view for the outputs that Query, one
// of GetUTxOWhole, GetUTxOByAddress and GetUTxOByTxIn, selects. It is answered
// with a []lcommon.Utxo in no particular order. An input that GetUTxOByTxIn
// names twice is answered twice.
//
// The replies to those queries hold each output encoded as the ledger
// serializes it, so a reader inside the node would have to decode every output
// again.
type DecodedUtxosQuery struct {
	Query any
}

func (ls *LedgerState) queryDecodedUtxos(
	ctx context.Context,
	q *DecodedUtxosQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	switch selection := q.Query.(type) {
	case *olocalstatequery.ShelleyUtxoWholeQuery:
		return ls.readUtxoWhole(ctx, at, txn, decodedUtxoWhole)
	case *olocalstatequery.ShelleyUtxoByAddressQuery:
		return ls.utxosByAddressAt(selection.Addrs, at, txn)
	case *olocalstatequery.ShelleyUtxoByTxinQuery:
		return ls.utxosByTxInAt(selection.TxIns, at, txn)
	default:
		return nil, fmt.Errorf("unsupported UTxO query type: %T", selection)
	}
}

func decodedUtxoWhole(
	ctx context.Context,
	each func(func(*models.Utxo) error) error,
) (any, error) {
	var ret []lcommon.Utxo
	err := each(func(u *models.Utxo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		utxo, err := decodeLiveUtxo(u)
		if err != nil {
			return err
		}
		ret = append(ret, utxo)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ret, nil
}

// decodeLiveUtxo decodes an output of the live UTxO set. The decoded output can
// refer to u's CBOR, so u must own it. The set's readers return a copy.
func decodeLiveUtxo(u *models.Utxo) (lcommon.Utxo, error) {
	txID, err := lcommon.NewBlake2b256Checked(u.TxId)
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf("utxo tx id: %w", err)
	}
	output, err := u.Decode()
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf(
			"decode utxo %s#%d: %w", txID, u.OutputIdx, err,
		)
	}
	return lcommon.Utxo{
		Id: gshelley.ShelleyTransactionInput{
			TxId:        txID,
			OutputIndex: u.OutputIdx,
		},
		Output: output,
	}, nil
}
