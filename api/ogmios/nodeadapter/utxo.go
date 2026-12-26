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

package nodeadapter

import (
	"context"
	"fmt"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

func (s *ogmiosLedgerState) UTxO(
	ctx context.Context,
	request ogmios.UTxORequest,
) ([]ogmios.UTxO, error) {
	var query any
	switch request.Selection {
	case ogmios.UTxOWhole:
		query = &olocalstatequery.ShelleyUtxoWholeQuery{}
	case ogmios.UTxOByOutputReference:
		ins := make([]shelley.ShelleyTransactionInput, 0,
			len(request.OutputReferences))
		for _, ref := range request.OutputReferences {
			ins = append(ins, shelley.ShelleyTransactionInput{
				TxId:        ref.Transaction,
				OutputIndex: ref.Index,
			})
		}
		query = &olocalstatequery.ShelleyUtxoByTxinQuery{TxIns: ins}
	case ogmios.UTxOByAddress:
		query = &olocalstatequery.ShelleyUtxoByAddressQuery{
			Addrs: request.Addresses,
		}
	default:
		return nil, fmt.Errorf("unknown UTxO selection %d", request.Selection)
	}
	if _, err := s.shelleyEra(ctx); err != nil {
		return nil, err
	}
	result, err := s.query(ctx, &ledger.DecodedUtxosQuery{Query: query})
	if err != nil {
		return nil, err
	}
	utxos, ok := result.([]lcommon.Utxo)
	if !ok {
		return nil, fmt.Errorf("UTxO query answered %T", result)
	}
	ret := make([]ogmios.UTxO, 0, len(utxos))
	for _, utxo := range utxos {
		ret = append(ret, ogmios.UTxO{
			OutputReference: ogmios.OutputReference{
				Transaction: utxo.Id.Id(),
				Index:       utxo.Id.Index(),
			},
			Output: utxo.Output,
		})
	}
	return ret, nil
}
