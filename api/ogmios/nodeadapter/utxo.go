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
	"math"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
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
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return nil, err
	}
	result, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.ShelleyQuery{Era: era, Query: query},
	})
	if err != nil {
		return nil, err
	}
	// The ledger hands the outputs over already encoded, the whole set as one
	// pre-encoded reply rather than a list. Every reply encodes as a
	// one-element array holding the map, so the map is read from behind the
	// array's one-byte head rather than copied out of a decoded wrapper.
	encoded, err := cbor.Encode(result)
	if err != nil {
		return nil, fmt.Errorf("encode UTxO: %w", err)
	}
	const oneElementArray = 0x81
	if len(encoded) == 0 || encoded[0] != oneElementArray {
		return nil, fmt.Errorf(
			"UTxO query answered %T, not a one-element array", result,
		)
	}
	var outputs map[olocalstatequery.UtxoId]cbor.RawMessage
	if _, err := cbor.Decode(encoded[1:], &outputs); err != nil {
		return nil, fmt.Errorf("decode UTxO: %w", err)
	}
	ret := make([]ogmios.UTxO, 0, len(outputs))
	for id, raw := range outputs {
		// The ledger's output index is 16 bits.
		if id.Idx < 0 || id.Idx > math.MaxUint16 {
			return nil, fmt.Errorf("UTxO %s has index %d", id.Hash, id.Idx)
		}
		output, err := gledger.NewTransactionOutputFromCbor(raw)
		if err != nil {
			return nil, fmt.Errorf(
				"decode UTxO %s#%d: %w", id.Hash, id.Idx, err,
			)
		}
		ret = append(ret, ogmios.UTxO{
			OutputReference: ogmios.OutputReference{
				Transaction: lcommon.NewBlake2b256(id.Hash[:]),
				Index:       uint32(id.Idx),
			},
			Output: output,
		})
	}
	return ret, nil
}
