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
	"errors"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// aggregateReferenceScriptState applies the reference ledger's restricted-map
// behavior only to aggregate block reference-script accounting. An input that
// is absent from this view contributes zero; transaction validation still
// resolves it through the original state and owns validity.
type aggregateReferenceScriptState struct {
	state lcommon.UtxoState
}

func (s aggregateReferenceScriptState) UtxoById(
	input lcommon.TransactionInput,
) (lcommon.Utxo, error) {
	utxo, err := s.state.UtxoById(input)
	if errors.Is(err, database.ErrUtxoNotFound) ||
		errors.Is(err, ErrUtxoAlreadyConsumed) {
		return lcommon.Utxo{}, nil
	}
	return utxo, err
}

// referenceScriptParams selects the parameters for the aggregate check of a
// block. A block of the era listed immediately before the ledger's current era
// in eraList is judged under the previous era's parameters, the predecessor
// rule resolveBlockValidationEra applies to its transactions, so the aggregate
// and per-transaction checks cannot pick different parameters for one block.
func referenceScriptParams(
	block ledger.Block,
	currentEra eras.EraDesc,
	eraList []eras.EraDesc,
	pparams, prevEraPParams lcommon.ProtocolParameters,
) lcommon.ProtocolParameters {
	return protocolParametersForBlockEra(
		uint(block.Era().Id),
		currentEra,
		eraList,
		pparams,
		prevEraPParams,
	)
}

func protocolParametersForBlockEra(
	blockEraId uint,
	currentEra eras.EraDesc,
	eraList []eras.EraDesc,
	pparams, prevEraPParams lcommon.ProtocolParameters,
) lcommon.ProtocolParameters {
	if eras.IsCompatibleEraIn(eraList, blockEraId, currentEra.Id) {
		if prev := previousEraPParams(
			blockEraId, currentEra.Id, pparams, prevEraPParams,
		); prev != nil {
			return prev
		}
	}
	return pparams
}

// validateBlockReferenceScripts checks the aggregate against the UTxO state
// before this block's own transactions. The era helpers apply protocol-version
// rules for preceding outputs and include phase-2-invalid transactions.
func validateBlockReferenceScripts(
	block ledger.Block,
	pp lcommon.ProtocolParameters,
	state lcommon.UtxoState,
) error {
	if state != nil {
		state = aggregateReferenceScriptState{state: state}
	}
	switch b := block.(type) {
	case *conway.ConwayBlock:
		conwayPParams, ok := pp.(*conway.ConwayProtocolParameters)
		if !ok || conwayPParams == nil {
			return errors.New("pparams are not expected type")
		}
		return conway.ValidateRefScriptSizePerBlock(b, pp, state)
	case interface {
		UnderlyingConwayBlock() *conway.ConwayBlock
	}:
		conwayPParams, ok := pp.(*conway.ConwayProtocolParameters)
		if !ok || conwayPParams == nil || b.UnderlyingConwayBlock() == nil {
			return errors.New("pparams are not expected type")
		}
		return conway.ValidateRefScriptSizePerBlock(
			b.UnderlyingConwayBlock(),
			pp,
			state,
		)
	case *dijkstra.DijkstraBlock:
		// The upstream rule accepts both parameter shapes, but dereferences
		// either pointer. Reject typed nils before delegating.
		switch p := pp.(type) {
		case *dijkstra.DijkstraProtocolParameters:
			if p == nil {
				return errors.New("pparams are not expected type")
			}
		case *conway.ConwayProtocolParameters:
			if p == nil {
				return errors.New("pparams are not expected type")
			}
		}
		return dijkstra.ValidateRefScriptSizePerBlock(b, pp, state)
	default:
		return nil
	}
}
