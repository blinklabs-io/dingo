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
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// RehydratePersistedPParams completes protocol parameters decoded from a
// stored row. For Dijkstra it restores the genesis-only stake thresholds,
// which are absent from the on-chain CBOR representation, and an absent
// Plutus V4 cost model from the configured Dijkstra genesis. Cost-model
// updates merge individual languages, so an explicitly stored model,
// including an empty one, always takes precedence. Parameters of any other
// era are returned unchanged. The stored row is never rewritten.
func RehydratePersistedPParams(
	cfg *cardano.CardanoNodeConfig,
	pparams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	dijkstraPParams, ok := pparams.(*gdijkstra.DijkstraProtocolParameters)
	if !ok || dijkstraPParams == nil {
		return pparams, nil
	}
	if cfg != nil {
		if genesis := cfg.DijkstraGenesis(); genesis != nil {
			if _, present := dijkstraPParams.CostModels[3]; !present &&
				len(genesis.PlutusV4CostModel) > 0 {
				dijkstraPParams.CostModels = maps.Clone(
					dijkstraPParams.CostModels,
				)
				if dijkstraPParams.CostModels == nil {
					dijkstraPParams.CostModels = make(map[uint][]int64)
				}
				dijkstraPParams.CostModels[3] = slices.Clone(
					genesis.PlutusV4CostModel,
				)
			}
			if dijkstraPParams.CommitteeStakeCoverage == nil {
				dijkstraPParams.CommitteeStakeCoverage = cloneGenesisRat(
					genesis.CommitteeStakeCoverage,
				)
			}
			if dijkstraPParams.QuorumStakeThreshold == nil {
				dijkstraPParams.QuorumStakeThreshold = cloneGenesisRat(
					genesis.QuorumStakeThreshold,
				)
			}
		}
	}
	if err := dijkstraPParams.ValidateLeiosCommitteeParameters(); err != nil {
		return nil, fmt.Errorf("validate persisted Dijkstra pparams: %w", err)
	}
	return dijkstraPParams, nil
}

func cloneGenesisRat(value *lcommon.GenesisRat) *cbor.Rat {
	if value == nil || value.Rat == nil {
		return nil
	}
	return &cbor.Rat{Rat: new(big.Rat).Set(value.Rat)}
}
