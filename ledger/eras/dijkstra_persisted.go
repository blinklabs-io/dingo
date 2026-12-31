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
// including an empty one, always takes precedence. A row written by a node that
// entered Dijkstra without a Dijkstra genesis also gets the other parameters
// that genesis introduces; see restoreDijkstraGenesisParams. Parameters of any
// other era are returned unchanged. The stored row is never rewritten.
//
// enacted returns, in enactment order, the updates governance enacted in the
// Dijkstra rows up to and including this one. It is called only for a row
// written without a genesis, and nil means there are none. Readers of a store
// use governance.RehydratePersistedPParams, which supplies it.
func RehydratePersistedPParams(
	cfg *cardano.CardanoNodeConfig,
	pparams lcommon.ProtocolParameters,
	enacted func() ([]gdijkstra.DijkstraProtocolParameterUpdate, error),
) (lcommon.ProtocolParameters, error) {
	dijkstraPParams, ok := pparams.(*gdijkstra.DijkstraProtocolParameters)
	if !ok || dijkstraPParams == nil {
		return pparams, nil
	}
	if cfg != nil {
		if genesis := cfg.DijkstraGenesis(); genesis != nil {
			if err := restoreDijkstraGenesisParams(
				dijkstraPParams, genesis, enacted,
			); err != nil {
				return nil, fmt.Errorf(
					"restore Dijkstra genesis parameters: %w", err,
				)
			}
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

// restoreDijkstraGenesisParams supplies the parameters Dijkstra introduces to a
// row that never took them from a genesis. HardForkDijkstra leaves them at
// their zero values when the node has no Dijkstra genesis at the hard fork, and
// every later row is derived from that one.
//
// A zero is a value governance can enact, so it does not show that a parameter
// is missing. An unset leiosQuorumStakeThreshold shows that the row took no
// genesis: the parameter is not nullable and an update can only set it. In a
// row marked that way, a parameter that no longer holds its genesis-less value
// was enacted and is kept. One that does hold it was either never set or
// enacted to that same value, which the row cannot tell apart, so it takes the
// value the enacted updates give when applied to the genesis.
func restoreDijkstraGenesisParams(
	p *gdijkstra.DijkstraProtocolParameters,
	genesis *gdijkstra.DijkstraGenesis,
	enacted func() ([]gdijkstra.DijkstraProtocolParameterUpdate, error),
) error {
	if !ratUnset(p.LeiosQuorumStakeThreshold) ||
		genesis.LeiosQuorumStakeThreshold == nil {
		return nil
	}
	// unset holds what a row written without a genesis and never updated
	// decodes to, and from what this row would have held with one.
	var unset, from gdijkstra.DijkstraProtocolParameters
	if err := unset.UpdateFromGenesis(&gdijkstra.DijkstraGenesis{}); err != nil {
		return err
	}
	if err := from.UpdateFromGenesis(genesis); err != nil {
		return err
	}
	applyDijkstraRefScriptDefaults(&unset)
	applyDijkstraRefScriptDefaults(&from)
	if enacted != nil {
		updates, err := enacted()
		if err != nil {
			return fmt.Errorf("read enacted parameter updates: %w", err)
		}
		for _, update := range updates {
			if _, err := PParamsUpdateDijkstra(&from, update); err != nil {
				return fmt.Errorf("apply enacted parameter update: %w", err)
			}
		}
	}

	restore(
		&p.MaxRefScriptSizePerBlock,
		unset.MaxRefScriptSizePerBlock,
		from.MaxRefScriptSizePerBlock,
	)
	restore(
		&p.MaxRefScriptSizePerTx,
		unset.MaxRefScriptSizePerTx,
		from.MaxRefScriptSizePerTx,
	)
	restore(
		&p.RefScriptCostStride,
		unset.RefScriptCostStride,
		from.RefScriptCostStride,
	)
	restoreRat(
		&p.RefScriptCostMultiplier,
		unset.RefScriptCostMultiplier,
		from.RefScriptCostMultiplier,
	)
	restoreRat(
		&p.MaxPledgeLeverage,
		unset.MaxPledgeLeverage,
		from.MaxPledgeLeverage,
	)
	restoreRat(&p.MinPoolMargin, unset.MinPoolMargin, from.MinPoolMargin)
	restore(
		&p.LeiosAnnouncementPeriodLength,
		unset.LeiosAnnouncementPeriodLength,
		from.LeiosAnnouncementPeriodLength,
	)
	restore(
		&p.LeiosVotePeriodLength,
		unset.LeiosVotePeriodLength,
		from.LeiosVotePeriodLength,
	)
	restore(
		&p.LeiosDiffusionPeriodLength,
		unset.LeiosDiffusionPeriodLength,
		from.LeiosDiffusionPeriodLength,
	)
	restore(
		&p.LeiosCommitteeSize,
		unset.LeiosCommitteeSize,
		from.LeiosCommitteeSize,
	)
	restoreRat(
		&p.LeiosQuorumStakeThreshold,
		unset.LeiosQuorumStakeThreshold,
		from.LeiosQuorumStakeThreshold,
	)
	restore(
		&p.MaxEndorserBlockReferencesSize,
		unset.MaxEndorserBlockReferencesSize,
		from.MaxEndorserBlockReferencesSize,
	)
	restore(
		&p.MaxEndorserBlockTxsSize,
		unset.MaxEndorserBlockTxsSize,
		from.MaxEndorserBlockTxsSize,
	)
	restore(
		&p.MaxEndorserBlockExUnits,
		unset.MaxEndorserBlockExUnits,
		from.MaxEndorserBlockExUnits,
	)
	restore(
		&p.MaxRefScriptSizePerEndorserBlock,
		unset.MaxRefScriptSizePerEndorserBlock,
		from.MaxRefScriptSizePerEndorserBlock,
	)
	restore(
		&p.PerasMinCandidateBlockAge,
		unset.PerasMinCandidateBlockAge,
		from.PerasMinCandidateBlockAge,
	)
	restoreRat(
		&p.PerasHealingFactor,
		unset.PerasHealingFactor,
		from.PerasHealingFactor,
	)
	restore(&p.PerasCertBoost, unset.PerasCertBoost, from.PerasCertBoost)
	restore(
		&p.PerasTargetCommitteeSize,
		unset.PerasTargetCommitteeSize,
		from.PerasTargetCommitteeSize,
	)
	if p.PerasBootstrapRound == nil {
		p.PerasBootstrapRound = from.PerasBootstrapRound
	}
	restoreRat(
		&p.PerasQuorumThresholdSafetyMargin,
		unset.PerasQuorumThresholdSafetyMargin,
		from.PerasQuorumThresholdSafetyMargin,
	)
	restore(
		&p.RefInputsCostPerMultiAssetByte,
		unset.RefInputsCostPerMultiAssetByte,
		from.RefInputsCostPerMultiAssetByte,
	)
	restore(
		&p.RefInputsCostPerDatumByte,
		unset.RefInputsCostPerDatumByte,
		from.RefInputsCostPerDatumByte,
	)
	return nil
}

// restore sets *value to from when it still holds unset.
func restore[T comparable](value *T, unset, from T) {
	if *value == unset {
		*value = from
	}
}

// restoreRat is restore for a rational, where nil and an empty rational are
// both unset.
func restoreRat(value **cbor.Rat, unset, from *cbor.Rat) {
	if ratUnset(*value) ||
		(!ratUnset(unset) && (*value).Cmp(unset.Rat) == 0) {
		*value = from
	}
}

func ratUnset(value *cbor.Rat) bool {
	return value == nil || value.Rat == nil
}

func cloneGenesisRat(value *lcommon.GenesisRat) *cbor.Rat {
	if value == nil || value.Rat == nil {
		return nil
	}
	return &cbor.Rat{Rat: new(big.Rat).Set(value.Rat)}
}
