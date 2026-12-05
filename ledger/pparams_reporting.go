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
	"slices"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// EpochPParamsForReporting returns pparams, the persisted protocol
// parameters of epoch read from db, without HardForkBabbage's fabricated
// PlutusV2 cost model when no enacted protocol parameter update had put a
// PlutusV2 cost model in force by epoch. Reporting surfaces use it so an
// epoch's parameters list only the cost models the chain itself carried.
func (ls *LedgerState) EpochPParamsForReporting(
	ctx context.Context,
	db *database.Database,
	txn *database.Txn,
	epoch uint64,
	pparams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	if _, hasV2 := extractRawCostModels(pparams)[1]; !hasV2 {
		return pparams, nil
	}
	quorum := 0
	if cfg := ls.CardanoNodeConfig(); cfg != nil {
		if genesis := cfg.ShelleyGenesis(); genesis != nil {
			quorum = genesis.UpdateQuorum
		}
	}
	synthetic, err := syntheticV2CostModelAt(ctx, db, txn, quorum, epoch)
	if err != nil {
		return nil, err
	}
	return withoutSyntheticV2CostModel(
		pparams, synthetic, ls.config.Logger,
	), nil
}

// syntheticV2CostModelAt reports whether the PlutusV2 cost model in epoch's
// persisted parameters is still the one HardForkBabbage fabricated. That is
// decided from provenance, never from the value: the fabricated model is
// value-identical to the one Preview and mainnet later enacted, so only the
// enacted updates themselves tell the two apart.
//
// The model is fabricated only when the Alonzo parameters the Babbage
// transition started from had none. It stays fabricated until an enacted
// update carries a PlutusV2 cost model: a Shelley-style genesis-delegate
// update before Conway, a parameter-change governance action from Conway on.
// Every such enactment persists a parameter row for the epoch it takes
// effect in, so only epochs with a row need inspecting.
func syntheticV2CostModelAt(
	ctx context.Context,
	db *database.Database,
	txn *database.Txn,
	quorum int,
	epoch uint64,
) (bool, error) {
	babbageRows, err := db.ListPParamsForEra(eras.BabbageEraDesc.Id, txn)
	if err != nil {
		return false, fmt.Errorf("list babbage protocol parameters: %w", err)
	}
	if len(babbageRows) == 0 {
		// No Babbage transition was recorded (an import that starts later),
		// so there is nothing to attribute a fabrication to.
		return false, nil
	}
	babbageStart := babbageRows[0].Epoch
	for _, row := range babbageRows[1:] {
		babbageStart = min(babbageStart, row.Epoch)
	}
	if epoch < babbageStart {
		return false, nil
	}
	alonzo, err := db.GetPParams(
		babbageStart,
		eras.AlonzoEraDesc.Id,
		eras.AlonzoEraDesc.DecodePParamsFunc,
		txn,
	)
	if err != nil {
		return false, fmt.Errorf("get alonzo protocol parameters: %w", err)
	}
	if alonzo == nil {
		return false, nil
	}
	if _, hadV2 := extractRawCostModels(alonzo)[1]; hadV2 {
		return false, nil
	}
	enactEpochs, err := pparamsRowEpochs(
		db, txn, babbageRows, babbageStart, epoch,
	)
	if err != nil {
		return false, err
	}
	for _, enactEpoch := range enactEpochs {
		written, err := enactedPlutusV2CostModel(
			ctx, db, txn, quorum, enactEpoch,
		)
		if err != nil {
			return false, err
		}
		if written {
			return false, nil
		}
	}
	return true, nil
}

// pparamsRowEpochs returns, ascending and without duplicates, the epochs in
// [from, to] with a persisted protocol parameter row of Babbage or a later
// era. babbageRows are the Babbage rows the caller already listed.
func pparamsRowEpochs(
	db *database.Database,
	txn *database.Txn,
	babbageRows []models.PParams,
	from, to uint64,
) ([]uint64, error) {
	var ret []uint64
	for _, row := range babbageRows {
		if row.Epoch >= from && row.Epoch <= to {
			ret = append(ret, row.Epoch)
		}
	}
	for _, era := range eras.ErasWithDijkstra {
		if era.Id <= eras.BabbageEraDesc.Id {
			continue
		}
		rows, err := db.ListPParamsForEra(era.Id, txn)
		if err != nil {
			return nil, fmt.Errorf(
				"list %s protocol parameters: %w", era.Name, err,
			)
		}
		for _, row := range rows {
			if row.Epoch >= from && row.Epoch <= to {
				ret = append(ret, row.Epoch)
			}
		}
	}
	slices.Sort(ret)
	return slices.Compact(ret), nil
}

// enactedPlutusV2CostModel reports whether the update enacted at the boundary
// into enactEpoch itself carried a PlutusV2 cost model. The submission
// epoch's era selects the update system, as it does at the rollover.
func enactedPlutusV2CostModel(
	ctx context.Context,
	db *database.Database,
	txn *database.Txn,
	quorum int,
	enactEpoch uint64,
) (bool, error) {
	if enactEpoch == 0 {
		return false, nil
	}
	submissionEpoch := enactEpoch - 1
	submission, err := db.GetEpoch(submissionEpoch, txn)
	if err != nil {
		return false, fmt.Errorf("get epoch %d: %w", submissionEpoch, err)
	}
	if submission == nil {
		return false, nil
	}
	era := eras.GetEraById(submission.EraId)
	if era == nil || era.DecodePParamsFunc == nil {
		return false, nil
	}
	current, err := db.GetPParams(
		submissionEpoch, era.Id, era.DecodePParamsFunc, txn,
	)
	if err != nil {
		return false, fmt.Errorf(
			"get protocol parameters for epoch %d: %w", submissionEpoch, err,
		)
	}
	if current == nil {
		return false, nil
	}
	if era.Id < eras.ConwayEraDesc.Id {
		if era.DecodePParamsUpdateFunc == nil ||
			era.PParamsUpdateFunc == nil {
			return false, nil
		}
		rows, err := db.GetPParamUpdates(submissionEpoch, txn)
		if err != nil {
			return false, fmt.Errorf(
				"get pparam updates for epoch %d: %w", submissionEpoch, err,
			)
		}
		enactment, err := database.ComputeClassicPParamEnactmentFromRows(
			rows,
			enactEpoch,
			quorum,
			current,
			era.DecodePParamsUpdateFunc,
			era.PParamsUpdateFunc,
			era.ParamUpdateHasPlutusV2CostModelFunc,
			func(id uint64) (*models.Epoch, error) {
				return db.GetEpoch(id, txn)
			},
		)
		if err != nil {
			return false, fmt.Errorf(
				"compute pparam enactment for epoch %d: %w", enactEpoch, err,
			)
		}
		return enactment != nil && enactment.PlutusV2CostModelWritten, nil
	}
	enacted, err := db.GetEpoch(enactEpoch, txn)
	if err != nil {
		return false, fmt.Errorf("get epoch %d: %w", enactEpoch, err)
	}
	if enacted == nil {
		return false, nil
	}
	proposals, err := db.GetEnactedGovernanceProposalsAt(
		ctx, enactEpoch, enacted.StartSlot, txn,
	)
	if err != nil {
		return false, err
	}
	for _, proposal := range proposals {
		if lcommon.GovActionType(proposal.ActionType) !=
			lcommon.GovActionTypeParameterChange {
			continue
		}
		action, err := governance.DecodeGovActionForPParams(
			proposal.GovActionCbor, proposal.ActionType, current,
		)
		if err != nil {
			return false, fmt.Errorf(
				"decode governance action enacted at epoch %d: %w",
				enactEpoch,
				err,
			)
		}
		if parameterChangeHasPlutusV2CostModel(action) {
			return true, nil
		}
	}
	return false, nil
}

// parameterChangeHasPlutusV2CostModel reports whether a decoded governance
// action is a parameter change whose own update names a PlutusV2 cost model,
// the signal governance.EnactProposal records as PlutusV2CostModelWritten.
func parameterChangeHasPlutusV2CostModel(action lcommon.GovAction) bool {
	switch a := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		_, ok := a.ParamUpdate.CostModels[1]
		return ok
	case *gdijkstra.DijkstraParameterChangeGovAction:
		_, ok := a.ParamUpdate.CostModels[1]
		return ok
	}
	return false
}
