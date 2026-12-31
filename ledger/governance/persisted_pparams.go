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

package governance

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// RehydratePersistedPParams completes protocol parameters decoded from the
// stored row in force at epoch, as eras.RehydratePersistedPParams does, and
// keeps every value governance enacted. A row does not record which of its
// values were enacted, so a row written without a Dijkstra genesis is read
// together with the parameter changes enacted in db.
func RehydratePersistedPParams(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	cfg *cardano.CardanoNodeConfig,
	epoch uint64,
	pparams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	return eras.RehydratePersistedPParams(
		cfg,
		pparams,
		func() ([]gdijkstra.DijkstraProtocolParameterUpdate, error) {
			return enactedDijkstraUpdates(ctx, db, txn, epoch)
		},
	)
}

// enactedDijkstraUpdates returns the parameter updates enacted in the Dijkstra
// era up to and including epoch, in enactment order. Every parameter-change
// enactment writes a row at its own epoch and slot, whether or not it changes a
// value, so the rows locate them all.
func enactedDijkstraUpdates(
	ctx context.Context,
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
) ([]gdijkstra.DijkstraProtocolParameterUpdate, error) {
	rows, err := db.ListPParamsForEra(uint(gdijkstra.EraIdDijkstra), txn)
	if err != nil {
		return nil, fmt.Errorf("list Dijkstra parameters: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	type enactment struct{ epoch, slot uint64 }
	boundaries := make([]enactment, 0, len(rows))
	for _, row := range rows {
		boundaries = append(
			boundaries, enactment{epoch: row.Epoch, slot: row.AddedSlot},
		)
	}
	// The rows are in insertion order; a later enactment replaces an earlier
	// one, so the updates are needed in chain order.
	slices.SortFunc(boundaries, func(a, b enactment) int {
		return cmp.Or(
			cmp.Compare(a.epoch, b.epoch),
			cmp.Compare(a.slot, b.slot),
		)
	})
	boundaries = slices.Compact(boundaries)
	// An action enacted at the boundary into Dijkstra is stored in Conway form
	// and was applied to the Conway parameters, so it names nothing Dijkstra
	// introduces.
	firstEpoch := boundaries[0].epoch
	var updates []gdijkstra.DijkstraProtocolParameterUpdate
	for _, at := range boundaries {
		if at.epoch == firstEpoch || at.epoch > epoch {
			continue
		}
		proposals, err := db.GetEnactedGovernanceProposalsAt(
			ctx, at.epoch, at.slot, txn,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get proposals enacted at epoch %d: %w", at.epoch, err,
			)
		}
		for _, proposal := range orderParameterChangeChains(proposals) {
			if lcommon.GovActionType(proposal.ActionType) !=
				lcommon.GovActionTypeParameterChange {
				continue
			}
			var action gdijkstra.DijkstraParameterChangeGovAction
			if err := decodeStoredGovAction(
				proposal.GovActionCbor, proposal.ActionType, &action,
			); err != nil {
				return nil, fmt.Errorf(
					"decode parameter change enacted at epoch %d: %w",
					at.epoch, err,
				)
			}
			updates = append(updates, action.ParamUpdate)
		}
	}
	return updates, nil
}
