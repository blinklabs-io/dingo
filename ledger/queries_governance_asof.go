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
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
)

// stateQueryPoint returns the point a query reads ledger state at: the zero
// point, which the live state answers, when at is the current tip, and at
// otherwise. A reopened view names the tip while the chain has not advanced.
func (ls *LedgerState) stateQueryPoint(
	txn ledgerdb.Txn,
	at QueryPoint,
) (QueryPoint, error) {
	if !at.pinned() {
		return at, nil
	}
	tip, err := ls.ledgerDB().GetTip(txn)
	if err != nil {
		return QueryPoint{}, fmt.Errorf("get chain tip: %w", err)
	}
	if tip.Point.Slot == at.Slot && bytes.Equal(tip.Point.Hash, at.Hash) {
		return QueryPoint{}, nil
	}
	return at, nil
}

// historicalAsOf reports a read as of a pinned point that the live UTxO set's
// journal no longer reaches as unavailable historical state.
func historicalAsOf(err error, what string, slot uint64) error {
	if errors.Is(err, ErrLedgerStateAsOfUnavailable) {
		return fmt.Errorf(
			"%w: %s as of slot %d: %w",
			ErrHistoricalStateUnavailable, what, slot, err,
		)
	}
	return err
}

// committeeStateAt returns the committee and constitution rows as a rollback
// to the pinned point at would leave them.
func (ls *LedgerState) committeeStateAt(
	txn ledgerdb.Txn,
	at QueryPoint,
) (*CommitteeState, error) {
	r := ls.committeeReader(txn)
	if r == nil || !ls.setServes(&ls.committeeSetLoaded, r.CommitteeLoaded) {
		return nil, ledgerStateUnserved(
			nodesettings.FamilyCommitteeConstitution,
		)
	}
	st, err := readSetAsOf(ls, txn, at.Slot, func() (*CommitteeState, error) {
		return r.CommitteeStateAt(&at.Slot)
	})
	if err != nil {
		return nil, historicalAsOf(err, "the committee", at.Slot)
	}
	return st, nil
}

// proposalsAt returns the governance proposal rows as a rollback to the
// pinned point at would leave them.
func (ls *LedgerState) proposalsAt(
	txn ledgerdb.Txn,
	at QueryPoint,
) ([]models.GovernanceProposal, error) {
	r, err := ls.setGovernanceReader(txn)
	if err != nil {
		return nil, err
	}
	rows, err := readSetAsOf(
		ls, txn, at.Slot, func() ([]models.GovernanceProposal, error) {
			return r.ProposalsAt(&at.Slot)
		},
	)
	if err != nil {
		return nil, historicalAsOf(err, "the governance proposals", at.Slot)
	}
	return rows, nil
}

// accountsAsOf calls fn with every account row, registered or not, as a
// rollback to the pinned point at would leave it.
func (ls *LedgerState) accountsAsOf(
	txn ledgerdb.Txn,
	at QueryPoint,
	fn func(*models.Account) error,
) error {
	r, ok := ls.accountServing(txn).(AccountsAsOfReader)
	if !ok {
		return historicalAsOf(
			ls.unavailableAsOf("accounts"), "the accounts", at.Slot,
		)
	}
	_, err := readSetAsOf(ls, txn, at.Slot, func() (struct{}, error) {
		return struct{}{}, r.AccountsAt(at.Slot, fn)
	})
	return historicalAsOf(err, "the accounts", at.Slot)
}

// dormantDRepEpochsAt returns the DRep dormancy counter at the query point.
func (ls *LedgerState) dormantDRepEpochsAt(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) (uint64, error) {
	if !at.pinned() {
		count, err := ls.ledgerDB().GetDormantDRepEpochs(ctx, txn)
		if err != nil {
			return 0, fmt.Errorf("get dormant DRep epochs: %w", err)
		}
		return count, nil
	}
	r := ls.drepServing(txn)
	if r == nil {
		return 0, ls.setFamilyUnserved(nodesettings.FamilyDReps)
	}
	count, err := readSetAsOf(ls, txn, at.Slot, func() (uint64, error) {
		return r.DormantEpochsAt(at.Slot)
	})
	return count, historicalAsOf(err, "the DRep dormancy counter", at.Slot)
}
