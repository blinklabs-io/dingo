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
	"maps"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// gatedPowerModel is the accounts a gated DRep power test applied, keyed by
// credential byte, from which the test sums the expected power itself.
type gatedPowerModel map[byte]models.Account

func (m gatedPowerModel) power(drep []byte, drepType uint64, gate uint64) uint64 {
	var sum uint64
	for _, a := range m {
		if !a.Active || a.DrepType != drepType || !bytes.Equal(a.Drep, drep) {
			continue
		}
		if gate != 0 && a.ExpirationEpoch != 0 && a.ExpirationEpoch < gate {
			continue
		}
		sum += uint64(a.Reward)
	}
	return sum
}

// Gated DRep power reads are answered from the set's totals, less the
// delegators expired at the gate, and equal the sum over the unexpired
// delegators through expirations set on accounts, witness renewals, the
// one-time activation stamp, staged changes and rollbacks across them. The
// test binary audits every set write against a recompute.
func TestGatedDRepPowerReadsTheMaintainedTotals(t *testing.T) {
	t.Parallel()
	const window = 3
	ls, db := newExpiryRollbackTestLedgerWithEpochs(
		t, true, window, expiryRollbackSmallEpochCount,
	)
	drepA, drepB := bytes.Repeat([]byte{0xa1}, 28), bytes.Repeat([]byte{0xb2}, 28)
	refs := []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, drepA),
		models.NewStakeCredentialRef(0, drepB),
	}
	model := gatedPowerModel{}
	account := func(key byte, drep []byte, drepType uint64, reward, exp uint64) models.Account {
		return models.Account{
			StakingKey: bytes.Repeat([]byte{key}, 28), Active: true,
			CreatedSlot: 100, Drep: drep, DrepType: drepType,
			Reward: types.Uint64(reward), ExpirationEpoch: exp,
		}
	}
	read := func(txn *database.Txn, gate uint64) (map[string]uint64, map[uint64]uint64) {
		t.Helper()
		set := ls.config.UtxoSet
		ls.config.UtxoSet = DRepSumForbiddenForTest(set)
		defer func() { ls.config.UtxoSet = set }()
		byCred, err := ls.ledgerDB().GetDRepVotingPowerBatch(
			context.Background(), refs, gate, txn,
		)
		require.NoError(t, err, "gate %d: the read summed the delegators", gate)
		byType, err := ls.ledgerDB().GetDRepVotingPowerByType(
			context.Background(), []uint64{models.DrepTypeAlwaysAbstain}, gate, txn,
		)
		require.NoError(t, err, "gate %d: the read summed the delegators", gate)
		return byCred, byType
	}
	check := func(step string, txn *database.Txn, m gatedPowerModel) {
		t.Helper()
		for gate := range uint64(expiryRollbackSmallEpochCount + 2) {
			byCred, byType := read(txn, gate)
			name := fmt.Sprintf("%s, gate %d", step, gate)
			require.Equal(t, m.power(drepA, 0, gate), byCred[refs[0].MapKey()], name)
			require.Equal(t, m.power(drepB, 0, gate), byCred[refs[1].MapKey()], name)
			require.Equal(t, m.power(nil, models.DrepTypeAlwaysAbstain, gate),
				byType[models.DrepTypeAlwaysAbstain], name)
		}
	}
	apply := func(slot uint64, a models.Account) {
		t.Helper()
		expiryRollbackAccount(t, ls, db, slot, a)
		model[a.StakingKey[0]] = a
	}

	apply(150, account(1, drepA, 0, 5, 0))
	apply(151, account(2, drepA, 0, 7, 2))
	apply(152, account(3, drepB, 0, 11, 4))
	apply(153, account(4, drepB, 0, 13, 6))
	apply(154, account(5, nil, models.DrepTypeAlwaysAbstain, 17, 3))
	apply(155, account(6, nil, models.DrepTypeAlwaysAbstain, 19, 0))
	expiryRollbackEmptyBlock(t, ls, db, 199)
	check("accounts with expirations", nil, model)
	atSlot199 := maps.Clone(model)

	expiryRollbackRenew(t, ls, db, 250, bytes.Repeat([]byte{2}, 28), 5)
	a := model[2]
	a.ExpirationEpoch = 5
	model[2] = a
	moved := account(3, drepA, 0, 11, 4)
	apply(251, moved)
	expiryRollbackEmptyBlock(t, ls, db, 299)
	check("renewed and re-delegated", nil, model)
	atSlot299 := maps.Clone(model)

	expiryRollbackActivate(t, ls, db, 300, 3)
	for k, a := range model {
		if a.Active {
			a.ExpirationEpoch = 3 + window
			model[k] = a
		}
	}
	check("activation stamp", nil, model)
	expiryRollbackRenew(t, ls, db, 350, bytes.Repeat([]byte{1}, 28), 7)
	a = model[1]
	a.ExpirationEpoch = 7
	model[1] = a
	check("renewed after activation", nil, model)

	// Staged and not committed: an expiration change, a new delegator that
	// is already expired and one that is not.
	discard := errors.New("discard the staged changes")
	txn := db.Transaction(context.Background(), true)
	require.ErrorIs(t, txn.Do(func(txn *database.Txn) error {
		staged := maps.Clone(model)
		renewed := model[4]
		renewed.ExpirationEpoch = 2
		expired := account(7, drepA, 0, 23, 1)
		fresh := account(8, nil, models.DrepTypeAlwaysAbstain, 29, 9)
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 360, Account: renewed},
			{Slot: 360, Account: expired},
			{Slot: 360, Account: fresh},
		}})
		staged[4], staged[7], staged[8] = renewed, expired, fresh
		check("staged changes", txn, staged)
		return discard
	}), discard)
	check("staged changes discarded", nil, model)

	runRollbackRecompute(t, ls, db, 299)
	check("rolled back before the activation", nil, atSlot299)
	runRollbackRecompute(t, ls, db, 199)
	check("rolled back before the renewal", nil, atSlot199)
}
