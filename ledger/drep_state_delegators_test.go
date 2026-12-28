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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// registerDelegatorsFixtureDReps registers the DReps delegatorsFixture's
// accounts delegate to, as one committed block.
func registerDelegatorsFixtureDReps(
	t *testing.T,
	ls *LedgerState,
	db *database.Database,
	registered ...models.StakeCredentialRef,
) {
	t.Helper()
	expiryRollbackBlock(t, ls, db, 175, func(txn *database.Txn) error {
		ls.stageLedgerChanges(txn, drepRegistrations(175, registered...))
		return nil
	})
}

func drepRegistrations(
	slot uint64,
	registered ...models.StakeCredentialRef,
) LedgerChanges {
	changes := LedgerChanges{}
	for _, ref := range registered {
		deposit := uint64(500_000_000)
		changes.DReps = append(changes.DReps, DRepChange{
			Slot: slot, Drep: models.Drep{
				CredentialTag: ref.Tag, Credential: ref.Key,
				AddedSlot: slot, Active: true,
			},
		})
		changes.DRepDeposits = append(changes.DRepDeposits,
			DRepDepositChange{
				Slot: slot, Tag: ref.Tag, Credential: ref.Key,
				Deposit: &deposit,
			})
	}
	return changes
}

func drepStateDelegators(
	t *testing.T,
	ls *LedgerState,
	txn *database.Txn,
) map[string][]olocalstatequery.StakeCredential {
	t.Helper()
	reply, err := ls.queryShelleyDRepState(
		context.Background(), nil, QueryPoint{}, txn,
	)
	require.NoError(t, err)
	states, err := drepStateFromReply(reply)
	require.NoError(t, err)
	out := make(map[string][]olocalstatequery.StakeCredential, len(states))
	for key, state := range states {
		out[models.StakeCredentialRef{
			Tag: uint8(key.Tag), Key: key.Bytes[:],
		}.MapKey()] = state.Delegators
	}
	return out
}

// The unrestricted DRep state lists each registered DRep's delegators as the
// accounts stand in the transaction, committed, staged and under a staged
// rollback, which is what the full read of every active account yields for
// those DReps. A delegator of a DRep that is not registered does not
// appear.
func TestDRepStateDelegatorsMatchTheFullAccountRead(t *testing.T) {
	t.Parallel()
	key := models.DrepTypeAddrKeyHash
	a := models.NewStakeCredentialRef(uint8(key), delegDRepA)
	b := models.NewStakeCredentialRef(uint8(key), delegDRepB)
	cScript := models.NewStakeCredentialRef(
		uint8(models.DrepTypeScriptHash), delegDRepC,
	)
	// The key-credential DRep C is never registered.
	registered := []models.StakeCredentialRef{a, b, cScript}

	check := func(
		t *testing.T,
		ls *LedgerState,
		txn *database.Txn,
	) {
		t.Helper()
		got := drepStateDelegators(t, ls, txn)
		want := referenceDRepDelegators(t, ls, txn)
		require.Len(t, got, len(registered))
		for _, ref := range registered {
			require.Equal(
				t, want[ref.MapKey()], got[ref.MapKey()],
				"DRep %d %x", ref.Tag, ref.Key[:2],
			)
		}
	}

	t.Run("committed only", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		registerDelegatorsFixtureDReps(t, ls, db, registered...)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			check(t, ls, txn)
			require.Equal(t, delegatorsOf(1, 8, 11),
				drepStateDelegators(t, ls, txn)[a.MapKey()])
		})
	})

	t.Run("staged changes", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		registerDelegatorsFixtureDReps(t, ls, db, registered...)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 200, Account: delegAccount(9, delegDRepA, key, true)},
				{Slot: 200, Account: delegAccount(1, delegDRepA, key, false)},
				{Slot: 200, Account: delegAccount(3, delegDRepA, key, true)},
				{Slot: 201, Account: delegAccount(3, delegDRepC, key, true)},
				{Slot: 200, Account: delegAccount(11, nil, 0, true)},
				{Slot: 200, Account: delegAccount(7, delegDRepB, key, true)},
				{Slot: 200, Account: delegAccount(8, delegDRepA, models.DrepTypeScriptHash, true)},
				{Slot: 200, Account: delegAccount(12, delegDRepA, key, true)},
				{Slot: 201, Account: delegAccount(12, delegDRepA, key, false)},
			}})
			check(t, ls, txn)
			got := drepStateDelegators(t, ls, txn)
			require.Equal(t, delegatorsOf(9), got[a.MapKey()])
			require.Equal(t, delegatorsOf(7), got[b.MapKey()])
			require.Equal(t, delegatorsOf(4), got[cScript.MapKey()])
		})
	})

	t.Run("staged rollback", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 180, Account: delegAccount(13, delegDRepA, key, true)},
			}})
			hash := make([]byte, 32)
			hash[len(hash)-1] = 160
			ls.stageUtxoSetRollback(txn, ocommon.NewPoint(160, hash))
			// The DReps register after the rollback, which would undo a
			// committed registration.
			ls.stageLedgerChanges(txn, drepRegistrations(161, registered...))
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 161, Account: delegAccount(14, delegDRepB, key, true)},
				{Slot: 161, Account: delegAccount(3, delegDRepB, key, false)},
			}})
			check(t, ls, txn)
			got := drepStateDelegators(t, ls, txn)
			require.Equal(t, delegatorsOf(1, 8, 13), got[a.MapKey()])
			require.Equal(t, delegatorsOf(2, 14), got[b.MapKey()])
		})
	})
}

// The unrestricted DRep state loads the accounts that delegate to a
// registered DRep, not every active account of the set.
func TestDRepStateLoadsOnlyTheDelegatorsOfRegisteredDReps(t *testing.T) {
	t.Parallel()
	ls, db := delegatorsFixture(t)
	b := models.NewStakeCredentialRef(
		uint8(models.DrepTypeAddrKeyHash), delegDRepB,
	)
	registerDelegatorsFixtureDReps(t, ls, db, b)
	set := ls.config.UtxoSet
	counted, loads := CountAccountLoadsForTest(set)
	runDelegatorsTxn(t, db, func(txn *database.Txn) {
		ls.config.UtxoSet = counted
		defer func() { ls.config.UtxoSet = set }()
		require.Equal(t, delegatorsOf(3),
			drepStateDelegators(t, ls, txn)[b.MapKey()])
	})
	// Eight accounts are active; only account 3 delegates to DRep B.
	require.Equal(t, uint64(1), loads.Load(),
		"the read loaded accounts that delegate to no registered DRep")
}
