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

package utxoset_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A rollback lists the credentials of the accounts it undid, so the reward
// recheck covers them alone; one that undoes no account lists none.
func TestRewardRolledBackCredentialsNamesTheUndoneAccounts(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })

	account := func(b byte, tag uint8) models.Account {
		return models.Account{
			CredentialTag: tag, StakingKey: bytes.Repeat([]byte{b}, 28),
			Active: true, CreatedSlot: 10, AddedSlot: 10,
		}
	}
	apply := func(slot uint64, accounts ...models.Account) {
		tip := ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
		changes := make([]ledger.AccountChange, 0, len(accounts))
		for _, a := range accounts {
			a.AddedSlot = slot
			changes = append(changes, ledger.AccountChange{Slot: slot, Account: a})
		}
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{Accounts: changes},
		))
	}
	apply(10, account(1, 0))
	apply(20, account(2, 1))
	start, err := set.RewardRollbackSeq()
	require.NoError(t, err)

	_, err = set.Rollback(ocommon.NewPoint(10, bytes.Repeat([]byte{10}, 32)))
	require.NoError(t, err)
	refs, complete, err := set.RewardRolledBackCredentials(start)
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []models.StakeCredentialRef{
		models.NewStakeCredentialRef(1, bytes.Repeat([]byte{2}, 28)),
	}, refs)

	mid, err := set.RewardRollbackSeq()
	require.NoError(t, err)
	_, err = set.Rollback(ocommon.NewPoint(10, bytes.Repeat([]byte{10}, 32)))
	require.NoError(t, err)
	refs, complete, err = set.RewardRolledBackCredentials(mid)
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, refs)
}
