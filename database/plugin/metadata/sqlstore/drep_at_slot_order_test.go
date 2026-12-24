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

package sqlstore

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// The as-of delegator read lists a DRep's delegators in the ledger's
// Credential order: script hashes before key hashes, whatever their bytes.
func TestDRepDelegatorsAtSlotUseLedgerCredentialOrder(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drep := bytes.Repeat([]byte{0xd0}, 28)
	keyHash := bytes.Repeat([]byte{0x01}, 28)
	scriptHash := bytes.Repeat([]byte{0xff}, 28)
	for _, acct := range []models.Account{
		{StakingKey: keyHash, CredentialTag: 0},
		{StakingKey: scriptHash, CredentialTag: 1},
	} {
		acct.Drep = drep
		acct.DrepType = models.DrepTypeAddrKeyHash
		acct.Active = true
		acct.AddedSlot = 10
		require.NoError(t, store.CreateAccount(nil, &acct))
	}

	got, err := store.GetDRepDelegatorsAtSlot(nil, 100, nil)
	require.NoError(t, err)
	require.Equal(t, []models.StakeCredentialRef{
		models.NewStakeCredentialRef(1, scriptHash),
		models.NewStakeCredentialRef(0, keyHash),
	}, got[models.NewStakeCredentialRef(0, drep).MapKey()])
}
