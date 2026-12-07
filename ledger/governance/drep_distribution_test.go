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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// The reference pulser inserts an entry for every account delegated to a
// registered DRep or a predefined option, adding that account's stake, so a
// delegated DRep is present even when its delegators hold nothing. Only a
// DRep nobody delegates to is absent.
func TestLoadDRepStakeDistributionKeepsDelegatedZeroStake(t *testing.T) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	funded := testBytes(28, 0x11)
	unfunded := testBytes(28, 0x12)
	undelegated := testBytes(28, 0x13)
	for _, cred := range [][]byte{funded, unfunded, undelegated} {
		require.NoError(t, store.CreateDrep(nil, &models.Drep{
			Credential:  cred,
			ExpiryEpoch: 20,
			Active:      true,
		}))
	}
	seedDRepStake(t, store, testBytes(28, 0x21), funded,
		models.DrepTypeAddrKeyHash, 70, 0x31)
	seedDRepDelegatorWithoutStake(t, store, testBytes(28, 0x22), unfunded,
		models.DrepTypeAddrKeyHash)
	seedDRepDelegatorWithoutStake(t, store, testBytes(28, 0x23), nil,
		models.DrepTypeAlwaysAbstain)

	txn := db.MetadataTxn(context.Background(), false)
	defer txn.Release()
	distr, err := loadDRepStakeDistribution(
		context.Background(), dbadapter.New(db), txn, 4,
	)
	require.NoError(t, err)
	require.Equal(t, []models.DRepStakeDistributionEntry{
		{Credential: funded, Stake: 70},
		{Credential: unfunded, Stake: 0},
		{DRepType: uint8(models.DrepTypeAlwaysAbstain), Stake: 0},
	}, distr)
}

func seedDRepDelegatorWithoutStake(
	t *testing.T,
	store *tallyTestStore,
	stakeCred []byte,
	drepCred []byte,
	drepType uint64,
) {
	t.Helper()
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: stakeCred,
		Drep:       drepCred,
		DrepType:   drepType,
		AddedSlot:  1,
		Active:     true,
	}))
}
