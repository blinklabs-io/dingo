// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package epochengine_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

// TestPoolReapRefundAccountByEraOverSQL retires a pool at the boundary into
// epoch 6 after it re-registered with another reward account. A Dijkstra reap
// refunds the account in effect in epoch 5, because POOLUPDATE adopts the
// re-registration only after SNAP; a Conway reap adopts it first. The credit
// reads the credential tag as well as the key.
func TestPoolReapRefundAccountByEraOverSQL(t *testing.T) {
	t.Parallel()
	const (
		deposit    = uint64(500)
		epochStart = uint64(1_000)
		boundary   = uint64(2_000)
		newEpoch   = uint64(6)
		treasury   = uint64(1_000)
	)
	pool := bytes.Repeat([]byte{0xaa}, 28)
	accountA := bytes.Repeat([]byte{0x0a}, 28)
	accountB := bytes.Repeat([]byte{0x0b}, 28)
	for _, tc := range []struct {
		name         string
		eraID        uint
		registered   uint64
		reregistered uint64
		aInactive    bool
		wantA, wantB uint64
		wantTreasury uint64
	}{
		{
			name: "dijkstra refunds the active account", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart + 100, wantA: deposit, wantTreasury: treasury,
		},
		{
			name: "dijkstra active account deregistered", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart + 100, aInactive: true,
			wantTreasury: treasury + deposit,
		},
		{
			name: "dijkstra re-registration at the epoch's first slot", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart, wantA: deposit, wantTreasury: treasury,
		},
		{
			name: "dijkstra re-registration adopted before", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart - 1, wantB: deposit, wantTreasury: treasury,
		},
		{
			name: "dijkstra registered in the ended epoch", eraID: eras.DijkstraEraDesc.Id,
			registered: epochStart + 50, reregistered: epochStart + 100,
			wantA: deposit, wantTreasury: treasury,
		},
		{
			// An import stamps the parameters in force and the staged ones
			// with its own slot, told apart by registration index.
			name: "dijkstra imported with a staged re-registration", eraID: eras.DijkstraEraDesc.Id,
			registered: epochStart + 50, reregistered: epochStart + 50,
			wantA: deposit, wantTreasury: treasury,
		},
		{
			name: "conway refunds the adopted account", eraID: eras.ConwayEraDesc.Id,
			reregistered: epochStart + 100, wantB: deposit, wantTreasury: treasury,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db, err := dbtest.NewDatabase(t, &database.Config{})
			require.NoError(t, err)
			t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
			idx, err := dbtest.NewIndexerDatabase(
				t,
				db,
				dbtest.IndexerOptions{},
			)
			require.NoError(t, err)
			ldb := dbadapter.New(idx)
			eng := epochengine.New(
				epochengine.Config{
					Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				},
				sqlHost{ldb: ldb},
			)
			require.NoError(t, idx.SetEpoch(
				epochStart, newEpoch-1, nil, nil, nil, nil,
				tc.eraID, 1, uint(boundary-epochStart), nil,
			))
			require.NoError(t, ldb.SetNetworkState(treasury, 5_000, 50, nil))
			registered := tc.registered
			if registered == 0 {
				registered = 100
			}
			for i, reg := range []struct {
				slot    uint64
				account []byte
				tag     uint8
			}{
				{registered, accountA, 0}, {tc.reregistered, accountB, 1},
			} {
				require.NoError(t, idx.ImportPool(ctx, nil,
					&models.Pool{
						PoolKeyHash: pool, VrfKeyHash: make([]byte, 32),
						RewardAccount:              reg.account,
						RewardAccountCredentialTag: reg.tag,
					},
					&models.PoolRegistration{
						PoolKeyHash: pool, VrfKeyHash: make([]byte, 32),
						RewardAccount:              reg.account,
						RewardAccountCredentialTag: reg.tag,
						AddedSlot:                  reg.slot,
						RegistrationIndex:          uint(i),
						DepositAmount:              500,
					},
				))
			}
			require.NoError(t, idx.Metadata().RetirePools(
				nil, [][]byte{pool}, newEpoch, epochStart+200,
			))
			for _, account := range []models.Account{
				{StakingKey: accountA, Active: !tc.aInactive, AddedSlot: 50},
				{
					StakingKey: accountB, CredentialTag: 1, Active: true,
					AddedSlot: 50,
				},
			} {
				require.NoError(t, idx.CreateAccount(ctx, nil, &account))
			}

			runWrite(t, ldb, func(txn ledgerdb.Txn) error {
				return eng.ApplyPoolReapRefunds(
					ctx, txn, newEpoch, boundary, tc.eraID,
				)
			})

			reward := func(tag uint8, key []byte) uint64 {
				account, err := ldb.GetAccountByCredential(
					ctx,
					tag,
					key,
					true,
					nil,
				)
				require.NoError(t, err)
				require.NotNil(t, account)
				return uint64(account.Reward)
			}
			require.Equal(t, tc.wantA, reward(0, accountA), "account A")
			require.Equal(t, tc.wantB, reward(1, accountB), "account B")
			state, err := ldb.GetNetworkState(nil)
			require.NoError(t, err)
			require.Equal(
				t,
				tc.wantTreasury,
				uint64(state.Treasury),
				"treasury",
			)
		})
	}
}
