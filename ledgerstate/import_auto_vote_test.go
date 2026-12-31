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
package ledgerstate

import (
	"bytes"
	"encoding/hex"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// TestPersistImportedMarkAutoVoteRewardAccountByEra imports a mark whose pool
// has another reward account in its imported registration. The Dijkstra mark
// was captured with the default votes, before the boundary adopted waiting
// re-registrations, so its own reward account votes. Conway froze the votes
// after adopting them, and a mark that carries no reward account has only the
// registration to resolve from.
func TestPersistImportedMarkAutoVoteRewardAccountByEra(t *testing.T) {
	t.Parallel()
	pool := bytes.Repeat([]byte{0x42}, 28)
	frozen := bytes.Repeat([]byte{0x0a}, 28)
	registered := bytes.Repeat([]byte{0x0b}, 28)
	dijkstraIndex := int(dijkstra.EraIdDijkstra)
	for _, tc := range []struct {
		name        string
		eraIndex    int
		markAccount []byte
		want        uint8
	}{
		{
			"dijkstra", dijkstraIndex, frozen,
			models.PoolRewardAccountAutoVoteNoConfidence,
		},
		{
			"dijkstra mark without reward accounts", dijkstraIndex, nil,
			models.PoolRewardAccountAutoVoteAbstain,
		},
		{
			"conway", EraConway, frozen,
			models.PoolRewardAccountAutoVoteAbstain,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
			importTestPool(t, db, &models.Pool{
				PoolKeyHash: pool, RewardAccount: registered,
			})
			for _, account := range []models.Account{
				{
					StakingKey: frozen, AddedSlot: 1, Active: true,
					DrepType: models.DrepTypeAlwaysNoConfidence,
				},
				{
					StakingKey: registered, AddedSlot: 1, Active: true,
					DrepType: models.DrepTypeAlwaysAbstain,
				},
			} {
				require.NoError(
					t,
					ledgerDBFor(t, db).ImportAccount(&account, nil),
				)
			}
			require.NoError(t, persistImportedSnapshot(
				t.Context(),
				importTargetForTest(t, ImportConfig{
					UtxoSet:  importSetFor(t, db),
					Database: db,
					Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
					State: &RawLedgerState{
						Epoch: 102, EpochNonce: []byte{0x01},
						EraIndex: tc.eraIndex,
					},
				}),
				999,
				snapshotImportTarget{
					name: "mark", targetEpoch: 102,
					snap: &ParsedSnapShot{PoolParams: map[string]*ParsedPool{
						hex.EncodeToString(pool): {
							PoolKeyHash: pool, RewardAccount: tc.markAccount,
						},
					}},
				},
				[]*models.PoolStakeSnapshot{{
					Epoch: 102, SnapshotType: "mark", PoolKeyHash: pool,
					TotalStake: 100, DelegatorCount: 1, CapturedSlot: 55,
				}},
			))
			stored, err := ledgerDBFor(t, db).GetPoolStakeSnapshotsByEpoch(
				102, "mark", nil,
			)
			require.NoError(t, err)
			require.Len(t, stored, 1)
			require.True(t, stored[0].RewardAccountAutoVoteResolved)
			require.Equal(t, tc.want, stored[0].RewardAccountAutoVote)
		})
	}
}
