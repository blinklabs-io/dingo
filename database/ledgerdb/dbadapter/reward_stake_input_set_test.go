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

package dbadapter_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// The adapter hands a stake input set to the metadata store as a delta, so a
// second epoch whose credentials barely moved writes only the moved ones.
func TestAdapterSavesStakeInputSetAsDelta(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	adapter := dbadapter.New(db)
	set := func(epoch uint64, moved int) []*models.RewardStakeInput {
		out := make([]*models.RewardStakeInput, 0, 20)
		for i := range 20 {
			stake := uint64(100 + i)
			if i < moved {
				stake += epoch
			}
			out = append(out, &models.RewardStakeInput{
				Epoch:         epoch,
				PoolKeyHash:   bytes.Repeat([]byte{0xb1}, 28),
				StakingKey:    bytes.Repeat([]byte{byte(i + 1)}, 28),
				Stake:         types.Uint64(stake),
				Registered:    true,
				CapturedSlot:  epoch * 10,
				BoundarySlot:  epoch*10 + 1,
				CredentialTag: 0,
			})
		}
		return out
	}
	require.NoError(t, adapter.SaveRewardStakeInputSet(1, set(1, 0), nil))
	require.NoError(t, adapter.SaveRewardStakeInputSet(2, set(2, 2), nil))
	var spans, full int
	require.NoError(t, raw.QueryRow(`SELECT COUNT(*) FROM reward_stake_input_span`).Scan(&spans))
	require.NoError(t, raw.QueryRow(`SELECT COUNT(*) FROM reward_stake_input`).Scan(&full))
	require.Equal(t, 22, spans)
	require.Zero(t, full)
	rows, err := adapter.GetRewardStakeInputs(2, nil)
	require.NoError(t, err)
	require.Len(t, rows, 20)
	require.Equal(t, types.Uint64(102), rows[0].Stake)
}

// A store that can only add stake input rows cannot replace a set, so the
// adapter refuses rather than leave the epoch's earlier rows beside the new.
func TestAdapterRefusesAStakeInputSetWithoutTheSetCapability(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabaseWithMetadataWrapper(
		t,
		dbtest.Options{Config: &database.Config{
			DataDir: t.TempDir(), Role: database.RoleReleased,
		}},
		func(m metadata.MetadataStore) metadata.MetadataStore {
			return rowOnlyMetadata{MetadataStore: m}
		},
	)
	require.NoError(t, err)
	adapter := dbadapter.New(db)
	row := &models.RewardStakeInput{
		Epoch: 3, PoolKeyHash: bytes.Repeat([]byte{0xb1}, 28),
		StakingKey: bytes.Repeat([]byte{1}, 28), Stake: 5, Registered: true,
	}
	require.Error(t, adapter.SaveRewardStakeInputSet(3, []*models.RewardStakeInput{row}, nil))
	rows, err := adapter.GetRewardStakeInputs(3, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
}

// rowOnlyMetadata hides the optional capabilities of the store it wraps.
type rowOnlyMetadata struct {
	metadata.MetadataStore
}
