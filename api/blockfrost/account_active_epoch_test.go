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

package blockfrost

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// registrationHistoryStore answers the registration history read with fixed
// rows, kept newest first and returned in the order asked for.
type registrationHistoryStore struct {
	*malformedHashStore
	rows []models.AccountRegistrationHistoryRow
}

func (s *registrationHistoryStore) GetAccountRegistrationHistoryByCredential(
	_ uint8,
	_ []byte,
	limit int,
	_ int,
	order string,
	_ types.Txn,
) ([]models.AccountRegistrationHistoryRow, error) {
	rows := slices.Clone(s.rows)
	if order != PaginationOrderDesc {
		slices.Reverse(rows)
	}
	if limit > 0 && limit < len(rows) {
		rows = rows[:limit]
	}
	return rows, nil
}

// Blockfrost's active_epoch is the epoch of the latest stake registration
// or deregistration, even for an account deregistered since, and null for
// one never registered.
func TestNodeAdapterAccountActiveEpochIsLatestRegistration(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	stakingKey := bytes.Repeat([]byte{0x72}, lcommon.Blake2b224Size)

	for name, tc := range map[string]struct {
		rows   []models.AccountRegistrationHistoryRow
		active bool
		want   *int64
	}{
		"deregistered in epoch 3": {
			rows: []models.AccountRegistrationHistoryRow{
				{AddedSlot: 3*86400 + 5, Action: "deregistered"},
				{AddedSlot: 1*86400 + 9, Action: "registered"},
			},
			active: false,
			want:   new(int64(3)),
		},
		"registered in epoch 2, account moved since": {
			rows: []models.AccountRegistrationHistoryRow{
				{AddedSlot: 2*86400 + 1, Action: "registered"},
			},
			active: true,
			want:   new(int64(2)),
		},
		"active with no certificate history": {
			active: true,
			want:   new(int64(4)),
		},
		"never registered": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &registrationHistoryStore{
				malformedHashStore: &malformedHashStore{},
				rows:               tc.rows,
			}
			adapter, raw, db := newDBBackedAdapterWithIndexer(
				t,
				dbtest.IndexerOptions{
					WrapMetadata: func(
						inner metadata.MetadataStore,
					) metadata.MetadataStore {
						store.MetadataStore = inner
						return store
					},
				},
				nodeConfig,
			)
			seedEpochs(t, adapter, raw, 0, 5)
			require.NoError(t, db.CreateAccount(
				context.Background(), nil,
				&models.Account{
					StakingKey: stakingKey,
					Active:     tc.active,
					// AddedSlot moves with later certificates, so it must
					// not decide active_epoch.
					AddedSlot: 4*86400 + 2,
				},
			))
			info, err := adapter.Account(
				t.Context(), newRewardHistoryStakeAddress(t, stakingKey),
			)
			require.NoError(t, err)
			assert.Equal(t, tc.want, info.ActiveEpoch)
		})
	}
}
