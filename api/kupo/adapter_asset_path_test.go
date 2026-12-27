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

package kupo

import (
	"bytes"
	"context"
	"encoding/hex"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// assetPathRecorder records the asset access path each history read starts
// with.
type assetPathRecorder struct {
	metadata.MetadataStore
	mu    sync.Mutex
	paths []models.UtxoHistoryAssetPath
}

func (r *assetPathRecorder) GetUtxosWithHistory(
	query *models.UtxoHistoryQuery,
	txn types.Txn,
) ([]models.UtxoWithHistory, error) {
	r.mu.Lock()
	r.paths = append(r.paths, query.AssetPath)
	r.mu.Unlock()
	return r.MetadataStore.GetUtxosWithHistory(query, txn)
}

// RebuildAddressTransactionIndex forwards the capability an API-mode database
// requires of its metadata store, which embedding the interface hides.
func (r *assetPathRecorder) RebuildAddressTransactionIndex(
	ctx context.Context,
	rebuild func(context.Context, models.Transaction) ([]models.AddressTransaction, error),
) error {
	return r.MetadataStore.(metadata.AddressTransactionIndexRebuilder).
		RebuildAddressTransactionIndex(ctx, rebuild)
}

// An asset pattern streams one storage query across pages, so the access path
// the store chooses on the first page carries to every later page instead of
// being measured again.
func TestAssetMatchesChooseAssetPathOnce(t *testing.T) {
	t.Parallel()
	recorder := &assetPathRecorder{}
	adapter, db, keys := newHistoryFixtureWithOptions(
		t,
		func(int) lcommon.Address { return historyFixtureEnterprise(t) },
		dbtest.IndexerOptions{
			WrapMetadata: func(
				store metadata.MetadataStore,
			) metadata.MetadataStore {
				recorder.MetadataStore = store
				return recorder
			},
		},
	)
	require.Greater(t, len(keys), historyFixturePageSize)
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	policy := bytes.Repeat([]byte{0x7a}, lcommon.Blake2b224Size)
	_, err = raw.Exec(
		`INSERT INTO asset_identity (id, policy_id, name) VALUES (1, ?, ?)`,
		policy, []byte("n"),
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT id, 1, '1' FROM utxo`,
	)
	require.NoError(t, err)

	iter, err := adapter.Matches(
		context.Background(),
		MatchQuery{Pattern: hex.EncodeToString(policy) + ".*"},
	)
	require.NoError(t, err)
	defer iter.Close()
	for {
		_, ok, err := iter.Next()
		require.NoError(t, err)
		if !ok {
			break
		}
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	require.Greater(t, len(recorder.paths), 1)
	require.Equal(
		t, models.UtxoHistoryAssetPathUnset, recorder.paths[0],
	)
	for page, path := range recorder.paths[1:] {
		require.NotEqual(
			t, models.UtxoHistoryAssetPathUnset, path,
			"page %d measured the asset again", page+2,
		)
	}
}
