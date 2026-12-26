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

// testHistoryAssetPathsAgree seeds outputs created at slots 1 through 6,
// outputs 2 and 5 spent, policy pa held by outputs 1, 2, 4 and 5 (name n1)
// and 4 and 6 (name n2), and policy pb by output 3. Every asset access path
// must return the same rows for each status, creation bound, order and page.
func testHistoryAssetPathsAgree(t *testing.T, store *Store) {
	t.Helper()
	ids := make(map[int]int64)
	for slot := 1; slot <= 6; slot++ {
		producer := fixtureIdentityRow(
			t, store, 0, bytes.Repeat([]byte{byte(slot)}, 32),
		)
		_, err := store.writeDB.Exec(store.dialect.Rebind(
			"INSERT INTO utxo (tx_id, output_idx, credential_tag, "+
				"staking_key_id, added_slot, created_slot, "+
				"created_block_index, amount, payment_script) "+
				"VALUES (?, 0, 0, ?, ?, ?, 0, '1', FALSE)",
		), producer, fixtureCredentialID(t, store, []byte{9}), slot, slot)
		require.NoError(t, err)
		var id int64
		require.NoError(t, store.writeDB.QueryRow(store.dialect.Rebind(
			"SELECT id FROM utxo WHERE tx_id = ?",
		), producer).Scan(&id))
		ids[slot] = id
	}
	for _, slot := range []int{2, 5} {
		_, err := store.writeDB.Exec(store.dialect.Rebind(
			"INSERT INTO utxo_spend (utxo_id, slot) VALUES (?, ?)",
		), ids[slot], slot+10)
		require.NoError(t, err)
	}
	for id, identity := range [][2]string{
		{"pa", "n1"}, {"pa", "n2"}, {"pb", "n1"},
	} {
		_, err := store.writeDB.Exec(store.dialect.Rebind(
			"INSERT INTO asset_identity (id, policy_id, name) "+
				"VALUES (?, ?, ?)",
		), id+1, []byte(identity[0]), []byte(identity[1]))
		require.NoError(t, err)
	}
	for asset, slots := range map[int][]int{
		1: {1, 2, 4, 5}, 2: {4, 6}, 3: {3},
	} {
		for _, slot := range slots {
			_, err := store.writeDB.Exec(store.dialect.Rebind(
				"INSERT INTO asset_holding (utxo_id, asset_id, amount) "+
					"VALUES (?, ?, '1')",
			), ids[slot], asset)
			require.NoError(t, err)
		}
	}

	before := uint64(4)
	for _, tc := range []struct {
		label string
		query models.UtxoHistoryQuery
		want  []uint64
	}{
		{"any status", models.UtxoHistoryQuery{}, []uint64{1, 2, 4, 5, 6}},
		{"unspent", models.UtxoHistoryQuery{
			Status: models.UtxoHistoryStatusUnspent,
		}, []uint64{1, 4, 6}},
		{"spent", models.UtxoHistoryQuery{
			Status: models.UtxoHistoryStatusSpent,
		}, []uint64{2, 5}},
		{"name created_before newest first", models.UtxoHistoryQuery{
			AssetName:     []byte("n1"),
			CreatedBefore: &before,
			Descending:    true,
		}, []uint64{4, 2, 1}},
	} {
		for _, path := range []models.UtxoHistoryAssetPath{
			models.UtxoHistoryAssetPathUnset,
			models.UtxoHistoryAssetPathHoldings,
			models.UtxoHistoryAssetPathCreationOrder,
		} {
			for _, limit := range []int{0, 2} {
				query := tc.query
				query.MatchAllAddresses = true
				query.FilterByAsset = true
				query.AssetPolicyID = []byte("pa")
				query.AssetPath = path
				query.Limit = limit
				var got []uint64
				for {
					rows, err := store.GetUtxosWithHistory(&query, nil)
					require.NoError(t, err, tc.label)
					for _, row := range rows {
						got = append(got, row.TxSlot)
					}
					if limit == 0 || len(rows) < limit {
						break
					}
					last := rows[len(rows)-1]
					query.After = &models.UtxoOrderingCursor{
						Slot:       last.TxSlot,
						BlockIndex: last.TxBlockIndex,
						OutputIdx:  last.OutputIdx,
						TxId:       last.TxId,
					}
				}
				require.Equal(
					t, tc.want, got,
					"%s path=%d limit=%d", tc.label, path, limit,
				)
			}
		}
	}
}

func TestSQLiteHistoryAssetPathsAgree(t *testing.T) {
	t.Parallel()
	testHistoryAssetPathsAgree(t, newMigratedSQLiteStore(t))
}
