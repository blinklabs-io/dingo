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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/stretchr/testify/require"
)

func drepStakeSnapshotRows(t *testing.T, store *Store) []string {
	t.Helper()
	rows, err := store.writeDB.Query(`SELECT epoch, drep_type, drep, amount,
boundary_slot FROM drep_stake_snapshot ORDER BY epoch, drep_type, drep`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var epoch, drepType, amount, slot int64
		var drep []byte
		require.NoError(t, rows.Scan(&epoch, &drepType, &drep, &amount, &slot))
		out = append(out, fmt.Sprintf("%d %d %x %d %d",
			epoch, drepType, drep, amount, slot))
	}
	require.NoError(t, rows.Err())
	return out
}

// Each epoch's distribution is stored whole, the predefined DReps with an
// empty credential; saving an epoch again replaces it, and a rollback below
// a boundary removes that epoch's rows.
func TestDRepStakeSnapshotReplacesAndRollsBack(t *testing.T) {
	t.Parallel()
	testDRepStakeSnapshotReplacesAndRollsBack(t, newMigratedTestStore(t))
}

func testDRepStakeSnapshotReplacesAndRollsBack(t *testing.T, store *Store) {
	t.Helper()
	cred := []byte{0xaa, 0xbb}
	gone := []byte{0xcc}
	require.NoError(t, store.SaveDRepStakeSnapshot(5, 500,
		[]models.DRepStakeDistributionEntry{
			{Credential: cred, Stake: 10},
			{Credential: gone, Stake: 7, DRepType: 1, CredentialTag: 1},
			{DRepType: uint8(models.DrepTypeAlwaysAbstain), Stake: 3},
		}, nil))
	require.NoError(t, store.SaveDRepStakeSnapshot(6, 600,
		[]models.DRepStakeDistributionEntry{
			{Credential: cred, Stake: 11},
			{Credential: gone, Stake: 7, DRepType: 1, CredentialTag: 1},
			{DRepType: uint8(models.DrepTypeAlwaysNoConfidence), Stake: 4},
		}, nil))
	// A boundary derived again replaces its epoch's rows only.
	require.NoError(t, store.SaveDRepStakeSnapshot(6, 600,
		[]models.DRepStakeDistributionEntry{
			{Credential: cred, Stake: 12},
			{DRepType: uint8(models.DrepTypeAlwaysNoConfidence), Stake: 4},
		}, nil))
	require.Equal(t, []string{
		"5 0 aabb 10 500",
		"5 1 cc 7 500",
		"5 2  3 500",
		"6 0 aabb 12 600",
		"6 3  4 600",
	}, drepStakeSnapshotRows(t, store))

	var table metadata.FactTable
	for _, ft := range metadata.FactTables {
		if ft.Name == "drep_stake_snapshot" {
			table = ft
		}
	}
	txn := store.Transaction(t.Context())
	require.NoError(t, store.DeleteFactRowsAfter(table, 599, txn))
	require.NoError(t, txn.Commit())
	require.Equal(t, []string{
		"5 0 aabb 10 500",
		"5 1 cc 7 500",
		"5 2  3 500",
	}, drepStakeSnapshotRows(t, store))
}

// A distribution larger than one INSERT's parameter budget is stored whole.
func TestDRepStakeSnapshotSpansInsertBatches(t *testing.T) {
	t.Parallel()
	testDRepStakeSnapshotSpansInsertBatches(t, newMigratedTestStore(t))
}

func testDRepStakeSnapshotSpansInsertBatches(t *testing.T, store *Store) {
	t.Helper()
	n := store.dialect.ParameterLimit()/5 + 1
	dist := make([]models.DRepStakeDistributionEntry, n)
	var want uint64
	for i := range dist {
		dist[i] = models.DRepStakeDistributionEntry{
			Credential: []byte{byte(i >> 16), byte(i >> 8), byte(i)},
			Stake:      uint64(i) + 1,
		}
		want += uint64(i) + 1
	}
	require.NoError(t, store.SaveDRepStakeSnapshot(9, 900, dist, nil))
	var count, total int64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*), SUM(amount) FROM drep_stake_snapshot WHERE epoch = 9`,
	).Scan(&count, &total))
	require.Equal(t, int64(n), count)
	require.Equal(t, int64(want), total)
}
