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

package migrations_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The backfill summarises existing mint and burn history in policy batches:
// the same name under two policies is two assets, an asset's row holds its
// smallest (slot, tx_index) whatever the row order, a NULL name and an empty
// name are one asset, and an asset split across batches is not duplicated.
func TestMintedAssetSummaryBackfillSummarisesHistory(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "minted-asset-summary"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()

	type event struct {
		policy  byte
		name    any
		slot    any
		txIndex any
	}
	events := []event{
		{0x01, []byte("a"), 20, 5}, {0x01, []byte("a"), 20, 2},
		{0x01, []byte("a"), 30, 0},
		{0x02, []byte("a"), 7, 4},
		{0x03, nil, 9, 1}, {0x03, []byte{}, 8, 3},
		{0x04, []byte("b"), 5, nil},
		{0x05, []byte("c"), nil, 1},
		{0x06, []byte("d"), 50, 0}, {0x07, []byte("e"), 51, 0},
	}
	for i, e := range events {
		_, err := db.ExecContext(ctx, `
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, x'00', ?, '1', ?)`,
			[]byte(fmt.Sprintf("tx-%02d", i)),
			slices.Repeat([]byte{e.policy}, 28), e.name, e.slot, e.txIndex)
		require.NoError(t, err)
	}

	// Two policies per batch, so the seven policies need several batches.
	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	rows, err := db.QueryContext(ctx, `
SELECT hex(substr(policy_id, 1, 1)), hex(name), first_slot, first_tx_index
FROM minted_asset ORDER BY policy_id, name`)
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var policy, name string
		var slot, txIndex int64
		require.NoError(t, rows.Scan(&policy, &name, &slot, &txIndex))
		got = append(got, fmt.Sprintf("%s:%s@%d.%d", policy, name, slot, txIndex))
	}
	require.NoError(t, rows.Err())
	// Policy 05's only event has no slot and is skipped.
	require.Equal(t, []string{
		"01:61@20.2", "02:61@7.4", "03:@8.3", "04:62@5.0",
		"06:64@50.0", "07:65@51.0",
	}, got)
}
