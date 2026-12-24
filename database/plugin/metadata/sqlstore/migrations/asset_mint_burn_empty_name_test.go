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
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// Earlier writers stored the empty asset name of a mint/burn event as NULL,
// which the asset read never matches, and NULL let one event be stored twice.
// The repair keeps the lowest id of each event and stores its name as a
// zero-length value, after which the read counts every event.
func TestAssetMintBurnEmptyNameBackfill(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "asset-mint-burn-empty-name"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()

	policy := bytes.Repeat([]byte{0x1b}, 28)
	tx := func(seed byte) []byte { return bytes.Repeat([]byte{seed}, 32) }
	for _, row := range []struct {
		id   int
		tx   byte
		name []byte
		slot int
	}{
		{1, 1, nil, 10},         // the first mint, stored as NULL
		{2, 1, []byte("T"), 10}, // another asset of the same transaction
		{3, 2, nil, 20},         // one event stored twice as NULL
		{4, 2, nil, 20},
		{5, 3, nil, 30}, // NULL, then the same event as empty
		{6, 3, []byte{}, 30},
		{7, 4, []byte{}, 40}, // empty, then the same event as NULL
		{8, 4, nil, 40},
		{9, 5, nil, 50}, // a burn, stored as NULL
	} {
		_, err := db.ExecContext(ctx, `
INSERT INTO asset_mint_burn (id, tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, 'fp', ?, '1', 0)`,
			row.id, tx(row.tx), policy, row.name, row.slot)
		require.NoError(t, err)
	}

	// Rows 3 and 4 fall in the first batch, so the keeper's duplicate is
	// also one of the batch's own events.
	registry[index].BatchSize = 3
	var logged bytes.Buffer
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
		Logger:   slog.New(slog.NewJSONHandler(&logged, nil)),
	}
	require.NoError(t, runner.Run(ctx))

	var batches int
	var changed int64
	decoder := json.NewDecoder(&logged)
	for decoder.More() {
		var record struct {
			Msg  string `json:"msg"`
			Rows int64  `json:"rows"`
		}
		require.NoError(t, decoder.Decode(&record))
		if record.Msg == "metadata migration backfill batch" {
			batches++
			changed += record.Rows
		}
	}
	require.Equal(t, 3, batches)
	// Rows 4, 6 and 8 are deleted and rows 1, 3, 5 and 9 are renamed.
	require.EqualValues(t, 7, changed)

	rows, err := db.QueryContext(ctx,
		`SELECT id, name IS NULL FROM asset_mint_burn ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	var kept []int
	for rows.Next() {
		var id int
		var null bool
		require.NoError(t, rows.Scan(&id, &null))
		require.False(t, null, "row %d kept a NULL name", id)
		kept = append(kept, id)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []int{1, 2, 3, 5, 7, 9}, kept)

	// The read this repair serves runs against the schema in force when the
	// repair runs, which holds the events by transaction hash, policy and
	// name; the dictionary migrations chained later re-key them by id.
	var initialTxHash []byte
	var eventCount int64
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT
    (SELECT first_event.tx_hash
     FROM asset_mint_burn AS first_event
     WHERE first_event.policy_id = ? AND first_event.name = ?
     ORDER BY first_event.slot ASC, first_event.tx_index ASC,
              first_event.id ASC
     LIMIT 1),
    COUNT(*)
FROM asset_mint_burn AS events
WHERE events.policy_id = ? AND events.name = ?`,
		policy, []byte{}, policy, []byte{},
	).Scan(&initialTxHash, &eventCount))
	require.Equal(t, tx(1), initialTxHash)
	require.EqualValues(t, 5, eventCount)
}
