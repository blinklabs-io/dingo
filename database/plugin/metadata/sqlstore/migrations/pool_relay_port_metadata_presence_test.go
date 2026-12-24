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
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The presence migration adds nullable flags and leaves rows written before it
// NULL, which readers treat as unknown and infer from the stored values as
// before. Rows written after it hold the flag, port 0 and empty metadata
// included.
func TestPoolRelayPortMetadataPresenceMigration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	version := migrations.StableVersion("pool-relay-port-metadata-presence")
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Version == version
	})
	require.GreaterOrEqual(t, index, 0)
	db, runTo := migratedPrefixDB(t, index)

	_, err = db.ExecContext(
		ctx,
		`INSERT INTO pool (id, pool_key_hash) VALUES (1, X'01')`,
	)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
INSERT INTO pool_registration (id, pool_id, pool_key_hash, certificate_id, added_slot, registration_index, metadata_url, metadata_hash)
VALUES (1, 1, X'01', 7, 100, 1, '', X'')`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
INSERT INTO pool_registration_relay (id, pool_registration_id, pool_id, relay_type, hostname, port)
VALUES (1, 1, 1, 1, 'relay.example', 0)`)
	require.NoError(t, err)

	runTo(registry)
	// Running the registry again is a no-op.
	runTo(registry)

	var metadataPresent, portPresent sql.NullBool
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT metadata_present FROM pool_registration WHERE id = 1`,
	).Scan(&metadataPresent))
	require.False(t, metadataPresent.Valid, "a legacy registration stays unknown")
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT port_present FROM pool_registration_relay WHERE id = 1`,
	).Scan(&portPresent))
	require.False(t, portPresent.Valid, "a legacy relay stays unknown")

	_, err = db.ExecContext(ctx, `
INSERT INTO pool_registration (id, pool_id, pool_key_hash, certificate_id, added_slot, registration_index, metadata_url, metadata_hash, metadata_present)
VALUES (2, 1, X'01', 8, 200, 2, '', X'', true)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
INSERT INTO pool_registration_relay (id, pool_registration_id, pool_id, relay_type, hostname, port, port_present)
VALUES (2, 2, 1, 1, 'relay.example', 0, true)`)
	require.NoError(t, err)
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT metadata_present FROM pool_registration WHERE id = 2`,
	).Scan(&metadataPresent))
	require.Equal(t, sql.NullBool{Bool: true, Valid: true}, metadataPresent)
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT port_present FROM pool_registration_relay WHERE id = 2`,
	).Scan(&portPresent))
	require.Equal(t, sql.NullBool{Bool: true, Valid: true}, portPresent)

	var dirty bool
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT dirty FROM schema_migrations WHERE version = ?`, version,
	).Scan(&dirty))
	require.False(t, dirty)
}
