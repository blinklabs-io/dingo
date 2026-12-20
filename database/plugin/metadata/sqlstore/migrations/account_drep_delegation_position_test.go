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
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// TestAccountDRepDelegationPositionBackfill covers the upgrade of a database
// whose accounts predate the position columns: each account on a predefined
// DRep takes the position of its newest certificate delegating it to that
// DRep, across several batches, and every other account keeps 0.
func TestAccountDRepDelegationPositionBackfill(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "account-drep-delegation-position"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	// Transactions 1 and 2 are block indexes 0 and 1 of slot 100.
	// Account 1 is on always-no-confidence (3): its newest delegation there
	// is certificate 1, an older one at slot 50 has no certificate row, and
	// its newer delegation to always-abstain (2) is not on its current DRep.
	// Account 2 is on 3 by certificate 3, account 3 on 2 by certificate 2,
	// account 4 on 3 with no certificate, and account 5 on a key DRep.
	// Account 6 has three certificates to 3 in slot 100; certificate 4 is
	// newest by block and certificate index, and is not the first row.
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash) VALUES (1, x'01'), (2, x'02')`,
		`INSERT INTO applied_transaction (tx_id, slot, block_index)
VALUES (1, 100, 0), (2, 100, 1)`,
		`INSERT INTO certs (id, transaction_id, slot, cert_index)
VALUES (1, 1, 100, 0), (2, 1, 100, 1), (3, 2, 100, 0), (4, 2, 100, 1)`,
		`INSERT INTO account (id, staking_key, credential_tag, drep_type, active, added_slot)
VALUES (1, x'01', 0, 3, TRUE, 100), (2, x'02', 0, 3, TRUE, 100),
       (3, x'03', 0, 2, TRUE, 100), (4, x'04', 0, 3, TRUE, 10),
       (5, x'05', 0, 0, TRUE, 100), (6, x'06', 0, 3, TRUE, 100)`,
		`INSERT INTO vote_delegation (staking_key, credential_tag, drep_type, certificate_id, added_slot)
VALUES (x'01', 0, 3, 1, 100), (x'01', 0, 2, 4, 100), (x'05', 0, 0, 4, 100),
       (x'06', 0, 3, 2, 100), (x'06', 0, 3, 4, 100), (x'06', 0, 3, 1, 100)`,
		`INSERT INTO stake_vote_delegation (staking_key, credential_tag, drep_type, certificate_id, added_slot)
VALUES (x'01', 0, 3, NULL, 50)`,
		`INSERT INTO stake_vote_registration_delegation (staking_key, credential_tag, drep_type, certificate_id, added_slot)
VALUES (x'02', 0, 3, 3, 100)`,
		`INSERT INTO vote_registration_delegation (staking_key, credential_tag, drep_type, certificate_id, added_slot)
VALUES (x'03', 0, 2, 2, 100)`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	rows, err := db.QueryContext(ctx, `
SELECT id, drep_delegation_slot, drep_delegation_block_index,
    drep_delegation_cert_index
FROM account ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	var got [][4]int64
	for rows.Next() {
		var row [4]int64
		require.NoError(t, rows.Scan(&row[0], &row[1], &row[2], &row[3]))
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, [][4]int64{
		{1, 100, 0, 0},
		{2, 100, 1, 0},
		{3, 100, 0, 1},
		{4, 0, 0, 0},
		{5, 0, 0, 0},
		{6, 100, 1, 1},
	}, got)

}
