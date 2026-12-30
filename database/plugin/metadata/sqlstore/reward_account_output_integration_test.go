//go:build dingo_db_integration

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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestPostgresRewardAccountOutputIntegration(t *testing.T) {
	dsn := os.Getenv("DINGO_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:dingo@127.0.0.1:55432/dingo_test?sslmode=disable"
	}
	admin, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	schema := testutil.UniqueName("rao")
	_, err = admin.Exec(`CREATE SCHEMA "` + schema + `"`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(`DROP SCHEMA "` + schema + `" CASCADE`)
		_ = admin.Close()
	})
	exerciseRewardAccountOutput(
		t, "pgx", postgresDSNWithSearchPath(t, dsn, schema), "postgres", schema,
		`SELECT indexname FROM pg_indexes
WHERE schemaname = current_schema() AND tablename = 'reward_account_output'
ORDER BY indexname`,
		"reward_account_output_natural_pkey",
	)
}

func TestMySQLRewardAccountOutputIntegration(t *testing.T) {
	dsn := os.Getenv("DINGO_MYSQL_DSN")
	if dsn == "" {
		dsn = "root:dingo@tcp(127.0.0.1:53306)/dingo_test?parseTime=true"
	}
	admin, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	database := testutil.UniqueName("rao")
	_, err = admin.Exec("CREATE DATABASE `" + database + "`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE `" + database + "`")
		_ = admin.Close()
	})
	exerciseRewardAccountOutput(
		t, "mysql", mysqlDSNWithDatabase(t, dsn, database), "mysql", database,
		`SELECT DISTINCT index_name FROM information_schema.statistics
WHERE table_schema = DATABASE() AND table_name = 'reward_account_output'
ORDER BY index_name`,
		"PRIMARY",
	)
}

// exerciseRewardAccountOutput upgrades a populated table to the current
// schema, empties it, checks the table's index set, and requires the readers to return
// the digest recorded on SQLite for the same workload.
func exerciseRewardAccountOutput(
	t *testing.T,
	driver, dsn, dialectName, lockNamespace, indexQuery, primary string,
) {
	t.Helper()
	db, err := OpenDB(driver, dsn, dialectName, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	upgradeRewardAccountOutput(t, db, dialectName, lockNamespace)
	var dialect Dialect
	var registry []migrations.Migration
	var locker migrations.Locker
	switch dialectName {
	case "postgres":
		dialect = PostgresDialect()
		registry, err = migrations.PostgresRegistry()
		locker = integrationMigrationLocker("postgres", lockNamespace)
	case "mysql":
		dialect = MySQLDialect()
		registry, err = migrations.MySQLRegistry()
		locker = integrationMigrationLocker("mysql", lockNamespace)
	}
	require.NoError(t, err)
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         dialect,
		Migrations:      registry,
		MigrationLocker: locker,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	require.NoError(t, store.Start(context.Background()))

	rows, err := db.Query(indexQuery)
	require.NoError(t, err)
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	want := []string{
		primary,
		"idx_reward_account_output_credential_epoch",
		"idx_reward_account_output_pending_round",
	}
	// MySQL has no partial indexes, so only PostgreSQL builds the partial
	// credential index over the unfolded rows.
	if dialectName == "postgres" {
		want = append(want, "idx_reward_account_output_credential_unfolded")
	}
	require.ElementsMatch(t, want, names)

	require.Equal(t, rewardAccountOutputReaderDigest,
		rewardAccountOutputReaderDigestOf(t, store))
	requireRewardOutputRollback(t, store)
	requireRewardOutputPrune(t, store)
}

// upgradeRewardAccountOutput migrates to the schema before the natural-key
// table, seeds it, stops the copy part way, resumes it, and requires every row
// back. It leaves the table empty.
func upgradeRewardAccountOutput(
	t *testing.T,
	db *sql.DB,
	dialectName, lockNamespace string,
) {
	t.Helper()
	ctx := context.Background()
	var registry []migrations.Migration
	var err error
	if dialectName == "postgres" {
		registry, err = migrations.PostgresRegistry()
	} else {
		registry, err = migrations.MySQLRegistry()
	}
	require.NoError(t, err)
	position := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "reward-account-output-natural-key"
	})
	require.Positive(t, position)
	runner := migrations.Runner{
		DB:       db,
		Dialect:  dialectName,
		Registry: registry[:position],
		Locker:   integrationMigrationLocker(dialectName, lockNamespace),
	}
	require.NoError(t, runner.Run(ctx))

	insert := `
INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if dialectName == "postgres" {
		insert = PostgresDialect().Rebind(insert)
	}
	for i := range 120 {
		pool := []byte{byte(i % 7)}
		if i%11 == 0 {
			pool = []byte{}
		}
		_, err := db.Exec(insert, []byte{0x40, byte(i)}, pool,
			[]string{"leader", "member"}[i%2], i%3, i%2,
			fmt.Sprint(1000+i), i%5 != 0, i%4 == 0, i, 2*i, i%3 == 0)
		require.NoError(t, err)
	}
	read := func() []string {
		rows, err := db.Query(`
SELECT epoch, pool_key_hash, credential_tag, staking_key, reward_type, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
FROM reward_account_output
ORDER BY epoch, pool_key_hash, credential_tag, staking_key, reward_type`)
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		var ret []string
		for rows.Next() {
			var epoch, tag, captured, boundary int64
			var pool, staking []byte
			var rewardType, amount string
			var spendable, guarded, folded bool
			require.NoError(t, rows.Scan(&epoch, &pool, &tag, &staking,
				&rewardType, &amount, &spendable, &guarded, &captured,
				&boundary, &folded))
			ret = append(ret, fmt.Sprint(epoch, pool, tag, staking,
				rewardType, amount, spendable, guarded, captured, boundary,
				folded))
		}
		require.NoError(t, rows.Err())
		return ret
	}
	before := read()
	require.Len(t, before, 120)

	interrupted := slices.Clone(registry)
	interrupted[position].BatchSize = 8
	backfill := interrupted[position].Backfill
	stopped := errors.New("stopped")
	batches := 0
	interrupted[position].Backfill = func(
		ctx context.Context, batch migrations.Batch,
	) (migrations.BatchResult, error) {
		if batches++; batches > 2 {
			return migrations.BatchResult{}, stopped
		}
		return backfill(ctx, batch)
	}
	runner.Registry = interrupted
	require.ErrorIs(t, runner.Run(ctx), stopped)
	interrupted[position].Backfill = backfill
	require.NoError(t, runner.Run(ctx))
	require.NoError(t, runner.Run(ctx))
	require.Equal(t, before, read())
	var missing int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM reward_account_output o
WHERE NOT EXISTS (SELECT 1 FROM reward_account_output_slot s
WHERE s.captured_slot = o.captured_slot AND s.epoch = o.epoch)`).Scan(&missing))
	require.Zero(t, missing)
	_, err = db.Exec("DELETE FROM reward_account_output")
	require.NoError(t, err)
}

// requireRewardOutputRollback checks the rollback on the store's own engine.
func requireRewardOutputRollback(t *testing.T, store *Store) {
	t.Helper()
	require.NoError(t, store.DeleteRewardStateAfterSlot(0, nil))
	for _, table := range []string{
		"reward_account_output", "reward_account_output_slot",
	} {
		var left int
		require.NoError(t, store.writeDB.QueryRow(
			"SELECT COUNT(*) FROM "+table+" WHERE captured_slot > 0",
		).Scan(&left))
		require.Zero(t, left, table)
	}
}

// requireRewardOutputPrune prunes in batches of three rows, so each batch
// resumes after the natural key the previous one ended on, on the store's own
// engine. The keys carry bytes above 0x7f, and the kept unfolded credits of a
// credited round lie between the pruned rows.
func requireRewardOutputPrune(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	for _, statement := range []string{
		"DELETE FROM reward_account_output",
		"DELETE FROM reward_account_output_slot",
		"DELETE FROM reward_credit_round",
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	var outputs []*models.RewardAccountOutput
	want := map[string]bool{}
	for epoch := range uint64(3) {
		for i := range 40 {
			output := &models.RewardAccountOutput{
				Epoch:         epoch,
				PoolKeyHash:   bytes.Repeat([]byte{byte(0x30 + i%5*0x30)}, 28),
				CredentialTag: uint8(i % 2), //nolint:gosec // 0 or 1
				StakingKey: append(
					bytes.Repeat([]byte{0xa0}, 27), byte(0x6c+i),
				),
				RewardType:   []string{"leader", "member"}[i/2%2],
				Amount:       1,
				Spendable:    i%7 != 0,
				Guarded:      i%9 == 0,
				CapturedSlot: epoch * 100,
				BoundarySlot: epoch * 100,
			}
			outputs = append(outputs, output)
			folded := epoch == 0 && i%3 == 0
			// Epoch 0 is credited: its unfolded, spendable, unguarded
			// credits survive the prune, as does every output of epoch 2.
			if epoch == 2 ||
				(epoch == 0 && output.Spendable && !output.Guarded && !folded) {
				want[fmt.Sprintf("%d %x", epoch, output.StakingKey)] = true
			}
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	_, err := store.writeDB.Exec(store.dialect.Rebind(
		"INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot) " +
			"VALUES (0, 0)",
	))
	require.NoError(t, err)
	for i := 0; i < 40; i += 3 {
		_, err := store.writeDB.Exec(store.dialect.Rebind(
			"UPDATE reward_account_output SET folded = TRUE "+
				"WHERE epoch = 0 AND staking_key = ?",
		), append(bytes.Repeat([]byte{0xa0}, 27), byte(0x6c+i)))
		require.NoError(t, err)
	}
	store.rememberRewardStatePruneBatchRows("reward_account_output", 3)
	require.NoError(t, store.DeleteRewardStateBeforeEpoch(ctx, 2, nil))
	rows, err := store.writeDB.Query(
		"SELECT epoch, staking_key FROM reward_account_output",
	)
	require.NoError(t, err)
	got := map[string]bool{}
	for rows.Next() {
		var epoch int64
		var staking []byte
		require.NoError(t, rows.Scan(&epoch, &staking))
		got[fmt.Sprintf("%d %x", epoch, staking)] = true
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, want, got)
}
