//go:build dingo_extra_plugins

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
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// MySQL has no DROP INDEX IF EXISTS, and the deferred-index cycle can leave
// idx_utxo_payment_script_amount absent before the contract phase runs. The
// contract's plain DROP INDEX must then still complete the migration.
func TestScriptLockedSupplyContractToleratesMissingIndexOnMySQL(t *testing.T) {
	t.Parallel()
	rootDSN := mysqlEngineTestRootDSN(t)

	database := "dingo_script_supply_contract"
	admin, err := sql.Open("mysql", rootDSN)
	require.NoError(t, err)
	defer admin.Close()
	require.NoError(t, admin.Ping())
	_, err = admin.Exec("DROP DATABASE IF EXISTS `" + database + "`")
	require.NoError(t, err)
	_, err = admin.Exec("CREATE DATABASE `" + database + "`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE IF EXISTS `" + database + "`")
	})

	cfg, err := mysqldriver.ParseDSN(rootDSN)
	require.NoError(t, err)
	cfg.DBName = database
	cfg.MultiStatements = false
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer db.Close()

	registry, err := migrations.MySQLRegistry()
	require.NoError(t, err)
	last := registryPosition("script-locked-supply-aggregate") - 1
	require.Equal(t, "script-locked-supply-aggregate", registry[last].Name)
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "mysql",
		Registry: registry[:last],
		Locker:   migrations.NewProcessLocker(),
	}
	require.NoError(t, runner.Run(context.Background()))
	indexCount := func() int {
		t.Helper()
		var count int
		require.NoError(t, db.QueryRow(`
SELECT COUNT(*) FROM information_schema.statistics
WHERE table_schema = ? AND table_name = 'utxo'
  AND index_name = 'idx_utxo_payment_script_amount'`, database).Scan(&count))
		return count
	}
	require.NotZero(t, indexCount())
	_, err = db.Exec("DROP INDEX `idx_utxo_payment_script_amount` ON `utxo`")
	require.NoError(t, err)

	runner.Registry = registry
	require.NoError(t, runner.Run(context.Background()))
	require.Zero(t, indexCount())
	var count int
	require.NoError(t, db.QueryRow(
		"SELECT COUNT(*) FROM script_locked_supply",
	).Scan(&count))
	require.Zero(t, count)
}
