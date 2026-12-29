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
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	mysqldriver "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestPostgresSQLStoreIntegration(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testSQLStoreIntegration(t, "pgx", dsn, "postgres", schema)
}

func TestPostgresRewardLiveStakeBatchBoundaries(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testRewardLiveStakeBatchBoundaries(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

// newPostgresIntegrationSchema creates a throwaway schema and returns a DSN
// whose search_path selects it.
func newPostgresIntegrationSchema(t *testing.T) (string, string) {
	t.Helper()
	dsn := os.Getenv("DINGO_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:dingo@127.0.0.1:55432/dingo_test?sslmode=disable"
	}
	admin, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	schema := testutil.UniqueName("sqlstore")
	_, err = admin.Exec(`CREATE SCHEMA "` + schema + `"`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(`DROP SCHEMA "` + schema + `" CASCADE`)
		_ = admin.Close()
	})
	return postgresDSNWithSearchPath(t, dsn, schema), schema
}

func TestPostgresHistoricalExpirationUsesClosureExecutionSlot(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testHistoricalExpirationUsesClosureExecutionSlot(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLHistoricalExpirationUsesClosureExecutionSlot(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testHistoricalExpirationUsesClosureExecutionSlot(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestPostgresPParamUpdateOrdering(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testPParamUpdateOrdering(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestPostgresGetSyncStateBounded(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testGetSyncStateBounded(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLGetSyncStateBounded(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testGetSyncStateBounded(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestMySQLPParamUpdateOrdering(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testPParamUpdateOrdering(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestPostgresUtxoOrderingAssetFilter(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testUtxoOrderingAssetFilter(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLUtxoOrderingAssetFilter(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testUtxoOrderingAssetFilter(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestPostgresListMintedAssetsPastSlotFoldLimit(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testListMintedAssetsPastSlotFoldLimit(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLListMintedAssetsPastSlotFoldLimit(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testListMintedAssetsPastSlotFoldLimit(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestPostgresAccountAggregateLimits(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testAccountAggregateLimits(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLAccountAggregateLimits(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testAccountAggregateLimits(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestMySQLSQLStoreIntegration(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testSQLStoreIntegration(t, "mysql", dsn, "mysql", database)
}

func TestMySQLRewardLiveStakeBatchBoundaries(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testRewardLiveStakeBatchBoundaries(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestMySQLOpCertConflictWithClientFoundRows(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	store := newIntegrationSQLStore(
		t,
		"mysql",
		mysqlDSNWithClientFoundRows(t, dsn),
		"mysql",
		database,
	)
	poolKeyHash := lcommon.PoolKeyHash{1}
	_, err := store.writeDB.ExecContext(
		t.Context(),
		"INSERT INTO pool (pool_key_hash, latest_op_cert_sequence) VALUES (?, ?)",
		poolKeyHash.Bytes(),
		encodeOpCertSequence(0),
	)
	require.NoError(t, err)
	require.NoError(t, store.UpdatePoolOpCertSequence(poolKeyHash, 2, 10, nil))

	err = store.UpdatePoolOpCertSequence(poolKeyHash, 3, 10, nil)
	require.ErrorContains(t, err, "opcert counter conflict")

	var latest, recorded int64
	require.NoError(t, store.writeDB.QueryRowContext(
		t.Context(),
		"SELECT latest_op_cert_sequence FROM pool WHERE pool_key_hash = ?",
		poolKeyHash.Bytes(),
	).Scan(&latest))
	require.NoError(t, store.writeDB.QueryRowContext(
		t.Context(),
		"SELECT sequence FROM pool_opcert_sequence WHERE pool_key_id = (SELECT id FROM credential WHERE hash = ?) AND slot = ?",
		poolKeyHash.Bytes(),
		10,
	).Scan(&recorded))
	require.Equal(t, uint64(2), decodeOpCertSequence(latest))
	require.Equal(t, latest, recorded)
}

func TestMySQLClearDanglingDRepDelegations(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	store := newIntegrationSQLStore(t, "mysql", dsn, "mysql", database)
	drep := bytes.Repeat([]byte{0xD1}, 28)
	stake := bytes.Repeat([]byte{0xD2}, 28)
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		CredentialTag: 0,
		Credential:    drep,
		AddedSlot:     10,
		Active:        false,
	}))
	require.NoError(t, store.ImportAccount(&models.Account{
		StakingKey:    stake,
		CredentialTag: 0,
		Drep:          drep,
		DrepType:      models.DrepTypeAddrKeyHash,
		AddedSlot:     10,
		CreatedSlot:   10,
		Active:        true,
	}, nil))

	cleared, err := store.ClearDanglingDRepDelegations(20, nil)
	require.NoError(t, err)
	require.Equal(t, 1, cleared)
	account, err := store.GetAccountByCredential(0, stake, true, nil)
	require.NoError(t, err)
	require.NotNil(t, account)
	require.Empty(t, account.Drep)

	db, ctx, err := store.dbFromTxn(nil)
	require.NoError(t, err)
	var clearCount int
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT count(*) FROM account_drep_clear
WHERE credential_tag = ? AND staking_key = ? AND added_slot = ?`,
		0, stake, 20,
	).Scan(&clearCount))
	require.Equal(t, 1, clearCount)
}

// newMySQLIntegrationDatabase creates a throwaway database and returns a DSN
// that selects it.
func newMySQLIntegrationDatabase(t *testing.T) (string, string) {
	t.Helper()
	dsn := os.Getenv("DINGO_MYSQL_DSN")
	if dsn == "" {
		dsn = "root:dingo@tcp(127.0.0.1:53306)/dingo_test?parseTime=true"
	}
	admin, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	database := testutil.UniqueName("sqlstore")
	_, err = admin.Exec("CREATE DATABASE `" + database + "`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE `" + database + "`")
		_ = admin.Close()
	})
	return mysqlDSNWithDatabase(t, dsn, database), database
}

func postgresDSNWithSearchPath(t *testing.T, dsn, schema string) string {
	t.Helper()
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	query := parsed.Query()
	query.Set("options", "-csearch_path="+schema)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func mysqlDSNWithDatabase(t *testing.T, dsn, database string) string {
	t.Helper()
	parsed, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	parsed.DBName = database
	return parsed.FormatDSN()
}

// newIntegrationSQLStore opens, migrates and starts a store against an
// external PostgreSQL or MySQL database.
func newIntegrationSQLStore(
	t *testing.T,
	driver, dsn, dialectName, lockNamespace string,
) *Store {
	t.Helper()
	return newIntegrationSQLStoreWithRegistry(
		t, driver, dsn, dialectName, lockNamespace, nil,
	)
}

// newIntegrationSQLStoreWithRegistry is newIntegrationSQLStore recording
// statement metrics on reg when it is not nil.
func newIntegrationSQLStoreWithRegistry(
	t *testing.T,
	driver, dsn, dialectName, lockNamespace string,
	reg *prometheus.Registry,
) *Store {
	t.Helper()
	db, err := OpenDB(driver, dsn, dialectName, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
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
	cfg := Config{
		WriteDB:         db,
		Dialect:         dialect,
		StorageMode:     types.StorageModeAPI,
		Migrations:      registry,
		MigrationLocker: locker,
	}
	if reg != nil {
		cfg.PromRegistry = reg
	}
	store, err := New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	require.NoError(t, store.Start(context.Background()))
	require.True(t, store.Ready())
	return store
}

func testSQLStoreIntegration(
	t *testing.T,
	driver, dsn, dialectName, lockNamespace string,
) {
	t.Helper()
	store := newIntegrationSQLStore(t, driver, dsn, dialectName, lockNamespace)
	db, dialect := store.writeDB, store.dialect
	testBatchedTransactionWrites(t, store)
	testLimitOffset(t, store)

	txn := store.Transaction(t.Context())
	require.NoError(t, store.SetSyncState("backup_probe", "42", txn))
	require.NoError(t, store.SetNetworkState(11, 22, 33, txn))
	require.NoError(t, txn.Commit())
	timestamp, err := store.GetSyncState("backup_probe", nil)
	require.NoError(t, err)
	require.Equal(t, "42", timestamp)
	state, err := store.GetNetworkState(nil)
	require.NoError(t, err)
	require.Equal(t, types.Uint64(11), state.Treasury)
	require.Equal(t, types.Uint64(22), state.Reserves)
	require.Equal(t, uint64(33), state.Slot)

	require.NoError(
		t,
		store.SetNodeSettings(context.Background(), &types.NodeSettings{
			StorageMode: types.StorageModeCore,
			Network:     "integration",
		}),
	)
	settings, err := store.GetNodeSettings(context.Background())
	require.NoError(t, err)
	require.Equal(t, "integration", settings.Network)
	// Simulate a legacy singleton row whose network was left empty.  The
	// MySQL duplicate no-op upsert must still run the conditional backfill even
	// when CLIENT_FOUND_ROWS makes the insert report one affected row.
	_, err = db.Exec(
		dialect.Rebind("UPDATE node_settings SET network = '' WHERE id = 1"),
	)
	require.NoError(t, err)
	require.NoError(
		t,
		store.SetNodeSettings(context.Background(), &types.NodeSettings{
			StorageMode: types.StorageModeCore,
			Network:     "legacy-fixed",
		}),
	)
	settings, err = store.GetNodeSettings(context.Background())
	require.NoError(t, err)
	require.Equal(t, "legacy-fixed", settings.Network)
	lastIndexID := uint64(3)
	checkpoint := &models.BackfillCheckpoint{
		Phase:         "integration",
		LastSlot:      7,
		LastIndexID:   &lastIndexID,
		LastBlockHash: []byte{1, 2, 3},
		TotalSlots:    11,
		StartedAt:     time.UnixMilli(100),
		UpdatedAt:     time.UnixMilli(200),
	}
	require.NoError(t, store.SetBackfillCheckpoint(checkpoint, nil))
	require.NotZero(t, checkpoint.ID)
	loadedCheckpoint, err := store.GetBackfillCheckpoint("integration", nil)
	require.NoError(t, err)
	require.Equal(t, checkpoint.ID, loadedCheckpoint.ID)
	require.Equal(t, checkpoint.LastSlot, loadedCheckpoint.LastSlot)
	require.Equal(t, checkpoint.LastIndexID, loadedCheckpoint.LastIndexID)
	require.Equal(t, checkpoint.LastBlockHash, loadedCheckpoint.LastBlockHash)

	account := &models.Account{
		StakingKey:    []byte{1, 2, 3},
		CredentialTag: 0,
		Pool:          []byte{4, 5, 6},
		AddedSlot:     1,
		CreatedSlot:   1,
		Reward:        types.Uint64(9),
		Active:        true,
	}
	require.NoError(t, store.ImportAccount(account, nil))
	require.NotZero(t, account.ID)
	loaded, err := store.GetAccountByCredential(
		0,
		account.StakingKey,
		false,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, account.ID, loaded.ID)
	// GetAccountsByCredential's derived-table UNION ALL join binds its
	// credential_tag/staking_key parameters untyped: PostgreSQL resolves
	// them to text rather than inferring account's BIGINT/BYTEA column
	// types from the join, which the SQLite benchmark alone can't catch
	// (issue: "operator does not exist: bytea = text").
	batchLoaded, err := store.GetAccountsByCredential(
		[]models.StakeCredentialRef{
			models.NewStakeCredentialRef(0, account.StakingKey),
		},
		false,
		nil,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		batchLoaded,
		models.NewStakeCredentialRef(0, account.StakingKey).MapKey(),
	)
	require.Equal(
		t,
		account.ID,
		batchLoaded[models.NewStakeCredentialRef(0, account.StakingKey).MapKey()].ID,
	)
	// GetDrepLastRegistrationDeposits is the other derived-table join in the
	// shared query set, and a DRep deregistration's refund is validated
	// against what it returns, so a dialect that resolves the grouped
	// subquery or its join to drep differently is a consensus difference.
	// Both rows below carry certificate_id = 0, the shape the Mithril
	// ledger-state import writes: GetDrepLastRegistrationSlot's
	// certificate_id filter would drop them, and the deposit queries
	// deliberately do not copy it.
	activeDrepCredential := make([]byte, 28)
	activeDrepCredential[0] = 0x71
	inactiveDrepCredential := make([]byte, 28)
	inactiveDrepCredential[0] = 0x72
	require.NoError(t, store.ImportDrep(
		&models.Drep{
			Credential: activeDrepCredential,
			AddedSlot:  10,
			Active:     true,
		},
		&models.RegistrationDrep{
			DrepCredential: activeDrepCredential,
			AddedSlot:      10,
			DepositAmount:  types.Uint64(500000000),
		},
		nil,
	))
	require.NoError(t, store.ImportDrep(
		&models.Drep{
			Credential: inactiveDrepCredential,
			AddedSlot:  11,
			Active:     false,
		},
		&models.RegistrationDrep{
			DrepCredential: inactiveDrepCredential,
			AddedSlot:      11,
			DepositAmount:  types.Uint64(200000000),
		},
		nil,
	))
	drepDeposit, err := store.GetDrepLastRegistrationDeposit(
		0,
		activeDrepCredential,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, drepDeposit)
	require.Equal(t, uint64(500000000), *drepDeposit)
	drepDeposits, err := store.GetDrepLastRegistrationDeposits(nil)
	require.NoError(t, err)
	require.Equal(
		t,
		map[string]uint64{
			models.DrepDepositKey(0, activeDrepCredential): 500000000,
		},
		drepDeposits,
	)
	_, err = db.Exec(dialect.Rebind(`
INSERT INTO reward_live_stake (
 pool_key_hash, staking_key, credential_tag, utxo_stake, reward_stake,
 total_stake, registered, pool_delegation_slot, pool_delegation_block_index,
 pool_delegation_cert_index, updated_slot, calculation_version
) VALUES (?, ?, 0, ?, ?, ?, TRUE, 1, 0, 0, 1, ?)`),
		account.Pool, account.StakingKey, "9", "0", "9",
		models.RewardStakeCalculationVersion,
	)
	require.NoError(t, err)
	stakes, delegators, err := store.GetStakeByPools(
		[][]byte{account.Pool},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(9), stakes[string(account.Pool)])
	require.Equal(t, uint64(1), delegators[string(account.Pool)])
	require.NoError(t, store.RebuildRewardLiveStake(2, nil))
	inputs, err := store.GetLiveStakeInputsForPools(
		[][]byte{account.Pool},
		0,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, inputs, 1)
	require.Equal(t, types.Uint64(9), inputs[0].Stake)

	outputs := make([]*models.RewardAccountOutput, 120)
	for index := range outputs {
		outputs[index] = &models.RewardAccountOutput{
			Epoch:       uint64(index),
			StakingKey:  []byte{0x40, byte(index)},
			PoolKeyHash: []byte{0x50, byte(index)},
			RewardType:  "member",
			Amount:      types.Uint64(index + 1),
			Spendable:   true,
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	var saved int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM reward_account_output`,
	).Scan(&saved))
	require.Equal(t, len(outputs), saved)

	// Exercise the shared RETURNING adapter against a reserved table name and
	// a reserved column name.  MySQL must quote both identifiers even when
	// ANSI_QUOTES is disabled, and the duplicate path must return the same ID
	// without a second pooled connection carrying LAST_INSERT_ID state.
	queryer := newDialectQueryer(db, dialectName)
	transactionHash := []byte{0xa0, 0xb0, 0xc0}
	transactionQuery := `INSERT INTO "transaction" (hash) VALUES (?)
ON CONFLICT (hash) DO UPDATE SET hash = excluded.hash
RETURNING id`
	var transactionID int64
	require.NoError(
		t,
		queryer.QueryRowContext(
			context.Background(),
			transactionQuery,
			transactionHash,
		).Scan(&transactionID),
	)
	require.NotZero(t, transactionID)
	firstTransactionID := transactionID
	require.NoError(
		t,
		queryer.QueryRowContext(
			context.Background(),
			transactionQuery,
			transactionHash,
		).Scan(&transactionID),
	)
	require.Equal(t, firstTransactionID, transactionID)
	var redeemerCount int
	_, err = queryer.ExecContext(context.Background(), `
INSERT INTO redeemer (
		data, transaction_id, ex_units_memory, ex_units_cpu, "index", tag
) VALUES (?, ?, ?, ?, ?, ?)`,
		[]byte{0xf0}, transactionID, int64(1), int64(2), int64(0), int64(0),
	)
	require.NoError(t, err)
	require.NoError(t, queryer.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM redeemer WHERE transaction_id = ?`, transactionID,
	).Scan(&redeemerCount))
	require.Equal(t, 1, redeemerCount)

	// Restoring a retained index is dialect DDL of its own, so simulate the
	// state a binary whose manifest still deferred one leaves on disk.
	// idx_utxo_staking_amount is the composite case: it is not a
	// foreign-key child index, so every dialect can drop it, and it includes
	// columns MySQL can only key with an explicit prefix length.
	var retained deferred.Index
	for _, index := range deferred.Retained {
		if index.Name == "idx_utxo_staking_amount" {
			retained = index
		}
	}
	require.NotEmpty(
		t,
		retained.Name,
		"deferred.Retained must still name the composite live-stake index",
	)
	catalog := newDialectQueryer(db, dialect.Name())
	_, err = db.Exec(dialect.DropIndexSQL(retained.Name, retained.Table))
	require.NoError(t, err)
	exists, err := store.deferredIndexExists(t.Context(), catalog, retained)
	require.NoError(t, err)
	require.False(
		t,
		exists,
		"the simulated pre-change cycle must leave %s absent",
		retained.Name,
	)

	// The deferred-index lifecycle is also shared across dialects.  In
	// particular, MySQL requires `DROP INDEX ... ON table` and a non-IF-NOT-
	// EXISTS CREATE form, while sync_state has no synthetic id column.
	require.NoError(t, store.DropDeferredIndexes())
	exists, err = store.deferredIndexExists(t.Context(), catalog, retained)
	require.NoError(t, err)
	require.True(
		t,
		exists,
		"%s must be restored on %s: an index the manifest no longer names "+
			"has no other path back",
		retained.Name,
		dialect.Name(),
	)
	pending, err := store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.True(t, pending)

	// The rebuild restores the retained set too. Drop it again to reach the
	// state a cycle interrupted by an older binary leaves behind.
	_, err = db.Exec(dialect.DropIndexSQL(retained.Name, retained.Table))
	require.NoError(t, err)
	require.NoError(t, store.BuildDeferredIndexes())
	exists, err = store.deferredIndexExists(t.Context(), catalog, retained)
	require.NoError(t, err)
	require.True(
		t,
		exists,
		"%s must be restored by the rebuild on %s",
		retained.Name,
		dialect.Name(),
	)
	pending, err = store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.False(t, pending, "the rebuild clears the marker")

	// A second rebuild of a complete set changes nothing.
	require.NoError(t, store.BuildDeferredIndexes())
	pending, err = store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.False(t, pending)

	// Exercise the many-to-many collateral contract on this dialect.
	collateralProductionFlow(t, store, db)
}

func testBatchedTransactionWrites(t *testing.T, store *Store) {
	t.Helper()
	makeTransaction := func(id byte) lcommon.Transaction {
		input, err := mockledger.NewTransactionInputBuilder().
			WithTxId(bytes.Repeat([]byte{id + 0x10}, 32)).
			WithIndex(0).
			Build()
		require.NoError(t, err)
		output, err := mockledger.NewTransactionOutputBuilder().
			WithAddress("addr_test1qz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3jcu5d8ps7zex2k2xt3uqxgjqnnj83ws8lhrn648jjxtwq2ytjqp").
			WithLovelace(5_000_000).
			Build()
		require.NoError(t, err)
		transaction, err := mockledger.NewTransactionBuilder().
			WithId(bytes.Repeat([]byte{id}, 32)).
			WithInputs(input).
			WithOutputs(output).
			Build()
		require.NoError(t, err)
		return transaction
	}

	for id, historical := range []bool{false, true} {
		transaction := makeTransaction(byte(id + 1))
		txn := store.Transaction(t.Context())
		batch := store.NewBatchAccumulator()
		point := ocommon.Point{
			Slot: uint64(id + 1),
			Hash: transaction.Hash().Bytes(),
		}
		var err error
		if historical {
			err = store.SetTransactionBatchedHistorical(
				transaction, point, uint32(id), nil, false, true, batch, txn, 0,
			)
		} else {
			err = store.SetTransactionBatched(
				transaction, point, uint32(id), nil, false, batch, txn, 0,
			)
		}
		require.NoError(t, err)
		require.NoError(t, store.FlushBatch(batch, txn))
		require.NoError(t, txn.Commit())
	}
}

func TestPostgresDrepAmountPageAdjustmentTyping(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	store := newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema)
	credential := bytes.Repeat([]byte{0xd7}, 28)
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		Credential: credential,
		AddedSlot:  1,
		Active:     true,
	}))
	for _, adjustments := range [][]models.DrepPowerAdjustment{
		nil,
		{{Credential: credential, Amount: 1}},
	} {
		page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
			OrderByAmount:    true,
			PowerAdjustments: adjustments,
			Limit:            1,
		}, nil)
		require.NoError(t, err)
		require.Equal(t, 1, total)
		require.Len(t, page, 1)
	}
}

func TestPostgresConsensusStateCopy(t *testing.T) {
	sourceDSN, sourceSchema := newPostgresIntegrationSchema(t)
	destDSN, destSchema := newPostgresIntegrationSchema(t)
	source := newIntegrationSQLStore(
		t,
		"pgx",
		sourceDSN,
		"postgres",
		sourceSchema,
	)
	dest := newIntegrationSQLStore(t, "pgx", destDSN, "postgres", destSchema)
	testConsensusCopyCarriesCoreModeState(t, source, dest)
}

func TestMySQLConsensusStateCopy(t *testing.T) {
	sourceDSN, sourceName := newMySQLIntegrationDatabase(t)
	destDSN, destName := newMySQLIntegrationDatabase(t)
	source := newIntegrationSQLStore(t, "mysql", sourceDSN, "mysql", sourceName)
	dest := newIntegrationSQLStore(t, "mysql", destDSN, "mysql", destName)
	testConsensusCopyCarriesCoreModeState(t, source, dest)
}

func TestPostgresMintedAssetSummary(t *testing.T) {
	for name, run := range mintedAssetSummaryScenarios() {
		t.Run(name, func(t *testing.T) {
			dsn, schema := newPostgresIntegrationSchema(t)
			store := newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema)
			store.storageMode = types.StorageModeAPI
			run(t, store)
		})
	}
}

func TestMySQLMintedAssetSummary(t *testing.T) {
	for name, run := range mintedAssetSummaryScenarios() {
		t.Run(name, func(t *testing.T) {
			dsn, database := newMySQLIntegrationDatabase(t)
			store := newIntegrationSQLStore(t, "mysql", dsn, "mysql", database)
			store.storageMode = types.StorageModeAPI
			run(t, store)
		})
	}
}

func TestPostgresDRepPowerBatchNeedsTransaction(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	requireDRepPowerBatchNeedsTransaction(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLDRepPowerBatchNeedsTransaction(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	requireDRepPowerBatchNeedsTransaction(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}
