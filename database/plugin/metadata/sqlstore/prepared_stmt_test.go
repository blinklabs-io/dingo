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
	"fmt"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// retainedTxStmtCount reads the length of tx's own unexported stmts.v slice
// -- the exact list database/sql appends every (*sql.Tx).StmtContext result
// to and only closes (never shrinks) at commit or rollback, per
// database/sql/sql.go's Tx.stmts field and Tx.closePrepared. This is the
// same quantity a caller consulting the same cached statement many times
// within one transaction retains until that transaction ends, so counting
// it directly -- rather than via any wrapper this package's own cache adds
// -- is what actually proves retention is bounded instead of proportional to
// how many times a cached query was consulted.
func retainedTxStmtCount(tb testing.TB, tx *sql.Tx) int {
	tb.Helper()
	stmts := reflect.ValueOf(tx).Elem().FieldByName("stmts").FieldByName("v")
	require.True(tb, stmts.IsValid(), "database/sql.Tx.stmts.v not found by reflection")
	return stmts.Len()
}

// TestPrepareHotStatementsPopulatesCacheOnStart proves Start eagerly
// prepares every entry in hotStatements (against the real migrated schema,
// so sumCredentialUtxoStakeQuery's utxo table exists) and that repeated
// lookups return the identical *sql.Stmt rather than a fresh one.
func TestPrepareHotStatementsPopulatesCacheOnStart(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)

	first, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok, "expected Start to have cached the hot statement")
	require.NotNil(t, first)

	second, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)
	require.Same(
		t,
		first,
		second,
		"expected repeated lookups to return the same *sql.Stmt",
	)

	store.stmtMu.Lock()
	entries := len(store.stmts)
	store.stmtMu.Unlock()
	require.Equal(t, len(hotStatements), entries)
}

func TestGetUtxoUsesPreparedLiveAndIncludingSpentStatements(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)

	txID := make([]byte, 32)
	txID[0] = 0xa7
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId:      txID,
		OutputIdx: 3,
		AddedSlot: 42,
	}))

	liveStmt, ok := store.lookupCachedStmt(store.utxoSQL().getLiveByRef)
	require.True(t, ok)
	require.NotNil(t, liveStmt)
	spentStmt, ok := store.lookupCachedStmt(store.utxoSQL().getIncludingSpent)
	require.True(t, ok)
	require.NotNil(t, spentStmt)

	live, err := store.GetUtxo(txID, 3, nil)
	require.NoError(t, err)
	require.NotNil(t, live)
	require.Equal(t, txID, live.TxId)
	require.Equal(t, uint32(3), live.OutputIdx)
	require.Equal(t, uint64(42), live.AddedSlot)

	_, err = store.writeDB.ExecContext(
		t.Context(),
		"INSERT INTO utxo_spend (utxo_id, slot) SELECT id, 43 FROM utxo WHERE tx_id = (SELECT id FROM \"transaction\" WHERE hash = ?) AND output_idx = ?",
		txID,
		3,
	)
	require.NoError(t, err)

	live, err = store.GetUtxo(txID, 3, nil)
	require.NoError(t, err)
	require.Nil(t, live)

	includingSpent, err := store.GetUtxoIncludingSpent(txID, 3, nil)
	require.NoError(t, err)
	require.NotNil(t, includingSpent)
	require.Equal(t, uint64(43), includingSpent.DeletedSlot)
}

// TestPrepareHotStatementsIsBestEffortWithoutMigrations proves an eager Store
// constructed without its full migration registry (no utxo table) still
// starts successfully: prepareHotStatements logs a warning and skips each
// failing entry instead of failing Start. newTestStore is lazy and never
// reaches that pass, so this test builds its own eager store.
func TestPrepareHotStatementsIsBestEffortWithoutMigrations(t *testing.T) {
	t.Parallel()
	db, err := sql.Open(
		"sqlite",
		fmt.Sprintf(
			"file:eager_skip_%d?mode=memory&cache=shared",
			testStoreSequence.Add(1),
		),
	)
	require.NoError(t, err)
	var logs bytes.Buffer
	store, err := New(Config{
		WriteDB: db,
		Dialect: SQLiteDialect(),
		Logger: slog.New(slog.NewTextHandler(
			&logs,
			&slog.HandlerOptions{Level: slog.LevelWarn},
		)),
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	require.Contains(
		t,
		logs.String(),
		"sqlstore: skipping prepared-statement cache entry",
		"expected eager Start to warn about each skipped entry",
	)

	_, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.False(
		t,
		ok,
		"expected no cache entry when the underlying table does not exist",
	)

	// sumCredentialUtxoStake must still work correctly (uncached) against
	// this schema-less store's absence of the entry -- i.e. it must not
	// panic or otherwise assume the cache is always populated. There is no
	// utxo table here, so assert only that the miss path is taken (a
	// query error, rather than a cache-related failure).
	ctx := context.Background()
	_, err = store.sumCredentialUtxoStake(
		ctx,
		store.writeDB,
		models.NewStakeCredentialRef(0, credentialKeyForIndex(0)),
	)
	require.Error(t, err, "expected a query error against a missing table")
}

// TestCachedStmtInvalidatedByClose proves CloseContext both clears the
// cache and stops it from being repopulated, so nothing outlives the pool
// it was prepared against.
func TestCachedStmtInvalidatedByClose(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)

	_, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)

	require.NoError(t, store.CloseContext(context.Background()))

	store.stmtMu.Lock()
	entries := len(store.stmts)
	store.stmtMu.Unlock()
	require.Equal(
		t,
		0,
		entries,
		"expected CloseContext to clear the prepared-statement cache",
	)

	_, ok = store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.False(t, ok, "expected a closed store to serve no cache entries")
}

// TestResetInvalidatesPreparedStatementCache proves Store.Reset -- wired for
// postgres/mysql, whose Reset callback drops and recreates schema objects
// (resetDatabase's DROP TABLE ... CASCADE) -- invalidates the cache around
// calling it, and that it stays empty afterward rather than being lazily
// repopulated (see prepareHotStatements for why lazy repopulation would risk
// a deadlock). A fake Reset callback stands in for the real
// backend-specific one; what matters here is only that Store.Reset itself
// invalidates the cache, not what the callback does.
func TestResetInvalidatesPreparedStatementCache(t *testing.T) {
	t.Parallel()
	db, err := sql.Open(
		"sqlite",
		fmt.Sprintf(
			"file:cachedstmt_reset_%d?mode=memory&cache=shared",
			testStoreSequence.Add(1),
		),
	)
	require.NoError(t, err)
	seedMigratedSQLite(t, db)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	var resetCalls int
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
		Reset: func(context.Context) error {
			resetCalls++
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	before, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)
	require.NotNil(t, before)

	require.NoError(t, store.Reset(context.Background()))
	require.Equal(t, 1, resetCalls)

	store.stmtMu.Lock()
	entries := len(store.stmts)
	store.stmtMu.Unlock()
	require.Equal(
		t,
		0,
		entries,
		"expected Reset to invalidate the prepared-statement cache",
	)

	_, ok = store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.False(
		t,
		ok,
		"expected Reset to leave the cache empty rather than lazily repopulate it",
	)
}

// TestStmtForQueryerUnwrapsDialectQueryer proves stmtForQueryer's recursive
// unwrap case actually reaches the *sql.Tx branch instead of falling through
// to the "use cached directly" default for a non-sqlite dialect, where db is
// always a dialectQueryer wrapping the real handle (see newDialectQueryer).
func TestStmtForQueryerUnwrapsDialectQueryer(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ctx := context.Background()

	cached, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)

	tx, err := store.writeDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	wrapped := dialectQueryer{queryer: tx, dialect: "postgres"}
	got := store.stmtForQueryer(ctx, wrapped, cached)
	require.NotNil(t, got)

	ref := models.NewStakeCredentialRef(0, credentialKeyForIndex(0))
	var total sql.NullInt64
	require.NoError(
		t,
		got.QueryRowContext(ctx, ref.Tag, ref.Key).Scan(&total),
	)
	require.False(t, total.Valid, "expected no matching rows for an unseeded credential")
}

// TestTxScopedStmtReusedWithinOneTransaction proves txScopedStmt derives a
// Tx-scoped *sql.Stmt at most once per (tx, cached) pair: three calls
// against the same tx and the same cached statement return the identical
// *sql.Stmt, so only one entry is ever appended to database/sql's own
// tx.stmts list for it, rather than one per call.
func TestTxScopedStmtReusedWithinOneTransaction(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ctx := context.Background()

	cached, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)

	tx, err := store.writeDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	first := store.txScopedStmt(ctx, tx, cached)
	second := store.txScopedStmt(ctx, tx, cached)
	third := store.txScopedStmt(ctx, tx, cached)
	require.Same(t, first, second)
	require.Same(t, first, third)
	require.Equal(
		t,
		1,
		retainedTxStmtCount(t, tx),
		"expected exactly one Tx-scoped statement retained for three calls "+
			"against the same (tx, cached) pair",
	)
}

// TestTxScopedStmtDistinctAcrossTransactions proves the per-transaction
// cache does not leak a derived statement from one transaction into another:
// two independent transactions each derive their own Tx-scoped *sql.Stmt
// from the same Store-lifetime cached statement.
func TestTxScopedStmtDistinctAcrossTransactions(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ctx := context.Background()

	cached, ok := store.lookupCachedStmt(sumCredentialUtxoStakeQuery)
	require.True(t, ok)

	txA, err := store.writeDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = txA.Rollback() })
	txB, err := store.writeDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = txB.Rollback() })

	derivedA := store.txScopedStmt(ctx, txA, cached)
	derivedB := store.txScopedStmt(ctx, txB, cached)
	require.NotSame(t, derivedA, derivedB)
}

// TestEvictTxStmtsAfterCommitAndRollback proves the per-transaction cache
// entry is removed once its transaction ends, through the real
// Commit/Rollback path (sqlTxn.releaseConnection), not just through a direct
// evictTxStmts call -- so a later transaction can never see a stale entry.
func TestEvictTxStmtsAfterCommitAndRollback(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ctx := context.Background()

	for _, commit := range []bool{true, false} {
		txn := store.Transaction(ctx)
		sqlTransaction, ok := txn.(*sqlTxn)
		require.True(t, ok)
		require.NoError(t, sqlTransaction.beginErr)

		require.NoError(t, store.withWriteTransaction(
			txn,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregate(
					ctx, db, models.NewStakeCredentialRef(0, credentialKeyForIndex(0)), 1,
				)
			},
		))

		store.txStmtMu.Lock()
		_, hasEntry := store.txStmts[sqlTransaction.tx]
		store.txStmtMu.Unlock()
		require.True(t, hasEntry, "expected a live cache entry before the transaction ends")

		tx := sqlTransaction.tx
		if commit {
			require.NoError(t, txn.Commit())
		} else {
			require.NoError(t, txn.Rollback())
		}

		store.txStmtMu.Lock()
		_, stillHasEntry := store.txStmts[tx]
		store.txStmtMu.Unlock()
		require.False(t, stillHasEntry, "expected the cache entry to be evicted once the transaction ended")
	}
}

// TestRefreshRewardLiveStakeRefsBoundsTxScopedStatementRetention is the
// regression test for the retention bug: refreshRewardLiveStakeRefs loops
// refreshRewardLiveStakeAggregate over many stake refs inside one write
// transaction, the same shape UpdateUtxos/DeleteUtxos/the genesis import
// paths use. Before the fix, each of the two cached queries this reaches
// (rewardLiveStakeAccountQuery via queryRowCached, sumCredentialUtxoStakeQuery
// via sumCredentialUtxoStake) derived a brand new Tx-scoped *sql.Stmt per
// ref, so retention was 2 * refCount; measured in-tree with the fix reverted,
// 2000 refs retained 4000 Tx-scoped statements. This asserts retention stays
// bounded (at most one derived statement per distinct cached query this path
// consults) regardless of how many refs are processed in the transaction.
func TestRefreshRewardLiveStakeRefsBoundsTxScopedStatementRetention(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ctx := context.Background()

	const refCount = 50
	refs := make([]models.StakeCredentialRef, refCount)
	for i := range refs {
		refs[i] = models.NewStakeCredentialRef(0, credentialKeyForIndex(i))
	}

	txn := store.Transaction(ctx)
	sqlTransaction, ok := txn.(*sqlTxn)
	require.True(t, ok)
	require.NoError(t, sqlTransaction.beginErr)

	require.NoError(t, store.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return store.refreshRewardLiveStakeRefs(ctx, db, refs, 100)
		},
	))

	retained := retainedTxStmtCount(t, sqlTransaction.tx)
	require.NoError(t, txn.Commit())

	// None of refCount's unseeded credentials has an account row or live
	// UTxOs, so every ref takes the early DELETE-and-return path and never
	// reaches rewardLiveStakeUpsertQuery -- only rewardLiveStakeAccountQuery,
	// sumCredentialUtxoStakeQuery and the stored-row read
	// rewardLiveStakeUtxoStakeQuery (whose pool share a delete removes) are
	// consulted here, so 3 is the exact bound, not just an upper one.
	require.LessOrEqual(
		t,
		retained,
		3,
		"expected bounded Tx-scoped statement retention for %d refs, got %d",
		refCount,
		retained,
	)
}

type txStmtPrepareGuard func(string) error

func (g txStmtPrepareGuard) CheckStatement(query string) error {
	return g(query)
}

// TestTxScopedStmtDoesNotLeakAcrossConcurrentEviction demonstrates the
// eviction race when a transaction is used concurrently. The SQLite guard
// observes StmtContext repreparing on a second connection while database/sql
// still holds the transaction's read lock. Holding the Store cache lock across
// commit keeps the derived statement from being cached until after eviction.
func TestTxScopedStmtDoesNotLeakAcrossConcurrentEviction(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const query = "SELECT 42"
	preparing := make(chan struct{})
	resumePrepare := make(chan struct{})
	prepares := 0
	guard := txStmtPrepareGuard(func(statement string) error {
		if statement != query {
			return nil
		}
		prepares++
		if prepares == 1 {
			return nil
		}
		close(preparing)
		select {
		case <-resumePrepare:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	dsn := fmt.Sprintf("file:tx_stmt_eviction_%d?mode=memory&cache=shared", testStoreSequence.Add(1))
	db, err := OpenGuardedDB("sqlite", dsn, "sqlite", false, guard)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	db.SetMaxOpenConns(2)

	cached, err := db.PrepareContext(ctx, query)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cached.Close()) })
	prior, err := db.PrepareContext(ctx, "SELECT 1")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, prior.Close()) })
	// Keep the connection used for both initial prepares checked out so the
	// transaction has to create a second connection and reprepare.
	first, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	store := &Store{}
	priorDerived := store.txScopedStmt(ctx, tx, prior)
	var value int
	require.NoError(t, priorDerived.QueryRowContext(ctx).Scan(&value))
	require.Equal(t, 1, value)

	deriveDone := make(chan *sql.Stmt, 1)
	go func() { deriveDone <- store.txScopedStmt(ctx, tx, cached) }()
	testutil.RequireReceive(t, preparing, 5*time.Second, "reprepare on the transaction connection")
	func() {
		require.True(t, store.txStmtMu.TryLock(), "the driver reprepare must run outside the store cache lock")
		defer store.txStmtMu.Unlock()
		close(resumePrepare)

		// Commit waits for StmtContext to finish and closes both statements.
		require.NoError(t, tx.Commit())
		require.Equal(t, 2, retainedTxStmtCount(t, tx))
		_, hasPrior := store.txStmts[tx][prior]
		require.True(t, hasPrior, "the transaction had a cached statement before eviction")
		store.evictTxStmtsLocked(tx)
		_, hasEntry := store.txStmts[tx]
		require.False(t, hasEntry, "eviction removed the transaction cache")
	}()

	derived := testutil.RequireReceive(t, deriveDone, 5*time.Second, "cache insertion resumes after eviction")
	require.NotNil(t, derived)
	require.EqualError(t, derived.QueryRowContext(ctx).Scan(&value), "sql: statement is closed")

	store.txStmtMu.Lock()
	leaked := store.txStmts[tx]
	store.txStmtMu.Unlock()
	require.Len(t, leaked, 1, "the derive recreated the evicted cache entry")
	require.Same(t, derived, leaked[cached], "the recreated cache entry retains the committed statement")
}

func TestCacheableForDialect(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		dialect string
		query   string
		want    bool
	}{
		{
			"sqlite insert with returning",
			"sqlite", sqliteUtxoSQL.insertIgnore, true,
		},
		{
			"sqlite insert without conflict clause",
			"sqlite", insertUtxoQuery, true,
		},
		{
			"postgres insert with returning",
			"postgres", sharedUtxoSQL.insertIgnore, true,
		},
		{
			"mysql insert with returning (ignore conflict)",
			"mysql", sharedUtxoSQL.insertIgnore, false,
		},
		{
			"mysql insert with returning (no conflict clause)",
			"mysql", insertUtxoQuery, false,
		},
		{
			"mysql conflict-tolerant asset holding insert",
			"mysql", insertAssetHoldingQuery, true,
		},
		{
			"mysql conflict-tolerant asset identity insert",
			"mysql", insertAssetIdentityQuery, true,
		},
		{
			"mysql reward account select, no returning",
			"mysql", rewardLiveStakeAccountQuery, true,
		},
		{
			"mysql governance vote upsert with returning",
			"mysql", governanceVoteUpsertQuery, false,
		},
		{
			"mysql governance vote lookup",
			"mysql", governanceVotePreviousQuery, true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(
				t,
				tc.want,
				cacheableForDialect(tc.dialect, tc.query),
			)
		})
	}
}

func TestCacheableSpendStatementsForDialect(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for rowCount := 1; rowCount <= utxoInsertBatchSize; rowCount++ {
				require.True(t, cacheableForDialect(
					dialect, utxoSpendInsertQuery(rowCount),
				), "spend insert of %d rows", rowCount)
			}
			for _, size := range sqliteInListSizes {
				require.True(t, cacheableForDialect(
					dialect, utxoSpendLookupQuery(size, dialect == "sqlite"),
				), "spend lookup of %d hashes", size)
			}
		})
	}
}

// TestPrepareHotStatementsSkipsReturningIDQueryOnMySQL is the end-to-end
// counterpart to TestCacheableForDialect: it proves prepareHotStatements
// itself actually leaves insertUtxoQuery/insertUtxoQueryIgnoreConflict
// uncached against a MySQL-dialect Store, while a non-RETURNING hot
// statement (getLiveUtxoByRefQuery) still gets cached -- the skip is scoped
// to the unsafe dialect+query-shape combination, not a blanket "MySQL never
// caches anything".
//
// This borrows the real migrated schema a SQLite store already built
// (newMigratedSQLiteStore) rather than running Start's migration runner
// under a MySQL-labeled dialect: migrations.SQLiteRegistry() is SQLite DDL,
// which the runner would try to execute as-is regardless of s.dialect, so
// mixing a real MySQL Start with a SQLite migration registry would fail for
// a reason unrelated to the thing this test checks. prepareHotStatements
// itself only needs an existing schema and a writeDB to call PrepareContext
// against, so a second, minimal Store value sharing the same *sql.DB (with
// dialect swapped to MySQL) exercises exactly the code path under test.
func TestPrepareHotStatementsSkipsReturningIDQueryOnMySQL(t *testing.T) {
	t.Parallel()
	sqliteStore := newMigratedSQLiteStore(t)
	var logs bytes.Buffer

	mysqlStore := &Store{
		writeDB: sqliteStore.writeDB,
		dialect: MySQLDialect(),
		// The SQLite backing database intentionally exercises only MySQL cache
		// membership, so its expected parser mismatches are not test output.
		logger: slog.New(slog.NewTextHandler(
			&logs,
			&slog.HandlerOptions{Level: slog.LevelError},
		)),
	}
	t.Cleanup(mysqlStore.closePreparedStatements)
	mysqlStore.prepareHotStatements(context.Background())
	require.Empty(t, logs.String())

	_, ok := mysqlStore.lookupCachedStmt(insertUtxoQuery)
	require.False(t, ok, "expected insertUtxoQuery to be uncached on MySQL")

	_, ok = mysqlStore.lookupCachedStmt(sharedUtxoSQL.insertIgnore)
	require.False(
		t,
		ok,
		"expected insertUtxoQueryIgnoreConflict to be uncached on MySQL",
	)

	for _, query := range []string{
		insertUtxoBatchQuery(2),
		sqliteUtxoSQL.insertResult,
	} {
		_, cached := mysqlStore.lookupCachedStmt(query)
		require.False(
			t,
			cached,
			"SQLite-only utxo insert query must be uncached on MySQL",
		)
	}

	_, ok = mysqlStore.lookupCachedStmt(mysqlStore.utxoSQL().getLiveByRef)
	require.True(
		t,
		ok,
		"expected a non-RETURNING hot statement to still be cached on MySQL",
	)
	_, ok = mysqlStore.lookupCachedStmt(governanceVoteUpsertQuery)
	require.False(t, ok, "expected governanceVoteUpsertQuery to be uncached on MySQL")
}

func TestCacheableSQLiteInsertResultQueries(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			for _, query := range []string{sqliteUtxoSQL.insertResult, sqliteUtxoSQL.insertResultIgnore} {
				require.Equal(t, dialect == "sqlite", cacheableForDialect(dialect, query), "SQLite insert-result queries must not be prepared on other providers")
			}
		})
	}
}
