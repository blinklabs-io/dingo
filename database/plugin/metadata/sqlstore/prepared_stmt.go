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
	"context"
	"database/sql"
	"strings"
	"time"

	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
)

// hotStatements is the fixed, exhaustive list of query texts Start prepares
// eagerly (see prepareHotStatements) and installs in the cache before the
// store is marked ready. Add a query here only after confirming, the way
// sumCredentialUtxoStakeQuery's doc comment does, that it is worth the
// caching mechanism's overhead and that it is safe to prepare once and
// reuse under this Store's single write connection.
var (
	// hotStatements is the list of the SQLite store, the dialect whose
	// statements the tests exercise; sharedHotStatements is the list of
	// PostgreSQL and MySQL. Both are fixed at package initialisation.
	hotStatements = withLiveStatements(
		hotStatementsFor(sqliteUtxoSQL), hotStatementsFor(sqliteLiveUtxoSQL),
	)
	sharedHotStatements = withLiveStatements(
		hotStatementsFor(sharedUtxoSQL), hotStatementsFor(sharedLiveUtxoSQL),
	)
)

// withLiveStatements is base followed by the statements of live that name
// rows by id.
func withLiveStatements(base, live []string) []string {
	known := make(map[string]struct{}, len(base))
	for _, query := range base {
		known[query] = struct{}{}
	}
	for _, query := range live {
		if _, ok := known[query]; !ok {
			base = append(base, query)
		}
	}
	return base
}

// hotList returns the hot statements of the store's dialect.
func (s *Store) hotList() []string {
	if s.indexerProfile != "" {
		return nil
	}
	if s.dialect.Name() == "sqlite" {
		return hotStatements
	}
	return sharedHotStatements
}

func hotStatementsFor(u *utxoSQL) []string {
	queries := []string{
		sumCredentialUtxoStakeQuery,
		rewardLiveStakeAccountQuery,
		rewardLiveStakeUpsertQuery,
		rewardLiveStakeUpsertKeepPoolQuery,
		rewardLiveStakeUtxoStakeQuery,
		poolLiveStakeAddQuery,
		insertUtxoQuery,
		u.insertIgnore,
		u.repairConflicted,
		u.hydrate,
		u.clearStaleSpend,
		u.amountByOutput,
		u.idByOutput,
		u.idByRef,
		insertAssetHoldingQuery,
		insertAssetIdentityQuery,
		assetIdentityLookupQuery(assetIdentityLookupSize, false),
		u.getLiveByRef,
		u.getIncludingSpent,
		transactionIdentityInsertSQL,
		transactionIdentityInsertReturningSQL,
		transactionIdentityIDSQL,
		blockIdentityIDSQL,
		blockIdentityInsertSQL,
		transactionIdentityAppendSQL,
		transactionIdentityAppendReturningSQL,
		blockIdentityAppendSQL,
		blockIdentityAppendReturningSQL,
		appliedTransactionInsertSQL,
		appliedTransactionUpdateSQL,
		committeeHotAuthorizationDeleteIDQuery,
		u.getSpendState,
		poolOpCertSequenceInsertSQL,
		poolOpCertSequenceBySlotSQL,
		poolUpdateLatestOpCertSequenceSQL,
		transactionCertificateInsertSQL,
		hasSpecializedCertificatesSQL,
		deletePoolRegistrationOwnersSQL,
		deletePoolRegistrationRelaysSQL,
		deleteMIRRewardsSQL,
		deleteAddressTransactionSQL,
		governanceVotePreviousQuery,
		governanceVoteUpsertQuery,
		governanceVoteHistoryInsertQuery,
		governanceVoteCastExistsQuery,
		poolByKeyHashQuery,
		u.spendScriptHash,
		deleteRedeemerScriptsSQL,
		upsertUtxoReferenceScriptQuery,
		updateCertificateSpecializedIDSQL,
		getAccountDrepDelegationSQL,
		getAccountCertificateStateSQL,
		upsertAccountSQL,
		insertAccountWithdrawalWitnessSQL,
		getActiveAccountRewardSQL,
		getAccountRewardStateSQL,
		withdrawalRewardDeltaExistsSQL,
		updateAccountRewardSQL,
		insertWithdrawalRewardDeltaSQL,
		sqlitequery.GetAccountByCredentialQuery,
		sqlitequery.GetActiveAccountByCredentialQuery,
		sqlitequery.GetSyncStateQuery,
		sqlitequery.SetTipQuery,
		sqlitequery.SetBlockNonceQuery,
	}
	queries = append(queries, upsertAccountChangedSQLs[:]...)
	for _, size := range sqliteInListSizes {
		queries = append(queries, u.spendLookupQuery(size))
	}
	for _, table := range transactionWitnessTables {
		queries = append(queries, TransactionWitnessCleanupSQL(table))
	}
	for _, table := range certificateTables {
		queries = append(queries, certificateTableCleanupSQL(table))
	}
	for _, size := range cachedAddressInputQuerySizes {
		queries = append(queries, u.addressInputsQuery(size))
		for _, table := range []string{
			utxoCollateralEdgeTable,
			utxoReferenceEdgeTable,
		} {
			queries = append(queries, u.edgeInsertQuery(table, size))
		}
	}
	for n := 1; n <= utxoInsertBatchSize; n++ {
		queries = append(queries, u.spendInsert(n))
	}
	if !u.sqlite {
		return queries
	}
	queries = append(
		queries, u.insertResult, u.insertResultIgnore, utxoSequenceSQL,
	)
	for rowCount := 2; rowCount <= utxoInsertBatchSize; rowCount++ {
		queries = append(queries, insertUtxoBatchQuery(rowCount))
	}
	return queries
}

// hotStatementSet is hotStatements as a set, for borrowStmt's membership test.
var hotStatementSet = func() map[string]struct{} {
	set := make(map[string]struct{}, len(hotStatements))
	for _, query := range hotStatements {
		set[query] = struct{}{}
	}
	return set
}()

// cacheableForDialect reports whether query is safe to serve from the
// hot-statement cache when running against dialect. A RETURNING-id query on
// MySQL is unsafe: dialectQueryer.
// QueryRowContext (dialect_queryer.go) special-cases exactly that shape and
// never calls QueryRowContext with the translated text at all, instead
// issuing its own ExecContext + LastInsertId (or RowsAffected, for an
// ON CONFLICT DO NOTHING that matched nothing) sequence -- a cached
// *sql.Stmt would sit unused by that path regardless of whether one exists,
// so prepareHotStatements skips creating it. PostgreSQL supports RETURNING
// natively (dialectQueryer.QueryRowContext takes its ordinary path there,
// like SQLite). Multi-row mutation and insert-result shapes are SQLite-only
// and are excluded from other dialects.
func cacheableForDialect(dialect, query string) bool {
	if dialect != "sqlite" && (isSQLiteBatchQuery(query) ||
		query == transactionIdentityInsertSQL ||
		query == sqliteUtxoSQL.insertResult ||
		query == sqliteUtxoSQL.insertResultIgnore) {
		return false
	}
	return dialect != "mysql" || !hasReturningID(query)
}

func isSQLiteBatchQuery(query string) bool {
	return strings.HasPrefix(query, "-- name: InsertUtxoBatch ")
}

// prepareHotStatements prepares every entry in hotStatements once against
// s.writeDB and installs the result in the cache, so a later borrowCachedStmt
// for one of these queries is a plain map read rather than a fresh
// PrepareContext call. This exists because modernc.org/sqlite (the SQLite
// driver dingo now uses directly, see the "switch from glebarez/go-sqlite to
// modernc.org/sqlite directly" commit) only takes its cached-statement fast
// path when a caller holds and reuses the same *sql.Stmt: a standalone
// harness in that commit measured one-shot QueryRowContext calls at parity
// with the old driver (~6.1-6.3us/op) and a prepare-once/reuse-many pattern
// at ~2.4x faster (~2.5-3.2us/op). Every sqlc-generated query in this package
// uses the one-shot pattern, so none of them were capturing that win until
// this cache existed.
//
// This has to run here -- synchronously inside Start, before s.ready is set
// -- rather than lazily the first time a caller needs one of these
// statements. writeDB has SetMaxOpenConns(1) in production
// (database/plugin/metadata/sqlite/shared_sqlstore.go), so once any write
// transaction is open it holds the pool's only connection for its own
// lifetime; a lazy PrepareContext issued against s.writeDB while that
// transaction is still open would need a *second* connection from a pool
// that can only ever open one, and would block forever waiting for the very
// transaction it is trying to serve to release a connection it never held in
// the first place -- a self-deadlock. (An earlier version of this cache did
// exactly that and hung every test in database/plugin/metadata/sqlite,
// which wires a real SetMaxOpenConns(1) pool; database/plugin/metadata/
// sqlstore's own tests missed it because none of their harnesses cap
// connections, so the lazy PrepareContext simply opened a second one.)
// Start runs before any caller can obtain a transaction --
// transaction/dbFromTxn refuse until s.ready is true -- so it is the one
// point in the Store's lifecycle guaranteed to have no transaction open yet,
// making it the only safe place to populate this cache from scratch.
//
// A later Reset or RestoreFrom (see closePreparedStatements) empties the
// cache again without repreparing it: both are only ever exercised by
// database/lifecycle/restore.go immediately followed by closing the store
// for good (the real restore flow constructs a brand new *Store, with its
// own fresh Start, for actual subsequent use), so there is no live caller
// left to reprepare for. sumCredentialUtxoStake's uncached fallback path
// covers the remaining case -- a test or future caller that invokes Reset
// without discarding the Store -- correctly, just without the cache's
// benefit, rather than trying to reprepare on the spot and risking the same
// deadlock this function exists to avoid.
//
// A failed PrepareContext here (for example a Store constructed without
// its full migration registry, as several sqlstore unit tests do to
// exercise unrelated mechanics against a bare connection with no utxo
// table) is logged and otherwise ignored rather than failing Start: every
// hot query already has a correct, uncached fallback path for exactly this
// "not cached" case, so a missing cache entry costs performance, never
// correctness. A real production Store always runs the full migration
// registry before this point, so this only degrades a deliberately
// schema-less test harness, never a real deployment.
func (s *Store) prepareHotStatements(ctx context.Context) {
	if s.lazyHotStatements {
		return
	}
	fresh := s.buildHotStatements(ctx)
	freshRead := s.buildReadStatements(ctx)
	s.stmtMu.Lock()
	s.stmts = fresh
	s.readStmts = freshRead
	s.stmtMu.Unlock()
}

// buildHotStatements prepares every cacheable hotStatements entry against
// s.writeDB and returns them without installing anything; see
// prepareHotStatements for the caching rules.
func (s *Store) buildHotStatements(ctx context.Context) map[string]*sql.Stmt {
	return s.prepareStatements(ctx, s.writeDB, false)
}

// buildReadStatements prepares the hot SELECT statements against the
// read-only pool and returns them without installing anything. It returns
// nil when the store has no separate read pool. A statement prepared on the
// write pool cannot run on a read-pool handle, and a one-shot call on the
// pool re-parses and re-plans its SQL every time.
func (s *Store) buildReadStatements(ctx context.Context) map[string]*sql.Stmt {
	if s.readDB == nil || s.readDB == s.writeDB {
		return nil
	}
	return s.prepareStatements(ctx, s.readDB, true)
}

func (s *Store) prepareStatements(
	ctx context.Context,
	db *sql.DB,
	selectOnly bool,
) map[string]*sql.Stmt {
	prepared := make(map[string]*sql.Stmt, len(s.hotList()))
	// instrumentedQueryer, not newDialectQueryer directly: PrepareContext is
	// not counted by countingQueryer (see metrics.go), so this only gains
	// dialect translation here, same as before -- routed through the shared
	// helper purely for consistency with every other call site.
	dialectDB := s.instrumentedQueryer(db)
	for _, query := range s.hotList() {
		if selectOnly {
			if op, _ := classifySQLStatement(query); op != "select" {
				continue
			}
		}
		if !cacheableForDialect(s.dialect.Name(), query) {
			// See insertUtxoQuery's doc comment (transaction_write.go): a
			// RETURNING-id query is never safe to cache on MySQL, because
			// dialectQueryer.QueryRowContext's MySQL emulation for it bypasses
			// QueryRowContext (and so any cached *sql.Stmt) entirely. Leave it
			// out of the cache for that dialect+shape combination rather than
			// prepare a statement nothing will ever look up: queryRowCached's
			// existing "not found" fallback already calls db.QueryRowContext
			// directly, which dialectQueryer handles correctly on its own.
			continue
		}
		// Cached for reuse: stmt is stored in s.stmts below and lives until
		// it is retired, by closePreparedStatements on Reset, RestoreFrom
		// and CloseContext or by reprepareHotStatements after a planner
		// statistics change (see retireStatementsLocked). It is not a
		// one-shot resource, so closing it here
		// would defeat the caching this function exists to provide.
		stmt, err := dialectDB.PrepareContext(ctx, query) //nolint:sqlclosecheck
		if err != nil {
			s.logger.Warn(
				"sqlstore: skipping prepared-statement cache entry",
				"dialect", s.dialect.Name(),
				"error", err,
			)
			continue
		}
		prepared[query] = stmt
	}
	return prepared
}

// Config.LazyHotStatements replaces the eager pass with borrowStmt's
// on-demand preparation, which keeps the same cache and the same retirement
// rules. The deadlock argument above is met differently: a lazy prepare runs
// against the caller's connection. Pool statements enter the shared cache;
// transaction statements stay in that transaction's cache. Neither needs a
// second connection while a transaction holds the first.
// A failed pool prepare is remembered, so the query takes the uncached path,
// which reports the SQL error to the caller, and the statement is not
// re-prepared on every call. Lazy preparation is for deliberately incomplete
// test schemas, so it does not duplicate that caller-visible error in logs.
// Reset, RestoreFrom and Close forget the failures and stop further lazy
// preparation, matching the eager cache, which they empty without refilling.

// borrowStmt is borrowCachedStmt that, for a store with lazy hot statements,
// first prepares query on demand on the caller's connection.
func (s *Store) borrowStmt(
	ctx context.Context,
	db queryer,
	query string,
) (*sql.Stmt, func(), bool) {
	// A handle on the read pool takes statements prepared against that pool
	// only: database/sql cannot derive a write-pool statement into a read
	// transaction.
	var (
		stmt    *sql.Stmt
		release func()
		ok      bool
	)
	if s.usesReadPool(db) {
		stmt, release, ok = s.borrowReadStmt(query)
	} else {
		stmt, release, ok = s.borrowCachedStmt(query)
	}
	if ok {
		return stmt, release, true
	}
	if tx, ok := unwrapQueryer(db).(*sql.Tx); ok && s.lazyHotStatements {
		stmt, ok := s.lazyTransactionStmt(ctx, tx, query)
		return stmt, func() {}, ok
	}
	if !s.lazyHotStatements || !s.prepareLazily(ctx, db, query) {
		return nil, func() {}, false
	}
	return s.borrowCachedStmt(query)
}

// usesReadPool reports whether db runs on the read-only pool of a store that
// has one: the pool itself, or a transaction begun on it.
func (s *Store) usesReadPool(db queryer) bool {
	if s.readDB == s.writeDB {
		return false
	}
	switch v := unwrapQueryer(db).(type) {
	case *sql.DB:
		return v == s.readDB
	case *sql.Tx:
		s.txStmtMu.Lock()
		defer s.txStmtMu.Unlock()
		_, ok := s.readTxs[v]
		return ok
	default:
		return false
	}
}

// markReadTx records that tx runs on the read pool, until evictTxStmts.
func (s *Store) markReadTx(tx *sql.Tx) {
	if tx == nil {
		return
	}
	s.txStmtMu.Lock()
	defer s.txStmtMu.Unlock()
	if s.readTxs == nil {
		s.readTxs = make(map[*sql.Tx]struct{})
	}
	s.readTxs[tx] = struct{}{}
}

// A transaction already owns its connection, so preparing on it avoids the
// pool self-deadlock. These statements belong only to that transaction;
// database/sql closes them and releaseConnection evicts their references.
func (s *Store) lazyTransactionStmt(
	ctx context.Context,
	tx *sql.Tx,
	query string,
) (*sql.Stmt, bool) {
	if _, hot := hotStatementSet[query]; !hot ||
		!cacheableForDialect(s.dialect.Name(), query) {
		return nil, false
	}
	return s.transactionStmt(ctx, tx, query)
}

// transactionStmt returns tx's prepared statement for query, preparing it on
// tx the first time. Preparing on the transaction needs no second connection,
// so it is safe on the single-connection write pool. The statement lives until
// tx finishes.
func (s *Store) transactionStmt(
	ctx context.Context,
	tx *sql.Tx,
	query string,
) (*sql.Stmt, bool) {
	s.stmtMu.Lock()
	invalid := s.stmtsInvalidated
	s.stmtMu.Unlock()
	if invalid || s.closed.Load() {
		return nil, false
	}
	s.txStmtMu.Lock()
	defer s.txStmtMu.Unlock()
	if stmt := s.lazyTxStmts[tx][query]; stmt != nil {
		return stmt, true
	}
	stmt, err := newDialectQueryer(tx, s.dialect.Name()).
		PrepareContext(ctx, query) //nolint:sqlclosecheck
	if err != nil {
		return nil, false
	}
	if s.lazyTxStmts == nil {
		s.lazyTxStmts = make(map[*sql.Tx]map[string]*sql.Stmt)
	}
	if s.lazyTxStmts[tx] == nil {
		s.lazyTxStmts[tx] = make(map[string]*sql.Stmt)
	}
	s.lazyTxStmts[tx][query] = stmt
	if s.txStmts == nil {
		s.txStmts = make(map[*sql.Tx]map[*sql.Stmt]*sql.Stmt)
	}
	if s.txStmts[tx] == nil {
		s.txStmts[tx] = make(map[*sql.Stmt]*sql.Stmt)
	}
	s.txStmts[tx][stmt] = stmt
	return stmt, true
}

// execBatch runs a row-batch INSERT. Inside a write transaction the statement
// is prepared once per distinct text on that transaction and reused by every
// later flush in it; each shape has a bounded set of texts, one per row
// count, and the cache dies with the transaction. Outside a transaction, or
// with a nil Store, it is a plain ExecContext, because preparing on the pool
// while a transaction holds its only connection would deadlock.
func (s *Store) execBatch(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) error {
	_, err := runTransactionStmt(
		ctx, s, db, query,
		func(stmt *sql.Stmt) (sql.Result, error) {
			return stmt.ExecContext(ctx, args...)
		},
		func() (sql.Result, error) {
			return db.ExecContext(ctx, query, args...)
		},
	)
	return err
}

// queryBatch is execBatch for a query that returns rows: a statement a write
// transaction runs many times, over lists padded to a bounded set of sizes,
// is parsed once per text in the transaction.
func (s *Store) queryBatch(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) (*sql.Rows, error) {
	return runTransactionStmt(
		ctx, s, db, query,
		func(stmt *sql.Stmt) (*sql.Rows, error) {
			return stmt.QueryContext(ctx, args...)
		},
		func() (*sql.Rows, error) {
			return db.QueryContext(ctx, query, args...)
		},
	)
}

// runTransactionStmt runs query through run on db's transaction's own
// prepared statement, after db's read barrier, and through plain otherwise:
// outside a transaction, with a nil Store, when the statement cannot be
// prepared, or when database/sql closed it with a cancelled transaction.
func runTransactionStmt[T any](
	ctx context.Context,
	s *Store,
	db queryer,
	query string,
	run func(*sql.Stmt) (T, error),
	plain func() (T, error),
) (T, error) {
	if s != nil {
		if tx, ok := unwrapQueryer(db).(*sql.Tx); ok {
			if err := overlayReadBarrier(ctx, db, query); err != nil {
				var zero T
				return zero, err
			}
			// The statement is tx's own; database/sql closes it with tx.
			if stmt, ok := s.transactionStmt(ctx, tx, query); ok { //nolint:sqlclosecheck
				op, name := classifySQLStatement(query)
				if s.sqlOperations != nil {
					s.sqlOperations.WithLabelValues(op).Inc()
				}
				start := time.Now()
				result, err := inStatementRegion(
					ctx, query, func() (T, error) { return run(stmt) },
				)
				if s.sqlQueryDuration != nil {
					s.sqlQueryDuration.WithLabelValues(op, name).
						Observe(time.Since(start).Seconds())
				}
				if !isClosedStmtErr(err) {
					return result, err
				}
			}
		}
	}
	return plain()
}

// prepareLazily prepares and caches query if it is a cacheable hot statement
// and db resolves to the write pool. It reports whether the cache may now
// hold the statement. Preparation runs outside stmtMu so a prepare waiting on
// a pool connection never blocks other borrowers; two goroutines racing on
// the same query both prepare and the loser closes its copy.
func (s *Store) prepareLazily(
	ctx context.Context,
	db queryer,
	query string,
) bool {
	if _, hot := hotStatementSet[query]; !hot ||
		!cacheableForDialect(s.dialect.Name(), query) ||
		unwrapQueryer(db) != queryer(s.writeDB) {
		return false
	}
	s.stmtMu.Lock()
	_, failed := s.stmtFailed[query]
	invalid := s.stmtsInvalidated
	s.stmtMu.Unlock()
	if failed || invalid || s.closed.Load() {
		return false
	}
	stmt, err := s.instrumentedQueryer(s.writeDB).
		PrepareContext(ctx, query) //nolint:sqlclosecheck
	s.stmtMu.Lock()
	if err != nil {
		if ctx.Err() == nil {
			if s.stmtFailed == nil {
				s.stmtFailed = make(map[string]struct{})
			}
			s.stmtFailed[query] = struct{}{}
		}
		s.stmtMu.Unlock()
		return false
	}
	if s.stmtsInvalidated || s.closed.Load() {
		s.stmtMu.Unlock()
		_ = stmt.Close() //nolint:sqlclosecheck // discarded, never installed
		return false
	}
	if _, exists := s.stmts[query]; exists {
		s.stmtMu.Unlock()
		_ = stmt.Close()
		return true
	}
	if s.stmts == nil {
		s.stmts = make(map[string]*sql.Stmt)
	}
	s.stmts[query] = stmt
	s.stmtMu.Unlock()
	return true
}

// unwrapQueryer strips the wrappers stmtForQueryer also sees through.
func unwrapQueryer(db queryer) queryer {
	for {
		switch v := db.(type) {
		case dialectQueryer:
			db = v.queryer
		case countingQueryer:
			db = v.queryer
		case barrierQueryer:
			db = v.queryer
		default:
			return db
		}
	}
}

// borrowCachedStmt returns the statement prepareHotStatements installed for
// query, if any, to a caller about to execute it. It never prepares one
// itself -- see prepareHotStatements for why a lazy Prepare against
// s.writeDB here would risk deadlocking against a caller's own open write
// transaction. A caller must handle the !ok case with a plain, uncached call
// against its own queryer (which needs no extra connection and so can never
// deadlock this way) rather than treat a miss as an error: after
// Reset/RestoreFrom invalidate the cache, absence is an expected, correct
// state, not a bug.
//
// The caller must call release once the call on the statement has
// returned. A statement retired while borrowed (by reprepareHotStatements or
// closePreparedStatements) stays open until its last borrow is released:
// lookup and execution are not atomic, and database/sql fails a call on a
// closed *sql.Stmt with "statement is closed" rather than waiting. Rows or a
// Row returned by the call keep the statement's driver resources alive on
// their own, so release need not wait for them.
func (s *Store) borrowCachedStmt(
	query string,
) (stmt *sql.Stmt, release func(), ok bool) {
	return s.borrowFrom(false, query)
}

// borrowReadStmt is borrowCachedStmt for the read-pool cache.
func (s *Store) borrowReadStmt(
	query string,
) (stmt *sql.Stmt, release func(), ok bool) {
	return s.borrowFrom(true, query)
}

func (s *Store) borrowFrom(
	read bool,
	query string,
) (stmt *sql.Stmt, release func(), ok bool) {
	s.stmtMu.Lock()
	defer s.stmtMu.Unlock()
	if read {
		stmt, ok = s.readStmts[query]
	} else {
		stmt, ok = s.stmts[query]
	}
	if !ok {
		return nil, func() {}, false
	}
	if s.stmtBorrows == nil {
		s.stmtBorrows = make(map[*sql.Stmt]int)
	}
	s.stmtBorrows[stmt]++
	if read {
		if s.readStmtHits == nil {
			s.readStmtHits = make(map[string]uint64)
		}
		s.readStmtHits[query]++
	} else {
		if s.stmtHits == nil {
			s.stmtHits = make(map[string]uint64)
		}
		s.stmtHits[query]++
	}
	return stmt, func() { s.releaseCachedStmt(stmt) }, true
}

func (s *Store) releaseCachedStmt(stmt *sql.Stmt) {
	s.stmtMu.Lock()
	s.stmtBorrows[stmt]--
	if s.stmtBorrows[stmt] > 0 {
		s.stmtMu.Unlock()
		return
	}
	delete(s.stmtBorrows, stmt)
	_, retired := s.stmtRetired[stmt]
	delete(s.stmtRetired, stmt)
	s.stmtMu.Unlock()
	if retired {
		_ = stmt.Close()
	}
}

// retireStatementsLocked closes every statement in stmts that no caller
// borrows and marks the rest for releaseCachedStmt to close. The caller holds
// stmtMu and must already have removed stmts from the cache; the returned
// statements are closed after stmtMu is released.
func (s *Store) retireStatementsLocked(
	stmts map[string]*sql.Stmt,
) []*sql.Stmt {
	idle := make([]*sql.Stmt, 0, len(stmts))
	for _, stmt := range stmts {
		if s.stmtBorrows[stmt] == 0 {
			idle = append(idle, stmt)
			continue
		}
		if s.stmtRetired == nil {
			s.stmtRetired = make(map[*sql.Stmt]struct{})
		}
		s.stmtRetired[stmt] = struct{}{}
	}
	return idle
}

// closePreparedStatements discards every cached statement, closing each one
// now or, if a caller has borrowed it, when that caller releases it. Safe to
// call more than once: a nil map closes nothing.
func (s *Store) closePreparedStatements() {
	s.stmtMu.Lock()
	idle := s.retireStatementsLocked(s.stmts)
	idle = append(idle, s.retireStatementsLocked(s.readStmts)...)
	s.stmts = nil
	s.readStmts = nil
	s.stmtFailed = nil
	s.stmtsInvalidated = true
	s.stmtMu.Unlock()
	// The identity table may be replaced along with the statements.
	s.assetIDs.reset()
	for _, stmt := range idle {
		_ = stmt.Close()
	}
}

// stmtForQueryer returns the statement to actually call for db, reusing
// cached's already-compiled statement instead of recompiling one from
// scratch wherever database/sql allows it.
//
//   - *sql.Tx: txScopedStmt hands back a transaction-scoped *sql.Stmt,
//     deriving it with (*sql.Tx).StmtContext on first use and reusing the
//     same derived *sql.Stmt for every later call against the same (tx,
//     cached) pair -- see txScopedStmt for why a fresh StmtContext call per
//     row is itself a retention bug, not just a missed optimization. Per
//     database/sql's own documentation, StmtContext reuses cached's
//     underlying driver statement when tx is running on the same connection
//     cached was prepared against, and transparently re-prepares on tx's
//     connection otherwise -- either way the result is correct, but only the
//     first case captures modernc.org/sqlite's cached-statement fast path.
//     writeDB has SetMaxOpenConns(1) (database/plugin/metadata/sqlite/
//     shared_sqlstore.go), so in dingo's real access pattern there is
//     exactly one live write connection and every write transaction runs on
//     it, making the reuse path the only path actually taken -- confirmed by
//     TestSumCredentialUtxoStakeReusesCachedStatementAcrossTransactions,
//     which asserts pointer identity of the cached *sql.Stmt across
//     independent transactions rather than trusting this comment.
//   - dialectQueryer: unwrap to the handle it wraps and recurse. Dialect
//     translation already happened once, at prepare time
//     (prepareHotStatements uses the same newDialectQueryer(...).
//     PrepareContext used here), so calling through the unwrapped handle is
//     correct and avoids re-translating text that is already
//     dialect-correct.
//   - countingQueryer: unwrap and recurse for the same reason as
//     dialectQueryer. This case is not optional: every db a real caller
//     passes in is wrapped in countingQueryer whenever Config.PromRegistry
//     is set (Store.instrumentedQueryer applies it around every queryer,
//     including the *sql.Tx a write transaction hands out), so without this
//     case the *sql.Tx below it would never match on a real, metrics-
//     enabled Store -- every hot-statement call inside a write transaction
//     would silently fall through to the default branch and call cached
//     directly against the pool it was originally prepared on, instead of
//     the transaction-scoped statement (*sql.Tx).StmtContext returns. With
//     writeDB's SetMaxOpenConns(1), that pool has no connection to hand out
//     while the transaction holds its only one, so a real call would block
//     forever -- exactly the deadlock prepareHotStatements' own comment
//     warns eager (not lazy) preparation exists to avoid, reintroduced here
//     by a different path.
//   - anything else (a bare *sql.DB, or any future queryer implementation):
//     cached was prepared directly against s.writeDB, so it is already the
//     right handle to call with no further translation needed.
func (s *Store) stmtForQueryer(
	ctx context.Context,
	db queryer,
	cached *sql.Stmt,
) *sql.Stmt {
	switch v := db.(type) {
	case *sql.Tx:
		return s.txScopedStmt(ctx, v, cached)
	case dialectQueryer:
		return s.stmtForQueryer(ctx, v.queryer, cached)
	case countingQueryer:
		return s.stmtForQueryer(ctx, v.queryer, cached)
	case barrierQueryer:
		return s.stmtForQueryer(ctx, v.queryer, cached)
	default:
		return cached
	}
}

// txScopedStmt returns the *sql.Stmt tx should use for cached, deriving it
// with (*sql.Tx).StmtContext only on the first call for this (tx, cached)
// pair within the transaction's lifetime and returning the same derived
// *sql.Stmt on every later call.
//
// Without this, a caller that consults the same cached statement many times
// inside one transaction -- refreshRewardLiveStakeRefs loops
// refreshRewardLiveStakeAggregate over every stake ref inside one
// withWriteTransaction, and DeleteUtxos/importUtxos/the genesis paths pass
// whole ref slices the same way -- derives a brand new Tx-scoped *sql.Stmt
// on every row. database/sql appends every such *sql.Stmt to the *sql.Tx's
// own internal list and only releases it at commit or rollback (see
// database/sql's Tx.stmts), so retention was linear in rows times cached
// statements consulted per row: measured in-tree, 2000 refs in one write
// transaction retained 4000 Tx-scoped statements with the reward-live-stake
// cache entries active, and 0 with hotStatements emptied. Deriving once per
// transaction keeps the parse-cost saving prepareHotStatements exists for
// without that retention, because it is the same object being reused --
// exactly the cached, Store-lifetime statement's own reuse story, one layer
// down.
//
// The cache lives in s.txStmts, keyed by tx itself, rather than on a
// wrapper type threaded through the queryer chain (dialectQueryer, the
// only other layer in that chain) deliberately: dbFromTxn and
// withWriteTransaction hand every caller the *sql.Tx itself (unwrapped, or
// wrapped only in dialectQueryer), and at least one caller --
// requireAccountBaselineTransaction -- type-asserts through dialectQueryer
// looking for exactly a *sql.Tx to confirm it is running inside a write
// transaction. Substituting a different concrete type there would silently
// break that check. Keying by the *sql.Tx pointer instead leaves every
// existing type assertion on db's dynamic type untouched.
//
// store.go's sqlTxn.releaseConnection, called from both Commit and
// Rollback, evicts tx's entry from s.txStmts (via evictTxStmts) once tx
// itself is finished, so this cache never outlives the transaction it was
// built for and never grows across transactions: a later transaction gets a
// new *sql.Tx from the driver and therefore a fresh, empty entry here.
//
// This requires tx to be used by exactly one goroutine at a time, start to
// finish: derivation above runs with s.txStmtMu released (StmtContext can
// block on I/O), so a concurrent Commit/Rollback on the SAME *sqlTxn could
// run releaseConnection/evictTxStmts in that window and have this call's own
// insert below recreate the now-evicted entry afterward, retaining a *sql.Stmt
// tied to an already-finished transaction for the Store's lifetime
// (TestTxScopedStmtDoesNotLeakAcrossConcurrentEviction reproduces this by
// deriving a statement while another goroutine commits and evicts its
// transaction). Dingo's real write path never creates that window:
// withWriteTransaction and database.Txn.Do both run the caller's callback to completion,
// synchronously, in the same goroutine that then calls Commit/Rollback, and
// the one place in the ledger that fans a single logical read out across
// goroutines against a shared *database.Txn -- queryShelleyUtxoWhole's
// resolve pool (ledger/queries_utxowhole.go) -- deliberately gives each
// worker its own transaction instead of sharing the caller's, exactly to
// avoid this. A caller-supplied txn threaded through several sequential
// domain calls (the common "if txn == nil { txn = ... }" shape used
// throughout database/*.go) stays on one goroutine the same way.
func (s *Store) txScopedStmt(
	ctx context.Context,
	tx *sql.Tx,
	cached *sql.Stmt,
) *sql.Stmt {
	s.txStmtMu.Lock()
	if derived, ok := s.txStmts[tx][cached]; ok {
		s.txStmtMu.Unlock()
		return derived
	}
	s.txStmtMu.Unlock()

	// StmtContext itself can block on I/O (re-preparing on tx's connection
	// when it differs from cached's), so it runs outside the lock. A
	// concurrent caller deriving the same (tx, cached) pair at the same time
	// would each derive their own *sql.Stmt here; the second store below
	// discards the loser rather than leaking it, so the map never disagrees
	// with which one is "the" cached derivative even under that race.
	derived := tx.StmtContext(ctx, cached)

	s.txStmtMu.Lock()
	defer s.txStmtMu.Unlock()
	if existing, ok := s.txStmts[tx][cached]; ok {
		return existing
	}
	if s.txStmts == nil {
		s.txStmts = make(map[*sql.Tx]map[*sql.Stmt]*sql.Stmt)
	}
	if s.txStmts[tx] == nil {
		s.txStmts[tx] = make(map[*sql.Stmt]*sql.Stmt)
	}
	s.txStmts[tx][cached] = derived
	return derived
}

// evictTxStmts discards tx's entry in the per-transaction Tx-scoped
// statement cache, if any. Safe to call with a nil tx (a *sqlTxn that never
// obtained a real *sql.Tx, see store.go's transaction/beginWriteTx error
// paths) and safe to call more than once: both are plain map operations
// that no-op when there is nothing to remove. It does not close any
// statement itself -- database/sql already closes every *sql.Stmt it
// derived from tx once tx commits or rolls back, which by construction has
// already happened by the time a caller (sqlTxn.releaseConnection) invokes
// this.
func (s *Store) evictTxStmts(tx *sql.Tx) {
	s.txStmtMu.Lock()
	s.evictTxStmtsLocked(tx)
	s.txStmtMu.Unlock()
}

// evictTxStmtsLocked requires txStmtMu to be held.
func (s *Store) evictTxStmtsLocked(tx *sql.Tx) {
	delete(s.txStmts, tx)
	delete(s.lazyTxStmts, tx)
	delete(s.readTxs, tx)
}

// isClosedStmtErr reports database/sql's "statement is closed" error, which
// is unexported. A transaction-scoped statement memoized by txScopedStmt is
// closed by database/sql itself when the transaction's context is cancelled,
// before Commit or Rollback evicts it, so a later call through the memoized
// statement fails with this error instead of the transaction's own
// (context.Canceled or sql.ErrTxDone). queryRowCached, execCached and
// queryRowsCached retry uncached in that case so callers see the same error
// an uncached call gives.
func isClosedStmtErr(err error) bool {
	return err != nil && err.Error() == "sql: statement is closed"
}

// queryRowCached and execCached are the shared cache-or-fallback dance
// sumCredentialUtxoStake originally inlined by hand: use the hot-statement
// cache when query has an entry, and fall back to a plain one-shot call
// against db (which needs no extra connection, see prepareHotStatements) when
// it does not. Every hotStatements entry should route through one of these
// two rather than repeating the branch, so the deadlock and
// Reset/RestoreFrom-invalidation reasoning documented above stays in one
// place as the cache gains more entries.
func (s *Store) queryRowCached(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) *sql.Row {
	// A failed barrier is recorded on the overlay and fails the batch at
	// FlushBatch; a *sql.Row cannot carry it.
	_ = overlayReadBarrier(ctx, db, query)
	if cached, release, ok := s.borrowStmt(ctx, db, query); ok {
		// Counted and timed here, not by countingQueryer: stmtForQueryer
		// resolves straight to a *sql.Stmt, bypassing db (and any
		// countingQueryer wrapping it) entirely -- see metrics.go's doc
		// comment on countingQueryer's PrepareContext for why that makes
		// this the right place to count and time a cache hit.
		op, name := classifySQLStatement(query)
		if s.sqlOperations != nil {
			s.sqlOperations.WithLabelValues(op).Inc()
		}
		// stmtForQueryer returns either the shared, Store-lifetime cached
		// statement itself (must not be closed here, see
		// prepareHotStatements) or a *sql.Tx-scoped statement from
		// (*sql.Tx).StmtContext, which database/sql documents as being
		// closed automatically when the transaction commits or rolls
		// back. Either way this call site owns no resource of its own to
		// close, and closing eagerly would be wrong besides: the *sql.Row
		// returned below defers running Scan against it until the caller
		// invokes Scan.
		stmt := s.stmtForQueryer(ctx, db, cached) //nolint:sqlclosecheck
		start := time.Now()
		row := queryRowInStatementRegion(ctx, query, stmt, args...)
		release()
		if s.sqlQueryDuration != nil {
			s.sqlQueryDuration.WithLabelValues(op, name).
				Observe(time.Since(start).Seconds())
		}
		if !isClosedStmtErr(row.Err()) {
			return row
		}
	}
	return db.QueryRowContext(ctx, query, args...)
}

func (s *Store) execCached(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) (sql.Result, error) {
	if err := overlayReadBarrier(ctx, db, query); err != nil {
		return nil, err
	}
	if cached, release, ok := s.borrowStmt(ctx, db, query); ok {
		op, name := classifySQLStatement(query)
		if s.sqlOperations != nil {
			s.sqlOperations.WithLabelValues(op).Inc()
		}
		// Same reasoning as queryRowCached above: the statement here is
		// either the shared cache entry (never closed by a call site) or
		// a Tx-scoped derivative that database/sql closes on its own when
		// the transaction ends, so there is nothing for this function to
		// close.
		stmt := s.stmtForQueryer(ctx, db, cached) //nolint:sqlclosecheck
		start := time.Now()
		result, err := inStatementRegion(
			ctx,
			query,
			func() (sql.Result, error) {
				return stmt.ExecContext(ctx, args...)
			},
		)
		release()
		if s.sqlQueryDuration != nil {
			s.sqlQueryDuration.WithLabelValues(op, name).
				Observe(time.Since(start).Seconds())
		}
		if !isClosedStmtErr(err) {
			return result, err
		}
	}
	return db.ExecContext(ctx, query, args...)
}

// cachedDBTX hands sqlc-generated queries the hot-statement cache: a query
// whose text is in hotStatements runs on its cached statement, any other text
// takes the plain dialect-aware queryer. db must be the dialect-translated
// queryer (newDialectQueryer's result), so a cache miss still gets dialect
// translation and stmtForQueryer can unwrap it to find a *sql.Tx.
type cachedDBTX struct {
	sqlitequery.DBTX
	s  *Store
	db queryer
}

func (c cachedDBTX) ExecContext(
	ctx context.Context,
	query string,
	args ...any,
) (sql.Result, error) {
	return c.s.execCached(ctx, c.db, query, args...)
}

func (c cachedDBTX) QueryRowContext(
	ctx context.Context,
	query string,
	args ...any,
) *sql.Row {
	return c.s.queryRowCached(ctx, c.db, query, args...)
}

// operationalQueriesCached is operationalQueries that runs hot statements on
// the prepared-statement cache of the pool db belongs to.
func (s *Store) operationalQueriesCached(db queryer) *sqlitequery.Queries {
	translated := newDialectQueryer(db, s.dialect.Name())
	return sqlitequery.New(cachedDBTX{DBTX: translated, s: s, db: translated})
}

func (s *Store) queryRowsCached(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) (*sql.Rows, error) {
	if err := overlayReadBarrier(ctx, db, query); err != nil {
		return nil, err
	}
	if cached, release, ok := s.borrowStmt(ctx, db, query); ok {
		op, name := classifySQLStatement(query)
		if s.sqlOperations != nil {
			s.sqlOperations.WithLabelValues(op).Inc()
		}
		stmt := s.stmtForQueryer(ctx, db, cached) //nolint:sqlclosecheck
		start := time.Now()
		rows, err := inStatementRegion(ctx, query, func() (*sql.Rows, error) {
			return stmt.QueryContext(ctx, args...)
		})
		release()
		if s.sqlQueryDuration != nil {
			s.sqlQueryDuration.WithLabelValues(op, name).
				Observe(time.Since(start).Seconds())
		}
		if !isClosedStmtErr(err) {
			return rows, err
		}
	}
	return db.QueryContext(ctx, query, args...)
}
