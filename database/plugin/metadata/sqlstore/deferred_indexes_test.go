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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestDropDeferredIndexesContextCancelsWhileWriteLocked(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	store.writeDB.SetMaxOpenConns(1)

	holder, err := store.writeDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = holder.ExecContext(
		t.Context(),
		`INSERT INTO sync_state (sync_key, value) VALUES (?, ?)`,
		"deferred-index-drop-lock",
		"held",
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	forceRelease := time.AfterFunc(
		time.Second,
		func() { _ = holder.Rollback() },
	)
	defer forceRelease.Stop()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = store.DropDeferredIndexesContext(ctx)
	elapsed := time.Since(start)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(
		t,
		elapsed,
		2*time.Second,
		"drop must return on cancellation instead of waiting out busy_timeout",
	)

	forceRelease.Stop()
	require.NoError(t, holder.Rollback())
	pending, err := store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.False(t, pending)
	missing, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Empty(t, missing)
}

// TestMissingDeferredIndexesNamesDroppedEntries covers the full-manifest
// lister the repair paths use to announce a rebuild before it starts.
func TestMissingDeferredIndexesNamesDroppedEntries(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)

	missing, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Empty(t, missing)

	require.NoError(t, store.DropDeferredIndexes())
	missing, err = store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.NotEmpty(t, missing)
}

func TestBuildDeferredIndexesContextWithProgressReportsOnlyMissingIndexes(
	t *testing.T,
) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	var before, after []string
	require.NoError(t, store.BuildDeferredIndexesContextWithProgress(
		t.Context(),
		func(name string) { before = append(before, name) },
		func(name string, _ time.Duration) { after = append(after, name) },
	))
	require.Empty(t, before, "present indexes need no build progress events")
	require.Empty(t, after, "present indexes need no build progress events")

	missing := deferred.Manifest[0]
	_, err := store.writeDB.ExecContext(
		t.Context(),
		store.dialect.DropIndexSQL(missing.Name, missing.Table),
	)
	require.NoError(t, err)

	before = nil
	after = nil
	require.NoError(t, store.BuildDeferredIndexesContextWithProgress(
		t.Context(),
		func(name string) { before = append(before, name) },
		func(name string, _ time.Duration) {
			after = append(after, name)
		},
	))
	require.Equal(t, []string{missing.Name}, before)
	require.Equal(t, []string{missing.Name}, after)
	exists, err := store.deferredIndexExists(
		t.Context(),
		store.readDB,
		missing,
	)
	require.NoError(t, err)
	require.True(t, exists, "the after callback follows the CREATE INDEX")
}

func TestBuildDeferredIndexesContextCommitsEachSQLiteIndex(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.DropDeferredIndexes())
	missingBefore, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(missingBefore), 2)

	ctx, cancel := context.WithCancel(t.Context())
	var firstBuilt string
	err = store.BuildDeferredIndexesContextWithProgress(
		ctx,
		nil,
		func(name string, _ time.Duration) {
			if firstBuilt != "" {
				return
			}
			firstBuilt = name
			cancel()
		},
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, missingBefore[0], firstBuilt)

	pending, err := store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.True(t, pending)
	missingAfter, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.NotContains(
		t,
		missingAfter,
		firstBuilt,
		"the completed index remains committed after cancellation",
	)
	require.NotEmpty(
		t,
		missingAfter,
		"cancellation leaves unfinished indexes to resume",
	)

	require.NoError(t, store.BuildDeferredIndexesContext(t.Context()))
	pending, err = store.HasDeferredIndexesPending()
	require.NoError(t, err)
	require.False(t, pending)
	missing, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Empty(t, missing)
}

// A bulk-load cycle drops the deferred indexes and the rebuild recreates them.
// The rebuild must restore the partial definition the schema migration
// installed, not a full-table index over the mostly-NULL columns.
func TestDeferredRebuildKeepsUtxoIndexesPartial(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.DropDeferredIndexes())

	// The retained live-stake index is not part of the drop manifest, so it
	// must still exist, partial, before any rebuild could repair it.
	var retained string
	require.NoError(t, store.readDB.QueryRow(
		"SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
		"idx_utxo_staking_amount",
	).Scan(&retained))
	require.Contains(t, retained, "WHERE staking_key_id IS NOT NULL")

	require.NoError(t, store.BuildDeferredIndexes())

	for _, name := range []string{
		"idx_utxo_staking_key",
		"idx_utxo_staking_amount",
	} {
		var definition string
		require.NoError(t, store.readDB.QueryRow(
			"SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
			name,
		).Scan(&definition))
		require.Contains(t, definition, "WHERE staking_key_id IS NOT NULL",
			"rebuilt %s must stay partial: %s", name, definition)
	}
}

// MySQL has no partial indexes and needs a full index on each foreign-key
// column, so a deferred index predicate applies only to SQLite and Postgres.
func TestDeferredIndexSQLPartialPredicateByDialect(t *testing.T) {
	t.Parallel()
	index := deferred.Index{
		Name:    "idx_utxo_datum_hash",
		Table:   "utxo",
		Columns: []string{"datum_hash"},
		Where:   "datum_hash IS NOT NULL",
	}
	require.Equal(
		t,
		`CREATE INDEX IF NOT EXISTS "idx_utxo_datum_hash" ON "utxo" ("datum_hash") WHERE datum_hash IS NOT NULL`,
		deferredIndexCreateSQL(SQLiteDialect(), index),
	)
	require.Equal(
		t,
		`CREATE INDEX IF NOT EXISTS "idx_utxo_datum_hash" ON "utxo" ("datum_hash") WHERE datum_hash IS NOT NULL`,
		deferredIndexCreateSQL(PostgresDialect(), index),
	)
	require.Equal(
		t,
		"CREATE INDEX `idx_utxo_datum_hash` ON `utxo` (`datum_hash`)",
		deferredIndexCreateSQL(MySQLDialect(), index),
	)
}

// TestBulkLoadDefersAddressAndScriptIndexes pins that the address- and
// script-hash-keyed API indexes are dropped for a bulk load and rebuilt with
// the critical set, against the real migrated schema.
func TestBulkLoadDefersAddressAndScriptIndexes(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	names := []string{
		"idx_utxo_address_order", "idx_redeemer_script_position",
	}

	require.NoError(t, store.DropDeferredIndexesContext(t.Context()))
	missing, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Subset(t, missing, names)

	require.NoError(t, store.BuildDeferredIndexesContext(t.Context()))
	missing, err = store.MissingDeferredIndexes()
	require.NoError(t, err)
	for _, name := range names {
		require.NotContains(t, missing, name)
	}
}

// The epoch engine sums an epoch's fees by slot range at every epoch boundary
// of an IndexerDB replay, which runs with the manifest dropped. That read must
// still seek an index rather than scan every applied transaction.
func TestEpochFeeSumSeeksResidentIndexWithManifestDropped(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	require.NoError(t, store.DropDeferredIndexes())
	require.NoError(t, store.refreshReadPool(t.Context()))

	mark := len(recorder.snapshot())
	// The recording store registers no dingo_coin_sum, so the call itself
	// fails after the statement has been recorded.
	_, _ = store.SumTransactionFeesInSlotRange(10, 20, nil)
	var statement string
	for _, s := range recorder.snapshot()[mark:] {
		if strings.Contains(s, "FROM applied_transaction") {
			statement = s
		}
	}
	require.NotEmpty(t, statement, "the fee sum issued no applied_transaction read")
	statement = strings.ReplaceAll(statement, "dingo_coin_sum(", "sum(")
	args := make([]any, strings.Count(statement, "?"))
	for i := range args {
		args[i] = int64(15)
	}
	plan := queryPlan(t, store.writeDB, statement, args...)
	require.Contains(t, plan, "idx_applied_transaction_slot", plan)
	require.NotRegexp(t, `SCAN tx\b`, plan)
}

// The epoch engine counts an epoch's blocks per pool by slot range at every
// reward-update boundary of an IndexerDB replay, which runs with the manifest
// dropped. Neither count may scan every pool_opcert_sequence row.
func TestEpochBlockCountSeeksResidentIndexWithManifestDropped(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	require.NoError(t, store.DropDeferredIndexes())
	require.NoError(t, store.refreshReadPool(t.Context()))

	mark := len(recorder.snapshot())
	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x01}, 28))
	_, _, err := store.CountPoolBlocksInSlotRange(
		[]lcommon.PoolKeyHash{pool}, 10, 20, nil,
	)
	require.NoError(t, err)
	var statements []string
	for _, s := range recorder.snapshot()[mark:] {
		if strings.Contains(s, "FROM pool_opcert_sequence") {
			statements = append(statements, s)
		}
	}
	require.Len(t, statements, 2, "expected the total and per-pool counts")
	for _, statement := range statements {
		args := make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = int64(15)
		}
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.NotRegexp(t, `SCAN pool_opcert_sequence\b`, plan, statement)
	}
}

// MySQL rejects an index on a BLOB or TEXT column without a key prefix, and
// the deferred rebuild goes through CreateIndexSQL rather than the schema
// translator, so every such manifest column must be in the prefix map.
func TestMySQLDeferredIndexDDLPrefixesEveryBlobColumn(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	mysql := MySQLDialect()
	for _, idx := range deferred.Manifest {
		rows, err := store.writeDB.QueryContext(
			t.Context(),
			`SELECT name, type FROM pragma_table_info(?)`,
			idx.Table,
		)
		require.NoError(t, err)
		types := make(map[string]string)
		for rows.Next() {
			var name, colType string
			require.NoError(t, rows.Scan(&name, &colType))
			types[name] = strings.ToUpper(colType)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		ddl := mysql.CreateIndexSQL(idx.Name, idx.Table, idx.Columns)
		for _, column := range idx.Columns {
			colType, ok := types[column]
			require.True(t, ok, "%s.%s not in schema", idx.Table, column)
			if colType != "BLOB" && colType != "TEXT" {
				continue
			}
			require.Contains(
				t,
				ddl,
				"`"+column+"`(255)",
				"%s: %s column %s.%s needs a MySQL key prefix",
				idx.Name, colType, idx.Table, column,
			)
		}
	}
}

func TestHashIndexRebuildFailsOnADuplicateHash(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.DropHashIndexesContext(ctx))
	const insert = `INSERT INTO "transaction" (hash) VALUES (x'01')`
	for range 2 {
		_, err := store.writeDB.ExecContext(ctx, insert)
		require.NoError(t, err)
	}

	err := store.BuildHashIndexesContext(ctx)
	require.ErrorContains(t, err, "idx_transaction_hash")
	require.ErrorContains(t, err, "UNIQUE constraint failed")
	require.True(t, store.HashIndexesDeferred(), "the rebuild stays pending")

	_, err = store.writeDB.ExecContext(
		ctx,
		`DELETE FROM "transaction" WHERE id = (SELECT max(id) FROM "transaction")`,
	)
	require.NoError(t, err)
	require.NoError(t, store.BuildHashIndexesContext(ctx))
	require.False(t, store.HashIndexesDeferred())
	_, err = store.writeDB.ExecContext(ctx, insert)
	require.ErrorContains(t, err, "UNIQUE constraint failed")
}

func TestDroppedHashIndexesAreSeenAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	open := func() *Store {
		db, err := OpenDB("sqlite", "file:"+path, "sqlite", false)
		require.NoError(t, err)
		registry, err := migrations.SQLiteRegistry()
		require.NoError(t, err)
		store, err := New(Config{
			WriteDB:         db,
			Dialect:         SQLiteDialect(),
			Migrations:      registry,
			MigrationLocker: migrations.NewProcessLocker(),
		})
		require.NoError(t, err)
		require.NoError(t, store.Start(ctx))
		return store
	}
	first := open()
	require.False(t, first.HashIndexesDeferred())
	require.NoError(t, first.DropHashIndexesContext(ctx))
	require.NoError(t, first.Close())

	second := open()
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	require.True(t, second.HashIndexesDeferred())
}

func TestLiveOutputsFollowCommitAndRollback(t *testing.T) {
	t.Parallel()
	a, b := []byte{0xa}, []byte{0xb}
	live := &liveOutputs{txs: map[txHash]liveTx{
		toTxHash(a): {id: 1, outputs: []liveOutput{{id: 10, index: 0}}},
	}}

	live.addTx(b, 2)
	live.addOutput(b, 2, 3, 11)
	live.spend(a, 0)
	live.rollback(true)
	_, ok := live.txID(b)
	require.False(t, ok, "a rolled back transaction is forgotten")
	id, ok := live.outputID(a, 0)
	require.True(t, ok, "a rolled back spend leaves the output live")
	require.Equal(t, int64(10), id)

	live.addTx(b, 2)
	live.addOutput(b, 2, 3, 11)
	live.spend(a, 0)
	live.commit()
	id, ok = live.outputID(b, 3)
	require.True(t, ok)
	require.Equal(t, int64(11), id)
	_, ok = live.txID(a)
	require.False(t, ok, "a fully spent transaction is evicted")

	live.spend(b, 3)
	live.rollback(false)
	require.False(t, live.loaded(), "an untracked rollback discards the map")
}

func TestCreateUtxoIsFoundWhileHashIndexesAreDropped(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.DropHashIndexesContext(t.Context()))
	txID := bytes.Repeat([]byte{0xc1}, 32)

	// The producer is named only by hash, so the write resolves its
	// identity and reads the live map first.
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: txID, OutputIdx: 2, AddedSlot: 7,
	}))

	utxo, err := store.GetUtxo(txID, 2, nil)
	require.NoError(t, err)
	require.NotNil(t, utxo)
	require.Equal(t, uint64(7), utxo.AddedSlot)
}

func TestFailedHashIndexDropFollowsTheCommittedMarker(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	// The state a MySQL drop leaves when a later DROP INDEX fails: its DDL
	// commits implicitly, so the marker is already durable.
	_, err := store.writeDB.ExecContext(
		t.Context(),
		`INSERT INTO sync_state (sync_key, value) VALUES (?, ?)`,
		deferred.HashSyncStateKey, deferred.SyncStateValue,
	)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.Error(t, store.DropHashIndexesContext(ctx))
	require.True(t, store.HashIndexesDeferred())
}

// failDropAndMarkerRead fails a hash index drop and the marker re-read that
// follows it, as a lost MySQL connection does after a DROP INDEX committed.
func failDropAndMarkerRead(t *testing.T, store *Store) {
	t.Helper()
	lost, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	require.NoError(t, lost.Close())
	readDB := store.readDB
	store.readDB = lost
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Error(t, store.DropHashIndexesContext(ctx))
	store.readDB = readDB
}

func TestFailedDropAndMarkerReadKeepTheHashIndexStateUnknown(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	// The state a MySQL drop leaves when a later DROP INDEX fails: its DDL
	// commits implicitly, so the marker is already durable.
	_, err := store.writeDB.ExecContext(
		t.Context(),
		`INSERT INTO sync_state (sync_key, value) VALUES (?, ?)`,
		deferred.HashSyncStateKey, deferred.SyncStateValue,
	)
	require.NoError(t, err)
	failDropAndMarkerRead(t, store)
	require.True(
		t, store.HashIndexesDeferred(),
		"an unknown state counts as dropped, so a replay that needs the "+
			"indexes rebuilds them",
	)

	// The next replay write re-reads the marker before it chooses a mode.
	txID := bytes.Repeat([]byte{0xc2}, 32)
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: txID, OutputIdx: 0, AddedSlot: 7,
	}))
	require.False(t, store.live.isUnknown())
	require.True(
		t, store.live.enabled(),
		"the durable marker puts the store back in map mode",
	)
}

func TestFailedDropAndMarkerReadWithoutMarkerKeepTheIndexes(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	failDropAndMarkerRead(t, store)
	require.True(t, store.HashIndexesDeferred())

	txID := bytes.Repeat([]byte{0xc3}, 32)
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: txID, OutputIdx: 0, AddedSlot: 7,
	}))
	require.False(t, store.live.isUnknown())
	require.False(
		t, store.HashIndexesDeferred(),
		"no marker means the drop never committed",
	)
}

// A rebuild ahead of a replay that needs the hash indexes settles an unknown
// state too, whatever the failed drop left.
func TestHashIndexRebuildSettlesAnUnknownState(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.DropHashIndexesContext(ctx))
	store.live.disable()
	failDropAndMarkerRead(t, store)
	require.True(t, store.HashIndexesDeferred())

	require.NoError(t, store.BuildHashIndexesContext(ctx))
	require.False(t, store.live.isUnknown())
	require.False(t, store.HashIndexesDeferred())
	missing, err := store.missingDeferredIndexes(
		ctx, store.writeDB, deferred.HashIndexes,
	)
	require.NoError(t, err)
	require.Empty(t, missing)
}

func TestHashIndexDropPrunesUnreferencedBlockIdentities(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newMigratedSQLiteStore(t)
	kept := bytes.Repeat([]byte{0xb6}, 32)
	orphan := bytes.Repeat([]byte{0xb7}, 32)
	exec := func(query string, args ...any) {
		_, err := store.writeDB.ExecContext(ctx, query, args...)
		require.NoError(t, err)
	}
	countRows := func(hash []byte) int {
		var n int
		require.NoError(t, store.writeDB.QueryRowContext(ctx,
			`SELECT count(*) FROM block_identity WHERE hash = ?`, hash,
		).Scan(&n))
		return n
	}
	exec(`INSERT INTO block_identity (hash) VALUES (?), (?)`, kept, orphan)
	for slot, block := range map[int][]byte{5: kept, 9: orphan} {
		exec(`INSERT INTO "transaction" (hash) VALUES (?)`, block[:1])
		exec(`INSERT INTO applied_transaction (tx_id, slot, block_index, block_id)
			VALUES ((SELECT id FROM "transaction" WHERE hash = ?), ?, 0,
				(SELECT id FROM block_identity WHERE hash = ?))`,
			block[:1], slot, block)
	}
	// A rollback with the hash indexes resident keeps the identity row of
	// the block it undoes.
	require.NoError(t, store.DeleteTransactionsAfterSlot(5, nil))
	require.Equal(t, 1, countRows(orphan))

	require.NoError(t, store.DropHashIndexesContext(ctx))
	require.NoError(t, store.withWriteTransaction(
		nil,
		func(db queryer, ctx context.Context) error {
			_, err := store.resolveBlockIdentityRows(
				ctx, db, [][]byte{orphan}, nil,
			)
			return err
		},
	))

	require.NoError(t, store.BuildHashIndexesContext(ctx))
	var referenced int
	require.NoError(t, store.writeDB.QueryRowContext(ctx, `
		SELECT count(*) FROM applied_transaction AS a
		JOIN block_identity AS b ON b.id = a.block_id
		WHERE b.hash = ?`, kept).Scan(&referenced))
	require.Equal(t, 1, referenced, "a block identity in use is kept")
}
