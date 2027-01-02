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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/indexprogress"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/sqlitebulk"
)

var (
	_ metadata.DeferredIndexManager         = (*Store)(nil)
	_ metadata.ContextDeferredIndexDropper  = (*Store)(nil)
	_ metadata.MissingDeferredIndexLister   = (*Store)(nil)
	_ metadata.ContextDeferredIndexBuilder  = (*Store)(nil)
	_ metadata.DeferredIndexProgressBuilder = (*Store)(nil)
	_ metadata.RetainedIndexEnsurer         = (*Store)(nil)
	_ metadata.HashIndexDeferrer            = (*Store)(nil)
)

// fullManifest is every index a full rebuild restores. The hash indexes come
// first so that a duplicate hash fails the rebuild before it spends time on
// the rest.
func fullManifest() []deferred.Index {
	return slices.Concat(deferred.HashIndexes, deferred.Manifest)
}

// DropHashIndexesContext implements metadata.HashIndexDeferrer.
func (s *Store) DropHashIndexesContext(ctx context.Context) error {
	if err := s.dropDeferredIndexes(
		ctx, deferred.HashSyncStateKey, deferred.HashIndexes,
		s.pruneUnreferencedBlockIdentities,
	); err != nil {
		// MySQL commits each DROP INDEX, so a failed later drop can leave
		// the marker and the earlier drops durable: follow the marker.
		if loadErr := s.loadHashIndexState(
			context.WithoutCancel(ctx), s.instrumentedQueryer(s.readDB),
		); loadErr != nil {
			// The drops may have committed with the marker, so the state is
			// unknown until the next write transaction re-reads it.
			s.live.markUnknown()
			return errors.Join(err, loadErr)
		}
		return err
	}
	s.live.enable()
	return nil
}

// BuildHashIndexesContext implements metadata.HashIndexDeferrer.
func (s *Store) BuildHashIndexesContext(ctx context.Context) error {
	return s.buildDeferredIndexes(
		ctx, deferred.HashIndexes,
		[]string{deferred.HashSyncStateKey},
	)
}

// HashIndexesDeferred implements metadata.HashIndexDeferrer. A state a
// failed drop left unknown counts as dropped: the rebuild it triggers settles
// the state and creates only the indexes that are missing.
func (s *Store) HashIndexesDeferred() bool {
	return s.live.mayBeEnabled()
}

// HasAppliedTransactionsAfterSlot implements metadata.HashIndexDeferrer.
func (s *Store) HasAppliedTransactionsAfterSlot(
	ctx context.Context,
	slot uint64,
) (bool, error) {
	if err := s.ensureReady(); err != nil {
		return false, err
	}
	value, err := checkedInt64(slot)
	if err != nil {
		return false, err
	}
	var found int
	err = s.instrumentedQueryer(s.readDB).QueryRowContext(
		ctx,
		s.dialect.Rebind(
			"SELECT 1 FROM applied_transaction WHERE slot > ? LIMIT 1",
		),
		value,
	).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read applied transactions: %w", err)
	}
	return true, nil
}

// settleHashIndexState re-reads the marker when a failed drop left the state
// unknown, so a replay never runs in the wrong mode. Every write transaction
// calls it before fn sees the database; db must belong to that transaction.
func (s *Store) settleHashIndexState(ctx context.Context, db queryer) error {
	if !s.live.isUnknown() {
		return nil
	}
	if err := s.loadHashIndexState(ctx, db); err != nil {
		return err
	}
	s.live.settle()
	return nil
}

// loadHashIndexState restores the map mode of a store whose hash indexes a
// previous process dropped.
func (s *Store) loadHashIndexState(ctx context.Context, db queryer) error {
	var value string
	err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind("SELECT value FROM sync_state WHERE sync_key = ?"),
		deferred.HashSyncStateKey,
	).Scan(&value)
	// A migration registry without sync_state cannot have recorded a marker.
	if errors.Is(err, sql.ErrNoRows) || (err != nil && missingTable(err)) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read hash index marker: %w", err)
	}
	s.live.enable()
	return nil
}

// withDeferredIndexWriteContext runs fn in one write transaction, with every
// deferred.Retained index guaranteed resident before fn sees the database.
//
// Every entry point in this file returns with the store able to serve writes,
// and SetTransaction's per-row idempotency deletes are full scans of a growing
// table without those indexes. An older binary's manifest may have dropped one
// that this manifest keeps out; the versioned migration that created it is
// recorded complete, so restoring it here is its only way back. Enforcing that
// once, on the path every drop and rebuild takes, is what keeps a rebuild path
// from being added without it.
func (s *Store) withDeferredIndexWriteContext(
	ctx context.Context,
	fn func(db queryer, ctx context.Context) error,
) error {
	if err := s.ensureReady(); err != nil {
		return err
	}
	withRetained := func(db queryer, ctx context.Context) error {
		if err := s.ensureRetainedIndexes(ctx, db); err != nil {
			return err
		}
		return fn(db, ctx)
	}
	if s.dialect.Name() != "sqlite" {
		return s.withWriteTransactionContext(ctx, nil, withRetained)
	}
	// Reserve the existing writer so schema work still queues with normal
	// writes. SQLite's connection pragmas must be set before BEGIN.
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("reserve SQLite index writer: %w", err)
	}
	defer conn.Close()
	return sqlitebulk.Run(ctx, conn, func() error {
		tx, err := conn.BeginTx(ctx, s.dialect.BeginOptions(false))
		if err != nil {
			return err
		}
		return s.runWriteTransaction(ctx, tx, withRetained)
	})
}

// EnsureRetainedIndexesContext creates every deferred.Retained index missing
// from the schema, for a cycle opened by a binary that dropped one.
func (s *Store) EnsureRetainedIndexesContext(ctx context.Context) error {
	return s.withDeferredIndexWriteContext(
		ctx,
		func(queryer, context.Context) error { return nil },
	)
}

// DropDeferredIndexes records the durable recovery marker and drops the
// manifest in one SQLite transaction.
func (s *Store) DropDeferredIndexes() error {
	return s.DropDeferredIndexesContext(context.Background())
}

// DropDeferredIndexesContext is DropDeferredIndexes bound to ctx.
func (s *Store) DropDeferredIndexesContext(ctx context.Context) error {
	return s.dropDeferredIndexes(
		ctx, deferred.SyncStateKey, deferred.Manifest, nil,
	)
}

// pruneUnreferencedBlockIdentities deletes the block identity rows no applied
// transaction names. A rollback with the hash indexes resident leaves the rows
// of the blocks it undoes, and with the indexes dropped a block applied again
// would take a second row with the same hash, which fails the rebuild.
func (s *Store) pruneUnreferencedBlockIdentities(
	ctx context.Context,
	db queryer,
) error {
	// The block_id index is deferred too, so each form avoids a lookup per
	// row: SQLite builds the list once, and the other engines plan an
	// anti-join.
	statement := `-- name: PruneBlockIdentities :exec
DELETE FROM block_identity WHERE NOT EXISTS (
    SELECT 1 FROM applied_transaction AS a WHERE a.block_id = block_identity.id
)`
	if s.dialect.Name() == "sqlite" {
		statement = `-- name: PruneBlockIdentities :exec
DELETE FROM block_identity WHERE id NOT IN (
    SELECT block_id FROM applied_transaction WHERE block_id IS NOT NULL
)`
	}
	if _, err := db.ExecContext(ctx, statement); err != nil {
		return fmt.Errorf("prune block identities: %w", err)
	}
	return nil
}

func (s *Store) dropDeferredIndexes(
	ctx context.Context,
	marker string,
	indexes []deferred.Index,
	before func(context.Context, queryer) error,
) error {
	return s.withDeferredIndexWriteContext(
		ctx,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(
				ctx,
				`-- name: UpsertSyncState :exec
				 INSERT INTO sync_state (sync_key, value) VALUES (?, ?)
				 ON CONFLICT (sync_key) DO UPDATE SET value = excluded.value`,
				marker,
				deferred.SyncStateValue,
			); err != nil {
				return fmt.Errorf("mark deferred indexes pending: %w", err)
			}
			if before != nil {
				if err := before(ctx, db); err != nil {
					return err
				}
			}
			for _, index := range indexes {
				if !s.dialect.CanDropIndex(index.Name, index.Table) {
					continue
				}
				exists, err := s.deferredIndexExists(ctx, db, index)
				if err != nil {
					return fmt.Errorf(
						"check deferred index %s: %w",
						index.Name,
						err,
					)
				}
				if !exists {
					continue
				}
				statement := s.dialect.DropIndexSQL(index.Name, index.Table)
				if _, err := db.ExecContext(
					ctx,
					statement,
				); err != nil {
					// InnoDB requires an index for every foreign-key child
					// column. Those indexes cannot be dropped independently;
					// keep them in place while deferring the rest of the
					// manifest and let BuildDeferredIndexes treat them as
					// already present.
					if s.dialect.Name() == "mysql" &&
						isMySQLForeignKeyIndexError(err) {
						continue
					}
					return fmt.Errorf(
						"drop deferred index %s: %w",
						index.Name,
						err,
					)
				}
			}
			return nil
		},
	)
}

func isMySQLForeignKeyIndexError(err error) bool {
	// Keep this backend-specific fallback narrow to the invariant message
	// emitted for an index required by an InnoDB FK.  Do not import the MySQL
	// driver here: sqlstore is part of the default SQLite build and optional
	// drivers must remain behind dingo_extra_plugins.
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "1553") &&
		strings.Contains(message, "foreign key constraint")
}

// BuildDeferredIndexes restores the full manifest and clears the durable
// recovery marker in the same transaction.
func (s *Store) BuildDeferredIndexes() error {
	return s.BuildDeferredIndexesContext(context.Background())
}

// BuildDeferredIndexesContext is BuildDeferredIndexes bound to ctx. Restore
// runs the full manifest rebuild inside a cancellable operation, and an
// uninterruptible build there would outlive the cancellation by however long
// the largest index takes.
func (s *Store) BuildDeferredIndexesContext(ctx context.Context) error {
	return s.buildDeferredIndexes(ctx, fullManifest(), fullManifestMarkers)
}

// BuildDeferredIndexesContextWithProgress is the cancellable full-manifest
// rebuild used by restore so operators can see which index is taking time.
func (s *Store) BuildDeferredIndexesContextWithProgress(
	ctx context.Context,
	before func(string),
	after func(string, time.Duration),
) error {
	return s.buildDeferredIndexesWithProgress(
		ctx, fullManifest(), fullManifestMarkers, before, after,
	)
}

func (s *Store) buildDeferredIndexes(
	buildCtx context.Context,
	indexes []deferred.Index,
	markers []string,
) error {
	return s.buildDeferredIndexesWithProgress(
		buildCtx, indexes, markers, nil, nil,
	)
}

func (s *Store) buildDeferredIndexesWithProgress(
	buildCtx context.Context,
	indexes []deferred.Index,
	markers []string,
	before func(string),
	after func(string, time.Duration),
) error {
	if s.dialect.Name() == "sqlite" {
		// The WAL checkpointer can only backfill committed frames, so one
		// transaction around all CREATE INDEX statements would keep every
		// index build in the WAL until the rebuild ends.
		var missing []deferred.Index
		err := s.withDeferredIndexWriteContext(
			buildCtx,
			func(db queryer, ctx context.Context) error {
				var err error
				missing, err = s.missingDeferredIndexes(ctx, db, indexes)
				if err != nil {
					return err
				}
				if len(missing) == 0 {
					return s.clearMarkers(ctx, db, markers)
				}
				return nil
			},
		)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			return s.buildSQLiteDeferredIndexesWithProgress(
				buildCtx, missing, indexes, markers, before, after,
			)
		}
		s.hashIndexesBuilt(markers)
		return nil
	}
	err := s.withDeferredIndexWriteContext(
		buildCtx,
		func(db queryer, ctx context.Context) error {
			for i, index := range indexes {
				exists, err := s.deferredIndexExists(ctx, db, index)
				if err != nil {
					return fmt.Errorf(
						"check deferred index %s: %w",
						index.Name,
						err,
					)
				}
				if exists {
					continue
				}
				if before != nil {
					before(index.Name)
				}
				started := time.Now()
				if err := s.createIndex(
					ctx, db, index, i+1, len(indexes),
				); err != nil {
					return fmt.Errorf(
						"build deferred index %s: %w",
						index.Name,
						err,
					)
				}
				if after != nil {
					after(index.Name, time.Since(started))
				}
			}
			return s.clearMarkers(ctx, db, markers)
		},
	)
	if err == nil {
		s.hashIndexesBuilt(markers)
	}
	return err
}

// fullManifestMarkers are the markers a full rebuild clears.
var fullManifestMarkers = []string{
	deferred.SyncStateKey, deferred.HashSyncStateKey,
}

func (s *Store) clearMarkers(
	ctx context.Context,
	db queryer,
	markers []string,
) error {
	for _, marker := range markers {
		if _, err := db.ExecContext(
			ctx, "DELETE FROM sync_state WHERE sync_key = ?", marker,
		); err != nil {
			return fmt.Errorf("clear deferred indexes marker: %w", err)
		}
	}
	return nil
}

// hashIndexesBuilt leaves map mode once a rebuild that owned the hash marker
// has committed.
func (s *Store) hashIndexesBuilt(markers []string) {
	if slices.Contains(markers, deferred.HashSyncStateKey) {
		s.live.disable()
	}
}

func (s *Store) buildSQLiteDeferredIndexesWithProgress(
	ctx context.Context,
	indexesToBuild []deferred.Index,
	requestedIndexes []deferred.Index,
	markers []string,
	before func(string),
	after func(string, time.Duration),
) error {
	for {
		for i, index := range indexesToBuild {
			var started time.Time
			built := false
			err := s.withDeferredIndexWriteContext(
				ctx,
				func(db queryer, txCtx context.Context) error {
					exists, err := s.deferredIndexExists(
						txCtx, db, index,
					)
					if err != nil {
						return fmt.Errorf(
							"check deferred index %s: %w",
							index.Name,
							err,
						)
					}
					if exists {
						return nil
					}
					if before != nil {
						before(index.Name)
					}
					started = time.Now()
					if err := s.createIndex(
						txCtx, db, index, i+1, len(indexesToBuild),
					); err != nil {
						return fmt.Errorf(
							"build deferred index %s: %w",
							index.Name,
							err,
						)
					}
					built = true
					return nil
				},
			)
			if err != nil {
				return err
			}
			if built && after != nil {
				after(index.Name, time.Since(started))
			}
		}

		complete := true
		missing := make([]deferred.Index, 0)
		err := s.withDeferredIndexWriteContext(
			ctx,
			func(db queryer, txCtx context.Context) error {
				var err error
				missing, err = s.missingDeferredIndexes(
					txCtx, db, requestedIndexes,
				)
				if err != nil {
					return err
				}
				complete = len(missing) == 0
				if complete {
					return s.clearMarkers(txCtx, db, markers)
				}
				return nil
			},
		)
		if err != nil {
			return err
		}
		if complete {
			s.hashIndexesBuilt(markers)
			return nil
		}
		indexesToBuild = missing
	}
}

func (s *Store) missingDeferredIndexes(
	ctx context.Context,
	db queryer,
	indexes []deferred.Index,
) ([]deferred.Index, error) {
	var missing []deferred.Index
	for _, index := range indexes {
		exists, err := s.deferredIndexExists(ctx, db, index)
		if err != nil {
			return nil, fmt.Errorf(
				"check deferred index %s: %w",
				index.Name,
				err,
			)
		}
		if !exists {
			missing = append(missing, index)
		}
	}
	return missing, nil
}

// ensureRetainedIndexes creates any deferred.Retained index missing from the
// schema. Present indexes cost one catalog lookup each and are left alone.
func (s *Store) ensureRetainedIndexes(
	ctx context.Context,
	db queryer,
) error {
	for i, index := range deferred.Retained {
		exists, err := s.deferredIndexExists(ctx, db, index)
		if err != nil {
			return fmt.Errorf(
				"check retained index %s: %w",
				index.Name,
				err,
			)
		}
		if exists {
			continue
		}
		if err := s.createIndex(
			ctx, db, index, i+1, len(deferred.Retained),
		); err != nil {
			return fmt.Errorf(
				"restore retained index %s: %w",
				index.Name,
				err,
			)
		}
	}
	return nil
}

// createIndex builds one manifest or retained index, logging its progress.
// position and total place it in the set being built.
func (s *Store) createIndex(
	ctx context.Context,
	db queryer,
	index deferred.Index,
	position, total int,
) error {
	return indexprogress.Build(ctx, s.logger, indexprogress.Index{
		Name:     index.Name,
		Table:    index.Table,
		Position: position,
		Total:    total,
	}, func() error {
		_, err := db.ExecContext(ctx, deferredIndexCreateSQL(s.dialect, index))
		return err
	})
}

func (s *Store) deferredIndexExists(
	ctx context.Context,
	db queryer,
	index deferred.Index,
) (bool, error) {
	var found int
	var query string
	var args []any
	switch s.dialect.Name() {
	case "mysql":
		query = `-- name: MySQLIndexExists :one
SELECT 1 FROM information_schema.statistics
WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? LIMIT 1`
		args = []any{index.Table, index.Name}
	case "postgres":
		query = `-- name: PostgresIndexExists :one
SELECT 1 FROM pg_indexes
WHERE schemaname = current_schema() AND tablename = ? AND indexname = ? LIMIT 1`
		args = []any{index.Table, index.Name}
	default:
		query = `-- name: SQLiteIndexExists :one
SELECT 1 FROM sqlite_master
WHERE type = 'index' AND name = ? LIMIT 1`
		args = []any{index.Name}
	}
	err := db.QueryRowContext(ctx, query, args...).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return found != 0, err
}

// MissingDeferredIndexes reports every manifest entry absent from the schema,
// in manifest order, using the read connection and no DDL. The full-manifest
// repair paths use it to name what a rebuild is about to build before it
// starts; the rebuild itself is silent while it runs.
func (s *Store) MissingDeferredIndexes() ([]string, error) {
	return s.MissingDeferredIndexesContext(context.Background())
}

// MissingDeferredIndexesContext reports every manifest entry absent from the
// schema using the caller's cancellation context and no DDL.
func (s *Store) MissingDeferredIndexesContext(
	ctx context.Context,
) ([]string, error) {
	if err := s.ensureReady(); err != nil {
		return nil, err
	}
	db := s.instrumentedQueryer(s.readDB)
	var missing []string
	for _, index := range fullManifest() {
		exists, err := s.deferredIndexExists(ctx, db, index)
		if err != nil {
			return nil, fmt.Errorf(
				"check deferred index %s: %w",
				index.Name,
				err,
			)
		}
		if !exists {
			missing = append(missing, index.Name)
		}
	}
	return missing, nil
}

// HasDeferredIndexesPending reports whether a prior drop/rebuild cycle still
// owns the durable recovery marker.
func (s *Store) HasDeferredIndexesPending() (bool, error) {
	if err := s.ensureReady(); err != nil {
		return false, err
	}
	var value string
	err := s.instrumentedQueryer(s.readDB).QueryRowContext(
		context.Background(),
		"SELECT value FROM sync_state WHERE sync_key = ?",
		deferred.SyncStateKey,
	).Scan(&value)
	if err != nil {
		if errors.Is(normalizeNoRows(err), metadata.ErrNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("read deferred indexes marker: %w", err)
	}
	return value != "", nil
}

// deferredIndexCreateSQL builds the CREATE INDEX for a manifest or retained
// entry, keeping a partial entry partial on the engines that support it.
func deferredIndexCreateSQL(d Dialect, index deferred.Index) string {
	statement := d.CreateIndexSQL(index.Name, index.Table, index.Columns)
	if index.Unique {
		statement = strings.Replace(
			statement, "CREATE INDEX", "CREATE UNIQUE INDEX", 1,
		)
	}
	if index.Where == "" || d.Name() == "mysql" {
		return statement
	}
	return statement + " WHERE " + index.Where
}
