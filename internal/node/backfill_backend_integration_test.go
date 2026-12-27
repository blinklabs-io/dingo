//go:build dingo_extra_plugins && dingo_db_integration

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

package node

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/mysql"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/postgres"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/indexer"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/storagetest"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

var backfillBackendSeq atomic.Uint64

// TestIndexBlocksOnPostgresAndMySQL runs the indexer tests against
// the two non-default metadata backends, each test in its own schema or
// database, reading the same DINGO_POSTGRES_DSN / DINGO_MYSQL_DSN variables
// as the sqlstore integration tests.
func TestIndexBlocksOnPostgresAndMySQL(t *testing.T) {
	backends := []struct {
		name  string
		newDB func(*testing.T) *database.Database
	}{
		{"postgres", func(t *testing.T) *database.Database {
			return newPostgresBackfillDB(t, t.TempDir())
		}},
		{"mysql", func(t *testing.T) *database.Database {
			return newMySQLBackfillDB(t, t.TempDir())
		}},
	}
	tests := []struct {
		name string
		run  func(*testing.T, func(*testing.T) *database.Database)
	}{
		{
			"ReplaysRegistrationBeforeHistoricalWithdrawal",
			testBackfillReplaysRegistrationBeforeHistoricalWithdrawal,
		},
		{"KeepsStoredProtocolParameters", testIndexBlocksKeepsStoredProtocolParameters},
		{"EnactsPendingUpdateBeforeHardFork", testIndexBlocksEnactsPendingUpdateBeforeHardFork},
	}
	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					tc.run(t, backend.newDB)
				})
			}
		})
	}
}

func backfillBackendName(prefix string) string {
	return fmt.Sprintf(
		"%s_%d_%d",
		prefix,
		time.Now().UnixNano(),
		backfillBackendSeq.Add(1),
	)
}

func newBackendBackfillDB(
	t *testing.T,
	dataDir string,
	name string,
	config map[string]any,
	register dbtest.StorageProvider,
) *database.Database {
	t.Helper()
	register.Name = name
	register.Config = config
	db, err := dbtest.NewDatabaseWithOptions(t, dbtest.Options{
		Config: &database.Config{
			DataDir:     dataDir,
			Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
			Role:        database.RoleIndexer,
			StorageMode: types.StorageModeAPI,
		},
		Metadata: register,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		dbtest.CloseDatabase(db) //nolint:errcheck
	})
	// The IndexerDB owns its blob store here, so it stores the blocks too.
	indexerConsensus.Store(db, db)
	// testing keeps a finished test's cleanups reachable until the run
	// ends; dropping the reference lets the closed database be collected.
	closing := db
	t.Cleanup(func() {
		key := closing
		closing = nil
		indexerConsensus.Delete(key)
	})
	return db
}

func newPostgresBackfillDB(
	t *testing.T,
	dataDir string,
) *database.Database {
	t.Helper()
	dsn := os.Getenv("DINGO_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:dingo@127.0.0.1:55432/dingo_test?sslmode=disable"
	}
	admin, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	schema := backfillBackendName("backfill")
	_, err = admin.Exec(`CREATE SCHEMA "` + schema + `"`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(`DROP SCHEMA "` + schema + `" CASCADE`)
		_ = admin.Close()
	})
	return newBackendBackfillDB(
		t,
		dataDir,
		"postgres",
		map[string]any{"dsn": storagetest.PostgresDSNWithSearchPath(dsn, schema)},
		dbtest.StorageProvider{Register: postgres.RegisterProvider},
	)
}

func newMySQLBackfillDB(
	t *testing.T,
	dataDir string,
) *database.Database {
	t.Helper()
	dsn := os.Getenv("DINGO_MYSQL_DSN")
	if dsn == "" {
		dsn = "root:dingo@tcp(127.0.0.1:53306)/dingo_test?parseTime=true"
	}
	admin, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	require.NoError(t, admin.PingContext(context.Background()))
	name := backfillBackendName("backfill")
	_, err = admin.Exec("CREATE DATABASE `" + name + "`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE `" + name + "`")
		_ = admin.Close()
	})
	cfg, err := mysqldriver.ParseDSN(dsn)
	require.NoError(t, err)
	cfg.DBName = name
	return newBackendBackfillDB(
		t,
		dataDir,
		"mysql",
		map[string]any{"dsn": cfg.FormatDSN()},
		dbtest.StorageProvider{Register: mysql.RegisterProvider},
	)
}

// TestReplayWithoutHashIndexesOnPostgresAndMySQL interrupts a catch-up that
// has dropped the hash indexes, rolls it back past a transaction and finishes
// it. Rebuilding the unique indexes fails on any identity row stored twice.
func TestReplayWithoutHashIndexesOnPostgresAndMySQL(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"postgres", "mysql"} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			consensus := chainStoreTemplate.openEquivalence(t)
			idx := newBackendIndexer(t, backend)
			src := indexer.NewDatabaseSource(consensus)
			tip, err := consensus.GetTip(nil)
			require.NoError(t, err)
			store, bf, d := deriveParts(t, idx)
			probe := &hashProbe{Backfill: bf, idx: idx, failAt: 11}
			writer := func(src indexer.ChainSource) *indexer.Writer {
				return deriveWriterOver(store, src, probe, bf, d, 700).
					WithDeferredIndexes(1, 0)
			}
			require.ErrorIs(t, writer(src).CatchUp(ctx), errInterrupted)
			require.NoError(t, writer(&truncatedSource{
				ChainSource: src, limit: pointAt(t, src, tip.Point.Slot, 1, 20),
			}).CatchUp(ctx))
			require.NoError(t, writer(src).CatchUp(ctx))

			require.NotEmpty(t, probe.dropped)
			require.True(t, probe.dropped[0], "ran without the hash indexes")
			got, err := store.Tip(nil)
			require.NoError(t, err)
			require.Equal(t, tip.Point.Slot, got.Slot)
			missing, err := idx.Metadata().(metadata.MissingDeferredIndexLister).
				MissingDeferredIndexes()
			require.NoError(t, err)
			require.Empty(t, missing)
		})
	}
}

// newBackendIndexer is an IndexerDB of backend over its own copy of the loaded
// chain's block store.
func newBackendIndexer(
	t *testing.T,
	backend string,
) *database.Database {
	t.Helper()
	newDB := newPostgresBackfillDB
	if backend == "mysql" {
		newDB = newMySQLBackfillDB
	}
	return newDB(t, chainStoreTemplate.copyDir(t))
}
