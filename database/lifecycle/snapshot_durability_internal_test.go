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

package lifecycle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// snapshotSource is a database to snapshot, the options its snapshot takes,
// and the backup file the snapshot writes beside the block store's.
type snapshotSource struct {
	db      *database.Database
	opts    []ManifestOption
	payload string
}

func (src snapshotSource) snapshot(
	ctx context.Context, dir string,
) (Manifest, error) {
	return Snapshot(
		ctx, src.db, dir, TriggerManual, "test", "badger", "sqlite",
		src.opts...,
	)
}

// newLedgerInternalSnapshotSource opens a ledger database holding block 1
// and a live UTxO set at block 1, which its snapshot carries.
func newLedgerInternalSnapshotSource(t *testing.T) snapshotSource {
	t.Helper()
	db := newRestoreInternalTestDB(t)
	require.NoError(t, db.BlockCreate(newRestoreInternalTestBlock(), nil))
	store, err := badgerutxo.Open(t.TempDir())
	require.NoError(t, err)
	closing := store
	t.Cleanup(func() {
		target := closing
		closing = nil
		_ = target.Close()
	})
	block := newRestoreInternalTestBlock()
	_, err = store.Apply(
		ocommon.NewPoint(block.Slot, block.Hash),
		[]badgerutxo.Output{{
			Ref:  badgerutxo.NewRef(block.Hash, 0),
			Cbor: []byte{0x80, 0x01},
		}},
		nil,
	)
	require.NoError(t, err)
	return snapshotSource{
		db:      db,
		opts:    []ManifestOption{WithUtxoSetBackup(store)},
		payload: UtxoSetBackupFileName,
	}
}

// newReleasedInternalSnapshotSource opens a v0.94.2 database holding block
// 1 in dir, seeded from templatePath when it is set. Its snapshot carries
// its metadata store.
func newReleasedInternalSnapshotSource(
	t *testing.T, dir, templatePath string,
) snapshotSource {
	t.Helper()
	if templatePath != "" {
		raw, err := os.ReadFile(templatePath)
		require.NoError(t, err)
		require.NoError(t, dbtest.SeedMetadataTemplateBytes(dir, raw))
	}
	db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: dir})
	require.NoError(t, err)
	require.NoError(t, db.BlockCreate(newRestoreInternalTestBlock(), nil))
	return snapshotSource{db: db, payload: MetadataBackupFileName}
}

type snapshotBackupFunc func(context.Context, io.Writer) error

func (f snapshotBackupFunc) Backup(ctx context.Context, dst io.Writer) error {
	return f(ctx, dst)
}

type snapshotBlobBackuper struct {
	blob.BlobStore
	backup snapshotBackupFunc
}

func (s snapshotBlobBackuper) Backup(ctx context.Context, dst io.Writer) error {
	return s.backup(ctx, dst)
}

func TestSnapshotDurabilityBeforeManifest(t *testing.T) {
	sources := map[string]snapshotSource{
		"ledger":   newLedgerInternalSnapshotSource(t),
		"released": newReleasedInternalSnapshotSource(t, t.TempDir(), ""),
	}
	for kind, src := range sources {
		t.Run(kind, func(t *testing.T) {
			base := snapshotTestParent(t)
			dir := filepath.Join(base, "snapshot")
			_, err := src.snapshot(t.Context(), dir)
			require.NoError(t, err)
			entries, err := ListSnapshotsContext(t.Context(), base)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			_, err = RestoreValidated(
				t.Context(), newRestoreInternalTestHost(t), nil, dir,
				filepath.Join(t.TempDir(), "restored"), nil,
				RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
			)
			require.NoError(t, err)
		})
		t.Run(kind+"/blob sync failure", func(t *testing.T) {
			store := src.db.Blob()
			src.db.SetBlobStore(closingSnapshotBackup{BlobStore: store})
			t.Cleanup(func() { src.db.SetBlobStore(store) })
			requireSnapshotSyncFailure(t, src, BlobBackupFileName)
		})
	}

	t.Run("ledger/UTxO sync failure", func(t *testing.T) {
		src := sources["ledger"]
		backup := snapshotUtxoSet(src.opts)
		src.opts = append(src.opts, WithUtxoSetBackup(snapshotBackupFunc(
			func(ctx context.Context, dst io.Writer) error {
				return errors.Join(backup.Backup(ctx, dst), dst.(*os.File).Close())
			},
		)))
		requireSnapshotSyncFailure(t, src, UtxoSetBackupFileName)
	})

	for _, name := range []string{MetadataBackupFileName, LeiosBackupFileName} {
		t.Run(name+" sync failure", func(t *testing.T) {
			file, err := os.Create(filepath.Join(t.TempDir(), name))
			require.NoError(t, err)
			_, err = file.WriteString("completed backup")
			require.NoError(t, err)
			require.NoError(t, file.Close())
			err = syncSnapshotBackup(file)
			require.ErrorIs(t, err, os.ErrClosed)
			require.ErrorContains(t, err, "sync ")
			require.ErrorContains(t, err, name)
		})
	}
}

func requireSnapshotSyncFailure(t *testing.T, src snapshotSource, payload string) {
	t.Helper()
	base := snapshotTestParent(t)
	dir := filepath.Join(base, "snapshot")
	_, err := src.snapshot(t.Context(), dir)
	require.ErrorIs(t, err, os.ErrClosed)
	require.ErrorContains(t, err, "sync ")
	require.ErrorContains(t, err, payload)
	require.NoDirExists(t, dir)
	entries, err := ListSnapshotsContext(t.Context(), base)
	require.NoError(t, err)
	require.Empty(t, entries)
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	resume, err := src.db.PauseCommitsContext(ctx)
	require.NoError(t, err)
	resume()
}

// metadataTemplateSentinelTable is a marker table
// writeMetadataTemplateWithSentinel adds to a copy of this process's
// migrated metadata template, and requireMetadataTemplateSentinel checks
// for afterward. Its presence in a database is what lets
// TestSnapshotInterruptedBeforeManifest's forked child prove it actually
// reused the parent-built template instead of silently rebuilding an
// equivalent (but sentinel-free) one of its own -- a byte-for-byte
// comparison of schemas would not otherwise distinguish the two, since a
// fresh migration produces the same tables.
const metadataTemplateSentinelTable = "dingo_snapshot_interrupt_template_sentinel"

// writeMetadataTemplateWithSentinel materializes this process's migrated
// metadata template at path, with metadataTemplateSentinelTable added and
// populated.
func writeMetadataTemplateWithSentinel(t *testing.T, path string) {
	t.Helper()
	raw, err := dbtest.MetadataTemplateBytes()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))

	conn, err := sql.Open(
		"sqlite",
		"file:"+path+"?_pragma=busy_timeout(30000)&_pragma=synchronous(OFF)",
	)
	require.NoError(t, err)
	_, err = conn.Exec(fmt.Sprintf(
		`CREATE TABLE %s (id INTEGER PRIMARY KEY)`,
		metadataTemplateSentinelTable,
	))
	require.NoError(t, err)
	_, err = conn.Exec(fmt.Sprintf(
		`INSERT INTO %s (id) VALUES (1)`, metadataTemplateSentinelTable,
	))
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

// requireMetadataTemplateSentinel fails unless db's metadata store carries
// metadataTemplateSentinelTable -- see writeMetadataTemplateWithSentinel.
func requireMetadataTemplateSentinel(t *testing.T, db *database.Database) {
	t.Helper()
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	var count int
	require.NoError(t, raw.QueryRow(fmt.Sprintf(
		`SELECT count(*) FROM %s`, metadataTemplateSentinelTable,
	)).Scan(&count))
	require.Equal(
		t, 1, count,
		"child rebuilt its own metadata template instead of reusing "+
			"the one the parent process built and provided",
	)
}

// A process exit bypasses Snapshot's cleanup, leaving an interrupted directory
// on disk. A fresh reader must neither catalog nor restore that incomplete copy.
func TestSnapshotInterruptedBeforeManifest(t *testing.T) {
	if stage := os.Getenv("DINGO_SNAPSHOT_INTERRUPT_STAGE"); stage != "" {
		var src snapshotSource
		if stage == MetadataBackupFileName {
			src = newReleasedInternalSnapshotSource(
				t, t.TempDir(),
				os.Getenv("DINGO_SNAPSHOT_INTERRUPT_METADATA_TEMPLATE"),
			)
			requireMetadataTemplateSentinel(t, src.db)
			require.False(
				t, dbtest.MetadataTemplateBuilt(),
				"child ran its own metadata migration despite the "+
					"template the parent process provided",
			)
		} else {
			src = newLedgerInternalSnapshotSource(t)
		}
		dir := os.Getenv("DINGO_SNAPSHOT_INTERRUPT_DIR")
		switch stage {
		case BlobBackupFileName:
			store := src.db.Blob()
			src.db.SetBlobStore(snapshotBlobBackuper{
				BlobStore: store,
				backup: func(ctx context.Context, dst io.Writer) error {
					if err := store.(blob.Backuper).Backup(ctx, dst); err != nil {
						return err
					}
					os.Exit(23)
					return nil
				},
			})
		case UtxoSetBackupFileName:
			backup := snapshotUtxoSet(src.opts)
			src.opts = append(src.opts, WithUtxoSetBackup(snapshotBackupFunc(
				func(ctx context.Context, dst io.Writer) error {
					if err := backup.Backup(ctx, dst); err != nil {
						return err
					}
					os.Exit(23)
					return nil
				},
			)))
		default:
			// Later option consumers run after the backup files are in
			// place. Exit with the full payload present but unpublished.
			src.opts = append(src.opts, func(*manifestConfig) {
				if _, err := os.Stat(filepath.Join(dir, src.payload)); err == nil &&
					manifestMissing(dir) {
					os.Exit(23)
				}
			})
		}
		_, err := src.snapshot(t.Context(), dir)
		require.NoError(t, err)
		t.Fatal("snapshot did not reach interruption boundary")
	}

	// Build the migrated metadata template once, in this process, and hand
	// it to the v0.94.2 child below instead of letting it repeat the
	// one-per-process migration cost in its own fresh process -- see
	// dbtest.MetadataTemplateBytes' doc comment. The sentinel table lets the
	// child assertion above tell whether it actually reused these bytes.
	templatePath := filepath.Join(t.TempDir(), "metadata-template.sqlite")
	writeMetadataTemplateWithSentinel(t, templatePath)

	for _, stage := range []string{
		BlobBackupFileName, UtxoSetBackupFileName, MetadataBackupFileName,
		"before manifest",
	} {
		t.Run(stage, func(t *testing.T) {
			base := snapshotTestParent(t)
			dir := filepath.Join(base, "interrupted")
			// The child seeds its test database from the template built
			// above instead of running its own migration, but still needs
			// a bounded, generous deadline for the remaining setup and
			// process-start overhead, which can be slow on Windows.
			ctx, cancel := context.WithTimeout(
				context.Background(),
				2*time.Minute,
			)
			defer cancel()
			cmd := exec.CommandContext(
				ctx,
				os.Args[0],
				"-test.run=^TestSnapshotInterruptedBeforeManifest$",
			)
			cmd.Env = append(
				os.Environ(),
				"TMPDIR="+base, "TMP="+base, "TEMP="+base,
				"DINGO_SNAPSHOT_INTERRUPT_STAGE="+stage,
				"DINGO_SNAPSHOT_INTERRUPT_DIR="+dir,
				"DINGO_SNAPSHOT_INTERRUPT_METADATA_TEMPLATE="+templatePath,
			)
			output, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "%s", output)
			require.Equal(t, 23, exitErr.ExitCode(), "%s", output)
			require.DirExists(t, dir)
			entries, err := ListSnapshotsContext(t.Context(), base)
			require.NoError(t, err)
			require.Empty(
				t,
				entries,
				"interrupted snapshot appeared in catalog",
			)
			target := filepath.Join(t.TempDir(), "restore")
			_, err = RestoreValidated(
				context.Background(),
				newRestoreInternalTestHost(t),
				nil,
				dir,
				target,
				nil,
				RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
			)
			require.ErrorIs(t, err, os.ErrNotExist)
			require.NoDirExists(t, target)
		})
	}
}

func TestSnapshotRepairsCatalogAfterDurableManifestWrite(t *testing.T) {
	src := newLedgerInternalSnapshotSource(t)
	base := snapshotTestParent(t)
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	dir := filepath.Join(base, "complete")

	_, err := src.snapshot(t.Context(), dir)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, BlobBackupFileName))
	require.FileExists(t, filepath.Join(dir, UtxoSetBackupFileName))
	_, readErr := ReadManifest(dir)
	require.NoError(t, readErr)
	entries, _, listErr := ListAvailableSnapshotPageContext(
		t.Context(), base, "", 10, nil,
	)
	require.NoError(t, listErr)
	require.Len(t, entries, 1)
	require.Equal(t, "complete", entries[0].Entry.ID)
}

func manifestMissing(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, ManifestFileName))
	return errors.Is(err, os.ErrNotExist)
}

func TestSnapshotDurableAncestors(t *testing.T) {
	base := snapshotTestParent(t)
	outer := filepath.Join(base, "outer")
	parent := filepath.Join(outer, "inner")
	dir := filepath.Join(parent, "snapshot")
	require.Equal(t, []string{dir, parent, outer, base},
		snapshotDurabilityPaths(dir, []string{parent, outer}))

	db := newRestoreInternalTestDB(t)
	_, err := Snapshot(t.Context(), db, dir, TriggerManual, "test", "badger", "sqlite")
	require.NoError(t, err)
	_, err = ReadManifest(dir)
	require.NoError(t, err)

	missing := filepath.Join(base, "missing")
	err = syncSnapshotDirectories(dir, []string{filepath.Join(missing, "child")})
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, err, missing)
}
