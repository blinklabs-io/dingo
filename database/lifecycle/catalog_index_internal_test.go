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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	driversqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var catalogTestTrustKey = []byte("catalog-test-trust-root-012345")

// seedCloudSnapshotCatalog installs persisted rows directly so tests can
// exercise reads and repair with a legacy or corrupted catalog.
func seedCloudSnapshotCatalog(
	ctx context.Context, base, cloudDest string, entries []SnapshotEntry,
) error {
	if err := lockSnapshotCatalog(ctx); err != nil {
		return err
	}
	defer unlockSnapshotCatalog()
	return rebuildCloudSnapshotCatalogLocked(ctx, base, cloudDest, entries)
}

func TestCatalogCloudRowUnderAnotherIDIsReported(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	opts := WithManifestKey(catalogTestTrustKey)
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, opts))

	dir := filepath.Join(t.TempDir(), "older")
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, WriteManifest(dir, Manifest{
		CreatedAt: time.Unix(1, 0).UTC(),
		Trigger:   TriggerManual,
	}, opts))
	older, err := ReadManifest(dir, opts)
	require.NoError(t, err)
	const cloudDest = "s3://bucket/snapshots"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, cloudDest, []SnapshotEntry{
			{ID: "newer", Manifest: older},
			{ID: "older", Manifest: older},
		},
	))

	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil, opts,
	)
	require.ErrorIs(t, err, ErrManifestIDMismatch)
	require.Len(t, entries, 1)
	require.Equal(t, "older", entries[0].Entry.ID)
}

// writeCatalogTestSnapshot writes a complete, authenticated snapshot (both
// payload files plus their digests in the manifest) so MirrorToCloud accepts
// it as a valid cloud upload.
func writeCatalogTestSnapshot(t *testing.T, dir string) {
	t.Helper()
	blob := []byte("blob")
	metadata := []byte("metadata")
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, BlobBackupFileName), blob, 0o600,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, MetadataBackupFileName), metadata, 0o600,
	))
	blobSum := sha256.Sum256(blob)
	metadataSum := sha256.Sum256(metadata)
	require.NoError(t, WriteManifest(dir, Manifest{
		CreatedAt:      time.Unix(10, 0).UTC(),
		Trigger:        TriggerManual,
		BlobBytes:      int64(len(blob)),
		MetadataBytes:  int64(len(metadata)),
		BlobSHA256:     hex.EncodeToString(blobSum[:]),
		MetadataSHA256: hex.EncodeToString(metadataSum[:]),
	}, WithManifestKey(catalogTestTrustKey)))
}

type catalogRepairDestination struct {
	dir string
}

type catalogScriptedLister struct {
	entries []SnapshotEntry
	err     error
	budget  *SnapshotCatalogScanBudget
}

func (*catalogScriptedLister) UploadDir(context.Context, string) error { return nil }
func (*catalogScriptedLister) DownloadFiles(context.Context, string, []DownloadFile) error {
	return nil
}
func (d *catalogScriptedLister) ListSnapshots(context.Context, ...ManifestOption) ([]SnapshotEntry, error) {
	return d.entries, d.err
}
func (d *catalogScriptedLister) ListSnapshotCatalog(
	_ context.Context,
	budget SnapshotCatalogScanBudget,
) ([]SnapshotEntry, error) {
	d.budget = &budget
	return d.entries, d.err
}

type catalogUnsupportedDestination struct{}

func (*catalogUnsupportedDestination) UploadDir(context.Context, string) error { return nil }
func (*catalogUnsupportedDestination) DownloadFiles(context.Context, string, []DownloadFile) error {
	return nil
}

type blockingCatalogLister struct {
	entries  []SnapshotEntry
	captured chan struct{}
	release  chan struct{}
}

func (*blockingCatalogLister) UploadDir(context.Context, string) error { return nil }
func (*blockingCatalogLister) DownloadFiles(context.Context, string, []DownloadFile) error {
	return nil
}
func (d *blockingCatalogLister) ListSnapshots(ctx context.Context, _ ...ManifestOption) ([]SnapshotEntry, error) {
	entries := append([]SnapshotEntry(nil), d.entries...)
	close(d.captured)
	select {
	case <-d.release:
		return entries, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (d *blockingCatalogLister) ListSnapshotCatalog(
	ctx context.Context,
	_ SnapshotCatalogScanBudget,
) ([]SnapshotEntry, error) {
	return d.ListSnapshots(ctx)
}

func (d *catalogRepairDestination) UploadDir(_ context.Context, localDir string) error {
	if err := os.MkdirAll(d.dir, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(localDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(localDir, entry.Name()))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(d.dir, entry.Name()), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func (*catalogRepairDestination) DownloadFiles(context.Context, string, []DownloadFile) error {
	return nil
}

func (d *catalogRepairDestination) ListSnapshots(ctx context.Context, _ ...ManifestOption) ([]SnapshotEntry, error) {
	return ListSnapshotsContext(ctx, d.dir)
}
func (d *catalogRepairDestination) ListSnapshotCatalog(
	ctx context.Context,
	_ SnapshotCatalogScanBudget,
) ([]SnapshotEntry, error) {
	return ListSnapshotsContext(ctx, d.dir)
}

func (d *catalogRepairDestination) Delete(context.Context) error {
	return os.RemoveAll(d.dir)
}

func TestSnapshotCatalogLockHonorsCancellation(t *testing.T) {
	snapshotCatalogMu <- struct{}{}
	t.Cleanup(func() { <-snapshotCatalogMu })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := EnsureSnapshotCatalogContext(ctx, t.TempDir())
	require.ErrorIs(t, err, context.Canceled)
}

func TestSnapshotCatalogRejectsTraversalRowBeforeManifestRead(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	base := filepath.Join(root, "snapshots")
	outside := filepath.Join(root, "outside")
	require.NoError(t, os.MkdirAll(base, 0o755))
	require.NoError(t, os.MkdirAll(outside, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(outside, ManifestFileName),
		[]byte("outside manifest must not be read"),
		0o644,
	))
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))

	db, err := openSnapshotCatalog(
		t.Context(), snapshotCatalogPath(base), false,
	)
	require.NoError(t, err)
	_, err = db.Exec(
		"INSERT INTO snapshots(id, created_sec, created_ns) VALUES (?, ?, ?)",
		filepath.Join("..", "outside"),
		time.Now().Unix(),
		0,
	)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	entries, _, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.ErrorIs(t, err, ErrSnapshotCatalogCorrupt)
	require.Empty(t, entries)
}

func TestSnapshotCatalogRejectsTraversalInsertion(t *testing.T) {
	t.Parallel()
	err := updateSnapshotCatalogIfPresent(t.Context(), t.TempDir(), SnapshotEntry{
		ID: filepath.Join("..", "outside"),
	})
	require.ErrorIs(t, err, ErrSnapshotCatalogCorrupt)
}

func TestRemoveSnapshotFinalizesCatalogAfterDeletionStarts(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	olderDir := filepath.Join(base, "older")
	newerDir := filepath.Join(base, "newer")
	require.NoError(t, os.Mkdir(olderDir, 0o755))
	require.NoError(t, os.Mkdir(newerDir, 0o755))
	require.NoError(t, WriteManifest(olderDir, Manifest{
		CreatedAt: time.Unix(1_700_000_000, 0).UTC(),
	}))
	require.NoError(t, WriteManifest(newerDir, Manifest{
		CreatedAt: time.Unix(1_700_000_001, 0).UTC(),
	}))
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	_, cursor, err := ListSnapshotPageContext(t.Context(), base, 1, nil)
	require.NoError(t, err)
	require.NotNil(t, cursor)

	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, removeSnapshotContext(
		ctx,
		newerDir,
		func(path string) error {
			err := os.RemoveAll(path)
			cancel()
			return err
		},
	))
	require.NoDirExists(t, newerDir)
	_, _, err = ListSnapshotPageContext(t.Context(), base, 1, cursor)
	require.ErrorIs(t, err, ErrSnapshotCatalogChanged)
	entries, next, err := ListSnapshotPageContext(t.Context(), base, 1, nil)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, entries, 1)
	require.Equal(t, "older", entries[0].ID)
}

func TestRemoveSnapshotRepairsCatalogAfterIndexFailure(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	removedDir := filepath.Join(base, "removed")
	keptDir := filepath.Join(base, "kept")
	for i, dir := range []string{removedDir, keptDir} {
		require.NoError(t, os.Mkdir(dir, 0o755))
		require.NoError(t, WriteManifest(dir, Manifest{
			CreatedAt: time.Unix(1_700_000_000+int64(i), 0).UTC(),
		}))
	}
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	_, staleCursor, err := ListSnapshotPageContext(t.Context(), base, 1, nil)
	require.NoError(t, err)
	require.NotNil(t, staleCursor)
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))

	const repairedGeneration = int64(4_242_424_242)
	require.NoError(t, removeSnapshotContextWithGenerationSource(
		t.Context(), removedDir, os.RemoveAll,
		func() (int64, error) { return repairedGeneration, nil },
	))
	require.NoDirExists(t, removedDir)
	_, _, err = ListSnapshotPageContext(t.Context(), base, 1, staleCursor)
	require.ErrorIs(t, err, ErrSnapshotCatalogChanged)
	entries, next, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, entries, 1)
	require.Equal(t, "kept", entries[0].ID)
}

func TestEnsureSnapshotCatalogRepairsInvalidMetadata(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		schema string
		seed   string
	}{
		{
			name: "zero generation",
			schema: `CREATE TABLE catalog_meta (
singleton INTEGER PRIMARY KEY, generation INTEGER)`,
			seed: "INSERT INTO catalog_meta VALUES (1, 0)",
		},
		{
			name: "negative generation",
			schema: `CREATE TABLE catalog_meta (
singleton INTEGER PRIMARY KEY, generation INTEGER)`,
			seed: "INSERT INTO catalog_meta VALUES (1, -1)",
		},
		{
			name: "text generation",
			schema: `CREATE TABLE catalog_meta (
singleton INTEGER PRIMARY KEY, generation TEXT)`,
			seed: "INSERT INTO catalog_meta VALUES (1, 'broken')",
		},
		{
			name: "missing singleton",
			schema: `CREATE TABLE catalog_meta (
singleton INTEGER PRIMARY KEY, generation INTEGER)`,
		},
		{
			name: "wrong schema",
			schema: `CREATE TABLE catalog_meta (
singleton INTEGER PRIMARY KEY, epoch INTEGER)`,
			seed: "INSERT INTO catalog_meta VALUES (1, 7)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			base := t.TempDir()
			db, err := openSnapshotCatalog(
				t.Context(), snapshotCatalogPath(base), true,
			)
			require.NoError(t, err)
			_, err = db.Exec(test.schema)
			require.NoError(t, err)
			if test.seed != "" {
				_, err = db.Exec(test.seed)
				require.NoError(t, err)
			}
			require.NoError(t, db.Close())

			const repairedGeneration = int64(8_181_818_181)
			calls := 0
			require.NoError(t, ensureSnapshotCatalogContext(
				t.Context(), base,
				func() (int64, error) {
					calls++
					return repairedGeneration, nil
				},
			))
			require.Equal(t, 1, calls)
			repaired, err := openSnapshotCatalog(
				t.Context(), snapshotCatalogPath(base), false,
			)
			require.NoError(t, err)
			generation, err := readCatalogGeneration(t.Context(), repaired)
			require.NoError(t, err)
			require.Equal(t, uint64(repairedGeneration), generation)
			require.NoError(t, repaired.Close())
		})
	}
}

func TestEnsureSnapshotCatalogRepairsSQLiteCorruptSchema(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	path := snapshotCatalogPath(base)
	db, err := openSnapshotCatalog(t.Context(), path, true)
	require.NoError(t, err)
	require.NoError(t, createSnapshotCatalogSchema(db))
	_, err = db.Exec("PRAGMA writable_schema=ON")
	require.NoError(t, err)
	_, err = db.Exec(`UPDATE sqlite_schema
SET sql = 'CREATE TABLE catalog_meta ('
WHERE name = 'catalog_meta'`)
	require.NoError(t, err)
	_, err = db.Exec("PRAGMA writable_schema=OFF")
	require.NoError(t, err)
	require.NoError(t, db.Close())

	_, err = openSnapshotCatalog(t.Context(), path, false)
	require.Error(t, err)
	var sqliteErr *driversqlite.Error
	require.ErrorAs(t, err, &sqliteErr)
	require.Equal(t, sqlite3.SQLITE_CORRUPT, sqliteErr.Code()&0xff)

	const repairedGeneration = int64(9_191_919_191)
	require.NoError(t, ensureSnapshotCatalogContext(
		t.Context(), base,
		func() (int64, error) { return repairedGeneration, nil },
	))
	repaired, err := openSnapshotCatalog(t.Context(), path, false)
	require.NoError(t, err)
	actual, err := readCatalogGeneration(t.Context(), repaired)
	require.NoError(t, err)
	require.Equal(t, uint64(repairedGeneration), actual)
	require.NoError(t, repaired.Close())
}

func TestEnsureSnapshotCatalogRemovesStaleTargetSidecars(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	catalogPath := snapshotCatalogPath(base)
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			catalogPath+suffix, []byte("stale"), 0o600,
		))
	}

	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoFileExists(t, catalogPath+suffix)
	}

	entries, next, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Nil(t, next)
}

func TestWriteManifestAcceptsIncompleteCatalogRepair(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	brokenDir := filepath.Join(base, "broken")
	dir := filepath.Join(base, "complete")
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	require.NoError(t, os.Mkdir(brokenDir, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(brokenDir, ManifestFileName), []byte("broken"), 0o600,
	))
	require.NoError(t, os.Mkdir(dir, 0o755))
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))

	require.NoError(t, writeManifest(t.Context(), dir, Manifest{
		CreatedAt: time.Unix(1_700_000_000, 0).UTC(),
	}))
	_, readErr := ReadManifest(dir)
	require.NoError(t, readErr)
	entries, _, listErr := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.NoError(t, listErr)
	require.Len(t, entries, 1)
	require.Equal(t, "complete", entries[0].ID)
}

func TestWriteManifestRepairsRebuildableCatalogUpdateFailure(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "complete")
	require.NoError(t, os.Mkdir(dir, 0o755))
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	manifest := Manifest{CreatedAt: time.Unix(1_700_000_000, 0).UTC()}

	require.NoError(t, writeManifest(t.Context(), dir, manifest))
	entries, next, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, entries, 1)
	require.Equal(t, "complete", entries[0].ID)
}

func TestSnapshotCatalogOperationalErrorsAreNotRebuildable(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		os.ErrPermission,
		errors.New("database is locked"),
		errors.New("disk I/O error"),
	} {
		require.False(t, snapshotCatalogCanRebuild(err), err)
	}
}

func TestSnapshotCatalogRecoveryNeverUsesInitialGeneration(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	err := ensureSnapshotCatalogContext(
		t.Context(), base, func() (int64, error) { return 1, nil },
	)
	require.ErrorContains(t, err, "must be greater than one")
}

func TestListSnapshotPageMissingCatalogDoesNotCreateIt(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	catalogPath := snapshotCatalogPath(base)
	_, _, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.Error(t, err)
	var sqliteErr *driversqlite.Error
	require.ErrorAs(t, err, &sqliteErr)
	require.Equal(t, sqlite3.SQLITE_CANTOPEN, sqliteErr.Code()&0xff)
	require.False(t, snapshotCatalogCanRebuild(err))
	require.NoFileExists(t, catalogPath)
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	entries, next, err := ListSnapshotPageContext(t.Context(), base, 10, nil)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Nil(t, next)
}

func TestAvailableSnapshotPageOrdersAndDeduplicatesCatalogs(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	localDir := filepath.Join(base, "duplicate")
	require.NoError(t, os.Mkdir(localDir, 0o755))
	require.NoError(t, WriteManifest(localDir, Manifest{
		CreatedAt: time.Unix(20, 0).UTC(),
		Trigger:   TriggerManual,
	}))
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))

	manifestAt := func(second int64) Manifest {
		dir := t.TempDir()
		require.NoError(t, WriteManifest(dir, Manifest{
			CreatedAt: time.Unix(second, 0).UTC(),
			Trigger:   TriggerManual,
		}))
		manifest, err := ReadManifest(dir)
		require.NoError(t, err)
		return manifest
	}
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, "s3://bucket/snapshots", []SnapshotEntry{
			{ID: "cloud-new", Manifest: manifestAt(30)},
			{ID: "duplicate", Manifest: manifestAt(40)},
			{ID: "cloud-old", Manifest: manifestAt(10)},
		},
	))

	first, cursor, err := ListAvailableSnapshotPageContext(
		t.Context(), base, "s3://bucket/snapshots", 2, nil,
	)
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.Equal(t, "cloud-new", first[0].Entry.ID)
	require.Equal(t, "s3://bucket/snapshots/cloud-new", first[0].Location)
	require.Equal(t, "duplicate", first[1].Entry.ID)
	require.Equal(t, localDir, first[1].Location)
	require.NotNil(t, cursor)

	second, next, err := ListAvailableSnapshotPageContext(
		t.Context(), base, "s3://bucket/snapshots", 2, cursor,
	)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Equal(t, "cloud-old", second[0].Entry.ID)
	require.Nil(t, next)
}

func TestCloudCatalogMutationFailureRepairsFromDurableSource(t *testing.T) {
	base := t.TempDir()
	snapshotDir := filepath.Join(base, "snapshot-one")
	require.NoError(t, os.Mkdir(snapshotDir, 0o755))
	writeCatalogTestSnapshot(t, snapshotDir)
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))

	cloudRoot := t.TempDir()
	registry := NewDestinationRegistry()
	registry.Register("catalogrepair", func(uri *url.URL) (CloudDestination, error) {
		return &catalogRepairDestination{dir: filepath.Join(
			cloudRoot, strings.TrimPrefix(uri.Path, "/"),
		)}, nil
	})
	const cloudDest = "catalogrepair://bucket/snapshots"
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	require.NoError(t, MirrorToCloud(
		t.Context(), registry, snapshotDir, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	))
	require.NoError(t, RemoveSnapshotContext(t.Context(), snapshotDir))
	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "snapshot-one", entries[0].Entry.ID)
	require.Equal(t, cloudDest+"/snapshot-one", entries[0].Location)

	cloudURI := JoinCloudURI(cloudDest, "snapshot-one")
	ok, err := DeleteCloudSnapshot(t.Context(), registry, cloudURI)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	require.NoError(t, RemoveCloudSnapshotCatalogEntryContext(
		t.Context(), base, "snapshot-one", registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	))
	entries, _, err = ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestMirrorMarkerWaitsForCatalogRepair(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	snapshotDir := filepath.Join(base, "snapshot-one")
	require.NoError(t, os.Mkdir(snapshotDir, 0o755))
	writeCatalogTestSnapshot(t, snapshotDir)
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))
	providerErr := errors.New("provider unavailable")
	registry := NewDestinationRegistry()
	registry.Register("markerrepair", func(*url.URL) (CloudDestination, error) {
		return &catalogScriptedLister{err: providerErr}, nil
	})
	err := MirrorToCloud(
		t.Context(), registry, snapshotDir,
		"markerrepair://user:secret@bucket/snapshots?token=private#fragment",
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrSnapshotCatalogUpdate)
	require.ErrorIs(t, err, providerErr)
	require.NoFileExists(t, CloudMirrorMarkerPath(snapshotDir))
	for _, secret := range []string{"user", "secret", "private", "fragment"} {
		require.NotContains(t, err.Error(), secret)
	}
}

func TestSnapshotCloudRepairRepopulatesCloudRowsAfterTotalCatalogCorruption(
	t *testing.T,
) {
	base := snapshotTestParent(t)
	cloudRoot := t.TempDir()
	cloudBase := filepath.Join(cloudRoot, "snapshots")
	cloudOnlyDir := filepath.Join(cloudBase, "cloud-only")
	require.NoError(t, os.MkdirAll(cloudOnlyDir, 0o755))
	require.NoError(t, WriteManifest(cloudOnlyDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))

	registry := NewDestinationRegistry()
	registry.Register("catalogrepairwrite", func(uri *url.URL) (CloudDestination, error) {
		return &catalogRepairDestination{dir: filepath.Join(
			cloudRoot, strings.TrimPrefix(uri.Path, "/"),
		)}, nil
	})
	const cloudDest = "catalogrepairwrite://bucket/snapshots"
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	require.NoError(t, RepairSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	))
	require.NoError(t, os.WriteFile(
		snapshotCatalogPath(base), []byte("not a sqlite database"), 0o600,
	))

	db := newRestoreInternalTestDB(t)
	localDir := filepath.Join(base, "new-local")
	_, err := SnapshotToCloud(
		t.Context(), registry, db, localDir,
		TriggerManual, "test", "badger", "sqlite", cloudDest, "", "",
		WithManifestKey(catalogTestTrustKey),
	)
	require.NoError(t, err)

	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	byID := make(map[string]AvailableSnapshotCatalogEntry, len(entries))
	for _, entry := range entries {
		byID[entry.Entry.ID] = entry
	}
	require.Contains(t, byID, "cloud-only")
	require.Equal(
		t, cloudDest+"/cloud-only", byID["cloud-only"].Location,
	)
	require.Contains(t, byID, "new-local")
	require.Equal(t, localDir, byID["new-local"].Location)
}

func TestLocalCatalogRepairRetainsValidatedCloudRows(t *testing.T) {
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	manifest := Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}
	manifestDir := t.TempDir()
	require.NoError(t, WriteManifest(manifestDir, manifest))
	manifest, err := ReadManifest(manifestDir)
	require.NoError(t, err)
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, "test://bucket/snapshots", []SnapshotEntry{{
			ID: "cloud-only", Manifest: manifest,
		}},
	))

	db, err := openSnapshotCatalog(
		t.Context(), snapshotCatalogPath(base), false,
	)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "DROP TABLE snapshots")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))

	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, "test://bucket/snapshots", 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "cloud-only", entries[0].Entry.ID)
	require.Equal(
		t, "test://bucket/snapshots/cloud-only", entries[0].Location,
	)
}

func TestAvailableCatalogExposesOnlyConfiguredCloudSource(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	manifestDir := t.TempDir()
	require.NoError(t, WriteManifest(manifestDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))
	manifest, err := ReadManifest(manifestDir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)
	const oldDest = "s3://old-bucket/snapshots"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, oldDest,
		[]SnapshotEntry{{ID: "stale", Manifest: manifest}},
	))

	for _, configured := range []string{
		"", "gcs://new-bucket/snapshots", "unsupported://bucket/snapshots",
	} {
		entries, _, err := ListAvailableSnapshotPageContext(
			t.Context(), base, configured, 10, nil,
		)
		require.NoError(t, err)
		require.Empty(t, entries, configured)
	}
	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, oldDest, 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "stale", entries[0].Entry.ID)
}

func TestCloudCatalogPersistsOnlyDigestAndManifest(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base))
	manifestDir := t.TempDir()
	require.NoError(t, WriteManifest(manifestDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))
	manifest, err := ReadManifest(manifestDir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)
	const cloudDest = "s3://user:secret@bucket/snapshots?token=private#option"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, cloudDest,
		[]SnapshotEntry{{ID: "cloud", Manifest: manifest}},
	))
	db, err := openSnapshotCatalog(
		t.Context(), snapshotCatalogPath(base), false,
	)
	require.NoError(t, err)
	var source string
	require.NoError(t, db.QueryRowContext(
		t.Context(), "SELECT cloud_source FROM catalog_meta WHERE singleton = 1",
	).Scan(&source))
	require.True(t, strings.HasPrefix(source, "v1:sha256:"))
	for _, table := range []string{"cloud_snapshots", "available_snapshots"} {
		rows, err := db.QueryContext(t.Context(), "PRAGMA table_info("+table+")")
		require.NoError(t, err)
		for rows.Next() {
			var cid int
			var name, columnType string
			var notNull, primaryKey int
			var defaultValue any
			require.NoError(t, rows.Scan(
				&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey,
			))
			require.NotEqual(t, "location", name)
		}
		require.NoError(t, errors.Join(rows.Err(), rows.Close()))
	}
	var legacyIndex int
	require.NoError(t, db.QueryRowContext(t.Context(), `
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'index' AND name = 'cloud_snapshots_created'`).Scan(&legacyIndex))
	require.Zero(t, legacyIndex)
	require.NoError(t, db.Close())
	catalogBytes, err := os.ReadFile(snapshotCatalogPath(base))
	require.NoError(t, err)
	for _, secret := range []string{"user", "secret", "private"} {
		require.NotContains(t, source, secret)
		require.NotContains(t, string(catalogBytes), secret)
	}
}

func TestRepairSnapshotCatalogPreservesPartialErrorsWithoutPublishingRows(
	t *testing.T,
) {
	base := t.TempDir()
	broken := filepath.Join(base, "broken")
	require.NoError(t, os.MkdirAll(broken, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(broken, ManifestFileName), []byte("broken"), 0o600,
	))
	require.ErrorIs(t, EnsureSnapshotCatalogContext(t.Context(), base), ErrSnapshotCatalogIncomplete)
	manifestDir := t.TempDir()
	require.NoError(t, WriteManifest(manifestDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))
	manifest, err := ReadManifest(manifestDir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)

	registry := NewDestinationRegistry()
	providerErr := errors.New("partial provider listing")
	registry.Register("partialcatalog", func(*url.URL) (CloudDestination, error) {
		return &catalogScriptedLister{
			entries: []SnapshotEntry{{ID: "cloud-valid", Manifest: manifest}},
			err:     providerErr,
		}, nil
	})
	const cloudDest = "partialcatalog://bucket/snapshots"
	err = RepairSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest, WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrSnapshotCatalogIncomplete)
	require.ErrorIs(t, err, providerErr)
	entries, _, listErr := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, listErr)
	require.Empty(t, entries)

	registry.Register("unsupportedcatalog", func(*url.URL) (CloudDestination, error) {
		return &catalogUnsupportedDestination{}, nil
	})
	const unsupportedDest = "unsupportedcatalog://bucket/snapshots"
	err = RepairSnapshotCatalogContext(
		t.Context(), base, registry, unsupportedDest,
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrSnapshotCatalogIncomplete)
	entries, _, listErr = ListAvailableSnapshotPageContext(
		t.Context(), base, unsupportedDest, 10, nil,
	)
	require.NoError(t, listErr)
	require.Empty(t, entries)
}

func TestRepairSnapshotCatalogTotalListFailureRetainsStaleRows(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	manifestDir := t.TempDir()
	require.NoError(t, WriteManifest(manifestDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))
	manifest, err := ReadManifest(manifestDir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)
	const cloudDest = "failedcatalog://bucket/snapshots"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, cloudDest,
		[]SnapshotEntry{{ID: "stale", Manifest: manifest}},
	))
	providerErr := errors.New("provider unavailable")
	registry := NewDestinationRegistry()
	registry.Register("failedcatalog", func(*url.URL) (CloudDestination, error) {
		return &catalogScriptedLister{err: providerErr}, nil
	})

	err = RepairSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest, WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, providerErr)
	entries, _, listErr := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, listErr)
	require.Len(t, entries, 1)
	require.Equal(t, "stale", entries[0].Entry.ID)
}

func TestCloudCatalogRecoversAfterStartupConstructorFailure(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	cloudRoot := t.TempDir()
	failConstruction := true
	registry := NewDestinationRegistry()
	registry.Register("constructorrecovery", func(uri *url.URL) (CloudDestination, error) {
		if failConstruction {
			failConstruction = false
			return nil, errors.New("provider initialization failed")
		}
		return &catalogRepairDestination{dir: filepath.Join(
			cloudRoot, strings.TrimPrefix(uri.Path, "/"),
		)}, nil
	})
	const cloudDest = "constructorrecovery://bucket/snapshots"
	current, err := ReconcileCloudSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorContains(t, err, "provider initialization failed")
	require.False(t, current)

	snapshotDir := filepath.Join(base, "mirrored")
	require.NoError(t, os.Mkdir(snapshotDir, 0o755))
	writeCatalogTestSnapshot(t, snapshotDir)
	require.NoError(t, MirrorToCloud(
		t.Context(), registry, snapshotDir, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	))
	require.NoError(t, RemoveSnapshotContext(t.Context(), snapshotDir))
	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "mirrored", entries[0].Entry.ID)
	require.Equal(t, cloudDest+"/mirrored", entries[0].Location)
}

func TestCloudReconciliationRepairsCorruptCatalogGeneration(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	db, err := openSnapshotCatalog(t.Context(), snapshotCatalogPath(base), false)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), `
UPDATE catalog_meta SET generation = 'invalid' WHERE singleton = 1`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	manifestDir := filepath.Join(t.TempDir(), "from-cloud")
	require.NoError(t, os.Mkdir(manifestDir, 0o755))
	require.NoError(t, WriteManifest(manifestDir, Manifest{
		CreatedAt: time.Unix(10, 0).UTC(), Trigger: TriggerManual,
	}, WithManifestKey(catalogTestTrustKey)))
	manifest, err := ReadManifest(manifestDir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)
	registry := NewDestinationRegistry()
	registry.Register("repaircorruptcatalog", func(*url.URL) (CloudDestination, error) {
		return &catalogScriptedLister{entries: []SnapshotEntry{{
			ID: "from-cloud", Manifest: manifest,
		}}}, nil
	})
	const cloudDest = "repaircorruptcatalog://bucket/snapshots"

	current, err := ReconcileCloudSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	)
	require.NoError(t, err)
	require.True(t, current)
	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "from-cloud", entries[0].Entry.ID)
}

func TestCloudReconciliationDoesNotBlockIncrementalMirror(t *testing.T) {
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	manifestAt := func(id string, second int64) Manifest {
		dir := filepath.Join(t.TempDir(), id)
		require.NoError(t, os.Mkdir(dir, 0o700))
		require.NoError(t, WriteManifest(dir, Manifest{
			CreatedAt: time.Unix(second, 0).UTC(), Trigger: TriggerManual,
		}, WithManifestKey(catalogTestTrustKey)))
		manifest, err := ReadManifest(dir, WithManifestKey(catalogTestTrustKey))
		require.NoError(t, err)
		return manifest
	}
	provider := &blockingCatalogLister{
		entries:  []SnapshotEntry{{ID: "scanned", Manifest: manifestAt("scanned", 1)}},
		captured: make(chan struct{}), release: make(chan struct{}),
	}
	registry := NewDestinationRegistry()
	registry.Register("interleavecatalog", func(*url.URL) (CloudDestination, error) {
		return provider, nil
	})
	const cloudDest = "interleavecatalog://bucket/snapshots"
	mirroredManifest := manifestAt("mirrored", 2)
	reconcileDone := make(chan error, 1)
	go func() {
		_, err := ReconcileCloudSnapshotCatalogContext(
			t.Context(), base, registry, cloudDest,
			WithManifestKey(catalogTestTrustKey),
		)
		reconcileDone <- err
	}()
	<-provider.captured
	lockCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, lockSnapshotCatalog(lockCtx),
		"provider listing must not hold the catalog gate")
	unlockSnapshotCatalog()
	require.NoError(t, updateCloudSnapshotCatalogIfPresent(
		t.Context(), base,
		SnapshotEntry{ID: "mirrored", Manifest: mirroredManifest}, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	))
	close(provider.release)
	require.ErrorIs(t, <-reconcileDone, ErrSnapshotCatalogChanged)

	entries, _, err := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, err)
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.Entry.ID)
	}
	require.Equal(t, []string{"mirrored"}, ids)
}

func TestCloudReconciliationConstructsProviderBeforeGate(t *testing.T) {
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	registry := NewDestinationRegistry()
	registry.Register("constructorgate", func(*url.URL) (CloudDestination, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if err := lockSnapshotCatalog(ctx); err != nil {
			return nil, fmt.Errorf("constructor blocked on catalog gate: %w", err)
		}
		unlockSnapshotCatalog()
		return &catalogScriptedLister{}, nil
	})
	current, err := ReconcileCloudSnapshotCatalogContext(
		t.Context(), base, registry, "constructorgate://bucket/snapshots",
		WithManifestKey(catalogTestTrustKey),
	)
	require.NoError(t, err)
	require.True(t, current)
}

func TestCloudReconciliationDoesNotPublishTruncatedScan(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), base, WithManifestKey(catalogTestTrustKey)))
	manifestAt := func(second int64) Manifest {
		dir := t.TempDir()
		require.NoError(t, WriteManifest(dir, Manifest{
			CreatedAt: time.Unix(second, 0).UTC(), Trigger: TriggerManual,
		}, WithManifestKey(catalogTestTrustKey)))
		manifest, err := ReadManifest(dir, WithManifestKey(catalogTestTrustKey))
		require.NoError(t, err)
		return manifest
	}
	const cloudDest = "boundedcatalog://bucket/snapshots"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, cloudDest,
		[]SnapshotEntry{{ID: "previous", Manifest: manifestAt(1)}},
	))
	lister := &catalogScriptedLister{
		entries: []SnapshotEntry{{ID: "partial", Manifest: manifestAt(2)}},
		err: fmt.Errorf(
			"%w: maximum prefixes is 1000", ErrSnapshotCatalogScanLimit,
		),
	}
	registry := NewDestinationRegistry()
	registry.Register("boundedcatalog", func(*url.URL) (CloudDestination, error) {
		return lister, nil
	})

	current, err := ReconcileCloudSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrSnapshotCatalogScanLimit)
	require.False(t, current)
	require.NotNil(t, lister.budget)
	require.Positive(t, lister.budget.MaxPages)
	require.Positive(t, lister.budget.MaxPrefixes)
	require.Positive(t, lister.budget.MaxManifests)
	require.Positive(t, lister.budget.MaxEntries)
	require.Positive(t, lister.budget.MaxProblems)

	entries, _, listErr := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, listErr)
	require.Len(t, entries, 1)
	require.Equal(t, "previous", entries[0].Entry.ID)
}

func TestCloudReconciliationRejectsUnauthenticatedManifest(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	require.NoError(t, EnsureSnapshotCatalogContext(
		t.Context(), base, WithManifestKey(catalogTestTrustKey),
	))
	manifestAt := func(key []byte, second int64) Manifest {
		dir := t.TempDir()
		require.NoError(t, WriteManifest(dir, Manifest{
			CreatedAt: time.Unix(second, 0).UTC(), Trigger: TriggerManual,
		}, WithManifestKey(key)))
		manifest, err := ReadManifest(dir, WithManifestKey(key))
		require.NoError(t, err)
		return manifest
	}
	const cloudDest = "authenticatedcatalog://bucket/snapshots"
	require.NoError(t, seedCloudSnapshotCatalog(
		t.Context(), base, cloudDest,
		[]SnapshotEntry{{ID: "previous", Manifest: manifestAt(catalogTestTrustKey, 1)}},
	))
	registry := NewDestinationRegistry()
	registry.Register("authenticatedcatalog", func(*url.URL) (CloudDestination, error) {
		return &catalogScriptedLister{entries: []SnapshotEntry{{
			ID: "forged", Manifest: manifestAt([]byte("different-catalog-trust-root"), 2),
		}}}, nil
	})

	current, err := ReconcileCloudSnapshotCatalogContext(
		t.Context(), base, registry, cloudDest,
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrManifestUnauthenticated)
	require.False(t, current)
	entries, _, listErr := ListAvailableSnapshotPageContext(
		t.Context(), base, cloudDest, 10, nil,
	)
	require.NoError(t, listErr)
	require.Len(t, entries, 1)
	require.Equal(t, "previous", entries[0].Entry.ID)
}

func TestSnapshotCatalogScanCapsReportedProblems(t *testing.T) {
	t.Parallel()
	scan, err := newSnapshotCatalogScan(t.Context(), &SnapshotCatalogScanBudget{
		MaxPages: 1, MaxPrefixes: 1, MaxManifests: 1, MaxEntries: 1, MaxProblems: 2,
	})
	require.NoError(t, err)
	require.NoError(t, scan.addProblem(errors.New("first provider problem")))
	require.NoError(t, scan.addProblem(errors.New("second provider problem")))
	err = scan.addProblem(errors.New("unreported provider problem"))
	require.ErrorIs(t, err, ErrSnapshotCatalogScanLimit)
	_, resultErr := scan.result(err)
	require.ErrorContains(t, resultErr, "first provider problem")
	require.ErrorContains(t, resultErr, "second provider problem")
	require.NotContains(t, resultErr.Error(), "unreported provider problem")
}

func TestMirrorToCloudRefusesAnSCLSSnapshot(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	snapshotDir := filepath.Join(base, "scls-one")
	require.NoError(t, os.Mkdir(snapshotDir, 0o755))
	payload := []byte("scls")
	require.NoError(t, os.WriteFile(
		filepath.Join(snapshotDir, SCLSFileName), payload, 0o600,
	))
	sum := sha256.Sum256(payload)
	require.NoError(t, WriteManifest(snapshotDir, Manifest{
		CreatedAt:  time.Unix(10, 0).UTC(),
		Trigger:    TriggerManual,
		Format:     SnapshotFormatSCLS,
		SCLSBytes:  int64(len(payload)),
		SCLSSHA256: hex.EncodeToString(sum[:]),
	}, WithManifestKey(catalogTestTrustKey)))
	dest := &catalogScriptedLister{}
	registry := NewDestinationRegistry()
	registry.Register("sclsmirror", func(*url.URL) (CloudDestination, error) {
		return dest, nil
	})
	err := MirrorToCloud(
		t.Context(), registry, snapshotDir, "sclsmirror://bucket/snapshots",
		WithManifestKey(catalogTestTrustKey),
	)
	require.ErrorIs(t, err, ErrSnapshotNotMirrorable)
	require.NoFileExists(t, CloudMirrorMarkerPath(snapshotDir))
}
