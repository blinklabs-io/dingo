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

package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/blob/badger"
	"github.com/blinklabs-io/dingo/database/plugin/immutable/chunkfile"
	"github.com/blinklabs-io/dingo/database/plugin/immutable/objectfile"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

// TestRestoreResolvesBlobStoreWithLoadRunMode verifies that Restore's
// blob-store restore step resolves the badger provider with
// RunMode: "load". Badger's own docs require db.Load to be the only
// thing operating on the store -- no concurrent reads, writes, or GC --
// and the badger provider (see database/plugin/blob/badger/provider.go)
// only skips starting its periodic background value-log GC ticker when
// RunMode == "load". A long-running restore that resolved the store any
// other way would risk that ticker firing mid-Load and violating Load's
// exclusivity requirement.
//
// This registers its own capturing "badger" provider (rather than using
// badger.RegisterProvider directly) so the exact ProviderDependencies
// Restore passes at each resolve can be observed, while still
// constructing a real, working *badger.BlobStoreBadger so the rest of
// Restore's flow (metadata restore, blob restore, post-restore
// validation) runs exactly as it would in production.
func TestRestoreResolvesBlobStoreWithLoadRunMode(t *testing.T) {
	t.Parallel()

	src := newTestDB(t)
	require.NoError(t, src.BlockCreate(testBlock(1, 0x01), nil))

	snapshotDir := snapshotTestDir(t, "snap1")
	_, err := lifecycle.Snapshot(
		context.Background(),
		src,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)

	var gotRunModes []string
	host := plugin.NewHost()
	require.NoError(t, chunkfile.RegisterProvider(host))
	require.NoError(t, plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityStorageBlob,
			Name:        "badger",
			Description: "badger provider wrapped to capture ProviderDependencies.RunMode",
		},
		func() struct{} { return struct{}{} },
		func(_ context.Context, _ struct{}, deps blob.ProviderDependencies) (*badger.BlobStoreBadger, plugin.Instance, error) {
			gotRunModes = append(gotRunModes, deps.RunMode)
			store, err := badger.New(
				badger.WithDataDir(deps.DataDir),
				badger.WithGc(deps.RunMode != "load"),
				badger.WithDeferOpen(),
				badger.WithValueLogFileSize(
					testutil.TestBadgerValueLogFileSize,
				),
				badger.WithMemTableSize(testutil.TestBadgerMemTableSize),
			)
			if err != nil {
				return nil, nil, err
			}
			return store, plugin.Lifecycle{
				StartFunc: func(context.Context) error { return store.Start() },
				StopFunc:  func(context.Context) error { return store.Stop() },
			}, nil
		},
	))
	require.NoError(t, dbtest.RegisterSQLiteProvider(host))
	t.Cleanup(func() { _ = host.Stop(context.Background()) })

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err = lifecycle.RestoreValidated(
		context.Background(),
		host,
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		// The capturing badger provider registered above takes struct{}
		// as its config type and already hardcodes the bounded test
		// sizes itself, so a non-empty storageConfig.Blob here would
		// fail decodeStrict's strict decode into struct{} rather than
		// reach the store.
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)

	// restoreBlobStore's resolve (the one that actually calls db.Load) must
	// be the first one, and must carry RunMode "load".
	require.NotEmpty(t, gotRunModes)
	require.Equal(
		t,
		"load",
		gotRunModes[0],
		"restoreBlobStore must resolve the blob plugin with RunMode \"load\" so its background GC ticker does not run concurrently with db.Load",
	)
}

const (
	remoteBlobProviderName     = "remote-test-blob"
	remoteMetadataProviderName = "remote-test-metadata"
)

// remoteTestMetadataStore makes SQLite behave like a client/server provider:
// every resolution ignores ProviderDependencies.DataDir and opens the same
// external directory. Reset is applied by Stop, after SQLite has closed its
// file, matching lifecycle's Reset-then-Stop-then-RestoreFrom ordering without
// deleting an open SQLite database.
type remoteTestMetadataStore struct {
	*sqlstore.Store
	dataDir      string
	resetPending atomic.Bool
}

func (s *remoteTestMetadataStore) HasDestructiveReset() bool { return true }

func (s *remoteTestMetadataStore) CheckRestoreTarget(ctx context.Context) error {
	state, err := s.GetSyncState("legacy-api-restore-probe", nil)
	if err != nil {
		return err
	}
	if state != "" {
		return errors.New("server restore target already has data")
	}
	return ctx.Err()
}

func (s *remoteTestMetadataStore) Reset(context.Context) error {
	s.resetPending.Store(true)
	return nil
}

func (s *remoteTestMetadataStore) stop(ctx context.Context) error {
	closeErr := s.CloseContext(ctx)
	if !s.resetPending.Swap(false) {
		return closeErr
	}
	removeErr := os.RemoveAll(s.dataDir)
	if removeErr == nil {
		removeErr = os.MkdirAll(s.dataDir, 0o700)
	}
	return errors.Join(closeErr, removeErr)
}

// remoteTestBlobStore gives Badger the same external-target behavior and
// injects one restore failure after Reset. The following Restore is the
// compensating rollback and succeeds.
type remoteTestBlobStore struct {
	*badger.BlobStoreBadger
	control             *remoteBlobRestoreControl
	legacyNamespaceRoot string
	immutableDir        string
}

type remoteBlobRestoreControl struct {
	failRestores    atomic.Int32
	failResets      atomic.Int32
	cancelOnRestore atomic.Bool
	cancel          context.CancelFunc
}

var errInjectedRemoteBlobRestore = errors.New(
	"injected remote blob restore failure",
)

func (s *remoteTestBlobStore) Reset(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		remaining := s.control.failResets.Load()
		if remaining == 0 {
			break
		}
		if s.control.failResets.CompareAndSwap(remaining, remaining-1) {
			return errors.New("injected remote blob reset failure")
		}
	}
	if err := s.DB().DropAll(); err != nil {
		return err
	}
	if s.legacyNamespaceRoot == "" {
		return nil
	}
	entries, err := os.ReadDir(s.legacyNamespaceRoot)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != 32 {
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.legacyNamespaceRoot, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (s *remoteTestBlobStore) ReadImmutableFile(
	ctx context.Context, name string, dst io.Writer,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if _, ok := immutable.ParseFileName(name); !ok {
		return 0, errors.New("invalid immutable file name")
	}
	file, err := os.Open(filepath.Join(s.immutableDir, name))
	if err != nil {
		return 0, err
	}
	defer file.Close()
	return io.Copy(dst, file)
}

func (s *remoteTestBlobStore) WriteImmutableFile(
	ctx context.Context, name string, src io.Reader, size int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := immutable.ParseFileName(name); !ok {
		return errors.New("invalid immutable file name")
	}
	if err := os.MkdirAll(s.immutableDir, 0o755); err != nil {
		return err
	}
	file, err := os.Create(filepath.Join(s.immutableDir, name))
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(file, src)
	closeErr := file.Close()
	if n != size {
		copyErr = errors.Join(
			copyErr,
			errors.New("unexpected immutable file size"),
		)
	}
	return errors.Join(copyErr, closeErr)
}

func (s *remoteTestBlobStore) ListImmutableFiles(
	ctx context.Context,
) ([]blob.ImmutableObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files, err := immutable.ListFiles(s.immutableDir)
	if err != nil {
		return nil, err
	}
	objects := make([]blob.ImmutableObject, 0, len(files))
	for _, file := range files {
		objects = append(
			objects,
			blob.ImmutableObject{Name: file.Name, Size: file.Size},
		)
	}
	return objects, nil
}

func (s *remoteTestBlobStore) DeleteImmutableFile(
	ctx context.Context, name string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := immutable.ParseFileName(name); !ok {
		return errors.New("invalid immutable file name")
	}
	if err := os.Remove(filepath.Join(s.immutableDir, name)); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *remoteTestBlobStore) ResetImmutableFiles(
	ctx context.Context,
) error {
	files, err := s.ListImmutableFiles(ctx)
	if err != nil {
		return err
	}
	var resetErr error
	for _, file := range files {
		resetErr = errors.Join(resetErr, s.DeleteImmutableFile(ctx, file.Name))
	}
	return resetErr
}

func (s *remoteTestBlobStore) Restore(ctx context.Context, r io.Reader) error {
	if s.control.cancelOnRestore.CompareAndSwap(true, false) {
		s.control.cancel()
		return ctx.Err()
	}
	for {
		remaining := s.control.failRestores.Load()
		if remaining == 0 {
			break
		}
		if s.control.failRestores.CompareAndSwap(remaining, remaining-1) {
			return errInjectedRemoteBlobRestore
		}
	}
	return s.BlobStoreBadger.Restore(ctx, r)
}

func newRemoteRestoreHost(
	t *testing.T,
	dataRoot string,
	control *remoteBlobRestoreControl,
) *plugin.Host {
	return newRemoteRestoreHostWithBlobName(
		t, dataRoot, control, remoteBlobProviderName, false,
	)
}

func newRemoteRestoreHostWithBlobName(
	t *testing.T,
	dataRoot string,
	control *remoteBlobRestoreControl,
	blobProviderName string,
	namespaceAware bool,
) *plugin.Host {
	t.Helper()
	blobDir := filepath.Join(dataRoot, "blob")
	host := plugin.NewHost()
	require.NoError(t, chunkfile.RegisterProvider(host))
	registerRemoteRestoreMetadata(t, host, remoteMetadataProviderName, dataRoot)
	require.NoError(t, plugin.Register[blob.BlobStore](
		host,
		plugin.Descriptor{
			Capability: plugin.CapabilityStorageBlob,
			Name:       blobProviderName,
		},
		func() struct{} { return struct{}{} },
		func(
			_ context.Context,
			_ struct{},
			deps blob.ProviderDependencies,
		) (blob.BlobStore, plugin.Instance, error) {
			resolvedBlobDir := blobDir
			if namespaceAware {
				marker, err := os.ReadFile(filepath.Join(
					deps.DataDir, ".dingo-blob-namespace",
				))
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					return nil, nil, err
				}
				namespace := strings.TrimSpace(string(marker))
				if namespace != "" {
					resolvedBlobDir = filepath.Join(blobDir, namespace)
				}
			}
			store, err := badger.New(
				badger.WithDataDir(resolvedBlobDir),
				badger.WithDeferOpen(),
				badger.WithGc(false),
				badger.WithValueLogFileSize(
					testutil.TestBadgerValueLogFileSize,
				),
				badger.WithMemTableSize(testutil.TestBadgerMemTableSize),
			)
			if err != nil {
				return nil, nil, err
			}
			remote := &remoteTestBlobStore{
				BlobStoreBadger: store,
				control:         control,
				immutableDir: filepath.Join(
					resolvedBlobDir,
					".immutable-files",
				),
			}
			if namespaceAware && resolvedBlobDir == blobDir {
				remote.legacyNamespaceRoot = blobDir
			}
			return remote, plugin.Lifecycle{
				StartFunc: func(context.Context) error { return remote.Start() },
				StopFunc:  func(context.Context) error { return remote.Stop() },
			}, nil
		},
	))
	if blobProviderName == "s3" || blobProviderName == "gcs" {
		require.NoError(t, objectfile.RegisterProvider(host, blobProviderName))
	}
	t.Cleanup(func() { _ = host.Stop(context.Background()) })
	return host
}

func registerRemoteRestoreMetadata(t *testing.T, host *plugin.Host, provider, dataRoot string) {
	t.Helper()
	require.NoError(t, plugin.Register[metadata.MetadataStore](
		host,
		plugin.Descriptor{
			Capability: plugin.CapabilityStorageMetadata,
			Name:       provider,
		},
		func() struct{} { return struct{}{} },
		func(
			_ context.Context,
			_ struct{},
			deps metadata.ProviderDependencies,
		) (metadata.MetadataStore, plugin.Instance, error) {
			metadataDir := filepath.Join(dataRoot, "metadata")
			if deps.CoreNamespace {
				metadataDir = filepath.Join(dataRoot, "metadata-core")
			}
			if err := seedMigratedMetadata(metadataDir); err != nil {
				return nil, nil, err
			}
			store, err := sqlite.NewSQLStore(
				sqlite.Config{DataDir: metadataDir}, deps,
			)
			if err != nil {
				return nil, nil, err
			}
			remote := &remoteTestMetadataStore{
				Store: store, dataDir: metadataDir,
			}
			return remote, plugin.Lifecycle{
				StartFunc: remote.Start,
				StopFunc:  remote.stop,
			}, nil
		},
	))
}

// seedMigratedMetadata places the process's migrated metadata template in dir
// unless a metadata file is already there, so opening the directory skips the
// schema migration.
func seedMigratedMetadata(dir string) error {
	raw, err := dbtest.MetadataTemplateBytes()
	if err != nil {
		return err
	}
	return dbtest.SeedMetadataTemplateBytes(dir, raw)
}

type remoteTestDatabase struct {
	db   *database.Database
	blob *badger.BlobStoreBadger
}

func openRemoteTestDatabase(
	t *testing.T,
	dataRoot string,
) *remoteTestDatabase {
	return openRemoteTestDatabaseInNamespace(t, dataRoot, "")
}

func openRemoteTestDatabaseInNamespace(
	t *testing.T,
	dataRoot string,
	namespace string,
) *remoteTestDatabase {
	t.Helper()
	blobDir := filepath.Join(dataRoot, "blob")
	if namespace != "" {
		blobDir = filepath.Join(blobDir, namespace)
	}
	blobStore, err := badger.New(
		badger.WithDataDir(blobDir),
		badger.WithGc(false),
		badger.WithValueLogFileSize(testutil.TestBadgerValueLogFileSize),
		badger.WithMemTableSize(testutil.TestBadgerMemTableSize),
	)
	require.NoError(t, err)
	db, err := database.New(
		context.Background(),
		&database.Config{Network: "preview"},
		database.Stores{Blob: blobStore},
	)
	require.NoError(t, err)
	return &remoteTestDatabase{db: db, blob: blobStore}
}

func readRemoteBlobNamespace(
	t *testing.T,
	dataRoot string,
	namespace string,
) map[string][]byte {
	t.Helper()
	dir := filepath.Join(dataRoot, "blob")
	if namespace != "" {
		dir = filepath.Join(dir, namespace)
	}
	store, err := badger.New(
		badger.WithDataDir(dir),
		badger.WithGc(false),
		badger.WithValueLogFileSize(testutil.TestBadgerValueLogFileSize),
		badger.WithMemTableSize(testutil.TestBadgerMemTableSize),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	txn := store.NewTransaction(false)
	defer txn.Rollback() //nolint:errcheck
	it := store.NewIterator(txn, types.BlobIteratorOptions{})
	require.NotNil(t, it)
	defer it.Close()
	ret := map[string][]byte{}
	for it.Valid() {
		item := it.Item()
		if item != nil {
			value, err := item.ValueCopy(nil)
			require.NoError(t, err)
			ret[string(item.Key())] = value
		}
		it.Next()
	}
	require.NoError(t, it.Err())
	return ret
}

func (d *remoteTestDatabase) close(t *testing.T) {
	t.Helper()
	require.NoError(t, d.db.Close())
	require.NoError(t, d.blob.Close())
}

func readBlobContents(t *testing.T, db *database.Database) map[string][]byte {
	t.Helper()
	// db.Blob() is non-nil: database.New rejects a nil or typed-nil blob
	// store (database/database.go), so the nil-receiver branch of
	// blobStoreRef.blobStore that nilaway traces is unreachable for any
	// constructed database.
	//nolint:nilaway // database.New requires a non-nil blob store
	txn := db.Blob().NewTransaction(false)
	defer txn.Rollback() //nolint:errcheck
	it := db.Blob().NewIterator(txn, types.BlobIteratorOptions{})
	require.NotNil(t, it)
	defer it.Close()
	require.NoError(t, it.Err())
	ret := map[string][]byte{}
	for it.Valid() {
		item := it.Item()
		if item != nil {
			value, err := item.ValueCopy(nil)
			require.NoError(t, err)
			ret[string(item.Key())] = value
		}
		it.Next()
	}
	require.NoError(t, it.Err())
	return ret
}

// makeRemoteIncomingSnapshot snapshots a database holding one block and
// retargets its manifest at the remote test providers. The restore only reads
// the snapshot, so scenarios that restore the same incoming data share one.
func makeRemoteIncomingSnapshot(t *testing.T) string {
	t.Helper()
	incoming := newTestDB(t)
	require.NoError(t, incoming.BlockCreate(testBlock(1, 0x99), nil))
	snapshotDir := snapshotTestDir(t, "incoming")
	_, err := lifecycle.Snapshot(
		context.Background(),
		incoming,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)
	manifest.BlobPlugin = remoteBlobProviderName
	manifest.MetadataPlugin = remoteMetadataProviderName
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))
	return snapshotDir
}

func runRemoteRestoreFailureRollback(
	t *testing.T,
	snapshotDir string,
	configure func(*remoteBlobRestoreControl) context.Context,
	wantError string,
	wantRollbackFailure bool,
) {
	t.Helper()
	remoteDir := filepath.Join(t.TempDir(), "remote")
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	require.NoError(t, original.db.BlockCreate(testBlock(2, 0x22), nil))
	originalTip, err := original.db.GetTip(nil)
	require.NoError(t, err)
	originalGates, err := original.db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	control := &remoteBlobRestoreControl{}
	restoreCtx := configure(control)
	host := newRemoteRestoreHost(t, remoteDir, control)
	_, err = lifecycle.RestoreValidated(
		metadata.AllowResetOfPopulatedTarget(restoreCtx),
		host,
		nil,
		snapshotDir,
		filepath.Join(t.TempDir(), "local-staging-target"),
		nil,
		// newRemoteRestoreHost's blob provider takes struct{} as its
		// config type and hardcodes the bounded test sizes itself, so a
		// non-empty storageConfig.Blob here would fail strict decoding
		// into struct{} rather than reach the store.
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), wantError)
	if wantError == errInjectedRemoteBlobRestore.Error() {
		require.ErrorIs(t, err, errInjectedRemoteBlobRestore)
	}
	if wantRollbackFailure {
		require.ErrorIs(t, err, lifecycle.ErrRestoreRollbackPending)
		require.Contains(t, err.Error(), "automatic restore rollback failed")
		require.Contains(t, err.Error(), "original backups preserved at")
		return
	}
	require.NotContains(t, err.Error(), "automatic restore rollback failed")

	restored := openRemoteTestDatabase(t, remoteDir)
	restoredTip, err := restored.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, originalTip, restoredTip)
	restoredGates, err := restored.db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, originalGates, restoredGates)
	require.Equal(t, originalBlobs, readBlobContents(t, restored.db))
	for _, id := range []uint64{1, 2} {
		_, err := restored.db.BlockByIndex(id, nil)
		require.NoError(t, err)
	}
	restored.close(t)
}

func TestRestoreRecoverableRetainsHandleWhenAutomaticRollbackFails(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	remoteDir := filepath.Join(t.TempDir(), "remote")
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	original.close(t)

	incoming := newTestDB(t)
	require.NoError(t, incoming.BlockCreate(testBlock(1, 0x99), nil))
	snapshotDir := snapshotTestDir(t, "incoming")
	_, err := lifecycle.Snapshot(
		ctx,
		incoming,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)
	manifest.BlobPlugin = remoteBlobProviderName
	manifest.MetadataPlugin = remoteMetadataProviderName
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))

	control := &remoteBlobRestoreControl{}
	control.failRestores.Store(2)
	host := newRemoteRestoreHost(t, remoteDir, control)
	_, recovery, err := lifecycle.RestoreRecoverable(
		metadata.AllowResetOfPopulatedTarget(ctx),
		host,
		nil,
		snapshotDir,
		filepath.Join(t.TempDir(), "local-staging-target"),
		nil,
		// newRemoteRestoreHost's blob provider takes struct{} as its
		// config type and hardcodes the bounded test sizes itself, so a
		// non-empty storageConfig.Blob here would fail strict decoding
		// into struct{} rather than reach the store.
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
	)
	require.ErrorIs(t, err, lifecycle.ErrRestoreRollbackPending)
	require.NotNil(t, recovery)
	require.DirExists(t, recovery.BackupDir())
	// The injected provider consumed both failures. The retained handle can
	// retry compensation while its host remains active.
	require.NoError(t, recovery.Rollback(context.Background()))
	_, statErr := os.Stat(recovery.BackupDir())
	require.True(t, os.IsNotExist(statErr))
}

func TestRestoreFailureRollsBackPopulatedRemoteStoresExactly(t *testing.T) {
	t.Parallel()

	snapshotDir := makeRemoteIncomingSnapshot(t)
	t.Run("provider failure", func(t *testing.T) {
		runRemoteRestoreFailureRollback(
			t,
			snapshotDir,
			func(control *remoteBlobRestoreControl) context.Context {
				control.failRestores.Store(1)
				return context.Background()
			},
			"injected remote blob restore failure",
			false,
		)
	})
	t.Run("cancellation after reset", func(t *testing.T) {
		runRemoteRestoreFailureRollback(
			t,
			snapshotDir,
			func(control *remoteBlobRestoreControl) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				control.cancel = cancel
				control.cancelOnRestore.Store(true)
				return ctx
			},
			context.Canceled.Error(),
			false,
		)
	})
	t.Run("rollback failure joins original error", func(t *testing.T) {
		runRemoteRestoreFailureRollback(
			t,
			snapshotDir,
			func(control *remoteBlobRestoreControl) context.Context {
				control.failRestores.Store(2)
				return context.Background()
			},
			"injected remote blob restore failure",
			true,
		)
	})
}

func TestCloudRestoreFailureNeverMutatesActiveBlobNamespace(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteDir := filepath.Join(t.TempDir(), "remote")
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	incoming := newTestDB(t)
	require.NoError(t, incoming.BlockCreate(testBlock(1, 0x99), nil))
	snapshotDir := snapshotTestDir(t, "incoming")
	_, err := lifecycle.Snapshot(
		ctx,
		incoming,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)
	manifest.BlobPlugin = "s3"
	manifest.MetadataPlugin = remoteMetadataProviderName
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))

	control := &remoteBlobRestoreControl{}
	// Cleanup must reset the isolated namespace without restoring into the
	// active namespace.
	control.failRestores.Store(2)
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, control, "s3", true,
	)
	_, err = lifecycle.RestoreValidated(
		metadata.AllowResetOfPopulatedTarget(ctx),
		host,
		nil,
		snapshotDir,
		filepath.Join(t.TempDir(), "target"),
		nil,
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
	)
	require.ErrorIs(t, err, errInjectedRemoteBlobRestore)
	require.NotErrorIs(t, err, lifecycle.ErrRestoreRollbackPending)
	require.Equal(t, int32(1), control.failRestores.Load())

	restored := openRemoteTestDatabase(t, remoteDir)
	require.Equal(t, originalBlobs, readBlobContents(t, restored.db))
	block, err := restored.db.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.Equal(t, testBlock(1, 0x11).Hash, block.Hash)
	restored.close(t)
}

func makeCloudRestoreSnapshot(
	t *testing.T,
	fill byte,
) (string, map[string][]byte) {
	t.Helper()
	db := newTestDB(t)
	require.NoError(t, db.BlockCreate(testBlock(1, fill), nil))
	blobs := readBlobContents(t, db)
	dir := snapshotTestDir(t, "snapshot")
	_, err := lifecycle.Snapshot(
		context.Background(),
		db,
		dir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(dir)
	require.NoError(t, err)
	manifest.BlobPlugin = "s3"
	manifest.MetadataPlugin = remoteMetadataProviderName
	require.NoError(t, lifecycle.WriteManifest(dir, manifest))
	return dir, blobs
}

func TestCloudRestoreCommitReclaimsSupersededNamespaces(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	oldNamespace := strings.Repeat("1", 32)
	require.NoError(t, blob.WriteNamespace(activeDir, oldNamespace))
	original := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)
	oldChunks := filepath.Join(
		remoteDir,
		"blob",
		oldNamespace,
		".immutable-files",
	)
	require.NoError(t, os.MkdirAll(oldChunks, 0o755))
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(oldChunks, "00000.chunk"),
			[]byte("retired chunk"),
			0o600,
		),
	)

	firstSnapshot, firstBlobs := makeCloudRestoreSnapshot(t, 0x55)
	firstTarget := filepath.Join(t.TempDir(), "first")
	firstHost := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, firstRecovery, err := lifecycle.RestoreRecoverable(
		ctx,
		firstHost,
		nil,
		firstSnapshot,
		firstTarget,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	firstNamespace, err := blob.ReadNamespace(firstTarget)
	require.NoError(t, err)
	require.NotEqual(t, oldNamespace, firstNamespace)
	require.Equal(
		t,
		originalBlobs,
		readRemoteBlobNamespace(t, remoteDir, oldNamespace),
	)
	require.Equal(
		t,
		firstBlobs,
		readRemoteBlobNamespace(t, remoteDir, firstNamespace),
	)
	require.NoError(t, firstRecovery.Commit())
	require.Empty(t, readRemoteBlobNamespace(t, remoteDir, oldNamespace))
	require.Empty(
		t,
		chunkDirDigests(t, oldChunks),
		"retiring a namespace must reclaim its ImmutableDB files",
	)

	secondSnapshot, secondBlobs := makeCloudRestoreSnapshot(t, 0x77)
	secondTarget := filepath.Join(t.TempDir(), "second")
	secondHost := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, secondRecovery, err := lifecycle.RestoreRecoverable(
		ctx,
		secondHost,
		nil,
		secondSnapshot,
		secondTarget,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: firstTarget,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	secondNamespace, err := blob.ReadNamespace(secondTarget)
	require.NoError(t, err)
	require.NotEqual(t, firstNamespace, secondNamespace)
	require.NoError(t, secondHost.Stop(context.Background()))
	restartHost := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	require.NoError(t, lifecycle.RecoverInterruptedRestore(
		ctx,
		restartHost,
		secondRecovery.BackupDir(),
		secondTarget,
		lifecycle.RestoreStorageConfig{ActiveDataDir: firstTarget},
		true,
	))
	require.Empty(t, readRemoteBlobNamespace(t, remoteDir, firstNamespace))
	require.Equal(
		t,
		secondBlobs,
		readRemoteBlobNamespace(t, remoteDir, secondNamespace),
	)
}

func TestCloudRestoreRetryDisposesFailedCommitRecovery(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	oldNamespace := strings.Repeat("4", 32)
	require.NoError(t, blob.WriteNamespace(activeDir, oldNamespace))
	original := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	original.close(t)

	targetDir := filepath.Join(t.TempDir(), "restore-staging")
	firstSnapshot, _ := makeCloudRestoreSnapshot(t, 0x55)
	control := &remoteBlobRestoreControl{}
	host := newRemoteRestoreHostWithBlobName(t, remoteDir, control, "s3", true)
	_, firstRecovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		firstSnapshot,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	firstNamespace, err := blob.ReadNamespace(targetDir)
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(targetDir))
	require.NoError(t, os.RemoveAll(activeDir))
	require.NoError(t, blob.WriteNamespace(activeDir, firstNamespace))

	control.failResets.Store(1)
	require.Error(t, firstRecovery.Commit())
	require.DirExists(t, firstRecovery.BackupDir())

	secondSnapshot, _ := makeCloudRestoreSnapshot(t, 0x77)
	_, secondRecovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		secondSnapshot,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	require.Empty(t, readRemoteBlobNamespace(t, remoteDir, oldNamespace))
	require.NoError(t, secondRecovery.Commit())
}

func TestCloudRestoreCommitPreservesNewNamespaceAfterLegacyStore(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	require.NoError(t, os.MkdirAll(activeDir, 0o700))
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	legacyBlobs := readBlobContents(t, original.db)
	original.close(t)

	snapshotDir, incomingBlobs := makeCloudRestoreSnapshot(t, 0x66)
	targetDir := filepath.Join(t.TempDir(), "target")
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, recovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	newNamespace, err := blob.ReadNamespace(targetDir)
	require.NoError(t, err)
	require.NoError(t, recovery.Commit())
	require.Equal(t, legacyBlobs, readRemoteBlobNamespace(t, remoteDir, ""))
	require.Equal(
		t,
		incomingBlobs,
		readRemoteBlobNamespace(t, remoteDir, newNamespace),
	)
}

func TestInterruptedCloudRestoreAcceptRequiresOperationMarker(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	oldNamespace := strings.Repeat("2", 32)
	require.NoError(t, blob.WriteNamespace(activeDir, oldNamespace))
	original := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x22), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	snapshotDir, _ := makeCloudRestoreSnapshot(t, 0x99)
	targetDir := filepath.Join(t.TempDir(), "target")
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, recovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	require.NoError(t, host.Stop(context.Background()))

	// A record that no restore of this node wrote has no marker in the
	// active data directory.
	require.NoError(t, os.Remove(
		filepath.Join(activeDir, ".dingo-restore-operation"),
	))
	recoveryHost := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	err = lifecycle.RecoverInterruptedRestore(
		ctx,
		recoveryHost,
		recovery.BackupDir(),
		activeDir,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
		true,
	)
	require.ErrorContains(t, err, "not bound to the active restore operation")
	require.Equal(
		t,
		originalBlobs,
		readRemoteBlobNamespace(t, remoteDir, oldNamespace),
	)
	require.DirExists(t, recovery.BackupDir())
}

func TestInterruptedCloudRestoreCanRecoverOriginalPair(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	oldNamespace := strings.Repeat("2", 32)
	require.NoError(t, blob.WriteNamespace(activeDir, oldNamespace))
	localState := filepath.Join(activeDir, "ledger-state-marker")
	require.NoError(t, os.WriteFile(localState, []byte("original ledger state"), 0o600))
	original := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x22), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	snapshotDir, _ := makeCloudRestoreSnapshot(t, 0x99)
	targetDir := filepath.Join(t.TempDir(), "target")
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, recovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	newNamespace, err := blob.ReadNamespace(targetDir)
	require.NoError(t, err)
	require.NoError(t, host.Stop(context.Background()))

	recoveryHost := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	require.NoError(t, lifecycle.RecoverInterruptedRestore(
		ctx,
		recoveryHost,
		recovery.BackupDir(),
		activeDir,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
		false,
	))
	require.Equal(
		t,
		originalBlobs,
		readRemoteBlobNamespace(t, remoteDir, oldNamespace),
	)
	require.Empty(t, readRemoteBlobNamespace(t, remoteDir, newNamespace))
	state, err := os.ReadFile(localState)
	require.NoError(t, err)
	require.Equal(t, []byte("original ledger state"), state)
	restored := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	block, err := restored.db.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.Equal(t, testBlock(1, 0x22).Hash, block.Hash)
	restored.close(t)
}

func TestCloudRestoreRollbackReactivatesOriginalNamespace(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	oldNamespace := strings.Repeat("3", 32)
	require.NoError(t, blob.WriteNamespace(activeDir, oldNamespace))
	original := openRemoteTestDatabaseInNamespace(t, remoteDir, oldNamespace)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x33), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	snapshotDir, _ := makeCloudRestoreSnapshot(t, 0xaa)
	targetDir := filepath.Join(t.TempDir(), "target")
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, recovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	require.NoError(t, recovery.Rollback(context.Background()))
	restoredNamespace, err := blob.ReadNamespace(targetDir)
	require.NoError(t, err)
	require.Equal(t, oldNamespace, restoredNamespace)
	require.Equal(
		t,
		originalBlobs,
		readRemoteBlobNamespace(t, remoteDir, restoredNamespace),
	)
	restored := openRemoteTestDatabaseInNamespace(
		t,
		remoteDir,
		restoredNamespace,
	)
	block, err := restored.db.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.Equal(t, testBlock(1, 0x33).Hash, block.Hash)
	restored.close(t)
}

func TestCloudRestoreRollbackRecreatesAbsentLegacyTarget(t *testing.T) {
	t.Parallel()

	ctx := metadata.AllowResetOfPopulatedTarget(context.Background())
	remoteDir := filepath.Join(t.TempDir(), "remote")
	activeDir := filepath.Join(t.TempDir(), "active")
	require.NoError(t, os.MkdirAll(activeDir, 0o700))
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x44), nil))
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	snapshotDir, _ := makeCloudRestoreSnapshot(t, 0xbb)
	targetDir := filepath.Join(t.TempDir(), "target")
	host := newRemoteRestoreHostWithBlobName(
		t, remoteDir, &remoteBlobRestoreControl{}, "s3", true,
	)
	_, recovery, err := lifecycle.RestoreRecoverable(
		ctx,
		host,
		nil,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			ActiveDataDir: activeDir,
		}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(targetDir))
	require.NoError(t, recovery.Rollback(context.Background()))
	require.DirExists(t, targetDir)
	restoredNamespace, err := blob.ReadNamespace(targetDir)
	require.NoError(t, err)
	require.Empty(t, restoredNamespace)
	require.Equal(t, originalBlobs, readRemoteBlobNamespace(t, remoteDir, ""))
}

func TestInterruptedRestoreRejectsOversizedRecoveryRecord(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "recovery.json"),
		bytes.Repeat([]byte{'x'}, 4097),
		0o600,
	))
	err := lifecycle.RecoverInterruptedRestore(
		context.Background(),
		plugin.NewHost(),
		dir,
		t.TempDir(),
		lifecycle.RestoreStorageConfig{},
		false,
	)
	require.ErrorContains(t, err, "exceeds 4096 bytes")
}

func TestInterruptedRestoreRemovesRecoveryWithoutRecord(t *testing.T) {
	t.Parallel()
	recoveryDir := filepath.Join(t.TempDir(), "recovery")
	require.NoError(t, os.MkdirAll(recoveryDir, 0o700))
	require.NoError(t, lifecycle.RecoverInterruptedRestore(
		context.Background(),
		plugin.NewHost(),
		recoveryDir,
		t.TempDir(),
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
		true,
	))
	require.NoDirExists(t, recoveryDir)
}

func TestRestoreSuccessfulRemoteReplacementRemainsRecoverableUntilCommit(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	remoteDir := filepath.Join(t.TempDir(), "remote")
	original := openRemoteTestDatabase(t, remoteDir)
	require.NoError(t, original.db.BlockCreate(testBlock(1, 0x11), nil))
	require.NoError(t, original.db.BlockCreate(testBlock(2, 0x22), nil))
	originalTip, err := original.db.GetTip(nil)
	require.NoError(t, err)
	originalGates, err := original.db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	originalBlobs := readBlobContents(t, original.db)
	original.close(t)

	incoming := newTestDB(t)
	require.NoError(t, incoming.BlockCreate(testBlock(1, 0x99), nil))
	incomingBlobs := readBlobContents(t, incoming)
	incomingTip, err := incoming.GetTip(nil)
	require.NoError(t, err)
	snapshotDir := snapshotTestDir(t, "incoming")
	_, err = lifecycle.Snapshot(
		ctx,
		incoming,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)
	manifest.BlobPlugin = remoteBlobProviderName
	manifest.MetadataPlugin = remoteMetadataProviderName
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))

	control := &remoteBlobRestoreControl{}
	host := newRemoteRestoreHost(t, remoteDir, control)
	_, recovery, err := lifecycle.RestoreRecoverable(
		metadata.AllowResetOfPopulatedTarget(ctx),
		host,
		nil,
		snapshotDir,
		filepath.Join(t.TempDir(), "local-staging-target"),
		nil,
		// newRemoteRestoreHost's blob provider takes struct{} as its
		// config type and hardcodes the bounded test sizes itself, so a
		// non-empty storageConfig.Blob here would fail strict decoding
		// into struct{} rather than reach the store.
		lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
	)
	require.NoError(t, err)

	restored := openRemoteTestDatabase(t, remoteDir)
	restoredTip, err := restored.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, incomingTip, restoredTip)
	require.Equal(t, incomingBlobs, readBlobContents(t, restored.db))
	block, err := restored.db.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.Equal(t, testBlock(1, 0x99).Hash, block.Hash)
	_, err = restored.db.BlockByIndex(2, nil)
	require.Error(t, err)
	restored.close(t)

	// Node.Restore keeps this recovery handle until its local directory swap
	// and reinitialization also succeed. A later failure at either boundary
	// must still be able to restore the exact original external pair.
	require.NoError(t, recovery.Rollback(context.Background()))
	rolledBack := openRemoteTestDatabase(t, remoteDir)
	rolledBackTip, err := rolledBack.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, originalTip, rolledBackTip)
	rolledBackGates, err := rolledBack.db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, originalGates, rolledBackGates)
	require.Equal(t, originalBlobs, readBlobContents(t, rolledBack.db))
	for _, id := range []uint64{1, 2} {
		_, err := rolledBack.db.BlockByIndex(id, nil)
		require.NoError(t, err)
	}
	rolledBack.close(t)
}

func TestLegacyAPIRestoreServerMetadata(t *testing.T) {
	t.Parallel()
	ctx := metadata.AllowResetOfPopulatedTarget(t.Context())
	const stateKey = "legacy-api-restore-probe"
	// A v0.94.2 API-mode database, whose snapshot carries its metadata store.
	source, err := dbtest.NewReleasedDatabase(t, &database.Config{
		DataDir: t.TempDir(), StorageMode: "api",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(source) })
	require.NoError(t, source.SetSyncState(stateKey, "restored API", nil))
	snapshotDir := snapshotTestDir(t, "legacy-api")
	_, err = lifecycle.Snapshot(
		ctx, source, snapshotDir, lifecycle.TriggerManual, "test", "badger", "sqlite",
	)
	require.NoError(t, err)
	manifest, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)
	manifest.MetadataPlugin = "postgres"
	manifest.BlobPlugin = remoteBlobProviderName
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))

	for name, interrupted := range map[string]bool{
		"adoption failure": false, "interrupted after staging": true,
	} {
		t.Run(name, func(t *testing.T) {
			remoteDir := t.TempDir()
			host := newRemoteRestoreHost(t, remoteDir, &remoteBlobRestoreControl{})
			registerRemoteRestoreMetadata(t, host, "postgres", remoteDir)
			meta := func(core bool) metadata.MetadataStore {
				t.Helper()
				mode := "api"
				if core {
					mode = "core"
				}
				store, err := plugin.Resolve[metadata.MetadataStore](
					ctx, host, plugin.CapabilityStorageMetadata, "postgres", nil,
					metadata.ProviderDependencies{CoreNamespace: core, StorageMode: mode},
				)
				require.NoError(t, err)
				return store
			}
			stop := func() {
				t.Helper()
				require.NoError(t, host.StopCapability(ctx, plugin.CapabilityStorageMetadata))
			}
			require.NoError(t, meta(false).SetSyncState(stateKey, "original API", nil))
			require.NoError(t, meta(true).SetSyncState(stateKey, "original core", nil))
			stop()

			adoptFailed := errors.New("adoption interrupted after updating both stores")
			activeDir := testutil.OwnerOnlyTempDir(t)
			_, recovery, err := lifecycle.RestoreRecoverable(
				ctx, host, nil, snapshotDir, filepath.Join(t.TempDir(), "staging"),
				nil,
				lifecycle.RestoreStorageConfig{
					ActiveDataDir: activeDir,
					AdoptLegacyAPI: func(context.Context, string) error {
						state, err := meta(false).GetSyncState(stateKey, nil)
						require.NoError(t, err)
						require.Equal(t, "restored API", state)
						core := meta(true)
						state, err = core.GetSyncState(stateKey, nil)
						require.NoError(t, err)
						require.Empty(t, state)
						require.NoError(t, core.SetSyncState(stateKey, "restored core", nil))
						stop()
						if !interrupted {
							return adoptFailed
						}
						return nil
					},
				}, // restoreconfig:zero-value-required
			)
			if interrupted {
				require.NoError(t, err)
				require.NotNil(t, recovery)
				require.NoError(t, host.Stop(ctx))
				recoveryHost := newRemoteRestoreHost(t, remoteDir, &remoteBlobRestoreControl{})
				registerRemoteRestoreMetadata(t, recoveryHost, "postgres", remoteDir)
				require.NoError(t, lifecycle.RecoverInterruptedRestore(
					ctx, recoveryHost, recovery.BackupDir(), activeDir,
					lifecycle.RestoreStorageConfig{ActiveDataDir: activeDir}, false,
				))
				host = recoveryHost
			} else {
				require.ErrorIs(t, err, adoptFailed)
				require.NotErrorIs(t, err, lifecycle.ErrRestoreRollbackPending)
			}
			state, err := meta(false).GetSyncState(stateKey, nil)
			require.NoError(t, err)
			require.Equal(t, "original API", state)
			state, err = meta(true).GetSyncState(stateKey, nil)
			require.NoError(t, err)
			require.Equal(t, "original core", state)
			stop()
		})
	}
	t.Run("offline preflights the core database before restoring API rows", func(t *testing.T) {
		remoteDir := t.TempDir()
		host := newRemoteRestoreHost(t, remoteDir, &remoteBlobRestoreControl{})
		registerRemoteRestoreMetadata(t, host, "postgres", remoteDir)
		resolve := func(core bool) metadata.MetadataStore {
			t.Helper()
			store, err := plugin.Resolve[metadata.MetadataStore](
				t.Context(), host, plugin.CapabilityStorageMetadata, "postgres", nil,
				metadata.ProviderDependencies{CoreNamespace: core},
			)
			require.NoError(t, err)
			return store
		}
		offline := lifecycle.RestoreStorageConfig{DeferLegacyServerAdoption: true}
		validate := func(m lifecycle.Manifest) error {
			return offline.CheckCompatibility(
				m, remoteBlobProviderName, "postgres", "core", manifest.Network,
				map[string]string{"indexer_layout": "split"},
			)
		}
		target := filepath.Join(testutil.OwnerOnlyTempDir(t), "offline")
		core := resolve(true)
		require.NoError(t, core.SetSyncState(stateKey, "original core", nil))
		require.NoError(t, host.StopCapability(t.Context(), plugin.CapabilityStorageMetadata))
		_, err := lifecycle.RestoreValidated(
			t.Context(), host, nil, snapshotDir, target, validate,
			offline, // restoreconfig:zero-value-required
		)
		require.ErrorContains(t, err, "server restore target already has data")
		require.NoDirExists(t, target)
		got, err := resolve(false).GetSyncState(stateKey, nil)
		require.NoError(t, err)
		require.Empty(t, got, "offline preflight must precede API restore")
		core = resolve(true)
		got, err = core.GetSyncState(stateKey, nil)
		require.NoError(t, err)
		require.Equal(t, "original core", got)
		require.NoError(t, core.DeleteSyncState(stateKey, nil))
		require.NoError(t, host.StopCapability(t.Context(), plugin.CapabilityStorageMetadata))

		_, err = lifecycle.RestoreValidated(
			t.Context(), host, nil, snapshotDir, target, validate,
			offline, // restoreconfig:zero-value-required
		)
		require.NoError(t, err)
		got, err = resolve(false).GetSyncState(stateKey, nil)
		require.NoError(t, err)
		require.Equal(t, "restored API", got)
		got, err = resolve(true).GetSyncState(stateKey, nil)
		require.NoError(t, err)
		require.Empty(t, got, "startup fills the derived core database")
	})
}

// restoreStorageConfigAllowBareMarker exempts a call site from
// TestRestoreCallSitesUseBoundedBadgerConfig. A same-line trailing comment
// bearing this marker documents why passing the zero-value
// RestoreStorageConfig{} there is deliberate -- e.g. the target host's blob
// provider takes a struct{} config and would fail strict decoding of any
// non-empty map -- rather than the unbounded-default oversight this test
// otherwise guards against.
const restoreStorageConfigAllowBareMarker = "restoreconfig:zero-value-required"

// restoreFuncNames are lifecycle's exported entry points whose final
// parameter is a RestoreStorageConfig (see restore.go). Passing one without
// Blob to any of them resolves the blob plugin with a nil provider config,
// which for badger means the production 1 GiB
// value log / 128 MiB memtable defaults -- badger maps the value log at
// twice that, so 2 GiB is really reserved the moment the store opens. On
// Windows that reservation is not sparse, and it is real for as long as
// Restore holds the store open; enough concurrent test restores exhaust a CI
// runner's disk. testutil.BadgerBlobConfig and dbtest.NewDatabase already
// guard every other on-disk test store in this repository against exactly
// this; this test extends that guard to lifecycle.RestoreValidated's callers.
var restoreFuncNames = map[string]bool{
	"RestoreValidated":   true,
	"RestoreRecoverable": true,
}

// TestSnapshotRestoreRoundTrip verifies that a snapshotted database
// restores into a fresh directory with the same blocks and tip.
func TestSnapshotRestoreRoundTrip(t *testing.T) {
	t.Parallel()

	src := newTestDB(t)
	require.NoError(t, src.BlockCreate(testBlock(1, 0x01), nil))
	require.NoError(t, src.BlockCreate(testBlock(2, 0x02), nil))
	require.NoError(t, src.EnforceNodeSettings(context.Background(),
		nodesettings.Values{"history_expiry_active": nodesettings.LatchOn},
	))

	snapshotDir := snapshotTestDir(t, "snap1")
	snapMan, err := lifecycle.Snapshot(
		context.Background(),
		src,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)

	targetDir := filepath.Join(t.TempDir(), "restored")
	restoreMan, err := lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.NoError(t, err)
	require.Equal(t, snapMan.TipSlot, restoreMan.TipSlot)

	// Reopen the restored data dir like a normal node startup would and
	// confirm the blocks and the node settings survived the round trip.
	restored, err := dbtest.NewDatabase(t, &database.Config{DataDir: targetDir})
	require.NoError(t, err)
	gates, err := restored.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, nodesettings.LatchOn, gates["history_expiry_active"])

	block1, err := restored.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), block1.ID)
	block2, err := restored.BlockByIndex(2, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2), block2.ID)
}

func TestRestoreRebuildsDeferredIndexes(t *testing.T) {
	t.Parallel()

	src, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	manager, ok := src.Metadata().(metadata.DeferredIndexManager)
	require.True(t, ok)
	require.NoError(t, manager.DropDeferredIndexes())

	snapshotDir := snapshotTestDir(t, "snapshot")
	_, err = lifecycle.Snapshot(
		context.Background(),
		src,
		snapshotDir,
		lifecycle.TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err = lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.NoError(t, err)

	restored, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: targetDir})
	require.NoError(t, err)
	raw, err := dbtest.RawSQLiteMetadata(t, restored)
	require.NoError(t, err)
	for _, index := range []string{
		"idx_utxo_spend_spender_tx_id",
		dbtest.LazyManifestIndex(t),
	} {
		require.True(t, dbtest.MetadataIndexExists(t, raw, index), index)
	}
}

// TestRestoreRefusesNonEmptyTargetDirectory verifies that RestoreValidated errors
// when the target directory already contains a file.
func TestRestoreRefusesNonEmptyTargetDirectory(t *testing.T) {
	t.Parallel()

	snapshotDir := copyOneBlockSnapshot(t)

	// Target dir already has a file in it.
	targetDir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(targetDir, "existing.txt"), []byte("data"), 0o644,
	))

	_, err := lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.Error(t, err)
}

// TestRestoreRejectsConfiguredDataDirOverrideWithoutTouchingTarget guards a
// real gap: restore always resolved its blob/metadata plugins with a nil
// provider config, silently ignoring a caller's configured per-plugin
// "dataDir" override (plugin.Selection.Config) -- meaning a restore could
// write into targetDataDir's own staging directory while a real subsequent
// startup, which does honor that override, opens a completely different
// directory and sees the old or empty database there instead. Now that
// storageConfig is propagated, such an override must be refused outright
// (not silently honored either, since doing so would write outside the
// staging directory this package's atomic-rename interruption safety
// depends on) -- and, like every other RestoreValidated rejection, before
// targetDataDir is touched at all.
func TestRestoreRejectsConfiguredDataDirOverrideWithoutTouchingTarget(
	t *testing.T,
) {
	t.Parallel()

	snapshotDir := copyOneBlockSnapshot(t)

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err := lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			Blob: map[string]any{"dataDir": "/some/other/configured/path"},
		},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dataDir override")

	_, statErr := os.Stat(targetDir)
	require.True(
		t, os.IsNotExist(statErr),
		"targetDataDir must be untouched when a dataDir override is rejected",
	)
}

func TestRestoreRejectsNonStringDataDirOverride(t *testing.T) {
	t.Parallel()

	snapshotDir := copyOneBlockSnapshot(t)

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err := lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{
			Blob:     testutil.BadgerBlobConfig(),
			Metadata: map[string]any{"dataDir": 42},
		},
	)
	require.ErrorContains(t, err, "non-string metadata provider dataDir")
	require.NoDirExists(t, targetDir)
}

// TestRestoreValidatedRejectsPluginMismatchWithoutTouchingTarget exercises
// the actual restore call site a plugin mismatch is meant to protect:
// internal/dblifecycle.Service.Restore passes a validate func (calling
// CheckPluginMatch/CheckCompatibility) into lifecycle.RestoreValidated,
// which — per RestoreValidated's own doc comment — must run that check
// before targetDataDir is examined or modified. The test checks that the
// plugin mismatch aborts the restore before targetDir is created.
func TestRestoreValidatedRejectsPluginMismatchWithoutTouchingTarget(
	t *testing.T,
) {
	t.Parallel()

	snapshotDir := copyOneBlockSnapshot(t)

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err := lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		func(m lifecycle.Manifest) error {
			return m.CheckPluginMatch("gcs", "sqlite")
		},
		lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.Error(t, err)

	_, statErr := os.Stat(targetDir)
	require.Truef(
		t, os.IsNotExist(statErr),
		"a rejected validate hook must run before targetDir is created, "+
			"got stat error: %v", statErr,
	)
}

// TestRestoreRejectsMismatchedTipBlockNumber verifies that
// validateRestoredDatabase's post-restore tip check compares
// TipBlockNumber, not just slot/hash, against the restored database's
// actual tip. The manifest's checksum is recomputed over the tampered
// content (via WriteManifest), so this is not caught as a corrupted file —
// only comparing block number as well as slot/hash catches a restored
// database whose recorded chain height disagrees with its own tip point.
func TestRestoreRejectsMismatchedTipBlockNumber(t *testing.T) {
	t.Parallel()

	snapshotDir := copyOneBlockSnapshot(t)
	m, err := lifecycle.ReadManifest(snapshotDir)
	require.NoError(t, err)

	m.TipBlockNumber++
	require.NoError(t, lifecycle.WriteManifest(snapshotDir, m))

	targetDir := filepath.Join(t.TempDir(), "restored")
	_, err = lifecycle.RestoreValidated(
		context.Background(),
		newTestStorageHost(t),
		testDestinationRegistry,
		snapshotDir,
		targetDir,
		nil,
		lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not match manifest tip")
}

// manifestOnlyCloudDestination implements CloudManifestFetcher but fails
// UploadDir/DownloadFiles outright -- used to prove a caller went through
// the lightweight FetchManifest path and never attempted a full
// directory download at all, rather than merely happening to succeed
// either way.
type manifestOnlyCloudDestination struct {
	manifest lifecycle.Manifest
}

func (d *manifestOnlyCloudDestination) UploadDir(
	context.Context,
	string,
) error {
	return errors.New(
		"manifestOnlyCloudDestination: UploadDir must never be called",
	)
}

func (d *manifestOnlyCloudDestination) DownloadFiles(
	context.Context,
	string,
	[]lifecycle.DownloadFile,
) error {
	return errors.New(
		"manifestOnlyCloudDestination: DownloadFiles must never be called",
	)
}

func (d *manifestOnlyCloudDestination) FetchManifest(
	context.Context,
) (lifecycle.Manifest, error) {
	return d.manifest, nil
}

func (d *manifestOnlyCloudDestination) FetchManifestWithOptions(
	_ context.Context,
	opts ...lifecycle.ManifestOption,
) (lifecycle.Manifest, error) {
	if err := d.manifest.Authenticate(opts...); err != nil {
		return lifecycle.Manifest{}, err
	}
	return d.manifest, nil
}

var (
	_ lifecycle.CloudManifestFetcher             = &manifestOnlyCloudDestination{}
	_ lifecycle.ConfigurableCloudManifestFetcher = &manifestOnlyCloudDestination{}
)

// Registered directly on the package's shared testDestinationRegistry
// (defined in destination_test.go) — package-level var initializers all
// complete before any init() runs, regardless of which file they're in, so
// referencing it here is safe.
func init() {
	testDestinationRegistry.Register(
		"faketest-manifestonly",
		func(*url.URL) (lifecycle.CloudDestination, error) {
			return &manifestOnlyCloudDestination{
				manifest: manifestOnlyFixture,
			}, nil
		},
	)
}

var manifestOnlyFixture = lifecycle.Manifest{
	BlobPlugin:     "badger",
	MetadataPlugin: "sqlite",
}

// TestPeekManifestUsesLightweightCloudFetchWithoutDownloading guards
// against a real gap: PeekManifest used to always go
// through the full download-based resolveManifest path, even for a
// cloud snapshotDir whose destination type supports fetching just the
// one manifest.json object via CloudManifestFetcher -- downloading the
// (possibly very large) blob/metadata backups alongside it just to read
// its manifest. This uses a destination whose UploadDir/DownloadFiles both
// fail outright, so this test only passes if PeekManifest actually took
// the lightweight FetchCloudManifest path and never called DownloadFiles
// at all.
func TestPeekManifestUsesLightweightCloudFetchWithoutDownloading(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "prefix")
	require.NoError(t, os.Mkdir(dir, 0o700))
	fixture := manifestOnlyFixture
	require.NoError(t, lifecycle.WriteManifest(
		dir, fixture, lifecycle.WithManifestKey(testTrustKey),
	))
	fixture, err := lifecycle.ReadManifest(dir)
	require.NoError(t, err)
	registry := lifecycle.NewDestinationRegistry()
	registry.Register(
		"faketest-manifestonly-authenticated",
		func(*url.URL) (lifecycle.CloudDestination, error) {
			return &manifestOnlyCloudDestination{manifest: fixture}, nil
		},
	)

	m, err := lifecycle.PeekManifest(
		context.Background(),
		registry,
		"faketest-manifestonly-authenticated://bucket/prefix",
		lifecycle.WithManifestKey(testTrustKey),
	)
	require.NoError(t, err)
	require.Equal(t, fixture, m)
}

// noManifestFetcherCloudDestination forwards to a real fakeCloudDestination
// for UploadDir/DownloadFiles but deliberately does not embed it or expose a
// FetchManifest method of its own -- unlike this package's "faketest"
// scheme, whose fakeCloudDestination DOES implement CloudManifestFetcher.
// A test resolving a destination through THIS wrapper's scheme instead
// therefore cannot silently take PeekManifest's lightweight
// FetchCloudManifest path (see TestPeekManifestUsesLightweightCloudFetch
// WithoutDownloading): the type assertion for CloudManifestFetcher
// genuinely fails, forcing the full-download resolveManifest fallback the
// test below claims to cover.
type noManifestFetcherCloudDestination struct {
	inner *fakeCloudDestination
}

func (d *noManifestFetcherCloudDestination) UploadDir(
	ctx context.Context,
	localDir string,
) error {
	return d.inner.UploadDir(ctx, localDir)
}

func (d *noManifestFetcherCloudDestination) DownloadFiles(
	ctx context.Context,
	localDir string,
	files []lifecycle.DownloadFile,
) error {
	return d.inner.DownloadFiles(ctx, localDir, files)
}

var _ lifecycle.CloudDestination = &noManifestFetcherCloudDestination{}

// Registered directly on the package's shared testDestinationRegistry, the
// same way manifestOnlyCloudDestination's scheme is above -- resolved
// under the same fakeCloudDir backing directory as "faketest" itself, so
// setFakeCloudBackingDir still applies.
func init() {
	testDestinationRegistry.Register(
		"faketest-nomanifestfetcher",
		func(uri *url.URL) (lifecycle.CloudDestination, error) {
			fakeCloudMu.Lock()
			base := fakeCloudDir
			fakeCloudMu.Unlock()
			if base == "" {
				// A resolution with no backing directory set would
				// filepath.Join against "" and write the URI path
				// relative to the package directory. Fail instead: the
				// only way to get here is a resolution that outlived the
				// test that set the fixture, and that should error,
				// not leave files in the checkout.
				return nil, errors.New(
					"faketest-nomanifestfetcher: no backing directory set for this test",
				)
			}
			return &noManifestFetcherCloudDestination{
				inner: &fakeCloudDestination{
					dir: filepath.Join(base, strings.TrimPrefix(uri.Path, "/")),
				},
			}, nil
		},
	)
}

// TestPeekManifestFallsBackToDownloadWhenCloudDestinationLacksManifestFetcher
// verifies PeekManifest still works correctly against a cloud destination
// type that does NOT implement CloudManifestFetcher, using
// "faketest-nomanifestfetcher" (a wrapper that deliberately omits
// FetchManifest — see its doc comment) rather than this package's plain
// "faketest" scheme, whose fakeCloudDestination DOES implement
// CloudManifestFetcher and would therefore take the lightweight
// FetchCloudManifest path instead of genuinely exercising this fallback.
func TestPeekManifestFallsBackToDownloadWhenCloudDestinationLacksManifestFetcher(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	require.NoError(t, db.BlockCreate(testBlock(1, 0x01), nil))

	backingDir := t.TempDir()
	setFakeCloudBackingDir(t, backingDir)

	snapshotDir := snapshotTestDir(t, "snap-peek")
	m, err := lifecycle.SnapshotToCloud(
		context.Background(), testDestinationRegistry, db, snapshotDir,
		lifecycle.TriggerManual, "test-version", "badger", "sqlite",
		"faketest-nomanifestfetcher://bucket/prefix",
		"", "",
		lifecycle.WithManifestKey(testTrustKey),
	)
	require.NoError(t, err)

	peeked, err := lifecycle.PeekManifest(
		context.Background(), testDestinationRegistry,
		"faketest-nomanifestfetcher://bucket/prefix/snap-peek",
		lifecycle.WithManifestKey(testTrustKey),
	)
	require.NoError(t, err)
	require.Equal(t, m.CommitTimestamp, peeked.CommitTimestamp)
}

func TestCloudRestorePublishesImmutableChunks(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{"s3", "gcs"} {
		t.Run(provider, func(t *testing.T) {
			ctx := context.Background()
			source := promotedSnapshotDB(t)
			want := chunkDirDigests(t, source.ImmutableDir())
			require.Greater(
				t,
				len(want),
				6,
				"the fixture must span multiple chunks",
			)
			snapshotDir := snapshotTestDir(t, "remote-immutable")
			manifest, err := lifecycle.Snapshot(
				ctx,
				source,
				snapshotDir,
				lifecycle.TriggerManual,
				"test",
				"badger",
				"sqlite",
			)
			require.NoError(t, err)
			manifest.BlobPlugin = provider
			manifest.MetadataPlugin = remoteMetadataProviderName
			require.NoError(t, lifecycle.WriteManifest(snapshotDir, manifest))
			remoteDir := t.TempDir()
			host := newRemoteRestoreHostWithBlobName(
				t,
				remoteDir,
				&remoteBlobRestoreControl{},
				provider,
				true,
			)
			restoredDir := filepath.Join(t.TempDir(), "restored")
			_, err = lifecycle.RestoreValidated(
				ctx,
				host,
				nil,
				snapshotDir,
				restoredDir,
				nil,
				lifecycle.RestoreStorageConfig{}, // restoreconfig:zero-value-required
			)
			require.NoError(t, err)
			namespace, err := blob.ReadNamespace(restoredDir)
			require.NoError(t, err)
			require.NotEmpty(t, namespace)
			remoteChunks := filepath.Join(
				remoteDir,
				"blob",
				namespace,
				".immutable-files",
			)
			require.Equal(t, want, chunkDirDigests(t, remoteChunks))
			local, err := immutable.ListFiles(
				filepath.Join(restoredDir, database.ImmutableDirName),
			)
			require.NoError(t, err)
			require.Len(
				t,
				local,
				3,
				"only the writable tail should remain staged locally",
			)
		})
	}
}
