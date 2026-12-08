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
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/test/pluginfixture"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func TestExternalBackupDestinationLifecycle(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("the external plugin runtime uses Unix sockets")
	}

	const (
		scheme = "backupfixture"
		base   = scheme + "://bucket/prefix"
		id     = "external-snapshot"
	)
	// Keep the host's runtime directory short enough for a Unix socket path.
	runtimeDir, err := os.MkdirTemp("", "dba")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(runtimeDir)) })
	objects := t.TempDir()
	host := newTestStorageHost(t)
	registry := lifecycle.NewDestinationRegistry()
	require.NoError(t, lifecycle.RegisterExternalDestination(host, scheme))
	require.NoError(t, registry.ResolveExternal(t.Context(), host,
		plugin.Selection{Provider: scheme, Config: map[string]any{
			"command":    pluginfixture.BuildBackup(t),
			"args":       []string{objects},
			"runtimeDir": runtimeDir,
		}},
	))

	db, set := newLedgerSnapshotSource(t)
	dir := snapshotTestDir(t, id)
	opts := []lifecycle.ManifestOption{lifecycle.WithManifestKey(testTrustKey)}
	m, err := lifecycle.SnapshotToCloud(
		t.Context(), registry, db, dir, lifecycle.TriggerManual,
		"test-version", "badger", "sqlite", base, "", "",
		append(opts, lifecycle.WithUtxoSetBackup(set))...,
	)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, lifecycle.ManifestFileName))
	// A partially uploaded snapshot with no manifest does not appear in
	// the catalog. The fixture returns one result per page.
	require.NoError(
		t,
		os.MkdirAll(filepath.Join(objects, "prefix", "another"), 0o700),
	)
	entries, ok, err := lifecycle.ListCloudSnapshots(
		t.Context(),
		registry,
		base,
		opts...)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, entries, 1)
	require.Equal(t, id, entries[0].ID)
	current, err := lifecycle.ReconcileCloudSnapshotCatalogContext(
		t.Context(), filepath.Dir(dir), registry, base, opts...,
	)
	require.NoError(t, err)
	require.True(t, current)
	snapshotURI := lifecycle.JoinCloudURI(base, id)
	manifest, ok, err := lifecycle.FetchCloudManifest(
		t.Context(),
		registry,
		snapshotURI,
		opts...)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, m.Checksum, manifest.Checksum)

	restore := func(ctx context.Context, target string) (lifecycle.Manifest, error) {
		return lifecycle.RestoreValidated(
			ctx, host, registry, snapshotURI, target, nil,
			lifecycle.RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
			opts...,
		)
	}
	restored, err := restore(
		t.Context(),
		filepath.Join(t.TempDir(), "restored"),
	)
	require.NoError(t, err)
	require.Equal(t, m.TipHash, restored.TipHash)

	payload := filepath.Join(
		objects,
		"prefix",
		id,
		lifecycle.BlobBackupFileName,
	)
	require.NoError(t, os.Truncate(payload, m.BlobBytes+1))
	rejected := filepath.Join(t.TempDir(), "rejected")
	_, err = restore(t.Context(), rejected)
	require.ErrorIs(t, err, lifecycle.ErrDownloadTooLarge)
	require.NoDirExists(t, rejected)

	ok, err = lifecycle.DeleteCloudSnapshot(t.Context(), registry, snapshotURI)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = lifecycle.FetchCloudManifest(
		t.Context(),
		registry,
		snapshotURI,
		opts...)
	require.True(t, ok)
	require.ErrorIs(t, err, lifecycle.ErrCloudSnapshotNotFound)
}
