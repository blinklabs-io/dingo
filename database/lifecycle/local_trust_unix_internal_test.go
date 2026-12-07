//go:build !windows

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
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// privateSnapshotBase returns a directory whose mode does not depend on the
// process umask, so a group-writable mode in a test is always the one the
// test set.
func privateSnapshotBase(t *testing.T) string {
	t.Helper()
	return testutil.OwnerOnlyTempDir(t)
}

func restoreForTrustTest(
	t *testing.T,
	snapshotDir string,
	opts ...ManifestOption,
) (string, error) {
	t.Helper()
	target := filepath.Join(t.TempDir(), "restored")
	_, err := RestoreValidated(
		context.Background(),
		newRestoreInternalTestHost(t),
		nil,
		snapshotDir,
		target,
		nil,
		RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
		opts...,
	)
	return target, err
}

func TestUnkeyedLocalRestoreRequiresPrivateSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		widen  func(base, snapshotDir string) string
		refuse bool
	}{
		{name: "private", widen: func(string, string) string { return "" }},
		{
			name:   "group-writable directory",
			widen:  func(_, dir string) string { return dir },
			refuse: true,
		},
		{
			name: "group-writable payload",
			widen: func(_, dir string) string {
				return filepath.Join(dir, BlobBackupFileName)
			},
			refuse: true,
		},
		{
			name: "group-writable manifest",
			widen: func(_, dir string) string {
				return filepath.Join(dir, ManifestFileName)
			},
			refuse: true,
		},
		{
			name:   "group-writable ancestor without sticky bit",
			widen:  func(base, _ string) string { return filepath.Join(base, "outer") },
			refuse: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			base := privateSnapshotBase(t)
			dir := filepath.Join(base, "outer", "snap")
			snapshotForTrustTest(t, dir)
			if path := tc.widen(base, dir); path != "" {
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.NoError(t, os.Chmod(path, info.Mode().Perm()|0o020))
			}
			target, err := restoreForTrustTest(t, dir)
			if !tc.refuse {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrSnapshotTrustRequired)
			require.NoDirExists(t, target)
		})
	}
}

func TestUnkeyedLocalRestoreAcceptsStickyAncestor(t *testing.T) {
	t.Parallel()
	base := privateSnapshotBase(t)
	shared := filepath.Join(base, "shared")
	require.NoError(t, os.Mkdir(shared, 0o755))
	require.NoError(t, os.Chmod(shared, 0o777|os.ModeSticky))
	dir := filepath.Join(shared, "snap")
	snapshotForTrustTest(t, dir)
	_, err := restoreForTrustTest(t, dir)
	require.NoError(t, err)
}

func TestUnkeyedLocalRestoreChecksSymlinkTargetAncestors(t *testing.T) {
	t.Parallel()
	base := privateSnapshotBase(t)
	shared := filepath.Join(base, "shared")
	require.NoError(t, os.Mkdir(shared, 0o755))
	require.NoError(t, os.Chmod(shared, 0o775))
	real := filepath.Join(shared, "real")
	require.NoError(t, os.Mkdir(real, 0o755))
	link := filepath.Join(base, "link")
	require.NoError(t, os.Symlink(real, link))
	require.NoError(t, os.Chmod(shared, 0o755))
	dir := filepath.Join(link, "snap")
	snapshotForTrustTest(t, dir)
	require.NoError(t, os.Chmod(shared, 0o775))

	target, err := restoreForTrustTest(t, dir)
	require.ErrorIs(t, err, ErrSnapshotTrustRequired)
	require.NoDirExists(t, target)
}

func TestKeyedLocalRestoreIgnoresSnapshotPermissions(t *testing.T) {
	t.Parallel()
	base := privateSnapshotBase(t)
	dir := filepath.Join(base, "snap")
	snapshotForTrustTest(t, dir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, os.Chmod(base, 0o775))
	require.NoError(t, os.Chmod(dir, 0o775))
	require.NoError(t, os.Chmod(filepath.Join(dir, BlobBackupFileName), 0o664))

	_, err := restoreForTrustTest(t, dir, WithManifestKey(catalogTestTrustKey))
	require.NoError(t, err)
}

func TestSnapshotRefusesGroupWritableParent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		parent func(base string) string
	}{
		{name: "existing parent", parent: func(base string) string { return base }},
		{
			name:   "parent created below writable ancestor",
			parent: func(base string) string { return filepath.Join(base, "new") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			base := privateSnapshotBase(t)
			require.NoError(t, os.Chmod(base, 0o775))
			parent := tc.parent(base)
			db := newRestoreInternalTestDB(t)
			require.NoError(t, db.BlockCreate(newRestoreInternalTestBlock(), nil))
			_, err := Snapshot(
				context.Background(), db, filepath.Join(parent, "snap"),
				TriggerManual, "test", "badger", "sqlite",
			)
			require.ErrorContains(t, err, "writable by group or other without the sticky bit")
			require.NoDirExists(t, filepath.Join(parent, "snap"))
			if parent != base {
				require.NoDirExists(t, parent)
			}
		})
	}
}

type observedSnapshotMetadata struct {
	metadata.MetadataStore
	path *string
}

func (s observedSnapshotMetadata) BackupTo(
	ctx context.Context,
	dst string,
) error {
	if err := s.MetadataStore.(metadata.Backuper).BackupTo(ctx, dst); err != nil {
		return err
	}
	*s.path = dst
	return nil
}

func TestSnapshotStagesMetadataBesideSnapshot(t *testing.T) {
	t.Parallel()
	base := privateSnapshotBase(t)
	dir := filepath.Join(base, "snap")
	var stagePath string
	db, err := dbtest.NewDatabaseWithMetadataWrapper(
		t, dbtest.Options{Config: &database.Config{
			DataDir: t.TempDir(), Role: database.RoleReleased,
		}},
		func(store metadata.MetadataStore) metadata.MetadataStore {
			return observedSnapshotMetadata{
				MetadataStore: store,
				path:          &stagePath,
			}
		},
	)
	require.NoError(t, err)
	require.NoError(t, db.BlockCreate(newRestoreInternalTestBlock(), nil))
	_, err = Snapshot(
		t.Context(),
		db,
		dir,
		TriggerManual,
		"test",
		"badger",
		"sqlite",
	)
	require.NoError(t, err)
	require.Equal(t, MetadataBackupFileName, filepath.Base(stagePath))
	stageDir := filepath.Dir(stagePath)
	require.Equal(t, base, filepath.Dir(stageDir),
		"metadata backup was not staged beside the snapshot")
	require.NoDirExists(t, stageDir)
	entries, err := os.ReadDir(base)
	require.NoError(t, err)
	require.Len(t, entries, 1, "metadata staging directory was left behind")
	_, err = ReadManifest(dir)
	require.NoError(t, err)
}

func TestSnapshotDirectoryReplacedLeavesReplacementUntouched(t *testing.T) {
	t.Parallel()
	base := privateSnapshotBase(t)
	dir := filepath.Join(base, "snap")
	moved := dir + ".moved"
	sentinel := filepath.Join(dir, "sentinel")
	replaced := false
	beforeFinalization := func(*manifestConfig) {
		if replaced {
			return
		}
		// Snapshot applies the options first at setup and then again after
		// persisting its payloads, when resolving the optional Indexer backup.
		info, err := os.Stat(filepath.Join(dir, BlobBackupFileName))
		if os.IsNotExist(err) {
			return
		}
		require.NoError(t, err)
		if info.Size() == 0 {
			return
		}
		require.NoError(t, os.Rename(dir, moved))
		require.NoError(t, os.Mkdir(dir, 0o755))
		require.NoError(t, os.WriteFile(sentinel, []byte("x"), 0o600))
		replaced = true
	}
	db := newRestoreInternalTestDB(t)
	require.NoError(t, db.BlockCreate(newRestoreInternalTestBlock(), nil))
	_, err := Snapshot(
		t.Context(), db, dir,
		TriggerManual, "test", "badger", "sqlite", beforeFinalization,
	)
	require.True(t, replaced)
	require.ErrorIs(t, err, ErrSnapshotDirectoryReplaced)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "replacement directory was modified")
	require.Equal(t, "sentinel", entries[0].Name())
	movedEntries, err := os.ReadDir(moved)
	require.NoError(t, err)
	require.Empty(t, movedEntries, "opened snapshot directory was not emptied")
}

// A setgid directory group-writable by the process's own effective or
// supplementary group is still shared: every other member of that group can
// rename its entries, and setgid gives none of the sticky bit's protection.
func TestSnapshotAncestorRejectsSharedGroupDirectory(t *testing.T) {
	t.Parallel()
	gids := []int{os.Getegid()}
	groups, err := os.Getgroups()
	require.NoError(t, err)
	for _, g := range groups {
		if g != gids[0] {
			gids = append(gids, g)
			break
		}
	}
	for _, gid := range gids {
		t.Run(strconv.Itoa(gid), func(t *testing.T) {
			t.Parallel()
			shared := filepath.Join(privateSnapshotBase(t), "shared")
			require.NoError(t, os.Mkdir(shared, 0o700))
			require.NoError(t, os.Chown(shared, -1, gid))
			require.NoError(t, os.Chmod(shared, os.ModeSetgid|0o770))
			err := validateSnapshotAncestorChain(shared)
			require.ErrorContains(
				t, err, "writable by group or other without the sticky bit",
			)
			require.ErrorContains(t, err, "set the sticky bit on it (chmod +t)")
		})
	}
}

// A sticky directory owned by someone else is a shared temporary root that a
// non-release build may trust. A release build must refuse it: its owner could
// still rename the caller's entry.
func TestForeignOwnerAncestorPolicy(t *testing.T) {
	t.Parallel()
	mode := os.ModeDir | os.ModeSticky | 0o777
	require.True(t, foreignOwnerAncestorAllowed(mode, false))
	require.False(t, foreignOwnerAncestorAllowed(mode, true))
}
