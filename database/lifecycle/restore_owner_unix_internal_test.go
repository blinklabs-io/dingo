//go:build !windows

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type ownedInfo struct {
	fs.FileInfo
	uid uint32
}

func (i ownedInfo) Sys() any { return &syscall.Stat_t{Uid: i.uid} }

func (ownedInfo) Name() string       { return "entry" }
func (ownedInfo) Size() int64        { return 0 }
func (ownedInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o700 }
func (ownedInfo) ModTime() time.Time { return time.Time{} }
func (ownedInfo) IsDir() bool        { return true }

func TestRestoreEntryOwnershipPredicates(t *testing.T) {
	t.Parallel()

	self := uint32(os.Geteuid())
	foreign := self + 1
	if foreign == 0 {
		foreign = 2
	}
	require.True(t, restoreEntryOwnedByCurrentUser(ownedInfo{uid: self}))
	require.False(t, restoreEntryOwnedByCurrentUser(ownedInfo{uid: foreign}))
	require.NoError(t, requireTrustedRestoreDirOwner("p", ownedInfo{uid: self}))
	require.NoError(t, requireTrustedRestoreDirOwner("p", ownedInfo{uid: 0}))
	require.Error(
		t,
		requireTrustedRestoreDirOwner("p", ownedInfo{uid: foreign}),
	)
}

// presentForeignOwner makes restoreEntryOwner report path as owned by another
// user, which an unprivileged test cannot arrange on disk.
func presentForeignOwner(t *testing.T, path string) {
	t.Helper()
	target, err := os.Lstat(path)
	require.NoError(t, err)
	foreign := uint32(os.Geteuid()) + 1
	if foreign == 0 {
		foreign = 2
	}
	original := restoreEntryOwner
	t.Cleanup(func() { restoreEntryOwner = original })
	restoreEntryOwner = func(info fs.FileInfo) (uint32, bool) {
		if os.SameFile(info, target) {
			return foreign, true
		}
		return original(info)
	}
}

// Not t.Parallel: replaces the package-level restoreEntryOwner seam.
func TestCleanStaleRestoreWorkDirsSkipsForeignEntry(t *testing.T) {
	parent := t.TempDir()
	foreign := filepath.Join(parent, ".dingo-restore-staging-a-foreign")
	own := filepath.Join(parent, ".dingo-restore-staging-b-own")
	for _, dir := range []string{foreign, own} {
		require.NoError(t, os.Mkdir(dir, 0o700))
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, "metadata.sqlite"), []byte("partial"), 0o600,
		))
	}
	// Another user's mode 0700 directory is unreadable to this process.
	require.NoError(t, os.Chmod(foreign, 0))
	t.Cleanup(func() { _ = os.Chmod(foreign, 0o700) })
	presentForeignOwner(t, foreign)

	require.NoError(t, CleanStaleRestoreWorkDirs(parent))

	require.DirExists(t, foreign)
	require.NoError(t, os.Chmod(foreign, 0o700))
	require.FileExists(t, filepath.Join(foreign, "metadata.sqlite"))
	_, err := os.Lstat(own)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Not t.Parallel: replaces the package-level restoreEntryOwner seam.
func TestRemoveRestoreWorkDirRefusesForeignDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data.pre-restore")
	require.NoError(t, os.Mkdir(dir, 0o700))
	content := filepath.Join(dir, "content")
	require.NoError(t, os.WriteFile(content, []byte("kept"), 0o600))
	presentForeignOwner(t, dir)

	err := RemoveRestoreWorkDir(dir)

	require.ErrorContains(t, err, "restore directory ownership")
	require.FileExists(t, content)
}

// Not t.Parallel: replaces the package-level restoreEntryOwner seam.
func TestRecoverInterruptedRestoreRefusesForeignRecoveryDir(t *testing.T) {
	target := filepath.Join(t.TempDir(), "data")
	recoveryDir := RestoreRecoveryDir(target)
	require.NoError(t, os.Mkdir(recoveryDir, 0o700))
	record, err := json.Marshal(restoreRecoveryRecord{
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	recordPath := filepath.Join(recoveryDir, restoreRecoveryFileName)
	require.NoError(t, os.WriteFile(recordPath, record, 0o600))
	presentForeignOwner(t, recoveryDir)

	err = RecoverInterruptedRestore(
		context.Background(),
		nil,
		recoveryDir,
		target,
		RestoreStorageConfig{},
		true,
	)

	require.ErrorContains(t, err, "restore directory ownership")
	require.FileExists(t, recordPath)
}
