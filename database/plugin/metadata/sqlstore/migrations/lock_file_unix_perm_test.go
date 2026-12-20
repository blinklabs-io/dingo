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

package migrations_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// TestFileLockerTakesAnExistingLockItCannotWrite proves Acquire locks an
// existing lock file the process may read but not write. A kernel with
// fs.protected_regular refuses an O_CREAT open of a file another uid owns in
// a sticky directory whatever its mode, and flock needs only a read-only
// descriptor, so Acquire must not open an existing file with O_CREAT or
// require write access. A second uid cannot be set up unprivileged, so a
// read-only mode stands for the refused open.
func TestFileLockerTakesAnExistingLockItCannotWrite(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root ignores file modes, so the lock file is always writable")
	}

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, os.WriteFile(path, nil, 0o444))

	locker := migrations.NewFileLocker(path)
	release, err := locker.Acquire(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = release() })

	// While the first holder has the flock, a second Acquire must wait.
	waitCtx, cancel := context.WithTimeout(
		t.Context(),
		100*time.Millisecond,
	)
	defer cancel()
	_, err = locker.Acquire(waitCtx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	require.NoError(t, release())

	again, err := locker.Acquire(t.Context(), nil)
	require.NoError(t, err)
	require.NoError(t, again())
}

// TestFileLockerCreatesAbsentLock proves Acquire creates a lock file that
// does not exist, readable and writable by its owner.
func TestFileLockerCreatesAbsentLock(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")

	release, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	require.NoError(t, err)

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm()&0o600)
	require.NoError(t, release())
}

// TestFileLockerHoldsAWritableExistingLockForWriting proves Acquire holds an
// existing lock file the process can write on a descriptor open for reading
// and writing, because Linux NFS emulates flock with byte-range locks and an
// exclusive one needs a descriptor open for writing.
func TestFileLockerHoldsAWritableExistingLockForWriting(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, os.WriteFile(path, nil, 0o600))

	var want unix.Stat_t
	require.NoError(t, unix.Stat(path, &want))

	release, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = release() })

	// Only the lock's descriptor refers to this file, whose path is unique
	// to the test, so a device and inode match identifies it.
	found := false
	for fd := 0; fd < 1024; fd++ {
		var got unix.Stat_t
		if unix.Fstat(fd, &got) != nil ||
			got.Dev != want.Dev || got.Ino != want.Ino {
			continue
		}

		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		require.NoError(t, err)
		require.Equal(t, unix.O_RDWR, flags&unix.O_ACCMODE)

		found = true
	}
	require.True(t, found, "no descriptor holds the lock file")
}
