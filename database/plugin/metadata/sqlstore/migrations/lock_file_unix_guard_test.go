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
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// TestFileLockerCreatesLockWithMode0640 pins the mode of a lock file Acquire
// creates. The process umask clears bits of a created file's mode, so the
// test sets umask 0 around the create. The umask is process-wide, so this
// test is not parallel: Go holds parallel tests until every serial test has
// finished, and the restore after Acquire runs before any of them resumes.
func TestFileLockerCreatesLockWithMode0640(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")

	old := syscall.Umask(0)
	release, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	syscall.Umask(old)
	require.NoError(t, err)
	t.Cleanup(func() { _ = release() })

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())
}

// TestFileLockerRefusesCancelledContext proves a context that is already
// cancelled makes Acquire return context.Canceled without creating the lock
// file.
func TestFileLockerRefusesCancelledContext(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := migrations.NewFileLocker(path).Acquire(ctx, nil)
	require.ErrorIs(t, err, context.Canceled)

	_, statErr := os.Lstat(path)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

// TestFileLockerRefusesDirectory proves Acquire refuses a lock path that is
// a directory, instead of locking the directory.
func TestFileLockerRefusesDirectory(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, os.Mkdir(path, 0o755))

	release, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	if err == nil {
		_ = release()
	}
	require.ErrorContains(t, err, "is not a regular file")
}

// TestFileLockerRefusesCharacterDevice proves Acquire refuses a lock path
// that is a character device, which opens read-only without error, instead
// of locking it.
func TestFileLockerRefusesCharacterDevice(t *testing.T) {
	t.Parallel()

	release, err := migrations.NewFileLocker("/dev/null").
		Acquire(t.Context(), nil)
	if err == nil {
		_ = release()
	}
	require.ErrorContains(t, err, "is not a regular file")
}

// TestFileLockerRefusesSocket proves Acquire returns an error for a lock path
// that is a Unix socket, instead of locking it or creating a file over it.
func TestFileLockerRefusesSocket(t *testing.T) {
	t.Parallel()

	// A socket path is limited to about 100 bytes, which t.TempDir can
	// exceed, so the socket lives in a short directory.
	dir, err := os.MkdirTemp("", "dl")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "lock.sock")

	ln, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	release, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	if err == nil {
		_ = release()
	}
	require.Error(t, err)

	info, statErr := os.Lstat(path)
	require.NoError(t, statErr)
	require.True(t, info.Mode()&os.ModeSocket != 0,
		"Acquire replaced the socket at %s with mode %v", path, info.Mode())
}

// TestFileLockerRefusesNamedPipe proves Acquire returns an error for a lock
// path that is a named pipe with no writer, instead of blocking in the open
// until a writer appears.
func TestFileLockerRefusesNamedPipe(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root opens the pipe read-write without a permission refusal, so the read-only fallback never runs")
	}

	// Mode 0o400 makes the read-write open fail with a permission error, so
	// Acquire reaches the read-only fallback, which blocks without O_NONBLOCK.
	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, syscall.Mkfifo(path, 0o400))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	errs := make(chan error, 1)
	go func() {
		release, err := migrations.NewFileLocker(path).Acquire(ctx, nil)
		if err == nil {
			_ = release()
		}
		errs <- err
	}()

	select {
	case err := <-errs:
		require.ErrorContains(t, err, "is not a regular file")
	case <-time.After(10 * time.Second):
		t.Fatal("Acquire blocked on a named pipe past its context deadline")
	}
}

// TestFileLockerReportsUnreadableLock proves Acquire returns the open error
// for an existing lock file the process cannot read.
func TestFileLockerReportsUnreadableLock(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root ignores file modes, so the lock file is always readable")
	}

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, os.WriteFile(path, nil, 0o000))

	_, err := migrations.NewFileLocker(path).Acquire(t.Context(), nil)
	require.ErrorIs(t, err, os.ErrPermission)
}
