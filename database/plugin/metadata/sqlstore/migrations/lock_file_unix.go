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

package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// lockFileMode is the permission set of a lock file Acquire creates: owner
// read and write, group read, none for anyone else. A group shares the data
// directory, and its members must open the lock file. They fall back to a
// read-only open, because flock needs no write access on a local file system,
// so read access is enough and write is not granted.
//
// The process umask can clear bits of it.
const lockFileMode = 0o640

// maxSymlinkFollows bounds the retries openLockFile spends on a symlink whose
// target appeared after the first open found none.
const maxSymlinkFollows = 8

type fileLocker struct {
	path string
}

// NewFileLocker returns the cross-process lock used by file-backed SQLite.
func NewFileLocker(path string) Locker {
	return &fileLocker{path: path}
}

func (l *fileLocker) Acquire(
	ctx context.Context,
	_ *sql.Conn,
) (func() error, error) {
	file, err := openLockFile(ctx, l.path)
	if err != nil {
		return nil, fmt.Errorf("open metadata migration lock: %w", err)
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) &&
			!errors.Is(err, unix.EAGAIN) {
			_ = file.Close()
			return nil, fmt.Errorf("lock metadata migrations: %w", err)
		}
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
	var once sync.Once
	var releaseErr error
	return func() error {
		once.Do(func() {
			unlockErr := unix.Flock(int(file.Fd()), unix.LOCK_UN)
			closeErr := file.Close()
			releaseErr = errors.Join(unlockErr, closeErr)
		})
		return releaseErr
	}, nil
}

// openLockFile opens an existing lock file without O_CREAT, read-write when
// the process may write it and read-only when that open is refused for
// permission. A kernel with fs.protected_regular refuses an O_CREAT open of a
// file another uid owns in a sticky directory, whatever its mode, so the open
// never creates. Read-write is preferred because Linux NFS emulates flock with
// byte-range locks, and an exclusive one needs a descriptor open for writing;
// the read-only fallback needs no write access on a local file system.
//
// An absent file is created exclusively; the loser of a creation race loops
// and opens the winner's file. A symlink at the path whose target is missing
// is refused: O_EXCL refuses it too, so the loop would never end. A symlink
// to an existing file is followed. A path that is not a regular file, such
// as a directory, is refused.
func openLockFile(ctx context.Context, path string) (*os.File, error) {
	follows := 0

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// O_NONBLOCK so that a named pipe with no writer fails the type
		// check below instead of blocking here past the context deadline.
		// It has no effect on a regular file.
		// EISDIR is retried too, because only a read-only open of a
		// directory succeeds, and requireRegular then refuses it with its
		// own message.
		file, err := os.OpenFile(path, os.O_RDWR|unix.O_NONBLOCK, 0)
		if errors.Is(err, os.ErrPermission) ||
			errors.Is(err, syscall.EISDIR) {
			file, err = os.OpenFile(
				path,
				os.O_RDONLY|unix.O_NONBLOCK,
				0,
			)
		}
		if err == nil {
			return requireRegular(file, path)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}

		file, err = os.OpenFile(
			path,
			os.O_CREATE|os.O_EXCL|os.O_RDWR,
			lockFileMode,
		)
		if !errors.Is(err, os.ErrExist) {
			return file, err
		}

		info, statErr := os.Lstat(path)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return nil, statErr
		}

		if info.Mode()&os.ModeSymlink != 0 {
			missing, err := symlinkTargetMissing(path)
			if err != nil {
				return nil, err
			}

			if missing {
				return nil, fmt.Errorf(
					"metadata migration lock %s is a symlink to a missing file",
					path,
				)
			}

			// The target appeared after the open above failed, so the
			// next open follows the link. Bounded so that a link that
			// keeps being replaced cannot hold this loop forever.
			follows++
			if follows > maxSymlinkFollows {
				return nil, fmt.Errorf(
					"metadata migration lock %s: symlink kept changing",
					path,
				)
			}
		}
	}
}

// symlinkTargetMissing reports whether the symlink at path points at nothing.
// Any other stat failure is returned unchanged.
func symlinkTargetMissing(path string) (bool, error) {
	_, err := os.Stat(path)
	if err == nil {
		return false, nil
	}

	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}

	return false, err
}

// requireRegular closes file and returns an error unless it is a regular
// file, so that Acquire never locks a directory or a device.
func requireRegular(file *os.File, path string) (*os.File, error) {
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}

	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf(
			"metadata migration lock %s is not a regular file",
			path,
		)
	}

	return file, nil
}
