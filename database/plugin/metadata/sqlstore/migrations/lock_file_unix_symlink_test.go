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
)

// TestFileLockerRefusesDanglingSymlink proves Acquire does not hang or
// succeed when the lock path is a dangling symlink. The lock path must not
// be created through the symlink, and Acquire must return a refusal, not
// the context deadline.
func TestFileLockerRefusesDanglingSymlink(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "metadata.sqlite.migrate.lock")
	missing := filepath.Join(dir, "missing")
	require.NoError(t, os.Symlink(missing, path))

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	errs := make(chan error, 1)
	go func() {
		_, err := migrations.NewFileLocker(path).Acquire(ctx, nil)
		errs <- err
	}()

	select {
	case err := <-errs:
		require.ErrorContains(t, err, "is a symlink to a missing file")
		_, statErr := os.Lstat(missing)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.NotErrorIs(t, err, context.DeadlineExceeded, "Acquire returned the deadline, not a refusal")
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire ignored its context deadline on a dangling symlink")
	}
}

// TestFileLockerFollowsSymlinkToExistingFile proves Acquire follows a symlink
// at the lock path and locks its target: a second locker on the target path
// cannot take the lock while the first holds it.
func TestFileLockerFollowsSymlinkToExistingFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	target := filepath.Join(dir, "target.lock")
	require.NoError(t, os.WriteFile(target, nil, 0o640))
	link := filepath.Join(dir, "metadata.sqlite.migrate.lock")
	require.NoError(t, os.Symlink(target, link))

	release, err := migrations.NewFileLocker(link).Acquire(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = release() })

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	_, err = migrations.NewFileLocker(target).Acquire(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
