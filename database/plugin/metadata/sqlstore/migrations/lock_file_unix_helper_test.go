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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestSymlinkTargetMissing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		create bool
		want   bool
	}{
		{name: "target exists", create: true, want: false},
		{name: "dangling", create: false, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			target := filepath.Join(dir, "target")
			link := filepath.Join(dir, "link")
			if tt.create {
				require.NoError(t, os.WriteFile(target, nil, 0o640))
			}
			require.NoError(t, os.Symlink(target, link))

			got, err := symlinkTargetMissing(link)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// TestFileLockerHoldsAWritableExistingLockForWriting proves openLockFile,
// whose descriptor Acquire locks, opens an existing lock file the process can
// write for reading and writing, because Linux NFS emulates flock with
// byte-range locks and an exclusive one needs a descriptor open for writing.
func TestFileLockerHoldsAWritableExistingLockForWriting(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "metadata.sqlite.migrate.lock")
	require.NoError(t, os.WriteFile(path, nil, 0o600))

	file, err := openLockFile(t.Context(), path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })

	flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
	require.NoError(t, err)
	require.Equal(t, unix.O_RDWR, flags&unix.O_ACCMODE)
}
