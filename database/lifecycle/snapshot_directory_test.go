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
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/stretchr/testify/require"
)

func TestSnapshotDirectoryRefusesAReplacedDirectory(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("a directory held open by handle cannot be renamed on Windows")
	}
	parent := t.TempDir()
	dir := filepath.Join(parent, "snap")
	snap, err := lifecycle.CreateSnapshotDirectory(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = snap.Close() })

	moved := filepath.Join(parent, "moved")
	require.NoError(t, os.Rename(dir, moved))
	require.NoError(t, os.Mkdir(dir, 0o700))
	sentinel := filepath.Join(dir, "sentinel")
	require.NoError(t, os.WriteFile(sentinel, []byte("x"), 0o600))
	written := filepath.Join(moved, lifecycle.SCLSFileName)
	require.NoError(t, os.WriteFile(written, []byte("y"), 0o600))

	_, err = snap.WriteManifest(t.Context(), lifecycle.Manifest{})
	require.ErrorIs(t, err, lifecycle.ErrSnapshotDirectoryReplaced)

	snap.Discard(t.Context())
	require.FileExists(t, sentinel)
	require.NoFileExists(t, written)
}

func TestSnapshotDirectoryDiscardRemovesAnUnreplacedDirectory(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "snap")
	snap, err := lifecycle.CreateSnapshotDirectory(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = snap.Close() })
	snap.Discard(t.Context())
	require.NoDirExists(t, dir)
}

func TestOpenSnapshotFileRefusesASymlinkedDirectory(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	real := filepath.Join(base, "real")
	require.NoError(t, os.Mkdir(real, 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(real, lifecycle.SCLSFileName), []byte("x"), 0o600,
	))
	link := filepath.Join(base, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	f, err := lifecycle.OpenSnapshotFile(real, lifecycle.SCLSFileName)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = lifecycle.OpenSnapshotFile(link, lifecycle.SCLSFileName)
	require.ErrorIs(t, err, lifecycle.ErrSnapshotDirectoryReplaced)
}

func TestReadManifestRejectsAnUnknownFormat(t *testing.T) {
	t.Parallel()
	opt := lifecycle.WithManifestKey(bytes.Repeat([]byte{7}, 32))
	for _, tc := range []struct {
		format string
		ok     bool
	}{
		{"", true},
		{lifecycle.SnapshotFormatSCLS, true},
		{"future", false},
		{"SCLS", false},
	} {
		t.Run(tc.format, func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "snap")
			require.NoError(t, os.Mkdir(dir, 0o700))
			require.NoError(t, lifecycle.WriteManifest(
				dir, lifecycle.Manifest{Format: tc.format}, opt,
			))
			_, err := lifecycle.ReadManifest(dir, opt)
			if tc.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, lifecycle.ErrManifestUnsupportedFormat)
		})
	}
}
