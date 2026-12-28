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

package testutil

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// writeSparseFile writes data at each offset of a file of the given size,
// leaving everything else a hole: an interior hole, data, and a trailing hole.
func writeSparseFile(
	t *testing.T,
	path string,
	size int64,
	data map[int64][]byte,
) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	for off, b := range data {
		_, err := f.WriteAt(b, off)
		require.NoError(t, err)
	}
	require.NoError(t, f.Truncate(size))
	require.NoError(t, f.Close())
}

func TestCopyDirSparseCopiesContentAndKeepsHoles(t *testing.T) {
	t.Parallel()

	const size = 16 * sparseCopyBlock
	src := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(src, "nested"), 0o700))
	vlog := filepath.Join(src, "nested", "000001.vlog")
	writeSparseFile(t, vlog, size, map[int64][]byte{
		0:                       []byte("head"),
		3*sparseCopyBlock + 100: []byte("middle"),
	})
	require.NoError(t, os.WriteFile(
		filepath.Join(src, "small"), []byte("small file"), 0o600,
	))

	dst := filepath.Join(t.TempDir(), "copy")
	require.NoError(t, CopyDirSparse(dst, src))

	for _, rel := range []string{"small", filepath.Join("nested", "000001.vlog")} {
		want, err := os.ReadFile(filepath.Join(src, rel))
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(dst, rel))
		require.NoError(t, err)
		require.Equal(t, len(want), len(got), "%s length", rel)
		require.True(t, string(want) == string(got), "%s content", rel)
	}

	srcAlloc, ok := allocatedBytes(t, vlog)
	if !ok || srcAlloc >= size {
		t.Skip("the filesystem does not keep sparse files")
	}
	dstAlloc, _ := allocatedBytes(
		t,
		filepath.Join(dst, "nested", "000001.vlog"),
	)
	// The two written blocks are all the copy may allocate.
	require.Less(t, dstAlloc, int64(size/4),
		"the copy wrote the source's holes out as data")
}

func TestCopyDirSparseRefusesToOverwrite(t *testing.T) {
	t.Parallel()

	src := t.TempDir()
	require.NoError(
		t,
		os.WriteFile(filepath.Join(src, "f"), []byte("x"), 0o600),
	)
	dst := t.TempDir()
	require.NoError(
		t,
		os.WriteFile(filepath.Join(dst, "f"), []byte("y"), 0o600),
	)

	require.ErrorIs(t, CopyDirSparse(dst, src), os.ErrExist)
}
