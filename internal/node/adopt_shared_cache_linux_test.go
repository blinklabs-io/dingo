//go:build linux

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

package node

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	datatypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// shareAdoptSource makes dir and its files writable by other users, as a
// shared DownloadDir another user planted chunks in is.
func shareAdoptSource(t *testing.T, dir string, digests map[string]string) {
	t.Helper()
	require.NoError(t, os.Chmod(dir, 0o770))
	for name := range digests {
		require.NoError(t, os.Chmod(filepath.Join(dir, name), 0o660))
	}
}

func requireNoChunkFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return
	}
	require.NoError(t, err)
	require.Empty(t, entries, "a refused adoption changed %s", dir)
}

func TestAdoptImmutableChunksIgnoresRetainedWriters(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 3)
	shareAdoptSource(t, dir, digests)
	writers := make([]*os.File, 0, len(digests))
	for name := range digests {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY, 0)
		require.NoError(t, err)
		defer f.Close()
		writers = append(writers, f)
	}

	_, err := adopt(t, ctx, db, dir, digests, nil)
	require.NoError(t, err)
	for _, f := range writers {
		require.NoError(t, f.Truncate(1))
	}

	for name, digest := range adoptDigests(t, db.ImmutableDir()) {
		require.Equal(t, digests[name], digest,
			"%s changed through a handle held on the cache", name)
	}
	require.Len(t, adoptDigests(t, db.ImmutableDir()), len(digests))
}

func TestAdoptImmutableChunksRefusesSharedSourceBeforeMoving(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 3)
	shareAdoptSource(t, dir, digests)
	bad := filepath.Join(dir, immutable.ChunkName(2)+".secondary")
	require.NoError(t, os.WriteFile(bad, []byte("planted"), 0o660))

	_, err := adopt(t, ctx, db, dir, digests, nil)
	require.ErrorIs(t, err, immutable.ErrDigestMismatch)
	requireNoChunkFiles(t, db.ImmutableDir())
	_, pending, err := db.ImmutableAdoptPending()
	require.NoError(t, err)
	require.False(t, pending)
}

// A bad file in a later group is found before an earlier group is adopted.
//
// Not t.Parallel: swaps the package-level adoptGroupChunks seam.
func TestAdoptImmutableChunksRefusesSharedSourceBeforeAnyGroup(t *testing.T) {
	prior := adoptGroupChunks
	t.Cleanup(func() { adoptGroupChunks = prior })
	adoptGroupChunks = 2
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 3)
	shareAdoptSource(t, dir, digests)
	bad := filepath.Join(dir, immutable.ChunkName(2)+".secondary")
	require.NoError(t, os.WriteFile(bad, []byte("planted"), 0o660))

	_, err := adopt(t, ctx, db, dir, digests, nil)
	require.ErrorIs(t, err, immutable.ErrDigestMismatch)
	requireNoChunkFiles(t, db.ImmutableDir())
}

// A file rewritten after the first check is caught in its copy, before any
// chunk of its group is put in place.
//
// Not t.Parallel: swaps the package-level adoptGroupChunks seam.
func TestAdoptImmutableChunksVerifiesTheCopyOfASharedSource(t *testing.T) {
	prior := adoptGroupChunks
	t.Cleanup(func() { adoptGroupChunks = prior })
	adoptGroupChunks = 2
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 4)
	shareAdoptSource(t, dir, digests)
	bad := filepath.Join(dir, immutable.ChunkName(3)+".secondary")

	_, err := adopt(t, ctx, db, dir, digests, func(cfg *AdoptChunksConfig) {
		cfg.OnChunkCommitted = func(uint64) error {
			return os.WriteFile(bad, []byte("rewritten"), 0o660)
		}
	})
	require.ErrorIs(t, err, immutable.ErrDigestMismatch)
	entries, err := os.ReadDir(db.ImmutableDir())
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		if e.Name() != "adopting.pending" {
			names = append(names, e.Name())
		}
	}
	require.ElementsMatch(t, []string{
		"00000.chunk", "00000.primary", "00000.secondary",
		"00001.chunk", "00001.primary", "00001.secondary",
	}, names)
}

// A source only this user can write is moved, not copied.
func TestAdoptImmutableChunksRenamesAPrivateSource(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 2)
	name := immutable.ChunkName(0) + ".chunk"
	before, err := os.Stat(filepath.Join(dir, name))
	require.NoError(t, err)

	_, err = adopt(t, ctx, db, dir, digests, nil)
	require.NoError(t, err)
	after, err := os.Stat(filepath.Join(db.ImmutableDir(), name))
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after), "%s was copied", name)
}

// shareAdoptArchive replaces chunk 0 of a compressed-store source with its
// shared, writable archive.
func shareAdoptArchive(
	t *testing.T,
) (*database.Database, string, map[string]string, []byte) {
	t.Helper()
	dir, digests := adoptSource(t, 2)
	var archive bytes.Buffer
	require.NoError(t, immutable.WriteChunkArchive(&archive, dir, 0))
	removeSourceChunk(t, dir, 0)
	path := filepath.Join(dir, immutable.ArchiveName(0))
	require.NoError(t, os.WriteFile(path, archive.Bytes(), 0o600))
	require.NoError(t, os.Chmod(path, 0o660))
	require.NoError(t, os.Chmod(dir, 0o770))
	db, err := dbtest.NewDatabaseWithOptions(t, dbtest.Options{
		Config: &database.Config{
			DataDir:     t.TempDir(),
			Logger:      slog.New(slog.DiscardHandler),
			StorageMode: datatypes.StorageModeCore,
			Immutable:   adoptGeometry(t),
		},
		ImmutableConfig: map[string]any{"compression": "mithril"},
	})
	require.NoError(t, err)
	return db, dir, digests, archive.Bytes()
}

func TestAdoptImmutableChunksCopiesASharedArchive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, dir, digests, archive := shareAdoptArchive(t)
	name := immutable.ArchiveName(0)
	writer, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY, 0)
	require.NoError(t, err)
	defer writer.Close()

	_, err = adopt(t, ctx, db, dir, digests, nil)
	require.NoError(t, err)
	require.NoError(t, writer.Truncate(1))
	got, err := os.ReadFile(filepath.Join(db.ImmutableDir(), name))
	require.NoError(t, err)
	require.Equal(t, archive, got)
}

func TestAdoptImmutableChunksRefusesSharedArchiveOfOtherBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, dir, digests, _ := shareAdoptArchive(t)
	digests[immutable.ChunkName(0)+".secondary"] =
		digests[immutable.ChunkName(1)+".secondary"]

	_, err := adopt(t, ctx, db, dir, digests, nil)
	require.ErrorIs(t, err, immutable.ErrDigestMismatch)
	requireNoChunkFiles(t, db.ImmutableDir())
}

// The source directory is resolved once. A symlink put at its name afterwards
// cannot make the adoption move another store's files.
func TestAdoptImmutableChunksIgnoresSubstitutedSourceDirectory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 3)
	private, _ := adoptSource(t, 3)

	_, err := adopt(t, ctx, db, dir, digests, func(*AdoptChunksConfig) {
		require.NoError(t, os.Rename(dir, dir+".vetted"))
		require.NoError(t, os.Symlink(private, dir))
	})
	require.NoError(t, err)
	require.Equal(t, digests, adoptDigests(t, private),
		"adoption removed files from a directory it was not given")
}

func TestAdoptImmutableChunksRefusesSymlinkedSourceFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newAdoptDB(t, datatypes.StorageModeCore)
	dir, digests := adoptSource(t, 3)
	name := immutable.ChunkName(1) + ".chunk"
	require.NoError(t, os.Rename(
		filepath.Join(dir, name), filepath.Join(dir, "planted"),
	))
	require.NoError(t, os.Symlink("planted", filepath.Join(dir, name)))

	_, err := adopt(t, ctx, db, dir, digests, nil)
	require.ErrorContains(t, err, "not a regular file")
}
