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
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/require"
)

// verifiedImmutable opens dir the way a Mithril bootstrap hands it over:
// through a directory handle, checked against digests.
func verifiedImmutable(
	t *testing.T,
	dir string,
	digests map[string]string,
) *immutable.ImmutableDb {
	t.Helper()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	imm, err := immutable.NewFromRootVerified(root, digests, "")
	require.NoError(t, err)
	return imm
}

// TestLoadWithDBReadsTheSuppliedImmutableDB pins that a supplied ImmutableDB
// is the one the load reads: the named directory is empty, so a pathname
// open would find no blocks.
func TestLoadWithDBReadsTheSuppliedImmutableDB(t *testing.T) {
	t.Parallel()
	dir := copyImmutableChunkPrefix(t, 2)
	imm := verifiedImmutable(t, dir, adoptDigests(t, dir))
	immTip, err := imm.GetTip()
	require.NoError(t, err)
	require.NotNil(t, immTip)

	db := newFileTestDB(t)
	require.NoError(t, LoadWithDB(
		t.Context(),
		&config.Config{Network: "preview"},
		slog.New(slog.DiscardHandler),
		t.TempDir(),
		db,
		WithLoadImmutableDB(imm),
	))
	tip, err := db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, immTip.Slot, tip.Point.Slot)
	require.Equal(t, immTip.Hash, tip.Point.Hash)
}

// TestLoadWithDBRefusesAFileReplacedAfterVerification pins that a file
// changed after its digest was taken is refused, not replayed.
func TestLoadWithDBRefusesAFileReplacedAfterVerification(t *testing.T) {
	t.Parallel()
	dir := copyImmutableChunkPrefix(t, 2)
	imm := verifiedImmutable(t, dir, adoptDigests(t, dir))

	chunk := filepath.Join(dir, "00000.chunk")
	data, err := os.ReadFile(chunk)
	require.NoError(t, err)
	data[len(data)/2] ^= 0xff
	require.NoError(t, os.WriteFile(chunk, data, 0o600))

	err = LoadWithDB(
		t.Context(),
		&config.Config{Network: "preview"},
		slog.New(slog.DiscardHandler),
		dir,
		newFileTestDB(t),
		WithLoadImmutableDB(imm),
	)
	require.ErrorIs(t, err, immutable.ErrDigestMismatch)
}

func TestLoadWithDBRefusesANilSuppliedImmutableDB(t *testing.T) {
	t.Parallel()
	err := LoadWithDB(
		t.Context(),
		&config.Config{Network: "preview"},
		slog.New(slog.DiscardHandler),
		t.TempDir(),
		nil,
		WithLoadImmutableDB(nil),
	)
	require.ErrorContains(t, err, "refusing to fall back")
}
