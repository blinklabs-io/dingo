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

package mithril

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/immutable/chunkfile"
	"github.com/blinklabs-io/dingo/internal/node"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

const (
	adoptChunksLog      = `msg="attempting ImmutableDB chunk adoption"`
	copyBlocksLog       = `msg="loading ImmutableDB blocks into blob store"`
	adoptUnavailableLog = "database already holds block bodies; copying them"
)

func TestSyncConfigKeepsChunks(t *testing.T) {
	t.Parallel()
	require.False(t, SyncConfig{}.keepsChunks(false))
	require.True(t, SyncConfig{KeepChunks: true}.keepsChunks(false))
	require.False(t, SyncConfig{KeepChunks: true}.keepsChunks(true),
		"a catch-up joins onto blocks already in the blob store")
	require.False(t, SyncConfig{
		KeepChunks: true, RepairLegacyRewardState: true,
	}.keepsChunks(false))
}

func TestSyncConfigImmutableConfigUsesSupportedProviders(t *testing.T) {
	t.Parallel()
	cfg, err := SyncConfig{Network: "preprod"}.immutableConfig()
	require.NoError(t, err)
	require.False(t, cfg.Enabled)

	cfg, err = SyncConfig{
		Network:    "preprod",
		KeepChunks: true,
	}.immutableConfig()
	require.NoError(t, err)
	require.True(t, cfg.Enabled)
	require.Equal(t, uint64(21600), cfg.ChunkSlots)
	require.True(t, cfg.CanContainEBB)

	for _, provider := range []string{"badger", "s3", "gcs"} {
		syncCfg := SyncConfig{Network: "preprod", KeepChunks: true}
		syncCfg.StoragePlugins.Blob.Provider = provider
		got, err := syncCfg.immutableConfig()
		require.NoError(t, err, provider)
		require.Equal(t, cfg, got, provider)
	}

	unsupported := SyncConfig{Network: "preprod", KeepChunks: true}
	unsupported.StoragePlugins.Blob.Provider = "unsupported"
	_, err = unsupported.immutableConfig()
	require.ErrorContains(t, err, "does not support Mithril chunk adoption")
}

// layoutPrimaryIndex rewrites a chunk's primary index of db as cardano-node
// lays it out for the network's geometry, which adoption requires: an offset
// for the epoch boundary slot, every relative slot and the final one. The
// shared fixture's primary lists only the occupied slots.
func layoutPrimaryIndex(t *testing.T, db, network string, num uint64) {
	t.Helper()
	cfg, err := SyncConfig{Network: network, KeepChunks: true}.immutableConfig()
	require.NoError(t, err)
	secondary, err := os.ReadFile(
		filepath.Join(db, "immutable", immutable.ChunkName(num)+".secondary"),
	)
	require.NoError(t, err)
	const entrySize = 56
	slots := cfg.ChunkSlots + 1
	primary := []byte{1}
	next := 0
	end := uint32(0)
	for rel := range slots {
		primary = binary.BigEndian.AppendUint32(primary, end)
		if next*entrySize < len(secondary) &&
			binary.BigEndian.Uint64(secondary[next*entrySize+48:])%
				cfg.ChunkSlots+1 == rel {
			next++
			// #nosec G115 -- a few fixture entries
			end = uint32(next * entrySize)
		}
	}
	primary = binary.BigEndian.AppendUint32(primary, end)
	require.NoError(t, os.WriteFile(
		filepath.Join(
			db,
			"immutable",
			immutable.ChunkName(num)+".primary",
		),
		primary,
		0o640,
	))
}

func syncedBlocks(
	t *testing.T,
	cfg SyncConfig,
) (*database.Database, []models.Block) {
	t.Helper()
	runtime, err := openDatabase(
		context.Background(), cfg, slog.New(slog.DiscardHandler), 1,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = runtime.Close(context.Background()) })
	blocks, err := database.BlocksRecent(
		context.Background(), runtime.Database, 10,
	)
	require.NoError(t, err)
	return runtime.Database, blocks
}

func newKeepChunksSyncConfig(t *testing.T, layoutIndex bool) SyncConfig {
	t.Helper()
	source := newSyncableDB(t)
	if layoutIndex {
		layoutPrimaryIndex(t, source, "preprod", 0)
	}
	_, key := newSigningKey(t)
	store, _ := newLocalStore(t)
	_, err := CreateSnapshot(
		t.Context(), newSnapshotConfig(t, source, store, key),
	)
	require.NoError(t, err)
	srv := newMithrilTestServer(t, ServerConfig{Store: store})
	return SyncConfig{
		UtxoSet:           newSyncTestSet(t),
		Network:           "preprod",
		DataDir:           t.TempDir(),
		Backend:           BackendV2,
		AggregatorURL:     srv.URL,
		AllowInsecureHTTP: true,
		StoragePlugins: StoragePlugins{Blob: plugin.Selection{
			Provider: "badger",
			Config:   testutil.BadgerBlobConfig(),
		}},
	}
}

// Syncing one snapshot with and without keeping the chunk files gives the same
// blocks; with the flag the bodies stay in the extracted chunk files, which
// moved under the database's own directory.
func TestSyncKeepChunksMatchesBodyCopy(t *testing.T) {
	t.Parallel()
	cfg := newKeepChunksSyncConfig(t, true)
	cfg.CleanupAfterLoad = true
	run := func(cfg SyncConfig, keep bool) SyncConfig {
		var logs bytes.Buffer
		cfg.KeepChunks = keep
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		result, err := Sync(t.Context(), cfg)
		require.NoError(t, err)
		require.Equal(t, uint64(1000), result.LedgerSlot)
		output := logs.String()
		if keep {
			require.Contains(t, output, adoptChunksLog)
			require.NotContains(t, output, copyBlocksLog)
		} else {
			require.NotContains(t, output, adoptChunksLog)
			require.Contains(t, output, copyBlocksLog)
		}
		return cfg
	}
	copied := run(cfg, false)
	cfg.UtxoSet = newSyncTestSet(t)
	cfg.DataDir = t.TempDir()
	kept := run(cfg, true)

	_, wantBlocks := syncedBlocks(t, copied)
	keptDB, gotBlocks := syncedBlocks(t, kept)
	require.NotEmpty(t, wantBlocks)
	require.Equal(t, len(wantBlocks), len(gotBlocks))
	for i := range wantBlocks {
		require.Equal(t, wantBlocks[i].Hash, gotBlocks[i].Hash)
		require.Equal(t, wantBlocks[i].ID, gotBlocks[i].ID)
		require.Equal(t, wantBlocks[i].Cbor, gotBlocks[i].Cbor, "block %d", i)
	}

	st, ok := keptDB.ImmutableState()
	require.True(t, ok)
	require.True(t, st.HasTip)
	require.Equal(t, wantBlocks[0].Hash, st.TipHash)
	for _, ext := range []string{".chunk", ".primary", ".secondary"} {
		_, err := os.Stat(filepath.Join(kept.DataDir, "immutable", "00000"+ext))
		require.NoError(t, err, ext)
	}
	_, err := os.Stat(filepath.Join(copied.DataDir, "immutable"))
	require.ErrorIs(t, err, os.ErrNotExist,
		"without the flag nothing is placed in an ImmutableDB")
}

func TestSyncKeepChunksLogsCopyAfterUnavailableAdoption(t *testing.T) {
	t.Parallel()
	cfg := newKeepChunksSyncConfig(t, true)
	cfg.Logger = slog.New(slog.DiscardHandler)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	enteredLedgerImport := false
	cfg.OnProgress = func(p SyncProgress) {
		// Interrupt after block bodies are copied, while sync is resumable.
		if p.Phase == PhaseLedgerImport && p.Active &&
			p.Description == "governance" {
			enteredLedgerImport = true
			cancel()
		}
	}
	_, err := Sync(ctx, cfg)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, enteredLedgerImport)

	var logs bytes.Buffer
	cfg.OnProgress = nil
	cfg.KeepChunks = true
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	result, err := Sync(t.Context(), cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), result.LedgerSlot)
	output := logs.String()
	require.Equal(t, 1, strings.Count(output, adoptChunksLog))
	require.Equal(t, 1, strings.Count(output, adoptUnavailableLog))
	require.Equal(t, 1, strings.Count(output, copyBlocksLog))
	require.Less(t, strings.Index(output, adoptChunksLog),
		strings.Index(output, adoptUnavailableLog))
	require.Less(t, strings.Index(output, adoptUnavailableLog),
		strings.Index(output, copyBlocksLog))
}

func TestSyncKeepChunksSkipsCopyLogOnAdoptionError(t *testing.T) {
	t.Parallel()
	cfg := newKeepChunksSyncConfig(t, false)
	var logs bytes.Buffer
	cfg.KeepChunks = true
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	_, err := Sync(t.Context(), cfg)
	require.ErrorIs(t, err, node.ErrAdoptGeometry)
	output := logs.String()
	require.Equal(t, 1, strings.Count(output, adoptChunksLog))
	require.NotContains(t, output, adoptUnavailableLog)
	require.NotContains(t, output, copyBlocksLog)
}

func TestSyncRetainsCompressedImmutableArchives(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	source := newSyncableDB(t)
	layoutPrimaryIndex(t, source, "preprod", 0)
	files, prev := validImmutableFiles(t, 1000)
	// Serve a valid archive with different tar metadata from the local packer.
	// Byte equality at the destination then proves the archive was retained.
	for name := range files {
		filename := filepath.Join(source, name)
		var err error
		files[name], err = os.ReadFile(filename)
		require.NoError(t, err)
		require.NoError(t, os.Remove(filename))
	}
	require.NoError(t, os.WriteFile(
		filepath.Join(source, "immutable", immutable.ArchiveName(0)),
		buildTarZst(t, files), 0o640,
	))
	next, _ := validImmutableChunkStartingAt(
		t, 21601, 1, 3, common.Blake2b256(prev),
	)
	tail, _ := validImmutableChunk(t, 43200, 0, common.Blake2b256{})
	for num, files := range []map[string][]byte{next, tail} {
		for name, data := range files {
			name = strings.Replace(
				name,
				"00000",
				immutable.ChunkName(uint64(num+1)),
				1,
			)
			require.NoError(
				t,
				os.WriteFile(filepath.Join(source, name), data, 0o640),
			)
		}
	}
	layoutPrimaryIndex(t, source, "preprod", 1)
	_, key := newSigningKey(t)
	store, _ := newLocalStore(t)
	snapshot, err := CreateSnapshot(
		ctx,
		newSnapshotConfig(t, source, store, key),
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.Beacon.ImmutableFileNumber)
	reader, err := store.Open(
		ctx,
		path.Join(snapshot.Hash, immutableArchiveName(0)),
	)
	require.NoError(t, err)
	served, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	srv := newMithrilTestServer(t, ServerConfig{Store: store})
	cfg := SyncConfig{
		UtxoSet:           newSyncTestSet(t),
		Network:           "preprod",
		DataDir:           t.TempDir(),
		Backend:           BackendV2,
		AggregatorURL:     srv.URL,
		AllowInsecureHTTP: true,
		KeepChunks:        true,
		Logger:            slog.New(slog.DiscardHandler),
		StoragePlugins: StoragePlugins{Immutable: plugin.Selection{
			Config: map[string]any{"compression": chunkfile.CompressionMithril},
		}},
	}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelled := false
	cfg.OnProgress = func(p SyncProgress) {
		// The fixture's ledger state holds no UTxO entries, so the import
		// is interrupted once it has begun writing governance state.
		if !cancelled && p.Phase == PhaseLedgerImport && p.Active &&
			p.Description == "governance" {
			cancelled = true
			cancel()
		}
	}
	_, err = Sync(interrupted, cfg)
	require.ErrorIs(t, err, context.Canceled)
	require.True(
		t, cancelled, "sync must start importing ledger state before the interruption",
	)
	cfg.OnProgress = nil
	result, err := Sync(ctx, cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), result.LedgerSlot)
	dir := filepath.Join(cfg.DataDir, "immutable")
	adopted, err := os.ReadFile(filepath.Join(dir, immutable.ArchiveName(0)))
	require.NoError(t, err)
	require.Equal(
		t,
		served,
		adopted,
		"bootstrap must preserve the downloaded archive bytes",
	)
	require.NoFileExists(t, filepath.Join(dir, immutable.ArchiveName(1)))
	for _, ext := range []string{".chunk", ".primary", ".secondary"} {
		require.NoFileExists(t, filepath.Join(dir, "00000"+ext))
		require.FileExists(t, filepath.Join(dir, "00001"+ext))
	}
	_, blocks := syncedBlocks(t, cfg)
	require.Len(t, blocks, 3)
	require.Equal(t, prev, blocks[1].Hash)
	require.NotEmpty(t, blocks[1].Cbor)
}
