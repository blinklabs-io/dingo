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
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// slowFixtureChunks is how many leading preview chunks the tests that copy a
// whole ImmutableDB use. The full fixture holds 300 chunks; the behavior under
// test needs only a few batches of real blocks, so loading all of them only
// multiplies the runtime.
const slowFixtureChunks = 2

// copyImmutableChunkPrefix copies chunks [0, count) of the preview testdata
// ImmutableDB into a fresh directory, so a test can load a short chain.
func copyImmutableChunkPrefix(t testing.TB, count int) string {
	t.Helper()
	// DINGO_TEST_IMMUTABLE_DIR points the tests at a different immutable
	// fixture, as it did before the tests copied only a leading prefix.
	src := os.Getenv("DINGO_TEST_IMMUTABLE_DIR")
	if src == "" {
		src = filepath.Join("..", "..", "database", "immutable", "testdata")
	}
	dst := t.TempDir()
	for i := range count {
		for _, ext := range []string{"chunk", "primary", "secondary"} {
			name := fmt.Sprintf("%05d.%s", i, ext)
			data, err := os.ReadFile(filepath.Join(src, name))
			require.NoError(t, err)
			require.NoError(
				t,
				os.WriteFile(filepath.Join(dst, name), data, 0o600),
			)
		}
	}
	return dst
}

func readImmutableFixtureBlocks(t *testing.T, imm *immutable.ImmutableDb) []immutable.Block {
	t.Helper()
	iter, err := imm.BlocksFromPoint(ocommon.NewPointOrigin())
	require.NoError(t, err)
	defer iter.Close()
	var blocks []immutable.Block
	for {
		block, err := iter.Next()
		require.NoError(t, err)
		if block == nil {
			return blocks
		}
		blocks = append(blocks, *block)
	}
}

func requireLoadedReplayPrefix(t *testing.T, db *database.Database, want []immutable.Block) {
	t.Helper()
	set, err := utxoset.Open(utxoset.Config{Dir: utxoset.DirFor(db.DataDir())})
	require.NoError(t, err)
	defer func() { require.NoError(t, set.Close()) }()
	last := want[len(want)-1]
	tip, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, ocommon.NewPoint(last.Slot, last.Hash), tip)
	nonces, err := set.BlockNoncesInSlotRange(0, last.Slot+1)
	require.NoError(t, err)
	require.Len(t, nonces, len(want), "every block must be applied to the live set")
	for i, block := range want {
		require.Equal(t, block.Slot, nonces[i].Slot)
		require.Equal(t, block.Hash, nonces[i].Hash)
		stored, err := db.BlockByIndex(uint64(i+1), nil) //nolint:gosec // index is positive
		require.NoError(t, err)
		require.Equal(t, block.Cbor, stored.Cbor, "canonical block %d bytes", i+1)
	}
}

// TestLoadWithDBReplaysChainBlocksAheadOfLedgerTip covers a database whose
// chain holds blocks the ledger has not applied, which is what `dingo mithril
// sync` leaves behind: the immutable files past the ledger-state snapshot are
// copied as blobs only. Load must apply those blocks before the ones it
// copies, or the first copied block does not extend the ledger tip.
func TestLoadWithDBReplaysChainBlocksAheadOfLedgerTip(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	immutableDir := copyImmutableChunkPrefix(t, 4)
	imm, err := immutable.New(immutableDir)
	require.NoError(t, err)
	immutableTip, err := imm.GetTip()
	require.NoError(t, err)
	require.NotNil(t, immutableTip)
	blobBound, ok, err := imm.LastSlotInChunk(1)
	require.NoError(t, err)
	require.True(t, ok)

	db := newFileTestDB(t)
	cm, err := chain.NewManager(t.Context(), db, nil)
	require.NoError(t, err)
	copied, _, err := CopyImmutableBlobsBounded(
		t.Context(), logger, imm, cm.PrimaryChain(), blobBound, nil,
	)
	require.NoError(t, err)
	require.Positive(t, copied)
	ledgerTip, err := db.GetTip(nil)
	require.NoError(t, err)
	require.Less(
		t,
		ledgerTip.Point.Slot,
		cm.PrimaryChain().Tip().Point.Slot,
		"setup must leave the chain ahead of the ledger",
	)

	want := readImmutableFixtureBlocks(t, imm)
	require.Greater(t, len(want), copied)

	gap := make(chan []gledger.Block, copied+1)
	count, err := replayChainBlocksAheadOfLedger(
		t.Context(), cm.PrimaryChain(), ledgerTip.Point, gap,
	)
	require.NoError(t, err)
	close(gap)
	require.Equal(t, copied, count)
	var index int
	for batch := range gap {
		for _, block := range batch {
			require.Less(t, index, copied)
			require.Equal(t, want[index].Slot, block.SlotNumber())
			require.Equal(t, want[index].Hash, block.Hash().Bytes())
			require.Equal(t, want[index].Cbor, block.Cbor())
			index++
		}
	}
	require.Equal(t, copied, index)

	require.NoError(t, LoadWithDB(
		t.Context(),
		&config.Config{Network: "preview"},
		logger,
		immutableDir,
		db,
	))

	requireLoadedReplayPrefix(t, db, want)
	appliedTip, err := db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, immutableTip.Slot, appliedTip.Point.Slot)
	require.Equal(t, immutableTip.Hash, appliedTip.Point.Hash)
}
