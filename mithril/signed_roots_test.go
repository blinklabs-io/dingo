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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every expected value in this file was computed by the mithril 2650.0 code
// (tag bf2724d8e4f000b01814c84dbceb0ab25dca714c): its signable builders, its
// signer's transaction importer and its ProtocolMessage and SignedEntityType.
// The chain is database/immutable/testdata.

func TestCardanoDatabaseRootMatchesUpstream(t *testing.T) {
	t.Parallel()
	digester := &ImmutableDigester{}
	dir := "../database/immutable/testdata"
	// The first call may read only one chunk, so it stops part way.
	_, err := digester.CardanoDatabaseRoot(t.Context(), dir, 2, 1)
	require.ErrorIs(t, err, ErrBackfillInProgress)
	for through, want := range map[uint64]string{
		0:  "0d37c5b9870bdebb18f7f8769b5b0b1f37a6adeafc590a2fbe0c5712dc764e9d",
		2:  "fae3bde40502b2d14df859d63bdac4ef33057b6e7db11fd01eb3e222c6c4a1ed",
		40: "b16b8d5f083fbd125b519722e088f9ad4e2b00ecd87e1d7c721759fbb60ba635",
	} {
		got, err := digester.CardanoDatabaseRoot(t.Context(), dir, through, 100)
		require.NoError(t, err)
		assert.Equal(t, want, got, "through chunk %d", through)
	}
}

// writeImmutableFiles creates empty immutable files named in dir.
func writeImmutableFiles(t *testing.T, dir string, names ...string) {
	t.Helper()
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
	}
}

func TestLastCompletedImmutableWithIncompleteChunks(t *testing.T) {
	t.Parallel()
	// No chunk exists before the first block is stored.
	dir := t.TempDir()
	_, ok, err := LastCompletedImmutable(dir)
	require.NoError(t, err)
	assert.False(t, ok)

	// The writer creates the files of a new chunk one after another.
	writeImmutableFiles(t, dir,
		"00000.chunk", "00000.primary", "00000.secondary", "00001.chunk",
	)
	number, ok, err := LastCompletedImmutable(dir)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, uint64(0), number)
	// A snapshot still refuses the incomplete chunk.
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	_, err = countImmutableTrios(root, ".")
	require.Error(t, err)

	// A completed chunk missing a file is still an error.
	dir = t.TempDir()
	writeImmutableFiles(t, dir,
		"00000.chunk", "00000.primary",
		"00001.chunk", "00001.primary", "00001.secondary",
		"00002.chunk",
	)
	_, _, err = LastCompletedImmutable(dir)
	require.Error(t, err)
}

func TestImmutableDigesterKeepsDirectoriesApart(t *testing.T) {
	t.Parallel()
	other := t.TempDir()
	writeImmutableFiles(t, other,
		"00000.chunk", "00000.primary", "00000.secondary",
	)
	want, err := (&ImmutableDigester{}).CardanoDatabaseRoot(
		t.Context(), other, 0, 1,
	)
	require.NoError(t, err)
	digester := &ImmutableDigester{}
	_, err = digester.CardanoDatabaseRoot(
		t.Context(), "../database/immutable/testdata", 0, 1,
	)
	require.NoError(t, err)
	got, err := digester.CardanoDatabaseRoot(t.Context(), other, 0, 1)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestCardanoStakeDistributionRootMatchesUpstream(t *testing.T) {
	t.Parallel()
	pool := func(b byte) (ret lcommon.PoolKeyHash) {
		copy(ret[:], bytes.Repeat([]byte{b}, len(ret)))
		return ret
	}
	got, err := CardanoStakeDistributionRoot(
		map[lcommon.PoolKeyHash]uint64{pool(0): 5, pool(1): 0},
	)
	require.NoError(t, err)
	// A single leaf is its own root, and a pool without stake has no leaf.
	assert.Equal(t,
		"706f6f6c31717171717171717171717171717171717171717171717171717171"+
			"71717171717171717171717171717171717138613761326435",
		got,
	)
	// The bech32 order of these pools differs from their byte order.
	got, err = CardanoStakeDistributionRoot(map[lcommon.PoolKeyHash]uint64{
		pool(0x00): 1, pool(0x08): 20, pool(0x50): 300, pool(0x7b): 4000,
		pool(0xa5): 50000, pool(0xf8): 600000, pool(0xff): 7,
	})
	require.NoError(t, err)
	assert.Equal(t,
		"eb027a2656748902b8617c642fb23c476825c87637a0ca579755b3eae476ba0e",
		got,
	)
}

func TestCardanoTransactionsBeaconMatchesUpstream(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ tip, security, step, want uint64 }{
		{1000, 100, 30, 899},
		{1000, 0, 0, 989},
		{1000, 7, 100, 989},
		{5000, 2160, 45, 2834},
		{999, 99, 15, 899},
	} {
		got, ok := CardanoTransactionsSigningConfig{
			SecurityParameter: tt.security, Step: tt.step,
		}.Beacon(tt.tip)
		require.True(t, ok)
		assert.Equal(t, tt.want, got, "%+v", tt)
	}
	for _, tip := range []uint64{0, 99, 129} {
		_, ok := CardanoTransactionsSigningConfig{
			SecurityParameter: 100, Step: 30,
		}.Beacon(tip)
		assert.False(t, ok, "tip %d", tip)
	}
}

func TestSignedEntityMessagesMatchUpstream(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		parts map[string]string
		want  string
	}{
		"database": {
			map[string]string{"cardano_database_merkle_root": "aa"},
			"1efed8854e36010a164b319c4aa46c6bcc0110d74196c93449810f688ce20d00",
		},
		"stake distribution": {
			map[string]string{
				"cardano_stake_distribution_merkle_root": "bb",
				"cardano_stake_distribution_epoch":       "41",
			},
			"623455fa5f63cf49f3f2f5e1c2219373de7c326d6f0a73bc709a3ef36f3e1e2e",
		},
		"transactions": {
			map[string]string{
				"cardano_transactions_merkle_root": "cc",
				"latest_block_number":              "869",
			},
			"abaee957b9990ee662caf6cf0a349bc9a893ddc20839ec88266df38fe440dfdf",
		},
	} {
		tt.parts["next_aggregate_verification_key"] = "avk"
		tt.parts["next_protocol_parameters"] = "params"
		tt.parts["current_epoch"] = "42"
		assert.Equal(t, tt.want,
			ProtocolMessage{MessageParts: tt.parts}.ComputeHash(), name,
		)
	}
	for want, entity := range map[string]SignedEntityType{
		`{"CardanoStakeDistribution":41}`:                            CardanoStakeDistributionEntityType(41),
		`{"CardanoDatabase":{"epoch":42,"immutable_file_number":9}}`: CardanoDatabaseEntityType(42, 9),
		`{"CardanoTransactions":[42,869]}`:                           CardanoTransactionsEntityType(42, 869),
	} {
		got, err := json.Marshal(entity)
		require.NoError(t, err)
		assert.Equal(t, want, string(got))
	}
}

// testdataChain stores the testdata blocks numbered up to last.
func testdataChain(t *testing.T, last uint64) *database.Database {
	t.Helper()
	return testdataChainWith(t, last, nil)
}

// testdataChainWith stores the testdata blocks numbered up to last, passing
// each to edit, when set, before it is stored.
func testdataChainWith(
	t *testing.T,
	last uint64,
	edit func(*models.Block),
) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	chunks, err := immutable.New("../database/immutable/testdata")
	require.NoError(t, err)
	blocks, err := chunks.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer blocks.Close()
	id := database.BlockInitialIndex
	for done := false; !done; {
		txn := db.BlobTxn(true)
		require.NoError(t, txn.Do(func(txn *database.Txn) error {
			for range 1000 {
				next, err := blocks.Next()
				if err != nil {
					return err
				}
				require.NotNil(t, next, "testdata ends before block %d", last)
				block := models.Block{
					ID:   id,
					Slot: next.Slot,
					Hash: next.Hash,
					Cbor: next.Cbor,
					Type: next.Type,
				}
				decoded, err := block.Decode()
				if err != nil {
					return err
				}
				block.Number = decoded.BlockNumber()
				block.PrevHash = decoded.PrevHash().Bytes()
				if block.Number > last {
					done = true
					return nil
				}
				if edit != nil {
					edit(&block)
				}
				if err := db.BlockCreate(block, txn); err != nil {
					return err
				}
				id++
			}
			return nil
		}))
	}
	return db
}

func TestTransactionsRootMatchesUpstream(t *testing.T) {
	t.Parallel()
	db := testdataChain(t, 29551)
	const (
		rootAt59    = "b3e21bda49dcae903b1ff3059f4a975210be505d8474799c0ae253c2dc50a9d0"
		rootAt29429 = "471527e33832a987c98c75b5a4035dfebb8dc91997c4b48e2a9ad76d27019f0a"
	)
	got, err := TransactionsRoot(t.Context(), db, 59, 1000)
	require.NoError(t, err)
	assert.Equal(t, rootAt59, got)

	// A call that reaches its limit keeps what it computed.
	_, err = TransactionsRoot(t.Context(), db, 29429, 100)
	require.ErrorIs(t, err, ErrBackfillInProgress)
	last, err := db.LastMithrilBlockRange()
	require.NoError(t, err)
	require.NotNil(t, last)
	assert.Equal(t, uint64(103*15), last.Start)

	got, err = TransactionsRoot(t.Context(), db, 29429, 1_000_000)
	require.NoError(t, err)
	assert.Equal(t, rootAt29429, got)

	// An earlier beacon leaves the later ranges out.
	got, err = TransactionsRoot(t.Context(), db, 59, 0)
	require.NoError(t, err)
	assert.Equal(t, rootAt59, got)

	// Ranges recorded on a chain the node has since left are discarded and
	// computed again.
	stale := bytes.Repeat([]byte{1}, 32)
	require.NoError(t, db.AddMithrilBlockRanges(
		[]database.MithrilBlockRange{
			{Start: 29400, Root: stale, EndHash: stale},
			{Start: 29415, Root: stale, EndHash: stale},
		},
	))
	got, err = TransactionsRoot(t.Context(), db, 29429, 2)
	require.NoError(t, err)
	assert.Equal(t, rootAt29429, got)

	_, err = TransactionsRoot(t.Context(), db, 29430, 1)
	require.Error(t, err, "a beacon inside a range")
}

func TestComputeBlockRangesChecksPredecessor(t *testing.T) {
	t.Parallel()
	db := testdataChain(t, 44)
	first, err := computeBlockRanges(t.Context(), db, nil, 0, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	// The predecessor is checked in the transaction that reads the blocks
	// after it, so a range of another chain is never extended.
	moved := first[0]
	moved.EndHash = bytes.Repeat([]byte{1}, 32)
	_, err = computeBlockRanges(t.Context(), db, &moved, 15, 2)
	require.ErrorIs(t, err, errBlockRangeOffChain)
	ranges, err := computeBlockRanges(t.Context(), db, &first[0], 15, 2)
	require.NoError(t, err)
	assert.Len(t, ranges, 2)
}

func TestTransactionsRootRejectsAChainChangedWhileRead(t *testing.T) {
	t.Parallel()
	// Block 19 read from one chain and block 20 from another, as a store
	// whose transactions read live data can return during a rollback.
	db := testdataChainWith(t, 44, func(b *models.Block) {
		if b.Number == 19 {
			b.Hash = bytes.Repeat([]byte{1}, 32)
		}
	})
	_, err := TransactionsRoot(t.Context(), db, 14, 10)
	require.NoError(t, err)
	_, err = TransactionsRoot(t.Context(), db, 44, 10)
	require.ErrorIs(t, err, ErrBackfillInProgress)
	require.ErrorIs(t, err, errBlockRangeOffChain)
	// No range read across the change is stored.
	last, err := db.LastMithrilBlockRange()
	require.NoError(t, err)
	require.NotNil(t, last)
	assert.Equal(t, uint64(0), last.Start)
}
