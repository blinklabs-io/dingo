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

package ouroboros

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/immutable"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// TestBlockWithinDeclaredSizeOnRealBlocks holds the block-fetch decoder's
// pre-decode bound to 20 real blocks of each post-Byron era in the test
// chain, Alonzo and Babbage: each decodes at the body size its own header declares, so the bound never
// refuses a valid block, and is refused before decoding once the header
// declares one byte less.
func TestBlockWithinDeclaredSizeOnRealBlocks(t *testing.T) {
	t.Parallel()
	immDb, err := immutable.New("../database/immutable/testdata")
	require.NoError(t, err)
	iterator, err := immDb.BlocksFromPoint(ocommon.NewPoint(0, nil))
	require.NoError(t, err)
	defer iterator.Close()

	o := newOuroboros(OuroborosConfig{
		Logger: slog.New(slog.DiscardHandler),
	})
	// The client configuration's pre-decode check is what runs before
	// gouroboros decodes a fetched block.
	cfg, err := blockfetch.NewConfig(o.blockfetchClientConnOpts()...)
	require.NoError(t, err)
	require.NotNil(t, cfg.BlockPreDecodeFunc)
	preDecode := func(blockType uint, raw []byte) error {
		return cfg.BlockPreDecodeFunc(
			blockfetch.CallbackContext{}, blockType, raw,
		)
	}
	checked := make(map[uint]int)
	for {
		raw, err := iterator.Next()
		require.NoError(t, err)
		if raw == nil {
			break
		}
		if raw.Type == gledger.BlockTypeByronEbb ||
			raw.Type == gledger.BlockTypeByronMain ||
			checked[raw.Type] >= 20 {
			continue
		}
		block, err := gledger.NewBlockFromCbor(raw.Type, raw.Cbor)
		require.NoError(t, err)
		declared := func(less uint64) func([]byte) (uint64, bool) {
			return func(hash []byte) (uint64, bool) {
				if !bytes.Equal(hash, block.Hash().Bytes()) {
					return 0, false
				}
				return block.BlockBodySize() - less, true
			}
		}
		o.declaredBodySize = declared(0)
		_, err = o.decodeBlockfetchBlock(raw.Type, raw.Cbor)
		require.NoError(
			t, err, "block type %d at slot %d", raw.Type, block.SlotNumber(),
		)
		require.NoError(t, preDecode(raw.Type, raw.Cbor))
		o.declaredBodySize = declared(1)
		_, err = o.decodeBlockfetchBlock(raw.Type, raw.Cbor)
		require.ErrorContains(
			t, err, "exceeds",
			"block type %d at slot %d", raw.Type, block.SlotNumber(),
		)
		require.ErrorContains(
			t, preDecode(raw.Type, raw.Cbor), "exceeds",
			"pre-decode check, block type %d at slot %d",
			raw.Type, block.SlotNumber(),
		)
		checked[raw.Type]++
		if checked[gledger.BlockTypeAlonzo] >= 20 &&
			checked[gledger.BlockTypeBabbage] >= 20 {
			break
		}
	}
	for _, blockType := range []uint{
		gledger.BlockTypeAlonzo,
		gledger.BlockTypeBabbage,
	} {
		require.Equal(
			t, 20, checked[blockType],
			"blocks checked of type %d", blockType,
		)
	}
}

// TestFetchedByronBlockWithinLimit holds the pre-decode bound on Byron blocks,
// whose headers declare no body size, to real main and boundary blocks: each
// decodes at a limit of its own size, read for its own kind, and is refused
// before decoding at one byte less.
func TestFetchedByronBlockWithinLimit(t *testing.T) {
	t.Parallel()
	root, err := fixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)
	for _, test := range []struct {
		fixture   string
		blockType uint
		boundary  bool
	}{
		{"Block_Byron_regular", gledger.BlockTypeByronMain, false},
		{"Block_Byron_EBB", gledger.BlockTypeByronEbb, true},
	} {
		fixture, err := fixtures.NewFixture(
			root,
			root+"/ouroboros-consensus/ouroboros-consensus-cardano/golden/"+
				"cardano/CardanoNodeToNodeVersion2/"+test.fixture,
		)
		require.NoError(t, err)
		raw, err := fixture.ConsensusLedgerBlockBytes()
		require.NoError(t, err)

		o := newOuroboros(OuroborosConfig{
			Logger: slog.New(slog.DiscardHandler),
		})
		limit := uint64(len(raw))
		o.byronBlockSizeLimit = func(boundary bool) (uint64, bool) {
			if boundary != test.boundary {
				return 0, false
			}
			return limit, true
		}
		_, err = o.decodeBlockfetchBlock(test.blockType, raw)
		require.NoError(t, err, test.fixture)
		limit--
		_, err = o.decodeBlockfetchBlock(test.blockType, raw)
		require.ErrorContains(t, err, "exceeds", test.fixture)
	}
}
