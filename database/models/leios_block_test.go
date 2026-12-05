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

package models

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildStandardConwayBlock constructs a minimal, valid (10-field header) Conway
// block with empty transaction components and a correct block body hash.
func buildStandardConwayBlock(t *testing.T) []byte {
	t.Helper()
	return testutil.BuildDecodableConwayBlockBytes(t, 42, 7)
}

func TestDecodeConwayBlockStandard(t *testing.T) {
	t.Parallel()
	standardRaw := buildStandardConwayBlock(t)
	// Sanity: the fixture is a valid standard Conway block.
	_, err := conway.NewConwayBlockFromCbor(standardRaw)
	require.NoError(t, err)

	block, err := DecodeConwayBlock(standardRaw)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), block.SlotNumber())
	assert.Equal(t, uint64(7), block.BlockNumber())
	assert.Equal(t, 7, block.Type())
	assert.True(
		t,
		bytes.Equal(standardRaw, block.Cbor()),
		"stored CBOR must be verbatim",
	)
}

func TestDecodeConwayBlockLeiosExtendedHeader(t *testing.T) {
	t.Parallel()
	standardRaw := buildStandardConwayBlock(t)
	extendedRaw := testutil.ExtendConwayHeaderWithLeios(t, standardRaw)

	// gouroboros' strict Conway decoder must reject the 12-field header.
	_, err := gledger.NewBlockFromCbor(gledger.BlockTypeConway, extendedRaw)
	require.Error(
		t,
		err,
		"strict Conway decode must reject the extended header",
	)

	// dingo's Leios-aware decoder must accept it.
	block, err := DecodeConwayBlock(extendedRaw)
	require.NoError(t, err)

	// The block hash must equal the real 12-field header hash, i.e. what the
	// chain-sync header path (gdijkstra header decode) computes for the same
	// block. Otherwise prev-hash chain linkage between the header and body
	// paths would break.
	comps := make([]cbor.RawMessage, 0)
	_, err = cbor.Decode(extendedRaw, &comps)
	require.NoError(t, err)
	require.NotEmpty(t, comps)
	hdr, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(comps[0])
	require.NoError(t, err)
	assert.Equal(
		t,
		hdr.Hash(),
		block.Hash(),
		"block hash must match the current Dijkstra header identity",
	)
	legacy, ok := block.(interface {
		LegacyHash() common.Blake2b256
	})
	require.True(t, ok)
	assert.Equal(t, hdr.LegacyHash(), legacy.LegacyHash())
	assert.NotEqual(t, block.Hash(), legacy.LegacyHash())
	assert.Equal(t, hdr.Hash(), block.Header().Hash())
	legacyBlock, err := DecodeConwayBlock(
		extendedRaw,
		common.DijkstraHeaderHashFullCbor,
	)
	require.NoError(t, err)
	assert.Equal(
		t,
		hdr.LegacyHash(),
		legacyBlock.Hash(),
		"historical chains must retain the full-CBOR header identity",
	)

	assert.Equal(t, uint64(42), block.SlotNumber())
	assert.Equal(t, uint64(7), block.BlockNumber())
	assert.Equal(t, 7, block.Type())
	assert.True(
		t,
		bytes.Equal(extendedRaw, block.Cbor()),
		"stored CBOR must be the verbatim 12-field-header block",
	)

	// Re-decoding the stored CBOR (the models.Block.Decode path) must yield the
	// same hash, since blocks are re-decoded from storage on the application
	// and serving paths.
	reBlock, err := DecodeConwayBlock(block.Cbor())
	require.NoError(t, err)
	assert.Equal(t, block.Hash(), reBlock.Hash())

	// The Block.Decode() router (keyed on block Type) must take the same path.
	stored := Block{Type: 7, Cbor: extendedRaw}
	routed, err := stored.Decode()
	require.NoError(t, err)
	assert.Equal(t, block.Hash(), routed.Hash())
}

func TestDecodeConwayBlockRejectsMalformedLeiosHeaderExtension(t *testing.T) {
	t.Parallel()
	standardRaw := buildStandardConwayBlock(t)
	for _, tc := range []struct {
		name        string
		extraFields []cbor.RawMessage
	}{
		{
			name:        "one extra field",
			extraFields: []cbor.RawMessage{{0xf4}},
		},
		{
			name: "three extra fields",
			extraFields: []cbor.RawMessage{
				{0xf4},
				{0xf6},
				{0xf6},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := testutil.ExtendConwayHeaderBody(
				t,
				standardRaw,
				tc.extraFields...)
			_, err := DecodeConwayBlock(raw)
			require.Error(t, err)
		})
	}
}

// The extended-header fallback stores the original input as the block's CBOR.
// cbor.Decode accepts a valid prefix and reports how many bytes it consumed, so
// without an explicit length check, bytes after the block would be persisted
// and re-served as part of it while strict decoders reject the same bytes.
func TestDecodeConwayBlockRejectsTrailingDataAfterLeiosExtendedBlock(
	t *testing.T,
) {
	t.Parallel()
	extendedRaw := testutil.ExtendConwayHeaderWithLeios(
		t,
		buildStandardConwayBlock(t),
	)
	// A single trailing byte is the smallest input that still decodes as a
	// valid block prefix; the fallback must reject it.
	raw := append(bytes.Clone(extendedRaw), 0x00)

	_, err := DecodeConwayBlock(raw)
	require.Error(t, err)
	assert.ErrorContains(t, err, "trailing data")
}
