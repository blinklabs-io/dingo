// Copyright 2025 Blink Labs Software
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

package utxorpc

import (
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
)

// blockRef is an internal helper representation that can be adapted to
// different protobuf BlockRef / ChainPoint types.
type blockRef struct {
	Slot   uint64
	Hash   []byte
	Height uint64
}

// blockRefFromModel builds a blockRef from a database block model.
// Height is derived from the block number.
func blockRefFromModel(b models.Block) blockRef {
	return blockRef{
		Slot:   b.Slot,
		Hash:   b.Hash,
		Height: b.Number,
	}
}

// blockRefFromTip builds a blockRef from a chain tip.
//
// The tip already carries its own block number, so a chain point built from it
// needs no block lookup and cannot report a height that disagrees with the
// slot and hash beside it. Re-deriving the height from storage could fail,
// and `height` is a plain proto3 uint64 with no way to encode "unknown": a
// zero beside a non-origin point asserts the tip is the origin block, which a
// client cannot tell apart from the truth.
func blockRefFromTip(tip ochainsync.Tip) blockRef {
	return blockRef{
		Slot:   tip.Point.Slot,
		Hash:   tip.Point.Hash,
		Height: tip.BlockNumber,
	}
}

// anyChainBlockFromModel decodes a stored block via gouroboros ledger.Block and
// ledger.Block.Utxorpc, and attaches its native bytes (see nativeBlockBytes).
func anyChainBlockFromModel(
	version wireVersion,
	block models.Block,
) (*sync.AnyChainBlock, error) {
	native, err := nativeBlockBytes(block.Type, block.Cbor)
	if err != nil {
		return nil, err
	}
	return anyChainBlock(version, block, native)
}

// anyChainBlock is anyChainBlockFromModel for a caller that already built the
// block's native bytes, to charge them against a response budget first.
func anyChainBlock(
	version wireVersion,
	block models.Block,
	native []byte,
) (*sync.AnyChainBlock, error) {
	ret, err := block.Decode()
	if err != nil {
		return nil, err
	}
	tmpBlock, err := version.cardanoBlock(ret)
	if err != nil {
		return nil, fmt.Errorf("convert block: %w", err)
	}
	var acb sync.AnyChainBlock
	acb.Chain = &sync.AnyChainBlock_Cardano{Cardano: tmpBlock}
	acb.NativeBytes = native
	return &acb, nil
}

// nativeBlockBytes is a block's AnyChainBlock.native_bytes: the hard-fork
// combinator envelope [era tag, block] that cardano-node and Dolos return,
// with the stored block bytes embedded verbatim, never re-encoded.
//
// The era tag is the stored block type. gouroboros numbers block types as the
// Cardano envelope tags them (Byron epoch boundary 0, Byron main 1, Shelley 2,
// through Conway 7), the same tags block-fetch wraps blocks in. Byron has no
// separate era wrapper: the envelope encodes a Byron block as [0, ebb] or
// [1, main], which is this form with the Byron block type as the tag.
func nativeBlockBytes(blockType uint, raw []byte) ([]byte, error) {
	tag, err := cbor.Encode(uint64(blockType))
	if err != nil {
		return nil, fmt.Errorf("encode era tag: %w", err)
	}
	out := make([]byte, 0, 1+len(tag)+len(raw))
	out = append(out, 0x82) // definite-length array of two items
	out = append(out, tag...)
	return append(out, raw...), nil
}

// syncBlockRefFromModel builds sync.BlockRef for DumpHistory next_token cursors.
// Hash is copied so later mutations to the model slice do not affect the proto.
func syncBlockRefFromModel(b models.Block) *sync.BlockRef {
	r := blockRefFromModel(b)
	return &sync.BlockRef{
		Slot:   r.Slot,
		Hash:   append([]byte(nil), r.Hash...),
		Height: r.Height,
	}
}
