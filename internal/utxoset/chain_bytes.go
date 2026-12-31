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

package utxoset

import (
	"fmt"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// RestoreChainBytes gives every live output the block's transactions
// produced the exact bytes the block carries it in, and returns how many
// outputs it changed. It is for outputs a ledger-state import wrote: the
// import re-encodes each output from the snapshot, which does not keep its
// encoding, so only the producing block holds the bytes on chain. An output
// that is not live, spent or never imported, is skipped.
//
// The block's body is not verified again: blockCbor must be a block the node
// stored or read from certified immutable files.
//
// The change is not a change of the chain: it writes no journal record and
// leaves the tip alone, like RemoveZeroCoinOutputs.
func (s *Set) RestoreChainBytes(
	blockType uint,
	slot uint64,
	hash []byte,
	blockCbor []byte,
) (int, error) {
	var restored int
	err := s.RestoreChainBytesBatch(
		[]immutable.Block{{
			Type: blockType,
			Slot: slot,
			Hash: hash,
			Cbor: blockCbor,
		}},
		func(_ uint64, n int) error {
			restored = n
			return nil
		},
	)
	return restored, err
}

// RestoreChainBytesBatch restores the producing-block CBOR bytes for live
// outputs across a batch of blocks, invoking onBlock after each block is
// committed. If a block fails after partially committing replacements, onBlock
// is invoked with the partial count before returning the restoration error
// (any callback error on that path does not mask the restoration error).
// Batching the UTxO existence checks across blocks avoids per-transaction and
// per-block Badger view/iterator overhead.
func (s *Set) RestoreChainBytesBatch(
	blocks []immutable.Block,
	onBlock func(slot uint64, restored int) error,
) error {
	if len(blocks) == 0 {
		return nil
	}
	type decodedBlock struct {
		block  gledger.Block
		txIDs  [][32]byte
		hasTxs bool
	}
	decoded := make([]decodedBlock, len(blocks))
	var batchTxIDs [][32]byte
	for i := range blocks {
		b := &blocks[i]
		blk, err := models.DecodeBlockCbor(
			b.Type, b.Cbor,
			lcommon.VerifyConfig{SkipBodyHashValidation: true},
		)
		if err != nil {
			return fmt.Errorf(
				"utxoset: restore chain bytes: decode block at slot %d: %w",
				b.Slot, err,
			)
		}
		txs := blk.Transactions()
		if len(txs) == 0 {
			continue
		}
		decoded[i].block = blk
		decoded[i].hasTxs = true
		for _, tx := range txs {
			for _, u := range tx.Produced() {
				id := u.Id.Id()
				decoded[i].txIDs = append(decoded[i].txIDs, id)
				batchTxIDs = append(batchTxIDs, id)
			}
		}
	}
	live, err := s.store.HasOutputsOfBatch(batchTxIDs)
	if err != nil {
		return fmt.Errorf("utxoset: restore chain bytes: %w", err)
	}
	for i := range blocks {
		b := &blocks[i]
		n := 0
		if decoded[i].hasTxs {
			anyLive := false
			for _, id := range decoded[i].txIDs {
				if live[id] {
					anyLive = true
					break
				}
			}
			if anyLive {
				n, err = s.restoreDecodedBlock(
					b.Slot, b.Hash, b.Cbor, decoded[i].block, live,
				)
				if err != nil {
					if onBlock != nil && n > 0 {
						_ = onBlock(b.Slot, n)
					}
					return err
				}
			}
		}
		if onBlock != nil {
			if err := onBlock(b.Slot, n); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Set) restoreDecodedBlock(
	slot uint64,
	hash []byte,
	blockCbor []byte,
	block gledger.Block,
	live map[[32]byte]bool,
) (int, error) {
	// The indexer locates each output in the block and checks the range
	// against the decoded output, so the bytes stored are the block's own.
	utxoOffsets, err := database.NewBlockIndexer(slot, hash).ComputeUtxoOffsets(
		blockCbor,
		block,
		func(id [32]byte) bool { return live[id] },
	)
	if err != nil {
		return 0, fmt.Errorf(
			"utxoset: restore chain bytes: offsets of block at slot %d: %w",
			slot, err,
		)
	}
	outputs := make([]badgerutxo.Output, 0, len(utxoOffsets))
	for ref, off := range utxoOffsets {
		end := uint64(off.ByteOffset) + uint64(off.ByteLength)
		if end > uint64(len(blockCbor)) {
			return 0, fmt.Errorf(
				"utxoset: restore chain bytes: output %x#%d ends past the block",
				ref.TxId[:],
				ref.OutputIdx,
			)
		}
		outputs = append(outputs, badgerutxo.Output{
			Ref:  badgerutxo.NewRef(ref.TxId[:], ref.OutputIdx),
			Cbor: blockCbor[off.ByteOffset:end],
		})
	}
	n, err := s.store.ReplaceCbor(outputs)
	if err != nil {
		return n, fmt.Errorf("utxoset: restore chain bytes: %w", err)
	}
	return n, nil
}
