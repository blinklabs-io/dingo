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
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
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
	block, err := models.DecodeBlockCbor(
		blockType, blockCbor,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	if err != nil {
		return 0, fmt.Errorf(
			"utxoset: restore chain bytes: decode block at slot %d: %w",
			slot, err,
		)
	}
	// Presence is read once per producing transaction: on a chain restored
	// from a recent snapshot most transactions have no live output left, and
	// most blocks then need no offsets at all.
	live := map[[32]byte]bool{}
	for _, tx := range block.Transactions() {
		for _, u := range tx.Produced() {
			id := u.Id.Id()
			if _, seen := live[id]; seen {
				continue
			}
			ok, err := s.store.HasOutputsOf(id[:])
			if err != nil {
				return 0, fmt.Errorf("utxoset: restore chain bytes: %w", err)
			}
			live[id] = ok
		}
	}
	anyLive := false
	for _, ok := range live {
		anyLive = anyLive || ok
	}
	if !anyLive {
		return 0, nil
	}
	// The indexer locates each output in the block and checks the range
	// against the decoded output, so the bytes stored are the block's own.
	offsets, err := database.NewBlockIndexer(slot, hash).ComputeOffsets(
		blockCbor, block,
	)
	if err != nil {
		return 0, fmt.Errorf(
			"utxoset: restore chain bytes: offsets of block at slot %d: %w",
			slot, err,
		)
	}
	var outputs []badgerutxo.Output
	for ref, off := range offsets.UtxoOffsets {
		if !live[ref.TxId] {
			continue
		}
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
