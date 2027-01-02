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

package database

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
)

// safeIntToUint32 converts an int to uint32, clamping to math.MaxUint32 on overflow.
// This is safe because we use this for byte offsets/lengths within blocks that
// are bounded by Cardano's protocol limits (~90KB max block body).
//
// n is compared as int64 rather than directly against the untyped constant
// math.MaxUint32: on a 32-bit platform int is 32 bits wide, and that
// constant does not fit in it, so the naive comparison fails to compile.
// int64 is wide enough to hold both n and math.MaxUint32 on every platform.
func safeIntToUint32(n int) uint32 {
	if n < 0 {
		return 0
	}
	if int64(n) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(n) // #nosec G115: bounds checked above
}

// BlockIngestionResult contains pre-computed offsets for all items in a block.
// This is computed during block ingestion and used to store offset references
// instead of duplicating CBOR data.
type BlockIngestionResult struct {
	// TxOffsets maps transaction hash to its CborOffset within the block.
	// This stores only the transaction body offset for backward compatibility.
	TxOffsets map[[32]byte]CborOffset

	// TxParts optionally holds the components used to reconstruct standalone
	// transaction CBOR.
	TxParts map[[32]byte]TxCborParts

	// UtxoOffsets maps UTxO reference to its CborOffset within the block
	UtxoOffsets map[UtxoRef]CborOffset

	// DatumOffsets optionally maps datum hashes to block offsets.
	DatumOffsets map[[32]byte]CborOffset

	// RedeemerOffsets optionally maps redeemer keys to block offsets.
	RedeemerOffsets map[common.RedeemerKey]CborOffset

	// ScriptOffsets optionally maps script hashes to block offsets.
	ScriptOffsets map[[32]byte]CborOffset

	// Payloads names payload bytes (datums, scripts, metadata, protocol
	// parameter updates) by their position in the block. It is nil when the
	// result was not computed from the block's CBOR.
	Payloads types.PayloadLocator
}

// BlockIndexer computes byte offsets for all items within a block.
// It uses gouroboros's ExtractTransactionOffsets for efficient offset extraction.
type BlockIndexer struct {
	blockSlot uint64
	blockHash [32]byte
	// blockHashErr records a hash that was not blockHashSize bytes. The
	// constructor has no error return, and every offset the indexer emits is
	// stamped with blockHash, so a wrong-length hash is reported from
	// ComputeOffsets rather than silently zero-padded into every record.
	blockHashErr error
}

// blockHashSize is the width of a Cardano block hash (Blake2b-256).
const blockHashSize = 32

// NewBlockIndexer creates a new BlockIndexer for the given block.
func NewBlockIndexer(slot uint64, hash []byte) *BlockIndexer {
	bi := &BlockIndexer{
		blockSlot: slot,
	}
	if len(hash) != blockHashSize {
		bi.blockHashErr = fmt.Errorf(
			"invalid block hash: expected %d bytes, got %d",
			blockHashSize,
			len(hash),
		)
		return bi
	}
	copy(bi.blockHash[:], hash)
	return bi
}

// ComputeOffsets extracts transaction body and UTxO output offsets from
// the block CBOR, along with a locator for indexed payloads.
func (bi *BlockIndexer) ComputeOffsets(
	blockCbor []byte,
	block ledger.Block,
) (*BlockIngestionResult, error) {
	return bi.computeOffsets(blockCbor, block, true, nil)
}

// ComputeUtxoOffsets extracts UTxO output byte offsets from blockCbor without
// building payload locators or transaction body offsets. When filterTx is
// non-nil, only outputs whose producing transaction ID passes filterTx are
// extracted.
func (bi *BlockIndexer) ComputeUtxoOffsets(
	blockCbor []byte,
	block ledger.Block,
	filterTx func([32]byte) bool,
) (map[UtxoRef]CborOffset, error) {
	res, err := bi.computeOffsets(blockCbor, block, false, filterTx)
	if err != nil {
		return nil, err
	}
	return res.UtxoOffsets, nil
}

func (bi *BlockIndexer) computeOffsets(
	blockCbor []byte,
	block ledger.Block,
	full bool,
	filterTx func([32]byte) bool,
) (*BlockIngestionResult, error) {
	if block == nil {
		return nil, errors.New("block cannot be nil")
	}
	if bi.blockHashErr != nil {
		return nil, bi.blockHashErr
	}

	var payloads types.PayloadLocator
	if full {
		var err error
		payloads, err = types.NewBlockPayloadLocator(
			bi.blockSlot, bi.blockHash[:], blockCbor,
		)
		if err != nil {
			return nil, err
		}
	}
	result := &BlockIngestionResult{
		UtxoOffsets: make(map[UtxoRef]CborOffset),
		Payloads:    payloads,
	}
	if full {
		result.TxOffsets = make(map[[32]byte]CborOffset)
	}

	// Avoid running the era-agnostic offset extractor on blocks that the
	// era decoder already proved have no transactions. Byron EBBs in
	// particular can otherwise be mistaken for a Shelley-style body layout.
	txs := block.Transactions()
	if len(txs) == 0 {
		return result, nil
	}

	// Extract transaction-level offsets from block CBOR
	txOffsets, err := common.ExtractTransactionOffsets(blockCbor)
	if err != nil {
		return nil, fmt.Errorf("extract transaction offsets: %w", err)
	}

	// Verify we have offsets for all transactions
	if len(txOffsets.Transactions) < len(txs) {
		return nil, fmt.Errorf(
			"transaction count mismatch: block has %d transactions but only %d offsets extracted",
			len(txs),
			len(txOffsets.Transactions),
		)
	}

	// Process each transaction
	for txIdx, tx := range txs {
		txLoc := txOffsets.Transactions[txIdx]
		txHash := tx.Hash()
		var txHashArray [32]byte
		copy(txHashArray[:], txHash.Bytes())

		if full {
			// Store transaction body offset for backward compatibility.
			result.TxOffsets[txHashArray] = CborOffset{
				BlockSlot:  bi.blockSlot,
				BlockHash:  bi.blockHash,
				ByteOffset: txLoc.Body.Offset,
				ByteLength: txLoc.Body.Length,
			}

			if err := bi.indexSubTransactionOffsets(txLoc, tx, result); err != nil {
				return nil, fmt.Errorf(
					"index sub-transactions for tx %s: %w",
					txHash.String(),
					err,
				)
			}
		}

		// Extract UTxO output offsets from transaction body
		if err := bi.extractOutputOffsets(
			blockCbor, txLoc, tx, result, filterTx,
		); err != nil {
			return nil, fmt.Errorf(
				"extract output offsets for tx %s: %w",
				txHash.String(),
				err,
			)
		}
	}

	return result, nil
}

func (bi *BlockIndexer) indexSubTransactionOffsets(
	txLoc common.TransactionLocation,
	tx common.Transaction,
	result *BlockIngestionResult,
) error {
	bodies := common.SubTransactionBodiesFromTransaction(tx)
	if len(bodies) == 0 {
		return nil
	}
	if len(bodies) != len(txLoc.SubTransactions) {
		return fmt.Errorf(
			"transaction has %d sub-transaction bodies but %d offset records",
			len(bodies),
			len(txLoc.SubTransactions),
		)
	}
	for idx, body := range bodies {
		loc := txLoc.SubTransactions[idx]
		hash := body.Id()
		var hashArray [32]byte
		copy(hashArray[:], hash.Bytes())
		result.TxOffsets[hashArray] = CborOffset{
			BlockSlot:  bi.blockSlot,
			BlockHash:  bi.blockHash,
			ByteOffset: loc.Body.Offset,
			ByteLength: loc.Body.Length,
		}
	}
	return nil
}

// extractOutputOffsets extracts byte offsets for each transaction output.
// Uses pre-computed output offsets from gouroboros when available,
// with fallback to byte searching for compatibility.
// Returns an error if offsets cannot be computed for any output.
func (bi *BlockIndexer) extractOutputOffsets(
	blockCbor []byte,
	txLoc common.TransactionLocation,
	tx common.Transaction,
	result *BlockIngestionResult,
	filterTx func([32]byte) bool,
) error {
	txHash := tx.Hash()
	produced := tx.Produced()
	if len(produced) == 0 {
		return nil
	}
	subBodies := common.SubTransactionBodiesFromTransaction(tx)

	// Fallback: structurally walk the transaction body and locate
	// the exact produced output value. Do not use raw substring
	// search; identical bytes can appear in non-output fields.
	for _, utxo := range produced {
		outputHash := utxo.Id.Id()
		var outputHashArray [32]byte
		copy(outputHashArray[:], outputHash.Bytes())
		if filterTx != nil && !filterTx(outputHashArray) {
			continue
		}
		ref := UtxoRef{
			TxId:      outputHashArray,
			OutputIdx: utxo.Id.Index(),
		}

		// Skip if we already have an offset for this output.
		if _, ok := result.UtxoOffsets[ref]; ok {
			continue
		}
		outputLoc := txLoc
		if outputHash != txHash {
			found := false
			for subIdx, body := range subBodies {
				if body.Id() != outputHash {
					continue
				}
				if subIdx >= len(txLoc.SubTransactions) {
					return fmt.Errorf(
						"sub-transaction %s has no offset record",
						outputHash,
					)
				}
				outputLoc = txLoc.SubTransactions[subIdx]
				found = true
				break
			}
			if !found {
				return fmt.Errorf(
					"produced output references unknown transaction body %s",
					outputHash,
				)
			}
		}
		outputIdx := int(utxo.Id.Index())
		if outputIdx < len(outputLoc.Outputs) {
			loc := outputLoc.Outputs[outputIdx]
			end := uint64(loc.Offset) + uint64(loc.Length)
			if end > uint64(len(blockCbor)) {
				return fmt.Errorf("output %d offset exceeds block size", utxo.Id.Index())
			}
			outputCbor := utxo.Output.Cbor()
			if len(outputCbor) == 0 || !bytes.Equal(blockCbor[loc.Offset:end], outputCbor) {
				return fmt.Errorf(
					"output %d: indexed CBOR range does not match produced output",
					utxo.Id.Index(),
				)
			}
			result.UtxoOffsets[ref] = CborOffset{
				BlockSlot:  bi.blockSlot,
				BlockHash:  bi.blockHash,
				ByteOffset: loc.Offset,
				ByteLength: loc.Length,
			}
			continue
		}

		bodyStart := outputLoc.Body.Offset
		bodyEnd := outputLoc.Body.Offset + outputLoc.Body.Length
		if bodyEnd > safeIntToUint32(len(blockCbor)) {
			return fmt.Errorf(
				"output %d: body end (%d) exceeds block size (%d)",
				utxo.Id.Index(),
				bodyEnd,
				len(blockCbor),
			)
		}

		bodyBytes := blockCbor[bodyStart:bodyEnd]
		offset, length, found, err := txBodyProducedOutputRange(
			bodyBytes,
			bodyStart,
			utxo.Id.Index(),
		)
		if err != nil {
			return fmt.Errorf(
				"output %d: locate structural CBOR range: %w",
				utxo.Id.Index(),
				err,
			)
		}
		if !found {
			return fmt.Errorf(
				"output %d: structural CBOR range not found in transaction body",
				utxo.Id.Index(),
			)
		}
		end := uint64(offset) + uint64(length)
		if end > uint64(len(blockCbor)) {
			return fmt.Errorf(
				"output %d: structural range [%d:%d] exceeds block size %d",
				utxo.Id.Index(),
				offset,
				end,
				len(blockCbor),
			)
		}
		outputCbor := utxo.Output.Cbor()
		if len(outputCbor) == 0 {
			return fmt.Errorf(
				"output %d has no CBOR data - cannot verify offset",
				utxo.Id.Index(),
			)
		}
		start := int(offset) // #nosec G115 -- bounds checked above
		stop := int(end)     // #nosec G115 -- bounds checked above
		if !bytes.Equal(blockCbor[start:stop], outputCbor) {
			return fmt.Errorf(
				"output %d: structural CBOR range does not match produced output",
				utxo.Id.Index(),
			)
		}

		result.UtxoOffsets[ref] = CborOffset{
			BlockSlot:  bi.blockSlot,
			BlockHash:  bi.blockHash,
			ByteOffset: offset,
			ByteLength: length,
		}
	}

	return nil
}

var _ types.CborOffsetSource = (*BlockIngestionResult)(nil)

// UtxoCborOffset returns the encoded entry of an output of the block, or nil.
func (r *BlockIngestionResult) UtxoCborOffset(
	txID []byte,
	outputIdx uint32,
) []byte {
	var ref UtxoRef
	if copy(ref.TxId[:], txID) != len(ref.TxId) || len(txID) != len(ref.TxId) {
		return nil
	}
	ref.OutputIdx = outputIdx
	offset, ok := r.UtxoOffsets[ref]
	if !ok {
		return nil
	}
	return EncodeUtxoOffset(&offset)
}

// TransactionCborOffset returns the encoded entry of a transaction of the
// block, or nil.
func (r *BlockIngestionResult) TransactionCborOffset(hash []byte) []byte {
	var key [32]byte
	if copy(key[:], hash) != len(key) || len(hash) != len(key) {
		return nil
	}
	offset, ok := r.TxOffsets[key]
	if !ok {
		return nil
	}
	return EncodeTxOffset(&offset)
}
