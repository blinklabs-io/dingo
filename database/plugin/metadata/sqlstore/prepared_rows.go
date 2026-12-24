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

package sqlstore

import (
	"bytes"
	"fmt"
	"unsafe"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// preparedTransaction is what applying a transaction in a replay batch
// derives from the transaction alone, built before the write transaction
// applies it. Nothing in it depends on stored rows or on the transactions
// applied before it, so it is the same whichever goroutine builds it.
type preparedTransaction struct {
	hash  []byte
	slot  uint64
	index uint32
	// metadataValue is the located transaction metadata column.
	metadataValue []byte
	// produced holds the output rows without the ids the write assigns;
	// collateralReturn marks the collateral return output among them.
	produced         []models.Utxo
	collateralReturn []bool
	// content holds the detail rows queueTransactionContent queues, naming
	// transaction id 0 until the write substitutes the row's id.
	content rowBatch
	size    int64
}

var _ types.PreparedTransactionRows = (*preparedTransaction)(nil)

// EstimatedSizeBytes approximates the memory the prepared rows hold.
func (p *preparedTransaction) EstimatedSizeBytes() int64 {
	if p == nil {
		return 0
	}
	return p.size
}

// PrepareTransactionRows derives the rows of transaction that depend on its
// content alone: its output rows, its located metadata and the detail rows
// queueTransactionContent queues. locator and offsets are the ones the write
// will bind for the transaction's block. It returns nil when any derivation
// fails, leaving the write to derive the rows and report the error itself.
func (s *Store) PrepareTransactionRows(
	transaction lcommon.Transaction,
	slot uint64,
	index uint32,
	locator types.PayloadLocator,
	offsets types.CborOffsetSource,
) types.PreparedTransactionRows {
	if transaction == nil || s.liveUtxo != nil {
		return nil
	}
	locate := payloadLocate(locator)
	metadataValue, labels, err := s.transactionMetadata(transaction, locate)
	if err != nil {
		return nil
	}
	hash := transaction.Hash().Bytes()
	p := &preparedTransaction{
		hash:          hash,
		slot:          slot,
		index:         index,
		metadataValue: metadataValue,
	}
	p.content.enableSizeTracking()
	if err := s.queueTransactionContent(
		&p.content, 0, transaction, hash, slot, index, labels, locate,
	); err != nil {
		return nil
	}
	p.produced, p.collateralReturn, err = producedUtxoModels(
		transaction, slot, offsets,
	)
	if err != nil {
		return nil
	}
	p.size = p.content.EstimatedSizeBytes() + int64(len(metadataValue))
	for i := range p.produced {
		p.size += utxoModelSizeBytes(&p.produced[i])
	}
	return p
}

// SetPreparedRows sets the rows prepared for the next transaction applied
// through this accumulator.
func (a *transactionBatchAccumulator) SetPreparedRows(
	rows types.PreparedTransactionRows,
) {
	a.prepared, _ = rows.(*preparedTransaction)
}

// takePrepared returns the prepared rows when they were prepared for the
// transaction hash names at slot and index, and clears them either way, so
// they serve one write at most.
func (a *transactionBatchAccumulator) takePrepared(
	hash []byte,
	slot uint64,
	index uint32,
) *preparedTransaction {
	p := a.prepared
	a.prepared = nil
	if p == nil || p.slot != slot || p.index != index ||
		!bytes.Equal(p.hash, hash) {
		return nil
	}
	return p
}

// transactionMetadata returns transaction's metadata column and its label
// rows' values, located in the transaction's block. Only an API store
// records them.
func (s *Store) transactionMetadata(
	transaction lcommon.Transaction,
	locate locateFunc,
) ([]byte, []labelcodec.Entry, error) {
	if transaction.Metadata() == nil ||
		s.storageMode != types.StorageModeAPI {
		return nil, nil, nil
	}
	value, labels, err := labelcodec.EncodeAndExtract(transaction.Metadata())
	if err != nil {
		return nil, nil, fmt.Errorf("extract transaction metadata: %w", err)
	}
	if value == nil {
		return nil, labels, nil
	}
	if value, err = locate(value); err != nil {
		return nil, nil, fmt.Errorf("locate transaction metadata: %w", err)
	}
	for i := range labels {
		labels[i].CborValue, err = locate(labels[i].CborValue)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"locate metadata label %d: %w", labels[i].Label, err,
			)
		}
	}
	return value, labels, nil
}

// queueTransactionContent queues the detail rows of transaction that depend
// on its content alone, naming transactionID: its metadata labels, its mint
// and burn rows, and in an API store its witness, script and datum rows.
// The rows of each shape are queued in the order the rows of a separate
// derivation would be, which decides the first-wins content rows.
func (s *Store) queueTransactionContent(
	rows *rowBatch,
	transactionID int64,
	transaction lcommon.Transaction,
	hash []byte,
	slot uint64,
	index uint32,
	labels []labelcodec.Entry,
	locate locateFunc,
) error {
	s.applyTransactionMetadataLabels(rows, transactionID, slot, labels)
	s.applyTransactionAssetMintBurn(
		transaction, hash, transactionID, slot, index, rows,
	)
	if s.storageMode != types.StorageModeAPI {
		return nil
	}
	if err := queueTransactionWitnessRows(
		rows, transactionID, transaction, slot, locate,
	); err != nil {
		return err
	}
	if err := storeTransactionIndexedScripts(
		rows, transaction, slot, locate,
	); err != nil {
		return err
	}
	return storeTransactionDatumIndex(rows, transaction, slot, locate)
}

// addNamingTransaction queues every row of prepared, a batch queued naming
// no transaction row, naming transactionID instead. It takes the rows over.
func (b *rowBatch) addNamingTransaction(
	prepared *rowBatch,
	transactionID int64,
) {
	for _, entry := range prepared.entries {
		for _, row := range entry.rows {
			if entry.txIDCol >= 0 {
				row[entry.txIDCol] = transactionID
			}
			b.add(entry.shape, row...)
		}
	}
	prepared.clearRows()
}

// producedUtxoModels converts transaction's outputs to their rows, without
// the row ids the write assigns, and marks its collateral return.
func producedUtxoModels(
	transaction lcommon.Transaction,
	slot uint64,
	offsets types.CborOffsetSource,
) ([]models.Utxo, []bool, error) {
	produced := transaction.Produced()
	collateralReturn := transaction.CollateralReturn()
	out := make([]models.Utxo, 0, len(produced))
	isCollateralReturn := make([]bool, 0, len(produced))
	for _, output := range produced {
		model, err := models.UtxoLedgerToModel(output, slot)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"convert output %d: %w", output.Id.Index(), err,
			)
		}
		if offsets != nil {
			model.CborOffset = offsets.UtxoCborOffset(
				model.TxId, model.OutputIdx,
			)
		}
		out = append(out, model)
		isCollateralReturn = append(
			isCollateralReturn,
			collateralReturn != nil && output.Output == collateralReturn,
		)
	}
	return out, isCollateralReturn, nil
}

// nameProducedUtxoModels sets the producing transaction's row id and block
// position on its output rows.
func nameProducedUtxoModels(
	produced []models.Utxo,
	collateralReturn []bool,
	transactionID int64,
	index uint32,
) {
	for i := range produced {
		id := uint(transactionID) //nolint:gosec // row ids are positive
		if collateralReturn[i] {
			produced[i].CollateralReturnForTxID = &id
		} else {
			produced[i].TransactionID = &id
		}
		blockIndex := index
		produced[i].BlockIndex = &blockIndex
	}
}

// utxoModelSizeBytes approximates the memory a prepared output row retains:
// the models.Utxo and models.Asset values held in the produced slice, the
// byte slices they reference and the collateral return marker kept per
// output. Cbor is charged at its length: it views the decoded block's buffer,
// which the block budget already counts in full. The generic row charge does
// not apply, as no row slice is built until the write.
func utxoModelSizeBytes(u *models.Utxo) int64 {
	size := int64(unsafe.Sizeof(models.Utxo{})) +
		int64(unsafe.Sizeof(true)) + int64(len(u.Cbor)) +
		int64(cap(u.TxId)+cap(u.PaymentKey)+cap(u.StakingKey)+
			cap(u.CborOffset)+cap(u.Address)+cap(u.DatumHash)+
			cap(u.Datum)+cap(u.DatumOffset)+cap(u.ScriptRef)+
			cap(u.ReferenceScriptHash))
	assetSize := int64(unsafe.Sizeof(models.Asset{}))
	for i := range u.Assets[:cap(u.Assets)] {
		size += assetSize +
			int64(cap(u.Assets[i].PolicyId)+cap(u.Assets[i].Name))
	}
	return size
}
