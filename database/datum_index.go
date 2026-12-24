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
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// IndexBlockDatums records only the inline and witness datums carried by the
// transactions of one block. The caller owns txn so datum rows and its durable
// feature-progress update can commit atomically.
func (d *Database) IndexBlockDatums(
	transactions []lcommon.Transaction,
	slot uint64,
	offsets *BlockIngestionResult,
	txn *Txn,
) error {
	if txn == nil || txn.Metadata() == nil {
		return types.ErrNilTxn
	}
	if offsets == nil || offsets.Payloads == nil {
		return errors.New("datum index needs block payload offsets")
	}
	if err := d.requireStore("IndexBlockDatums"); err != nil {
		return err
	}
	indexer, ok := d.metadata.(metadata.DatumIndexer)
	if !ok {
		return fmt.Errorf(
			"metadata provider %T does not support datum indexing",
			d.metadata,
		)
	}
	bindPayloadLocator(txn.Metadata(), offsets)
	for i, transaction := range transactions {
		if err := indexer.IndexTransactionDatums(
			transaction,
			slot,
			txn.Metadata(),
		); err != nil {
			return fmt.Errorf("index datums from transaction %d: %w", i, err)
		}
	}
	return nil
}

// DeleteIndexedDatumsAtOrAfterSlot removes datum-index rows at the rollback
// boundary and beyond. The caller owns txn so deletion and its feature-progress
// rewind can commit or roll back atomically.
func (d *Database) DeleteIndexedDatumsAtOrAfterSlot(
	slot uint64,
	txn *Txn,
) error {
	if txn == nil || txn.Metadata() == nil {
		return types.ErrNilTxn
	}
	if err := d.requireStore("DeleteIndexedDatumsAtOrAfterSlot"); err != nil {
		return err
	}
	indexer, ok := d.metadata.(metadata.DatumIndexer)
	if !ok {
		return fmt.Errorf(
			"metadata provider %T does not support datum indexing",
			d.metadata,
		)
	}
	return indexer.DeleteDatumsAtOrAfterSlot(slot, txn.Metadata())
}

// DeleteIndexedDatumsBeforeSlot removes datum-index rows below slot. The caller
// owns txn so deletion and the floor that records it commit together.
func (d *Database) DeleteIndexedDatumsBeforeSlot(
	slot uint64,
	txn *Txn,
) error {
	if txn == nil || txn.Metadata() == nil {
		return types.ErrNilTxn
	}
	if err := d.requireStore("DeleteIndexedDatumsBeforeSlot"); err != nil {
		return err
	}
	indexer, ok := d.metadata.(metadata.DatumIndexer)
	if !ok {
		return fmt.Errorf(
			"metadata provider %T does not support datum indexing",
			d.metadata,
		)
	}
	return indexer.DeleteDatumsBeforeSlot(slot, txn.Metadata())
}
