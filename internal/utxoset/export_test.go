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
	"context"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// PruneJournalForTest prunes the rollback journal below slot now.
func (s *Set) PruneJournalForTest(slot uint64) error {
	return s.store.PruneJournal(slot)
}

// CheckpointWriteBusyForTest reports whether a checkpoint write of this set is
// in progress, as another writer sees it.
func (s *Set) CheckpointWriteBusyForTest() bool {
	if s.ckptWrite.TryLock() {
		s.ckptWrite.Unlock()
		return false
	}
	return true
}

// PutSnapshotRowForTest stores row under tip as the store keeps it, with the
// row's value as given rather than as encodeSnapshot builds it.
func (s *Set) PutSnapshotRowForTest(
	tip ocommon.Point,
	row badgerutxo.SnapshotRow,
) error {
	_, err := s.store.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		SnapshotOps: []badgerutxo.SnapshotOp{{
			Kind: badgerutxo.SnapshotPut, Row: row,
		}},
	})
	return err
}

// StartEmptyForTest loads every ledger-state family empty, as Reconcile does
// for a set that starts at origin, so a test can apply changes to a new set
// and then reconcile it past origin.
func (s *Set) StartEmptyForTest() error {
	return s.store.LoadMissingFamiliesEmpty()
}

// StoreSizesForTest returns the Badger memtable and block cache sizes the set
// opened its store with; zero is Badger's default.
func (s *Set) StoreSizesForTest() (memTable, blockCache int64) {
	return s.memTableSize, s.blockCacheSize
}

// NewScratchForTest opens the scratch copy a re-import builds.
func (s *Set) NewScratchForTest(ctx context.Context) (*Set, error) {
	return s.newScratch(ctx)
}

// SetStoreSizesForTest changes the Badger sizes the set's scratch stores open
// with.
func (s *Set) SetStoreSizesForTest(memTable, blockCache int64) {
	s.memTableSize, s.blockCacheSize = memTable, blockCache
}

// ValidateCheckpointForTest runs the check a recovery makes of cp before
// restoring it.
func (s *Set) ValidateCheckpointForTest(
	ctx context.Context,
	cp Checkpoint,
) (ocommon.Point, error) {
	return s.validateCheckpoint(ctx, cp)
}

// StoreKeysForTest returns the key of every row the set's store holds, in key
// order.
func (s *Set) StoreKeysForTest() ([]string, error) {
	var keys []string
	err := s.store.Keys(nil, func(k []byte) error {
		keys = append(keys, string(k))
		return nil
	})
	return keys, err
}

// SetReplaceCborFaultForTest configures ReplaceCbor batch size and fault
// injection on the underlying Badger store.
func (s *Set) SetReplaceCborFaultForTest(
	maxPerTxn int,
	hook func(txnIndex int) error,
) {
	s.store.SetReplaceCborFaultForTest(maxPerTxn, hook)
}
