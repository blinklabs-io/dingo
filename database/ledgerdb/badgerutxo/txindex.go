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

package badgerutxo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

const (
	txIndexBackfillVersion    = byte(1)
	txIndexBackfillFixedLen   = 1 + 1 + 8 + 8 + 1
	txIndexBackfillLineageLen = 8 + 8 + hashLen
	txIndexBackfillResetBatch = 256
)

// ErrTxIndexBackfillConflict reports a historical transaction whose stored
// location differs from the canonical block being backfilled.
var ErrTxIndexBackfillConflict = errors.New(
	"badgerutxo: transaction index backfill conflicts with an existing row",
)

// TxIndexBackfillLineage identifies the last canonical block committed by a
// transaction-index backfill.
type TxIndexBackfillLineage struct {
	Index uint64
	Slot  uint64
	Hash  []byte
}

// TxIndexBackfillProgress is the durable transaction-index backfill state.
// Cursor is the next canonical block index to seek. Floor is the earliest
// covered slot. Complete becomes visible atomically with the final rows.
type TxIndexBackfillProgress struct {
	Cursor   uint64
	Floor    uint64
	Complete bool
	Lineage  *TxIndexBackfillLineage
}

// TxIndexBackfillRow is one encoded transaction-index row. Key includes the
// transaction-index family tag.
type TxIndexBackfillRow struct {
	Key   []byte
	Value []byte
}

func txIndexBackfillOwnedKey(hash []byte) []byte {
	key := make([]byte, 0, len(txIndexBackfillOwnedPrefix)+len(hash))
	key = append(key, txIndexBackfillOwnedPrefix...)
	return append(key, hash...)
}

// TxIndexKey is the key of a transaction's index row.
func TxIndexKey(hash []byte) []byte {
	return append([]byte{TxIndexTag}, hash...)
}

// LoadTxIndex replaces the store's transaction index with the rows feed
// supplies, and marks it loaded.
func (s *Store) LoadTxIndex(
	feed func(put func(k, v []byte) error) error,
) error {
	return s.loadFamily(TxIndexTag, txIndexKey, "transaction index", feed)
}

// TxHashesChangedAfter lists the hash of every transaction whose index row
// changed after slot, as far back as the rollback journal reaches.
func (s *Store) TxHashesChangedAfter(slot uint64) ([][]byte, error) {
	keys, err := s.RowKeysChangedAfter([]byte{TxIndexTag}, slot)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(keys))
	for _, k := range keys {
		out = append(out, k[1:])
	}
	return out, nil
}

// TxIndexLoaded reports whether the store holds the transaction index up to
// its tip.
func (s *Store) TxIndexLoaded() (bool, error) {
	return s.hasMarker(txIndexKey)
}

func encodeTxIndexBackfillProgress(p TxIndexBackfillProgress) ([]byte, error) {
	lineageLen := 0
	if p.Lineage != nil {
		if len(p.Lineage.Hash) != hashLen {
			return nil, fmt.Errorf(
				"badgerutxo: transaction index backfill lineage hash has %d bytes",
				len(p.Lineage.Hash),
			)
		}
		if p.Lineage.Index == ^uint64(0) || p.Cursor != p.Lineage.Index+1 {
			return nil, errors.New(
				"badgerutxo: transaction index backfill cursor does not follow its lineage",
			)
		}
		if p.Floor > p.Lineage.Slot {
			return nil, errors.New(
				"badgerutxo: transaction index backfill floor is after its lineage",
			)
		}
		lineageLen = txIndexBackfillLineageLen
	}
	v := make([]byte, txIndexBackfillFixedLen+lineageLen)
	v[0] = txIndexBackfillVersion
	if p.Complete {
		v[1] = 1
	}
	binary.BigEndian.PutUint64(v[2:], p.Cursor)
	binary.BigEndian.PutUint64(v[10:], p.Floor)
	if p.Lineage != nil {
		v[18] = 1
		binary.BigEndian.PutUint64(v[19:], p.Lineage.Index)
		binary.BigEndian.PutUint64(v[27:], p.Lineage.Slot)
		copy(v[35:], p.Lineage.Hash)
	}
	return v, nil
}

func decodeTxIndexBackfillProgress(v []byte) (TxIndexBackfillProgress, error) {
	if len(v) != txIndexBackfillFixedLen &&
		len(v) != txIndexBackfillFixedLen+txIndexBackfillLineageLen {
		return TxIndexBackfillProgress{}, fmt.Errorf(
			"badgerutxo: malformed transaction index backfill progress of %d bytes",
			len(v),
		)
	}
	if v[0] != txIndexBackfillVersion || v[1] > 1 || v[18] > 1 ||
		(v[18] == 0 && len(v) != txIndexBackfillFixedLen) ||
		(v[18] == 1 && len(v) != txIndexBackfillFixedLen+txIndexBackfillLineageLen) {
		return TxIndexBackfillProgress{}, errors.New(
			"badgerutxo: malformed transaction index backfill progress",
		)
	}
	p := TxIndexBackfillProgress{
		Cursor:   binary.BigEndian.Uint64(v[2:]),
		Floor:    binary.BigEndian.Uint64(v[10:]),
		Complete: v[1] == 1,
	}
	if v[18] == 1 {
		p.Lineage = &TxIndexBackfillLineage{
			Index: binary.BigEndian.Uint64(v[19:]),
			Slot:  binary.BigEndian.Uint64(v[27:]),
			Hash:  bytes.Clone(v[35:]),
		}
	}
	if _, err := encodeTxIndexBackfillProgress(p); err != nil {
		return TxIndexBackfillProgress{}, err
	}
	return p, nil
}

func readTxIndexBackfillProgress(
	txn *badger.Txn,
) (*TxIndexBackfillProgress, error) {
	item, err := txn.Get(txIndexBackfillKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	v, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	p, err := decodeTxIndexBackfillProgress(v)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func validateTxIndexBackfillAdvance(
	old *TxIndexBackfillProgress,
	next TxIndexBackfillProgress,
) error {
	if old == nil {
		return nil
	}
	if next.Cursor < old.Cursor {
		return errors.New(
			"badgerutxo: transaction index backfill cursor moved backwards",
		)
	}
	if next.Floor != old.Floor {
		return errors.New(
			"badgerutxo: transaction index backfill floor changed",
		)
	}
	if old.Complete && !next.Complete {
		return errors.New(
			"badgerutxo: completed transaction index backfill became incomplete",
		)
	}
	if next.Cursor == old.Cursor {
		if (old.Lineage == nil) != (next.Lineage == nil) {
			return errors.New(
				"badgerutxo: transaction index backfill lineage changed without progress",
			)
		}
		if old.Lineage != nil && (old.Lineage.Index != next.Lineage.Index ||
			old.Lineage.Slot != next.Lineage.Slot ||
			!bytes.Equal(old.Lineage.Hash, next.Lineage.Hash)) {
			return errors.New(
				"badgerutxo: transaction index backfill lineage changed without progress",
			)
		}
	}
	return nil
}

// TxIndexBackfillProgress returns the durable transaction-index backfill state,
// or nil when no batch has committed.
func (s *Store) TxIndexBackfillProgress() (*TxIndexBackfillProgress, error) {
	var ret *TxIndexBackfillProgress
	err := s.view(func(txn *badger.Txn) error {
		var err error
		ret, err = readTxIndexBackfillProgress(txn)
		return err
	})
	return ret, err
}

// MergeTxIndexBackfill atomically merges historical rows and advances the
// durable cursor. It preserves identical live rows and refuses a conflicting
// location. Historical rows are outside the live rollback journal.
func (s *Store) MergeTxIndexBackfill(
	rows []TxIndexBackfillRow,
	progress TxIndexBackfillProgress,
) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	s.txIndexBackfillMu.Lock()
	defer s.txIndexBackfillMu.Unlock()
	encodedProgress, err := encodeTxIndexBackfillProgress(progress)
	if err != nil {
		return err
	}
	seen := make(map[string][]byte, len(rows))
	for _, row := range rows {
		if len(row.Key) != 1+hashLen || row.Key[0] != TxIndexTag {
			return fmt.Errorf(
				"badgerutxo: %x is not a transaction index backfill key",
				row.Key,
			)
		}
		key := string(row.Key)
		if prior, ok := seen[key]; ok && !bytes.Equal(prior, row.Value) {
			return fmt.Errorf("%w: %x", ErrTxIndexBackfillConflict, row.Key[1:])
		}
		seen[key] = row.Value
	}
	return s.update(func(txn *badger.Txn) error {
		old, err := readTxIndexBackfillProgress(txn)
		if err != nil {
			return err
		}
		if err := validateTxIndexBackfillAdvance(old, progress); err != nil {
			return err
		}
		for key := range seen {
			row := TxIndexBackfillRow{Key: []byte(key), Value: seen[key]}
			stored, found, err := getRow(txn, row.Key)
			if err != nil {
				return err
			}
			if found {
				if !bytes.Equal(stored, row.Value) {
					return fmt.Errorf(
						"%w: %x", ErrTxIndexBackfillConflict, row.Key[1:],
					)
				}
				continue
			}
			if err := txn.Set(row.Key, row.Value); err != nil {
				return err
			}
			if err := txn.Set(
				txIndexBackfillOwnedKey(row.Key[1:]),
				loadedMarker,
			); err != nil {
				return err
			}
		}
		return txn.Set(txIndexBackfillKey, encodedProgress)
	})
}

// ResetTxIndexBackfill clears durable readiness, then deletes only rows the
// historical worker inserted. A crash leaves completion absent and ownership
// markers for the remaining rows, so retrying the reset finishes safely.
func (s *Store) ResetTxIndexBackfill() error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	s.txIndexBackfillMu.Lock()
	defer s.txIndexBackfillMu.Unlock()
	if err := s.update(func(txn *badger.Txn) error {
		return txn.Delete(txIndexBackfillKey)
	}); err != nil {
		return err
	}
	for {
		var owned [][]byte
		if err := s.view(func(txn *badger.Txn) error {
			opts := badger.DefaultIteratorOptions
			opts.Prefix = txIndexBackfillOwnedPrefix
			opts.PrefetchValues = false
			it := txn.NewIterator(opts)
			defer it.Close()
			for it.Rewind(); it.Valid() && len(owned) < txIndexBackfillResetBatch; it.Next() {
				owned = append(owned, it.Item().KeyCopy(nil))
			}
			return nil
		}); err != nil {
			return err
		}
		if len(owned) == 0 {
			return nil
		}
		if s.afterTxIndexBackfillOwnedScan != nil {
			s.afterTxIndexBackfillOwnedScan()
		}
		for _, marker := range owned {
			if len(marker) != len(txIndexBackfillOwnedPrefix)+hashLen {
				return fmt.Errorf(
					"badgerutxo: malformed transaction index backfill ownership key %x",
					marker,
				)
			}
		}
		if err := s.update(func(txn *badger.Txn) error {
			for _, marker := range owned {
				_, stillOwned, err := getRow(txn, marker)
				if err != nil {
					return err
				}
				if !stillOwned {
					continue
				}
				hash := marker[len(txIndexBackfillOwnedPrefix):]
				if err := txn.Delete(TxIndexKey(hash)); err != nil {
					return err
				}
				if err := txn.Delete(marker); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
}

// AdjustTxIndexBackfill atomically deletes the rows the historical worker
// inserted for hashes and replaces the durable progress. It serves history
// expiry, which raises the floor past a block's transactions, and rollback,
// which moves the lineage back to the last block both chains share. Rows live
// apply owns are left alone. It refuses when no backfill has committed.
func (s *Store) AdjustTxIndexBackfill(
	hashes [][]byte,
	progress TxIndexBackfillProgress,
) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	s.txIndexBackfillMu.Lock()
	defer s.txIndexBackfillMu.Unlock()
	encodedProgress, err := encodeTxIndexBackfillProgress(progress)
	if err != nil {
		return err
	}
	for _, hash := range hashes {
		if len(hash) != hashLen {
			return fmt.Errorf(
				"badgerutxo: %x is not a transaction hash",
				hash,
			)
		}
	}
	return s.update(func(txn *badger.Txn) error {
		old, err := readTxIndexBackfillProgress(txn)
		if err != nil {
			return err
		}
		if old == nil {
			return errors.New(
				"badgerutxo: no transaction index backfill to adjust",
			)
		}
		for _, hash := range hashes {
			marker := txIndexBackfillOwnedKey(hash)
			_, owned, err := getRow(txn, marker)
			if err != nil {
				return err
			}
			if !owned {
				continue
			}
			if err := txn.Delete(TxIndexKey(hash)); err != nil {
				return err
			}
			if err := txn.Delete(marker); err != nil {
				return err
			}
		}
		return txn.Set(txIndexBackfillKey, encodedProgress)
	})
}
