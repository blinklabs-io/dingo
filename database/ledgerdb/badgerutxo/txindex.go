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

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
)

// TxIndexValueHeaderLen covers the slot, position, era and validation flag.
// The optional block hash immediately follows it.
const TxIndexValueHeaderLen = 8 + 4 + 1 + 1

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

// TxIndexBackfillRow is one encoded transaction-index row with a block
// location. Key includes the transaction-index family tag.
type TxIndexBackfillRow struct {
	Key   []byte
	Value []byte
}

func txIndexBackfillBlockPrefix(slot uint64, blockHash []byte) []byte {
	key := make([]byte, 0, len(txIndexBackfillOwnedPrefix)+8+2*hashLen)
	key = append(key, txIndexBackfillOwnedPrefix...)
	key = binary.BigEndian.AppendUint64(key, slot)
	return append(key, blockHash...)
}

func txIndexBackfillOwnedKey(hash, value []byte) []byte {
	prefix := txIndexBackfillBlockPrefix(
		binary.BigEndian.Uint64(value), value[TxIndexValueHeaderLen:],
	)
	return append(prefix, hash...)
}

func txIndexBackfillOwnedHash(marker []byte) ([]byte, error) {
	if len(marker) != len(txIndexBackfillOwnedPrefix)+8+2*hashLen {
		return nil, fmt.Errorf(
			"badgerutxo: malformed transaction index backfill ownership key %x",
			marker,
		)
	}
	return marker[len(marker)-hashLen:], nil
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
		if len(row.Value) != TxIndexValueHeaderLen+hashLen {
			return fmt.Errorf(
				"badgerutxo: transaction index backfill row %x needs a block location",
				row.Key[1:],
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
				txIndexBackfillOwnedKey(row.Key[1:], row.Value),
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
		if err := s.update(func(txn *badger.Txn) error {
			for _, marker := range owned {
				hash, err := txIndexBackfillOwnedHash(marker)
				if err != nil {
					return err
				}
				_, stillOwned, err := getRow(txn, marker)
				if err != nil {
					return err
				}
				if !stillOwned {
					continue
				}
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

// AdjustTxIndexBackfill replaces durable progress and deletes the backfill
// rows of the given block. Rollback passes a nil point and moves only
// lineage. It refuses when no backfill has committed.
func (s *Store) AdjustTxIndexBackfill(
	expired *ocommon.Point,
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
	if expired != nil && len(expired.Hash) != hashLen {
		return fmt.Errorf(
			"badgerutxo: expiring block hash has %d bytes", len(expired.Hash),
		)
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
		if expired != nil {
			if err := expireTxIndexBackfillBlock(txn, *expired); err != nil {
				return err
			}
		}
		return txn.Set(txIndexBackfillKey, encodedProgress)
	})
}

func expireTxIndexBackfillBlock(txn *badger.Txn, point ocommon.Point) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = txIndexBackfillBlockPrefix(point.Slot, point.Hash)
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		marker := it.Item().KeyCopy(nil)
		hash, err := txIndexBackfillOwnedHash(marker)
		if err != nil {
			return err
		}
		rowKey := TxIndexKey(hash)
		value, found, err := getRow(txn, rowKey)
		if err != nil {
			return err
		}
		if !found || len(value) != TxIndexValueHeaderLen+hashLen ||
			binary.BigEndian.Uint64(value) != point.Slot ||
			!bytes.Equal(value[TxIndexValueHeaderLen:], point.Hash) {
			return fmt.Errorf(
				"badgerutxo: mismatched backfill ownership for tx %x",
				hash,
			)
		}
		if err := txn.Delete(rowKey); err != nil {
			return err
		}
		if err := txn.Delete(marker); err != nil {
			return err
		}
	}
	return nil
}
