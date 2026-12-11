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
	// txIndexBackfillSweepRetries bounds the retries of a sweep batch that
	// conflicts with a concurrent backfill merge.
	txIndexBackfillSweepRetries = 8
)

// ErrTxIndexBackfillConflict reports a historical transaction whose stored
// location differs from the canonical block being backfilled.
var ErrTxIndexBackfillConflict = errors.New(
	"badgerutxo: transaction index backfill conflicts with an existing row",
)

// ErrTxIndexBackfillStale reports a backfill merge that wrote nothing
// because a rollback ran, or a concurrent write committed, after the caller
// read its block. The block may no longer be one the ledger applied; the
// caller reads it again.
var ErrTxIndexBackfillStale = errors.New(
	"badgerutxo: the transaction index changed after the backfill read its block",
)

// TxIndexBackfillGuard is what a backfill reads before a block: the rollback
// counter its merge must still find, and the tip, after which the ledger has
// applied no block.
type TxIndexBackfillGuard struct {
	RollbackSeq uint64
	Tip         ocommon.Point
	HasTip      bool
}

// TxIndexBackfillGuard reads the rollback counter and the tip together.
func (s *Store) TxIndexBackfillGuard() (TxIndexBackfillGuard, error) {
	var g TxIndexBackfillGuard
	err := s.view(func(txn *badger.Txn) error {
		var err error
		if g.RollbackSeq, err = readRollbackSeq(txn); err != nil {
			return err
		}
		g.Tip, g.HasTip, err = readTip(txn)
		return err
	})
	return g, err
}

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

// txIndexBackfillOwnedBlock returns the slot and block hash of a well-formed
// ownership marker.
func txIndexBackfillOwnedBlock(marker []byte) (uint64, []byte) {
	rest := marker[len(txIndexBackfillOwnedPrefix):]
	return binary.BigEndian.Uint64(rest), rest[8 : 8+hashLen]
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
//
// rollbackSeq is the rollback counter (TxIndexBackfillGuard) the caller read
// before it read the rows' block. When rows are given and the counter has
// moved since, or a concurrent write conflicts, the merge writes nothing and
// returns ErrTxIndexBackfillStale: the block may have been rolled back, and a
// row for it would make the ledger skip an endorser block's transactions as
// already applied when it applies a block certifying that endorser block.
func (s *Store) MergeTxIndexBackfill(
	rows []TxIndexBackfillRow,
	progress TxIndexBackfillProgress,
	rollbackSeq uint64,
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
	err = s.update(func(txn *badger.Txn) error {
		old, err := readTxIndexBackfillProgress(txn)
		if err != nil {
			return err
		}
		if err := validateTxIndexBackfillAdvance(old, progress); err != nil {
			return err
		}
		if len(seen) > 0 {
			// Reading the counter in this transaction also makes a rollback
			// that commits concurrently fail this merge with a conflict.
			seq, err := readRollbackSeq(txn)
			if err != nil {
				return err
			}
			if seq != rollbackSeq {
				return ErrTxIndexBackfillStale
			}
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
	if errors.Is(err, badger.ErrConflict) {
		return fmt.Errorf("%w: %w", ErrTxIndexBackfillStale, err)
	}
	return err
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

// sweepTxIndexBackfillAboveTip deletes the backfill rows of blocks the ledger
// has not applied: those after the tip, and those at the tip's slot under
// another hash. Live apply writes no such row. A backfill merge can, for a
// block of a fork the chain switched to before the ledger rolled back to it,
// and the ledger would then skip that block's endorser-block transactions as
// already applied. A rollback runs this once its tip has moved back, and a
// store resumes it after a crash. A row live apply has since replaced loses
// only its ownership marker.
func (s *Store) sweepTxIndexBackfillAboveTip() error {
	for {
		var (
			swept int
			err   error
		)
		for range txIndexBackfillSweepRetries {
			swept, err = s.sweepTxIndexBackfillBatch()
			if !errors.Is(err, badger.ErrConflict) {
				break
			}
		}
		if err != nil {
			return fmt.Errorf(
				"badgerutxo: remove backfill rows above the tip: %w", err,
			)
		}
		if swept < txIndexBackfillResetBatch {
			return nil
		}
	}
}

func (s *Store) sweepTxIndexBackfillBatch() (int, error) {
	// A read first keeps the common case, nothing to remove, free of writes.
	var pending bool
	if err := s.view(func(txn *badger.Txn) error {
		markers, err := txIndexBackfillMarkersAboveTip(txn, 1)
		pending = len(markers) > 0
		return err
	}); err != nil || !pending {
		return 0, err
	}
	var swept int
	err := s.update(func(txn *badger.Txn) error {
		markers, err := txIndexBackfillMarkersAboveTip(
			txn, txIndexBackfillResetBatch,
		)
		if err != nil {
			return err
		}
		for _, marker := range markers {
			hash, _ := txIndexBackfillOwnedHash(marker)
			slot, blockHash := txIndexBackfillOwnedBlock(marker)
			rowKey := TxIndexKey(hash)
			value, found, err := getRow(txn, rowKey)
			if err != nil {
				return err
			}
			if found && len(value) == TxIndexValueHeaderLen+hashLen &&
				binary.BigEndian.Uint64(value) == slot &&
				bytes.Equal(value[TxIndexValueHeaderLen:], blockHash) {
				if err := txn.Delete(rowKey); err != nil {
					return err
				}
			}
			if err := txn.Delete(marker); err != nil {
				return err
			}
		}
		swept = len(markers)
		return nil
	})
	return swept, err
}

// txIndexBackfillMarkersAboveTip returns up to limit ownership markers of
// blocks after the tip or at its slot under another hash.
func txIndexBackfillMarkersAboveTip(
	txn *badger.Txn, limit int,
) ([][]byte, error) {
	tip, ok, err := readTip(txn)
	if err != nil || !ok {
		return nil, err
	}
	var markers [][]byte
	opts := badger.DefaultIteratorOptions
	opts.Prefix = txIndexBackfillOwnedPrefix
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	start := binary.BigEndian.AppendUint64(
		bytes.Clone(txIndexBackfillOwnedPrefix), tip.Slot,
	)
	for it.Seek(start); it.Valid() && len(markers) < limit; it.Next() {
		marker := it.Item().KeyCopy(nil)
		if _, err := txIndexBackfillOwnedHash(marker); err != nil {
			return nil, err
		}
		slot, blockHash := txIndexBackfillOwnedBlock(marker)
		if slot == tip.Slot && bytes.Equal(blockHash, tip.Hash) {
			continue
		}
		markers = append(markers, marker)
	}
	return markers, nil
}
