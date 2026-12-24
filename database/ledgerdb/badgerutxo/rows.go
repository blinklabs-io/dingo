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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/dgraph-io/badger/v4"
)

// RowPut sets the row under Key to Value, or deletes it when Delete is
// set, as of the change at Slot. Key is the row's full primary key.
type RowPut struct {
	Slot   uint64
	Key    []byte
	Value  []byte
	Delete bool
	// WipeRewardEpoch, with Key the epoch as 8 bytes BE, deletes every
	// reward output row of that epoch, without a journal entry. It orders
	// with the other puts of the batch.
	WipeRewardEpoch bool
	// TombstonePrefix, with Key a prefix no row of the store holds yet,
	// records that the rows written under it from this batch on did not
	// exist before Slot: a rollback past Slot deletes every row under Key, and
	// RowAt and RowsAt as of an earlier slot find none. One journal entry
	// stands for the whole prefix, however many rows later fill it.
	TombstonePrefix bool
	// WipePrefix deletes every row under Key, without a journal entry.
	WipePrefix bool
	// SkipJournal writes the row with no journal entry of its own, which is
	// exact only under a prefix the batch or an earlier one tombstoned at
	// or before Slot: a rollback then drops the row with the prefix.
	SkipJournal bool
	// TombstoneIfEmpty is TombstonePrefix for a prefix that may already hold
	// rows: the tombstone is kept when the state journal holds one for Key at
	// Slot, written when no row is under Key and the journal holds no entry at
	// Slot for a row under it, and otherwise not written.
	TombstoneIfEmpty bool
	// UnlessTombstoned, a prefix of Key, writes the row with no journal entry
	// of its own when the state journal holds a range tombstone for that
	// prefix at Slot, and journals it otherwise. Under such a tombstone a
	// rollback past Slot drops the row with the prefix, and a rollback to
	// Slot or later keeps the change, so its entry would never be used.
	UnlessTombstoned []byte
}

// tombstoneMark is the first byte of a state journal entry that records a
// range tombstone; an entry of a row starts with 0 or 1.
const tombstoneMark byte = 2

func stateJournalKey(slot uint64, pk []byte) []byte {
	k := make([]byte, 0, 9+len(pk))
	k = append(k, StateJournalTag)
	k = binary.BigEndian.AppendUint64(k, slot)
	return append(k, pk...)
}

// getRow returns the value of the row under pk.
func getRow(txn *badger.Txn, pk []byte) ([]byte, bool, error) {
	item, err := txn.Get(pk)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	v, err := item.ValueCopy(nil)
	return v, err == nil, err
}

// setRow sets the row under pk to value, or deletes it for a nil value. An
// account keeps its secondary keys in step.
func setRow(txn *badger.Txn, pk, value []byte, present bool) error {
	if len(pk) > 0 && pk[0] == AccountTag {
		cred := pk[1:]
		if len(cred) < 1 {
			return errMalformedAccount
		}
		if !present {
			return setAccount(txn, cred[0], cred[1:], nil)
		}
		r, err := decodeAccount(cred, value)
		if err != nil {
			return err
		}
		return setAccount(txn, cred[0], cred[1:], &r)
	}
	if len(pk) > 0 && pk[0] == RewardOutputTag {
		if pt := powerOf(txn); pt != nil {
			var amount uint64
			if present {
				var err error
				if amount, _, _, err = DecodeRewardOutputValue(value); err != nil {
					return err
				}
			}
			if err := pt.rewardOutput(txn, pk, amount, present); err != nil {
				return err
			}
		}
	}
	if !present {
		return txn.Delete(pk)
	}
	return txn.Set(pk, value)
}

// journalRow records the row under pk as it is before its first change at
// slot.
func journalRow(txn *badger.Txn, slot uint64, pk []byte) error {
	jk := stateJournalKey(slot, pk)
	_, err := txn.Get(jk)
	if err == nil {
		return nil
	}
	if !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	old, had, err := getRow(txn, pk)
	if err != nil {
		return err
	}
	before := []byte{0}
	if had {
		before = append([]byte{1}, old...)
	}
	noteSlotWrite(txn, StateJournalTag, slot)
	return txn.Set(jk, before)
}

func takeTxIndexBackfillOwnership(
	txn *badger.Txn,
	slot uint64,
	key []byte,
) error {
	value, found, err := getRow(txn, key)
	if err != nil || !found {
		return err
	}
	// Only rows with an exact block location can come from the backfill.
	if len(value) != TxIndexValueHeaderLen+hashLen {
		return nil
	}
	marker := txIndexBackfillOwnedKey(key[1:], value)
	_, owned, err := getRow(txn, marker)
	if err != nil || !owned {
		return err
	}
	if err := journalRow(txn, slot, marker); err != nil {
		return err
	}
	return txn.Delete(marker)
}

// tombstonedAt reports whether the state journal holds a range tombstone for
// prefix at slot.
func tombstonedAt(txn *badger.Txn, slot uint64, prefix []byte) (bool, error) {
	item, err := txn.Get(stateJournalKey(slot, prefix))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	tomb := false
	err = item.Value(func(v []byte) error {
		tomb = len(v) > 0 && v[0] == tombstoneMark
		return nil
	})
	return tomb, err
}

// journaledAt reports whether the state journal holds an entry at slot for
// prefix or any row under it.
func journaledAt(txn *badger.Txn, slot uint64, prefix []byte) bool {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = stateJournalKey(slot, prefix)
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	it.Rewind()
	return it.Valid()
}

// holdsRow reports whether any row is under prefix.
func holdsRow(txn *badger.Txn, prefix []byte) bool {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	it.Rewind()
	return it.Valid()
}

func putRows(txn *badger.Txn, puts []RowPut) error {
	// tombstoned caches tombstonedAt for the prefixes the puts name, by
	// their state journal key.
	tombstoned := map[string]bool{}
	isTombstoned := func(slot uint64, prefix []byte) (bool, error) {
		k := string(stateJournalKey(slot, prefix))
		if v, ok := tombstoned[k]; ok {
			return v, nil
		}
		v, err := tombstonedAt(txn, slot, prefix)
		if err == nil {
			tombstoned[k] = v
		}
		return v, err
	}
	for _, p := range puts {
		if p.TombstoneIfEmpty {
			if len(p.Key) == 0 || p.Key[0] == AccountTag {
				return errors.New(
					"badgerutxo: a prefix put needs a non-account prefix",
				)
			}
			held, err := isTombstoned(p.Slot, p.Key)
			if err != nil {
				return err
			}
			// A row under the prefix changed at Slot, such as one deleted
			// there, may have been there before Slot, so a rollback past
			// Slot must restore it rather than drop the prefix.
			if held || holdsRow(txn, p.Key) || journaledAt(txn, p.Slot, p.Key) {
				continue
			}
			if err := tombstonePrefix(txn, p.Slot, p.Key); err != nil {
				return err
			}
			tombstoned[string(stateJournalKey(p.Slot, p.Key))] = true
			continue
		}
		if p.WipeRewardEpoch {
			// The wipe is as large as the epoch, so applyChunked runs it in
			// bounded transactions of its own and never hands it here.
			return errors.New(
				"badgerutxo: a reward epoch wipe is applied in its own transactions",
			)
		}
		if p.TombstonePrefix || p.WipePrefix {
			if len(p.Key) == 0 || p.Key[0] == AccountTag ||
				(p.TombstonePrefix && p.WipePrefix) {
				return errors.New(
					"badgerutxo: a prefix put needs one operation on a non-account prefix",
				)
			}
			if p.TombstonePrefix {
				if err := tombstonePrefix(txn, p.Slot, p.Key); err != nil {
					return err
				}
				continue
			}
			if err := deletePrefixKeys(txn, p.Key); err != nil {
				return err
			}
			continue
		}
		if len(p.Key) == 0 || p.Key[0] == AccountTag {
			return errors.New("badgerutxo: a row put needs a non-account key")
		}
		skip := p.SkipJournal
		if !skip && p.UnlessTombstoned != nil {
			if !bytes.HasPrefix(p.Key, p.UnlessTombstoned) {
				return errors.New(
					"badgerutxo: a row's tombstone prefix is not a prefix of its key",
				)
			}
			var err error
			if skip, err = isTombstoned(p.Slot, p.UnlessTombstoned); err != nil {
				return err
			}
		}
		if !skip {
			if err := journalRow(txn, p.Slot, p.Key); err != nil {
				return err
			}
		}
		if !p.Delete && p.Key[0] == TxIndexTag {
			if err := takeTxIndexBackfillOwnership(txn, p.Slot, p.Key); err != nil {
				return err
			}
		}
		if err := setRow(txn, p.Key, p.Value, !p.Delete); err != nil {
			return err
		}
	}
	return nil
}

// tombstonePrefix records that nothing under prefix existed before slot.
func tombstonePrefix(txn *badger.Txn, slot uint64, prefix []byte) error {
	noteSlotWrite(txn, StateJournalTag, slot)
	return txn.Set(stateJournalKey(slot, prefix), []byte{tombstoneMark})
}

// deletePrefixKeys deletes every row under prefix.
func deletePrefixKeys(txn *badger.Txn, prefix []byte) error {
	var keys [][]byte
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	for it.Rewind(); it.Valid(); it.Next() {
		keys = append(keys, it.Item().KeyCopy(nil))
	}
	it.Close()
	return deleteKeys(txn, keys)
}

// tombstonedPrefixes returns the prefixes of the range tombstones after slot.
func (s *Store) tombstonedPrefixes(slot uint64) ([][]byte, error) {
	var prefixes [][]byte
	err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte{StateJournalTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(slotKey(StateJournalTag, slot+1)); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) <= 9 {
				continue
			}
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			if len(v) > 0 && v[0] == tombstoneMark {
				prefixes = append(prefixes, bytes.Clone(k[9:]))
			}
		}
		return nil
	})
	return prefixes, err
}

// deletePrefixes deletes the rows under each prefix ahead of a rollback that
// undoes their range tombstones, each in as many transactions as it needs, so
// the rollback's own transactions find the prefixes empty. A caller stops
// between this and the rollback only with a mark recorded first.
func (s *Store) deletePrefixes(prefixes [][]byte) error {
	for _, prefix := range prefixes {
		if err := s.deletePrefixRows(prefix); err != nil {
			return err
		}
	}
	return nil
}

// WipePrefixRows deletes every row under prefix without journal entries, as
// RowPut.WipePrefix does, in as many transactions as it takes. It is for a
// caller that wipes ahead of a batch, outside any lock of its own, so a large
// wipe does not run inside one. A stop part way leaves the prefix partly
// deleted, and a second call finishes it.
//
// prefix must be one whole epoch, the tag and the 8-byte epoch, of the reward
// stake input, derived reward or reward cursor rows: no other family is
// maintained alongside those, so a wipe of one needs no lock the batch writers
// hold. A longer prefix would delete part of an epoch and is refused.
func (s *Store) WipePrefixRows(prefix []byte) error {
	if len(prefix) != 9 || (prefix[0] != RewardStakeInputTag &&
		prefix[0] != RewardDerivedTag && prefix[0] != RewardCursorTag) {
		return errors.New(
			"badgerutxo: a prefix wipe needs one epoch of the reward stake " +
				"input, derived or cursor rows",
		)
	}
	return s.deletePrefixRows(prefix)
}

// deletePrefixRows deletes every row under prefix in as many transactions as
// it takes.
func (s *Store) deletePrefixRows(prefix []byte) error {
	// These deletes bypass the writers the DRep power rows follow.
	if len(prefix) > 0 && (prefix[0] == AccountTag || prefix[0] == AggTag ||
		prefix[0] == RewardOutputTag) {
		if err := s.invalidateDRepPower(); err != nil {
			return err
		}
		if prefix[0] != RewardOutputTag {
			if err := s.InvalidatePoolStake(); err != nil {
				return err
			}
		}
	}
	wb := s.newWriteBatch()
	defer wb.Cancel()
	err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := wb.Delete(it.Item().KeyCopy(nil)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return wb.Flush()
}

// Estimated cost of undoing one state journal entry: the row put or delete,
// the secondary keys an account row moves, and the entry's delete. Like the
// forward plan's, it errs high, since a plan too coarse only takes more
// transactions.
const rowUndoEntries = 6

func rowUndoCost(k, v []byte) cost {
	return cost{
		entries: rowUndoEntries,
		bytes:   int64(len(k) + 2*len(v) + 256),
	}
}

// rowsCursor carries the state journal position between the transactions of one
// rollback. below is the key of the last entry a committed transaction undid;
// undone is the one the open transaction has undone, which the caller moves to
// below once the transaction commits.
type rowsCursor struct{ below, undone []byte }

// rollbackRows restores every row changed after slot to its state before
// that change, newest change first, and drops those journal entries. below
// and the returned key are rollbackRowsWithin's.
func rollbackRows(
	txn *badger.Txn,
	slot uint64,
	below []byte,
) ([]byte, error) {
	_, last, err := rollbackRowsWithin(
		txn, slot, below, math.MaxInt64, math.MaxInt64,
	)
	return last, err
}

// rollbackRowsWithin is rollbackRows for as many of the entries, newest first,
// as fit the budget, and at least one. It reports whether entries after slot
// remain, and the key of the last entry it undid.
//
// below, when not nil, is the key of an entry that the caller has deleted and
// that was the newest then; the scan starts there instead of at the top of the
// journal, which would walk every entry deleted since. The caller must pass
// nil when an entry newer than below may exist.
func rollbackRowsWithin(
	txn *badger.Txn,
	slot uint64,
	below []byte,
	maxEntries, maxBytes int64,
) (more bool, last []byte, err error) {
	type entry struct{ key, value []byte }
	entries := make([]entry, 0)
	err = func() error {
		opts := badger.DefaultIteratorOptions
		// Each value is copied below, so prefetching would only start a
		// goroutine per item.
		opts.PrefetchValues = false
		opts.Prefix = []byte{StateJournalTag}
		opts.Reverse = true
		it := txn.NewIterator(opts)
		defer it.Close()
		var used cost
		first := slotKey(StateJournalTag, slot+1)
		if below != nil {
			it.Seek(below)
		} else {
			topSeeks.Add(1)
			it.Seek(append([]byte{StateJournalTag},
				0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff))
		}
		for ; it.Valid(); it.Next() {
			k := it.Item().Key()
			if bytes.Compare(k, first) < 0 {
				return nil
			}
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			c := rowUndoCost(k, v)
			if len(entries) > 0 && !used.add(c).fits(maxEntries, maxBytes) {
				more = true
				return nil
			}
			used = used.add(c)
			entries = append(entries, entry{it.Item().KeyCopy(nil), v})
		}
		return nil
	}()
	if err != nil {
		return false, nil, err
	}
	var undoneAccounts [][]byte
	for _, e := range entries {
		if len(e.key) < 10 || len(e.value) < 1 {
			return false, nil, errors.New(
				"badgerutxo: malformed state journal entry",
			)
		}
		if row := e.key[9:]; row[0] == AccountTag {
			undoneAccounts = append(undoneAccounts, row)
		}
		if e.value[0] == tombstoneMark {
			if err := deletePrefixKeys(txn, e.key[9:]); err != nil {
				return false, nil, err
			}
		} else if err := setRow(
			txn, e.key[9:], e.value[1:], e.value[0] == 1,
		); err != nil {
			return false, nil, err
		}
		if err := txn.Delete(e.key); err != nil {
			return false, nil, err
		}
	}
	if err := noteRolledBackAccounts(txn, undoneAccounts); err != nil {
		return false, nil, err
	}
	if len(entries) > 0 {
		last = entries[len(entries)-1].key
	}
	return more, last, nil
}

// rowsAfterExceed reports whether undoing the entries after slot takes more
// than the budget.
func rowsAfterExceed(
	txn *badger.Txn,
	slot uint64,
	maxEntries, maxBytes int64,
) (bool, error) {
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte{StateJournalTag}
	it := txn.NewIterator(opts)
	defer it.Close()
	var used cost
	for it.Seek(slotKey(StateJournalTag, slot+1)); it.Valid(); it.Next() {
		item := it.Item()
		v, err := item.ValueCopy(nil)
		if err != nil {
			return false, err
		}
		used = used.add(rowUndoCost(item.Key(), v))
		if !used.fits(maxEntries, maxBytes) {
			return true, nil
		}
	}
	return false, nil
}

// rowAt returns the row under pk as a rollback to slot would leave it: its
// value before its first change after slot, or its current value. It stops
// with done's error once done returns one, checking during the walk.
func (s *Store) rowAt(
	done func() error,
	txn *badger.Txn,
	pk []byte,
	slot uint64,
) ([]byte, bool, error) {
	opts := badger.DefaultIteratorOptions
	// The walk reads a value only for an entry under the key it wants; a
	// prefetched value starts a goroutine for every entry it passes.
	opts.PrefetchValues = false
	opts.Prefix = []byte{StateJournalTag}
	it := txn.NewIterator(opts)
	defer it.Close()
	var (
		walked  uint
		found   bool
		value   []byte
		present bool
	)
	err := walkJournalPath(it, slot, pk,
		func() error {
			if walked%journalCancelCheckEvery == 0 {
				if err := done(); err != nil {
					return err
				}
			}
			walked++
			s.journalEntriesVisited.Add(1)
			return nil
		},
		func(item *badger.Item) error {
			k := item.Key()
			if !bytes.HasPrefix(pk, k[9:]) {
				return nil
			}
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if len(v) < 1 {
				return errors.New("badgerutxo: malformed state journal entry")
			}
			if v[0] == tombstoneMark {
				// The row is under a prefix that was empty before the
				// entry.
				found = true
				return errStopWalk
			}
			if !bytes.Equal(k[9:], pk) {
				return nil
			}
			found, value, present = true, v[1:], v[0] == 1
			return errStopWalk
		})
	if err != nil {
		return nil, false, err
	}
	if found {
		return value, present, nil
	}
	return getRow(txn, pk)
}

// rowBefore is a row's value before its first change after a slot, and the
// slot of that change.
type rowBefore struct {
	v       []byte
	present bool
	slot    uint64
}

// journalAfter is what the state journal records after a slot about the rows
// under a prefix: the value each changed row had before its first change, and
// the prefixes a range tombstone says were empty, with the slot of each
// prefix's first tombstone.
type journalAfter struct {
	restored       map[string]rowBefore
	tombstones     [][]byte
	tombstoneSlots []uint64
}

// addTombstone records a tombstone for prefix at slot; the walk is in slot
// order, so the first one for a prefix is the earliest.
func addTombstone(j *journalAfter, prefix []byte, slot uint64) {
	j.tombstones = append(j.tombstones, bytes.Clone(prefix))
	j.tombstoneSlots = append(j.tombstoneSlots, slot)
}

// tombstoned reports whether a tombstone covers k: a row under it with no
// journal entry of its own is absent as of the slot.
func (j journalAfter) tombstoned(k []byte) bool {
	return slices.ContainsFunc(j.tombstones, func(p []byte) bool {
		return bytes.HasPrefix(k, p)
	})
}

// hides reports whether a tombstone covering k comes at or before b's slot.
// A rollback undoes the entries newest first and, within a slot, a row's
// entry before its prefix's, so such a tombstone drops the row b restores,
// and a later one does not.
func (j journalAfter) hides(k []byte, b rowBefore) bool {
	for i, p := range j.tombstones {
		if j.tombstoneSlots[i] <= b.slot && bytes.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// readJournalAfter walks the state journal after slot once and collects what
// it records about the rows under prefix whose keys are at least from and
// below to; a nil bound is open.
func (s *Store) readJournalAfter(
	txn *badger.Txn,
	prefix, from, to []byte,
	slot uint64,
) (journalAfter, error) {
	inRange := func(k []byte) bool {
		return (from == nil || bytes.Compare(k, from) >= 0) &&
			(to == nil || bytes.Compare(k, to) < 0)
	}
	j := journalAfter{restored: make(map[string]rowBefore)}
	opts := badger.DefaultIteratorOptions
	// The walk reads a value only for an entry under the key it wants; a
	// prefetched value starts a goroutine for every entry it passes.
	opts.PrefetchValues = false
	opts.Prefix = []byte{StateJournalTag}
	it := txn.NewIterator(opts)
	defer it.Close()
	err := walkJournalPath(it, slot, prefix,
		func() error {
			s.journalEntriesVisited.Add(1)
			return nil
		},
		func(item *badger.Item) error {
			k := item.Key()
			if len(k) < 10 {
				return nil
			}
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if len(v) < 1 {
				return errors.New("badgerutxo: malformed state journal entry")
			}
			if v[0] == tombstoneMark {
				addTombstone(&j, k[9:], binary.BigEndian.Uint64(k[1:9]))
				return nil
			}
			if !bytes.HasPrefix(k[9:], prefix) || !inRange(k[9:]) {
				return nil
			}
			if _, seen := j.restored[string(k[9:])]; seen {
				return nil
			}
			j.restored[string(k[9:])] = rowBefore{
				v[1:], v[0] == 1, binary.BigEndian.Uint64(k[1:9]),
			}
			return nil
		})
	if err != nil {
		return journalAfter{}, err
	}
	return j, nil
}

// readJournalAfterPrefixes is readJournalAfter for each of prefixes, walking
// the state journal after slot once for all of them: the journal after a slot
// before an epoch boundary holds an entry for every account the boundary
// credited, so a walk per prefix costs that many entries for each one. It
// stops with ctx's error once ctx is done.
func (s *Store) readJournalAfterPrefixes(
	ctx context.Context,
	txn *badger.Txn,
	prefixes [][]byte,
	slot uint64,
) ([]journalAfter, error) {
	out := make([]journalAfter, len(prefixes))
	// owners finds the prefixes an entry's key is under with one lookup per
	// distinct prefix length; sorted finds whether a tombstone's key is a
	// prefix of one, which an entry under no prefix may still be.
	owners := make(map[int]map[string][]int)
	sorted := make([][]byte, 0, len(prefixes))
	for i, p := range prefixes {
		out[i] = journalAfter{restored: make(map[string]rowBefore)}
		if owners[len(p)] == nil {
			owners[len(p)] = make(map[string][]int)
		}
		owners[len(p)][string(p)] = append(owners[len(p)][string(p)], i)
		sorted = append(sorted, p)
	}
	slices.SortFunc(sorted, bytes.Compare)
	coversPrefix := func(pk []byte) bool {
		i, _ := slices.BinarySearchFunc(sorted, pk, bytes.Compare)
		return i < len(sorted) && bytes.HasPrefix(sorted[i], pk)
	}
	var under []int
	opts := badger.DefaultIteratorOptions
	// The walk reads a value only for an entry under the key it wants; a
	// prefetched value starts a goroutine for every entry it passes.
	opts.PrefetchValues = false
	opts.Prefix = []byte{StateJournalTag}
	it := txn.NewIterator(opts)
	defer it.Close()
	var walked uint
	for it.Seek(slotKey(StateJournalTag, slot+1)); it.Valid(); it.Next() {
		if walked%journalCancelCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		walked++
		s.journalEntriesVisited.Add(1)
		k := it.Item().Key()
		if len(k) < 10 {
			continue
		}
		pk := k[9:]
		under = under[:0]
		for n, m := range owners {
			if len(pk) >= n {
				under = append(under, m[string(pk[:n])]...)
			}
		}
		if len(under) == 0 && !coversPrefix(pk) {
			continue
		}
		v, err := it.Item().ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		if len(v) < 1 {
			return nil, errors.New(
				"badgerutxo: malformed state journal entry",
			)
		}
		if v[0] == tombstoneMark {
			// readJournalAfter keeps a tombstone under or above its prefix.
			for i, p := range prefixes {
				if bytes.HasPrefix(pk, p) || bytes.HasPrefix(p, pk) {
					addTombstone(&out[i], pk, binary.BigEndian.Uint64(k[1:9]))
				}
			}
			continue
		}
		for _, i := range under {
			if _, seen := out[i].restored[string(pk)]; seen {
				continue
			}
			out[i].restored[string(pk)] = rowBefore{
				v[1:], v[0] == 1, binary.BigEndian.Uint64(k[1:9]),
			}
		}
	}
	return out, nil
}

// journalCancelCheckEvery is how many journal entries a cancellable walk
// visits between checks of its context.
const journalCancelCheckEvery = 1024

// RowsAtPrefixes is RowsAt for each of prefixes in turn, calling fn with the
// index of the prefix the row is under. It walks the state journal after slot
// once for all of them, where RowsAt for each walks it once per prefix, and
// not at all for no prefix. It returns ctx's error once ctx is done, checking
// during the walk, before each prefix and after the last.
func (s *Store) RowsAtPrefixes(
	ctx context.Context,
	prefixes [][]byte,
	slot uint64,
	fn func(i int, k, v []byte) error,
) error {
	if len(prefixes) == 0 {
		return ctx.Err()
	}
	return s.view(func(txn *badger.Txn) error {
		journals, err := s.readJournalAfterPrefixes(ctx, txn, prefixes, slot)
		if err != nil {
			return err
		}
		for i, p := range prefixes {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := s.rowsWithJournal(txn, p, nil, nil, journals[i],
				func(k, v []byte) error { return fn(i, k, v) })
			if err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

// rowsAt calls fn, in key order, with every row under prefix as a rollback
// to slot would leave it: a row's value before its first change after slot,
// else its current value.
func (s *Store) rowsAt(
	txn *badger.Txn,
	prefix, from, to []byte,
	slot uint64,
	fn func(k, v []byte) error,
) error {
	j, err := s.readJournalAfter(txn, prefix, from, to, slot)
	if err != nil {
		return err
	}
	return s.rowsWithJournal(txn, prefix, from, to, j, fn)
}

// rowsWithJournal is rowsAt with the journal after the slot already read. It
// merges the rows the journal restores into the walk of the current ones, so
// fn sees each row as the walk reaches it and an error from fn ends the read
// there.
func (s *Store) rowsWithJournal(
	txn *badger.Txn,
	prefix, from, to []byte,
	j journalAfter,
	fn func(k, v []byte) error,
) error {
	return s.rowsWithRestored(txn, prefix, from, to, j, s.presentRestored(j), fn)
}

// presentRestored returns the keys of the rows j restores as present, in key
// order. A reader that walks several ranges of one journal orders them once.
func (s *Store) presentRestored(j journalAfter) []string {
	restored := make([]string, 0, len(j.restored))
	for k, b := range j.restored {
		if b.present && !j.hides([]byte(k), b) {
			restored = append(restored, k)
		}
	}
	slices.Sort(restored)
	s.restoredKeysOrdered.Add(uint64(len(j.restored)))
	return restored
}

// rowsWithRestored is rowsWithJournal with the keys presentRestored returns
// for j, of which it passes those in [from, to).
func (s *Store) rowsWithRestored(
	txn *badger.Txn,
	prefix, from, to []byte,
	j journalAfter,
	restored []string,
	fn func(k, v []byte) error,
) error {
	if from != nil {
		i, _ := slices.BinarySearch(restored, string(from))
		restored = restored[i:]
	}
	if to != nil {
		i, _ := slices.BinarySearch(restored, string(to))
		restored = restored[:i]
	}
	// restoredThrough calls fn with the restored rows not yet passed whose
	// keys are at most bound, or with all of them when bound is nil.
	restoredThrough := func(bound []byte) error {
		for len(restored) > 0 &&
			(bound == nil || restored[0] <= string(bound)) {
			k := restored[0]
			restored = restored[1:]
			if err := fn([]byte(k), j.restored[k].v); err != nil {
				return err
			}
		}
		return nil
	}
	// The walk seeks past the current rows under a tombstone, which are
	// absent as of the slot unless the journal restores them.
	err := s.eachBetweenUntombstoned(txn, prefix, from, to, j, func(k, v []byte) error {
		// A row the journal restores is passed here, under its own key, in
		// place of the current one.
		if err := restoredThrough(k); err != nil {
			return err
		}
		if _, ok := j.restored[string(k)]; ok {
			return nil
		}
		return fn(k, v)
	})
	if err != nil {
		return err
	}
	return restoredThrough(nil)
}

// eachRowAt is rowsAt over every row under prefix without the key order: it
// streams the current rows rather than holding them, so a family as large as
// the accounts is read in memory proportional to the journal after slot.
func (s *Store) eachRowAt(
	txn *badger.Txn,
	prefix []byte,
	slot uint64,
	fn func(k, v []byte) error,
) error {
	j, err := s.readJournalAfter(txn, prefix, nil, nil, slot)
	if err != nil {
		return err
	}
	err = eachPrefix(txn, prefix, func(k, v []byte) error {
		if b, ok := j.restored[string(k)]; ok {
			delete(j.restored, string(k))
			if !b.present || j.hides(k, b) {
				return nil
			}
			v = b.v
		} else if j.tombstoned(k) {
			return nil
		}
		return fn(k, v)
	})
	if err != nil {
		return err
	}
	// What remains are the rows deleted after slot.
	for k, b := range j.restored {
		if b.present && !j.hides([]byte(k), b) {
			if err := fn([]byte(k), b.v); err != nil {
				return err
			}
		}
	}
	return nil
}

// pruneStateJournal deletes the journal entries of changes before slot,
// which no rollback will reach.
func (s *Store) pruneStateJournal(slot uint64) error {
	if err := s.raiseLateFloor(StateJournalTag, slot); err != nil {
		return fmt.Errorf("badgerutxo: scan state journal: %w", err)
	}
	var keys, late [][]byte
	var marks []lateMark
	if err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{StateJournalTag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		if err := seekPruneStart(txn, it, StateJournalTag); err != nil {
			return err
		}
		for ; it.Valid(); it.Next() {
			k := it.Item().KeyCopy(nil)
			if len(k) < 9 || binary.BigEndian.Uint64(k[1:9]) >= slot {
				break
			}
			keys = append(keys, k)
		}
		var err error
		late, marks, err = scanLateSlots(txn, StateJournalTag, slot)
		return err
	}); err != nil {
		return fmt.Errorf("badgerutxo: scan state journal: %w", err)
	}
	wb := s.newWriteBatch()
	defer wb.Cancel()
	for _, k := range slices.Concat(keys, late) {
		if err := wb.Delete(k); err != nil {
			return fmt.Errorf("badgerutxo: prune state journal: %w", err)
		}
	}
	if err := wb.Flush(); err != nil {
		return err
	}
	if err := s.advancePruneCursor(StateJournalTag, keys); err != nil {
		return fmt.Errorf("badgerutxo: prune state journal: %w", err)
	}
	if err := s.dropLateMarks(marks); err != nil {
		return fmt.Errorf("badgerutxo: prune state journal: %w", err)
	}
	return nil
}

// Row returns the value of the row under pk.
func (s *Store) Row(pk []byte) ([]byte, bool, error) {
	var v []byte
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		var err error
		v, ok, err = getRow(txn, pk)
		return err
	})
	return v, ok, err
}

// RowAt returns the row under pk as a rollback to slot would leave it.
func (s *Store) RowAt(pk []byte, slot uint64) ([]byte, bool, error) {
	return s.rowAtView(func() error { return nil }, pk, slot)
}

// RowAtContext is RowAt that returns ctx's error once ctx is done, checking
// during its walk of the state journal.
func (s *Store) RowAtContext(
	ctx context.Context,
	pk []byte,
	slot uint64,
) ([]byte, bool, error) {
	return s.rowAtView(ctx.Err, pk, slot)
}

func (s *Store) rowAtView(
	done func() error,
	pk []byte,
	slot uint64,
) ([]byte, bool, error) {
	var v []byte
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		var err error
		v, ok, err = s.rowAt(done, txn, pk, slot)
		return err
	})
	return v, ok, err
}

// RowKeysChangedAfter returns the key of every row under prefix that the state
// journal records a change to after slot, each once, in key order. It is the
// rows whose value as of slot may differ from their current one.
func (s *Store) RowKeysChangedAfter(
	prefix []byte,
	slot uint64,
) ([][]byte, error) {
	seen := make(map[string]struct{})
	err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{StateJournalTag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		var tombstones [][]byte
		err := walkJournalPath(it, slot, prefix,
			func() error {
				s.journalEntriesVisited.Add(1)
				return nil
			},
			func(item *badger.Item) error {
				k := item.Key()
				if len(k) <= 9 {
					return nil
				}
				if bytes.HasPrefix(k[9:], prefix) {
					seen[string(k[9:])] = struct{}{}
				}
				v, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				if len(v) > 0 && v[0] == tombstoneMark {
					tombstones = append(tombstones, bytes.Clone(k[9:]))
				}
				return nil
			})
		it.Close()
		if err != nil {
			return err
		}
		// A tombstoned prefix stands for every row under it, none of which
		// has a journal entry of its own.
		for _, p := range tombstones {
			delete(seen, string(p))
			narrow := p
			if len(prefix) > len(p) {
				narrow = prefix
			}
			if err := eachPrefix(txn, narrow, func(k, _ []byte) error {
				seen[string(k)] = struct{}{}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	keys := make([][]byte, 0, len(seen))
	for k := range seen {
		keys = append(keys, []byte(k))
	}
	sort.Slice(
		keys,
		func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 },
	)
	return keys, nil
}

// Rows calls fn with the key and value of every row under prefix, in key
// order.
func (s *Store) Rows(prefix []byte, fn func(k, v []byte) error) error {
	return s.view(func(txn *badger.Txn) error {
		return eachPrefix(txn, prefix, func(k, v []byte) error {
			s.rangeRowsVisited.Add(1)
			return fn(k, v)
		})
	})
}

// EachDistinctEpoch calls fn with each distinct epoch among the keys under
// tag, whose keys lead with the epoch as eight big-endian bytes, in order. It
// reads keys only and seeks past each epoch's rows, so it steps once per
// epoch however many rows an epoch holds.
func (s *Store) EachDistinctEpoch(tag byte, fn func(epoch uint64) error) error {
	return s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{tag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		for it.Valid() {
			s.rangeRowsVisited.Add(1)
			k := it.Item().Key()
			if len(k) < 9 {
				it.Next()
				continue
			}
			epoch := binary.BigEndian.Uint64(k[1:9])
			if err := fn(epoch); err != nil {
				return err
			}
			next := KeyAfter(k[:9])
			if next == nil {
				return nil
			}
			it.Seek(next)
		}
		return nil
	})
}

// RangeRowsVisited returns how many rows the ranged readers have stepped over,
// and how many epochs EachDistinctEpoch has listed, since
// the store opened, including the row that ended a range. It exists to show
// that a ranged read does not touch the rows outside its range.
func (s *Store) RangeRowsVisited() uint64 {
	return s.rangeRowsVisited.Load()
}

// JournalEntriesVisited returns how many state journal entries the readers
// of rows as of a past slot, and RowKeysChangedAfter, have stepped over since
// the store opened. It exists to show that such a read walks the journal a
// bounded number of times, not once per row it returns.
func (s *Store) JournalEntriesVisited() uint64 {
	return s.journalEntriesVisited.Load()
}

// Keys calls fn with the key of every row under prefix, in key order, without
// reading the values.
func (s *Store) Keys(prefix []byte, fn func(k []byte) error) error {
	return s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := fn(it.Item().Key()); err != nil {
				return err
			}
		}
		return nil
	})
}

// RowsAt calls fn with the key and value of every row under prefix as a
// rollback to slot would leave it, in key order.
func (s *Store) RowsAt(
	prefix []byte,
	slot uint64,
	fn func(k, v []byte) error,
) error {
	return s.RowsAtBetween(prefix, nil, nil, slot, fn)
}

// RowsAtBetween is RowsAt for the rows whose keys are at least from and below
// to; a nil bound is open. The bounds are full keys inside prefix, so a
// caller that wants a slice of a large family reads only that slice.
func (s *Store) RowsAtBetween(
	prefix, from, to []byte,
	slot uint64,
	fn func(k, v []byte) error,
) error {
	return s.view(func(txn *badger.Txn) error {
		return s.rowsAt(txn, prefix, from, to, slot, fn)
	})
}

// RowsBetween calls fn with the key and value of every row under prefix whose
// key is at least from and below to, in key order; a nil bound is open.
func (s *Store) RowsBetween(
	prefix, from, to []byte,
	fn func(k, v []byte) error,
) error {
	return s.view(func(txn *badger.Txn) error {
		return eachBetween(txn, prefix, from, to, fn)
	})
}

// eachBetween is eachPrefix over the keys from up to, not including, to.
func eachBetween(
	txn *badger.Txn,
	prefix, from, to []byte,
	fn func(k, v []byte) error,
) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()
	if from == nil {
		it.Rewind()
	} else {
		it.Seek(from)
	}
	for ; it.Valid(); it.Next() {
		if to != nil && bytes.Compare(it.Item().Key(), to) >= 0 {
			return nil
		}
		v, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		if err := fn(it.Item().KeyCopy(nil), v); err != nil {
			return err
		}
	}
	return nil
}

// eachBetweenUntombstoned is eachBetween over the rows no range tombstone in j
// covers. It seeks past a tombstoned prefix rather than stepping over its
// rows: an epoch's reward rows, tombstoned at the boundary that wrote them,
// are the whole epoch as of any earlier slot.
func (s *Store) eachBetweenUntombstoned(
	txn *badger.Txn,
	prefix, from, to []byte,
	j journalAfter,
	fn func(k, v []byte) error,
) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()
	if from == nil {
		it.Rewind()
	} else {
		it.Seek(from)
	}
	for it.Valid() {
		k := it.Item().Key()
		if to != nil && bytes.Compare(k, to) >= 0 {
			return nil
		}
		if i := slices.IndexFunc(j.tombstones, func(p []byte) bool {
			return bytes.HasPrefix(k, p)
		}); i >= 0 {
			next := KeyAfter(j.tombstones[i])
			if next == nil {
				return nil
			}
			it.Seek(next)
			continue
		}
		s.rangeRowsVisited.Add(1)
		v, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		if err := fn(it.Item().KeyCopy(nil), v); err != nil {
			return err
		}
		it.Next()
	}
	return nil
}

// KeyAfter returns the smallest key greater than every key that has k as a
// prefix, or nil when there is none.
func KeyAfter(k []byte) []byte {
	out := bytes.Clone(k)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

// Computed-row prefixes other than accounts, and their completion marker:
//
//	g <tag:1> <credential>                          DRep
//	l <tag:1> <len:1> <DRep> <tag:1> <key>          live DRep delegator link
//	zdormant                                        DRep dormancy counter
//	mdreps                                          set once they are complete
//
// LoadDrepState replaces the store's DRep rows, links and dormancy counter
// with the ones feed supplies, each as a primary key and value, and marks
// them loaded, for a store from before it kept them.
func (s *Store) LoadDrepState(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix(
		[]byte{DRepTag}, []byte{DRepLinkTag}, []byte{DormancyTag},
	); err != nil {
		return fmt.Errorf("badgerutxo: drop DRep state: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 ||
			(k[0] != DRepTag && k[0] != DRepLinkTag && k[0] != DormancyTag) {
			return fmt.Errorf("badgerutxo: %x is not a DRep state key", k)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load DRep state: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load DRep state: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(drepsKey, []byte{1})
	})
}

// DrepStateLoaded reports whether the store holds every DRep row, link and
// the dormancy counter up to its tip.
func (s *Store) DrepStateLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(drepsKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// LoadPools replaces the store's pool states with the ones feed supplies,
// each as a primary key and value, and marks them loaded, for a store from
// before it kept them.
func (s *Store) LoadPools(feed func(put func(k, v []byte) error) error) error {
	if err := s.dropPrefix([]byte{PoolTag}); err != nil {
		return fmt.Errorf("badgerutxo: drop pools: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || k[0] != PoolTag {
			return fmt.Errorf("badgerutxo: %x is not a pool key", k)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load pools: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load pools: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(poolsKey, []byte{1})
	})
}

// PoolsLoaded reports whether the store holds every registered pool's
// state up to its tip.
func (s *Store) PoolsLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(poolsKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// LoadPoolHistory replaces the store's pool certificate events with the ones
// feed supplies, each as a primary key and value, and marks them loaded, for
// a store from before it kept them.
func (s *Store) LoadPoolHistory(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix([]byte{PoolHistoryTag}); err != nil {
		return fmt.Errorf("badgerutxo: drop pool history: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || k[0] != PoolHistoryTag {
			return fmt.Errorf("badgerutxo: %x is not a pool history key", k)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load pool history: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load pool history: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		if err := txn.Delete(legacyPoolHistoryKey); err != nil {
			return err
		}
		return txn.Set(poolHistoryKey, []byte{1})
	})
}

// PoolHistoryLoaded reports whether the store holds every pool certificate
// event up to its tip.
func (s *Store) PoolHistoryLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(poolHistoryKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// Registration history prefixes and their completion marker:
//
//	h <tag:1> <key length:1> <key> <slot:8 BE> <position:8 BE>
//	                                  a stake registration or deregistration
//	i <tag:1> <credential length:1> <credential>
//	                                  a DRep's latest registration deposit
//	mreghist                          set once both are loaded
//
// The position orders certificates inside a slot. Stake events are only
// added and a DRep row is replaced by its next registration; a rollback
// undoes both through the state journal.
// LoadRegistrationHistory replaces the store's registration history with the
// rows feed supplies, each as a primary key and value, and marks it loaded,
// for a store from before it kept them.
func (s *Store) LoadRegistrationHistory(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix(
		[]byte{StakeHistoryTag}, []byte{DRepDepositTag},
	); err != nil {
		return fmt.Errorf("badgerutxo: drop registration history: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || (k[0] != StakeHistoryTag && k[0] != DRepDepositTag) {
			return fmt.Errorf(
				"badgerutxo: %x is not a registration history key",
				k,
			)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load registration history: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load registration history: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		if err := txn.Delete(legacyRegistrationHistoryKey); err != nil {
			return err
		}
		return txn.Set(registrationHistoryKey, []byte{1})
	})
}

// RegistrationHistoryLoaded reports whether the store holds every stake
// registration event and DRep deposit up to its tip.
func (s *Store) RegistrationHistoryLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(registrationHistoryKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// LoadOpCerts replaces the store's op-cert counters with the ones feed
// supplies, each as a primary key and value, and marks them loaded, for a
// store from before it kept them.
func (s *Store) LoadOpCerts(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix([]byte{OpCertTag}); err != nil {
		return fmt.Errorf("badgerutxo: drop op-cert counters: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || k[0] != OpCertTag {
			return fmt.Errorf("badgerutxo: %x is not an op-cert key", k)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load op-cert counters: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load op-cert counters: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		if err := txn.Delete(legacyOpCertsKey); err != nil {
			return err
		}
		return txn.Set(opCertsKey, []byte{1})
	})
}

// OpCertsLoaded reports whether the store holds every pool's op-cert
// counter up to its tip.
func (s *Store) OpCertsLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(opCertsKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// LoadPParamUpdates replaces the store's protocol parameter update
// proposals with the ones feed supplies, each as a primary key and value,
// and marks them loaded, for a store from before it kept them.
func (s *Store) LoadPParamUpdates(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix([]byte{PParamUpdateTag}); err != nil {
		return fmt.Errorf("badgerutxo: drop pparam updates: %w", err)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || k[0] != PParamUpdateTag {
			return fmt.Errorf("badgerutxo: %x is not a pparam update key", k)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load pparam updates: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load pparam updates: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(pparamUpdatesKey, []byte{1})
	})
}

// PParamUpdatesLoaded reports whether the store holds every protocol
// parameter update proposal up to its tip.
func (s *Store) PParamUpdatesLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(pparamUpdatesKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// Genesis key delegations and MIR certificates, oldest first, with their
// completion marker:
//
//	f <slot:8 BE> <position:8 BE>   genesis key delegation certificate
//	i <slot:8 BE> <position:8 BE>   MIR certificate
//	mgenmir                         set once both are loaded
//
// The position orders certificates inside a slot. Certificates are only
// added, and a rollback removes those after its target through the state
// journal.
// LoadGenesisMIR replaces the store's genesis key delegations and MIR
// certificates with the ones feed supplies, each as a primary key and value,
// and marks them loaded, for a store from before it kept them.
func (s *Store) LoadGenesisMIR(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.dropPrefix(
		[]byte{GenesisDelegationTag}, []byte{MIRCertTag},
	); err != nil {
		return fmt.Errorf(
			"badgerutxo: drop genesis delegations and MIR certificates: %w",
			err,
		)
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || (k[0] != GenesisDelegationTag && k[0] != MIRCertTag) {
			return fmt.Errorf(
				"badgerutxo: %x is not a genesis delegation or MIR certificate key",
				k,
			)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf(
			"badgerutxo: load genesis delegations and MIR certificates: %w",
			err,
		)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf(
			"badgerutxo: load genesis delegations and MIR certificates: %w",
			err,
		)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(genesisMIRKey, []byte{1})
	})
}

// GenesisMIRLoaded reports whether the store holds every genesis key
// delegation and MIR certificate up to its tip.
func (s *Store) GenesisMIRLoaded() (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(genesisMIRKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// Import baseline and witness slot prefixes and their completion markers:
//
//	B <tag:1> <key>                              an account's import baseline
//	mbaseline                                    set once they are all loaded
//	K <tag:1> <key length:1> <key> <slot:8 BE>   a slot a credential was
//	                                             witnessed at; no value
//	mwitness                                     set once they are all loaded
//
// A baseline row is replaced by the next import of its account; a witness row
// is only added. A rollback undoes both through the state journal.

// loadFamily replaces the rows under tag with the ones feed supplies, each as
// a primary key and value, and sets marker, for a store from before it kept
// the family.
//
// The markers in invalidate are cleared once the old rows are dropped, so a
// stop before the new rows are complete leaves no marker that vouches for the
// partial family.
func (s *Store) loadFamily(
	tag byte,
	marker []byte,
	name string,
	feed func(put func(k, v []byte) error) error,
	invalidate ...[]byte,
) error {
	return s.writeFamily(s.dropPrefix, tag, marker, name, feed, invalidate...)
}

// writeFamily replaces the rows under tag with the ones feed supplies, after
// drop removes the held ones, and marks the family loaded.
func (s *Store) writeFamily(
	drop func(prefixes ...[]byte) error,
	tag byte,
	marker []byte,
	name string,
	feed func(put func(k, v []byte) error) error,
	invalidate ...[]byte,
) error {
	if err := drop([]byte{tag}); err != nil {
		return fmt.Errorf("badgerutxo: drop %s: %w", name, err)
	}
	if len(invalidate) > 0 {
		if err := s.update(func(txn *badger.Txn) error {
			for _, m := range invalidate {
				if err := txn.Delete(m); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("badgerutxo: clear %s marker: %w", name, err)
		}
	}
	wb := s.newLoadSink()
	defer wb.Cancel()
	err := feed(func(k, v []byte) error {
		if len(k) == 0 || k[0] != tag {
			return fmt.Errorf("badgerutxo: %x is not a %s key", k, name)
		}
		return wb.Set(k, v)
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: load %s: %w", name, err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: load %s: %w", name, err)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(marker, []byte{1})
	})
}

func (s *Store) hasMarker(marker []byte) (bool, error) {
	var ok bool
	err := s.view(func(txn *badger.Txn) error {
		_, err := txn.Get(marker)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// LoadImportBaselines replaces the store's import baselines with the rows
// feed supplies, and marks them loaded.
func (s *Store) LoadImportBaselines(
	feed func(put func(k, v []byte) error) error,
) error {
	return s.loadFamily(
		ImportBaselineTag,
		importBaselinesKey,
		"import baselines",
		feed,
		importBaselinesKey,
	)
}

// ImportBaselinesLoaded reports whether the store holds every import baseline
// up to its tip.
func (s *Store) ImportBaselinesLoaded() (bool, error) {
	return s.hasMarker(importBaselinesKey)
}

// LoadWitnessSlots replaces the store's witness slots with the rows feed
// supplies, and marks them loaded.
func (s *Store) LoadWitnessSlots(
	feed func(put func(k, v []byte) error) error,
) error {
	if err := s.loadFamily(
		WitnessTag, witnessSlotsKey, "witness slots", feed,
	); err != nil {
		return err
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Delete(legacyWitnessSlotsKey)
	})
}

// WitnessSlotsLoaded reports whether the store holds every witness slot up
// to its tip.
func (s *Store) WitnessSlotsLoaded() (bool, error) {
	return s.hasMarker(witnessSlotsKey)
}

// LastKeyAtOrBelow returns the greatest key under prefix that is at most
// limit, a key of the same family.
func (s *Store) LastKeyAtOrBelow(prefix, limit []byte) ([]byte, bool, error) {
	var out []byte
	err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.PrefetchValues = false
		opts.Reverse = true
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Seek(limit)
		if it.Valid() {
			out = it.Item().KeyCopy(nil)
		}
		return nil
	})
	return out, out != nil, err
}
