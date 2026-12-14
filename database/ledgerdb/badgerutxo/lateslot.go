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
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// A prune starts at its family's prune cursor, so it never sees a row written
// below the cursor afterwards. The state journal and the reward records are
// keyed by slot, and a batch may write either at a slot older than the tip:
// folding a reward round writes at the round's boundary slot. A write
// transaction that puts such a row at a slot a prune may already have passed
// records the slot under a late slot marker, and the next prune whose bound is
// above that slot deletes every row of the slot and then the marker.

// lateFamilies are the pruned families keyed by slot, in the order of the
// per-family state below.
var lateFamilies = [...]byte{StateJournalTag, RewardRecordTag}

func lateFamily(tag byte) int {
	for i, t := range lateFamilies {
		if t == tag {
			return i
		}
	}
	return -1
}

// lateSlotKey is the key of the late slot marker of slot in the family under
// tag.
func lateSlotKey(tag byte, slot uint64) []byte {
	k := append(bytes.Clone(lateSlotPrefix), tag)
	return binary.BigEndian.AppendUint64(k, slot)
}

// lateState is what a store keeps to tell a late write from one at the tip.
type lateState struct {
	mu     sync.Mutex
	loaded bool
	// floors holds, per late family, the slot below which a prune may have
	// passed: one more than the slot of the family's prune cursor when the
	// store opened, then the bound of every prune since. It never falls, and
	// a floor above the cursor only marks slots the scan would reach anyway.
	floors [len(lateFamilies)]uint64
	// token makes each marker a write transaction sets distinct, so a prune
	// can tell a marker set since it scanned from the one it read. It only
	// rises, and starts above the token of every marker the store held
	// when it opened.
	token uint64
}

// loadLateFloors reads the floors a store that has pruned before starts
// from, and the highest token its markers hold.
func (s *Store) loadLateFloors() error {
	s.late.mu.Lock()
	defer s.late.mu.Unlock()
	if s.late.loaded {
		return nil
	}
	var token uint64
	err := s.db.View(func(txn *badger.Txn) error {
		for i, tag := range lateFamilies {
			item, err := txn.Get(pruneCursorKey(tag))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := item.Value(func(cursor []byte) error {
				if len(cursor) < 9 || cursor[0] != tag {
					return nil
				}
				floor := binary.BigEndian.Uint64(cursor[1:9]) + 1
				s.late.floors[i] = max(s.late.floors[i], floor)
				return nil
			}); err != nil {
				return err
			}
		}
		// A marker keeps its token across a restart, so the tokens of this
		// run start above every one a marker holds.
		opts := badger.DefaultIteratorOptions
		opts.Prefix = lateSlotPrefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := it.Item().Value(func(v []byte) error {
				if len(v) == 8 {
					token = max(token, binary.BigEndian.Uint64(v))
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.late.token = max(s.late.token, token)
	s.late.loaded = true
	return nil
}

// raiseLateFloor records that a prune of the family under tag is about to
// scan for rows below slot. It runs before the scan, so a transaction that
// reads the earlier floor has either committed, and the scan sees its rows,
// or commits rows the scan may have passed unmarked: only a writer still open
// across the start of the prune, at a slot between the two floors, can do so.
func (s *Store) raiseLateFloor(tag byte, slot uint64) error {
	if err := s.loadLateFloors(); err != nil {
		return err
	}
	i := lateFamily(tag)
	s.late.mu.Lock()
	s.late.floors[i] = max(s.late.floors[i], slot)
	s.late.mu.Unlock()
	return nil
}

// lateTx collects the slots a write transaction puts slot-keyed rows at.
type lateTx struct {
	s     *Store
	slots [len(lateFamilies)]map[uint64]struct{}
	last  [len(lateFamilies)]uint64
}

// lateTxns maps an open write transaction to its lateTx, so the writers of
// slot-keyed rows, which are free functions of the transaction, find it.
var lateTxns sync.Map

func (s *Store) beginLate(txn *badger.Txn) (*lateTx, error) {
	if err := s.loadLateFloors(); err != nil {
		return nil, err
	}
	lt := &lateTx{s: s}
	lateTxns.Store(txn, lt)
	return lt, nil
}

// noteSlotWrite records that txn puts a row of the family under tag at slot.
func noteSlotWrite(txn *badger.Txn, tag byte, slot uint64) {
	v, ok := lateTxns.Load(txn)
	if !ok {
		return
	}
	lt := v.(*lateTx) //nolint:forcetypeassert // only beginLate stores
	i := lateFamily(tag)
	if lt.slots[i] == nil {
		lt.slots[i] = make(map[uint64]struct{})
	} else if lt.last[i] == slot {
		return
	}
	lt.last[i] = slot
	lt.slots[i][slot] = struct{}{}
}

// finish sets the late slot marker of every slot txn wrote below its family's
// floor. The markers commit with the rows they name.
func (lt *lateTx) finish(txn *badger.Txn) error {
	for i, tag := range lateFamilies {
		if len(lt.slots[i]) == 0 {
			continue
		}
		lt.s.late.mu.Lock()
		floor := lt.s.late.floors[i]
		lt.s.late.token++
		token := lt.s.late.token
		lt.s.late.mu.Unlock()
		for slot := range lt.slots[i] {
			if slot >= floor {
				continue
			}
			err := txn.Set(
				lateSlotKey(tag, slot),
				binary.BigEndian.AppendUint64(nil, token),
			)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// lateMark is a late slot marker as a prune read it.
type lateMark struct {
	key, value []byte
}

// scanLateSlots returns the rows of the family under tag at every marked slot
// before the bound, and the markers of those slots. A marked slot at or after
// the bound keeps its marker for a later prune.
func scanLateSlots(
	txn *badger.Txn,
	tag byte,
	before uint64,
) ([][]byte, []lateMark, error) {
	var marks []lateMark
	opts := badger.DefaultIteratorOptions
	opts.Prefix = append(bytes.Clone(lateSlotPrefix), tag)
	mit := txn.NewIterator(opts)
	defer mit.Close()
	n := len(opts.Prefix)
	for mit.Rewind(); mit.Valid(); mit.Next() {
		k := mit.Item().KeyCopy(nil)
		if len(k) != n+8 || binary.BigEndian.Uint64(k[n:]) >= before {
			break
		}
		v, err := mit.Item().ValueCopy(nil)
		if err != nil {
			return nil, nil, err
		}
		marks = append(marks, lateMark{key: k, value: v})
	}
	var keys [][]byte
	for _, m := range marks {
		ropts := badger.DefaultIteratorOptions
		ropts.PrefetchValues = false
		ropts.Prefix = append([]byte{tag}, m.key[n:]...)
		rit := txn.NewIterator(ropts)
		for rit.Rewind(); rit.Valid(); rit.Next() {
			keys = append(keys, rit.Item().KeyCopy(nil))
		}
		rit.Close()
	}
	return keys, marks, nil
}

// dropLateMarks deletes the markers a prune read once the rows of their slots
// are deleted. A marker a write transaction set again since stays, with the
// rows that transaction wrote, for the next prune.
func (s *Store) dropLateMarks(marks []lateMark) error {
	if len(marks) == 0 {
		return nil
	}
	err := s.update(func(txn *badger.Txn) error {
		for _, m := range marks {
			item, err := txn.Get(m.key)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			same := false
			if err := item.Value(func(v []byte) error {
				same = bytes.Equal(v, m.value)
				return nil
			}); err != nil {
				return err
			}
			if !same {
				continue
			}
			if err := txn.Delete(m.key); err != nil {
				return err
			}
		}
		return nil
	})
	// A marker set while this transaction was open keeps every marker until
	// the next prune.
	if errors.Is(err, badger.ErrConflict) {
		return nil
	}
	return err
}
