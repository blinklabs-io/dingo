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
	"math"

	"github.com/dgraph-io/badger/v4"
)

// denseSlotEntries is how many state journal entries of one slot a walk for
// one key steps over before it seeks within the slot instead. A slot holds a
// few dozen entries at most, except where one change writes a whole family:
// an epoch boundary journals every reward output row it creates at one slot.
const denseSlotEntries = 256

// errStopWalk ends a walk of the state journal early without an error.
var errStopWalk = errors.New("badgerutxo: stop journal walk")

// onJournalPath reports whether a state journal entry for the row key k can
// bear on a read of target: k is target, a prefix of it whose range
// tombstone covers it, or a key under it.
func onJournalPath(k, target []byte) bool {
	return bytes.HasPrefix(k, target) || bytes.HasPrefix(target, k)
}

// walkJournalPath calls visit, in key order, with every state journal entry
// after slot whose row key is on the path of target, as onJournalPath
// defines it. step is called for every entry the walk reaches, and its error
// ends the walk. visit returning errStopWalk ends the walk without an error.
//
// State journal keys are the slot followed by the row key, so the entries
// of one slot are in row key order. In a slot with more than
// denseSlotEntries entries the walk stops stepping and seeks instead: to
// each prefix of target, where a range tombstone covering it would be, then
// to target and over the keys under it, then to the next slot. The entries
// it visits, and their order, are the ones a walk of every entry visits.
func walkJournalPath(
	it *badger.Iterator,
	slot uint64,
	target []byte,
	step func() error,
	visit func(item *badger.Item) error,
) error {
	if slot == math.MaxUint64 {
		return nil
	}
	err := walkJournalPathFrom(it, slot+1, target, step, visit)
	if errors.Is(err, errStopWalk) {
		return nil
	}
	return err
}

func walkJournalPathFrom(
	it *badger.Iterator,
	from uint64,
	target []byte,
	step func() error,
	visit func(item *badger.Item) error,
) error {
	var cur uint64
	inSlot := 0
	for it.Seek(slotKey(StateJournalTag, from)); it.Valid(); {
		if err := step(); err != nil {
			return err
		}
		item := it.Item()
		k := item.Key()
		if len(k) < 9 {
			it.Next()
			continue
		}
		if ks := binary.BigEndian.Uint64(k[1:9]); inSlot == 0 || ks != cur {
			cur, inSlot = ks, 0
		}
		inSlot++
		if onJournalPath(k[9:], target) {
			if err := visit(item); err != nil {
				return err
			}
		}
		if inSlot < denseSlotEntries {
			it.Next()
			continue
		}
		done, err := seekWithinSlot(it, cur, item.KeyCopy(nil), target, step, visit)
		if err != nil || done {
			return err
		}
		inSlot = 0
	}
	return nil
}

// seekWithinSlot visits the entries of slot after last whose row keys are on
// the path of target, in key order, by seeking to each place one can be, and
// leaves it at the first entry of a later slot. done reports that no later
// slot can follow.
func seekWithinSlot(
	it *badger.Iterator,
	slot uint64,
	last, target []byte,
	step func() error,
	visit func(item *badger.Item) error,
) (done bool, err error) {
	base := slotKey(StateJournalTag, slot)
	// A prefix of target sorts before it, so the prefixes come first, and
	// only those after the last entry the walk reached are still to visit.
	for n := 1; n < len(target); n++ {
		key := append(bytes.Clone(base), target[:n]...)
		if bytes.Compare(key, last) <= 0 {
			continue
		}
		it.Seek(key)
		if !it.Valid() {
			break
		}
		if err := step(); err != nil {
			return false, err
		}
		if bytes.Equal(it.Item().Key(), key) {
			if err := visit(it.Item()); err != nil {
				return false, err
			}
		}
	}
	under := append(bytes.Clone(base), target...)
	if bytes.Compare(under, last) > 0 {
		it.Seek(under)
	} else {
		it.Seek(last)
		if it.Valid() && bytes.Equal(it.Item().Key(), last) {
			it.Next()
		}
	}
	for ; it.Valid() && bytes.HasPrefix(it.Item().Key(), under); it.Next() {
		if err := step(); err != nil {
			return false, err
		}
		if err := visit(it.Item()); err != nil {
			return false, err
		}
	}
	if slot == math.MaxUint64 {
		return true, nil
	}
	it.Seek(slotKey(StateJournalTag, slot+1))
	return false, nil
}
