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
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// A pruned family is appended to at the tip and deleted from its lowest key
// upward. Badger keeps a delete marker for every deleted key until a
// compaction drops it, and nothing writes that key range again, so a scan from
// the start of the family steps over every marker the earlier prunes left
// before it reaches a live key. The prune cursor of a family is the highest
// key a prune has deleted from it: the next prune seeks to it and skips them.

// prunedFamilies are the families PruneJournal deletes from the lowest key
// upward, each of which keeps a prune cursor.
var prunedFamilies = []byte{
	JournalTag, StateJournalTag, RewardRecordTag, ClosureUtxoTag,
}

// pruneCursorKey is the key of the prune cursor of the family under tag.
func pruneCursorKey(tag byte) []byte {
	return append(bytes.Clone(pruneCursorPrefix), tag)
}

// seekPruneStart places it, an iterator over the family under tag, on the
// lowest key a prune has not deleted: at the family's prune cursor when it
// holds one, else at the start of the family.
func seekPruneStart(txn *badger.Txn, it *badger.Iterator, tag byte) error {
	item, err := txn.Get(pruneCursorKey(tag))
	if errors.Is(err, badger.ErrKeyNotFound) {
		it.Rewind()
		return nil
	}
	if err != nil {
		return err
	}
	cursor, err := item.ValueCopy(nil)
	if err != nil {
		return err
	}
	if len(cursor) == 0 || cursor[0] != tag {
		it.Rewind()
		return nil
	}
	// The cursor itself is deleted: start at the lowest key after it.
	it.Seek(append(cursor, 0))
	return nil
}

// advancePruneCursor records that a prune deleted keys, which are in key
// order, from the family under tag. It runs after the deletes are flushed, so
// a prune that stops between the two leaves the earlier cursor and the next
// one steps over the markers once.
func (s *Store) advancePruneCursor(tag byte, keys [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(pruneCursorKey(tag), keys[len(keys)-1])
	})
}

// clearPruneCursors drops the prune cursor of every pruned family under
// prefixes. A load or a drop of a family may leave rows below its cursor,
// which a prune that starts at the cursor would never reach.
func (s *Store) clearPruneCursors(prefixes ...[]byte) error {
	var keys [][]byte
	for _, p := range prefixes {
		if len(p) == 0 {
			continue
		}
		for _, tag := range prunedFamilies {
			if p[0] == tag {
				keys = append(keys, pruneCursorKey(tag))
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	return s.updateRaw(func(txn *badger.Txn) error {
		for _, k := range keys {
			if err := txn.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}
