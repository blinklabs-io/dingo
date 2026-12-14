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
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// reclaimedFamily is a pruned family whose keys are its tag followed by a
// big-endian position: a slot, or a batch sequence number for the UTxO
// journal. A reclaim drops the family in ranges of 1<<bits positions, the
// keys that share the high bytes of their position. bits is a whole number
// of bytes.
type reclaimedFamily struct {
	tag  byte
	bits uint
}

// The ranges of the slot-keyed families span 65,536 slots, about eighteen
// hours of mainnet, and those of the UTxO journal 256 batches.
var reclaimedFamilies = []reclaimedFamily{
	{JournalTag, 8},
	{StateJournalTag, reclaimSlotBits},
	{RewardRecordTag, reclaimSlotBits},
	{ClosureUtxoTag, reclaimSlotBits},
}

const reclaimSlotBits = 16

// prefix is the prefix of the keys of f whose positions are in bucket.
func (f reclaimedFamily) prefix(bucket uint64) []byte {
	k := slotKey(f.tag, bucket<<f.bits)
	return k[:len(k)-int(f.bits/8)]
}

// firstSlots returns the position of the lowest key of the family under tag
// that Badger still stores, deleted or not, and that of its lowest live key.
// ok is false for a family with no live key, which has no range known to be
// wholly pruned.
func firstSlots(txn *badger.Txn, tag byte) (stored, live uint64, ok bool) {
	slotOf := func(allVersions bool) (uint64, bool) {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{tag}
		opts.PrefetchValues = false
		opts.AllVersions = allVersions
		it := txn.NewIterator(opts)
		defer it.Close()
		// A key too short to hold a position is a placeholder, or the
		// delete marker of one, that an earlier reclaim left.
		for it.Rewind(); it.Valid(); it.Next() {
			if k := it.Item().Key(); len(k) >= 9 {
				return binary.BigEndian.Uint64(k[1:9]), true
			}
		}
		return 0, false
	}
	if live, ok = slotOf(false); !ok {
		return 0, 0, false
	}
	stored, ok = slotOf(true)
	return stored, live, ok
}

// dropPrefixes is DB.DropPrefix, replaced in tests.
var dropPrefixes = (*badger.DB).DropPrefix

// reclaimPruned drops the ranges of the pruned families that lie wholly below
// each family's lowest live key.
//
// PruneJournal deletes those families from their lowest keys upward. Badger
// keeps a delete marker, and the version it covers, until a compaction
// rewrites their table, and nothing writes to a pruned key range again, so its
// tables stay where they are and the store grows with every prune.
// DB.DropPrefix removes a table that lies wholly inside a prefix and rewrites
// the ones at its edges.
//
// It runs while the store opens because DropPrefix flushes the memtable,
// compacts level 0 and fails every commit that arrives meanwhile, which a
// store that is applying blocks cannot afford.
func (s *Store) reclaimPruned() error {
	// A reclaim that stopped part way left the ranges it was dropping
	// recorded: finish it first, since its placeholder keys are not rows.
	var pending [][]byte
	if err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(reclaimKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			var err error
			pending, err = decodeReclaimPrefixes(v)
			return err
		})
	}); err != nil {
		return err
	}
	if len(pending) > 0 {
		if err := s.dropRanges(pending); err != nil {
			return err
		}
	}
	var prefixes [][]byte
	if err := s.db.View(func(txn *badger.Txn) error {
		for _, f := range reclaimedFamilies {
			stored, live, ok := firstSlots(txn, f.tag)
			if !ok {
				continue
			}
			for b := stored >> f.bits; b < live>>f.bits; b++ {
				prefixes = append(prefixes, f.prefix(b))
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(prefixes) == 0 {
		return nil
	}
	start := time.Now()
	if err := s.dropRanges(prefixes); err != nil {
		return err
	}
	s.logger().Info(
		"dropped pruned journal ranges",
		"ranges", len(prefixes),
		"duration", time.Since(start),
	)
	return nil
}

// dropRanges drops every key under prefixes, none of which holds a live row.
//
// DropPrefix skips a prefix no live key carries, so each gets a placeholder
// key, the bare prefix. reclaimKey records the prefixes before the first
// placeholder is written and is deleted after the last one is: a store that
// stops in between drops the same ranges when it next opens, and no reader
// ever sees a placeholder. DropPrefix reports success when its level 0
// compaction fails (badger levels.go, dropPrefixes), so a placeholder still
// live after the drop is deleted, and its range is left for a later open. Writes are split into transactions badger
// accepts.
func (s *Store) dropRanges(prefixes [][]byte) error {
	record, err := encodeReclaimPrefixes(prefixes)
	if err != nil {
		return err
	}
	if err := s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(reclaimKey, record)
	}); err != nil {
		return fmt.Errorf("record ranges: %w", err)
	}
	if err := s.eachPlaceholderBatch(prefixes, func(txn *badger.Txn, p []byte) error {
		return txn.Set(p, []byte{1})
	}); err != nil {
		return fmt.Errorf("write placeholders: %w", err)
	}
	if err := dropPrefixes(s.db, prefixes...); err != nil {
		return fmt.Errorf("drop ranges: %w", err)
	}
	if err := s.eachPlaceholderBatch(prefixes, func(txn *badger.Txn, p []byte) error {
		_, err := txn.Get(p)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return txn.Delete(p)
	}); err != nil {
		return fmt.Errorf("delete placeholders: %w", err)
	}
	if err := s.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(reclaimKey)
	}); err != nil {
		return fmt.Errorf("clear ranges: %w", err)
	}
	return nil
}

// eachPlaceholderBatch calls fn for each of prefixes, committing a
// transaction for every half of badger's batch count.
func (s *Store) eachPlaceholderBatch(
	prefixes [][]byte,
	fn func(txn *badger.Txn, p []byte) error,
) error {
	batch := max(int(s.db.MaxBatchCount()/2), 1)
	for len(prefixes) > 0 {
		n := min(batch, len(prefixes))
		if err := s.db.Update(func(txn *badger.Txn) error {
			for _, p := range prefixes[:n] {
				if err := fn(txn, p); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		prefixes = prefixes[n:]
	}
	return nil
}

// encodeReclaimPrefixes encodes prefixes, each at most 255 bytes, as a length
// byte and the prefix for each.
func encodeReclaimPrefixes(prefixes [][]byte) ([]byte, error) {
	var out []byte
	for _, p := range prefixes {
		if len(p) == 0 || len(p) > math.MaxUint8 {
			return nil, fmt.Errorf("badgerutxo: reclaim prefix of %d bytes", len(p))
		}
		out = append(out, uint8(len(p))) //nolint:gosec // checked above
		out = append(out, p...)
	}
	return out, nil
}

func decodeReclaimPrefixes(v []byte) ([][]byte, error) {
	var out [][]byte
	for len(v) > 0 {
		n := int(v[0])
		if n == 0 || len(v) < 1+n {
			return nil, errors.New("badgerutxo: malformed reclaim record")
		}
		out = append(out, append([]byte(nil), v[1:1+n]...))
		v = v[1+n:]
	}
	return out, nil
}
