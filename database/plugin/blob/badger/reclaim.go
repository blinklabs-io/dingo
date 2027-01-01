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

package badger

import (
	"bytes"
	"fmt"
	"path/filepath"

	"github.com/blinklabs-io/dingo/internal/diskspace"
	badger "github.com/dgraph-io/badger/v4"
)

// reclaimSentinelPrefix is a key prefix no blob key uses. DropPrefix returns
// early when nothing carries the prefix, so a sentinel under it is written
// first to make the call run its memtable flush.
const reclaimSentinelPrefix = "\xff\xffdingo-reclaim"

// flattenShare sets when ReclaimSpace rewrites the whole tree: only once the
// superseded versions a memtable flush left behind make up at least
// 1/flattenShare of the LSM tree, so each rewrite frees a share of what it
// copies.
const flattenShare = 4

var _ interface{ ReclaimSpace() error } = (*BlobStoreBadger)(nil)

// ReclaimSpace flushes the memtable so superseded versions committed before
// the call can be dropped, and rewrites the whole tree only when what is left
// is a large share of it.
//
// Block bodies are far below the value threshold, so they live in the LSM
// tree and the value log holds nothing for GC to rewrite. A body replaced by
// a marker stays on disk until a compaction covers both versions. That needs
// the marker flushed out of the memtable, which holds every write until it
// fills (128 MiB by default), and then five L0 tables or a level over its
// size target; a node at the chain tip writes a few MiB an hour, so neither
// happens for weeks.
//
// badger exposes no memtable flush. DropPrefix flushes it and compacts L0 into
// the base level, but fails any commit that arrives meanwhile, so commits are
// held back around the call. At the chain tip the replaced bodies are recent
// and still in the levels that compaction covers, so it drops them. A body
// already in a lower level is dropped when badger's own leveled compaction
// carries its marker down.
//
// Flatten instead moves every level into the bottom one. A table in a sparse
// upper level spans most of the key space, so each Flatten step rewrites
// most of the bottom level and then swaps its tables under the level's write
// lock, which every read of the store waits on. It therefore runs only when
// the superseded versions still on disk are at least 1/flattenShare of the
// tree: a whole-history promotion, not the few blocks promoted at the tip.
//
// The superseded versions a flush leaves in the bottom level are not
// recorded anywhere badger exposes: TableInfo.StaleDataSize is set only by a
// compaction that meets a discard marker or an expired key (badger
// levels.go, AddStaleKey), so a body replaced by a later write in another
// table counts for nothing. The backlog is therefore measured by reading the
// versions, and carried between calls: a window that stays under the share is
// added to the total of the windows before it, so repeated small promotions
// still reach it. A store with no baseline, as after opening, is measured
// from its first version. The baseline advances only past a measurement that
// is kept or a Flatten that succeeded, so a failed Flatten is retried.
//
// Both steps write tables outside a commit. The flush runs only while the
// disk holds the reserve a commit needs, and a Flatten only while it also
// holds a copy of every table; a Flatten skipped for want of room is retried
// like a failed one.
func (d *BlobStoreBadger) ReclaimSpace() error {
	db := d.DB()
	if db == nil || d.dataDir == "" {
		return nil
	}
	d.reclaimMu.Lock()
	defer d.reclaimMu.Unlock()
	sentinel := []byte(reclaimSentinelPrefix)
	d.commitGate.Lock()
	// The flush writes a table outside any commit, so it needs the reserve
	// that a commit does.
	if err := d.checkDiskSpace(); err != nil {
		d.commitGate.Unlock()
		return err
	}
	err := db.Update(func(txn *badger.Txn) error {
		return txn.Set(sentinel, []byte{1})
	})
	if err == nil {
		err = db.DropPrefix(sentinel)
	}
	d.commitGate.Unlock()
	if err != nil {
		return fmt.Errorf("flush memtable: %w", err)
	}
	since := d.reclaimSince.Load()
	superseded, lsm, readTs, err := supersededSince(db, since)
	if err != nil {
		return fmt.Errorf("measure superseded versions: %w", err)
	}
	backlog := d.reclaimCarried + superseded
	if since > 0 && backlog > 0 && backlog*flattenShare >= lsm {
		// The carried part is an estimate that badger's own compactions
		// may have lowered since, so confirm it before a rewrite.
		superseded, lsm, readTs, err = supersededSince(db, 0)
		if err != nil {
			return fmt.Errorf("measure superseded versions: %w", err)
		}
		backlog = superseded
	}
	if backlog > 0 && backlog*flattenShare >= lsm {
		if err := d.checkRewriteSpace(); err != nil {
			return err
		}
		if err := db.Flatten(1); err != nil {
			return fmt.Errorf("compact: %w", err)
		}
		backlog = 0
	}
	d.reclaimCarried = backlog
	d.reclaimSince.Store(readTs)
	return nil
}

// checkRewriteSpace refuses a Flatten unless the filesystem holds a copy of
// every table on top of the reserve: Flatten writes the rewritten tables
// before it deletes the ones they replace. A refusal leaves the store
// writing, and the next ReclaimSpace measures the backlog again.
func (d *BlobStoreBadger) checkRewriteSpace() error {
	if err := d.checkDiskSpace(); err != nil {
		return err
	}
	tables, _, err := d.onDiskSize()
	if err != nil {
		return fmt.Errorf("measure tables: %w", err)
	}
	dir := filepath.Join(d.dataDir, d.storeSubdir())
	reserve := diskspace.Reserve(d.memTableSize)
	need := reserve + uint64(max(tables, 0)) // #nosec G115 -- clamped to non-negative.
	free, err := d.availableBytes(dir)
	if err != nil || free >= need {
		return nil //nolint:nilerr // an unreadable filesystem is not a full one
	}
	return fmt.Errorf(
		"skip compaction: %d bytes free in %s, below the %d bytes a rewrite "+
			"of the tables and the reserve need",
		free, dir, need,
	)
}

// supersededSince sums the bytes of the versions that a write after since
// superseded, and returns them with the uncompressed size of the LSM tree and
// the read timestamp the sum was taken at. Only values stored in the LSM tree
// count, since Flatten rewrites tables and leaves the value log alone. It
// stops early once the sum reaches the share that makes a Flatten worthwhile.
func supersededSince(
	db *badger.DB,
	since uint64,
) (superseded, lsm int64, readTs uint64, err error) {
	// Value sizes are uncompressed, so the tree is measured the same way.
	for _, ti := range db.Tables() {
		lsm += int64(ti.UncompressedSize)
	}
	err = db.View(func(txn *badger.Txn) error {
		readTs = txn.ReadTs()
		opts := badger.DefaultIteratorOptions
		opts.AllVersions = true
		opts.PrefetchValues = false
		opts.SinceTs = since
		it := txn.NewIterator(opts)
		defer it.Close()
		var key []byte
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			if key != nil && bytes.Equal(item.Key(), key) {
				// With no baseline every older version counts, and this
				// iterator already visits them newest first, so one pass
				// does what a key iterator per key would.
				if since == 0 {
					superseded += treeValueBytes(item)
					if superseded > 0 && superseded*flattenShare >= lsm {
						return nil
					}
				}
				continue
			}
			key = item.KeyCopy(key[:0])
			if since == 0 {
				continue
			}
			superseded += olderVersionBytes(txn, key, since)
			if superseded > 0 && superseded*flattenShare >= lsm {
				return nil
			}
		}
		return nil
	})
	return superseded, lsm, readTs, err
}

// olderVersionBytes sums the sizes of the LSM-resident values that a write
// after since superseded: every version newer than since but the newest, and
// the newest version at or before since, which the first later write
// replaced. Older versions were superseded before since and belong to an
// earlier window. A value kept in the value log is skipped.
func olderVersionBytes(
	txn *badger.Txn,
	key []byte,
	since uint64,
) int64 {
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	it := txn.NewKeyIterator(key, opts)
	defer it.Close()
	var total int64
	newest := true
	for it.Rewind(); it.Valid(); it.Next() {
		item := it.Item()
		if newest {
			newest = false
			continue
		}
		total += treeValueBytes(item)
		if item.Version() <= since {
			break
		}
	}
	return total
}

// treeValueBytes returns the size of the item's value when it is stored in the
// LSM tree, and 0 when it is a value-log pointer. A version's residence is
// fixed when it is written, so it is read from the item, not from the current
// threshold: an inline value's estimated size is its key plus its value, a
// value pointer's adds the entry header, timestamp and checksum (badger
// iterator.go, EstimatedSize and ValueSize).
func treeValueBytes(item *badger.Item) int64 {
	if size := item.ValueSize(); item.EstimatedSize()-size == item.KeySize() {
		return size
	}
	return 0
}
