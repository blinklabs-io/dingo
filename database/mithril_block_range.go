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

package database

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/types"
)

const mithrilBlockRangeHashSize = 32

// MithrilBlockRange is the Mithril signer's record of one complete range of
// block numbers, starting at Start. It is derived from the stored blocks and
// kept with them.
type MithrilBlockRange struct {
	Start uint64
	// EndHash is the hash of the range's last block, which names the chain
	// the record was computed on.
	EndHash []byte
	// Root is the Merkle root of the range's transaction hashes, empty when
	// the range holds no transaction.
	Root []byte
}

func mithrilBlockRangeKey(start uint64) []byte {
	return binary.BigEndian.AppendUint64(
		[]byte(types.MithrilBlockRangeKeyPrefix), start,
	)
}

// scanMithrilBlockRanges calls fn for each stored range, from the lowest start
// or, when reverse is set, from the highest, until fn returns false.
func (d *Database) scanMithrilBlockRanges(
	reverse bool,
	fn func(MithrilBlockRange) bool,
) error {
	txn := d.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	store := txn.BlobStore()
	if store == nil {
		return types.ErrBlobStoreUnavailable
	}
	prefix := []byte(types.MithrilBlockRangeKeyPrefix)
	it := store.NewIterator(
		txn.Blob(),
		types.BlobIteratorOptions{Prefix: prefix, Reverse: reverse},
	)
	if it == nil {
		return types.ErrBlobStoreUnavailable
	}
	defer it.Close()
	seek := prefix
	if reverse {
		// Past every key under the prefix.
		seek = slices.Concat(prefix, bytes.Repeat([]byte{0xff}, 9))
	}
	for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		if item == nil {
			continue
		}
		key := item.Key()
		value, err := item.ValueCopy(nil)
		if err != nil {
			return fmt.Errorf("read Mithril block range: %w", err)
		}
		if len(key) != len(prefix)+8 ||
			len(value) < mithrilBlockRangeHashSize {
			return fmt.Errorf("malformed Mithril block range %x", key)
		}
		if !fn(MithrilBlockRange{
			Start:   binary.BigEndian.Uint64(key[len(prefix):]),
			EndHash: value[:mithrilBlockRangeHashSize],
			Root:    value[mithrilBlockRangeHashSize:],
		}) {
			break
		}
	}
	return it.Err()
}

// LastMithrilBlockRange returns the highest stored block range, or nil when
// none is stored.
func (d *Database) LastMithrilBlockRange() (*MithrilBlockRange, error) {
	var ret *MithrilBlockRange
	err := d.scanMithrilBlockRanges(true, func(r MithrilBlockRange) bool {
		ret = &r
		return false
	})
	return ret, err
}

// MithrilBlockRanges returns the stored block ranges holding transactions that
// start at or before through, in order of start.
func (d *Database) MithrilBlockRanges(
	through uint64,
) ([]MithrilBlockRange, error) {
	var ret []MithrilBlockRange
	err := d.scanMithrilBlockRanges(false, func(r MithrilBlockRange) bool {
		if r.Start > through {
			return false
		}
		if len(r.Root) > 0 {
			ret = append(ret, r)
		}
		return true
	})
	return ret, err
}

// AddMithrilBlockRanges stores block ranges, replacing any stored at the same
// start.
func (d *Database) AddMithrilBlockRanges(ranges []MithrilBlockRange) error {
	return d.BlobTxn(true).Do(func(txn *Txn) error {
		store := txn.BlobStore()
		if store == nil {
			return types.ErrBlobStoreUnavailable
		}
		for _, r := range ranges {
			if len(r.EndHash) != mithrilBlockRangeHashSize {
				return fmt.Errorf(
					"block range %d: %d byte end hash",
					r.Start, len(r.EndHash),
				)
			}
			if err := store.Set(
				txn.Blob(),
				mithrilBlockRangeKey(r.Start),
				slices.Concat(r.EndHash, r.Root),
			); err != nil {
				return fmt.Errorf(
					"store Mithril block range %d: %w", r.Start, err,
				)
			}
		}
		return nil
	})
}

// DeleteMithrilBlockRange removes the block range starting at start.
func (d *Database) DeleteMithrilBlockRange(start uint64) error {
	return d.BlobTxn(true).Do(func(txn *Txn) error {
		store := txn.BlobStore()
		if store == nil {
			return types.ErrBlobStoreUnavailable
		}
		return store.Delete(txn.Blob(), mithrilBlockRangeKey(start))
	})
}
