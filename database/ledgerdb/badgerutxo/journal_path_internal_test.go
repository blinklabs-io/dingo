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
	"math/rand/v2"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// A walk of the state journal for one key visits the entries a walk of every
// entry would pass to onJournalPath and keep, in the same order, whether a
// slot is sparse or dense and wherever in the slot the walk starts seeking.
func TestWalkJournalPathMatchesAFullWalk(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir(), WithMemTableSize(8<<20))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	rng := rand.New(rand.NewPCG(7706, 1))
	// Keys over a three-letter alphabet, up to six long, so that keys share
	// prefixes and some are prefixes of others.
	randKey := func() []byte {
		k := make([]byte, 1+rng.IntN(6))
		for i := range k {
			k[i] = byte(1 + rng.IntN(3))
		}
		return k
	}
	// Slot sizes span sparse slots and slots well past denseSlotEntries.
	sizes := []int{3, 700, 0, 40, 255, 256, 257, 900, 12}
	require.NoError(t, s.db.Update(func(txn *badger.Txn) error {
		for slot, n := range sizes {
			for range n {
				err := txn.Set(
					stateJournalKey(uint64(slot+1), randKey()),
					[]byte{byte(rng.IntN(3))},
				)
				if err != nil {
					return err
				}
			}
		}
		return nil
	}))
	full := func(txn *badger.Txn, from uint64, target []byte) [][]byte {
		var out [][]byte
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{StateJournalTag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(slotKey(StateJournalTag, from+1)); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) >= 9 && onJournalPath(k[9:], target) {
				out = append(out, it.Item().KeyCopy(nil))
			}
		}
		return out
	}
	path := func(txn *badger.Txn, from uint64, target []byte) [][]byte {
		var out [][]byte
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{StateJournalTag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		require.NoError(t, walkJournalPath(it, from, target,
			func() error { return nil },
			func(item *badger.Item) error {
				out = append(out, item.KeyCopy(nil))
				return nil
			}))
		return out
	}
	require.NoError(t, s.db.View(func(txn *badger.Txn) error {
		for range 2000 {
			from := uint64(rng.IntN(len(sizes) + 1))
			target := randKey()
			want := full(txn, from, target)
			got := path(txn, from, target)
			if !slices2Equal(want, got) {
				t.Fatalf("after slot %d, target %x: walk visited %d entries, "+
					"full walk %d", from, target, len(got), len(want))
			}
		}
		return nil
	}))
}

func slices2Equal(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}
