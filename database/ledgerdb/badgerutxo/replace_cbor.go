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
	"fmt"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

// HasOutputsOf reports whether any output of the transaction txID is live.
func (s *Store) HasOutputsOf(txID []byte) (bool, error) {
	if len(txID) != hashLen {
		return false, fmt.Errorf(
			"badgerutxo: transaction ID of %d bytes", len(txID),
		)
	}
	prefix := append([]byte{UTxOTag}, txID...)
	var found bool
	err := s.view(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.IteratorOptions{Prefix: prefix})
		defer it.Close()
		it.Seek(prefix)
		found = it.Valid()
		return nil
	})
	return found, err
}

// HasOutputsOfBatch reports, for each transaction ID in txIDs, whether any
// output of that transaction is live.
func (s *Store) HasOutputsOfBatch(txIDs [][32]byte) (map[[32]byte]bool, error) {
	if len(txIDs) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(txIDs)
	slices.SortFunc(sorted, func(a, b [32]byte) int {
		return bytes.Compare(a[:], b[:])
	})
	live := make(map[[32]byte]bool)
	err := s.view(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte{UTxOTag}})
		defer it.Close()
		var key [1 + hashLen]byte
		key[0] = UTxOTag
		for i, txID := range sorted {
			if i > 0 && txID == sorted[i-1] {
				continue
			}
			copy(key[1:], txID[:])
			it.Seek(key[:])
			if it.Valid() {
				k := it.Item().Key()
				if len(k) >= len(key) && bytes.Equal(k[:len(key)], key[:]) {
					live[txID] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return live, nil
}

// ReplaceCbor gives each live output among outputs the CBOR it carries, and
// returns how many it changed. An output that is not live is skipped, so is
// one whose stored CBOR is already that. The new CBOR must encode the same
// output: the index rows and the sums follow it, in the same transaction.
//
// Like RemoveOutputs, the replacement is not a change of the chain: it writes
// no journal record and leaves the tip and the count alone. It refuses while
// a rollback is pending.
func (s *Store) ReplaceCbor(outputs []Output) (int, error) {
	maxEntries, maxBytes := s.txnBudget()
	replaced := 0
	txnIdx := 0
	for start := 0; start < len(outputs); {
		// An output deletes and writes up to three index rows each (address,
		// stake and inline datum bodies, ledger.UtxoIndexBodies), writes
		// itself and moves at most two sums, the old output's and the new
		// one's: nine entries. Each is counted at the CBOR's size plus a
		// generous key, so one transaction never outgrows Badger's batch.
		const perOutput = 9
		const perEntryBytes = 128
		end := start
		var entries, size int64
		for end < len(outputs) {
			if s.replaceCborMaxPerTxn > 0 &&
				end-start >= s.replaceCborMaxPerTxn {
				break
			}
			e := int64(perOutput)
			b := int64(len(outputs[end].Cbor)) + perOutput*perEntryBytes
			if end > start && (entries+e > maxEntries || size+b > maxBytes) {
				break
			}
			entries += e
			size += b
			end++
		}
		part := outputs[start:end]
		start = end
		n := 0
		err := s.update(func(txn *badger.Txn) error {
			n = 0
			if s.replaceCborTxnHook != nil {
				if err := s.replaceCborTxnHook(txnIdx); err != nil {
					return err
				}
			}
			if _, pending, err := readPendingRollback(txn); err != nil {
				return err
			} else if pending {
				return ErrRollbackPending
			}
			sums := aggDeltas{}
			for _, o := range part {
				key := utxoKey(o.Ref)
				item, err := txn.Get(key)
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				old, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				if bytes.Equal(old, o.Cbor) {
					continue
				}
				if err := s.deleteIndex(txn, o.Ref, old); err != nil {
					return err
				}
				if err := s.setIndex(txn, o.Ref, o.Cbor); err != nil {
					return err
				}
				s.addOutput(sums, old, -1)
				s.addOutput(sums, o.Cbor, 1)
				if err := txn.Set(key, o.Cbor); err != nil {
					return err
				}
				n++
			}
			if n == 0 {
				return nil
			}
			return applyAggDeltas(txn, sums)
		})
		if err != nil {
			return replaced, fmt.Errorf(
				"badgerutxo: replace output CBOR: %w",
				err,
			)
		}
		replaced += n
		txnIdx++
	}
	return replaced, nil
}

// SetReplaceCborFaultForTest limits how many outputs ReplaceCbor processes per
// Badger transaction and installs hook before each transaction's writes.
func (s *Store) SetReplaceCborFaultForTest(
	maxPerTxn int,
	hook func(txnIndex int) error,
) {
	s.replaceCborMaxPerTxn = maxPerTxn
	s.replaceCborTxnHook = hook
}
