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

package sqlstore

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

// liveOutputs is the in-memory map a store resolves replayed rows from while
// the hash indexes are dropped: the row id of every transaction with a live
// output, and of each of those outputs.
//
// The map is read from the stored rows before the first write that needs it,
// and follows the one write transaction of the replay: identity rows and
// outputs are added as they are inserted, and spent outputs are removed when
// the transaction commits, so a transaction still resolves what it spends. A
// rollback undoes the additions. Deleting stored rows, or rolling back to a
// savepoint, discards the map, which is then read again.
//
// A spent output is absent, and so is a transaction whose outputs are all
// spent. A replay of a canonical chain names neither.
type liveOutputs struct {
	mu      sync.Mutex
	dropped bool
	// unknown marks a state a failed drop could not confirm; the next
	// write re-reads the marker.
	unknown bool
	// txs is nil until the map is read.
	txs map[txHash]liveTx
	// readInTxn marks a map read by the open transaction, which saw its
	// uncommitted rows.
	readInTxn bool
	// The changes of the open transaction.
	addedTxs     []txHash
	addedOutputs []liveRef
	spent        []liveRef
}

type txHash [32]byte

type liveTx struct {
	id      int64
	outputs []liveOutput
}

type liveOutput struct {
	id    int64
	index uint32
}

type liveRef struct {
	hash  txHash
	index uint32
}

func toTxHash(hash []byte) txHash {
	var ret txHash
	copy(ret[:], hash)
	return ret
}

// enable marks the hash indexes dropped.
func (l *liveOutputs) enable() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropped = true
}

// disable marks the hash indexes present again and releases the map.
func (l *liveOutputs) disable() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropped = false
	l.discard()
}

func (l *liveOutputs) markUnknown() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unknown = true
}

// mayBeEnabled reports whether the hash indexes are or may be dropped.
func (l *liveOutputs) mayBeEnabled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropped || l.unknown
}

func (l *liveOutputs) isUnknown() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.unknown
}

func (l *liveOutputs) settle() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unknown = false
}

func (l *liveOutputs) enabled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropped
}

// loaded reports whether lookups are answered from the map.
func (l *liveOutputs) loaded() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.txs != nil
}

// invalidate discards the map, for a change it does not follow.
func (l *liveOutputs) invalidate() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.discard()
}

func (l *liveOutputs) discard() {
	l.txs = nil
	l.readInTxn = false
	l.addedTxs, l.addedOutputs, l.spent = nil, nil, nil
}

func (l *liveOutputs) txID(hash []byte) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	tx, ok := l.txs[toTxHash(hash)]
	return tx.id, ok
}

func (l *liveOutputs) outputID(hash []byte, index uint32) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, out := range l.txs[toTxHash(hash)].outputs {
		if out.index == index {
			return out.id, true
		}
	}
	return 0, false
}

// addTx records the identity row the open transaction inserted for hash.
func (l *liveOutputs) addTx(hash []byte, id int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.txs == nil {
		return
	}
	key := toTxHash(hash)
	l.txs[key] = liveTx{id: id}
	l.addedTxs = append(l.addedTxs, key)
}

// addOutput records an output row of the transaction whose identity row is
// txID.
func (l *liveOutputs) addOutput(
	hash []byte,
	txID int64,
	index uint32,
	id int64,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.txs == nil {
		return
	}
	key := toTxHash(hash)
	tx := l.txs[key]
	if slices.ContainsFunc(tx.outputs, func(o liveOutput) bool {
		return o.index == index
	}) {
		return
	}
	tx.id = txID
	tx.outputs = append(tx.outputs, liveOutput{id: id, index: index})
	l.txs[key] = tx
	l.addedOutputs = append(l.addedOutputs, liveRef{hash: key, index: index})
}

// spend records that the open transaction spent an output.
func (l *liveOutputs) spend(hash []byte, index uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.txs == nil {
		return
	}
	l.spent = append(l.spent, liveRef{hash: toTxHash(hash), index: index})
}

func (l *liveOutputs) remove(ref liveRef) {
	tx, ok := l.txs[ref.hash]
	if !ok {
		return
	}
	tx.outputs = slices.DeleteFunc(tx.outputs, func(o liveOutput) bool {
		return o.index == ref.index
	})
	l.txs[ref.hash] = tx
}

// commit applies the spends of the committed transaction and forgets the
// transactions left without a live output.
func (l *liveOutputs) commit() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ref := range l.spent {
		l.remove(ref)
		if tx, ok := l.txs[ref.hash]; ok && len(tx.outputs) == 0 {
			delete(l.txs, ref.hash)
		}
	}
	for _, key := range l.addedTxs {
		if tx, ok := l.txs[key]; ok && len(tx.outputs) == 0 {
			delete(l.txs, key)
		}
	}
	l.readInTxn = false
	l.addedTxs, l.addedOutputs, l.spent = nil, nil, nil
}

// rollback undoes what a rolled back replay transaction added. complete is
// false for a transaction whose changes the map cannot tell apart, which
// discards it.
func (l *liveOutputs) rollback(complete bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := l.readInTxn || len(l.addedTxs) > 0 ||
		len(l.addedOutputs) > 0 || len(l.spent) > 0
	if !changed {
		return
	}
	if l.readInTxn || !complete {
		l.discard()
		return
	}
	for _, ref := range l.addedOutputs {
		l.remove(ref)
	}
	for _, key := range l.addedTxs {
		delete(l.txs, key)
	}
	l.addedTxs, l.addedOutputs, l.spent = nil, nil, nil
}

const liveOutputsSQL = `-- name: GetLiveOutputs :many
SELECT t.hash, t.id, utxo.output_idx, utxo.id
FROM utxo JOIN "transaction" AS t ON t.id = utxo.tx_id
WHERE ` + liveUtxo

// loadLiveOutputs reads the map when the hash indexes are dropped and it is
// not read yet. db must belong to the replay's write transaction.
func (s *Store) loadLiveOutputs(ctx context.Context, db queryer) error {
	if !s.live.enabled() || s.live.loaded() {
		return nil
	}
	rows, err := db.QueryContext(ctx, liveOutputsSQL)
	if err != nil {
		return fmt.Errorf("read live outputs: %w", err)
	}
	defer rows.Close()
	txs := make(map[txHash]liveTx)
	for rows.Next() {
		var (
			hash     []byte
			txID, id int64
			index    uint32
		)
		if err := rows.Scan(&hash, &txID, &index, &id); err != nil {
			return fmt.Errorf("read live outputs: %w", err)
		}
		key := toTxHash(hash)
		tx := txs[key]
		tx.id = txID
		tx.outputs = append(tx.outputs, liveOutput{id: id, index: index})
		txs[key] = tx
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read live outputs: %w", err)
	}
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	s.live.txs, s.live.readInTxn = txs, true
	return nil
}
