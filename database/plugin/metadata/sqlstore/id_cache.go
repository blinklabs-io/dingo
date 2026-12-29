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
	"database/sql"
	"sync"
)

// assetIdentityCacheSize bounds the resolved identity ids a Store keeps.
// Mainnet holds about seven million identities; an entry costs a policy, a
// name, a map slot and an id, so this holds a working set of recent assets in
// a few tens of megabytes.
const assetIdentityCacheSize = 1 << 17

// addressIDCacheSize bounds the resolved address ids a Store keeps. Mainnet
// holds tens of millions of addresses, but a sync touches a hot working set
// of exchange, script and active wallet addresses. An entry costs a key of
// about 60 bytes, a map slot and an id, so this holds that set in about 30
// MB.
const addressIDCacheSize = 1 << 18

// credentialIDCacheSize bounds the resolved credential ids a Store keeps.
// Every output names a payment and a stake credential, and a 28-byte key is
// cheaper than an address, so this holds twice as many entries in about 40
// MB.
const credentialIDCacheSize = 1 << 19

// idCache maps a dictionary key to its row id: an asset to its asset_identity
// id, or an address or credential to its dictionary id. Rows are never
// updated or deleted, so a committed id stays correct; only an id from a
// transaction that has not committed can be wrong, because the transaction
// may roll back, wholly or to a savepoint. A transaction therefore records
// what it resolves in a pending set of its own, read by that transaction
// alone, which the store publishes here only once the commit succeeds.
type idCache[K comparable] struct {
	mu      sync.Mutex
	max     int
	ids     map[K]int64
	pending map[*sql.Tx]map[K]int64
}

func newIDCache[K comparable](limit int) *idCache[K] {
	return &idCache[K]{
		max:     limit,
		ids:     make(map[K]int64),
		pending: make(map[*sql.Tx]map[K]int64),
	}
}

// putLocked stores an id, first evicting an eighth of the entries when full.
func (c *idCache[K]) putLocked(key K, id int64) {
	if _, ok := c.ids[key]; !ok && len(c.ids) >= c.max {
		drop := max(1, c.max/8)
		for victim := range c.ids {
			delete(c.ids, victim)
			if drop--; drop == 0 {
				break
			}
		}
	}
	c.ids[key] = id
}

// put stores an id known to be committed.
func (c *idCache[K]) put(key K, id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(key, id)
}

// get returns the id of key as tx may see it: committed, or its own.
func (c *idCache[K]) get(
	tx *sql.Tx,
	key K,
) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx != nil {
		if id, ok := c.pending[tx][key]; ok {
			return id, true
		}
	}
	id, ok := c.ids[key]
	return id, ok
}

// stage records an id resolved inside tx, or a committed one when tx is nil.
func (c *idCache[K]) stage(
	tx *sql.Tx,
	key K,
	id int64,
) {
	if c == nil {
		return
	}
	if tx == nil {
		c.put(key, id)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending[tx] == nil {
		c.pending[tx] = make(map[K]int64)
	}
	c.pending[tx][key] = id
}

// commit publishes tx's ids.
func (c *idCache[K]) commit(tx *sql.Tx) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, id := range c.pending[tx] {
		c.putLocked(key, id)
	}
	delete(c.pending, tx)
}

// discard drops tx's ids: the transaction rolled back, or its commit failed.
func (c *idCache[K]) discard(tx *sql.Tx) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, tx)
}

// reset drops every id, committed or pending, for a store whose table was
// replaced.
func (c *idCache[K]) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.ids)
	clear(c.pending)
}

// commitPendingIDs publishes the ids tx resolved, once its commit succeeded.
func (s *Store) commitPendingIDs(tx *sql.Tx) {
	s.assetIDs.commit(tx)
	s.addressIDs.commit(tx)
	s.credentialIDs.commit(tx)
}

// discardPendingIDs drops the ids tx resolved: it rolled back, wholly or to a
// savepoint, or its commit failed.
func (s *Store) discardPendingIDs(tx *sql.Tx) {
	s.assetIDs.discard(tx)
	s.addressIDs.discard(tx)
	s.credentialIDs.discard(tx)
}

// resetIDCaches drops every cached id, for a store whose tables were replaced.
func (s *Store) resetIDCaches() {
	s.assetIDs.reset()
	s.addressIDs.reset()
	s.credentialIDs.reset()
}

// resetIDCacheFor drops the ids cached for table, which a copy is clearing.
func (s *Store) resetIDCacheFor(table string) {
	switch table {
	case "asset_identity":
		s.assetIDs.reset()
	case "address":
		s.addressIDs.reset()
	case "credential":
		s.credentialIDs.reset()
	}
}
