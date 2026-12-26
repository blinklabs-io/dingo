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

// assetIdentityCache maps an asset to its asset_identity id. Rows are never
// updated or deleted, so a committed id stays correct; only an id from a
// transaction that has not committed can be wrong, because the transaction
// may roll back, wholly or to a savepoint. A transaction therefore records
// what it resolves in a pending set of its own, read by that transaction
// alone, which the store publishes here only once the commit succeeds.
type assetIdentityCache struct {
	mu      sync.Mutex
	max     int
	ids     map[assetIdentityKey]int64
	pending map[*sql.Tx]map[assetIdentityKey]int64
}

func newAssetIdentityCache(limit int) *assetIdentityCache {
	return &assetIdentityCache{
		max:     limit,
		ids:     make(map[assetIdentityKey]int64),
		pending: make(map[*sql.Tx]map[assetIdentityKey]int64),
	}
}

// putLocked stores an id, first evicting an eighth of the entries when full.
func (c *assetIdentityCache) putLocked(key assetIdentityKey, id int64) {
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
func (c *assetIdentityCache) put(key assetIdentityKey, id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(key, id)
}

// get returns the id of key as tx may see it: committed, or its own.
func (c *assetIdentityCache) get(
	tx *sql.Tx,
	key assetIdentityKey,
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
func (c *assetIdentityCache) stage(
	tx *sql.Tx,
	key assetIdentityKey,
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
		c.pending[tx] = make(map[assetIdentityKey]int64)
	}
	c.pending[tx][key] = id
}

// commit publishes tx's ids.
func (c *assetIdentityCache) commit(tx *sql.Tx) {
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
func (c *assetIdentityCache) discard(tx *sql.Tx) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, tx)
}

// reset drops every id, committed or pending, for a store whose
// asset_identity table was replaced.
func (c *assetIdentityCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.ids)
	clear(c.pending)
}
