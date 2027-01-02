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

// unfoldedEpochCache keeps, for each open SQLite write transaction, the last
// listing of the epochs holding an unfolded credit. SQLite lets no other
// connection write the table between a transaction's read of it and its end, so
// only the transaction's own statements change that set. PostgreSQL and MySQL
// run under READ COMMITTED, where another commit can add an epoch between two
// statements, so they keep none.
//
// The listing is used as an upper bound: each reader also filters the rows on
// the unfolded flags, so an epoch that no longer holds one adds an empty
// search. A fold or a delete therefore leaves it in place; claims fold on
// every call, and dropping it there would list again before each. A statement
// that can add an epoch must call forget after it runs: an insert or upsert
// of reward_account_output, an unfold, and a rollback to a savepoint, which
// restores what was folded or deleted since. It is called after the statement,
// so no listing made before the statement completes outlives it.
type unfoldedEpochCache struct {
	mu sync.Mutex
	// txns has an entry for each transaction that may keep a listing; the
	// entry is nil until one is made.
	txns map[*sql.Tx]*unfoldedCreditEpochs
}

// open lets tx keep a listing until close.
func (c *unfoldedEpochCache) open(tx *sql.Tx) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.txns == nil {
		c.txns = make(map[*sql.Tx]*unfoldedCreditEpochs)
	}
	c.txns[tx] = nil
}

func (c *unfoldedEpochCache) get(tx *sql.Tx) (unfoldedCreditEpochs, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if listed := c.txns[tx]; listed != nil {
		return *listed, true
	}
	return unfoldedCreditEpochs{}, false
}

// put keeps listed for tx, if tx was opened.
func (c *unfoldedEpochCache) put(tx *sql.Tx, listed unfoldedCreditEpochs) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.txns[tx]; ok {
		c.txns[tx] = &listed
	}
}

// forget drops tx's listing, so the next read lists the epochs again.
func (c *unfoldedEpochCache) forget(tx *sql.Tx) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.txns[tx]; ok {
		c.txns[tx] = nil
	}
}

// close removes tx's entry once it has committed or rolled back.
func (c *unfoldedEpochCache) close(tx *sql.Tx) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.txns, tx)
}

// keepUnfoldedEpochs lets the write transaction tx keep its listing of the
// unfolded credit epochs.
func (s *Store) keepUnfoldedEpochs(tx *sql.Tx) {
	if s.dialect.Name() == "sqlite" {
		s.unfoldedEpochs.open(tx)
	}
}

// forgetUnfoldedEpochs drops the listing of db's transaction.
func (s *Store) forgetUnfoldedEpochs(db queryer) {
	if tx, ok := unwrapQueryer(db).(*sql.Tx); ok {
		s.unfoldedEpochs.forget(tx)
	}
}
