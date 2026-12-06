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

package utxoset

import (
	"bytes"
	"math/big"
	"net"
	"sync"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
)

// poolHistoryMemoRows bounds the decoded rows the memo keeps across pools.
const poolHistoryMemoRows = 1 << 15

// poolHistoryMemo keeps the rows of each pool's history as PoolHistory last
// read them, each with its decoded event. A pool re-registered thousands of
// times has thousands of rows, and a block's validation reads the history
// several times per certificate: decoding every row on every read made one
// Musashi endorser block take sixteen minutes to apply. A row is reused only
// when its key and value bytes equal the memo's, so the memo needs no
// invalidation: a read still steps over the rows the store holds at the
// time, and a changed, added or removed row is decoded or dropped.
type poolHistoryMemo struct {
	mu    sync.Mutex
	pools map[string][]poolHistoryRow
	rows  int
}

type poolHistoryRow struct {
	key, value []byte
	event      ledger.PoolEvent
}

func newPoolHistoryMemo() *poolHistoryMemo {
	return &poolHistoryMemo{pools: make(map[string][]poolHistoryRow)}
}

// get returns the rows the memo holds for pool, in key order. The caller
// must not modify them.
func (m *poolHistoryMemo) get(pool []byte) []poolHistoryRow {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pools[string(pool)]
}

// put replaces the memo's rows for pool. When the memo would hold more than
// poolHistoryMemoRows rows it drops every other pool's, and it keeps none for
// a pool that alone exceeds the bound.
func (m *poolHistoryMemo) put(pool []byte, rows []poolHistoryRow) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows -= len(m.pools[string(pool)])
	delete(m.pools, string(pool))
	if len(rows) == 0 || len(rows) > poolHistoryMemoRows {
		return
	}
	if m.rows+len(rows) > poolHistoryMemoRows {
		clear(m.pools)
		m.rows = 0
	}
	m.pools[string(pool)] = rows
	m.rows += len(rows)
}

// clonePoolEvent returns a copy of e that shares no memory with it, so a
// caller that modifies an event PoolHistory returned cannot alter the memo.
func clonePoolEvent(e ledger.PoolEvent) ledger.PoolEvent {
	if e.Registration != nil {
		e.Registration = clonePoolRegistration(e.Registration)
	}
	return e
}

func clonePoolRegistration(
	r *models.PoolRegistration,
) *models.PoolRegistration {
	c := *r
	c.VrfKeyHash = bytes.Clone(r.VrfKeyHash)
	c.PoolKeyHash = bytes.Clone(r.PoolKeyHash)
	c.RewardAccount = bytes.Clone(r.RewardAccount)
	c.MetadataHash = bytes.Clone(r.MetadataHash)
	c.LeiosKeyPublic = bytes.Clone(r.LeiosKeyPublic)
	c.LeiosKeyPossessionProof = bytes.Clone(r.LeiosKeyPossessionProof)
	if r.Margin != nil {
		c.Margin = &types.Rat{}
		if r.Margin.Rat != nil {
			c.Margin.Rat = new(big.Rat).Set(r.Margin.Rat)
		}
	}
	if r.LeiosKeyRegistrationEpoch != nil {
		epoch := *r.LeiosKeyRegistrationEpoch
		c.LeiosKeyRegistrationEpoch = &epoch
	}
	if r.MetadataPresent != nil {
		present := *r.MetadataPresent
		c.MetadataPresent = &present
	}
	if r.Owners != nil {
		c.Owners = make([]models.PoolRegistrationOwner, len(r.Owners))
		for i, o := range r.Owners {
			o.KeyHash = bytes.Clone(o.KeyHash)
			c.Owners[i] = o
		}
	}
	if r.Relays != nil {
		c.Relays = make([]models.PoolRegistrationRelay, len(r.Relays))
		for i, rl := range r.Relays {
			rl.Ipv4 = cloneIP(rl.Ipv4)
			rl.Ipv6 = cloneIP(rl.Ipv6)
			if rl.Type != nil {
				t := *rl.Type
				rl.Type = &t
			}
			if rl.PortPresent != nil {
				present := *rl.PortPresent
				rl.PortPresent = &present
			}
			rl.PoolKeyHash = bytes.Clone(rl.PoolKeyHash)
			c.Relays[i] = rl
		}
	}
	return &c
}

func cloneIP(ip *net.IP) *net.IP {
	if ip == nil {
		return nil
	}
	c := net.IP(bytes.Clone(*ip))
	return &c
}
