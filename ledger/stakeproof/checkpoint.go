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

package stakeproof

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/blinklabs-io/gouroboros/ledger"
	"golang.org/x/crypto/blake2b"
)

// Credential separates key and script credentials with the same hash.
type Credential struct {
	Tag  uint8  `json:"tag"`
	Hash PoolID `json:"hash"`
}

// Output is a live base-address output at the checkpoint.
type Output struct {
	Tx    Hash       `json:"tx"`
	Index uint32     `json:"index"`
	Owner Credential `json:"owner"`
	Coin  uint64     `json:"coin,string"`
}

// Account carries reward balances and the already determined reward update
// before filtering for registration at the boundary. Unregistered credentials
// can have pending rewards. A nil pool means no stake delegation.
type Account struct {
	Owner   Credential `json:"owner"`
	Pool    *PoolID    `json:"pool,omitempty"`
	Rewards uint64     `json:"rewards,string"`
	Pending uint64     `json:"pending,string"`
}

// Point binds a checkpoint to the block immediately preceding replay.
// Target is the epoch of the next mark.
type Point struct {
	Target uint64 `json:"target"`
	Slot   uint64 `json:"slot"`
	Header Hash   `json:"header"`
}

const (
	domain      = "dingo/mainnet/stake/v1"
	mainnet     = 764824073
	firstSlot   = 4492800
	epochLength = 432000
)

func (p Point) profile() (uint, Mark, error) {
	if p.Header == (Hash{}) || p.Target < 209 ||
		p.Target-208 > (math.MaxUint64-firstSlot-epochLength)/epochLength {
		return 0, Mark{}, ErrInvalid
	}
	m := Mark{
		Network:  mainnet,
		Epoch:    p.Target,
		Boundary: firstSlot + (p.Target-208)*epochLength,
	}
	switch {
	// The first MIR arrives at 4563840. No live pointer precedes it.
	// A later Shelley checkpoint would need both pieces of prior state.
	case p.Target == 209 && p.Slot >= firstSlot-1 && p.Slot < 4563840:
		return ledger.BlockTypeShelley, m, nil
	case p.Target >= 508 && p.Slot >= m.Boundary-epochLength && p.Slot < m.Boundary:
		return ledger.BlockTypeConway, m, nil
	default:
		return 0, Mark{}, errors.New("unsupported mainnet checkpoint or epoch")
	}
}

// Bootstrap is the stake projection of an authenticated mainnet ledger.
// Pools contains the registered pool IDs, including zero-stake pools.
type Bootstrap struct {
	Point
	Pools    []PoolID  `json:"pools"`
	Accounts []Account `json:"accounts"`
	Outputs  []Output  `json:"outputs"`
}

type bucket struct {
	Pool   PoolID
	Stake  uint64
	Active uint8
}

type checkpoint struct {
	point   Point
	buckets []bucket
	state   *trie
}

type ref struct {
	tx    Hash
	index uint32
}

func (r ref) key() Hash {
	var buf [37]byte
	buf[0] = 1
	copy(buf[1:], r.tx[:])
	order.PutUint32(buf[33:], r.index)
	return blake2b.Sum256(buf[:])
}

func (c Credential) key() Hash {
	var buf [30]byte
	buf[1] = c.Tag
	copy(buf[2:], c.Hash[:])
	return blake2b.Sum256(buf[:])
}

type balance struct {
	amount    uint64
	pool      PoolID
	delegated bool
}

// Checkpoint computes the small digest the client must authenticate in
// advance. It is never sufficient to obtain it from the proof server.
func (b *Bootstrap) Checkpoint() (Hash, error) {
	cp, err := b.prepare()
	if err != nil {
		return Hash{}, err
	}
	return cp.digest(), nil
}

func (b *Bootstrap) prepare() (*checkpoint, error) {
	typ, _, err := b.profile()
	if err != nil {
		return nil, err
	}
	if b.Slot == firstSlot-1 &&
		(len(b.Pools) != 0 || len(b.Accounts) != 0 || len(b.Outputs) != 0) {
		return nil, errors.New("expected empty stake state at the Byron fork")
	}
	pools := make(map[PoolID]bucket, len(b.Pools))
	for _, id := range b.Pools {
		if _, ok := pools[id]; ok {
			return nil, errors.New("duplicate registered pool")
		}
		pools[id] = bucket{Pool: id, Active: 1}
	}
	accounts := make(map[Credential]balance, len(b.Accounts))
	for _, a := range b.Accounts {
		if a.Owner.Tag > 1 ||
			(typ == ledger.BlockTypeShelley && (a.Pending != 0 || a.Rewards != 0)) {
			return nil, ErrInvalid
		}
		if _, ok := accounts[a.Owner]; ok {
			return nil, errors.New("duplicate account")
		}
		v := balance{}
		v.amount, err = add(a.Rewards, a.Pending)
		if err != nil {
			return nil, err
		}
		if a.Pool != nil {
			v.pool = *a.Pool
			v.delegated = true
		}
		accounts[a.Owner] = v
	}
	rows := make([]record, 0, len(b.Outputs)+len(b.Accounts))
	for _, o := range b.Outputs {
		if o.Owner.Tag > 1 || o.Coin == 0 {
			return nil, ErrInvalid
		}
		a := accounts[o.Owner]
		a.amount, err = add(a.amount, o.Coin)
		if err != nil {
			return nil, err
		}
		accounts[o.Owner] = a
		row := record{Key: ref{o.Tx, o.Index}.key()}
		order.PutUint64(row.Value[:], o.Coin)
		row.Value[8] = o.Owner.Tag
		copy(row.Value[9:], o.Owner.Hash[:])
		rows = append(rows, row)
	}
	for owner, a := range accounts {
		row := record{Key: owner.key()}
		order.PutUint64(row.Value[:], a.amount)
		if a.delegated {
			row.Value[8] = 1
			copy(row.Value[9:], a.pool[:])
			// Keep dormant delegations in case their pool re-registers.
			p := pools[a.pool]
			p.Pool = a.pool
			p.Stake, err = add(p.Stake, a.amount)
			if err != nil {
				return nil, err
			}
			pools[a.pool] = p
		}
		rows = append(rows, row)
	}
	state, err := makeTrie(rows)
	if err != nil {
		return nil, err
	}
	cp := &checkpoint{point: b.Point, state: state}
	for _, p := range pools {
		cp.buckets = append(cp.buckets, p)
	}
	slices.SortFunc(
		cp.buckets,
		func(a, b bucket) int { return bytes.Compare(a.Pool[:], b.Pool[:]) },
	)
	return cp, nil
}

func (cp *checkpoint) metadata() []byte {
	buf := bytes.NewBufferString(domain)
	// All three values have a fixed binary representation. bytes.Buffer
	// cannot return a write error.
	_ = binary.Write(buf, order, cp.point)
	_ = binary.Write(buf, order, uint64(len(cp.buckets)))
	_ = binary.Write(buf, order, cp.buckets)
	return buf.Bytes()
}

func (cp *checkpoint) digest() Hash {
	return blake2b.Sum256(append(cp.metadata(), cp.state.hash[:]...))
}

func readCheckpoint(r io.Reader, trusted Hash) (*checkpoint, error) {
	cp := new(checkpoint)
	if err := binary.Read(r, order, &cp.point); err != nil {
		return nil, err
	}
	if _, _, err := cp.point.profile(); err != nil {
		return nil, err
	}
	var n uint64
	if err := binary.Read(r, order, &n); err != nil {
		return nil, err
	}
	for range n {
		var p bucket
		if err := binary.Read(r, order, &p); err != nil {
			return nil, err
		}
		cp.buckets = append(cp.buckets, p)
	}
	var err error
	cp.state, err = readTrie(r, -1)
	if err != nil {
		return nil, err
	}
	if cp.digest() != trusted {
		return nil, fmt.Errorf("%w: checkpoint mismatch", ErrInvalid)
	}
	return cp, nil
}
