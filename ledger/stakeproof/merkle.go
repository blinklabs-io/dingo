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

// Package stakeproof commits to Dingo mark snapshots and verifies stake
// transitions against externally authenticated ledger and chain checkpoints.
package stakeproof

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/blinklabs-io/gouroboros/ledger/common"
	"golang.org/x/crypto/blake2b"
)

// Hash is a BLAKE2b-256 digest.
type Hash = common.Blake2b256

// PoolID is the raw hash of a pool's cold key.
type PoolID = common.Blake2b224

// Mark identifies the capture boundary, before its first block is applied.
type Mark struct {
	Network  uint32 `json:"network"`
	Epoch    uint64 `json:"epoch"`
	Boundary uint64 `json:"boundary"`
}

// Entry is one registered pool, including pools without delegated stake.
type Entry struct {
	Pool  PoolID `json:"pool"`
	Stake uint64 `json:"stake,string"`
}

// Distribution is ordered by ascending raw pool hash.
type Distribution struct {
	Mark
	Total   uint64  `json:"total,string"`
	Root    Hash    `json:"root"`
	Entries []Entry `json:"entries"`
}

// Proof opens one pool in an independently authenticated distribution.
type Proof struct {
	Mark
	Total    uint64 `json:"total,string"`
	Count    uint64 `json:"count"`
	Index    uint64 `json:"index"`
	Entry    Entry  `json:"entry"`
	Siblings []Hash `json:"siblings"`
}

var (
	// ErrPoolAbsent means the requested pool has no row in the mark snapshot.
	ErrPoolAbsent = errors.New("pool absent from snapshot")
	// ErrInvalid means an opening or distribution disagrees with its commitment.
	ErrInvalid = errors.New("invalid stake proof")
)

func add(a, b uint64) (uint64, error) {
	if b > math.MaxUint64-a {
		return 0, errors.New("stake overflow")
	}
	return a + b, nil
}

func (m Mark) encode(domain string) []byte {
	b := binary.BigEndian.AppendUint32([]byte(domain), m.Network)
	b = binary.BigEndian.AppendUint64(b, m.Epoch)
	return binary.BigEndian.AppendUint64(b, m.Boundary)
}

func (m Mark) commitment(count, total uint64, tree Hash) Hash {
	b := m.encode("dingo/mark/v1")
	b = binary.BigEndian.AppendUint64(b, count)
	b = binary.BigEndian.AppendUint64(b, total)
	return blake2b.Sum256(append(b, tree[:]...))
}

func leaf(e Entry) Hash {
	var buf [1 + 28 + 8]byte
	copy(buf[1:], e.Pool[:])
	binary.BigEndian.PutUint64(buf[29:], e.Stake)
	return blake2b.Sum256(buf[:])
}

func branch(left, right Hash) Hash {
	var buf [65]byte
	buf[0] = 1
	copy(buf[1:], left[:])
	copy(buf[33:], right[:])
	return blake2b.Sum256(buf[:])
}

// Split at the largest power of two strictly below n. There are no
// duplicated leaves, and the verifier derives the shape from the count.
func split(n uint64) uint64 { return uint64(1) << (bits.Len64(n-1) - 1) }

// Tree caches the hashes of one immutable distribution in preorder.
// The left subtree of k leaves occupies exactly 2*k-1 positions.
type Tree struct {
	d      Distribution
	hashes []Hash
}

// NewTree commits the entries and keeps the hashes for repeated openings.
func NewTree(mark Mark, entries []Entry) (*Tree, error) {
	t := &Tree{hashes: make([]Hash, max(1, len(entries)*2-1))}
	d, err := commit(mark, entries, t.hashes)
	if err != nil {
		return nil, err
	}
	t.d = d
	return t, nil
}

// Distribution returns a private copy so callers cannot mutate the tree.
func (t *Tree) Distribution() Distribution {
	d := t.d
	d.Entries = slices.Clone(d.Entries)
	return d
}

// Total returns the stake committed by the tree.
func (t *Tree) Total() uint64 { return t.d.Total }

// Prove looks up a pool and its siblings in logarithmic time.
func (t *Tree) Prove(pool PoolID) (Proof, error) {
	return t.d.prove(pool, t.hashes)
}

func tree(rows []Entry, hashes []Hash, pos int) Hash {
	var h Hash
	switch len(rows) {
	case 0:
		h = blake2b.Sum256([]byte{2})
	case 1:
		h = leaf(rows[0])
	default:
		//nolint:gosec // The split is strictly below len(rows).
		k := int(split(uint64(len(rows))))
		h = branch(
			tree(rows[:k], hashes, pos+1),
			tree(rows[k:], hashes, pos+2*k),
		)
	}
	if hashes != nil {
		hashes[pos] = h
	}
	return h
}

// Commit sorts a copy of the entries and rejects duplicate pool IDs.
func Commit(mark Mark, entries []Entry) (Distribution, error) {
	return commit(mark, entries, nil)
}

func commit(mark Mark, entries []Entry, hashes []Hash) (Distribution, error) {
	d := Distribution{Mark: mark, Entries: slices.Clone(entries)}
	slices.SortFunc(
		d.Entries,
		func(a, b Entry) int { return bytes.Compare(a.Pool[:], b.Pool[:]) },
	)
	for i, e := range d.Entries {
		if i > 0 && d.Entries[i-1].Pool == e.Pool {
			return Distribution{}, errors.New("duplicate pool")
		}
		var err error
		d.Total, err = add(d.Total, e.Stake)
		if err != nil {
			return Distribution{}, err
		}
	}
	d.Root = mark.commitment(
		uint64(len(entries)),
		d.Total,
		tree(d.Entries, hashes, 0),
	)
	return d, nil
}

// Verify checks all entries against a root obtained outside the response.
func (d Distribution) Verify(root Hash) error {
	got, err := Commit(d.Mark, d.Entries)
	if err != nil {
		return err
	}
	if got.Root != root || d.Root != root || got.Total != d.Total ||
		!slices.Equal(got.Entries, d.Entries) {
		return ErrInvalid
	}
	return nil
}

// Prove returns siblings in root-to-leaf order.
func (d Distribution) Prove(pool PoolID) (Proof, error) {
	return d.prove(pool, nil)
}

func (d Distribution) prove(pool PoolID, hashes []Hash) (Proof, error) {
	sibling := func(entries []Entry, pos int) Hash {
		if hashes != nil {
			return hashes[pos]
		}
		return tree(entries, nil, 0)
	}
	pos := 0
	rows := d.Entries
	i, ok := slices.BinarySearchFunc(
		rows,
		pool,
		func(e Entry, k PoolID) int { return bytes.Compare(e.Pool[:], k[:]) },
	)
	if !ok {
		return Proof{}, ErrPoolAbsent
	}
	p := Proof{
		Mark: d.Mark, Total: d.Total, Count: uint64(len(rows)),
		Index: uint64(i), //nolint:gosec // BinarySearchFunc found an entry.
		Entry: rows[i],
	}
	if len(rows) > 1 {
		p.Siblings = make([]Hash, 0, bits.Len(uint(len(rows)-1)))
	}
	for len(rows) > 1 {
		//nolint:gosec // The split is strictly below len(rows).
		k := int(split(uint64(len(rows))))
		if i < k {
			p.Siblings = append(p.Siblings, sibling(rows[k:], pos+2*k))
			pos++
			rows = rows[:k]
		} else {
			p.Siblings = append(p.Siblings, sibling(rows[:k], pos+1))
			pos += 2 * k
			rows = rows[k:]
			i -= k
		}
	}
	return p, nil
}

// Verify binds the opening to the caller's pool and trusted commitment.
func (p Proof) Verify(root Hash, pool PoolID) error {
	if p.Index >= p.Count || pool != p.Entry.Pool || p.Entry.Stake > p.Total {
		return ErrInvalid
	}
	i, n := p.Index, p.Count
	var right [64]bool
	for j := range p.Siblings {
		if n <= 1 {
			return ErrInvalid
		}
		k := split(n)
		if i < k {
			n = k
		} else {
			right[j] = true
			i -= k
			n -= k
		}
	}
	if n != 1 {
		return ErrInvalid
	}
	h := leaf(p.Entry)
	for j, sibling := range slices.Backward(p.Siblings) {
		if right[j] {
			h = branch(sibling, h)
		} else {
			h = branch(h, sibling)
		}
	}
	if p.commitment(p.Count, p.Total, h) != root {
		return ErrInvalid
	}
	return nil
}
