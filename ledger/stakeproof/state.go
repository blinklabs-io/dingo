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
	"io"
	"math/bits"
	"slices"

	"golang.org/x/crypto/blake2b"
)

// A binary Patricia tree opens both present and absent keys. Each fork
// authenticates its discriminating bit. An absent key must reach a different
// leaf or the empty tree. Reaching a collapsed subtree is never absence.
type record struct {
	Key   Hash
	Value [37]byte
}

type trie struct {
	hash   Hash
	bit    int
	rows   []record
	child  [2]*trie
	opened bool
}

const (
	hidden byte = iota
	empty
	terminal
	fork
)

func bitAt(k Hash, i int) byte { return (k[i/8] >> (7 - i%8)) & 1 }

// The prover keeps sorted records at the bottom of the tree. Materializing
// a pair of heap objects per record costs more than the input projection.
// The wire tree is unchanged, including its discriminating bits.
func makeTrie(rows []record, prior *trie) (*trie, error) {
	slices.SortFunc(
		rows,
		func(a, b record) int { return bytes.Compare(a.Key[:], b.Key[:]) },
	)
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Key == rows[i].Key {
			return nil, errors.New("duplicate state key")
		}
	}
	return build(rows, prior), nil
}

// Sorted, distinct endpoints determine the first bit that divides the range.
func partition(rows []record) (int, int) {
	first, last := rows[0].Key, rows[len(rows)-1].Key
	for i, v := range first {
		if v != last[i] {
			bit := i*8 + bits.LeadingZeros8(v^last[i])
			n, _ := slices.BinarySearchFunc(
				rows,
				byte(1),
				func(r record, b byte) int {
					return int(bitAt(r.Key, bit)) - int(b)
				},
			)
			return bit, n
		}
	}
	panic("duplicate state key after sort")
}

func leafHash(row *record) Hash {
	var b [70]byte
	b[0] = terminal
	copy(b[1:], row.Key[:])
	copy(b[33:], row.Value[:])
	return blake2b.Sum256(b[:])
}

func forkHash(bit int, left, right Hash) Hash {
	var b [66]byte
	b[0] = fork
	b[1] = byte(bit) //nolint:gosec // A bit within a 256-bit key.
	copy(b[2:], left[:])
	copy(b[34:], right[:])
	return blake2b.Sum256(b[:])
}

func rangeHash(rows []record) Hash {
	switch len(rows) {
	case 0:
		return blake2b.Sum256([]byte{empty})
	case 1:
		return leafHash(&rows[0])
	}
	bit, n := partition(rows)
	return forkHash(bit, rangeHash(rows[:n]), rangeHash(rows[n:]))
}

func build(rows []record, prior *trie) *trie {
	// Small pages bound the work of opening a path. Matching only complete
	// records permits reuse even when the new snapshot is on a different fork.
	if len(rows) <= 64 {
		t := &trie{bit: -1, rows: rows}
		if prior != nil && prior.bit < 0 && slices.Equal(prior.rows, rows) {
			t.hash = prior.hash
		} else {
			t.hash = rangeHash(rows)
		}
		return t
	}
	bit, n := partition(rows)
	old := previousChildren(prior, bit)
	return newFork(bit, build(rows[:n], old[0]), build(rows[n:], old[1]))
}

func previousChildren(prior *trie, bit int) [2]*trie {
	if prior != nil && prior.bit == bit {
		return prior.child
	}
	return [2]*trie{}
}

func newFork(bit int, left, right *trie) *trie {
	return &trie{
		bit:   bit,
		child: [2]*trie{left, right},
		hash:  forkHash(bit, left.hash, right.hash),
	}
}

func (t *trie) forkHash() Hash {
	return forkHash(t.bit, t.child[0].hash, t.child[1].hash)
}

// A proof begins with a private copy of the root. Copy only the paths it
// opens. Siblings in the frozen index can be read by multiple provers.
func (t *trie) lookup(key Hash) ([37]byte, error) {
	for {
		if len(t.rows) > 1 {
			bit, n := partition(t.rows)
			t.bit = bit
			t.child = [2]*trie{
				{bit: -1, rows: t.rows[:n]},
				{bit: -1, rows: t.rows[n:]},
			}
			t.rows = nil
		} else if !t.opened && t.bit >= 0 {
			for i, c := range t.child {
				cp := *c
				t.child[i] = &cp
			}
		}
		t.opened = true
		if t.bit < 0 {
			break
		}
		t = t.child[bitAt(key, t.bit)]
	}
	if len(t.rows) == 0 {
		if t.hash != blake2b.Sum256([]byte{empty}) {
			return [37]byte{}, errors.New("missing state opening")
		}
	} else if t.rows[0].Key == key {
		return t.rows[0].Value, nil
	}
	return [37]byte{}, nil
}

var order = binary.BigEndian

func (t *trie) write(w io.Writer) error {
	if !t.opened {
		h := t.hash
		if len(t.rows) > 0 && h == (Hash{}) {
			h = rangeHash(t.rows)
		}
		var b [33]byte
		b[0] = hidden
		copy(b[1:], h[:])
		_, err := w.Write(b[:])
		return err
	}
	if t.bit >= 0 {
		//nolint:gosec // A discriminating bit in a 256-bit key.
		if _, err := w.Write([]byte{fork, byte(t.bit)}); err != nil {
			return err
		}
		if err := t.child[0].write(w); err != nil {
			return err
		}
		return t.child[1].write(w)
	}
	if len(t.rows) == 0 {
		_, err := w.Write([]byte{empty})
		return err
	}
	if _, err := w.Write([]byte{terminal}); err != nil {
		return err
	}
	return binary.Write(w, order, &t.rows[0])
}

func readTrie(r io.Reader, parent int) (*trie, error) {
	var tag byte
	if err := binary.Read(r, order, &tag); err != nil {
		return nil, err
	}
	t := &trie{bit: -1, opened: true}
	switch tag {
	case hidden:
		if _, err := io.ReadFull(r, t.hash[:]); err != nil {
			return nil, err
		}
	case empty:
		t.hash = blake2b.Sum256([]byte{empty})
	case terminal:
		t.rows = make([]record, 1)
		if err := binary.Read(r, order, &t.rows[0]); err != nil {
			return nil, err
		}
		t.hash = leafHash(&t.rows[0])
	case fork:
		var bit byte
		if err := binary.Read(r, order, &bit); err != nil {
			return nil, err
		}
		t.bit = int(bit)
		if t.bit <= parent {
			return nil, ErrInvalid
		}
		for i := range t.child {
			c, err := readTrie(r, t.bit)
			if err != nil {
				return nil, err
			}
			t.child[i] = c
		}
		t.hash = t.forkHash()
	default:
		return nil, ErrInvalid
	}
	return t, nil
}
