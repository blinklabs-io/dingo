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
	row    *record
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

func makeTrie(rows []record) (*trie, error) {
	slices.SortFunc(
		rows,
		func(a, b record) int { return bytes.Compare(a.Key[:], b.Key[:]) },
	)
	return build(rows)
}

func build(rows []record) (*trie, error) {
	t := &trie{bit: -1}
	switch len(rows) {
	case 0:
		t.hash = blake2b.Sum256([]byte{empty})
	case 1:
		t.row = &rows[0]
		t.hash = t.leafHash()
	default:
		first, last := rows[0].Key, rows[len(rows)-1].Key
		for i, v := range first {
			if v != last[i] {
				t.bit = i*8 + bits.LeadingZeros8(v^last[i])
				break
			}
		}
		if t.bit < 0 {
			return nil, errors.New("duplicate state key")
		}
		i, _ := slices.BinarySearchFunc(
			rows,
			byte(1),
			func(r record, b byte) int { return int(bitAt(r.Key, t.bit)) - int(b) },
		)
		left, err := build(rows[:i])
		if err != nil {
			return nil, err
		}
		right, err := build(rows[i:])
		if err != nil {
			return nil, err
		}
		t.child = [2]*trie{left, right}
		t.hash = t.forkHash()
	}
	return t, nil
}

func (t *trie) leafHash() Hash {
	b := append([]byte{terminal}, t.row.Key[:]...)
	return blake2b.Sum256(append(b, t.row.Value[:]...))
}

func (t *trie) splitBit() byte {
	return byte(t.bit) //nolint:gosec // Key bits are in [0, 255].
}

func (t *trie) forkHash() Hash {
	b := append([]byte{fork, t.splitBit()}, t.child[0].hash[:]...)
	return blake2b.Sum256(append(b, t.child[1].hash[:]...))
}

func (t *trie) lookup(key Hash) ([37]byte, error) {
	for t.bit >= 0 {
		t.opened = true
		t = t.child[bitAt(key, t.bit)]
	}
	t.opened = true
	if t.row == nil {
		if t.hash != blake2b.Sum256([]byte{empty}) {
			return [37]byte{}, errors.New("missing state opening")
		}
	} else if t.row.Key == key {
		return t.row.Value, nil
	}
	return [37]byte{}, nil
}

var order = binary.BigEndian

func (t *trie) write(w io.Writer) error {
	if !t.opened {
		return binary.Write(w, order, append([]byte{hidden}, t.hash[:]...))
	}
	if t.bit >= 0 {
		if _, err := w.Write([]byte{fork, t.splitBit()}); err != nil {
			return err
		}
		if err := t.child[0].write(w); err != nil {
			return err
		}
		return t.child[1].write(w)
	}
	if t.row == nil {
		_, err := w.Write([]byte{empty})
		return err
	}
	if _, err := w.Write([]byte{terminal}); err != nil {
		return err
	}
	return binary.Write(w, order, t.row)
}

func readTrie(r io.Reader, parent int) (*trie, error) {
	var tag byte
	if err := binary.Read(r, order, &tag); err != nil {
		return nil, err
	}
	t := &trie{bit: -1}
	switch tag {
	case hidden:
		if _, err := io.ReadFull(r, t.hash[:]); err != nil {
			return nil, err
		}
	case empty:
		t.hash = blake2b.Sum256([]byte{empty})
	case terminal:
		t.row = new(record)
		if err := binary.Read(r, order, t.row); err != nil {
			return nil, err
		}
		t.hash = t.leafHash()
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
