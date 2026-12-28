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
//
// The permutation and sponge are ported from midnight-circuits 7.2.2
// (src/hash/poseidon/poseidon_cpu.rs), and the byte-oriented digest from
// mithril-stm's hash/poseidon.rs at Mithril release 2650.0.
// midnight-circuits: Copyright (C) Midnight Foundation, Apache-2.0.
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"math/big"
	"sync"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
)

const (
	poseidonWidth        = 3
	poseidonRate         = 2
	poseidonFullRounds   = 8
	poseidonPartialRound = 60
)

var (
	poseidonParamsOnce sync.Once
	poseidonRC         [poseidonFullRounds + poseidonPartialRound][poseidonWidth]fr.Element
	poseidonMDSElems   [poseidonWidth][poseidonWidth]fr.Element
)

func poseidonParams() {
	poseidonParamsOnce.Do(func() {
		for r := range poseidonRC {
			for c := range poseidonRC[r] {
				poseidonRC[r][c] = mustFrHex(poseidonRoundConstants[r][c])
			}
		}
		for r := range poseidonMDSElems {
			for c := range poseidonMDSElems[r] {
				poseidonMDSElems[r][c] = mustFrHex(poseidonMDS[r][c])
			}
		}
	})
}

func mustFrHex(s string) fr.Element {
	n, ok := new(big.Int).SetString(s, 16)
	if !ok {
		panic("invalid field constant")
	}
	var e fr.Element
	e.SetBigInt(n)
	return e
}

// frFromLE reduces 32 little-endian bytes modulo the field, as the
// reference's from_raw does.
func frFromLE(b []byte) fr.Element {
	le := make([]byte, 32)
	copy(le, b)
	for i, j := 0, len(le)-1; i < j; i, j = i+1, j-1 {
		le[i], le[j] = le[j], le[i]
	}
	var e fr.Element
	e.SetBigInt(new(big.Int).SetBytes(le))
	return e
}

// frToLE is the canonical 32-byte little-endian encoding of e.
func frToLE(e *fr.Element) []byte {
	be := e.Bytes()
	out := make([]byte, 32)
	for i := range be {
		out[31-i] = be[i]
	}
	return out
}

func frCanonicalFromLE(b []byte) (fr.Element, bool) {
	var e fr.Element
	if len(b) != 32 {
		return e, false
	}
	be := make([]byte, 32)
	for i := range b {
		be[31-i] = b[i]
	}
	if err := e.SetBytesCanonical(be); err != nil {
		return e, false
	}
	return e, true
}

func poseidonSBox(x *fr.Element) {
	var sq fr.Element
	sq.Square(x)
	sq.Square(&sq)
	x.Mul(x, &sq)
}

func poseidonLinear(state *[poseidonWidth]fr.Element, next [poseidonWidth]fr.Element) {
	for i := range poseidonWidth {
		for j := range poseidonWidth {
			var t fr.Element
			t.Mul(&poseidonMDSElems[i][j], &state[j])
			next[i].Add(&next[i], &t)
		}
	}
	*state = next
}

func poseidonPermute(state *[poseidonWidth]fr.Element) {
	poseidonParams()
	for i := range state {
		state[i].Add(&state[i], &poseidonRC[0][i])
	}
	total := poseidonFullRounds + poseidonPartialRound
	for r := range total {
		full := r < poseidonFullRounds/2 ||
			r >= poseidonFullRounds/2+poseidonPartialRound
		if full {
			for i := range state {
				poseidonSBox(&state[i])
			}
		} else {
			poseidonSBox(&state[poseidonWidth-1])
		}
		var next [poseidonWidth]fr.Element
		if r != total-1 {
			next = poseidonRC[r+1]
		}
		poseidonLinear(state, next)
	}
}

// poseidonSponge is the reference's CPU sponge. A fixed-size sponge knows its
// input length up front; a variable-length one pads with it and can be
// squeezed more than once.
type poseidonSponge struct {
	register [poseidonWidth]fr.Element
	queue    []fr.Element
	fixedLen int
	squeezed int
}

func newPoseidonSponge(inputLen int) *poseidonSponge {
	s := &poseidonSponge{fixedLen: inputLen}
	if inputLen >= 0 {
		s.register[poseidonRate].SetUint64(uint64(inputLen))
	} else {
		s.register[poseidonRate].SetBigInt(new(big.Int).Lsh(big.NewInt(1), 64))
	}
	return s
}

func (s *poseidonSponge) absorb(in ...fr.Element) {
	s.queue = append(s.queue, in...)
	s.squeezed = 0
}

func (s *poseidonSponge) squeeze() fr.Element {
	if s.squeezed > 0 {
		out := s.register[s.squeezed%poseidonRate]
		s.squeezed = (s.squeezed + 1) % poseidonRate
		return out
	}
	if s.fixedLen < 0 {
		var pad fr.Element
		pad.SetUint64(uint64(len(s.queue)))
		s.queue = append(s.queue, pad)
	}
	for start := 0; start < len(s.queue); start += poseidonRate {
		end := min(start+poseidonRate, len(s.queue))
		for i, v := range s.queue[start:end] {
			s.register[i].Add(&s.register[i], &v)
		}
		poseidonPermute(&s.register)
	}
	s.queue = nil
	s.squeezed = 1 % poseidonRate
	return s.register[0]
}

// poseidonHash is PoseidonChip::hash over the BLS12-381 scalar field, which
// is the Jubjub base field.
func poseidonHash(in ...fr.Element) fr.Element {
	s := newPoseidonSponge(len(in))
	s.absorb(in...)
	return s.squeeze()
}

// poseidonDigest is mithril-stm's MidnightPoseidonDigest: every update is
// zero-padded on the right to a multiple of 32 bytes and each 32-byte chunk
// is reduced into a field element, so update boundaries are significant.
type poseidonDigest struct {
	elems []fr.Element
}

func (d *poseidonDigest) update(data []byte) *poseidonDigest {
	for off := 0; off < len(data); off += 32 {
		d.elems = append(d.elems, frFromLE(data[off:min(off+32, len(data))]))
	}
	return d
}

func (d *poseidonDigest) sum() []byte {
	h := poseidonHash(d.elems...)
	return frToLE(&h)
}
