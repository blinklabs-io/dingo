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

package ogmios

import "math/big"

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

var base58Digit = func() (table [256]byte) {
	for i := range table {
		table[i] = 0xff
	}
	for i := range len(base58Alphabet) {
		table[base58Alphabet[i]] = byte(i)
	}
	return table
}()

// base58LeafDigits is the longest run of base58 digits whose value fits a
// uint64: 58^10 < 2^64 < 58^11.
const base58LeafDigits = 10

// decodeBase58 decodes Bitcoin-alphabet base58, each leading '1' becoming a
// leading zero byte. It reports false for a character outside the alphabet
// or an empty string.
//
// A digit-at-a-time decoder multiplies one growing integer once per chunk,
// which is quadratic in the length. Splitting the digits in half and joining
// the halves as hi*58^len(lo) + lo instead puts the cost in a few
// multiplications of large, balanced operands, where math/big switches to
// Karatsuba, so a long string that is not an address cannot cost the
// quadratic time before the address check rejects it.
func decodeBase58(text string) ([]byte, bool) {
	if text == "" {
		return nil, false
	}
	digits := make([]byte, len(text))
	for i := range len(text) {
		d := base58Digit[text[i]]
		if d == 0xff {
			return nil, false
		}
		digits[i] = d
	}
	zeros := 0
	for zeros < len(digits) && digits[zeros] == 0 {
		zeros++
	}
	powers := map[int]*big.Int{}
	value := base58Value(digits[zeros:], powers).Bytes()
	out := make([]byte, zeros+len(value))
	copy(out[zeros:], value)
	return out, true
}

func base58Value(digits []byte, powers map[int]*big.Int) *big.Int {
	if len(digits) <= base58LeafDigits {
		var v uint64
		for _, d := range digits {
			v = v*58 + uint64(d)
		}
		return new(big.Int).SetUint64(v)
	}
	mid := len(digits) / 2
	hi := base58Value(digits[:mid], powers)
	lo := base58Value(digits[mid:], powers)
	hi.Mul(hi, base58Power(len(digits)-mid, powers))
	return hi.Add(hi, lo)
}

// base58Power returns 58^n, memoised: halving gives at most two distinct
// lengths per level, so the recursion asks for O(log n) powers.
func base58Power(n int, powers map[int]*big.Int) *big.Int {
	if p, ok := powers[n]; ok {
		return p
	}
	p := new(big.Int).Exp(big.NewInt(58), big.NewInt(int64(n)), nil)
	powers[n] = p
	return p
}
