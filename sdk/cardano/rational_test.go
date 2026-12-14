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

package cardano

import (
	"bytes"
	"errors"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
)

// The cases below mirror the node's scan tests: the SDK copy of the width scan
// must accept and refuse the same inputs.

// bignumOf encodes an unsigned bignum (tag 2) with an n-byte magnitude.
func bignumOf(n int) []byte {
	out := []byte{0xc2}
	switch {
	case n < 24:
		out = append(out, 0x40|byte(n))
	case n < 256:
		out = append(out, 0x58, byte(n))
	default:
		out = append(out, 0x59, byte(n>>8), byte(n))
	}
	return append(out, bytes.Repeat([]byte{0x01}, n)...)
}

func negBignumOf(n int) []byte {
	out := bignumOf(n)
	out[0] = 0xc3
	return out
}

// selfDescribe prefixes item with the self-describe tag.
func selfDescribe(item []byte) []byte {
	return append([]byte{0xd9, 0xd9, 0xf7}, item...)
}

func rationalFrom(numerator, denominator []byte) []byte {
	out := []byte{0xd8, 0x1e, 0x82}
	out = append(out, numerator...)
	return append(out, denominator...)
}

// wrap24 encodes item as a tag-24 byte string.
func wrap24(item []byte) []byte {
	out := []byte{0xd8, 0x18, 0x59, byte(len(item) >> 8), byte(len(item))}
	return append(out, item...)
}

// chunked24 encodes item as an indefinite-length tag-24 byte string split in
// two chunks at split, so the item straddles a chunk boundary.
func chunked24(item []byte, split int) []byte {
	out := []byte{0xd8, 0x18, 0x5f, 0x58, byte(split)}
	out = append(out, item[:split]...)
	out = append(out, 0x58, byte(len(item)-split))
	out = append(out, item[split:]...)
	return append(out, 0xff)
}

// nestInTx places item the way a certificate sits in a transaction: inside a
// map value inside an array.
func nestInTx(item []byte) []byte {
	return append([]byte{0x82, 0x01, 0xa1, 0x04}, item...)
}

func TestRejectOversizedRationals(t *testing.T) {
	t.Parallel()
	small := []byte{0x01}
	atLimit := bignumOf(word64Bytes)
	pastLimit := bignumOf(word64Bytes + 1)
	padded := append([]byte{0xc2, 0x58, 0x30}, make([]byte, 40)...)
	padded = append(padded, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01)
	padded[2] = byte(len(padded) - 3)
	chunkedBignum := append(
		append([]byte{0xc2, 0x5f, 0x58, 0x20}, bytes.Repeat([]byte{1}, 32)...),
		append(
			[]byte{0x58, 0x20},
			append(bytes.Repeat([]byte{1}, 32), 0xff)...,
		)...,
	)

	tests := []struct {
		name      string
		data      []byte
		oversized bool
	}{
		{"small rational", rationalFrom(small, []byte{0x05}), false},
		{"numerator at the limit", rationalFrom(atLimit, small), false},
		{"leading zero padding is not magnitude", rationalFrom(padded, small), false},
		{"oversized numerator", rationalFrom(pastLimit, small), true},
		{"oversized denominator", rationalFrom(small, pastLimit), true},
		{"nested oversized", nestInTx(rationalFrom(small, pastLimit)), true},
		{"indefinite-length bignum", rationalFrom(chunkedBignum, small), true},
		{"oversized negative bignum", rationalFrom(negBignumOf(9), small), true},
		{"negative bignum at the limit", rationalFrom(small, negBignumOf(8)), false},
		{"non-minimal array head", append([]byte{0xd8, 0x1e, 0x98, 0x02, 0x01}, pastLimit...), true},
		{"indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01}, pastLimit...), 0xff), true},
		{"tag stack before the array", append([]byte{0xd8, 0x1e, 0xd9, 0xd9, 0xf7, 0x82, 0x01}, pastLimit...), true},
		{"array of three is left to the decoder", append([]byte{0xd8, 0x1e, 0x83, 0x01, 0x01}, pastLimit...), false},
		{"oversized rational in an indefinite tag-24", nestInTx(chunked24(rationalFrom(small, pastLimit), 5)), true},
		{"small rational in an indefinite tag-24", nestInTx(chunked24(rationalFrom(small, []byte{0x05}), 2)), false},
		{"oversized byte string outside a rational", nestInTx(append([]byte{0x59, 0x01, 0x00}, make([]byte, 256)...)), false},
		{"oversized bignum outside a rational", nestInTx(bignumOf(200)), false},
		{"small rational inside a tag-24 byte string", nestInTx(wrap24(rationalFrom(small, []byte{0x05}))), false},
		{"oversized rational inside a tag-24 byte string", nestInTx(wrap24(rationalFrom(small, pastLimit))), true},
		{"tag-24 wrapper with malformed content", nestInTx(wrap24([]byte{0x82, 0x01})), false},
		{"oversized numerator under self-describe", rationalFrom(selfDescribe(pastLimit), small), true},
		{"oversized denominator under self-describe", rationalFrom(small, selfDescribe(pastLimit)), true},
		{"oversized negative bignum under self-describe", rationalFrom(selfDescribe(negBignumOf(9)), small), true},
		{"oversized indefinite bignum under self-describe", rationalFrom(selfDescribe(chunkedBignum), small), true},
		{"oversized bignum under stacked self-describe", rationalFrom(selfDescribe(selfDescribe(pastLimit)), small), true},
		{"oversized rational under self-describe inside tag-24", nestInTx(wrap24(rationalFrom(small, selfDescribe(pastLimit)))), true},
		{"oversized rational under self-describe in an indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01}, selfDescribe(pastLimit)...), 0xff), true},
		{"bignum at the limit under self-describe", rationalFrom(selfDescribe(atLimit), small), false},
		{"padded bignum under self-describe", rationalFrom(selfDescribe(padded), small), false},
		{"small integer under self-describe", rationalFrom(selfDescribe(small), small), false},
		{"wide bignum under self-describe outside a rational", nestInTx(selfDescribe(bignumOf(200))), false},
		{"oversized bignum in a third item of an indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01, 0x01}, pastLimit...), 0xff), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := rejectOversizedRationals(tt.data, word64Bytes)
			if tt.oversized != errors.Is(err, errOversizedRational) || (!tt.oversized && err != nil) {
				t.Fatalf("error = %v; want oversized = %v", err, tt.oversized)
			}
		})
	}
}

// The scan rejects only what it identifies; input it cannot walk is the
// decoder's to report.
func TestRejectOversizedRationalsLeavesMalformedInputToDecoder(t *testing.T) {
	t.Parallel()
	valid := nestInTx(rationalFrom([]byte{0x01}, bignumOf(200)))
	deep := bytes.Repeat([]byte{0x81}, cbor.MaxNestedLevels+10)
	for name, data := range map[string][]byte{
		"empty":                          nil,
		"truncated mid-bignum":           valid[:len(valid)-10],
		"reserved head":                  {0x82, 0x01, 0x1c},
		"array longer than input":        {0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"nesting past the decoder limit": append(deep, rationalFrom([]byte{1}, bignumOf(200))...),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := rejectOversizedRationals(data, word64Bytes); err != nil {
				t.Fatalf("error = %v; want nil", err)
			}
		})
	}
}

// Below protocol version 12 the ledger bounds the reduced rational, so the
// caller passes no limit and a component of any width is left alone.
func TestRejectOversizedRationalsWithoutLimit(t *testing.T) {
	t.Parallel()
	data := nestInTx(rationalFrom([]byte{0x01}, bignumOf(200)))
	if err := rejectOversizedRationals(data, 0); err != nil {
		t.Fatalf("no limit: error = %v; want nil", err)
	}
	if err := rejectOversizedRationals(data, word64Bytes); !errors.Is(err, errOversizedRational) {
		t.Fatalf("limit: error = %v; want errOversizedRational", err)
	}
}

// The decoder accepts nesting up to its own limit, so tags or arrays wrapped
// past any smaller cap must not hide a rational from the scan.
func TestRejectOversizedRationalsThroughDeepNesting(t *testing.T) {
	t.Parallel()
	item := rationalFrom([]byte{0x01}, bignumOf(9))
	tags := append(bytes.Repeat([]byte{0xd8, 0x37}, 200), item...)
	arrays := append(bytes.Repeat([]byte{0x81}, 200), item...)
	earlier := append([]byte{0x82}, bytes.Repeat([]byte{0x81}, 200)...)
	earlier = append(earlier, 0x00)
	earlier = append(earlier, item...)
	// The decoder reads a tag stack without charging each tag to its nesting
	// budget, so a stack longer than that budget still reaches the rational.
	stack := append(
		bytes.Repeat([]byte{0xd8, 0x37}, cbor.MaxNestedLevels+100),
		item...,
	)
	for name, data := range map[string][]byte{
		"tags before the rational":             tags,
		"tag stack past the nesting limit":     stack,
		"arrays around the rational":           arrays,
		"deep nesting before a later rational": earlier,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := rejectOversizedRationals(data, word64Bytes)
			if !errors.Is(err, errOversizedRational) {
				t.Fatalf("error = %v; want errOversizedRational", err)
			}
		})
	}
}

// The decoder strips self-describe tags from a rational's components, so a
// wide magnitude hidden under one is a real rational that the scan must
// refuse. The decoder is the oracle that these inputs are otherwise valid.
func TestSelfDescribeComponentsDecode(t *testing.T) {
	t.Parallel()
	for name, data := range map[string][]byte{
		"numerator":   rationalFrom(selfDescribe(bignumOf(word64Bytes+1)), []byte{0x01}),
		"denominator": rationalFrom([]byte{0x01}, selfDescribe(bignumOf(word64Bytes+1))),
		"stacked":     rationalFrom(selfDescribe(selfDescribe(bignumOf(word64Bytes+1))), []byte{0x01}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var r cbor.Rat
			if _, err := cbor.Decode(data, &r); err != nil {
				t.Fatalf("decode error = %v; want the decoder to accept it", err)
			}
		})
	}
}

// nestedRationals builds depth levels of an indefinite array that a rational
// scan reads as a two-item rational plus one extra item, each level holding
// the one below as its first component. The innermost item is an
// indefinite-length tag-24 wrapper, which the scan allocates for on every
// visit, so allocations count visits.
func nestedRationals(depth int) []byte {
	out := []byte{0xd8, 0x18, 0x5f, 0x41, 0x01, 0xff}
	for range depth {
		next := []byte{0xd8, 0x1e, 0x9f}
		next = append(next, out...)
		out = append(next, 0x01, 0x01, 0xff)
	}
	return out
}

// Not t.Parallel: testing.AllocsPerRun is a process-wide measurement.
func TestRejectOversizedRationalsVisitsEachItemOnce(t *testing.T) {
	counts := map[int]float64{}
	for _, depth := range []int{8, 16} {
		data := nestedRationals(depth)
		counts[depth] = testing.AllocsPerRun(1, func() {
			if err := rejectOversizedRationals(data, word64Bytes); err != nil {
				t.Fatalf("error = %v; want nil", err)
			}
		})
	}
	// Doubling the depth must roughly double the work. A scan that starts
	// over on each level multiplies it by 2^8.
	if counts[16] > 3*counts[8] {
		t.Fatalf(
			"allocations at depth 16 = %v, at depth 8 = %v; want linear growth",
			counts[16],
			counts[8],
		)
	}
}
