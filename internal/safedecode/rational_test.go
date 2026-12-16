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

package safedecode_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// bignum encodes an unsigned bignum (tag 2) with an n-byte magnitude.
func bignum(n int) []byte {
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

func rational(numerator, denominator []byte) []byte {
	out := []byte{0xd8, 0x1e, 0x82}
	out = append(out, numerator...)
	return append(out, denominator...)
}

// wrapped encodes item as a tag-24 byte string.
func wrapped(item []byte) []byte {
	out := []byte{0xd8, 0x18, 0x59, byte(len(item) >> 8), byte(len(item))}
	return append(out, item...)
}

// negBignum is bignum with the negative tag (3).
func negBignum(n int) []byte {
	out := bignum(n)
	out[0] = 0xc3
	return out
}

// chunked encodes item as an indefinite-length tag-24 byte string split into
// two chunks at split, so an item inside it straddles a chunk boundary.
func chunked(item []byte, split int) []byte {
	out := []byte{0xd8, 0x18, 0x5f, 0x58, byte(split)}
	out = append(out, item[:split]...)
	out = append(out, 0x58, byte(len(item)-split))
	out = append(out, item[split:]...)
	return append(out, 0xff)
}

// selfDescribe prefixes item with the self-describe tag.
func selfDescribe(item []byte) []byte {
	return append([]byte{0xd9, 0xd9, 0xf7}, item...)
}

// nest wraps item the way a certificate sits in a transaction: inside a map
// value inside an array.
func nest(item []byte) []byte {
	out := []byte{0x82, 0x01, 0xa1, 0x04}
	return append(out, item...)
}

func TestRejectOversizedRationals(t *testing.T) {
	t.Parallel()
	small := []byte{0x01}
	// A Word64 is eight bytes wide.
	atLimit := bignum(8)
	pastLimit := bignum(9)
	padded := append([]byte{0xc2, 0x58, 0x30}, make([]byte, 40)...)
	padded = append(padded, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01)
	padded[2] = byte(len(padded) - 3)
	chunkedBignum := append(append([]byte{0xc2, 0x5f, 0x58, 0x20}, bytes.Repeat([]byte{1}, 32)...),
		append([]byte{0x58, 0x20}, append(bytes.Repeat([]byte{1}, 32), 0xff)...)...)

	tests := []struct {
		name    string
		data    []byte
		oversze bool
	}{
		{"small rational", rational(small, []byte{0x05}), false},
		{"numerator at the limit", rational(atLimit, small), false},
		{"leading zero padding is not magnitude", rational(padded, small), false},
		{"oversized numerator", rational(pastLimit, small), true},
		{"oversized denominator", rational(small, pastLimit), true},
		{"nested oversized", nest(rational(small, pastLimit)), true},
		{
			"indefinite-length bignum",
			rational(
				append(append([]byte{0xc2, 0x5f, 0x58, 0x20}, bytes.Repeat([]byte{1}, 32)...),
					append([]byte{0x58, 0x20}, append(bytes.Repeat([]byte{1}, 32), 0xff)...)...),
				small,
			),
			true,
		},
		{"oversized negative bignum", rational(negBignum(9), small), true},
		{"negative bignum at the limit", rational(small, negBignum(8)), false},
		{"non-minimal array head", append([]byte{0xd8, 0x1e, 0x98, 0x02, 0x01}, pastLimit...), true},
		{"indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01}, pastLimit...), 0xff), true},
		{"tag stack before the array", append([]byte{0xd8, 0x1e, 0xd9, 0xd9, 0xf7, 0x82, 0x01}, pastLimit...), true},
		{"array of three is left to the decoder", append([]byte{0xd8, 0x1e, 0x83, 0x01, 0x01}, pastLimit...), false},
		{"oversized rational in an indefinite tag-24", nest(chunked(rational(small, pastLimit), 5)), true},
		{"small rational in an indefinite tag-24", nest(chunked(rational(small, []byte{0x05}), 2)), false},
		{"oversized byte string outside a rational", nest(append([]byte{0x59, 0x01, 0x00}, make([]byte, 256)...)), false},
		{"oversized bignum outside a rational", nest(bignum(200)), false},
		{"small rational inside a tag-24 byte string", nest(wrapped(rational(small, []byte{0x05}))), false},
		{"oversized rational inside a tag-24 byte string", nest(wrapped(rational(small, pastLimit))), true},
		{"tag-24 wrapper with malformed content", nest(wrapped([]byte{0x82, 0x01})), false},
		{"oversized numerator under self-describe", rational(selfDescribe(pastLimit), small), true},
		{"oversized denominator under self-describe", rational(small, selfDescribe(pastLimit)), true},
		{"oversized negative bignum under self-describe", rational(selfDescribe(negBignum(9)), small), true},
		{"oversized indefinite bignum under self-describe", rational(selfDescribe(chunkedBignum), small), true},
		{"oversized bignum under stacked self-describe", rational(selfDescribe(selfDescribe(pastLimit)), small), true},
		{"oversized rational under self-describe inside tag-24", nest(wrapped(rational(small, selfDescribe(pastLimit)))), true},
		{"oversized under self-describe in an indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01}, selfDescribe(pastLimit)...), 0xff), true},
		{"bignum at the limit under self-describe", rational(selfDescribe(atLimit), small), false},
		{"padded bignum under self-describe", rational(selfDescribe(padded), small), false},
		{"small integer under self-describe", rational(selfDescribe(small), small), false},
		{"wide bignum under self-describe outside a rational", nest(selfDescribe(bignum(200))), false},
		{"oversized bignum in a third item of an indefinite array", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01, 0x01}, pastLimit...), 0xff), false},
		{"oversized denominator of an indefinite array of three", append(append([]byte{0xd8, 0x1e, 0x9f, 0x01}, pastLimit...), 0x01, 0xff), false},
		{"oversized numerator of an indefinite array of three", append(append([]byte{0xd8, 0x1e, 0x9f}, pastLimit...), 0x01, 0x01, 0xff), false},
		{"oversized numerator of an indefinite array of one", append(append([]byte{0xd8, 0x1e, 0x9f}, pastLimit...), 0xff), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := safedecode.RejectOversizedRationals(tt.data, safedecode.Word64Bytes)
			if tt.oversze {
				require.ErrorIs(t, err, safedecode.ErrOversizedRational)
				return
			}
			require.NoError(t, err)
		})
	}
}

// The scan rejects only what it identifies; input it cannot walk is the
// decoder's to report.
func TestRejectOversizedRationalsLeavesMalformedInputToDecoder(t *testing.T) {
	t.Parallel()
	valid := nest(rational([]byte{0x01}, bignum(200)))
	deep := bytes.Repeat([]byte{0x81}, cbor.MaxNestedLevels+10)
	for name, data := range map[string][]byte{
		"empty":                          nil,
		"truncated mid-bignum":           valid[:len(valid)-10],
		"reserved head":                  {0x82, 0x01, 0x1c},
		"array longer than input":        {0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"nesting past the decoder limit": append(deep, rational([]byte{1}, bignum(200))...),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, safedecode.RejectOversizedRationals(data, safedecode.Word64Bytes))
		})
	}
}

// Below protocol version 12 the ledger bounds the reduced rational, so a raw
// component of any width can be valid and the caller passes no limit.
func TestRejectOversizedRationalsWithoutLimit(t *testing.T) {
	t.Parallel()
	data := nest(rational([]byte{0x01}, bignum(200)))
	require.NoError(t, safedecode.RejectOversizedRationals(data, 0))
	require.ErrorIs(
		t,
		safedecode.RejectOversizedRationals(data, safedecode.Word64Bytes),
		safedecode.ErrOversizedRational,
	)
}

// The decoder accepts nesting up to its own limit, so tags or arrays wrapped
// past any smaller cap must not hide a rational from the scan.
func TestRejectOversizedRationalsThroughDeepNesting(t *testing.T) {
	t.Parallel()
	item := rational([]byte{0x01}, bignum(9))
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
			require.ErrorIs(
				t,
				safedecode.RejectOversizedRationals(data, safedecode.Word64Bytes),
				safedecode.ErrOversizedRational,
			)
		})
	}
}

// TestArrayFirstItemRefusesBreakAsItem pins that a break byte where the first
// element belongs is not returned as one: it ends an empty indefinite array,
// and is malformed in a definite one.
func TestArrayFirstItemRefusesBreakAsItem(t *testing.T) {
	t.Parallel()
	for _, data := range [][]byte{{0x81, 0xff}, {0x9f, 0xff}} {
		_, _, ok := safedecode.ArrayFirstItem(data)
		require.False(t, ok, "% x", data)
	}
	item, end, ok := safedecode.ArrayFirstItem([]byte{0x82, 0x01, 0x02})
	require.True(t, ok)
	require.Equal(t, []byte{0x01}, item)
	require.Equal(t, 2, end)
}

// TestArrayFirstItemCopiesNothing pins that locating the first element does
// not join the chunks of an indefinite byte string inside a tag-24 wrapper,
// which only the rational check needs to read.
//
// Not t.Parallel: testing.AllocsPerRun takes a process-wide measurement.
func TestArrayFirstItemCopiesNothing(t *testing.T) {
	data := []byte{0x81, 0xd8, 0x18, 0x5f, 0x41, 0x00, 0x41, 0x00, 0xff}
	allocs := testing.AllocsPerRun(100, func() {
		_, end, ok := safedecode.ArrayFirstItem(data)
		if !ok || end != len(data) {
			t.Fatalf("first item not located: end %d ok %v", end, ok)
		}
	})
	require.Zero(t, allocs)
}

// The decoder strips self-describe tags from a rational and from each of its
// components, so a wide magnitude hidden under one is a real rational that the
// scan must refuse. The decoder is the oracle that these inputs are otherwise valid.
func TestSelfDescribeComponentsDecode(t *testing.T) {
	t.Parallel()
	wide := bignum(safedecode.Word64Bytes + 1)
	for name, data := range map[string][]byte{
		"numerator":   rational(selfDescribe(wide), []byte{0x01}),
		"denominator": rational([]byte{0x01}, selfDescribe(wide)),
		"stacked":     rational(selfDescribe(selfDescribe(wide)), []byte{0x01}),
		"indefinite array": append(
			append([]byte{0xd8, 0x1e, 0x9f, 0x01}, selfDescribe(wide)...),
			0xff,
		),
		// The tag is identified by its number, not its encoding.
		"wide self-describe head": rational(
			append([]byte{0xda, 0x00, 0x00, 0xd9, 0xf7}, wide...),
			[]byte{0x01},
		),
		"over the rational": selfDescribe(rational(wide, []byte{0x01})),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var r cbor.Rat
			_, err := cbor.Decode(data, &r)
			require.NoError(t, err, "decoder must accept the input")
			require.ErrorIs(
				t,
				safedecode.RejectOversizedRationals(data, safedecode.Word64Bytes),
				safedecode.ErrOversizedRational,
			)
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
			if err := safedecode.RejectOversizedRationals(data, safedecode.Word64Bytes); err != nil {
				t.Fatalf("error = %v; want nil", err)
			}
		})
	}
	// The allocation floor keeps the proxy from passing with no visits.
	require.GreaterOrEqual(t, counts[8], float64(1), "depth 8 must allocate")
	// Doubling the depth must roughly double the work; a scan that starts
	// over on each level multiplies it by 2^8.
	require.LessOrEqual(t, counts[16], 3*counts[8], "depths 8/16: %v", counts)
}
