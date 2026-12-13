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

	"github.com/blinklabs-io/dingo/sdk/chain"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// poolRegistrationTxBytes encodes a transaction whose only certificate is a
// pool registration carrying margin, the field the rational width rule covers.
func poolRegistrationTxBytes(t *testing.T, margin []byte) []byte {
	t.Helper()
	cert := []any{
		uint64(3),
		bytes.Repeat([]byte{0x01}, 28),
		bytes.Repeat([]byte{0x02}, 32),
		uint64(500_000_000),
		uint64(340_000_000),
		cbor.RawMessage(margin),
		append([]byte{0xe0}, bytes.Repeat([]byte{0x03}, 28)...),
		[]any{bytes.Repeat([]byte{0x04}, 28)},
		[]any{},
		nil,
	}
	body := map[uint64]any{
		0: []any{[]any{bytes.Repeat([]byte{0x05}, 32), uint64(0)}},
		1: []any{},
		2: uint64(200_000),
		4: []any{cert},
	}
	raw, err := cbor.Encode([]any{body, map[uint64]any{}, true, nil})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// rationalOf encodes a tag-30 rational from two bignum magnitudes of the given
// byte widths.
func rationalOf(numeratorBytes, denominatorBytes int) []byte {
	bignum := func(n int) []byte {
		return append(
			[]byte{0xc2, 0x58, byte(n)},
			bytes.Repeat([]byte{0x01}, n)...,
		)
	}
	out := []byte{0xd8, 0x1e, 0x82}
	out = append(out, bignum(numeratorBytes)...)
	return append(out, bignum(denominatorBytes)...)
}

// A payload that arrives as bytes is decoded by TxOf, which must refuse a
// Dijkstra rational wider than the wire format allows before the decoder
// builds a big.Rat from it, as the API entry points do.
func TestTxOfRefusesWideDijkstraRational(t *testing.T) {
	t.Parallel()

	raw := poolRegistrationTxBytes(
		t, rationalOf(1, word64Bytes+1),
	)
	_, err := TxOf(chain.NewPayload(
		chain.TxView{Type: gledger.TxTypeDijkstra}, raw,
	))
	if !errors.Is(err, ErrNotTx) || !errors.Is(err, errOversizedRational) {
		t.Fatalf(
			"TxOf error = %v; want ErrNotTx wrapping the width refusal",
			err,
		)
	}
}

// BlockOf decodes a whole block, so a Dijkstra block whose transaction carries
// a wide rational is refused by the same width check before the block decoder
// runs, while a Conway-typed block is left to its own decoder.
func TestBlockOfRefusesWideDijkstraRational(t *testing.T) {
	t.Parallel()

	tx := poolRegistrationTxBytes(t, rationalOf(1, word64Bytes+1))
	// The scan runs over the whole encoding before the decoder reads its
	// shape, so a header and body pair carrying the transaction is enough.
	raw, err := cbor.Encode([]any{[]any{}, []any{cbor.RawMessage(tx)}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = BlockOf(chain.NewPayload(
		chain.BlockView{HeaderView: chain.HeaderView{
			Type: gledger.BlockTypeDijkstra,
		}},
		raw,
	))
	if !errors.Is(err, ErrNotBlock) || !errors.Is(err, errOversizedRational) {
		t.Fatalf(
			"BlockOf error = %v; want ErrNotBlock wrapping the width refusal",
			err,
		)
	}

	_, err = BlockOf(chain.NewPayload(
		chain.BlockView{HeaderView: chain.HeaderView{
			Type: gledger.BlockTypeConway,
		}},
		raw,
	))
	if errors.Is(err, errOversizedRational) {
		t.Fatalf(
			"BlockOf error = %v; Conway blocks have no raw width rule",
			err,
		)
	}
}

// Earlier eras bound the reduced rational, so a Conway transaction whose
// rational is wide as written but reduces to a valid one still decodes, and a
// Dijkstra rational at the width limit is accepted.
func TestTxOfAdmitsWideReducibleConwayRational(t *testing.T) {
	t.Parallel()

	// 2^64 / 2^65 reduces to 1/2.
	two64 := append([]byte{0xc2, 0x49, 0x01}, make([]byte, 8)...)
	two65 := append([]byte{0xc2, 0x49, 0x02}, make([]byte, 8)...)
	wide := append(append([]byte{0xd8, 0x1e, 0x82}, two64...), two65...)
	tx, err := TxOf(chain.NewPayload(
		chain.TxView{Type: gledger.TxTypeConway},
		poolRegistrationTxBytes(t, wide),
	))
	if err != nil || len(tx.Certificates()) != 1 {
		t.Fatalf("TxOf = %v, %v; want one certificate", tx, err)
	}

	tx, err = TxOf(chain.NewPayload(
		chain.TxView{Type: gledger.TxTypeDijkstra},
		poolRegistrationTxBytes(t, rationalOf(1, word64Bytes)),
	))
	if err != nil || len(tx.Certificates()) != 1 {
		t.Fatalf("TxOf = %v, %v; want one certificate", tx, err)
	}
}
