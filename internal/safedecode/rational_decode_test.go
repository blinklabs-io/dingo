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
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

// transactionWithRational is a four-element transaction whose body carries
// margin under the given key, so the rational is the only thing the precheck
// can object to. Key 23 is one of the body keys only Dijkstra uses.
func transactionWithRational(key byte, margin []byte) []byte {
	out := []byte{0x84, 0xa4, 0x00, 0x80, 0x01, 0x80, 0x02, 0x00, 0x18, key}
	out = append(out, margin...)
	return append(out, 0xa0, 0xf5, 0xf6)
}

const dijkstraOnlyKey = 23

// The shared decoders run on caller-supplied bytes, so a rational wider than
// the Dijkstra wire format allows is refused before era detection or the typed
// decode builds a big.Rat from it.
func TestDecodersRefuseWideRationalsBeforeDecoding(t *testing.T) {
	t.Parallel()
	wide := transactionWithRational(
		dijkstraOnlyKey,
		rational([]byte{0x01}, bignum(safedecode.Word64Bytes+1)),
	)

	t.Run("transaction type", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.TransactionType(wide)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
	t.Run("dijkstra transaction", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.Transaction(ledger.TxTypeDijkstra, wide)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
	t.Run("dijkstra block transaction", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.DijkstraBlockTransaction(wide)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
}

// transactionWithGuards is a four-element transaction whose body carries
// guards under key 14 and margin under key 22, a key earlier eras share, so
// only the guards can make era detection try the Dijkstra decoder.
func transactionWithGuards(guards, margin []byte) []byte {
	out := []byte{0x84, 0xa4, 0x00, 0x80, 0x01, 0x80, 0x02, 0x00, 0x0e}
	out = append(out, guards...)
	out = append(out, 0x16)
	out = append(out, margin...)
	return append(out, 0xa0, 0xf5, 0xf6)
}

// Guards given as credentials exist only in Dijkstra, so detection tries the
// Dijkstra decoder on them and the wide rational is refused first. Guards
// given as key hashes are also valid Conway required signers, which detection
// prefers, so the wider Conway range still applies.
func TestTransactionTypeRefusesWideRationalBesideCredentialGuards(t *testing.T) {
	t.Parallel()
	hash := append([]byte{0x58, 0x1c}, bytes.Repeat([]byte{0x07}, 28)...)
	credentialGuards := append([]byte{0x81, 0x82, 0x00}, hash...)
	keyHashGuards := append([]byte{0x81}, hash...)
	wide := rational([]byte{0x01}, bignum(safedecode.Word64Bytes+1))

	_, err := safedecode.TransactionType(
		transactionWithGuards(credentialGuards, wide),
	)
	require.ErrorIs(t, err, safedecode.ErrOversizedRational)

	_, err = safedecode.TransactionType(
		transactionWithGuards(keyHashGuards, wide),
	)
	require.NotErrorIs(t, err, safedecode.ErrOversizedRational)
}

// A component that fits a Word64 is not refused by the precheck, and a
// Conway transaction keeps the wider range its own rules allow.
func TestDecodersAdmitRationalsWithinLimit(t *testing.T) {
	t.Parallel()
	atLimit := transactionWithRational(
		dijkstraOnlyKey,
		rational([]byte{0x01}, bignum(safedecode.Word64Bytes)),
	)
	_, err := safedecode.TransactionType(atLimit)
	require.NotErrorIs(t, err, safedecode.ErrOversizedRational)
	_, err = safedecode.Transaction(ledger.TxTypeDijkstra, atLimit)
	require.NotErrorIs(t, err, safedecode.ErrOversizedRational)
	_, err = safedecode.DijkstraBlockTransaction(atLimit)
	require.NotErrorIs(t, err, safedecode.ErrOversizedRational)
}

// A Conway transaction may carry a rational whose components are wider than a
// Word64 as written, so long as it reduces to a valid one. Neither era
// detection nor the Conway decode may refuse it.
func TestDecodersAdmitWideReducibleConwayRational(t *testing.T) {
	t.Parallel()
	two64 := append([]byte{0xc2, 0x49, 0x01}, make([]byte, 8)...)
	two65 := append([]byte{0xc2, 0x49, 0x02}, make([]byte, 8)...)
	margin := append(append([]byte{0xd8, 0x1e, 0x82}, two64...), two65...)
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
	txCbor, err := cbor.Encode([]any{body, map[uint64]any{}, true, nil})
	require.NoError(t, err)

	txType, err := safedecode.TransactionType(txCbor)
	require.NoError(t, err)
	require.Equal(t, uint(ledger.TxTypeConway), txType)
	tx, err := safedecode.Transaction(txType, txCbor)
	require.NoError(t, err)
	require.Len(t, tx.Certificates(), 1)
}
