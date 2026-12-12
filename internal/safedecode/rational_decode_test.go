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

// poolRegistrationTx is a transaction whose only certificate is a pool
// registration carrying margin, the field the width rule exists for. Non-nil
// guards go under body key 14: given as credentials they exist only in
// Dijkstra, so they make the transaction Dijkstra without touching the
// rational. blockForm orders the last two items as a block_transaction does.
func poolRegistrationTx(
	t *testing.T,
	margin []byte,
	guards []any,
	blockForm bool,
) []byte {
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
	if guards != nil {
		body[14] = guards
	}
	items := []any{body, map[uint64]any{}, true, nil}
	if blockForm {
		items = []any{body, map[uint64]any{}, nil, true}
	}
	txCbor, err := cbor.Encode(items)
	require.NoError(t, err)
	return txCbor
}

var guardHash = bytes.Repeat([]byte{0x07}, 28)

// credentialGuards are required signers given as a credential, a form only
// Dijkstra accepts.
func credentialGuards() []any {
	return []any{[]any{uint64(0), guardHash}}
}

// wideReducibleMargin is 2^64/2^65: nine-byte components that reduce to 1/2.
func wideReducibleMargin() []byte {
	two64 := append([]byte{0xc2, 0x49, 0x01}, make([]byte, 8)...)
	two65 := append([]byte{0xc2, 0x49, 0x02}, make([]byte, 8)...)
	return append(append([]byte{0xd8, 0x1e, 0x82}, two64...), two65...)
}

// The shared decoders run on caller-supplied bytes, so a rational wider than
// the Dijkstra wire format allows is refused before era detection or the typed
// decode builds a big.Rat from it.
func TestDecodersRefuseWideRationalsBeforeDecoding(t *testing.T) {
	t.Parallel()
	wide := rational([]byte{0x01}, bignum(safedecode.Word64Bytes+1))
	tx := poolRegistrationTx(t, wide, credentialGuards(), false)
	blockTx := poolRegistrationTx(t, wide, credentialGuards(), true)

	t.Run("transaction type", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.TransactionType(tx)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
	t.Run("dijkstra transaction", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.Transaction(ledger.TxTypeDijkstra, tx)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
	t.Run("dijkstra block transaction", func(t *testing.T) {
		t.Parallel()
		_, err := safedecode.DijkstraBlockTransaction(blockTx)
		require.ErrorIs(t, err, safedecode.ErrOversizedRational)
	})
}

// Guards given as credentials exist only in Dijkstra, so detection tries the
// Dijkstra decoder on them and the wide rational is refused first. Guards
// given as key hashes are also valid Conway required signers, which detection
// prefers, so the wider Conway range still applies and the margin decodes.
func TestTransactionTypeRefusesWideRationalBesideCredentialGuards(t *testing.T) {
	t.Parallel()
	_, err := safedecode.TransactionType(
		poolRegistrationTx(t, wideReducibleMargin(), credentialGuards(), false),
	)
	require.ErrorIs(t, err, safedecode.ErrOversizedRational)

	txType, err := safedecode.TransactionType(
		poolRegistrationTx(t, wideReducibleMargin(), []any{guardHash}, false),
	)
	require.NoError(t, err)
	require.Equal(t, uint(ledger.TxTypeConway), txType)
}

// A margin whose components fit a Word64 is a valid Dijkstra margin, so every
// decoder accepts it, and accepts it as Dijkstra.
func TestDecodersAdmitRationalsWithinLimit(t *testing.T) {
	t.Parallel()
	atLimit := rational([]byte{0x01}, bignum(safedecode.Word64Bytes))
	tx := poolRegistrationTx(t, atLimit, credentialGuards(), false)

	txType, err := safedecode.TransactionType(tx)
	require.NoError(t, err)
	require.Equal(t, uint(ledger.TxTypeDijkstra), txType)

	decoded, err := safedecode.Transaction(ledger.TxTypeDijkstra, tx)
	require.NoError(t, err)
	require.Len(t, decoded.Certificates(), 1)

	decoded, err = safedecode.DijkstraBlockTransaction(
		poolRegistrationTx(t, atLimit, credentialGuards(), true),
	)
	require.NoError(t, err)
	require.Len(t, decoded.Certificates(), 1)
}

// A Conway transaction may carry a rational whose components are wider than a
// Word64 as written, so long as it reduces to a valid one. Neither era
// detection nor the Conway decode may refuse it.
func TestDecodersAdmitWideReducibleConwayRational(t *testing.T) {
	t.Parallel()
	txCbor := poolRegistrationTx(t, wideReducibleMargin(), nil, false)

	txType, err := safedecode.TransactionType(txCbor)
	require.NoError(t, err)
	require.Equal(t, uint(ledger.TxTypeConway), txType)
	tx, err := safedecode.Transaction(txType, txCbor)
	require.NoError(t, err)
	require.Len(t, tx.Certificates(), 1)
}
