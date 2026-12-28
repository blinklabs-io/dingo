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

package mempool

import (
	"context"
	"crypto/ed25519"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// signedTxCbor encodes a Conway transaction with no inputs, one vkey witness
// and the given fee. corrupt flips a bit of the signature.
func signedTxCbor(t *testing.T, fee uint64, corrupt bool) []byte {
	t.Helper()
	body, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{}},
		1: []any{},
		2: fee,
	})
	require.NoError(t, err)
	privateKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey, ok := privateKey.Public().(ed25519.PublicKey)
	require.True(t, ok)
	hash := lcommon.Blake2b256Hash(body)
	signature := ed25519.Sign(privateKey, hash[:])
	if corrupt {
		signature[0] ^= 0x01
	}
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(body),
		map[uint]any{0: []any{[]any{[]byte(publicKey), signature}}},
		true,
		nil,
	})
	require.NoError(t, err)
	return txCbor
}

// signatureValidator checks witness signatures for real, using the outcome
// PreverifyTransactionSignatures stored when there is one.
type signatureValidator struct {
	enforce atomic.Bool
	results sync.Map // transaction hash -> *lcommon.PreverifiedSignatures

	inFlight, peak atomic.Int32
	// want is how many pre-verifications must be running together before any
	// of them returns.
	want        int32
	together    chan struct{}
	togetherOne sync.Once
	serial      atomic.Bool

	unverified atomic.Int32
}

func (v *signatureValidator) PreverifyTransactionSignatures(
	tx gledger.Transaction,
) {
	n := v.inFlight.Add(1)
	defer v.inFlight.Add(-1)
	for {
		peak := v.peak.Load()
		if n <= peak || v.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	if n >= v.want {
		v.togetherOne.Do(func() { close(v.together) })
	}
	select {
	case <-v.together:
	case <-time.After(testutil.AsyncWait):
		v.serial.Store(true)
		v.togetherOne.Do(func() { close(v.together) })
	}
	v.results.Store(tx.Hash(), lcommon.PreverifySignatures(tx))
}

func (v *signatureValidator) ValidateTx(tx gledger.Transaction) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *signatureValidator) ValidateTxWithOverlay(
	tx gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	if !v.enforce.Load() {
		return nil
	}
	stored, ok := v.results.Load(tx.Hash())
	if !ok {
		v.unverified.Add(1)
		stored = lcommon.PreverifySignatures(tx)
	}
	signatures, ok := stored.(*lcommon.PreverifiedSignatures)
	if !ok {
		return errors.New("unexpected stored outcome")
	}
	return lcommon.VerifyTransactionWithSignatures(
		tx, 0, nil, nil,
		[]lcommon.UtxoValidationRuleFunc{lcommon.UtxoValidateSignatures},
		signatures,
	)
}

// A rebuild verifies the signatures of the transactions it is about to
// revalidate concurrently, within its worker bound, and still drops exactly
// the transaction whose witness is invalid.
func TestRebuildPreverifiesSignaturesConcurrently(t *testing.T) {
	t.Parallel()
	const pooled = 32
	const badIndex = 17
	v := &signatureValidator{
		want:     int32(min(2, runtime.GOMAXPROCS(0))), // #nosec G115 -- at most 2
		together: make(chan struct{}),
	}
	pool := newTestMempoolWithValidator(t, v)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, pool.Stop(ctx))
	})

	var want []string
	for i := range pooled {
		txCbor := signedTxCbor(t, uint64(i)+1000, i == badIndex) // #nosec G115
		require.NoError(t, pool.AddTransaction(
			t.Context(), uint(conway.EraIdConway), txCbor,
		))
		if i != badIndex {
			tx, err := gledger.NewTransactionFromCbor(
				uint(conway.EraIdConway), txCbor,
			)
			require.NoError(t, err)
			want = append(want, tx.Hash().String())
		}
	}
	require.Len(t, pool.Transactions(), pooled)

	v.enforce.Store(true)
	require.NoError(t, pool.rebuildOverlay(t.Context()))

	var got []string
	for _, tx := range pool.Transactions() {
		got = append(got, tx.Hash)
	}
	require.Equal(t, want, got)
	require.Zero(t, v.unverified.Load(),
		"transactions validated without being pre-verified")
	require.False(t, v.serial.Load(), "pre-verification did not run concurrently")
	require.LessOrEqual(t, v.peak.Load(), int32(8))
}
