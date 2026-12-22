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

package eras

import (
	"crypto/ed25519"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// signedConwayTestTransaction returns a Conway transaction with no inputs
// whose body is set by fee and which carries one vkey witness from the key
// seedByte selects. corrupt flips a bit of the signature.
func signedConwayTestTransaction(
	t *testing.T,
	fee uint64,
	seedByte byte,
	corrupt bool,
) *conway.ConwayTransaction {
	t.Helper()
	tx := &conway.ConwayTransaction{}
	tx.Body.TxFee = fee
	bodyCbor, err := cbor.Encode(&tx.Body)
	require.NoError(t, err)
	tx.Body.SetCbor(bodyCbor)
	seed := make([]byte, ed25519.SeedSize)
	seed[len(seed)-1] = seedByte
	privateKey := ed25519.NewKeyFromSeed(seed)
	publicKey, ok := privateKey.Public().(ed25519.PublicKey)
	require.True(t, ok)
	txHash := tx.Hash()
	signature := ed25519.Sign(privateKey, txHash[:])
	if corrupt {
		signature[0] ^= 0x01
	}
	tx.WitnessSet.VkeyWitnesses = cbor.NewSetType(
		[]lcommon.VkeyWitness{{Vkey: publicKey, Signature: signature}},
		false,
	)
	return tx
}

type signatureCachingLedgerState struct {
	*mockLedgerState
	cache *SignatureResultCache
}

func (s signatureCachingLedgerState) SignatureResultCache() *SignatureResultCache {
	return s.cache
}

func TestSignatureResultCacheReusesVerdictsThroughValidation(t *testing.T) {
	t.Parallel()
	ls := signatureCachingLedgerState{
		mockLedgerState: newMockLedgerState(),
		cache:           NewSignatureResultCache(0),
	}
	rule := reusePreverifiedSignatures(lcommon.UtxoValidateSignatures)
	valid := signedConwayTestTransaction(t, 1, 1, false)
	require.NoError(t, rule(valid, 0, ls, nil))
	first := ls.cache.current[valid.Hash()]
	require.NotNil(t, first)
	require.NoError(t, rule(valid, 0, ls, nil))
	require.Same(t, first, ls.cache.Verify(valid))

	invalid := signedConwayTestTransaction(t, 5, 1, true)
	cachedErr := rule(invalid, 0, ls, nil)
	require.ErrorContains(t, cachedErr, "invalid vkey signature")
	require.Same(t, cachedErr, rule(invalid, 0, ls, nil))

	uncached := newMockLedgerState()
	require.NoError(t, rule(valid, 0, uncached, nil))
	inlineErr := rule(invalid, 0, uncached, nil)
	require.ErrorContains(t, inlineErr, "invalid vkey signature")
	require.NotSame(t, inlineErr, rule(invalid, 0, uncached, nil))
}

func TestSignatureResultCacheZeroValueIsUsable(t *testing.T) {
	t.Parallel()
	var c SignatureResultCache
	tx := signedConwayTestTransaction(t, 4, 1, false)
	first := c.Verify(tx)
	require.NotNil(t, first)
	require.Same(t, first, c.Verify(tx))
}

func TestSignatureResultCacheResultCoversOnlyItsWitnesses(t *testing.T) {
	t.Parallel()
	rule := reusePreverifiedSignatures(lcommon.UtxoValidateSignatures)
	good := signedConwayTestTransaction(t, 2, 1, false)
	forged := signedConwayTestTransaction(t, 2, 1, true)
	require.Equal(t, good.Hash(), forged.Hash(), "the bodies must match")

	for _, first := range []*conway.ConwayTransaction{good, forged} {
		ls := signatureCachingLedgerState{
			mockLedgerState: newMockLedgerState(),
			cache:           NewSignatureResultCache(0),
		}
		warmed := ls.cache.Verify(first)
		require.NoError(t, rule(good, 0, ls, nil))
		require.Error(t, rule(forged, 0, ls, nil))
		require.Same(t, warmed, ls.cache.Verify(first))
	}
}

func TestSignatureResultCacheKeepsRecentEntries(t *testing.T) {
	t.Parallel()
	c := NewSignatureResultCache(0)
	txs := make([]lcommon.Transaction, 2*minSignatureResultCacheGeneration+1)
	for i := range txs {
		// Unsigned transactions verify trivially, which keeps this fast.
		tx := &conway.ConwayTransaction{}
		tx.Body.TxFee = uint64(i) + 1000 // #nosec G115 -- small test index
		bodyCbor, err := cbor.Encode(&tx.Body)
		require.NoError(t, err)
		tx.Body.SetCbor(bodyCbor)
		txs[i] = tx
	}
	retained, evicted := c.Verify(txs[0]), c.Verify(txs[1])
	for _, tx := range txs[2:minSignatureResultCacheGeneration] {
		c.Verify(tx)
	}
	c.Verify(txs[minSignatureResultCacheGeneration])
	require.Same(t, retained, c.Verify(txs[0]))
	recentIndex := 2*minSignatureResultCacheGeneration - 1
	for _, tx := range txs[minSignatureResultCacheGeneration+1 : recentIndex] {
		c.Verify(tx)
	}
	recentTx := txs[recentIndex]
	recent := c.Verify(recentTx)
	// One more starts a third generation and drops the first, except txs[0],
	// which the lookup moved forward.
	c.Verify(txs[2*minSignatureResultCacheGeneration])
	require.Same(t, retained, c.Verify(txs[0]))
	require.Same(t, recent, c.Verify(recentTx))
	require.NotSame(t, evicted, c.Verify(txs[1]))
}

func TestSignatureResultCacheNilVerifiesWithoutCaching(t *testing.T) {
	t.Parallel()
	var c *SignatureResultCache
	tx := signedConwayTestTransaction(t, 3, 1, false)
	first, second := c.Verify(tx), c.Verify(tx)
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.NotSame(t, first, second)
}

// A mempool far larger than the minimum generation must keep every pending
// transaction's outcome, or each revalidation verifies it again.
func TestSignatureResultCacheHoldsAMempoolsTransactions(t *testing.T) {
	t.Parallel()
	const pending = 20_000
	c := NewSignatureResultCache(26_214_400)
	txs := make([]lcommon.Transaction, pending)
	first := make([]*lcommon.PreverifiedSignatures, pending)
	for i := range txs {
		// Unsigned transactions verify trivially, which keeps this fast.
		tx := &conway.ConwayTransaction{}
		tx.Body.TxFee = uint64(i) + 1000 // #nosec G115 -- small test index
		bodyCbor, err := cbor.Encode(&tx.Body)
		require.NoError(t, err)
		tx.Body.SetCbor(bodyCbor)
		txs[i] = tx
		first[i] = c.Verify(tx)
	}
	reverified := 0
	for i, tx := range txs {
		if c.Verify(tx) != first[i] {
			reverified++
		}
	}
	require.Zero(t, reverified, "pending transactions verified a second time")
}

// On a post-quantum network the cache must record outcomes under the
// post-quantum witness rules, or validation ignores every cached outcome and
// verifies each witness again.
func TestSignatureResultCacheVerifiesUnderTheNetworksWitnessRules(t *testing.T) {
	t.Parallel()
	tx := signedConwayTestTransaction(t, 6, 1, false)
	require.True(t, NewSignatureResultCacheFor(0, true).Verify(tx).PostQuantum())
	require.False(t, NewSignatureResultCacheFor(0, false).Verify(tx).PostQuantum())
	require.False(t, NewSignatureResultCache(0).Verify(tx).PostQuantum())
}
