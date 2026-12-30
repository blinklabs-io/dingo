//go:build linux

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
package main

import (
	"crypto/ed25519"
	"errors"
	"testing"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

const testMnemonic = "abandon abandon abandon abandon abandon abandon " +
	"abandon abandon abandon abandon abandon abandon abandon abandon " +
	"abandon abandon abandon abandon abandon abandon abandon abandon " +
	"abandon art"

var testFee = feeParams{a: 44, b: 155381}

func testInput() utxo {
	return utxo{txID: [32]byte{1, 2, 3}, index: 4, value: 5_000_000_000}
}

func testAddr() []byte {
	return append([]byte{0x60}, make([]byte, 28)...)
}

func testSigners(t *testing.T) (pq signer, ed signer, edKey *bursa.LoadedKey) {
	t.Helper()
	root, err := bursa.GetRootKeyFromMnemonic(testMnemonic, "")
	require.NoError(t, err)
	pqKey, err := bursa.NewPQKey(root, bursa.PQRolePayment, 0, 0)
	require.NoError(t, err)
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 7
	edKey = &bursa.LoadedKey{SKey: ed25519.NewKeyFromSeed(seed)}
	return pqSigner{pqKey}, edSigner{edKey}, edKey
}

func decode(t *testing.T, tx *builtTx) lcommon.Transaction {
	t.Helper()
	dec, err := ledger.NewTransactionFromCbor(ledger.TxTypeDijkstra, tx.cbor)
	require.NoError(t, err)
	return dec
}

func TestBuildSpendFeeAndValue(t *testing.T) {
	t.Parallel()
	pq, ed, _ := testSigners(t)
	for name, s := range map[string]signer{"pq": pq, "ed25519": ed} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, err := buildSpend(s, testFee, testInput(), testAddr(), 3, 0)
			require.NoError(t, err)
			dec := decode(t, tx)
			size, err := lcommon.TxSizeForFee(dec)
			require.NoError(t, err)
			need := testFee.a*uint64(size) + testFee.b //nolint:gosec
			require.GreaterOrEqual(t, tx.fee, need, "fee below the minimum")
			require.Less(t, tx.fee-need, 20*testFee.a, "fee overpays by more than a few bytes")
			require.Equal(t, tx.fee, dec.Fee().Uint64())

			var out uint64
			require.Len(t, tx.outputs, 3)
			for i, o := range tx.outputs {
				out += o.value
				require.Equal(t, tx.id, o.txID)
				require.EqualValues(t, i, o.index)
			}
			require.Equal(t, testInput().value, out+tx.fee, "value is not conserved")
			require.Len(t, dec.Outputs(), 3)
			require.Equal(t, dec.Hash().Bytes(), tx.id[:])
		})
	}
}

func TestBuildSpendPQWitness(t *testing.T) {
	t.Parallel()
	pq, _, _ := testSigners(t)
	tx, err := buildSpend(pq, testFee, testInput(), testAddr(), 1, 0)
	require.NoError(t, err)
	dec := decode(t, tx)
	// The ledger's own check for a post-quantum network.
	require.NoError(t, lcommon.ValidatePQWitnesses(dec))
	require.Greater(t, tx.witnessBytes, 1000, "a post-quantum witness carries a kilobyte signature")
}

func TestBuildSpendEd25519Witness(t *testing.T) {
	t.Parallel()
	_, ed, key := testSigners(t)
	tx, err := buildSpend(ed, testFee, testInput(), testAddr(), 1, 0)
	require.NoError(t, err)
	dec := decode(t, tx)
	wits := dec.Witnesses().Vkey()
	require.Len(t, wits, 1)
	pub := key.SKey[32:]
	require.Equal(t, []byte(pub), wits[0].Vkey)
	require.True(t, ed25519.Verify(pub, tx.id[:], wits[0].Signature))
	require.Equal(t, ed25519.PublicKeySize+ed25519.SignatureSize, tx.witnessBytes)
}

func TestBuildSpendPayload(t *testing.T) {
	t.Parallel()
	_, ed, _ := testSigners(t)
	plain, err := buildSpend(ed, testFee, testInput(), testAddr(), 1, 0)
	require.NoError(t, err)
	padded, err := buildSpend(ed, testFee, testInput(), testAddr(), 1, 1000)
	require.NoError(t, err)
	require.Greater(t, len(padded.cbor), len(plain.cbor)+1000)
	require.Greater(t, padded.fee, plain.fee, "a larger transaction pays a larger fee")
	dec := decode(t, padded)
	require.NotNil(t, dec.AuxDataHash())
	require.NotNil(t, dec.Metadata())
}

func TestBuildSpendRejectsDust(t *testing.T) {
	t.Parallel()
	_, ed, _ := testSigners(t)
	in := testInput()
	in.value = 1000
	_, err := buildSpend(ed, testFee, in, testAddr(), 1, 0)
	require.Error(t, err)
}

func TestClassifyRejections(t *testing.T) {
	t.Parallel()
	for msg, want := range map[string]string{
		"ShelleyTxValidationError ShelleyBasedEraDijkstra (ApplyTxError ([UnknownApplyTxFailureError (Era 7, FailureType 3)]))": "inputs",
		"BadInputsUTxO":                 "inputs",
		"FeeTooSmallUTxO":               "fee",
		"InvalidWitnessesUTXOW":         "witness",
		"GenericError (something else)": "other",
		"the mempool is full":           "full",
		"GenericError (local transaction submission unavailable)": "other",
	} {
		require.Equal(t, want, classify(errors.New(msg)), msg)
	}
}

func TestBuildSpendFoldsExtraInputs(t *testing.T) {
	t.Parallel()
	_, ed, _ := testSigners(t)
	dust := utxo{txID: [32]byte{9}, index: 1, value: 812_166}
	tx, err := buildSpend(ed, testFee, testInput(), testAddr(), 1, 0, dust)
	require.NoError(t, err)
	dec := decode(t, tx)
	require.Len(t, dec.Inputs(), 2, "the extra output is spent alongside the lane output")
	require.Len(t, tx.outputs, 1)
	require.Equal(t, testInput().value+dust.value, tx.outputs[0].value+tx.fee,
		"value is not conserved")
}

func TestOutputTooSmallRejections(t *testing.T) {
	t.Parallel()
	for msg, want := range map[string]bool{
		"validate transaction: TX ab failed validation: dijkstra utxo validation rule 40: output too small: (BabbageTransactionOutput address=addr amount=812166)": true,
		"ApplyTxError ([BabbageOutputTooSmallUTxO [...]])": true,
		"FeeTooSmallUTxO":     false,
		"BadInputsUTxO":       false,
		"the mempool is full": false,
	} {
		require.Equal(t, want, outputTooSmall(errors.New(msg)), msg)
	}
}

func TestBelowMinimumUsesTheLedgerMinimum(t *testing.T) {
	t.Parallel()
	// A post-quantum witness makes the fee large enough that this output's
	// change falls under the minimum, as on a post-quantum network.
	pq, _, _ := testSigners(t)
	pp := &conway.ConwayProtocolParameters{AdaPerUtxoByte: 4310}
	small := utxo{txID: [32]byte{5}, value: 1_136_683}
	tx, err := buildSpend(pq, testFee, small, testAddr(), 1, 0)
	require.NoError(t, err)
	below, err := belowMinimum(tx, pp)
	require.NoError(t, err)
	require.True(t, below, "%d lovelace of change is under the minimum", tx.outputs[0].value)

	tx, err = buildSpend(pq, testFee, testInput(), testAddr(), 1, 0)
	require.NoError(t, err)
	below, err = belowMinimum(tx, pp)
	require.NoError(t, err)
	require.False(t, below)

	below, err = belowMinimum(tx, nil)
	require.NoError(t, err)
	require.False(t, below, "without protocol parameters nothing is held back")
}
