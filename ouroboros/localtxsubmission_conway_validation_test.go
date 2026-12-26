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

package ouroboros

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	conwayRejectionTestSlot     = 5_000
	conwayRejectionTestUtxoByte = 4_310
)

// conwayRejectionTestKey is the payment key every test input is locked by.
var conwayRejectionTestKey = ed25519.NewKeyFromSeed(
	bytes.Repeat([]byte{0x42}, ed25519.SeedSize),
)

func conwayRejectionTestKeyHash() lcommon.Blake2b224 {
	return lcommon.Blake2b224Hash(
		conwayRejectionTestKey.Public().(ed25519.PublicKey),
	)
}

// conwayRejectionTestAddr is an enterprise address for the test key on the
// given network: 0 for a test network, 1 for mainnet.
func conwayRejectionTestAddr(network byte) []byte {
	keyHash := conwayRejectionTestKeyHash()
	return append([]byte{0x60 | network}, keyHash[:]...)
}

func conwayRejectionTestOutput(
	t *testing.T,
	network byte,
	coin uint64,
) []byte {
	t.Helper()
	raw, err := cbor.Encode([]any{conwayRejectionTestAddr(network), coin})
	require.NoError(t, err)
	return raw
}

func conwayRejectionTestPParams() *conway.ConwayProtocolParameters {
	return &conway.ConwayProtocolParameters{
		MinFeeA:              44,
		MinFeeB:              155_381,
		MaxTxSize:            16_384,
		MaxValueSize:         5_000,
		AdaPerUtxoByte:       conwayRejectionTestUtxoByte,
		CollateralPercentage: 150,
		MaxCollateralInputs:  3,
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 14_000_000,
			Steps:  10_000_000_000,
		},
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 10,
		},
		MinFeeRefScriptCostPerByte: &cbor.Rat{},
	}
}

type conwayRejectionTestUtxo struct {
	input shelley.ShelleyTransactionInput
	coin  uint64
}

func conwayRejectionTestInput(idByte byte) shelley.ShelleyTransactionInput {
	return shelley.ShelleyTransactionInput{
		TxId:        lcommon.NewBlake2b256(bytes.Repeat([]byte{idByte}, 32)),
		OutputIndex: 0,
	}
}

func conwayRejectionTestLedger(
	t *testing.T,
	utxos ...conwayRejectionTestUtxo,
) lcommon.LedgerState {
	t.Helper()
	ledgerUtxos := make([]lcommon.Utxo, 0, len(utxos))
	for _, utxo := range utxos {
		out, err := shelley.NewShelleyTransactionOutputFromCbor(
			conwayRejectionTestOutput(t, 0, utxo.coin),
		)
		require.NoError(t, err)
		ledgerUtxos = append(
			ledgerUtxos,
			lcommon.Utxo{Id: utxo.input, Output: out},
		)
	}
	return mockledger.NewLedgerStateBuilder().
		WithNetworkId(0).
		WithUtxos(ledgerUtxos).
		Build()
}

// conwayRejectionTestTx encodes the body, signs its hash with the test key
// and decodes the result as a Conway transaction. auxData is the encoded
// auxiliary data, or nil for none.
func conwayRejectionTestTx(
	t *testing.T,
	body map[uint]any,
	auxData []byte,
) lcommon.Transaction {
	t.Helper()
	bodyRaw, err := cbor.Encode(body)
	require.NoError(t, err)
	bodyHash := lcommon.Blake2b256Hash(bodyRaw)
	witnesses := map[uint]any{
		0: []any{[]any{
			[]byte(conwayRejectionTestKey.Public().(ed25519.PublicKey)),
			ed25519.Sign(conwayRejectionTestKey, bodyHash[:]),
		}},
	}
	var aux any
	if auxData != nil {
		aux = cbor.RawMessage(auxData)
	}
	raw, err := cbor.Encode(
		[]any{cbor.RawMessage(bodyRaw), witnesses, true, aux},
	)
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	return tx
}

// conwayRejectionTestMinFee is the ledger's minimum fee for a transaction
// without scripts: minFeeA per byte plus minFeeB. The ledger sizes an Alonzo
// or later transaction without its one-byte is-valid flag
// (toCBORForSizeComputation), and the array header stays one byte.
func conwayRejectionTestMinFee(tx lcommon.Transaction) uint64 {
	pp := conwayRejectionTestPParams()
	size := uint64(len(tx.Cbor()) - 1)
	return uint64(pp.MinFeeA)*size + uint64(pp.MinFeeB)
}

func conwayRejectionTestWire(
	t *testing.T,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) []byte {
	t.Helper()
	err := eras.ValidateTxConway(
		tx,
		conwayRejectionTestSlot,
		ls,
		conwayRejectionTestPParams(),
	)
	require.Error(t, err)
	reason := localTxSubmissionRejectReason(gledger.EraIdConway, err)
	cborReason, ok := reason.(cborRejectReason)
	require.True(t, ok, "rejection %v is not CBOR-encodable", reason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	return wire
}

// TestLocalTxSubmissionConwayRejectionWire validates real transactions and
// pins the complete rejection reply against the failures cardano-node reports
// for them: the UTXOW metadata failures, a single BadInputsUTxO for an
// unknown input, and the UTXO failures in babbageUtxoValidation's order.
func TestLocalTxSubmissionConwayRejectionWire(t *testing.T) {
	t.Parallel()

	auxData, err := cbor.Encode(map[uint]any{674: "dingo"})
	require.NoError(t, err)
	auxHash := lcommon.Blake2b256Hash(auxData)
	otherHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x77}, 32))
	good := conwayRejectionTestInput(0x01)
	unknown := conwayRejectionTestInput(0x02)
	const (
		funded = 10_000_000
		fee    = 500_000
	)
	paidBody := func(extra map[uint]any) map[uint]any {
		body := map[uint]any{
			0: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{good},
				true,
			),
			1: []any{cbor.RawMessage(
				conwayRejectionTestOutput(t, 0, funded-fee),
			)},
			2: uint64(fee),
		}
		maps.Copy(body, extra)
		return body
	}
	fundedLedger := conwayRejectionTestLedger(
		t,
		conwayRejectionTestUtxo{input: good, coin: funded},
	)

	// A fee of 100 with one 300000-lovelace output, funded exactly.
	tinyOutMainnet := conwayRejectionTestOutput(t, 1, 300_000)
	tinyOutTestnet := conwayRejectionTestOutput(t, 0, 300_000)
	tinyLedger := conwayRejectionTestLedger(
		t,
		conwayRejectionTestUtxo{input: good, coin: 300_100},
	)
	tinyBody := func(out []byte, extra map[uint]any) map[uint]any {
		body := map[uint]any{
			0: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{good},
				true,
			),
			1: []any{cbor.RawMessage(out)},
			2: uint64(100),
		}
		maps.Copy(body, extra)
		return body
	}
	// babbageMinUTxOValue: (160 + serialized output size) * coinsPerUTxOByte.
	tinyMin := uint64(160+len(tinyOutMainnet)) * conwayRejectionTestUtxoByte
	tinyMainnetTx := conwayRejectionTestTx(
		t, tinyBody(tinyOutMainnet, nil), nil,
	)
	expiredTx := conwayRejectionTestTx(
		t,
		tinyBody(tinyOutTestnet, map[uint]any{3: uint64(1_000)}),
		nil,
	)

	metadataHashTx := conwayRejectionTestTx(
		t,
		tinyBody(tinyOutTestnet, map[uint]any{7: auxHash.Bytes()}),
		nil,
	)

	tests := map[string]struct {
		tx       lcommon.Transaction
		ls       lcommon.LedgerState
		expected []any
	}{
		"body auxiliary data hash without auxiliary data": {
			tx: conwayRejectionTestTx(
				t, paidBody(map[uint]any{7: auxHash.Bytes()}), nil,
			),
			ls:       fundedLedger,
			expected: []any{ledgerTestUtxow(6, auxHash.Bytes())},
		},
		"body auxiliary data hash does not match": {
			tx: conwayRejectionTestTx(
				t, paidBody(map[uint]any{7: otherHash.Bytes()}), auxData,
			),
			ls: fundedLedger,
			// Mismatch with ToGroup: supplied (the body's), then expected.
			expected: []any{
				ledgerTestUtxow(7, otherHash.Bytes(), auxHash.Bytes()),
			},
		},
		"auxiliary data without body hash": {
			tx:       conwayRejectionTestTx(t, paidBody(nil), auxData),
			ls:       fundedLedger,
			expected: []any{ledgerTestUtxow(5, auxHash.Bytes())},
		},
		"one known and one unknown input": {
			tx: conwayRejectionTestTx(t, paidBody(map[uint]any{
				0: cbor.NewSetType(
					[]shelley.ShelleyTransactionInput{good, unknown},
					true,
				),
			}), nil),
			ls: fundedLedger,
			expected: []any{ledgerTestUtxo(1, ledgerTestSet(
				[]any{unknown.TxId.Bytes(), unknown.OutputIndex},
			))},
		},
		"fee too small, output too small, wrong network": {
			tx: tinyMainnetTx,
			ls: tinyLedger,
			expected: []any{
				ledgerTestUtxo(5, conwayRejectionTestMinFee(tinyMainnetTx), 100),
				ledgerTestUtxo(21, []any{
					[]any{cbor.RawMessage(tinyOutMainnet), tinyMin},
				}),
				ledgerTestUtxo(7, 0, ledgerTestSet(
					conwayRejectionTestAddr(1),
				)),
			},
		},
		// UTXOW reports its own failures after the UTXO subtree's.
		"fee too small, output too small, metadata hash without metadata": {
			tx: metadataHashTx,
			ls: tinyLedger,
			expected: []any{
				ledgerTestUtxo(5, conwayRejectionTestMinFee(metadataHashTx), 100),
				ledgerTestUtxo(21, []any{
					[]any{cbor.RawMessage(tinyOutTestnet), tinyMin},
				}),
				ledgerTestUtxow(6, auxHash.Bytes()),
			},
		},
		"expired, fee too small, output too small": {
			tx: expiredTx,
			ls: tinyLedger,
			expected: []any{
				ledgerTestUtxo(
					2,
					[]any{[]any{}, []any{uint64(1_000)}},
					uint64(conwayRejectionTestSlot),
				),
				ledgerTestUtxo(5, conwayRejectionTestMinFee(expiredTx), 100),
				ledgerTestUtxo(21, []any{
					[]any{cbor.RawMessage(tinyOutTestnet), tinyMin},
				}),
			},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wire := conwayRejectionTestWire(t, test.tx, test.ls)
			expected := ledgerTestExpectedWire(t, test.expected...)
			if !assert.Equal(t, expected, wire) {
				var decoded any
				_, decodeErr := cbor.Decode(wire, &decoded)
				t.Logf("reply: %v (%v)", decoded, decodeErr)
			}
		})
	}
}

// TestLocalTxSubmissionConwayMissingRedeemerWire validates a Plutus V3 mint
// with no redeemer. cardano-node reports the UTXOS CollectErrors NoRedeemer
// before the UTXOW MissingRedeemers: UTXOW lists its own failures in reverse,
// after those of the UTXO subtree.
func TestLocalTxSubmissionConwayMissingRedeemerWire(t *testing.T) {
	t.Parallel()
	good := conwayRejectionTestInput(0x01)
	ls := conwayRejectionTestLedger(
		t,
		conwayRejectionTestUtxo{input: good, coin: 10_000_000},
	)
	script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	policy := script.Hash()
	inputs := cbor.NewSetType([]shelley.ShelleyTransactionInput{good}, true)
	bodyRaw, err := cbor.Encode(map[uint]any{
		0: inputs,
		1: []any{cbor.RawMessage(conwayRejectionTestOutput(t, 0, 9_500_000))},
		2: uint64(500_000),
		9: map[cbor.ByteString]map[cbor.ByteString]int64{
			cbor.NewByteString(policy[:]): {cbor.NewByteString([]byte("tok")): 1},
		},
		13: inputs,
	})
	require.NoError(t, err)
	bodyHash := lcommon.Blake2b256Hash(bodyRaw)
	raw, err := cbor.Encode([]any{
		cbor.RawMessage(bodyRaw),
		map[uint]any{
			0: []any{[]any{
				[]byte(conwayRejectionTestKey.Public().(ed25519.PublicKey)),
				ed25519.Sign(conwayRejectionTestKey, bodyHash[:]),
			}},
			7: []any{[]byte(script)},
		},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)

	var reply []any
	_, err = cbor.Decode(conwayRejectionTestWire(t, tx, ls), &reply)
	require.NoError(t, err)
	require.Len(t, reply, 1)
	eraFailures, ok := reply[0].([]any)
	require.True(t, ok)
	require.Len(t, eraFailures, 2)
	failures, ok := eraFailures[1].([]any)
	require.True(t, ok)
	purpose := []any{uint64(1), policy.Bytes()}
	noRedeemer := ledgerTestUtxo(0, []any{
		uint64(1), []any{[]any{uint64(0), purpose}},
	})
	missingRedeemers := ledgerTestUtxow(
		uint64(10), []any{[]any{purpose, policy.Bytes()}},
	)
	normalize := func(v any) string {
		encoded, err := cbor.Encode(v)
		require.NoError(t, err)
		return hex.EncodeToString(encoded)
	}
	collectIdx, missingIdx := -1, -1
	for idx, failure := range failures {
		switch normalize(failure) {
		case normalize(noRedeemer):
			require.Equal(t, -1, collectIdx, "CollectErrors twice: %v", failures)
			collectIdx = idx
		case normalize(missingRedeemers):
			require.Equal(t, -1, missingIdx, "MissingRedeemers twice: %v", failures)
			missingIdx = idx
		}
	}
	require.NotEqual(t, -1, collectIdx, "no CollectErrors NoRedeemer: %v", failures)
	require.NotEqual(t, -1, missingIdx, "no MissingRedeemers: %v", failures)
	assert.Less(t, collectIdx, missingIdx, "failures: %v", failures)
}

// TestLocalTxSubmissionConwayMissingRedeemersWire validates two Plutus V3
// mints with no redeemer. cardano-node lists both purposes in one UTXOW
// MissingRedeemers, in scripts-needed order, and both in one UTXOS
// CollectErrors, last first.
func TestLocalTxSubmissionConwayMissingRedeemersWire(t *testing.T) {
	t.Parallel()
	good := conwayRejectionTestInput(0x01)
	ls := conwayRejectionTestLedger(
		t,
		conwayRejectionTestUtxo{input: good, coin: 10_000_000},
	)
	scripts := []lcommon.PlutusV3Script{
		lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00}),
		lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x01}),
	}
	policies := []lcommon.ScriptHash{scripts[0].Hash(), scripts[1].Hash()}
	if bytes.Compare(policies[0][:], policies[1][:]) > 0 {
		policies[0], policies[1] = policies[1], policies[0]
	}
	mint := map[cbor.ByteString]map[cbor.ByteString]int64{}
	for _, policy := range policies {
		mint[cbor.NewByteString(policy[:])] = map[cbor.ByteString]int64{
			cbor.NewByteString([]byte("tok")): 1,
		}
	}
	inputs := cbor.NewSetType([]shelley.ShelleyTransactionInput{good}, true)
	bodyRaw, err := cbor.Encode(map[uint]any{
		0:  inputs,
		1:  []any{cbor.RawMessage(conwayRejectionTestOutput(t, 0, 9_500_000))},
		2:  uint64(500_000),
		9:  mint,
		13: inputs,
	})
	require.NoError(t, err)
	bodyHash := lcommon.Blake2b256Hash(bodyRaw)
	raw, err := cbor.Encode([]any{
		cbor.RawMessage(bodyRaw),
		map[uint]any{
			0: []any{[]any{
				[]byte(conwayRejectionTestKey.Public().(ed25519.PublicKey)),
				ed25519.Sign(conwayRejectionTestKey, bodyHash[:]),
			}},
			7: []any{[]byte(scripts[0]), []byte(scripts[1])},
		},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)

	var reply []any
	_, err = cbor.Decode(conwayRejectionTestWire(t, tx, ls), &reply)
	require.NoError(t, err)
	require.Len(t, reply, 1)
	eraFailures, ok := reply[0].([]any)
	require.True(t, ok)
	require.Len(t, eraFailures, 2)
	failures, ok := eraFailures[1].([]any)
	require.True(t, ok)
	purpose := func(policy lcommon.ScriptHash) []any {
		return []any{uint64(1), policy.Bytes()}
	}
	collectErrors := ledgerTestUtxo(0, []any{uint64(1), []any{
		[]any{uint64(0), purpose(policies[1])},
		[]any{uint64(0), purpose(policies[0])},
	}})
	missingRedeemers := ledgerTestUtxow(uint64(10), []any{
		[]any{purpose(policies[0]), policies[0].Bytes()},
		[]any{purpose(policies[1]), policies[1].Bytes()},
	})
	normalize := func(v any) string {
		encoded, err := cbor.Encode(v)
		require.NoError(t, err)
		return hex.EncodeToString(encoded)
	}
	// isMissingRedeemers matches UTXOW (1) MissingRedeemers (10).
	isMissingRedeemers := func(failure any) bool {
		outer, ok := failure.([]any)
		if !ok || len(outer) != 2 || outer[0] != uint64(1) {
			return false
		}
		inner, ok := outer[1].([]any)
		return ok && len(inner) == 2 && inner[0] == uint64(10)
	}
	var collect, missing []int
	for idx, failure := range failures {
		if isMissingRedeemers(failure) {
			missing = append(missing, idx)
		}
		if normalize(failure) == normalize(collectErrors) {
			collect = append(collect, idx)
		}
	}
	require.Len(t, collect, 1, "CollectErrors with both purposes: %v", failures)
	require.Len(t, missing, 1, "one MissingRedeemers with both purposes: %v", failures)
	assert.Equal(t, normalize(missingRedeemers), normalize(failures[missing[0]]))
	assert.Less(t, collect[0], missing[0], "failures: %v", failures)
}

// TestLocalTxSubmissionConwayAllInputsSpentWire pins the reply cardano-node
// gives a transaction none of whose spending inputs is in the UTxO: the
// MEMPOOL rule's single ConwayMempoolFailure, with no LEDGER failure beside
// it, whatever else is wrong with the transaction. Block validation keeps
// the LEDGER failures for the same transaction.
func TestLocalTxSubmissionConwayAllInputsSpentWire(t *testing.T) {
	t.Parallel()

	spent := conwayRejectionTestInput(0x11)
	other := conwayRejectionTestInput(0x22)
	const fee = 500_000
	body := func(out []byte, fee uint64, extra map[uint]any) map[uint]any {
		b := map[uint]any{
			0: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{spent},
				true,
			),
			1: []any{cbor.RawMessage(out)},
			2: fee,
		}
		maps.Copy(b, extra)
		return b
	}
	// The UTxO holds an unrelated output only, so the transaction's input
	// is unknown or already spent.
	ls := conwayRejectionTestLedger(
		t,
		conwayRejectionTestUtxo{input: other, coin: 10_000_000},
	)
	goodOut := conwayRejectionTestOutput(t, 0, 2_100_000)
	tests := map[string]lcommon.Transaction{
		"only input unknown": conwayRejectionTestTx(
			t, body(goodOut, fee, nil), nil,
		),
		"only input spent, fee too small": conwayRejectionTestTx(
			t, body(goodOut, 100, nil), nil,
		),
		"only input spent, output too small": conwayRejectionTestTx(
			t, body(conwayRejectionTestOutput(t, 0, 300_000), fee, nil), nil,
		),
		"only input spent, treasury value mismatch": conwayRejectionTestTx(
			t, body(goodOut, fee, map[uint]any{21: uint64(1)}), nil,
		),
	}
	expected, err := cbor.Encode([]any{[]any{
		6,
		[]any{[]any{7, eras.AllInputsSpentMessage}},
	}})
	require.NoError(t, err)
	require.Equal(
		t,
		"8182068182077844416c6c20696e707574732061726520737065"+
			"6e742e205472616e73616374696f6e206861732070726f6261"+
			"626c7920616c7265616479206265656e20696e636c75646564",
		hex.EncodeToString(expected),
	)
	for name, tx := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := eras.ValidateMempoolTx(
				eras.ConwayEraDesc,
				tx,
				conwayRejectionTestSlot,
				ls,
				conwayRejectionTestPParams(),
			)
			require.Error(t, err)
			wire := conwayRejectionTestReply(t, gledger.EraIdConway, err)
			if !assert.Equal(t, expected, wire) {
				var decoded any
				_, decodeErr := cbor.Decode(wire, &decoded)
				t.Logf("reply: %v (%v)", decoded, decodeErr)
			}

			blockErr := eras.ValidateTxConway(
				tx,
				conwayRejectionTestSlot,
				ls,
				conwayRejectionTestPParams(),
			)
			require.Error(t, blockErr)
			_, isMempool := errors.AsType[*eras.AllInputsSpentError](blockErr)
			require.False(t, isMempool)
			var badInputs shelley.BadInputsUtxoError
			require.ErrorAs(t, blockErr, &badInputs)
		})
	}
}

// TestLocalTxSubmissionDijkstraAllInputsSpentWire pins Dijkstra's MEMPOOL
// failure for the same condition: AllInputsAreSpent, constructor 3 of
// DijkstraMempoolPredFailure, with no fields.
func TestLocalTxSubmissionDijkstraAllInputsSpentWire(t *testing.T) {
	t.Parallel()

	var called bool
	era := eras.DijkstraEraDesc
	era.ValidateTxFunc = func(
		lcommon.Transaction,
		uint64,
		lcommon.LedgerState,
		lcommon.ProtocolParameters,
	) error {
		called = true
		return nil
	}
	tx := conwayRejectionTestTx(t, map[uint]any{
		0: cbor.NewSetType(
			[]shelley.ShelleyTransactionInput{conwayRejectionTestInput(0x11)},
			true,
		),
		1: []any{cbor.RawMessage(conwayRejectionTestOutput(t, 0, 2_000_000))},
		2: uint64(500_000),
	}, nil)
	err := eras.ValidateMempoolTx(
		era,
		tx,
		conwayRejectionTestSlot,
		conwayRejectionTestLedger(t),
		nil,
	)
	require.Error(t, err)
	require.False(t, called, "LEDGER rules ran after the MEMPOOL failure")
	wire := conwayRejectionTestReply(t, gledger.EraIdDijkstra, err)
	require.Equal(t, "818207818103", hex.EncodeToString(wire))
}

func conwayRejectionTestReply(t *testing.T, era uint16, err error) []byte {
	t.Helper()
	// The ledger wraps a validation failure before it reaches the protocol.
	err = fmt.Errorf("TX failed validation: %w", err)
	reason := localTxSubmissionRejectReason(era, err)
	cborReason, ok := reason.(cborRejectReason)
	require.True(t, ok, "rejection %v is not CBOR-encodable", reason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	return wire
}

// TestLocalTxSubmissionConwayUnelectedCommitteeVotesWire pins the refusal of
// unelected committee votes as ConwayMempoolFailure, constructor 7, beside a
// LEDGER failure.
func TestLocalTxSubmissionConwayUnelectedCommitteeVotesWire(t *testing.T) {
	t.Parallel()

	refusal := &eras.UnelectedCommitteeVotesError{
		Voters: []lcommon.Credential{{
			CredType: lcommon.CredentialTypeScriptHash,
		}},
	}
	for name, tc := range map[string]struct {
		err      error
		failures []any
	}{
		"alone": {
			err:      refusal,
			failures: []any{[]any{7, refusal.Error()}},
		},
		"after a LEDGER failure": {
			err: errors.Join(alonzo.NoCollateralInputsError{}, refusal),
			failures: []any{
				[]any{1, []any{0, []any{gledger.ConwayUtxoNoCollateralInputs}}},
				[]any{7, refusal.Error()},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			expected, err := cbor.Encode([]any{[]any{6, tc.failures}})
			require.NoError(t, err)
			wire := conwayRejectionTestReply(t, gledger.EraIdConway, tc.err)
			require.Equal(
				t, hex.EncodeToString(expected), hex.EncodeToString(wire),
			)
		})
	}
}
