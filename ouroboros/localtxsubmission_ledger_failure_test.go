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
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The expected encodings below spell constructor tags as literals taken from
// the EncCBOR instances in cardano-ledger
// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/{Ledger,Utxow,Utxo}.hs:
// ConwayLedgerPredFailure wraps ConwayUtxowFailure at 1, ConwayUtxowPredFailure
// wraps UtxoFailure at 0, and sets are encoded with tag 258 at Conway's
// protocol version. A Mismatch encoded with ToGroup is supplied then expected;
// with swapMismatch it is expected then supplied.

func ledgerTestUtxo(failure ...any) any {
	return []any{1, []any{0, failure}}
}

func ledgerTestUtxow(failure ...any) any {
	return []any{1, failure}
}

func ledgerTestSet(items ...any) any {
	return cbor.Tag{Number: 258, Content: items}
}

func ledgerTestTxIn(idByte byte, index uint32) shelley.ShelleyTransactionInput {
	return shelley.ShelleyTransactionInput{
		TxId:        lcommon.NewBlake2b256(bytes.Repeat([]byte{idByte}, 32)),
		OutputIndex: index,
	}
}

func ledgerTestTxInWire(idByte byte, index uint32) any {
	return []any{bytes.Repeat([]byte{idByte}, 32), index}
}

func ledgerTestAddress(t *testing.T, header byte) (lcommon.Address, []byte) {
	t.Helper()
	raw := append([]byte{header}, bytes.Repeat([]byte{0x5a}, 28)...)
	addr, err := lcommon.NewAddressFromBytes(raw)
	require.NoError(t, err)
	return addr, raw
}

func ledgerTestOutput(t *testing.T) (lcommon.TransactionOutput, []byte) {
	t.Helper()
	_, addr := ledgerTestAddress(t, 0x60)
	raw, err := cbor.Encode([]any{addr, uint64(900_000)})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	return out, raw
}

func ledgerTestRejectionWire(t *testing.T, cause error) []byte {
	t.Helper()
	reason := newLocalTxSubmissionRejectReason(gledger.EraIdConway, cause)
	var cborReason cborRejectReason
	require.ErrorAs(t, reason, &cborReason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	return wire
}

func ledgerTestExpectedWire(t *testing.T, failures ...any) []byte {
	t.Helper()
	expected, err := cbor.Encode([]any{[]any{6, failures}})
	require.NoError(t, err)
	return expected
}

func TestLocalTxSubmissionRejectReason_ConwayLedgerFailureWire(t *testing.T) {
	t.Parallel()

	out, outRaw := ledgerTestOutput(t)
	wrongAddr, wrongAddrRaw := ledgerTestAddress(t, 0x60)
	rewardAddr, rewardAddrRaw := ledgerTestAddress(t, 0xe0)
	scriptLow := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x01}, 28))
	scriptHigh := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x02}, 28))
	keyLow := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0a}, 28))
	keyHigh := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0b}, 28))
	policy := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x33}, 28))
	assets := lcommon.NewMultiAsset(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
			policy: {cbor.NewByteString([]byte("tok")): big.NewInt(5)},
		},
	)
	// {policy: {"tok": 5}} with byte-string keys.
	assetsWire := cbor.RawMessage(append(append(
		[]byte{0xa1, 0x58, 0x1c},
		bytes.Repeat([]byte{0x33}, 28)...,
	), 0xa1, 0x43, 't', 'o', 'k', 0x05))
	before := uint64(500)
	hereafter := uint64(700)
	ruleFailure := errors.New("rule failure")

	tests := map[string]struct {
		cause    error
		expected any
	}{
		"bad inputs": {
			cause: shelley.BadInputsUtxoError{
				Inputs: []lcommon.TransactionInput{
					ledgerTestTxIn(0x22, 1),
					ledgerTestTxIn(0x11, 0),
				},
			},
			expected: ledgerTestUtxo(1, ledgerTestSet(
				ledgerTestTxInWire(0x11, 0),
				ledgerTestTxInWire(0x22, 1),
			)),
		},
		"outside validity interval lower bound": {
			cause: &eras.OutsideValidityIntervalError{
				InvalidBefore: &before,
				Slot:          400,
				Err: allegra.OutsideValidityIntervalUtxoError{
					ValidityIntervalStart: before,
					Slot:                  400,
				},
			},
			expected: ledgerTestUtxo(2, []any{[]any{before}, []any{}}, 400),
		},
		"outside validity interval both bounds": {
			cause: &eras.OutsideValidityIntervalError{
				InvalidBefore:    &before,
				InvalidHereafter: &hereafter,
				Slot:             800,
				Err: allegra.OutsideValidityIntervalUpperBoundUtxoError{
					End:  hereafter,
					Slot: 800,
				},
			},
			expected: ledgerTestUtxo(
				2,
				[]any{[]any{before}, []any{hereafter}},
				800,
			),
		},
		"outside validity interval upper bound": {
			cause: &eras.OutsideValidityIntervalError{
				InvalidHereafter: &hereafter,
				Slot:             800,
				Err: allegra.OutsideValidityIntervalUpperBoundUtxoError{
					End:  hereafter,
					Slot: 800,
				},
			},
			expected: ledgerTestUtxo(2, []any{[]any{}, []any{hereafter}}, 800),
		},
		"max tx size": {
			cause: shelley.MaxTxSizeUtxoError{
				TxSize:    20_000,
				MaxTxSize: 16_384,
			},
			expected: ledgerTestUtxo(3, 20_000, 16_384),
		},
		"value not conserved lovelace": {
			cause: &eras.ValueNotConservedError{
				Consumed: eras.TxValue{Coin: big.NewInt(10_000_000)},
				Produced: eras.TxValue{Coin: big.NewInt(12_000_000)},
				Err:      ruleFailure,
			},
			expected: ledgerTestUtxo(6, 10_000_000, 12_000_000),
		},
		"value not conserved multi-asset": {
			cause: &eras.ValueNotConservedError{
				Consumed: eras.TxValue{Coin: big.NewInt(10), Assets: &assets},
				Produced: eras.TxValue{Coin: big.NewInt(12)},
				Err:      ruleFailure,
			},
			expected: ledgerTestUtxo(6, []any{10, assetsWire}, 12),
		},
		"wrong network": {
			cause: shelley.WrongNetworkError{
				NetId: 1,
				Addrs: []lcommon.Address{wrongAddr},
			},
			expected: ledgerTestUtxo(7, 1, ledgerTestSet(wrongAddrRaw)),
		},
		"wrong network withdrawal": {
			cause: shelley.WrongNetworkWithdrawalError{
				NetId: 1,
				Addrs: []lcommon.Address{rewardAddr},
			},
			expected: ledgerTestUtxo(8, 1, ledgerTestSet(rewardAddrRaw)),
		},
		"output boot address attributes too big": {
			cause: shelley.OutputBootAddrAttrsTooBigError{
				Outputs: []lcommon.TransactionOutput{out},
			},
			expected: ledgerTestUtxo(10, []any{cbor.RawMessage(outRaw)}),
		},
		"insufficient collateral": {
			cause: alonzo.InsufficientCollateralError{
				Provided: 1,
				Required: 3,
			},
			expected: ledgerTestUtxo(12, 1, 3),
		},
		"ex units too big": {
			cause: alonzo.ExUnitsTooBigUtxoError{
				TotalExUnits: lcommon.ExUnits{Memory: 10, Steps: 20},
				MaxTxExUnits: lcommon.ExUnits{Memory: 5, Steps: 6},
			},
			expected: ledgerTestUtxo(14, []any{5, 6}, []any{10, 20}),
		},
		"wrong network in tx body": {
			cause: lcommon.WrongTransactionNetworkIdError{
				TxNetworkId:     0,
				LedgerNetworkId: 1,
			},
			expected: ledgerTestUtxo(16, 1, 0),
		},
		"outside forecast": {
			cause:    &lcommon.OutsideForecastError{Slot: 99},
			expected: ledgerTestUtxo(17, 99),
		},
		"too many collateral inputs": {
			cause:    babbage.TooManyCollateralInputsError{Provided: 4, Max: 3},
			expected: ledgerTestUtxo(18, 3, 4),
		},
		"too many collateral inputs alonzo": {
			cause:    alonzo.TooManyCollateralInputsError{Provided: 4, Max: 3},
			expected: ledgerTestUtxo(18, 3, 4),
		},
		"incorrect total collateral": {
			cause: babbage.IncorrectTotalCollateralFieldError{
				Provided:        5,
				TotalCollateral: 7,
			},
			expected: ledgerTestUtxo(20, 5, 7),
		},
		"output too small": {
			cause: &eras.OutputTooSmallError{
				Outputs: []eras.OutputMinCoin{{Output: out, MinCoin: 969_750}},
				Err:     ruleFailure,
			},
			expected: ledgerTestUtxo(
				21,
				[]any{[]any{cbor.RawMessage(outRaw), 969_750}},
			),
		},
		"non-disjoint reference inputs": {
			cause: babbage.NonDisjointRefInputsError{
				Inputs: []lcommon.TransactionInput{
					ledgerTestTxIn(0x22, 0),
					ledgerTestTxIn(0x11, 3),
				},
			},
			expected: ledgerTestUtxo(22, []any{
				ledgerTestTxInWire(0x11, 3),
				ledgerTestTxInWire(0x22, 0),
			}),
		},
		"missing vkey witnesses": {
			cause: &eras.MissingVKeyWitnessesError{
				KeyHashes: []lcommon.Blake2b224{keyHigh, keyLow},
				Err:       ruleFailure,
			},
			expected: ledgerTestUtxow(2, ledgerTestSet(keyLow[:], keyHigh[:])),
		},
		"malformed script witnesses": {
			cause: lcommon.MalformedScriptWitnessesError{
				ScriptHashes: []lcommon.ScriptHash{scriptHigh, scriptLow},
			},
			expected: ledgerTestUtxow(
				16,
				ledgerTestSet(scriptLow[:], scriptHigh[:]),
			),
		},
		"malformed reference scripts": {
			cause: lcommon.MalformedReferenceScriptsError{
				ScriptHashes: []lcommon.ScriptHash{scriptLow},
			},
			expected: ledgerTestUtxow(17, ledgerTestSet(scriptLow[:])),
		},
		"treasury value mismatch": {
			cause: lcommon.CurrentTreasuryValueMismatchError{
				Supplied: big.NewInt(10),
				Expected: 20,
			},
			expected: []any{5, 20, 10},
		},
		"reference scripts size too big": {
			cause: lcommon.RefScriptSizePerTxTooLargeError{
				TxSize:  300_000,
				MaxSize: 204_800,
			},
			expected: []any{6, 300_000, 204_800},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wrapped := fmt.Errorf(
				"conway utxo validation rule 7: %w",
				tc.cause,
			)
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, wrapped),
			)
		})
	}
}

// The ledger reports one MissingVKeyWitnessesUTXOW naming every missing key,
// while Dingo's witness rules each report their own failure.
func TestLocalTxSubmissionRejectReason_ConwayMissingWitnessesMerge(
	t *testing.T,
) {
	t.Parallel()
	keyA := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0a}, 28))
	keyB := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0b}, 28))
	keyC := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0c}, 28))
	wire := ledgerTestRejectionWire(t, errors.Join(
		&eras.MissingVKeyWitnessesError{
			KeyHashes: []lcommon.Blake2b224{keyB, keyA},
			Err:       errors.New("required signer"),
		},
		alonzo.NoCollateralInputsError{},
		&eras.MissingVKeyWitnessesError{
			KeyHashes: []lcommon.Blake2b224{keyC, keyA},
			Err:       errors.New("input witness"),
		},
	))
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		ledgerTestUtxow(2, ledgerTestSet(keyA[:], keyB[:], keyC[:])),
		ledgerTestUtxo(19),
	), wire)
}

func TestLocalTxSubmissionRejectReason_ConwayIssueCasesDecodeStructured(
	t *testing.T,
) {
	t.Parallel()
	out, outRaw := ledgerTestOutput(t)
	signer := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0a}, 28))
	cause := errors.Join(
		&eras.ValueNotConservedError{
			Consumed: eras.TxValue{Coin: big.NewInt(10)},
			Produced: eras.TxValue{Coin: big.NewInt(12)},
			Err: shelley.ValueNotConservedUtxoError{
				Consumed: big.NewInt(10),
				Produced: big.NewInt(12),
			},
		},
		&eras.OutputTooSmallError{
			Outputs: []eras.OutputMinCoin{{Output: out, MinCoin: 969_750}},
			Err:     shelley.OutputTooSmallUtxoError{},
		},
		&eras.MissingVKeyWitnessesError{
			KeyHashes: []lcommon.Blake2b224{signer},
			Err: lcommon.MissingRequiredVKeyWitnessForSignerError{
				Signer: signer,
			},
		},
	)
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		ledgerTestUtxo(6, 10, 12),
		ledgerTestUtxo(21, []any{[]any{cbor.RawMessage(outRaw), 969_750}}),
		ledgerTestUtxow(2, ledgerTestSet(signer[:])),
	), ledgerTestRejectionWire(t, cause))

	// The pinned gouroboros client does not decode a tag-258 key-hash set
	// inside a UTXOW failure, so only the UTXO failures are decoded here.
	causes := localTxSubmissionCauses(cause)
	require.Len(t, causes, 3)
	wire := ledgerTestRejectionWire(t, errors.Join(causes[0], causes[1]))
	decoded, err := gledger.NewTxSubmitErrorFromCbor(wire)
	require.NoError(t, err)
	var validation *gledger.ShelleyTxValidationError
	require.ErrorAs(t, decoded, &validation)
	require.Len(t, validation.Err.Failures, 2)

	value, ok := requireConwayUtxoFailure(t, validation.Err.Failures[0]).
		Err.(*gledger.ValueNotConservedUtxo)
	require.True(t, ok)
	assert.Equal(t, uint64(10), value.Consumed)
	assert.Equal(t, uint64(12), value.Produced)

	small, ok := requireConwayUtxoFailure(t, validation.Err.Failures[1]).
		Err.(*gledger.BabbageOutputTooSmallUTxO)
	require.True(t, ok)
	require.Len(t, small.Outputs, 1)
	assert.Equal(t, uint64(969_750), small.Outputs[0].MinRequired)
}

// A rule failure that lacks the data the ledger reports stays on the mempool
// text fallback rather than being encoded with invented fields.
func TestLocalTxSubmissionRejectReason_ConwayUnenrichedStaysText(
	t *testing.T,
) {
	t.Parallel()
	for name, cause := range map[string]error{
		"value not conserved": shelley.ValueNotConservedUtxoError{
			Consumed: big.NewInt(10),
			Produced: big.NewInt(12),
		},
		"output too small": shelley.OutputTooSmallUtxoError{},
		"missing signer":   lcommon.MissingRequiredVKeyWitnessForSignerError{},
		"output too big":   mary.OutputTooBigUtxoError{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(
					t,
					[]any{conwayLedgerMempoolFailure, cause.Error()},
				),
				ledgerTestRejectionWire(t, cause),
			)
		})
	}
}

func ledgerTestRawAddress(
	t *testing.T,
	parts ...[]byte,
) (lcommon.Address, []byte) {
	t.Helper()
	raw := bytes.Join(parts, nil)
	addr, err := lcommon.NewAddressFromBytes(raw)
	require.NoError(t, err)
	return addr, raw
}

func ledgerTestBootstrapAddress(
	t *testing.T,
	root byte,
	magic *uint32,
) (lcommon.Address, []byte) {
	t.Helper()
	built, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{root}, 28),
		lcommon.ByronAddressAttributes{Network: magic},
	)
	require.NoError(t, err)
	raw, err := built.Bytes()
	require.NoError(t, err)
	return ledgerTestRawAddress(t, raw)
}

// The address sets below are listed in serialized-byte order, which differs
// from the order of Addr's and AccountAddress's derived Ord instances.
func TestLocalTxSubmissionRejectReason_ConwayAddressSetOrder(t *testing.T) {
	t.Parallel()

	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	magic := uint32(2)

	testnetKeyBaseKey, testnetKeyBaseKeyRaw := ledgerTestRawAddress(
		t, []byte{0x00}, hash(0x5a), hash(0x10),
	)
	testnetKeyBaseScript, testnetKeyBaseScriptRaw := ledgerTestRawAddress(
		t, []byte{0x20}, hash(0x5a), hash(0x10),
	)
	mainnetKeyPtr, mainnetKeyPtrRaw := ledgerTestRawAddress(
		t, []byte{0x41}, hash(0x5a), []byte{0x01, 0x02, 0x03},
	)
	mainnetKeyEnt, mainnetKeyEntRaw := ledgerTestRawAddress(
		t, []byte{0x61}, hash(0x5a),
	)
	testnetScriptEnt, testnetScriptEntRaw := ledgerTestRawAddress(
		t, []byte{0x70}, hash(0xff),
	)
	mainnetScriptEnt, mainnetScriptEntRaw := ledgerTestRawAddress(
		t, []byte{0x71}, hash(0xee),
	)
	bootstrapLowRoot, bootstrapLowRootRaw := ledgerTestBootstrapAddress(
		t, 0x01, &magic,
	)
	bootstrapHighRoot, bootstrapHighRootRaw := ledgerTestBootstrapAddress(
		t, 0x02, nil,
	)
	require.Positive(
		t,
		bytes.Compare(bootstrapLowRootRaw, bootstrapHighRootRaw),
	)

	rewardTestnetKey, rewardTestnetKeyRaw := ledgerTestRawAddress(
		t, []byte{0xe0}, hash(0x01),
	)
	rewardMainnetKey, rewardMainnetKeyRaw := ledgerTestRawAddress(
		t, []byte{0xe1}, hash(0x5a),
	)
	rewardTestnetScript, rewardTestnetScriptRaw := ledgerTestRawAddress(
		t, []byte{0xf0}, hash(0xff),
	)
	rewardMainnetScript, rewardMainnetScriptRaw := ledgerTestRawAddress(
		t, []byte{0xf1}, hash(0x00),
	)

	tests := map[string]struct {
		cause    error
		expected any
	}{
		"wrong network": {
			cause: shelley.WrongNetworkError{
				NetId: 1,
				Addrs: []lcommon.Address{
					testnetKeyBaseKey,
					testnetKeyBaseScript,
					mainnetKeyPtr,
					mainnetKeyEnt,
					testnetScriptEnt,
					mainnetScriptEnt,
					bootstrapHighRoot,
					bootstrapLowRoot,
					mainnetKeyEnt,
				},
			},
			// Addr: Addr before AddrBootstrap; Testnet before Mainnet;
			// ScriptHashObj before KeyHashObj; StakeRefBase before
			// StakeRefPtr before StakeRefNull; a bootstrap address by root.
			expected: ledgerTestUtxo(7, 1, ledgerTestSet(
				testnetScriptEntRaw,
				testnetKeyBaseScriptRaw,
				testnetKeyBaseKeyRaw,
				mainnetScriptEntRaw,
				mainnetKeyPtrRaw,
				mainnetKeyEntRaw,
				bootstrapLowRootRaw,
				bootstrapHighRootRaw,
			)),
		},
		"wrong network withdrawal": {
			cause: shelley.WrongNetworkWithdrawalError{
				NetId: 1,
				Addrs: []lcommon.Address{
					rewardTestnetKey,
					rewardMainnetKey,
					rewardTestnetScript,
					rewardMainnetScript,
				},
			},
			expected: ledgerTestUtxo(8, 1, ledgerTestSet(
				rewardTestnetScriptRaw,
				rewardTestnetKeyRaw,
				rewardMainnetScriptRaw,
				rewardMainnetKeyRaw,
			)),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, tc.cause),
			)
		})
	}
}

// UTXO OutputTooBigUTxO (11) lists (size, limit, output) triples; UTXOW
// ScriptWitnessNotValidatingUTXOW (4) holds the set of failing script
// hashes and InvalidWitnessesUTXOW (1) the list of failing vkeys.
func TestLocalTxSubmissionRejectReason_ConwayOutputScriptAndSignatureWire(
	t *testing.T,
) {
	t.Parallel()
	out, outRaw := ledgerTestOutput(t)
	scriptLow := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x01}, 28))
	scriptHigh := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x02}, 28))
	vkeyA := bytes.Repeat([]byte{0x0a}, 32)
	vkeyB := bytes.Repeat([]byte{0x0b}, 32)
	tests := map[string]struct {
		cause    error
		expected any
	}{
		"output too big": {
			cause: &eras.OutputTooBigError{
				Outputs:      []eras.OutputValueSize{{Output: out, Size: 7039}},
				MaxValueSize: 5000,
				Err: mary.OutputTooBigUtxoError{
					Outputs: []lcommon.TransactionOutput{out},
				},
			},
			expected: ledgerTestUtxo(
				11, []any{[]any{7039, 5000, cbor.RawMessage(outRaw)}},
			),
		},
		"native scripts failed": {
			cause: &eras.NativeScriptsFailedError{
				ScriptHashes: []lcommon.ScriptHash{scriptLow, scriptHigh},
				Err:          allegra.NativeScriptFailedError{ScriptHash: scriptLow},
			},
			expected: ledgerTestUtxow(
				4, ledgerTestSet(scriptLow[:], scriptHigh[:]),
			),
		},
		"invalid witnesses": {
			cause: &eras.InvalidWitnessesError{
				VKeys: [][]byte{vkeyB, vkeyA},
				Err: lcommon.NewValidationError(
					lcommon.ValidationErrorTypeTransaction,
					"invalid vkey signature",
					nil,
					nil,
				),
			},
			expected: ledgerTestUtxow(1, []any{vkeyB, vkeyA}),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, fmt.Errorf(
					"conway utxo validation rule 37: %w", tc.cause,
				)),
			)
		})
	}
}
