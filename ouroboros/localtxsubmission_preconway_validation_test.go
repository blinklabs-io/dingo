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
	"maps"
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
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

const preConwayTestSlot = 5_000

// preConwayEra describes one Shelley-family era for tests that drive real
// transactions through the era's validator.
type preConwayEra struct {
	id   uint16
	name string
	// alonzoTx is true for eras whose transactions carry the is-valid flag.
	alonzoTx bool
	decode   func([]byte) (lcommon.Transaction, error)
	validate func(
		lcommon.Transaction,
		uint64,
		lcommon.LedgerState,
		lcommon.ProtocolParameters,
	) error
	pparams func() lcommon.ProtocolParameters
}

func preConwayEras() []preConwayEra {
	return []preConwayEra{
		{
			id: gledger.EraIdShelley, name: "shelley",
			decode: func(b []byte) (lcommon.Transaction, error) {
				return shelley.NewShelleyTransactionFromCbor(b)
			},
			validate: eras.ValidateTxShelley,
			pparams: func() lcommon.ProtocolParameters {
				return &shelley.ShelleyProtocolParameters{
					MinFeeA: 44, MinFeeB: 155_381, MaxTxSize: 16_384,
					MinUtxoValue: 1_000_000, ProtocolMajor: 2,
					KeyDeposit: 2_000_000, PoolDeposit: 500_000_000,
				}
			},
		},
		{
			id: gledger.EraIdAllegra, name: "allegra",
			decode: func(b []byte) (lcommon.Transaction, error) {
				return allegra.NewAllegraTransactionFromCbor(b)
			},
			validate: eras.ValidateTxAllegra,
			pparams: func() lcommon.ProtocolParameters {
				return &allegra.AllegraProtocolParameters{
					MinFeeA: 44, MinFeeB: 155_381, MaxTxSize: 16_384,
					MinUtxoValue: 1_000_000, ProtocolMajor: 3,
					KeyDeposit: 2_000_000, PoolDeposit: 500_000_000,
				}
			},
		},
		{
			id: gledger.EraIdMary, name: "mary",
			decode: func(b []byte) (lcommon.Transaction, error) {
				return mary.NewMaryTransactionFromCbor(b)
			},
			validate: eras.ValidateTxMary,
			pparams: func() lcommon.ProtocolParameters {
				return &mary.MaryProtocolParameters{
					MinFeeA: 44, MinFeeB: 155_381, MaxTxSize: 16_384,
					MinUtxoValue: 1_000_000, ProtocolMajor: 4,
					KeyDeposit: 2_000_000, PoolDeposit: 500_000_000,
				}
			},
		},
		{
			id: gledger.EraIdAlonzo, name: "alonzo", alonzoTx: true,
			decode: func(b []byte) (lcommon.Transaction, error) {
				return alonzo.NewAlonzoTransactionFromCbor(b)
			},
			validate: eras.ValidateTxAlonzo,
			pparams: func() lcommon.ProtocolParameters {
				return &alonzo.AlonzoProtocolParameters{
					MinFeeA: 44, MinFeeB: 155_381, MaxTxSize: 16_384,
					ProtocolMajor: 6, AdaPerUtxoByte: 4_310 / 8,
					MaxValueSize: 5_000, CollateralPercentage: 150,
					MaxCollateralInputs: 3,
					MaxTxExUnits: lcommon.ExUnits{
						Memory: 14_000_000, Steps: 10_000_000_000,
					},
					KeyDeposit: 2_000_000, PoolDeposit: 500_000_000,
				}
			},
		},
		{
			id: gledger.EraIdBabbage, name: "babbage", alonzoTx: true,
			decode: func(b []byte) (lcommon.Transaction, error) {
				return babbage.NewBabbageTransactionFromCbor(b)
			},
			validate: eras.ValidateTxBabbage,
			pparams: func() lcommon.ProtocolParameters {
				return &babbage.BabbageProtocolParameters{
					MinFeeA: 44, MinFeeB: 155_381, MaxTxSize: 16_384,
					ProtocolMajor: 8, AdaPerUtxoByte: 4_310,
					MaxValueSize: 5_000, CollateralPercentage: 150,
					MaxCollateralInputs: 3,
					MaxTxExUnits: lcommon.ExUnits{
						Memory: 14_000_000, Steps: 10_000_000_000,
					},
					KeyDeposit: 2_000_000, PoolDeposit: 500_000_000,
				}
			},
		},
	}
}

var preConwayTestKey = ed25519.NewKeyFromSeed(
	bytes.Repeat([]byte{0x42}, ed25519.SeedSize),
)

func preConwayTestKeyHash() lcommon.Blake2b224 {
	return lcommon.Blake2b224Hash(
		preConwayTestKey.Public().(ed25519.PublicKey),
	)
}

// preConwayTestAddr is an enterprise address for the test key.
func preConwayTestAddr(network byte) []byte {
	keyHash := preConwayTestKeyHash()
	return append([]byte{0x60 | network}, keyHash[:]...)
}

func preConwayTestInput(idByte byte) shelley.ShelleyTransactionInput {
	return shelley.ShelleyTransactionInput{
		TxId:        lcommon.NewBlake2b256(bytes.Repeat([]byte{idByte}, 32)),
		OutputIndex: 0,
	}
}

type preConwayTestUtxo struct {
	input shelley.ShelleyTransactionInput
	coin  uint64
}

func preConwayTestLedger(
	t *testing.T,
	utxos ...preConwayTestUtxo,
) *mockledger.MockLedgerState {
	t.Helper()
	return preConwayTestLedgerBuilder(t, utxos...).Build()
}

func preConwayTestLedgerBuilder(
	t *testing.T,
	utxos ...preConwayTestUtxo,
) *mockledger.LedgerStateBuilder {
	t.Helper()
	ledgerUtxos := make([]lcommon.Utxo, 0, len(utxos))
	for _, utxo := range utxos {
		raw, err := cbor.Encode([]any{preConwayTestAddr(0), utxo.coin})
		require.NoError(t, err)
		out, err := shelley.NewShelleyTransactionOutputFromCbor(raw)
		require.NoError(t, err)
		ledgerUtxos = append(
			ledgerUtxos,
			lcommon.Utxo{Id: utxo.input, Output: out},
		)
	}
	return mockledger.NewLedgerStateBuilder().
		WithNetworkId(0).
		WithUtxos(ledgerUtxos)
}

// preConwayTestOutput encodes a transaction output as [address, coin].
func preConwayTestOutput(network byte, coin uint64) []any {
	return []any{preConwayTestAddr(network), coin}
}

// preConwayTxSpec describes a transaction for preConwayBuildTx.
type preConwayTxSpec struct {
	// inputs are spent; outputs maps the fee to the outputs, so a test
	// can balance them against the inputs.
	inputs  []shelley.ShelleyTransactionInput
	outputs func(fee uint64) []any
	// fee is the transaction fee, or zero for the era's minimum.
	fee uint64
	// extra holds further body fields.
	extra map[uint]any
	// aux is the encoded auxiliary data, or nil.
	aux []byte
	// signer overrides the key that signs the body and whose witness the
	// transaction carries.
	signer ed25519.PrivateKey
	// tamper corrupts the signature.
	tamper bool
	// plutus holds further witness set fields.
	plutus map[uint]any
	// invalid clears the is-valid flag of an Alonzo or Babbage transaction.
	invalid bool
}

func preConwayBuildTx(
	t *testing.T,
	era preConwayEra,
	spec preConwayTxSpec,
	fee uint64,
) lcommon.Transaction {
	t.Helper()
	inputs := make([]any, 0, len(spec.inputs))
	for _, input := range spec.inputs {
		inputs = append(inputs, []any{input.TxId.Bytes(), input.OutputIndex})
	}
	body := map[uint]any{0: inputs, 1: spec.outputs(fee), 2: fee}
	if era.id == gledger.EraIdShelley {
		body[3] = uint64(1_000_000)
	}
	maps.Copy(body, spec.extra)
	bodyRaw, err := cbor.Encode(body)
	require.NoError(t, err)
	bodyHash := lcommon.Blake2b256Hash(bodyRaw)
	signer := spec.signer
	if signer == nil {
		signer = preConwayTestKey
	}
	signature := ed25519.Sign(signer, bodyHash[:])
	if spec.tamper {
		signature[0] ^= 0xff
	}
	witnesses := map[uint]any{
		0: []any{[]any{
			[]byte(signer.Public().(ed25519.PublicKey)),
			signature,
		}},
	}
	maps.Copy(witnesses, spec.plutus)
	var aux any
	if spec.aux != nil {
		aux = cbor.RawMessage(spec.aux)
	}
	var items []any
	if era.alonzoTx {
		items = []any{cbor.RawMessage(bodyRaw), witnesses, !spec.invalid, aux}
	} else {
		items = []any{cbor.RawMessage(bodyRaw), witnesses, aux}
	}
	raw, err := cbor.Encode(items)
	require.NoError(t, err)
	tx, err := era.decode(raw)
	require.NoError(t, err)
	return tx
}

// preConwayTx builds the transaction of spec. A zero fee selects the
// minimum fee for the transaction, found by iterating the fee until its
// encoding no longer changes the size.
func preConwayTx(
	t *testing.T,
	era preConwayEra,
	spec preConwayTxSpec,
) lcommon.Transaction {
	t.Helper()
	if spec.fee != 0 {
		return preConwayBuildTx(t, era, spec, spec.fee)
	}
	var a, b uint
	switch p := era.pparams().(type) {
	case *shelley.ShelleyProtocolParameters:
		a, b = p.MinFeeA, p.MinFeeB
	case *mary.MaryProtocolParameters:
		a, b = p.MinFeeA, p.MinFeeB
	case *alonzo.AlonzoProtocolParameters:
		a, b = p.MinFeeA, p.MinFeeB
	case *babbage.BabbageProtocolParameters:
		a, b = p.MinFeeA, p.MinFeeB
	}
	guess := uint64(200_000)
	for range 5 {
		tx := preConwayBuildTx(t, era, spec, guess)
		required := uint64(a)*eras.TxSizeForFee(tx) + uint64(b)
		if required == guess {
			return tx
		}
		guess = required
	}
	t.Fatal("minimum fee did not converge")
	return nil
}

// preConwayReply validates tx with the era's validator and returns the
// hex of the MsgRejectTx reason local-tx-submission sends for the failure.
func preConwayReply(
	t *testing.T,
	era preConwayEra,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) string {
	t.Helper()
	err := era.validate(tx, preConwayTestSlot, ls, era.pparams())
	require.Error(t, err, "validator accepted the transaction")
	reason := localTxSubmissionRejectReason(era.id, err)
	cborReason, ok := reason.(cborRejectReason)
	require.Truef(
		t, ok,
		"%s rejection is not CBOR-encodable (closes the connection): %v",
		era.name, reason,
	)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	return hex.EncodeToString(wire)
}
