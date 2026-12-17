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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/require"
)

// preConwayPlutusScriptBytes is a three-argument validator that returns
// unit, or raises an error when fail is set.
func preConwayPlutusScriptBytes(t *testing.T, fail bool) []byte {
	t.Helper()
	var body syn.Term[syn.DeBruijn] = &syn.Constant{Con: &syn.Unit{}}
	if fail {
		body = &syn.Error{}
	}
	flat, err := syn.Encode(&syn.Program[syn.DeBruijn]{
		Version: lang.LanguageVersionV1,
		Term: &syn.Lambda[syn.DeBruijn]{
			Body: &syn.Lambda[syn.DeBruijn]{
				Body: &syn.Lambda[syn.DeBruijn]{Body: body},
			},
		},
	})
	require.NoError(t, err)
	raw, err := cbor.Encode(flat)
	require.NoError(t, err)
	return raw
}

// preConwayTestCostModels are the PlutusV1 and PlutusV2 cost models of a
// protocol version 8 ledger.
func preConwayTestCostModels(t *testing.T) map[uint][]int64 {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(
		"..", "ledger", "eras", "testdata", "preview-costmodels-pv8.json",
	))
	require.NoError(t, err)
	var models struct {
		PlutusV1 []int64 `json:"PlutusV1"`
		PlutusV2 []int64 `json:"PlutusV2"`
	}
	require.NoError(t, json.Unmarshal(raw, &models))
	return map[uint][]int64{0: models.PlutusV1, 1: models.PlutusV2}
}

// preConwayPlutusPParams returns the era's parameters with costModels.
func preConwayPlutusPParams(
	era preConwayEra,
	costModels map[uint][]int64,
) lcommon.ProtocolParameters {
	pp := era.pparams()
	switch p := pp.(type) {
	case *alonzo.AlonzoProtocolParameters:
		p.CostModels = costModels
	case *babbage.BabbageProtocolParameters:
		p.CostModels = costModels
	}
	return pp
}

// preConwayPlutusSpec describes a transaction that spends one output
// locked by a Plutus script, with a key-locked collateral input.
type preConwayPlutusSpec struct {
	// language is the script's Plutus language, 0 for PlutusV1.
	language uint
	// fail makes the script raise an error.
	fail bool
	// invalid clears the transaction's is-valid flag.
	invalid bool
	// noRedeemer omits the spending redeemer.
	noRedeemer bool
	// extraRedeemers adds minting redeemers at these indexes, which no
	// purpose needs.
	extraRedeemers []uint64
	// noWitnessDatum omits the witness datum the spent output names.
	noWitnessDatum bool
	// noDatumHash locks the spent output without a datum hash.
	noDatumHash bool
	// supplementalDatum adds a witness datum nothing names.
	supplementalDatum bool
	// scriptDataHash replaces the computed script integrity hash; an empty
	// slice omits the field.
	scriptDataHash []byte
	// collateralAtScript puts the collateral at the script address.
	collateralAtScript bool
	// costModels replaces the ledger's cost models.
	costModels map[uint][]int64
	// noScript omits the script from the witness set.
	noScript bool
	// horizon, when set, is the first slot the ledger cannot convert to a
	// time.
	horizon uint64
	// mint mints one token under a policy script in the other Plutus
	// language, with its redeemer; the outputs must carry the token.
	mint bool
}

// preConwayPlutusMintAsset is the token spec.mint mints, as an output
// multi-asset or the mint field.
func preConwayPlutusMintAsset(t *testing.T, language uint) map[cbor.ByteString]map[cbor.ByteString]uint64 {
	t.Helper()
	policy := preConwayPlutusScriptHash(t, 1-language)
	return map[cbor.ByteString]map[cbor.ByteString]uint64{
		cbor.NewByteString(policy.Bytes()): {cbor.NewByteString([]byte("tok")): 1},
	}
}

const (
	preConwayPlutusLocked     = 10_000_000
	preConwayPlutusCollateral = 10_000_000
	preConwayPlutusMem        = 1_000_000
	preConwayPlutusSteps      = 500_000_000
)

func preConwayPlutusDatum() uint64 { return 42 }

// preConwayPlutusTx builds the transaction of spec for era and the ledger
// state holding its inputs, and returns the parameters it validates under.
func preConwayPlutusTx(
	t *testing.T,
	era preConwayEra,
	spec preConwayPlutusSpec,
) (lcommon.Transaction, lcommon.LedgerState, lcommon.ProtocolParameters) {
	t.Helper()
	return preConwayPlutusTxWith(t, era, spec, nil)
}

// preConwayPlutusTxWith is preConwayPlutusTx with edit applied to the
// transaction before it is built.
func preConwayPlutusTxWith(
	t *testing.T,
	era preConwayEra,
	spec preConwayPlutusSpec,
	edit func(*preConwayTxSpec),
) (lcommon.Transaction, lcommon.LedgerState, lcommon.ProtocolParameters) {
	t.Helper()
	scriptBytes := preConwayPlutusScriptBytes(t, spec.fail)
	var scriptHash lcommon.ScriptHash
	if spec.language == 0 {
		scriptHash = lcommon.PlutusV1Script(scriptBytes).Hash()
	} else {
		scriptHash = lcommon.PlutusV2Script(scriptBytes).Hash()
	}
	scriptAddr := append([]byte{0x70}, scriptHash.Bytes()...)
	datumRaw, err := cbor.Encode(preConwayPlutusDatum())
	require.NoError(t, err)
	datumHash := lcommon.Blake2b256Hash(datumRaw)

	locked := preConwayTestInput(0xa1)
	collateral := preConwayTestInput(0xc1)
	lockedOut := []any{scriptAddr, uint64(preConwayPlutusLocked)}
	if !spec.noDatumHash {
		lockedOut = append(lockedOut, datumHash.Bytes())
	}
	collateralAddr := preConwayTestAddr(0)
	if spec.collateralAtScript {
		collateralAddr = scriptAddr
	}
	utxos := make([]lcommon.Utxo, 0, 2)
	for _, entry := range []struct {
		input  shelley.ShelleyTransactionInput
		output []any
	}{
		{locked, lockedOut},
		{collateral, []any{collateralAddr, uint64(preConwayPlutusCollateral)}},
	} {
		raw, err := cbor.Encode(entry.output)
		require.NoError(t, err)
		out, err := alonzo.NewAlonzoTransactionOutputFromCbor(raw)
		require.NoError(t, err)
		utxos = append(utxos, lcommon.Utxo{Id: entry.input, Output: out})
	}
	builder := mockledger.NewLedgerStateBuilder().
		WithNetworkId(0).
		WithUtxos(utxos)
	if spec.horizon > 0 {
		builder = builder.WithSlotToTime(func(slot uint64) (time.Time, error) {
			if slot >= spec.horizon {
				return time.Time{}, errors.New("slot past the forecast horizon")
			}
			return time.Unix(int64(slot), 0), nil // #nosec G115 -- test slots
		})
	}
	ls := builder.Build()

	costModels := spec.costModels
	if costModels == nil {
		costModels = preConwayTestCostModels(t)
	}
	pp := preConwayPlutusPParams(era, costModels)

	var redeemers []any
	if !spec.noRedeemer {
		redeemers = append(redeemers, []any{
			uint64(lcommon.RedeemerTagSpend), uint64(0),
			preConwayPlutusDatum(),
			[]any{uint64(preConwayPlutusMem), uint64(preConwayPlutusSteps)},
		})
	}
	for _, index := range spec.extraRedeemers {
		redeemers = append(redeemers, []any{
			uint64(lcommon.RedeemerTagMint), index,
			preConwayPlutusDatum(),
			[]any{uint64(preConwayPlutusMem), uint64(preConwayPlutusSteps)},
		})
	}
	languages := map[uint]struct{}{spec.language: {}}
	if spec.mint {
		languages[1-spec.language] = struct{}{}
		redeemers = append(redeemers, []any{
			uint64(lcommon.RedeemerTagMint), uint64(0),
			preConwayPlutusDatum(),
			[]any{uint64(preConwayPlutusMem), uint64(preConwayPlutusSteps)},
		})
	}
	var datums []any
	if !spec.noWitnessDatum {
		datums = append(datums, preConwayPlutusDatum())
	}
	if spec.supplementalDatum {
		datums = append(datums, uint64(7))
	}
	if redeemers == nil {
		redeemers = []any{}
	}
	redeemersRaw, err := cbor.Encode(redeemers)
	require.NoError(t, err)
	var datumsRaw []byte
	if len(datums) > 0 {
		datumsRaw, err = cbor.Encode(datums)
		require.NoError(t, err)
	}
	scriptDataHash := spec.scriptDataHash
	if scriptDataHash == nil {
		// The hash the submitter computes from the cost models it knows.
		langViews, err := lcommon.EncodeLangViews(
			languages,
			preConwayTestCostModels(t),
		)
		require.NoError(t, err)
		hash := lcommon.Blake2b256Hash(
			slices.Concat(redeemersRaw, datumsRaw, langViews),
		)
		scriptDataHash = hash.Bytes()
	}

	witnessDatums := cbor.RawMessage(datumsRaw)
	spend := preConwayTxSpec{
		inputs: []shelley.ShelleyTransactionInput{locked},
		outputs: func(fee uint64) []any {
			return []any{
				preConwayTestOutput(0, preConwayPlutusLocked-fee),
			}
		},
		extra: map[uint]any{
			13: []any{[]any{collateral.TxId.Bytes(), collateral.OutputIndex}},
		},
		plutus:  map[uint]any{5: cbor.RawMessage(redeemersRaw)},
		invalid: spec.invalid,
	}
	if len(scriptDataHash) > 0 {
		spend.extra[11] = scriptDataHash
	}
	if len(datums) > 0 {
		spend.plutus[4] = witnessDatums
	}
	switch {
	case spec.noScript:
	case spec.language == 0:
		spend.plutus[3] = []any{scriptBytes}
	default:
		spend.plutus[6] = []any{scriptBytes}
	}
	if spec.mint {
		spend.extra[9] = preConwayPlutusMintAsset(t, spec.language)
		if spec.language == 0 {
			spend.plutus[6] = []any{scriptBytes}
		} else {
			spend.plutus[3] = []any{scriptBytes}
		}
	}
	if edit != nil {
		edit(&spend)
	}
	return preConwayTx(t, era, spend), ls, pp
}

// preConwayPlutusEras are the eras whose transactions run Plutus scripts,
// with each language they support.
func preConwayPlutusEras() []struct {
	era      preConwayEra
	language uint
} {
	var ret []struct {
		era      preConwayEra
		language uint
	}
	for _, era := range preConwayEras() {
		switch era.id {
		case gledger.EraIdAlonzo:
			ret = append(ret, struct {
				era      preConwayEra
				language uint
			}{era, 0})
		case gledger.EraIdBabbage:
			ret = append(ret,
				struct {
					era      preConwayEra
					language uint
				}{era, 0},
				struct {
					era      preConwayEra
					language uint
				}{era, 1},
			)
		}
	}
	return ret
}

func preConwayPlutusName(era preConwayEra, language uint) string {
	return era.name + "/plutusv" + string(rune('1'+language))
}

// preConwayReplyFailures validates tx under pp and returns the decoded
// ShelleyLedgerPredFailure list the MsgRejectTx reason carries.
func preConwayReplyFailures(
	t *testing.T,
	era preConwayEra,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) []any {
	t.Helper()
	wire := preConwayReplyWire(t, era, tx, ls, pp)
	var decoded []any
	_, err := cbor.Decode(wire, &decoded)
	require.NoError(t, err)
	require.Len(t, decoded, 1)
	applyTxErr, ok := decoded[0].([]any)
	require.True(t, ok)
	require.Len(t, applyTxErr, 2)
	require.EqualValues(t, era.id, applyTxErr[0])
	failures, ok := applyTxErr[1].([]any)
	require.True(t, ok)
	return failures
}

// preConwayReplyWire validates tx under pp and returns the MsgRejectTx
// reason.
func preConwayReplyWire(
	t *testing.T,
	era preConwayEra,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) []byte {
	t.Helper()
	err := era.validate(tx, preConwayTestSlot, ls, pp)
	require.Error(t, err, "validator accepted the transaction")
	reason, ok := localTxSubmissionRejectReason(
		era.id, preConwayMempoolError(err),
	).(cborRejectReason)
	require.Truef(
		t, ok,
		"%s rejection is not CBOR-encodable (closes the connection): %v",
		era.name, err,
	)
	wire, err := reason.MarshalCBOR()
	require.NoErrorf(t, err, "rejection: %v", era.validate(tx, preConwayTestSlot, ls, pp))
	return wire
}

// preConwayMempoolError wraps a validator failure as the mempool returns it
// to local-tx-submission.
func preConwayMempoolError(err error) error {
	return fmt.Errorf(
		"validate transaction: %w",
		fmt.Errorf("TX 00 failed validation: %w", err),
	)
}

// preConwayUtxowBody strips the LEDGER UtxowFailure wrapper and, in Babbage,
// returns the BabbageUtxowPredFailure; in Alonzo the AlonzoUtxowPredFailure.
func preConwayUtxowBody(t *testing.T, failure any) []any {
	t.Helper()
	outer, ok := failure.([]any)
	require.Truef(t, ok, "failure %v", failure)
	require.Len(t, outer, 2)
	require.EqualValues(t, gledger.ApplyTxErrorUtxowFailure, outer[0])
	body, ok := outer[1].([]any)
	require.True(t, ok)
	return body
}

// preConwayAlonzoUtxow returns the AlonzoUtxowPredFailure of failure,
// unwrapping Babbage's AlonzoInBabbageUtxowPredFailure, or nil when failure
// is not one.
func preConwayAlonzoUtxow(t *testing.T, eraID uint16, failure any) []any {
	t.Helper()
	body := preConwayUtxowBody(t, failure)
	if eraID == gledger.EraIdBabbage {
		if body[0] != uint64(gledger.BabbageUtxowAlonzoInBabbage) {
			return nil
		}
		inner, ok := body[1].([]any)
		require.True(t, ok)
		return inner
	}
	return body
}

// preConwayAlonzoUtxo returns the AlonzoUtxoPredFailure of failure,
// unwrapping the era's UTXOW UtxoFailure and Babbage's
// AlonzoInBabbageUtxoPredFailure, or nil when failure is not one.
func preConwayAlonzoUtxo(t *testing.T, eraID uint16, failure any) []any {
	t.Helper()
	body := preConwayUtxowBody(t, failure)
	var utxo []any
	if eraID == gledger.EraIdBabbage {
		if body[0] != uint64(gledger.BabbageUtxowUtxoFailure) {
			return nil
		}
		babbageUtxo, ok := body[1].([]any)
		require.True(t, ok)
		if babbageUtxo[0] != uint64(gledger.BabbageUtxoAlonzoInBabbage) {
			return nil
		}
		utxo, ok = babbageUtxo[1].([]any)
		require.True(t, ok)
		return utxo
	}
	if body[0] != uint64(gledger.AlonzoUtxowShelleyInAlonzo) {
		return nil
	}
	shelleyUtxow, ok := body[1].([]any)
	require.True(t, ok)
	if shelleyUtxow[0] != uint64(preConwayUtxowUtxoFailure) {
		return nil
	}
	utxo, ok = shelleyUtxow[1].([]any)
	require.True(t, ok)
	return utxo
}

// preConwayUtxos returns the AlonzoUtxosPredFailure of failure, or nil.
func preConwayUtxos(t *testing.T, eraID uint16, failure any) []any {
	t.Helper()
	utxo := preConwayAlonzoUtxo(t, eraID, failure)
	if utxo == nil || utxo[0] != uint64(gledger.UtxoFailureUtxosFailure) {
		return nil
	}
	utxos, ok := utxo[1].([]any)
	require.True(t, ok)
	return utxos
}

// TestPreConwayPlutusFixtureAccepted checks the fixture: with nothing
// broken, each era's validator accepts it, so a test that breaks one thing
// sees only that failure.
func TestPreConwayPlutusFixtureAccepted(t *testing.T) {
	t.Parallel()
	for _, c := range preConwayPlutusEras() {
		t.Run(preConwayPlutusName(c.era, c.language), func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTx(t, c.era, preConwayPlutusSpec{
				language: c.language,
			})
			require.NoError(
				t, c.era.validate(tx, preConwayTestSlot, ls, pp),
			)
		})
	}
}

// TestPreConwayPlutusFailureReachesClient checks that a Plutus script that
// fails in a transaction claiming to be valid is reported as the UTXOS
// ValidationTagMismatch with the script's PlutusFailure
// (Alonzo/Rules/Utxos.hs, EncCBOR AlonzoUtxosPredFailure and
// FailureDescription), not dropped as unrepresentable.
func TestPreConwayPlutusFailureReachesClient(t *testing.T) {
	t.Parallel()
	for _, c := range preConwayPlutusEras() {
		t.Run(preConwayPlutusName(c.era, c.language), func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTx(t, c.era, preConwayPlutusSpec{
				language: c.language,
				fail:     true,
			})
			failures := preConwayReplyFailures(t, c.era, tx, ls, pp)
			require.Len(t, failures, 1)
			utxos := preConwayUtxos(t, c.era.id, failures[0])
			require.NotNil(t, utxos, "failure %v", failures[0])
			require.Len(t, utxos, 3)
			require.EqualValues(t, preConwayUtxosTagMismatch, utxos[0])
			require.Equal(t, true, utxos[1])
			description, ok := utxos[2].([]any)
			require.True(t, ok)
			require.EqualValues(t, preConwayTagFailedUnexpected, description[0])
			scriptFailures, ok := description[1].([]any)
			require.True(t, ok)
			require.Len(t, scriptFailures, 1)
			plutusFailure, ok := scriptFailures[0].([]any)
			require.True(t, ok)
			require.Len(t, plutusFailure, 3)
			require.EqualValues(t, preConwayPlutusFailure, plutusFailure[0])
			require.IsType(t, "", plutusFailure[1])
			require.NotEmpty(t, plutusFailure[2])
		})
	}
}

// preConwayFind returns the first failure for which body returns a body
// whose constructor is tag.
func preConwayFind(
	failures []any,
	body func(any) []any,
	tag uint64,
) []any {
	for _, failure := range failures {
		if b := body(failure); len(b) > 0 && b[0] == tag {
			return b
		}
	}
	return nil
}

func preConwayEncoded(t *testing.T, v any) string {
	t.Helper()
	raw, err := cbor.Encode(v)
	require.NoError(t, err)
	return hex.EncodeToString(raw)
}

func preConwayTxInItem(input shelley.ShelleyTransactionInput) []any {
	return []any{input.TxId.Bytes(), uint64(input.OutputIndex)}
}

// TestPreConwayPlutusRejectionsReachClient breaks one Plutus requirement of
// the fixture per case and checks that the reply carries the failure the
// Alonzo or Babbage rule reports for it (Alonzo/Rules/Utxow.hs, Utxo.hs and
// Utxos.hs, Alonzo/Plutus/Context.hs), so that no such rejection closes the
// connection.
func TestPreConwayPlutusRejectionsReachClient(t *testing.T) {
	t.Parallel()
	datumRaw, err := cbor.Encode(preConwayPlutusDatum())
	require.NoError(t, err)
	datumHash := lcommon.Blake2b256Hash(datumRaw)
	supplementalRaw, err := cbor.Encode(uint64(7))
	require.NoError(t, err)
	supplementalHash := lcommon.Blake2b256Hash(supplementalRaw)
	locked := preConwayTxInItem(preConwayTestInput(0xa1))
	cases := []struct {
		name  string
		spec  preConwayPlutusSpec
		check func(t *testing.T, eraID uint16, language uint, failures []any)
	}{
		{
			name: "passed unexpectedly",
			spec: preConwayPlutusSpec{invalid: true},
			check: func(t *testing.T, eraID uint16, _ uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayUtxos(t, eraID, f)
				}, preConwayUtxosTagMismatch)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{0, false, []any{0}}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "missing required datum",
			spec: preConwayPlutusSpec{noWitnessDatum: true},
			check: func(t *testing.T, eraID uint16, _ uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, 2)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{2, []any{datumHash.Bytes()}, []any{}}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "unspendable without datum hash",
			spec: preConwayPlutusSpec{noDatumHash: true, noWitnessDatum: true},
			check: func(t *testing.T, eraID uint16, _ uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, 6)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{6, []any{locked}}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "not allowed supplemental datum",
			spec: preConwayPlutusSpec{supplementalDatum: true},
			check: func(t *testing.T, eraID uint16, _ uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, 3)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{
						3, []any{supplementalHash.Bytes()}, []any{},
					}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "missing redeemer",
			spec: preConwayPlutusSpec{noRedeemer: true},
			check: func(t *testing.T, eraID uint16, language uint, failures []any) {
				scriptHash := preConwayPlutusScriptHash(t, language)
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, 1)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{1, []any{
						[]any{[]any{0, locked}, scriptHash.Bytes()},
					}}),
					preConwayEncoded(t, got))
				collect := preConwayFind(failures, func(f any) []any {
					return preConwayUtxos(t, eraID, f)
				}, 1)
				require.NotNil(t, collect, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{1, []any{
						[]any{0, []any{0, locked}},
					}}),
					preConwayEncoded(t, collect))
			},
		},
		{
			name: "extra redeemer",
			spec: preConwayPlutusSpec{extraRedeemers: []uint64{0}},
			check: func(t *testing.T, eraID uint16, _ uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, 7)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{7, []any{[]any{1, 0}}}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "missing script integrity hash",
			spec: preConwayPlutusSpec{scriptDataHash: []byte{}},
			check: func(t *testing.T, eraID uint16, language uint, failures []any) {
				got := preConwayFind(failures, func(f any) []any {
					return preConwayAlonzoUtxow(t, eraID, f)
				}, preConwayAlonzoPPViewHashes)
				require.NotNil(t, got, "failures %v", failures)
				expected := preConwayPlutusIntegrityHash(t, language)
				require.Equal(t,
					preConwayEncoded(t, []any{
						4, []any{[]any{}, []any{expected.Bytes()}},
					}),
					preConwayEncoded(t, got))
			},
		},
		{
			name: "no cost model",
			spec: preConwayPlutusSpec{costModels: map[uint][]int64{}},
			check: func(t *testing.T, eraID uint16, language uint, failures []any) {
				collect := preConwayFind(failures, func(f any) []any {
					return preConwayUtxos(t, eraID, f)
				}, 1)
				require.NotNil(t, collect, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{1, []any{
						[]any{2, language},
					}}),
					preConwayEncoded(t, collect))
			},
		},
		{
			// gouroboros also reports a redeemer with no Plutus script,
			// which the ledger has no constructor for: the missing script
			// is what it reports.
			name: "missing script witness",
			spec: preConwayPlutusSpec{noScript: true},
			check: func(t *testing.T, eraID uint16, language uint, failures []any) {
				scriptHash := preConwayPlutusScriptHash(t, language)
				got := preConwayFind(failures, func(f any) []any {
					body := preConwayAlonzoUtxow(t, eraID, f)
					if len(body) != 2 || body[0] != uint64(0) {
						return nil
					}
					shelleyUtxow, _ := body[1].([]any)
					return shelleyUtxow
				}, preConwayUtxowMissingScriptWitnesses)
				require.NotNil(t, got, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{2, []any{scriptHash.Bytes()}}),
					preConwayEncoded(t, got))
			},
		},
	}
	for _, c := range preConwayPlutusEras() {
		for _, tc := range cases {
			t.Run(preConwayPlutusName(c.era, c.language)+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				spec := tc.spec
				spec.language = c.language
				tx, ls, pp := preConwayPlutusTx(t, c.era, spec)
				failures := preConwayReplyFailures(t, c.era, tx, ls, pp)
				tc.check(t, c.era.id, c.language, failures)
			})
		}
	}
}

// TestPreConwayInvalidFlagWithoutScriptsReachesClient checks that a
// transaction declared invalid with no script to fail is reported as UTXOS
// ValidationTagMismatch PassedUnexpectedly: the reference evaluates no
// script, which passes (Alonzo/Rules/Utxos.hs, alonzoEvalScriptsTxInvalid).
func TestPreConwayInvalidFlagWithoutScriptsReachesClient(t *testing.T) {
	t.Parallel()
	for _, c := range preConwayPlutusEras() {
		if c.language != 0 {
			continue
		}
		t.Run(c.era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
			tx := preConwayTx(t, c.era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				invalid: true,
			})
			failures := preConwayReplyFailures(t, c.era, tx, ls, c.era.pparams())
			require.Len(t, failures, 1)
			got := preConwayUtxos(t, c.era.id, failures[0])
			require.Equal(t,
				preConwayEncoded(t, []any{0, false, []any{0}}),
				preConwayEncoded(t, got))
		})
	}
}

func preConwayPlutusScriptHash(t *testing.T, language uint) lcommon.ScriptHash {
	t.Helper()
	raw := preConwayPlutusScriptBytes(t, false)
	if language == 0 {
		return lcommon.PlutusV1Script(raw).Hash()
	}
	return lcommon.PlutusV2Script(raw).Hash()
}

// preConwayPlutusIntegrityHash is the script integrity hash of the
// unmodified fixture.
func preConwayPlutusIntegrityHash(t *testing.T, language uint) lcommon.Blake2b256 {
	t.Helper()
	redeemers, err := cbor.Encode([]any{[]any{
		uint64(lcommon.RedeemerTagSpend), uint64(0),
		preConwayPlutusDatum(),
		[]any{uint64(preConwayPlutusMem), uint64(preConwayPlutusSteps)},
	}})
	require.NoError(t, err)
	datums, err := cbor.Encode([]any{preConwayPlutusDatum()})
	require.NoError(t, err)
	langViews, err := lcommon.EncodeLangViews(
		map[uint]struct{}{language: {}},
		preConwayTestCostModels(t),
	)
	require.NoError(t, err)
	return lcommon.Blake2b256Hash(slices.Concat(redeemers, datums, langViews))
}

// TestPreConwayScriptLockedCollateralReachesClient checks that collateral
// at a script address is reported as Alonzo UTXO ScriptsNotPaidUTxO with the
// offending collateral UTxO (Alonzo/Rules/Utxo.hs, feesOK).
func TestPreConwayScriptLockedCollateralReachesClient(t *testing.T) {
	t.Parallel()
	for _, c := range preConwayPlutusEras() {
		t.Run(preConwayPlutusName(c.era, c.language), func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTx(t, c.era, preConwayPlutusSpec{
				language:           c.language,
				collateralAtScript: true,
			})
			scriptHash := preConwayPlutusScriptHash(t, c.language)
			out, err := cbor.Encode([]any{
				append([]byte{0x70}, scriptHash.Bytes()...),
				uint64(preConwayPlutusCollateral),
			})
			require.NoError(t, err)
			utxo, err := ledgerMap([][2]any{{
				preConwayTxInItem(preConwayTestInput(0xc1)),
				cbor.RawMessage(out),
			}})
			require.NoError(t, err)
			body := []any{14, utxo}
			if c.era.id == gledger.EraIdBabbage {
				body = []any{gledger.BabbageUtxoAlonzoInBabbage, body}
			}
			wire := preConwayReplyWire(t, c.era, tx, ls, pp)
			require.Contains(t,
				hex.EncodeToString(wire), preConwayEncoded(t, body))
		})
	}
}

// TestPreConwayScriptIntegrityHashWithoutScriptDataReachesClient checks a
// script integrity hash on a transaction with no redeemers, datums or
// scripts. gouroboros also reports the hash without redeemers, which the
// ledger has no constructor for; the ledger reports the hash it expected
// none of (Alonzo/Rules/Utxow.hs, checkScriptIntegrityHash).
func TestPreConwayScriptIntegrityHashWithoutScriptDataReachesClient(t *testing.T) {
	t.Parallel()
	declared := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x5d}, 32))
	for _, c := range preConwayPlutusEras() {
		if c.language != 0 {
			continue
		}
		t.Run(c.era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
			tx := preConwayTx(t, c.era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				extra: map[uint]any{11: declared.Bytes()},
			})
			failures := preConwayReplyFailures(t, c.era, tx, ls, c.era.pparams())
			require.Len(t, failures, 1, "failures %v", failures)
			got := preConwayAlonzoUtxow(t, c.era.id, failures[0])
			require.Equal(t,
				preConwayEncoded(t, []any{
					4, []any{[]any{declared.Bytes()}, []any{}},
				}),
				preConwayEncoded(t, got))
		})
	}
}

// TestPreConwayIncorrectTotalCollateralReachesClient checks a Babbage total
// collateral field that differs from the collateral balance, reported as
// BabbageUtxoPredFailure IncorrectTotalCollateralField: the balance, then
// the declared total (Babbage/Rules/Utxo.hs).
func TestPreConwayIncorrectTotalCollateralReachesClient(t *testing.T) {
	t.Parallel()
	for _, c := range preConwayPlutusEras() {
		if c.era.id != gledger.EraIdBabbage {
			continue
		}
		t.Run(preConwayPlutusName(c.era, c.language), func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTxWith(t, c.era, preConwayPlutusSpec{
				language: c.language,
			}, func(spec *preConwayTxSpec) { spec.extra[17] = uint64(1) })
			failures := preConwayReplyFailures(t, c.era, tx, ls, pp)
			body := preConwayUtxowBody(t, failures[0])
			require.Equal(t,
				preConwayEncoded(t, []any{
					gledger.BabbageUtxowUtxoFailure,
					[]any{2, uint64(preConwayPlutusCollateral), uint64(1)},
				}),
				preConwayEncoded(t, body), "failures %v", failures)
		})
	}
}

// TestPreConwayNonDisjointRefInputsEncoding checks the encoding of
// NonDisjointRefInputs. Babbage checks it only above protocol version 8
// (Babbage/Rules/Utxo.hs, disjointRefInputs), which a Babbage ledger never
// reaches, so the parameters here are raised past the era.
func TestPreConwayNonDisjointRefInputsEncoding(t *testing.T) {
	t.Parallel()
	era := preConwayEras()[4]
	require.EqualValues(t, gledger.EraIdBabbage, era.id)
	in := preConwayTestInput(0x01)
	ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
	tx := preConwayTx(t, era, preConwayTxSpec{
		inputs: []shelley.ShelleyTransactionInput{in},
		outputs: func(fee uint64) []any {
			return []any{preConwayTestOutput(0, 5_000_000-fee)}
		},
		extra: map[uint]any{
			18: []any{[]any{in.TxId.Bytes(), in.OutputIndex}},
		},
	})
	pp := era.pparams().(*babbage.BabbageProtocolParameters)
	pp.ProtocolMajor = 9
	failures := preConwayReplyFailures(t, era, tx, ls, pp)
	require.Len(t, failures, 1, "failures %v", failures)
	require.Equal(t,
		preConwayEncoded(t, []any{
			gledger.BabbageUtxowUtxoFailure,
			[]any{4, []any{preConwayTxInItem(in)}},
		}),
		preConwayEncoded(t, preConwayUtxowBody(t, failures[0])))
}

// TestPreConwayCertificateFailuresReachClient checks a DELEG and a POOL
// failure in every era: deregistering an unregistered stake key
// (StakeKeyNotRegisteredDELEG) and retiring an unregistered pool
// (StakePoolNotRegisteredOnKeyPOOL), each inside DelplFailure and
// DelegsFailure (Shelley/Rules/{Ledger,Delegs,Delpl,Deleg,Pool}.hs).
func TestPreConwayCertificateFailuresReachClient(t *testing.T) {
	t.Parallel()
	keyHash := preConwayTestKeyHash()
	cases := []struct {
		name string
		cert []any
		want []any
	}{
		{
			name: "deleg",
			cert: []any{1, []any{0, keyHash.Bytes()}},
			want: []any{1, []any{1, []any{1, []any{1, []any{0, keyHash.Bytes()}}}}},
		},
		{
			name: "pool",
			cert: []any{4, keyHash.Bytes(), uint64(1)},
			want: []any{1, []any{1, []any{0, []any{0, keyHash.Bytes()}}}},
		},
	}
	for _, era := range preConwayEras() {
		for _, tc := range cases {
			t.Run(era.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				in := preConwayTestInput(0x01)
				ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{in},
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 5_000_000-fee)}
					},
					extra: map[uint]any{4: []any{tc.cert}},
				})
				failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
				want := preConwayEncoded(t, tc.want)
				found := false
				for _, failure := range failures {
					if preConwayEncoded(t, failure) == want {
						found = true
					}
				}
				require.True(t, found, "failures %v", failures)
			})
		}
	}
}

// TestPreConwayFailuresFollowLedgerRuleOrder checks that failures are
// reported in LEDGER's rule order, DELEGS before UTXOW and UTXOW before
// UTXO (Shelley/Rules/Ledger.hs ledgerTransition), whatever order the
// validator finds them in.
func TestPreConwayFailuresFollowLedgerRuleOrder(t *testing.T) {
	t.Parallel()
	keyHash := preConwayTestKeyHash()
	other := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x24}, ed25519.SeedSize))
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
			tx := preConwayTx(t, era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				// A fee below the minimum (UTXO), a witness by a key
				// the input does not need, so the input's key is missing
				// (UTXOW), and a stake key deregistration nothing
				// registered (DELEGS).
				fee:    1,
				signer: other,
				extra: map[uint]any{
					4: []any{[]any{1, []any{0, keyHash.Bytes()}}},
				},
			})
			failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
			layers := make([]int, 0, len(failures))
			for _, failure := range failures {
				encoded, err := cbor.Encode(failure)
				require.NoError(t, err)
				var reencoded any
				_, err = cbor.Decode(encoded, &reencoded)
				require.NoError(t, err)
				layers = append(layers, preConwayDecodedLayer(t, era.id, failure))
			}
			require.Contains(t, layers, 1, "failures %v", failures)
			require.Contains(t, layers, 2, "failures %v", failures)
			require.Contains(t, layers, 3, "failures %v", failures)
			require.True(t, slices.IsSorted(layers), "layers %v of %v", layers, failures)
		})
	}
}

// preConwayDecodedLayer ranks a decoded failure as preConwayFailureLayer
// does: 1 DELEGS, 2 UTXOW, 3 UTXO.
func preConwayDecodedLayer(t *testing.T, eraID uint16, failure any) int {
	t.Helper()
	items := failure.([]any)
	if items[0] == uint64(preConwayLedgerDelegs) {
		return 1
	}
	if eraID == gledger.EraIdShelley || eraID == gledger.EraIdAllegra ||
		eraID == gledger.EraIdMary {
		if preConwayUtxowBody(t, failure)[0] == uint64(preConwayUtxowUtxoFailure) {
			return 3
		}
		return 2
	}
	if preConwayAlonzoUtxo(t, eraID, failure) != nil {
		return 3
	}
	return 2
}

// TestPreConwayMIRInsufficientGenesisSigsReachesClient checks an MIR
// certificate signed by fewer genesis delegates than the quorum, reported
// as MIRInsufficientGenesisSigsUTXOW with the delegate key hashes among
// the witnesses (Shelley/Rules/Utxow.hs,
// validateMIRInsufficientGenesisSigs).
func TestPreConwayMIRInsufficientGenesisSigsReachesClient(t *testing.T) {
	t.Parallel()
	keyHash := preConwayTestKeyHash()
	genesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x61}, 28))
	otherGenesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x62}, 28))
	otherDelegate := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x63}, 28))
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedgerBuilder(
				t, preConwayTestUtxo{in, 5_000_000},
			).WithGenesisDelegation(
				map[lcommon.Blake2b224]lcommon.Blake2b224{
					genesisKey:      keyHash,
					otherGenesisKey: otherDelegate,
				},
				2,
			).Build()
			tx := preConwayTx(t, era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				extra: map[uint]any{4: []any{[]any{6, []any{
					0, map[any]any{},
				}}}},
			})
			failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
			want := []any{5, []any{keyHash.Bytes()}}
			switch era.id {
			case gledger.EraIdAlonzo:
				want = []any{0, want}
			case gledger.EraIdBabbage:
				want = []any{1, []any{0, want}}
			}
			found := false
			for _, failure := range failures {
				body, ok := failure.([]any)
				if ok && body[0] == uint64(gledger.ApplyTxErrorUtxowFailure) &&
					preConwayEncoded(t, body[1]) == preConwayEncoded(t, want) {
					found = true
				}
			}
			require.True(t, found, "failures %v", failures)
		})
	}
}

// TestPreConwayBabbagePlutusV1TranslationReachesClient checks a Babbage
// PlutusV1 spend with a reference input, which the PlutusV1 context cannot
// show: UTXOS CollectErrors with BadTranslation ReferenceInputsNotSupported
// (Babbage/TxInfo.hs, BabbageContextError tag 6).
func TestPreConwayBabbagePlutusV1TranslationReachesClient(t *testing.T) {
	t.Parallel()
	era := preConwayEras()[4]
	collateral := preConwayTestInput(0xc1)
	tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{},
		func(spec *preConwayTxSpec) {
			spec.extra[18] = []any{
				[]any{collateral.TxId.Bytes(), collateral.OutputIndex},
			}
		})
	failures := preConwayReplyFailures(t, era, tx, ls, pp)
	collect := preConwayFind(failures, func(f any) []any {
		return preConwayUtxos(t, era.id, f)
	}, 1)
	require.NotNil(t, collect, "failures %v", failures)
	require.Equal(t,
		preConwayEncoded(t, []any{1, []any{
			[]any{3, []any{6, []any{preConwayTxInItem(collateral)}}},
		}}),
		preConwayEncoded(t, collect))
}

// TestPreConwayWrappedRejectionKeepsEveryCause checks a rejection whose
// failures arrive wrapped, as the mempool returns them: an Alonzo
// transaction with an extra redeemer and a missing witness datum reports
// both, though neither is a Conway failure.
func TestPreConwayWrappedRejectionKeepsEveryCause(t *testing.T) {
	t.Parallel()
	era := preConwayEras()[3]
	require.EqualValues(t, gledger.EraIdAlonzo, era.id)
	tx, ls, pp := preConwayPlutusTx(t, era, preConwayPlutusSpec{
		extraRedeemers: []uint64{0},
		noWitnessDatum: true,
	})
	failures := preConwayReplyFailures(t, era, tx, ls, pp)
	var tags []uint64
	for _, failure := range failures {
		if body := preConwayAlonzoUtxow(t, era.id, failure); len(body) > 0 {
			tags = append(tags, body[0].(uint64))
		}
	}
	// MissingRequiredDatums (2) and ExtraRedeemers (7).
	require.Subset(t, tags, []uint64{2, 7}, "failures %v", failures)
}

// TestPreConwayBabbageByronOutputTranslationReachesClient checks a Babbage
// script spend paying a Byron address, which neither the PlutusV1 nor the
// PlutusV2 context can show: UTXOS CollectErrors with BadTranslation
// ByronTxOutInContext for the output (Babbage/TxInfo.hs, transTxOutV1 and
// transTxOutV2, BabbageContextError tag 0, TxOutFromOutput).
func TestPreConwayBabbageByronOutputTranslationReachesClient(t *testing.T) {
	t.Parallel()
	testnetMagic := uint32(2)
	byronAddr, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x55}, lcommon.AddressHashSize),
		// A testnet address, so the output passes the UTXO network check.
		lcommon.ByronAddressAttributes{Network: &testnetMagic},
	)
	require.NoError(t, err)
	byronBytes, err := byronAddr.Bytes()
	require.NoError(t, err)
	era := preConwayEras()[4]
	require.EqualValues(t, gledger.EraIdBabbage, era.id)
	for _, language := range []uint{0, 1} {
		t.Run(fmt.Sprintf("PlutusV%d", language+1), func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{
				language: language,
			}, func(spec *preConwayTxSpec) {
				spec.outputs = func(fee uint64) []any {
					return []any{
						[]any{byronBytes, uint64(preConwayPlutusLocked) - fee},
					}
				}
			})
			failures := preConwayReplyFailures(t, era, tx, ls, pp)
			collect := preConwayFind(failures, func(f any) []any {
				return preConwayUtxos(t, era.id, f)
			}, 1)
			require.NotNil(t, collect, "failures %v", failures)
			require.Equal(t,
				preConwayEncoded(t, []any{1, []any{
					[]any{3, []any{0, []any{1, uint64(0)}}},
				}}),
				preConwayEncoded(t, collect))
		})
	}
}

// preConwaySyntheticV2Ledger reports that the PlutusV2 cost model is still
// the synthetic Babbage default, which the ledger does not have.
type preConwaySyntheticV2Ledger struct {
	*mockledger.MockLedgerState
}

func (preConwaySyntheticV2Ledger) SyntheticV2CostModelInEffect() bool {
	return true
}

// TestPreConwayBabbageSyntheticV2NoCostModelReachesClient checks a Babbage
// PlutusV2 spend while the PlutusV2 cost model is the synthetic default:
// UTXOS CollectErrors (1) with NoCostModel (2) for PlutusV2 (1)
// (Alonzo/Plutus/Context.hs, EncCBOR CollectError). Collection looks up a
// script's cost model before it builds the script context
// (Alonzo/Plutus/Evaluate.hs, apply), so a Byron output, which the PlutusV2
// context cannot show, still reports NoCostModel.
func TestPreConwayBabbageSyntheticV2NoCostModelReachesClient(t *testing.T) {
	t.Parallel()
	testnetMagic := uint32(2)
	byronAddr, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x55}, lcommon.AddressHashSize),
		lcommon.ByronAddressAttributes{Network: &testnetMagic},
	)
	require.NoError(t, err)
	byronBytes, err := byronAddr.Bytes()
	require.NoError(t, err)
	era := preConwayEras()[4]
	require.EqualValues(t, gledger.EraIdBabbage, era.id)
	for name, byron := range map[string]bool{
		"Shelley output": false,
		"Byron output":   true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{
				language: 1,
			}, func(spec *preConwayTxSpec) {
				if !byron {
					return
				}
				spec.outputs = func(fee uint64) []any {
					return []any{
						[]any{byronBytes, uint64(preConwayPlutusLocked) - fee},
					}
				}
			})
			mock, ok := ls.(*mockledger.MockLedgerState)
			require.True(t, ok)
			failures := preConwayReplyFailures(
				t, era, tx, preConwaySyntheticV2Ledger{mock}, pp,
			)
			collect := preConwayFind(failures, func(f any) []any {
				return preConwayUtxos(t, era.id, f)
			}, 1)
			require.NotNil(t, collect, "failures %v", failures)
			require.Equal(t,
				preConwayEncoded(t, []any{1, []any{[]any{2, uint64(1)}}}),
				preConwayEncoded(t, collect))
		})
	}
}

// TestPreConwayBabbageSyntheticV2PrecedesScriptFailure checks a Babbage
// PlutusV1 spend whose script fails, beside a PlutusV2 mint while the
// PlutusV2 cost model is the synthetic default. Collection of every script
// precedes evaluation (Alonzo/Plutus/Evaluate.hs,
// collectPlutusScriptsWithContext), so the node reports UTXOS
// CollectErrors (1) with NoCostModel (2) for PlutusV2 (1), not the script
// failure.
func TestPreConwayBabbageSyntheticV2PrecedesScriptFailure(t *testing.T) {
	t.Parallel()
	era := preConwayEras()[4]
	require.EqualValues(t, gledger.EraIdBabbage, era.id)
	// The mint policy is the failing script, as a PlutusV2 script.
	policy := lcommon.PlutusV2Script(preConwayPlutusScriptBytes(t, true)).Hash()
	asset := map[cbor.ByteString]map[cbor.ByteString]uint64{
		cbor.NewByteString(policy.Bytes()): {cbor.NewByteString([]byte("tok")): 1},
	}
	tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{
		fail: true,
		mint: true,
	}, func(spec *preConwayTxSpec) {
		spec.extra[9] = asset
		spec.outputs = func(fee uint64) []any {
			return []any{[]any{
				preConwayTestAddr(0),
				[]any{uint64(preConwayPlutusLocked) - fee, asset},
			}}
		}
	})
	mock, ok := ls.(*mockledger.MockLedgerState)
	require.True(t, ok)
	failures := preConwayReplyFailures(
		t, era, tx, preConwaySyntheticV2Ledger{mock}, pp,
	)
	collect := preConwayFind(failures, func(f any) []any {
		return preConwayUtxos(t, era.id, f)
	}, 1)
	require.NotNil(t, collect, "failures %v", failures)
	require.Equal(t,
		preConwayEncoded(t, []any{1, []any{[]any{2, uint64(1)}}}),
		preConwayEncoded(t, collect))
}

// TestPreConwayOutsideForecastReachesClient checks a script spend whose
// upper validity bound the ledger cannot convert to a time: UTXO
// OutsideForecast with that bound (Alonzo/Rules/Utxo.hs,
// validateOutsideForecast, tag 18; Babbage/Rules/Utxo.hs runs it too).
func TestPreConwayOutsideForecastReachesClient(t *testing.T) {
	t.Parallel()
	const ttl = preConwayTestSlot + 10_000
	for _, era := range preConwayEras()[3:] {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{
				horizon: preConwayTestSlot + 1_000,
			}, func(spec *preConwayTxSpec) {
				spec.extra[3] = uint64(ttl)
			})
			failures := preConwayReplyFailures(t, era, tx, ls, pp)
			forecast := preConwayFind(failures, func(f any) []any {
				return preConwayAlonzoUtxo(t, era.id, f)
			}, 18)
			require.NotNil(t, forecast, "failures %v", failures)
			require.Equal(t,
				preConwayEncoded(t, []any{18, uint64(ttl)}),
				preConwayEncoded(t, forecast))
		})
	}
}

// TestPreConwayShelleyToMaryTTLPastHorizonAccepted checks that Shelley,
// Allegra and Mary accept a validity bound the ledger cannot convert to a
// time: their UTXO rules compare slots only (Shelley/Rules/Utxo.hs,
// validateTimeToLive; Allegra/Rules/Utxo.hs,
// validateOutsideValidityIntervalUTxO), so no rejection exists to reply with.
func TestPreConwayShelleyToMaryTTLPastHorizonAccepted(t *testing.T) {
	t.Parallel()
	const horizon = preConwayTestSlot + 1_000
	for _, era := range preConwayEras()[:3] {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedgerBuilder(t, preConwayTestUtxo{in, 5_000_000}).
				WithSlotToTime(func(slot uint64) (time.Time, error) {
					if slot >= horizon {
						return time.Time{}, errors.New("slot past the forecast horizon")
					}
					return time.Unix(int64(slot), 0), nil // #nosec G115 -- test slots
				}).
				Build()
			tx := preConwayTx(t, era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				extra: map[uint]any{3: uint64(horizon + 10_000)},
			})
			require.NoError(t, era.validate(tx, preConwayTestSlot, ls, era.pparams()))
		})
	}
}

// TestPreConwayBabbageMixedLanguageTranslationReachesClient checks a
// Babbage transaction spending with a script of one Plutus language and
// minting with the other, paying a Byron address that both contexts reject,
// with a reference input only the PlutusV1 context rejects. The node
// reports only the first script, in getAlonzoScriptsNeeded order
// (Alonzo/UTxO.hs, spending before minting), whose context fails: once
// collectPlutusScriptsWithContext has a failure it skips the later scripts
// (Alonzo/Plutus/Evaluate.hs, merge).
func TestPreConwayBabbageMixedLanguageTranslationReachesClient(t *testing.T) {
	t.Parallel()
	testnetMagic := uint32(2)
	byronAddr, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x55}, lcommon.AddressHashSize),
		lcommon.ByronAddressAttributes{Network: &testnetMagic},
	)
	require.NoError(t, err)
	byronBytes, err := byronAddr.Bytes()
	require.NoError(t, err)
	era := preConwayEras()[4]
	require.EqualValues(t, gledger.EraIdBabbage, era.id)
	collateral := preConwayTestInput(0xc1)
	tests := map[string]struct {
		spendLanguage uint
		syntheticV2   bool
		want          []any
	}{
		// The PlutusV1 spend comes first: its context reports the
		// reference input.
		"PlutusV1 spend": {0, false, []any{3, []any{6, []any{preConwayTxInItem(collateral)}}}},
		// The PlutusV2 spend comes first: its context reports the Byron
		// output.
		"PlutusV2 spend": {1, false, []any{3, []any{0, []any{1, uint64(0)}}}},
		// With the synthetic PlutusV2 cost model, the PlutusV1 spend
		// still fails first, on its context.
		"PlutusV1 spend synthetic PlutusV2": {0, true, []any{3, []any{6, []any{preConwayTxInItem(collateral)}}}},
		// The PlutusV2 spend fails first, on its missing cost model,
		// which is looked up before its context is built.
		"PlutusV2 spend synthetic PlutusV2": {1, true, []any{2, uint64(1)}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, ls, pp := preConwayPlutusTxWith(t, era, preConwayPlutusSpec{
				language: test.spendLanguage,
				mint:     true,
			}, func(spec *preConwayTxSpec) {
				spec.extra[18] = []any{
					[]any{collateral.TxId.Bytes(), collateral.OutputIndex},
				}
				spec.outputs = func(fee uint64) []any {
					return []any{[]any{
						byronBytes,
						[]any{
							uint64(preConwayPlutusLocked) - fee,
							preConwayPlutusMintAsset(t, test.spendLanguage),
						},
					}}
				}
			})
			if test.syntheticV2 {
				mock, ok := ls.(*mockledger.MockLedgerState)
				require.True(t, ok)
				ls = preConwaySyntheticV2Ledger{mock}
			}
			failures := preConwayReplyFailures(t, era, tx, ls, pp)
			collect := preConwayFind(failures, func(f any) []any {
				return preConwayUtxos(t, era.id, f)
			}, 1)
			require.NotNil(t, collect, "failures %v", failures)
			require.Equal(t,
				preConwayEncoded(t, []any{1, []any{test.want}}),
				preConwayEncoded(t, collect))
		})
	}
}

// preConwayMIRLedger adds to a mock ledger the epoch boundary and the
// instantaneous rewards state the DELEG MIR checks read, with no rewards
// pending.
type preConwayMIRLedger struct {
	*mockledger.MockLedgerState
	nextEpoch, window uint64
}

func (l preConwayMIRLedger) NextEpochFirstSlot(uint64) (uint64, error) {
	return l.nextEpoch, nil
}

func (l preConwayMIRLedger) StabilityWindow() (uint64, error) {
	return l.window, nil
}

func (preConwayMIRLedger) InstantaneousRewardsTotal(uint) (*big.Int, error) {
	return new(big.Int), nil
}

func (preConwayMIRLedger) InstantaneousPotTransfer(uint) (*big.Int, error) {
	return new(big.Int), nil
}

func (preConwayMIRLedger) PendingInstantaneousRewards(
	uint,
	lcommon.Credential,
) (*big.Int, error) {
	return nil, nil
}

// TestPreConwayMIRCertificateFailuresReachClient checks the DELEG failures
// of a reserves MIR certificate (Shelley/Rules/Deleg.hs, delegTransition
// and checkSlotNotTooLate; EncCBOR ShelleyDelegPredFailure). The reserves
// hold 100 lovelace; a transfer and a negative delta are allowed from
// protocol version 5 (hardforkAlonzoAllowMIRTransfer).
func TestPreConwayMIRCertificateFailuresReachClient(t *testing.T) {
	t.Parallel()
	keyHash := preConwayTestKeyHash()
	genesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x61}, 28))
	cred, err := cbor.Encode([]any{0, bytes.Repeat([]byte{0x71}, 28)})
	require.NoError(t, err)
	rewards := func(delta int64) cbor.RawMessage {
		amount, err := cbor.Encode(delta)
		require.NoError(t, err)
		return slices.Concat([]byte{0xa1}, cred, amount)
	}
	reserves := uint64(0)
	tests := []struct {
		name      string
		target    any
		nextEpoch uint64
		// want is the DELEG failure up to Mary, then from Alonzo.
		want, wantAlonzo []any
	}{
		{
			// The slot is at the cutoff, 6000 - 1000.
			name:      "too late in epoch",
			target:    rewards(1),
			nextEpoch: preConwayTestSlot + 1_000,
			want:      []any{8, []any{uint64(preConwayTestSlot), uint64(preConwayTestSlot)}},
		},
		{
			name:   "rewards exceed the pot",
			target: rewards(1_000),
			want:   []any{7, reserves, []any{uint64(1_000), uint64(100)}},
		},
		{
			name:       "negative delta",
			target:     rewards(-5),
			want:       []any{12},
			wantAlonzo: []any{14},
		},
		{
			name:       "transfer to treasury",
			target:     uint64(1_000),
			want:       []any{11},
			wantAlonzo: []any{13, reserves, []any{uint64(1_000), uint64(100)}},
		},
	}
	for _, era := range preConwayEras() {
		for _, test := range tests {
			t.Run(era.name+"/"+test.name, func(t *testing.T) {
				t.Parallel()
				in := preConwayTestInput(0x01)
				nextEpoch := test.nextEpoch
				if nextEpoch == 0 {
					nextEpoch = 100_000
				}
				ls := preConwayMIRLedger{
					MockLedgerState: preConwayTestLedgerBuilder(
						t, preConwayTestUtxo{in, 5_000_000},
					).WithGenesisDelegation(
						map[lcommon.Blake2b224]lcommon.Blake2b224{genesisKey: keyHash},
						1,
					).WithAdaPots(lcommon.AdaPots{Reserves: 100, Treasury: 100}).Build(),
					nextEpoch: nextEpoch,
					window:    1_000,
				}
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{in},
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 5_000_000-fee)}
					},
					extra: map[uint]any{4: []any{[]any{6, []any{
						reserves, test.target,
					}}}},
				})
				failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
				body := test.want
				if test.wantAlonzo != nil && era.id >= gledger.EraIdAlonzo {
					body = test.wantAlonzo
				}
				want := preConwayEncoded(t, []any{1, []any{1, []any{1, body}}})
				found := false
				for _, failure := range failures {
					if preConwayEncoded(t, failure) == want {
						found = true
					}
				}
				require.True(t, found, "failures %v", failures)
			})
		}
	}
}

// preConwayPPUPLedger adds to a mock ledger the genesis delegation map the
// PPUP rule reads its genesis keys from.
type preConwayPPUPLedger struct {
	*mockledger.MockLedgerState
	delegations []lcommon.GenesisDelegation
}

func (l preConwayPPUPLedger) CurrentGenesisDelegations(
	uint64,
) ([]lcommon.GenesisDelegation, error) {
	return l.delegations, nil
}

func (preConwayPPUPLedger) FutureGenesisDelegations(
	uint64,
) ([]lcommon.GenesisDelegation, error) {
	return nil, nil
}

// preConwayPpup returns the PPUP failure in an UpdateFailure, or nil.
func preConwayPpup(t *testing.T, eraID uint16, failure any) []any {
	t.Helper()
	outer, ok := failure.([]any)
	if !ok || outer[0] != uint64(gledger.ApplyTxErrorUtxowFailure) {
		return nil
	}
	var update []any
	if eraID >= gledger.EraIdAlonzo {
		update = preConwayUtxos(t, eraID, failure)
	} else if body := preConwayUtxowBody(t, failure); body[0] == uint64(4) {
		update, _ = body[1].([]any)
	}
	if len(update) != 2 || update[0] != uint64(map[bool]int{true: 2, false: 7}[eraID >= gledger.EraIdAlonzo]) {
		return nil
	}
	ppup, _ := update[1].([]any)
	return ppup
}

// TestPreConwayUpdateProposalFailuresReachClient checks a protocol
// parameter update: the PPUP rule reports a proposer outside the genesis
// delegation map, then the first proposed protocol version that cannot
// follow the current one, then a wrong target epoch, each as its own
// failure (Shelley/Rules/Ppup.hs, ppupTransitionNonEmpty), and UTXOW
// reports the genesis delegate witnesses the proposal lacks (Shelley/UTxO.hs,
// witsVKeyNeededGenDelegs).
func TestPreConwayUpdateProposalFailuresReachClient(t *testing.T) {
	t.Parallel()
	genesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x61}, 28))
	outsider := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x62}, 28))
	delegate := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x63}, 28))
	const currentEpoch = 10
	update := func(target uint64, proposals map[lcommon.Blake2b224]map[uint]any) []any {
		props := map[cbor.ByteString]map[uint]any{}
		for key, proposal := range proposals {
			props[cbor.NewByteString(key.Bytes())] = proposal
		}
		return []any{props, target}
	}
	tests := []struct {
		name   string
		update []any
		// ppup are the PPUP failures, in reply order.
		ppup []any
		// missing are the key hashes UTXOW reports missing witnesses for.
		missing []any
		// signer replaces the key that signs the transaction.
		signer ed25519.PrivateKey
	}{
		{
			name: "outsider, version and epoch",
			update: update(currentEpoch+5, map[lcommon.Blake2b224]map[uint]any{
				outsider: {14: []any{uint64(100), uint64(0)}},
			}),
			ppup: []any{
				[]any{0, []any{
					[]any{outsider.Bytes()},
					[]any{genesisKey.Bytes()},
				}},
				[]any{2, []any{uint64(100), uint64(0)}},
				[]any{1, uint64(currentEpoch), uint64(currentEpoch + 5), 0},
			},
		},
		{
			name: "unsigned genesis delegate",
			update: update(currentEpoch, map[lcommon.Blake2b224]map[uint]any{
				genesisKey: {0: uint64(44)},
			}),
			missing: []any{delegate.Bytes()},
		},
		{
			// The payment key's hash sorts after the delegate's, and the
			// delegate appears once.
			name: "unsigned genesis delegate and payment key",
			update: update(currentEpoch, map[lcommon.Blake2b224]map[uint]any{
				genesisKey: {0: uint64(44)},
			}),
			missing: []any{delegate.Bytes(), preConwayTestKeyHash().Bytes()},
			signer: ed25519.NewKeyFromSeed(
				bytes.Repeat([]byte{0x45}, ed25519.SeedSize),
			),
		},
	}
	for _, era := range preConwayEras() {
		for _, test := range tests {
			t.Run(era.name+"/"+test.name, func(t *testing.T) {
				t.Parallel()
				in := preConwayTestInput(0x01)
				ls := preConwayPPUPLedger{
					MockLedgerState: preConwayTestLedgerBuilder(
						t, preConwayTestUtxo{in, 5_000_000},
					).WithGenesisDelegation(
						map[lcommon.Blake2b224]lcommon.Blake2b224{genesisKey: delegate},
						1,
					).WithProtocolParameterUpdateWindow(
						func(uint64) (uint64, uint64, error) {
							return currentEpoch, preConwayTestSlot + 1_000, nil
						},
					).Build(),
					delegations: []lcommon.GenesisDelegation{{
						GenesisKeyHash:  genesisKey,
						DelegateKeyHash: delegate,
					}},
				}
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{in},
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 5_000_000-fee)}
					},
					extra:  map[uint]any{6: test.update},
					signer: test.signer,
				})
				failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
				var ppup []any
				for _, failure := range failures {
					if body := preConwayPpup(t, era.id, failure); body != nil {
						ppup = append(ppup, body)
					}
				}
				require.Equal(t,
					preConwayEncoded(t, test.ppup),
					preConwayEncoded(t, ppup),
					"failures %v", failures)
				var missing []any
				for _, failure := range failures {
					body := preConwayUtxowBody(t, failure)
					if era.id >= gledger.EraIdAlonzo {
						body = preConwayAlonzoUtxow(t, era.id, failure)
						if len(body) == 2 && body[0] == uint64(0) {
							body, _ = body[1].([]any)
						}
					}
					if len(body) == 2 && body[0] == uint64(1) {
						missing, _ = body[1].([]any)
					}
				}
				require.Equal(t,
					preConwayEncoded(t, test.missing),
					preConwayEncoded(t, missing),
					"failures %v", failures)
			})
		}
	}
}

// TestPreConwayUnbalancedTokensReachClient checks a transaction whose
// lovelace balances but whose tokens do not: UTXO ValueNotConservedUTxO
// carries both complete values (Shelley/Rules/Utxo.hs,
// validateValueNotConservedUTxO; Mary/UTxO.hs, getConsumedMaryValue).
func TestPreConwayUnbalancedTokensReachClient(t *testing.T) {
	t.Parallel()
	const coin = uint64(10_000_000)
	policy := cbor.NewByteString(bytes.Repeat([]byte{0x71}, lcommon.Blake2b224Size))
	tokens := func(amount uint64) map[cbor.ByteString]map[cbor.ByteString]uint64 {
		return map[cbor.ByteString]map[cbor.ByteString]uint64{
			policy: {cbor.NewByteString([]byte("tok")): amount},
		}
	}
	input := preConwayTestInput(0xa1)
	raw, err := cbor.Encode([]any{preConwayTestAddr(0), []any{coin, tokens(2)}})
	require.NoError(t, err)
	out, err := mary.NewMaryTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	// A shortfall leaves the lovelace unbalanced as well.
	for _, shortfall := range []uint64{0, 1} {
		for _, era := range preConwayEras()[2:] {
			t.Run(fmt.Sprintf("%s/shortfall %d", era.name, shortfall), func(t *testing.T) {
				t.Parallel()
				ls := mockledger.NewLedgerStateBuilder().
					WithNetworkId(0).
					WithUtxos([]lcommon.Utxo{{Id: input, Output: out}}).
					Build()
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{input},
					outputs: func(fee uint64) []any {
						return []any{[]any{
							preConwayTestAddr(0),
							[]any{coin - fee - shortfall, tokens(1)},
						}}
					},
				})
				failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
				value := preConwayFind(failures, func(f any) []any {
					if era.id != gledger.EraIdMary {
						return preConwayAlonzoUtxo(t, era.id, f)
					}
					body := preConwayUtxowBody(t, f)
					if body[0] != uint64(preConwayUtxowUtxoFailure) {
						return nil
					}
					utxo, _ := body[1].([]any)
					return utxo
				}, preConwayUtxoValueNotConserved)
				require.NotNil(t, value, "failures %v", failures)
				require.Equal(t,
					preConwayEncoded(t, []any{
						preConwayUtxoValueNotConserved,
						[]any{[]any{coin, tokens(2)}, []any{coin - shortfall, tokens(1)}},
					}),
					preConwayEncoded(t, value))
			})
		}
	}
}

// TestPreConwayCertificateWitnessesReachClient checks UTXOW
// MissingVKeyWitnessesUTXOW for a transaction signed only by a genesis
// delegate: a MIR certificate needs no witness and a genesis key delegation
// certificate needs the genesis key's (Shelley/TxCert.hs,
// getVKeyWitnessShelleyTxCert), so the payment key is missing beside it.
func TestPreConwayCertificateWitnessesReachClient(t *testing.T) {
	t.Parallel()
	signer := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x44}, ed25519.SeedSize))
	delegate := lcommon.Blake2b224Hash(signer.Public().(ed25519.PublicKey))
	payment := preConwayTestKeyHash()
	genesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x61}, 28))
	tests := map[string]struct {
		cert    []any
		missing []lcommon.Blake2b224
	}{
		"MIR": {
			cert:    []any{6, []any{0, map[any]any{}}},
			missing: []lcommon.Blake2b224{payment},
		},
		"genesis key delegation": {
			cert: []any{
				5,
				genesisKey.Bytes(),
				bytes.Repeat([]byte{0x64}, 28),
				bytes.Repeat([]byte{0x65}, 32),
			},
			missing: []lcommon.Blake2b224{payment, genesisKey},
		},
	}
	for name, test := range tests {
		for _, era := range preConwayEras() {
			t.Run(name+"/"+era.name, func(t *testing.T) {
				t.Parallel()
				in := preConwayTestInput(0x01)
				ls := preConwayMIRLedger{
					MockLedgerState: preConwayTestLedgerBuilder(
						t, preConwayTestUtxo{in, 5_000_000},
					).WithGenesisDelegation(
						map[lcommon.Blake2b224]lcommon.Blake2b224{genesisKey: delegate},
						1,
					).Build(),
					nextEpoch: preConwayTestSlot + 100_000,
					window:    10,
				}
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{in},
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 5_000_000-fee)}
					},
					extra:  map[uint]any{4: []any{test.cert}},
					signer: signer,
				})
				failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
				// The set is in ascending byte order.
				hashes := slices.Clone(test.missing)
				slices.SortFunc(hashes, func(a, b lcommon.Blake2b224) int {
					return bytes.Compare(a[:], b[:])
				})
				missing := make([]any, 0, len(hashes))
				for _, hash := range hashes {
					missing = append(missing, hash.Bytes())
				}
				want := []any{1, missing}
				switch era.id {
				case gledger.EraIdAlonzo:
					want = []any{0, want}
				case gledger.EraIdBabbage:
					want = []any{1, []any{0, want}}
				}
				found := false
				for _, failure := range failures {
					body, ok := failure.([]any)
					if ok && body[0] == uint64(gledger.ApplyTxErrorUtxowFailure) &&
						preConwayEncoded(t, body[1]) == preConwayEncoded(t, want) {
						found = true
					}
				}
				require.True(t, found, "failures %v", failures)
			})
		}
	}
}

// TestPreConwayUnencodableSiblingKeepsReply checks that a failure whose
// data is outside the wire domain leaves its encodable siblings in the
// reply: an empty input set beside a produced value above the 64-bit coin
// range still replies InputSetEmptyUTxO.
func TestPreConwayUnencodableSiblingKeepsReply(t *testing.T) {
	t.Parallel()
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			ls := preConwayTestLedger(t)
			tx := preConwayTx(t, era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{},
				outputs: func(uint64) []any {
					return []any{
						preConwayTestOutput(0, math.MaxUint64),
						preConwayTestOutput(0, math.MaxUint64),
					}
				},
				fee: 200_000,
			})
			failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
			empty := preConwayFind(failures, func(f any) []any {
				if era.id >= gledger.EraIdAlonzo {
					return preConwayAlonzoUtxo(t, era.id, f)
				}
				body := preConwayUtxowBody(t, f)
				if body[0] != uint64(preConwayUtxowUtxoFailure) {
					return nil
				}
				utxo, _ := body[1].([]any)
				return utxo
			}, preConwayUtxoInputSetEmpty)
			require.NotNil(t, empty, "failures %v", failures)
		})
	}
}

// TestPreConwayUnresolvedDelegatesKeepWitnessReply checks that an update
// proposal whose genesis delegates the ledger state cannot resolve still
// replies the missing witnesses that can be derived, here the payment key.
func TestPreConwayUnresolvedDelegatesKeepWitnessReply(t *testing.T) {
	t.Parallel()
	genesisKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x61}, 28))
	signer := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x46}, ed25519.SeedSize))
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			in := preConwayTestInput(0x01)
			ls := preConwayTestLedger(t, preConwayTestUtxo{in, 5_000_000})
			tx := preConwayTx(t, era, preConwayTxSpec{
				inputs: []shelley.ShelleyTransactionInput{in},
				outputs: func(fee uint64) []any {
					return []any{preConwayTestOutput(0, 5_000_000-fee)}
				},
				extra: map[uint]any{6: []any{
					map[cbor.ByteString]map[uint]any{
						cbor.NewByteString(genesisKey.Bytes()): {0: uint64(44)},
					},
					uint64(10),
				}},
				signer: signer,
			})
			failures := preConwayReplyFailures(t, era, tx, ls, era.pparams())
			var missing []any
			for _, failure := range failures {
				body := preConwayUtxowBody(t, failure)
				if era.id >= gledger.EraIdAlonzo {
					body = preConwayAlonzoUtxow(t, era.id, failure)
					if len(body) == 2 && body[0] == uint64(0) {
						body, _ = body[1].([]any)
					}
				}
				if len(body) == 2 && body[0] == uint64(1) {
					missing, _ = body[1].([]any)
				}
			}
			require.Equal(t,
				preConwayEncoded(t, []any{preConwayTestKeyHash().Bytes()}),
				preConwayEncoded(t, missing),
				"failures %v", failures)
		})
	}
}
