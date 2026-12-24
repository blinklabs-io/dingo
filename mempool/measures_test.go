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
	"bytes"
	"context"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

// scriptRefValidator accepts every transaction and resolves confirmed
// outputs, some carrying a reference script, from a table.
type scriptRefValidator struct {
	*mockValidator
	confirmed map[utxoref.Key][]byte
	calls     atomic.Int64
}

func (v *scriptRefValidator) UtxosByRefs(
	refs []models.UtxoId,
) ([]models.Utxo, error) {
	v.calls.Add(1)
	var ret []models.Utxo
	for _, ref := range refs {
		raw, ok := v.confirmed[utxoref.Key{
			TxId:  lcommon.NewBlake2b256(ref.Hash),
			Index: ref.Idx,
		}]
		if ok {
			ret = append(ret, models.Utxo{
				TxId: ref.Hash, OutputIdx: ref.Idx, Cbor: raw,
			})
		}
	}
	return ret, nil
}

func measuresTestOutput(
	t *testing.T,
	seed byte,
	script []byte,
) babbage.BabbageTransactionOutput {
	t.Helper()
	out := indexTxOutput(indexTestAddress(t, seed), 2_000_000)
	if script != nil {
		out.TxOutScriptRef = &lcommon.ScriptRef{
			Type:   lcommon.ScriptRefTypePlutusV3,
			Script: lcommon.PlutusV3Script(script),
		}
	}
	return out
}

func (v *scriptRefValidator) confirm(
	t *testing.T,
	in indexTxInput,
	out babbage.BabbageTransactionOutput,
) {
	t.Helper()
	raw, err := cbor.Encode(out)
	require.NoError(t, err)
	v.confirmed[utxoref.Key{
		TxId:  lcommon.NewBlake2b256(in.hash[:]),
		Index: in.index,
	}] = raw
}

func measuresTestInputs(
	t *testing.T,
	ins []indexTxInput,
) []shelley.ShelleyTransactionInput {
	t.Helper()
	ret := make([]shelley.ShelleyTransactionInput, 0, len(ins))
	for _, in := range ins {
		ret = append(ret, shelleyInput(t, in))
	}
	return ret
}

type measuresTxSpec struct {
	inputs          []indexTxInput
	referenceInputs []indexTxInput
	outputs         []babbage.BabbageTransactionOutput
	exUnits         []lcommon.ExUnits
}

func buildMeasuresConwayTx(
	t *testing.T,
	spec measuresTxSpec,
) ([]byte, gledger.Transaction) {
	t.Helper()
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				measuresTestInputs(t, spec.inputs),
			),
			TxOutputs: spec.outputs,
			TxFee:     1,
		},
		TxIsValid: true,
	}
	if len(spec.referenceInputs) > 0 {
		tx.Body.TxReferenceInputs = cbor.NewSetType(
			measuresTestInputs(t, spec.referenceInputs), false,
		)
	}
	if len(spec.exUnits) > 0 {
		redeemers := make(
			map[lcommon.RedeemerKey]lcommon.RedeemerValue,
			len(spec.exUnits),
		)
		for i, units := range spec.exUnits {
			redeemers[lcommon.RedeemerKey{
				Tag:   lcommon.RedeemerTagSpend,
				Index: uint32(i), // #nosec G115 -- test fixture index
			}] = lcommon.RedeemerValue{
				Data:    lcommon.Datum{Data: data.NewConstr(0)},
				ExUnits: units,
			}
		}
		tx.WitnessSet.WsRedeemers = conway.ConwayRedeemers{
			Redeemers: redeemers,
		}
	}
	raw, err := cbor.Encode(tx)
	require.NoError(t, err)
	decoded, err := gledger.NewTransactionFromCbor(
		uint(conway.EraIdConway), raw,
	)
	require.NoError(t, err)
	return raw, decoded
}

func pooledMeasures(t *testing.T, m *Mempool, hash string) MempoolTransaction {
	t.Helper()
	tx, ok := m.GetTransaction(hash)
	require.True(t, ok, "transaction %s is pooled", hash)
	return tx
}

// TestAdmissionRecordsTransactionMeasures proves admission records the
// execution units a transaction's redeemers declare and the size of the
// reference scripts at its inputs and reference inputs, as the ledger's
// txNonDistinctRefScriptsSize counts them: confirmed outputs and pool
// outputs both count, an input that is also a reference input counts once,
// and two inputs holding the same script count it twice. The confirmed
// outputs are read in the one lookup admission already makes.
func TestAdmissionRecordsTransactionMeasures(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		v := &scriptRefValidator{
			mockValidator: newMockValidator(),
			confirmed:     make(map[utxoref.Key][]byte),
		}
		m := newIndexTestPool(t, v, useDAG, nil)

		scriptA := bytes.Repeat([]byte{0xa1}, 300)
		scriptB := bytes.Repeat([]byte{0xb2}, 70)
		scriptC := bytes.Repeat([]byte{0xc3}, 1_000)
		spent := indexTxInput{hash: [32]byte{1}, index: 0}
		plain := indexTxInput{hash: [32]byte{1}, index: 1}
		sameScript := indexTxInput{hash: [32]byte{2}, index: 0}
		referenced := indexTxInput{hash: [32]byte{3}, index: 4}
		v.confirm(t, spent, measuresTestOutput(t, 1, scriptA))
		v.confirm(t, plain, measuresTestOutput(t, 2, nil))
		v.confirm(t, sameScript, measuresTestOutput(t, 3, scriptA))
		v.confirm(t, referenced, measuresTestOutput(t, 4, scriptB))
		parentFunding := indexTxInput{hash: [32]byte{4}, index: 0}
		v.confirm(t, parentFunding, measuresTestOutput(t, 5, nil))

		parentRaw, parent := buildMeasuresConwayTx(t, measuresTxSpec{
			inputs: []indexTxInput{parentFunding},
			outputs: []babbage.BabbageTransactionOutput{
				measuresTestOutput(t, 6, scriptC),
			},
		})
		require.NoError(t, m.AddTransaction(
			context.Background(), uint(conway.EraIdConway), parentRaw,
		))
		parentOutput := indexTxInput{index: 0}
		copy(parentOutput.hash[:], parent.Hash().Bytes())

		callsBefore := v.calls.Load()
		childRaw, child := buildMeasuresConwayTx(t, measuresTxSpec{
			inputs: []indexTxInput{spent, plain, sameScript},
			referenceInputs: []indexTxInput{
				spent, referenced, parentOutput,
			},
			outputs: []babbage.BabbageTransactionOutput{
				measuresTestOutput(t, 7, nil),
			},
			exUnits: []lcommon.ExUnits{
				{Memory: 1_250, Steps: 900_000},
				{Memory: 4_000, Steps: 2_100_000},
			},
		})
		require.NoError(t, m.AddTransaction(
			context.Background(), uint(conway.EraIdConway), childRaw,
		))
		require.Equal(t, callsBefore+1, v.calls.Load(),
			"one confirmed-output lookup per admission")

		got := pooledMeasures(t, m, child.Hash().String())
		require.Equal(t, uint64(5_250), got.ExUnitsMemory)
		require.Equal(t, uint64(3_000_000), got.ExUnitsSteps)
		require.Equal(t,
			uint64(len(scriptA)+len(scriptA)+len(scriptB)+len(scriptC)),
			got.ReferenceScriptsBytes,
		)

		gotParent := pooledMeasures(t, m, parent.Hash().String())
		require.Zero(t, gotParent.ExUnitsMemory)
		require.Zero(t, gotParent.ExUnitsSteps)
		require.Zero(t, gotParent.ReferenceScriptsBytes,
			"a script the transaction creates is not one it references")

		var inSnapshot bool
		for _, tx := range m.Transactions() {
			if tx.Hash == child.Hash().String() {
				inSnapshot = true
				require.Equal(t, got.ReferenceScriptsBytes,
					tx.ReferenceScriptsBytes,
					"snapshots carry the measures")
			}
		}
		require.True(t, inSnapshot, "child appears in snapshots")
	})
}

// TestAdmissionLeavesBabbageReferenceScriptsUnmeasured proves a Babbage
// transaction is not measured in reference-script bytes: the reference
// mempool measures them from Conway on.
func TestAdmissionLeavesBabbageReferenceScriptsUnmeasured(t *testing.T) {
	t.Parallel()
	v := &scriptRefValidator{
		mockValidator: newMockValidator(),
		confirmed:     make(map[utxoref.Key][]byte),
	}
	m := newIndexTestPool(t, v, false, nil)
	referenced := indexTxInput{hash: [32]byte{9}, index: 0}
	v.confirm(t, referenced, measuresTestOutput(
		t, 1, bytes.Repeat([]byte{0xd4}, 64),
	))
	funding := indexTxInput{hash: [32]byte{8}, index: 0}
	v.confirm(t, funding, measuresTestOutput(t, 2, nil))
	tx := &babbage.BabbageTransaction{
		Body: babbage.BabbageTransactionBody{
			TxInputs: shelley.NewShelleyTransactionInputSet(
				measuresTestInputs(t, []indexTxInput{funding}),
			),
			TxOutputs: []babbage.BabbageTransactionOutput{
				measuresTestOutput(t, 3, nil),
			},
			TxFee: 1,
			TxReferenceInputs: cbor.NewSetType(
				measuresTestInputs(t, []indexTxInput{referenced}), false,
			),
		},
		TxIsValid: true,
	}
	raw, err := cbor.Encode(tx)
	require.NoError(t, err)
	decoded, err := gledger.NewTransactionFromCbor(
		uint(babbage.EraIdBabbage), raw,
	)
	require.NoError(t, err)
	require.NoError(t, m.AddTransaction(
		context.Background(), uint(babbage.EraIdBabbage), raw,
	))
	got := pooledMeasures(t, m, decoded.Hash().String())
	require.Zero(t, got.ReferenceScriptsBytes)
}
