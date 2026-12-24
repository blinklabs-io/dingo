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

package blockfrost

import (
	"bytes"
	"context"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// utxosTestOutput is a key-hash output of amount lovelace.
func utxosTestOutput(amount uint64) babbage.BabbageTransactionOutput {
	addressBytes := make([]byte, 1+lcommon.AddressHashSize)
	addressBytes[0] = lcommon.AddressTypeKeyNone << 4
	address, _ := lcommon.NewAddressFromBytes(addressBytes)
	return babbage.BabbageTransactionOutput{
		OutputAddress: address,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: amount},
	}
}

// storeUtxosTestTx stores the block holding tx and tx's row with outputs, and
// a transaction row for spender, and returns the stored transaction.
func storeUtxosTestTx(
	t *testing.T,
	adapter *NodeAdapter,
	raw sqlExecer,
	tx lcommon.Transaction,
	outputs []models.Utxo,
	collateralReturn *models.Utxo,
	spender []byte,
) *models.Transaction {
	t.Helper()
	block, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(uint8(conway.EraIdConway)),
	).
		WithBlockNumber(1).
		WithSlot(100).
		WithTransactions(tx).
		Build()
	require.NoError(t, err)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash:     block.Hash().Bytes(),
		PrevHash: block.PrevHash().Bytes(),
		Slot:     block.SlotNumber(),
		Number:   block.BlockNumber(),
		ID:       block.BlockNumber() + database.BlockInitialIndex,
		Type:     uint(block.Type()),
		Cbor:     block.Cbor(),
	}, nil))
	setIndexedThrough(t, adapter, block)
	decoded := block.Transactions()[0]
	hash := decoded.Hash().Bytes()
	for i := range outputs {
		outputs[i].TxId = hash
	}
	if collateralReturn != nil {
		collateralReturn.TxId = hash
	}
	stored := &models.Transaction{
		Hash:             hash,
		BlockHash:        block.Hash().Bytes(),
		Slot:             block.SlotNumber(),
		Type:             int(decoded.Type()),
		Valid:            decoded.IsValid(),
		Outputs:          outputs,
		CollateralReturn: collateralReturn,
	}
	insertAdapterTransaction(t, raw, stored)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash:      spender,
		BlockHash: fill32(0x78),
		Slot:      200,
		Valid:     true,
	})
	return stored
}

// markUtxosTestSpent records the output selected by where (with its args) as
// spent by spender at slot 200, as applying spender's block does.
func markUtxosTestSpent(
	t *testing.T,
	raw sqlExecer,
	spender []byte,
	where string,
	args ...any,
) {
	t.Helper()
	result, err := raw.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
		 SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), 200
		 FROM utxo WHERE `+where,
		append([]any{spender}, args...)...,
	)
	require.NoError(t, err)
	n, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

// An output a later transaction spent names that transaction; an unspent one
// names none.
func TestNodeAdapterTransactionUTXOsConsumedByTx(t *testing.T) {
	t.Parallel()
	adapter, raw, _ := newSlotTimeDBBackedAdapter(t)
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{
				utxosTestOutput(1_000_000), utxosTestOutput(2_000_000),
			},
			TxFee: 1,
		},
		TxIsValid: true,
	}
	spender := fill32(0x77)
	stored := storeUtxosTestTx(t, adapter, raw, tx, []models.Utxo{
		{OutputIdx: 0, AddedSlot: 100, Amount: 1_000_000},
		{OutputIdx: 1, AddedSlot: 100, Amount: 2_000_000},
	}, nil, spender)
	markUtxosTestSpent(
		t, raw, spender, "tx_id = ? AND output_idx = 0", stored.ID,
	)

	got, err := adapter.TransactionUTXOs(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Len(t, got.Outputs, 2)
	require.NotNil(t, got.Outputs[0].ConsumedByTx)
	require.Equal(t, hex.EncodeToString(spender), *got.Outputs[0].ConsumedByTx)
	require.Nil(t, got.Outputs[1].ConsumedByTx)
}

// A phase-2 invalid transaction's collateral return is the one output it
// creates: it is listed as a regular output with the transaction that spent
// it, as live Blockfrost lists Preview 842a18e8...85cc output 1.
func TestNodeAdapterTransactionUTXOsCollateralReturnConsumedByTx(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, _ := newSlotTimeDBBackedAdapter(t)
	collateralReturn := utxosTestOutput(3_000_000)
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{
				utxosTestOutput(1_000_000),
			},
			TxCollateralReturn: &collateralReturn,
			TxFee:              1,
		},
		TxIsValid: false,
	}
	spender := fill32(0x77)
	stored := storeUtxosTestTx(t, adapter, raw, tx, nil, &models.Utxo{
		OutputIdx: 1, AddedSlot: 100, Amount: 3_000_000,
	}, spender)
	require.False(t, stored.Valid)
	markUtxosTestSpent(
		t, raw, spender, "collateral_return_for_tx_id = ?", stored.ID,
	)

	got, err := adapter.TransactionUTXOs(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Len(t, got.Outputs, 1)
	require.False(t, got.Outputs[0].Collateral)
	require.Equal(t, uint32(1), got.Outputs[0].OutputIndex)
	require.NotNil(t, got.Outputs[0].ConsumedByTx)
	require.Equal(t, hex.EncodeToString(spender), *got.Outputs[0].ConsumedByTx)
}

// Preview transaction 5d438cce...a71b: Blockfrost lists its reference
// inputs, then its spent inputs, then its collateral, each by output
// reference.
func TestTransactionUTXOInputsBlockfrostOrder(t *testing.T) {
	t.Parallel()
	ref := func(txHash string, index uint32) models.Utxo {
		id, err := hex.DecodeString(txHash)
		require.NoError(t, err)
		return models.Utxo{TxId: id, OutputIdx: index}
	}
	tx := &models.Transaction{
		Inputs: []models.Utxo{
			ref("8db8f6df0785f8aec08440b5a8779ff9f97ed507b9ac9955bb33c240c76d6e5f", 11),
			ref("146b8f67a0563dff1a2cf5130cc4158f4963cbc90f22d8d631841a87774d252a", 0),
		},
		Collateral: []models.Utxo{
			ref("d52faf145379b5eb0e5bcb648fd22aa8877c08e0999badb774a5d8e11572e375", 11),
		},
		ReferenceInputs: []models.Utxo{
			ref("d916fdc77c327d1e28b81cb7dc1d381c0799697d24cadf9d334880a12fd602b6", 0),
			ref("52fa590cddde104fc9f61f640410fb54ac2a79a2d8c7469089591da45868cd73", 0),
		},
	}
	type entry struct {
		txHash     string
		index      uint32
		collateral bool
		reference  bool
	}
	expected := []entry{
		{"52fa590cddde104fc9f61f640410fb54ac2a79a2d8c7469089591da45868cd73", 0, false, true},
		{"d916fdc77c327d1e28b81cb7dc1d381c0799697d24cadf9d334880a12fd602b6", 0, false, true},
		{"146b8f67a0563dff1a2cf5130cc4158f4963cbc90f22d8d631841a87774d252a", 0, false, false},
		{"8db8f6df0785f8aec08440b5a8779ff9f97ed507b9ac9955bb33c240c76d6e5f", 11, false, false},
		{"d52faf145379b5eb0e5bcb648fd22aa8877c08e0999badb774a5d8e11572e375", 11, true, false},
	}
	got := make([]entry, 0, len(expected))
	for _, item := range transactionUTXOInputs(tx) {
		got = append(got, entry{
			txHash:     hex.EncodeToString(item.utxo.TxId),
			index:      item.utxo.OutputIdx,
			collateral: item.collateral,
			reference:  item.reference,
		})
	}
	require.Equal(t, expected, got)
}

// Blockfrost reports reference as false, not null, for an input that is not
// a reference input.
func TestTransactionInputInfoReferenceFalse(t *testing.T) {
	t.Parallel()
	address, err := lcommon.NewAddress(
		"addr_test1qq969yp0wz6qw9kcfh3ansqamsvm29x337dkjyf3nfefqrtwu22xqq55v3vnm4fu69p4qf0zu4s57c97qcgyc495wt4smkcg42",
	)
	require.NoError(t, err)
	outputCbor, err := cbor.Encode(&babbage.BabbageTransactionOutput{
		OutputAddress: address,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: 3_059_307_354},
	})
	require.NoError(t, err)
	txID, err := hex.DecodeString(
		"d52faf145379b5eb0e5bcb648fd22aa8877c08e0999badb774a5d8e11572e375",
	)
	require.NoError(t, err)
	info, err := (&NodeAdapter{}).transactionInputInfoFromUtxo(
		models.Utxo{
			TxId:      txID,
			OutputIdx: 11,
			Amount:    3_059_307_354,
			Cbor:      outputCbor,
		},
		true,
		false,
	)
	require.NoError(t, err)
	require.Equal(t, address.String(), info.Address)
	require.True(t, info.Collateral)
	require.NotNil(t, info.Reference)
	require.False(t, *info.Reference)
}

// A valid transaction's collateral return is listed after its regular
// outputs, as Preview transaction 5d438cce...a71b's index 3 is.
func TestNodeAdapterTransactionUTXOsValidCollateralReturn(t *testing.T) {
	t.Parallel()
	adapter, raw, _ := newSlotTimeDBBackedAdapter(t)
	address, err := lcommon.NewAddress(
		"addr_test1qq969yp0wz6qw9kcfh3ansqamsvm29x337dkjyf3nfefqrtwu22xqq55v3vnm4fu69p4qf0zu4s57c97qcgyc495wt4smkcg42",
	)
	require.NoError(t, err)
	collateralReturn := babbage.BabbageTransactionOutput{
		OutputAddress: address,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: 3_054_307_354},
	}
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{
				utxosTestOutput(832_873_020),
				utxosTestOutput(1_000_000),
				utxosTestOutput(1_584_063_143),
			},
			TxCollateralReturn: &collateralReturn,
			TxFee:              1,
		},
		TxIsValid: true,
	}
	stored := storeUtxosTestTx(t, adapter, raw, tx, []models.Utxo{
		{OutputIdx: 0, AddedSlot: 100, Amount: 832_873_020},
		{OutputIdx: 1, AddedSlot: 100, Amount: 1_000_000},
		{OutputIdx: 2, AddedSlot: 100, Amount: 1_584_063_143},
	}, nil, fill32(0x77))
	require.True(t, stored.Valid)

	got, err := adapter.TransactionUTXOs(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Len(t, got.Outputs, 4)
	for _, output := range got.Outputs[:3] {
		require.False(t, output.Collateral)
	}
	require.Equal(t, TransactionOutputInfo{
		Address: address.String(),
		Amount: []AddressAmountInfo{
			{Unit: "lovelace", Quantity: "3054307354"},
		},
		OutputIndex: 3,
		Collateral:  true,
	}, got.Outputs[3])
}

// Blockfrost lists a collateral input's lovelace only and no reference
// script, as Preprod transaction ad600e00...abfc's collateral input 3 shows:
// its spent output also carries a native asset.
func TestTransactionInputInfoCollateralLovelaceOnly(t *testing.T) {
	t.Parallel()
	address, err := lcommon.NewAddress(
		"addr_test1qq969yp0wz6qw9kcfh3ansqamsvm29x337dkjyf3nfefqrtwu22xqq55v3vnm4fu69p4qf0zu4s57c97qcgyc495wt4smkcg42",
	)
	require.NoError(t, err)
	addressBytes, err := address.Bytes()
	require.NoError(t, err)
	outputCbor, err := cbor.Encode(map[int]any{
		0: addressBytes,
		1: uint64(206_854_555),
		3: &lcommon.ScriptRef{
			Type:   lcommon.ScriptRefTypePlutusV2,
			Script: lcommon.PlutusV2Script([]byte{0x01, 0x02}),
		},
	})
	require.NoError(t, err)
	utxo := models.Utxo{
		TxId:      fill32(0x4c),
		OutputIdx: 2,
		Amount:    206_854_555,
		Assets: []models.Asset{{
			PolicyId: bytes.Repeat([]byte{0x2f}, lcommon.AddressHashSize),
			Name:     []byte("token"),
			Amount:   1,
		}},
		Cbor: outputCbor,
	}

	spent, err := (&NodeAdapter{}).transactionInputInfoFromUtxo(
		utxo, false, false,
	)
	require.NoError(t, err)
	require.Len(t, spent.Amount, 2)
	require.NotNil(t, spent.ReferenceScriptHash)

	collateral, err := (&NodeAdapter{}).transactionInputInfoFromUtxo(
		utxo, true, false,
	)
	require.NoError(t, err)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "206854555"},
	}, collateral.Amount)
	require.Nil(t, collateral.ReferenceScriptHash)
}

// A valid transaction's collateral return is listed with its lovelace only,
// as Preprod transaction ad600e00...abfc's output 3 is, though it carries a
// native asset.
func TestCollateralReturnOutputInfoLovelaceOnly(t *testing.T) {
	t.Parallel()
	address, err := lcommon.NewAddress(
		"addr_test1qq969yp0wz6qw9kcfh3ansqamsvm29x337dkjyf3nfefqrtwu22xqq55v3vnm4fu69p4qf0zu4s57c97qcgyc495wt4smkcg42",
	)
	require.NoError(t, err)
	assets := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
			lcommon.NewBlake2b224(
				bytes.Repeat([]byte{0x2f}, lcommon.AddressHashSize),
			): {
				cbor.NewByteString([]byte("token")): big.NewInt(1),
			},
		},
	)
	got, err := collateralReturnOutputInfo(
		&babbage.BabbageTransactionOutput{
			OutputAddress: address,
			OutputAmount: mary.MaryTransactionOutputValue{
				Amount: 201_854_555,
				Assets: &assets,
			},
		},
		3,
	)
	require.NoError(t, err)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "201854555"},
	}, got.Amount)
}

// A phase-2 invalid transaction's fees are the collateral it forfeited, not
// its body fee, as live Blockfrost reports Preprod transaction d6e0c50d...0488
// (body fee 2 ADA, collateral 3 ADA).
func TestNodeAdapterTransactionInvalidFeesAreCollateral(t *testing.T) {
	t.Parallel()
	adapter, raw, _ := newSlotTimeDBBackedAdapter(t)
	collateralReturn := utxosTestOutput(7_000_000)
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{
				utxosTestOutput(1_000_000),
			},
			TxCollateralReturn: &collateralReturn,
			TxFee:              2_000_000,
		},
		TxIsValid: false,
	}
	stored := storeUtxosTestTx(t, adapter, raw, tx, nil, &models.Utxo{
		OutputIdx: 1, AddedSlot: 100, Amount: 7_000_000,
	}, fill32(0x77))
	require.False(t, stored.Valid)
	_, err := raw.Exec(
		`UPDATE applied_transaction SET fee = '2000000',
		 collateral_fee = '3000000' WHERE tx_id = ?`,
		stored.ID,
	)
	require.NoError(t, err)

	got, err := adapter.Transaction(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Equal(t, "3000000", got.Fees)
}
