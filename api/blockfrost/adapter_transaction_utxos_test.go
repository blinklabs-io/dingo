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
	"context"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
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
		`UPDATE utxo SET deleted_slot = 200, spent_at_tx_id =
		 (SELECT id FROM "transaction" WHERE hash = ?) WHERE `+where,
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
	adapter, raw, _ := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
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

// A phase-2 invalid transaction's collateral return reports no consumer even
// when a later transaction spent it.
func TestNodeAdapterTransactionUTXOsCollateralReturnConsumedByTxIsNull(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, _ := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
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
	require.True(t, got.Outputs[0].Collateral)
	require.Nil(t, got.Outputs[0].ConsumedByTx)
}

// Rolling back the spending transaction clears the consumer again.
func TestNodeAdapterTransactionUTXOsConsumedByTxClearedOnRollback(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, indexerDB := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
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
			TxFee: 1,
		},
		TxIsValid: true,
	}
	spender := fill32(0x77)
	stored := storeUtxosTestTx(t, adapter, raw, tx, []models.Utxo{
		{OutputIdx: 0, AddedSlot: 100, Amount: 1_000_000},
	}, nil, spender)
	markUtxosTestSpent(
		t, raw, spender, "tx_id = ? AND output_idx = 0", stored.ID,
	)
	got, err := adapter.TransactionUTXOs(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Len(t, got.Outputs, 1)
	require.NotNil(t, got.Outputs[0].ConsumedByTx)

	// The spender sits at slot 200 and the producer at slot 100.
	require.NoError(t, indexerDB.RollbackMetadataAfterSlot(
		context.Background(),
		ocommon.Point{Slot: 150},
		nil,
	))

	got, err = adapter.TransactionUTXOs(context.Background(), stored.Hash)
	require.NoError(t, err)
	require.Len(t, got.Outputs, 1)
	require.Nil(t, got.Outputs[0].ConsumedByTx)
}
