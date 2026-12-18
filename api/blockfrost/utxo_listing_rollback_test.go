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
	"database/sql"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

// seedBlockOutput stores a transaction in a block of its own with one output
// to addr, its output CBOR and its rendered address, and returns its row.
func seedBlockOutput(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	db *database.Database,
	addr lcommon.Address,
) *models.Transaction {
	t.Helper()
	blockHash := fill32(0xd1)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: blockHash, Slot: 10, Number: 1,
		ID:   1 + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{1},
	}, nil))
	credentialTag, _ := models.StakeCredentialTagFromAddress(addr)
	txHash := fill32(0x01)
	tx := &models.Transaction{
		Hash: txHash, BlockHash: blockHash, Slot: 10, Valid: true,
		Outputs: []models.Utxo{{
			TxId:          txHash,
			OutputIdx:     0,
			PaymentKey:    addr.PaymentKeyHash().Bytes(),
			PaymentScript: models.PaymentScriptFromAddress(addr),
			StakingKey:    stakingKeyOf(addr),
			CredentialTag: credentialTag,
			AddedSlot:     10,
			Amount:        types.Uint64(1_000_000),
		}},
	}
	insertAdapterTransaction(t, raw, tx)
	storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)
	var utxoID uint
	require.NoError(t, raw.QueryRow(
		"SELECT id FROM utxo WHERE tx_id = ? AND output_idx = 0", tx.ID,
	).Scan(&utxoID))
	require.NoError(t, db.Metadata().SetUtxoAddress(
		utxoID, []byte(addr.String()), nil,
	))
	return tx
}

// rollBackAfterPage makes the adapter delete tx, as a rollback would, once a
// listing has read its page and before the rows are enriched.
func rollBackAfterPage(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	tx *models.Transaction,
) {
	t.Helper()
	adapter.afterUTXOPage = func() {
		_, err := raw.Exec(
			`DELETE FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
			tx.Hash,
		)
		require.NoError(t, err)
		_, err = raw.Exec(`DELETE FROM "transaction" WHERE hash = ?`, tx.Hash)
		require.NoError(t, err)
	}
}

// A rollback committed after the address UTxO page is read must not blank the
// block hash of its rows: the hash belongs to the snapshot the page came from.
func TestNodeAdapterAddressUTXOsBlockHashSurvivesRollback(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xe3, 0)
	tx := seedBlockOutput(t, adapter, raw, db, addr)
	rollBackAfterPage(t, adapter, raw, tx)

	rows, total, err := adapter.AddressUTXOs(
		context.Background(), addr.String(),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(tx.BlockHash), rows[0].Block)
}

// A rollback committed after the account UTxO page is read must not blank the
// block hash of its rows.
func TestNodeAdapterAccountUTXOsBlockHashSurvivesRollback(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	addr, _, stakeKey := testKeyAddress(t, 0xe4, 0xe5)
	require.NoError(t, adapter.db().CreateAccount(
		context.Background(), nil,
		&models.Account{StakingKey: stakeKey, Active: true},
	))
	stakeAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet,
		nil, stakeKey,
	)
	require.NoError(t, err)
	tx := seedBlockOutput(t, adapter, raw, db, addr)
	rollBackAfterPage(t, adapter, raw, tx)

	rows, total, err := adapter.AccountUTXOs(
		context.Background(), stakeAddr.String(),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(tx.BlockHash), rows[0].Block)
}

// A rollback committed after the script UTxO page is read must not blank the
// block hash of its rows.
func TestNodeAdapterScriptUTXOsBlockHashSurvivesRollback(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	script := bytes.Repeat([]byte{0xe6}, lcommon.AddressHashSize)
	addr, _, _ := testKeyAddress(t, 0xe7, 0)
	tx := seedBlockOutput(t, adapter, raw, db, addr)
	_, err := raw.Exec(
		`INSERT INTO utxo_reference_script (utxo_id, script_hash) SELECT id, ? FROM utxo WHERE tx_id = ?`,
		script, tx.ID,
	)
	require.NoError(t, err)
	rollBackAfterPage(t, adapter, raw, tx)

	rows, total, err := adapter.ScriptUTXOs(
		context.Background(), script,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(tx.BlockHash), rows[0].Block)
}

// A rollback committed after the asset swap page is read must not blank the
// block hash of its rows.
func TestNodeAdapterAssetSwapUTXOsBlockHashSurvivesRollback(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xe8}, lcommon.AddressHashSize)
	addr, _, _ := testKeyAddress(t, 0xe9, 0)
	tx := seedAssetTransaction(t, raw, adapter, fill32(0x01), 1, 10, 0)
	insertAdapterUtxo(t, raw, &models.Utxo{
		TransactionID: &tx.ID,
		TxId:          tx.Hash,
		PaymentKey:    addr.PaymentKeyHash().Bytes(),
		AddedSlot:     tx.Slot,
		Amount:        types.Uint64(2_000_000),
		Assets: []models.Asset{
			{PolicyId: policy, Name: []byte("B"), Amount: 1},
		},
	})
	// A cardano-swaps datum carries its price as the ninth field.
	fields := make([]data.PlutusData, 10)
	for i := range fields {
		fields[i] = data.NewByteString([]byte{0x01})
	}
	fields[8] = data.NewConstr(
		0, data.NewInteger(big.NewInt(1)), data.NewInteger(big.NewInt(2)),
	)
	datumCbor, err := cbor.Encode(
		&lcommon.Datum{Data: data.NewConstr(0, fields...)},
	)
	require.NoError(t, err)
	output := decodeBabbageOutputAt(
		t, addr, 2_000_000,
		[]any{1, cbor.Tag{Number: 24, Content: datumCbor}},
	)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), tx.Hash, 0, output.Cbor())
	}))
	rollBackAfterPage(t, adapter, raw, tx)

	rows, total, err := adapter.assetSwapUTXOs(
		context.Background(), hex.EncodeToString(policy), []byte("B"),
		TransactionRangeParams{Pagination: PaginationParams{
			Count: 10, Page: 1, Order: PaginationOrderAsc,
		}},
		assetSwapScanBatch,
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(tx.BlockHash), rows[0].Block)
}
