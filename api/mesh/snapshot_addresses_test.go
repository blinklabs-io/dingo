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

package mesh

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// seedPointerOutputTx inserts a block holding one transaction whose only
// output is paid to a pointer address. A pointer address has the same
// credential columns as an enterprise address, so only the address index
// tells them apart.
func seedPointerOutputTx(
	t *testing.T,
) (indexerDB *database.Database, pointer lcommon.Address, blockHash, txHash []byte) {
	t.Helper()
	_, indexerDB = newAdapterDatabase(t)
	raw, err := sql.Open(
		"sqlite",
		"file:"+filepath.Join(indexerDB.DataDir(), "metadata.sqlite")+
			"?_pragma=busy_timeout(30000)&_pragma=foreign_keys(1)",
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })

	payment := bytes.Repeat([]byte{0x71}, lcommon.AddressHashSize)
	pointerBytes := append(
		[]byte{
			(lcommon.AddressTypeKeyPointer << 4) |
				lcommon.AddressNetworkTestnet,
		},
		payment...,
	)
	pointerBytes = append(pointerBytes, 0x01, 0x00, 0x00)
	pointer, err = lcommon.NewAddressFromBytes(pointerBytes)
	require.NoError(t, err)

	blockHash = testHash(0x5e)
	txHash = testHash(0x5f)
	_, err = raw.Exec(
		`INSERT INTO block_identity (id, hash) VALUES (1, ?)`, blockHash,
	)
	require.NoError(t, err)
	_, err = testutil.ExecTransactionInsert(raw, `
INSERT INTO "transaction" (
    id, hash, slot, block_index, type, fee, collateral_fee, ttl, valid
) VALUES (7, ?, 5, 0, 0, '0', '0', '0', TRUE)`, txHash)
	require.NoError(t, err)
	_, err = raw.Exec(`UPDATE applied_transaction SET block_id = 1 WHERE tx_id = 7`)
	require.NoError(t, err)
	_, err = raw.Exec(`
INSERT INTO utxo (
    tx_id, payment_key_id, added_slot, amount, output_idx, payment_script
) VALUES (7, ?, 5, '1000000', 0, FALSE)`,
		testutil.CredentialID(t, raw, payment))
	require.NoError(t, err)
	var pointerUtxoID int64
	require.NoError(t, raw.QueryRow(
		`SELECT id FROM utxo WHERE tx_id = 7 AND output_idx = 0`,
	).Scan(&pointerUtxoID))
	testutil.InsertUtxoAddress(t, raw, pointerUtxoID, []byte(pointer.String()))
	return indexerDB, pointer, blockHash, txHash
}

// A block's transactions read through a snapshot carry the on-chain address
// of their outputs.
func TestMeshSnapshotBlockTransactionsReportOnChainAddress(t *testing.T) {
	t.Parallel()

	indexerDB, pointer, blockHash, _ := seedPointerOutputTx(t)
	require.NoError(t, NewMeshDatabase(indexerDB).ReadSnapshot(
		context.Background(),
		func(ctx context.Context, snap MeshSnapshot) error {
			txs, err := snap.GetTransactionsByBlockHash(ctx, blockHash)
			require.NoError(t, err)
			require.Len(t, txs, 1)
			require.Len(t, txs[0].Outputs, 1)
			require.Equal(
				t, pointer.String(), string(txs[0].Outputs[0].Address),
			)
			return nil
		},
	))
}

// A transaction read by hash carries the on-chain address of its outputs.
func TestMeshGetTransactionByHashReportsOnChainAddress(t *testing.T) {
	t.Parallel()

	indexerDB, pointer, _, txHash := seedPointerOutputTx(t)
	tx, err := NewMeshDatabase(indexerDB).GetTransactionByHash(
		context.Background(), txHash,
	)
	require.NoError(t, err)
	require.NotNil(t, tx)
	require.Len(t, tx.Outputs, 1)
	require.Equal(t, pointer.String(), string(tx.Outputs[0].Address))
}
