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

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// Blockfrost reports a redeemer's datum_hash as the hash of the redeemer's
// own data for every purpose (db-sync's redeemer_data.hash), and the
// OpenAPI types it as a non-nullable string. A mint redeemer has no spent
// output, so a value taken from one would be null.
func TestNodeAdapterTransactionRedeemersDatumHashIsRedeemerDataHash(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
	policy := bytes.Repeat([]byte{0xc1}, lcommon.AddressHashSize)
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			lcommon.NewBlake2b224(policy): {
				cbor.NewByteString([]byte("R")): big.NewInt(1),
			},
		},
	)
	tx := depositTestConwayTx(1, nil).(*conway.ConwayTransaction)
	tx.Body.TxMint = &mint
	block, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(uint8(conway.EraIdConway)),
	).
		WithBlockNumber(1).
		WithSlot(100).
		WithTransactions(tx).
		Build()
	require.NoError(t, err)
	hash := indexDepositTestBlock(t, adapter, db, raw, block, conway.EraIdConway)
	pparams := mockledger.NewMockConwayProtocolParams()
	ppCbor, err := cbor.Encode(&pparams)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		ppCbor, block.SlotNumber(), 1, conway.EraIdConway, nil,
	))
	redeemerData := []byte{0x18, 0x2a}
	_, err = raw.Exec(`
INSERT INTO redeemer (
    data, transaction_id, ex_units_memory, ex_units_cpu, "index", tag
)
SELECT ?, id, 1700, 476468, 0, ? FROM "transaction" WHERE hash = ?`,
		redeemerData, uint8(lcommon.RedeemerTagMint), hash,
	)
	require.NoError(t, err)

	got, err := adapter.TransactionRedeemers(context.Background(), hash)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "mint", got[0].Purpose)
	dataHash := lcommon.Blake2b256Hash(redeemerData)
	want := hex.EncodeToString(dataHash.Bytes())
	require.Equal(t, want, got[0].RedeemerDataHash)
	require.Equal(t, want, got[0].DatumHash,
		"datum_hash is the redeemer data hash, never null")
}
