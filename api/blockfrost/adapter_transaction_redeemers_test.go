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
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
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

// A spend redeemer whose spent output carries its own datum hash still
// reports the redeemer data hash as datum_hash, as Blockfrost does: the
// spent output's datum is a different value and must not leak into it.
func TestNodeAdapterTransactionRedeemersSpendDatumHashIsRedeemerDataHash(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	scriptAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeScriptNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xc2}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	// depositTestConwayTx spends output 0 of this transaction.
	spentTxHash := lcommon.Blake2b256{0x02}
	seedAddressOutput(
		t, raw, db, scriptAddr, spentTxHash.Bytes(), 50, 2_000_000, nil, nil,
	)
	outputDatumHash := bytes.Repeat([]byte{0xd7}, 32)
	spentOutput, err := cbor.Encode(map[uint]any{
		0: scriptAddr,
		1: uint64(2_000_000),
		2: []any{0, outputDatumHash},
	})
	require.NoError(t, err)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), spentTxHash.Bytes(), 0, spentOutput)
	}))

	tx := depositTestConwayTx(1, nil)
	block, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(uint8(conway.EraIdConway)),
	).
		WithBlockNumber(1).
		WithSlot(100).
		WithTransactions(tx).
		Build()
	require.NoError(t, err)
	hash := indexDepositTestBlock(t, adapter, db, raw, block, conway.EraIdConway)
	_, err = raw.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), 100 FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
		hash, spentTxHash.Bytes(),
	)
	require.NoError(t, err)
	pparams := mockledger.NewMockConwayProtocolParams()
	ppCbor, err := cbor.Encode(&pparams)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		ppCbor, block.SlotNumber(), 1, conway.EraIdConway, nil,
	))
	redeemerData := []byte{0x18, 0x2b}
	_, err = raw.Exec(`
INSERT INTO redeemer (
    data, transaction_id, ex_units_memory, ex_units_cpu, "index", tag
)
SELECT ?, id, 1700, 476468, 0, ? FROM "transaction" WHERE hash = ?`,
		redeemerData, uint8(lcommon.RedeemerTagSpend), hash,
	)
	require.NoError(t, err)

	got, err := adapter.TransactionRedeemers(context.Background(), hash)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "spend", got[0].Purpose)
	require.Equal(t,
		hex.EncodeToString(bytes.Repeat([]byte{0xc2}, lcommon.AddressHashSize)),
		got[0].ScriptHash, "the spent output was resolved")
	dataHash := lcommon.Blake2b256Hash(redeemerData)
	want := hex.EncodeToString(dataHash.Bytes())
	require.Equal(t, want, got[0].RedeemerDataHash)
	require.Equal(t, want, got[0].DatumHash,
		"datum_hash is the redeemer data hash, not the spent output's")
}

// Blockfrost lists a transaction's redeemers by index, ties in db-sync's
// insertion order (tag). A vote redeemer names the voting DRep's script and a
// propose redeemer the guardrail script, which db-sync leaves empty.
func TestNodeAdapterTransactionRedeemersOrderAndGovernanceScriptHash(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policies := [][]byte{
		bytes.Repeat([]byte{0xc1}, lcommon.AddressHashSize),
		bytes.Repeat([]byte{0xc3}, lcommon.AddressHashSize),
	}
	assets := map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{}
	for _, policy := range policies {
		assets[lcommon.NewBlake2b224(policy)] = map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			cbor.NewByteString([]byte("R")): big.NewInt(1),
		}
	}
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](assets)
	tx := depositTestConwayTx(1, nil).(*conway.ConwayTransaction)
	tx.Body.TxMint = &mint
	tx.Body.TxVotingProcedures = lcommon.VotingProcedures{
		&lcommon.Voter{
			Type: lcommon.VoterTypeDRepScriptHash,
			Hash: [28]byte(bytes.Repeat([]byte{0xc5}, lcommon.AddressHashSize)),
		}: {
			&lcommon.GovActionId{TransactionId: [32]byte{0x09}}: {Vote: 1},
		},
	}
	rewardAccount, err := lcommon.NewAddressFromBytes(
		append([]byte{0xe1}, bytes.Repeat([]byte{0xc7}, lcommon.AddressHashSize)...),
	)
	require.NoError(t, err)
	tx.Body.TxProposalProcedures = []conway.ConwayProposalProcedure{{
		PPDeposit:       1,
		PPRewardAccount: rewardAccount,
		PPGovAction: conway.ConwayGovAction{
			Type: uint(lcommon.GovActionTypeTreasuryWithdrawal),
			Action: &lcommon.TreasuryWithdrawalGovAction{
				Type:        uint(lcommon.GovActionTypeTreasuryWithdrawal),
				Withdrawals: map[*lcommon.Address]uint64{&rewardAccount: 1},
				PolicyHash:  bytes.Repeat([]byte{0xc9}, lcommon.AddressHashSize),
			},
		},
	}}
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
	for _, key := range []lcommon.RedeemerKey{
		{Tag: lcommon.RedeemerTagMint, Index: 1},
		{Tag: lcommon.RedeemerTagProposing, Index: 0},
		{Tag: lcommon.RedeemerTagVoting, Index: 0},
		{Tag: lcommon.RedeemerTagMint, Index: 0},
	} {
		_, err = raw.Exec(`
INSERT INTO redeemer (
    data, transaction_id, ex_units_memory, ex_units_cpu, "index", tag
)
SELECT ?, id, 1700, 476468, ?, ? FROM "transaction" WHERE hash = ?`,
			[]byte{0x18, 0x2a}, key.Index, uint8(key.Tag), hash,
		)
		require.NoError(t, err)
	}

	got, err := adapter.TransactionRedeemers(context.Background(), hash)
	require.NoError(t, err)
	type row struct {
		purpose    string
		index      int
		scriptHash string
	}
	rows := make([]row, 0, len(got))
	for _, r := range got {
		rows = append(rows, row{r.Purpose, r.TxIndex, r.ScriptHash})
	}
	require.Equal(t, []row{
		{"mint", 0, hex.EncodeToString(policies[0])},
		{"vote", 0, hex.EncodeToString(bytes.Repeat([]byte{0xc5}, lcommon.AddressHashSize))},
		{"propose", 0, hex.EncodeToString(bytes.Repeat([]byte{0xc9}, lcommon.AddressHashSize))},
		{"mint", 1, hex.EncodeToString(policies[1])},
	}, rows)
}
