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
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// depositTestKeyDeposit differs from the mock parameters' default so the
// reported deposit can only have come from the stored parameters.
const depositTestKeyDeposit = 3_000_000

// indexDepositTestBlock stores block and its first transaction where
// NodeAdapter.Transaction reads them, with an epoch row of eraID covering the
// block's slot.
func indexDepositTestBlock(
	t *testing.T,
	adapter *NodeAdapter,
	db *database.Database,
	raw sqlExecer,
	block gledger.Block,
	eraID uint,
) []byte {
	t.Helper()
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
	require.NoError(t, db.SetEpoch(
		block.SlotNumber(), 1, nil, nil, nil, nil, eraID, 1000, 1000, nil,
	))
	txs := block.Transactions()
	require.NotEmpty(t, txs)
	hash := txs[0].Hash().Bytes()
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash:       hash,
		BlockHash:  block.Hash().Bytes(),
		BlockIndex: 0,
		Slot:       block.SlotNumber(),
		Type:       int(txs[0].Type()),
		Valid:      true,
	})
	return hash
}

// A Byron transaction carries no certificates and its epoch records no
// protocol parameters, so its deposit is zero without reading any.
func TestNodeAdapterTransactionByronDepositIsZero(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
	root, err := mockfixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)
	fixture, err := mockfixtures.NewFixture(
		root,
		root+"/ouroboros-consensus/ouroboros-consensus-cardano/golden/"+
			"cardano/CardanoNodeToNodeVersion2/Block_Byron_regular",
	)
	require.NoError(t, err)
	blockCbor, err := fixture.ConsensusLedgerBlockBytes()
	require.NoError(t, err)
	block, err := gledger.NewBlockFromCbor(
		gledger.BlockTypeByronMain, blockCbor,
	)
	require.NoError(t, err)
	hash := indexDepositTestBlock(t, adapter, db, raw, block, 0)

	got, err := adapter.Transaction(context.Background(), hash)
	require.NoError(t, err)
	require.Equal(t, "0", got.Deposit)
}

// A stake registration is priced with the protocol parameters of the era
// that holds it.
func TestNodeAdapterTransactionDepositUsesTheBlockEra(t *testing.T) {
	t.Parallel()
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash{0x01},
	}
	certificates := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeRegistration),
		Certificate: &lcommon.StakeRegistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: credential,
		},
	}}
	inputs := shelley.NewShelleyTransactionInputSet(
		[]shelley.ShelleyTransactionInput{{TxId: lcommon.Blake2b256{0x02}}},
	)
	addressBytes := make([]byte, 1+lcommon.AddressHashSize)
	addressBytes[0] = lcommon.AddressTypeKeyNone << 4
	address, err := lcommon.NewAddressFromBytes(addressBytes)
	require.NoError(t, err)
	outputs := []babbage.BabbageTransactionOutput{{
		OutputAddress: address,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: 1_000_000},
	}}
	babbagePParams := mockledger.NewMockBabbageProtocolParams()
	babbagePParams.KeyDeposit = depositTestKeyDeposit
	conwayPParams := mockledger.NewMockConwayProtocolParams()
	conwayPParams.KeyDeposit = depositTestKeyDeposit
	tests := []struct {
		name    string
		eraID   uint
		tx      lcommon.Transaction
		pparams any
	}{
		{
			name:  "babbage",
			eraID: babbage.EraIdBabbage,
			tx: &babbage.BabbageTransaction{
				Body: babbage.BabbageTransactionBody{
					TxInputs:       inputs,
					TxOutputs:      outputs,
					TxFee:          1,
					TxCertificates: certificates,
				},
				TxIsValid: true,
			},
			pparams: &babbagePParams,
		},
		{
			name:  "conway",
			eraID: conway.EraIdConway,
			tx: &conway.ConwayTransaction{
				Body: conway.ConwayTransactionBody{
					TxInputs: conway.NewConwayTransactionInputSet(
						inputs.Items(),
					),
					TxOutputs:      outputs,
					TxFee:          1,
					TxCertificates: certificates,
				},
				TxIsValid: true,
			},
			pparams: &conwayPParams,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			adapter.slotTime = testSlotTime
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(tc.eraID)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(tc.tx).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlock(t, adapter, db, raw, block, tc.eraID)
			ppCbor, err := cbor.Encode(tc.pparams)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				ppCbor, block.SlotNumber(), 1, tc.eraID, nil,
			))

			got, err := adapter.Transaction(context.Background(), hash)
			require.NoError(t, err)
			require.Equal(t, "3000000", got.Deposit)
		})
	}
}
