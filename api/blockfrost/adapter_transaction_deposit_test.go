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
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockcerts "github.com/blinklabs-io/ouroboros-mock/certificates"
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
	return indexDepositTestBlockAt(t, adapter, db, raw, block, eraID, 0)
}

// indexDepositTestBlockAt is indexDepositTestBlock for the transaction at
// index in the block.
func indexDepositTestBlockAt(
	t *testing.T,
	adapter *NodeAdapter,
	db *database.Database,
	raw sqlExecer,
	block gledger.Block,
	eraID uint,
	index int,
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
	require.Greater(t, len(txs), index)
	hash := txs[index].Hash().Bytes()
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash:       hash,
		BlockHash:  block.Hash().Bytes(),
		BlockIndex: uint32(index), //nolint:gosec // test block index is small
		Slot:       block.SlotNumber(),
		Type:       int(txs[index].Type()),
		Valid:      txs[index].IsValid(),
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

// A transaction that fails phase-2 validation applies only its collateral,
// so its stake registration charges no deposit, while its valid twin's does.
func TestNodeAdapterTransactionInvalidTransactionHasNoDeposit(t *testing.T) {
	t.Parallel()
	certs := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeRegistration),
		Certificate: &lcommon.StakeRegistrationCertificate{
			CertType: uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.CredentialHash{0x01},
			},
		},
	}}
	tests := []struct {
		name  string
		index int
		want  string
	}{
		{name: "valid", index: 0, want: "3000000"},
		{name: "invalid", index: 1, want: "0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			adapter.slotTime = testSlotTime
			invalid := depositTestConwayTx(2, certs).(*conway.ConwayTransaction)
			invalid.TxIsValid = false
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(conway.EraIdConway)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(depositTestConwayTx(1, certs), invalid).
				Build()
			require.NoError(t, err)
			require.False(t, block.Transactions()[1].IsValid())
			hash := indexDepositTestBlockAt(
				t, adapter, db, raw, block, conway.EraIdConway, tc.index,
			)
			pparams := mockledger.NewMockConwayProtocolParams()
			pparams.KeyDeposit = depositTestKeyDeposit
			ppCbor, err := cbor.Encode(&pparams)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				ppCbor, block.SlotNumber(), 1, conway.EraIdConway, nil,
			))

			got, err := adapter.Transaction(context.Background(), hash)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Deposit)
		})
	}
}

// depositTestPoolDeposit differs from the mock parameters' default so the
// reported deposit can only have come from the stored parameters.
const depositTestPoolDeposit = 400_000_000

// A pool registration pays the pool deposit only when the pool is not
// registered immediately before the transaction, and at most once per pool
// within it, as the ledger's value conservation charges it.
func TestNodeAdapterTransactionPoolDepositFollowsRegistrationState(
	t *testing.T,
) {
	t.Parallel()
	const blockSlot = 100
	operator := lcommon.PoolKeyHash{0x0a}
	// Conway certificate sets reject duplicates, so two registrations of
	// one pool in a transaction differ in a parameter.
	poolRegistration := func(cost uint64) lcommon.CertificateWrapper {
		cert, err := mockcerts.NewPoolRegistration(0).
			WithOperator(operator[:]).
			WithVrfKeyHash(make([]byte, lcommon.Blake2b256Size)).
			WithRewardAccountKey(make([]byte, lcommon.Blake2b224Size)).
			WithCost(cost).
			WithMargin(1, 100).
			Build()
		require.NoError(t, err)
		return lcommon.CertificateWrapper{
			Type:        uint(lcommon.CertificateTypePoolRegistration),
			Certificate: cert,
		}
	}
	registration := poolRegistration(340_000_000)
	poolRetirement, err := mockcerts.NewPoolRetirement().
		WithPoolKeyHash(operator[:]).
		WithEpoch(5).
		Build()
	require.NoError(t, err)
	retirement := lcommon.CertificateWrapper{
		Type:        uint(lcommon.CertificateTypePoolRetirement),
		Certificate: poolRetirement,
	}
	storeRegistration := func(t *testing.T, db *database.Database, slot uint64) {
		t.Helper()
		require.NoError(t, db.Metadata().ImportPool(
			&models.Pool{PoolKeyHash: operator[:]},
			&models.PoolRegistration{
				PoolKeyHash:   operator[:],
				AddedSlot:     slot,
				DepositAmount: types.Uint64(depositTestPoolDeposit),
			},
			nil,
		))
	}
	storeRetirement := func(t *testing.T, raw sqlExecer, slot, epoch uint64) {
		t.Helper()
		_, err := raw.Exec(
			`INSERT INTO pool_retirement (pool_key_hash, certificate_id, pool_id, epoch, added_slot)
			 VALUES (?, 0, (SELECT id FROM pool WHERE pool_key_hash = ?), ?, ?)`,
			operator[:], operator[:], epoch, slot,
		)
		require.NoError(t, err)
	}
	tests := []struct {
		name    string
		stored  func(*testing.T, *database.Database, sqlExecer)
		earlier []lcommon.CertificateWrapper
		certs   []lcommon.CertificateWrapper
		want    string
		// wantRetiring, when set, is the pending retirement epoch the
		// replayed state before the transaction must report.
		wantRetiring *uint64
	}{
		{
			// The transaction's own registration row is already stored at
			// its slot and must not count as prior registration.
			name: "new pool registered twice pays once",
			stored: func(t *testing.T, db *database.Database, _ sqlExecer) {
				storeRegistration(t, db, blockSlot)
			},
			certs: []lcommon.CertificateWrapper{
				registration, poolRegistration(350_000_000),
			},
			want: "400000000",
		},
		{
			name: "registered pool re-registers without a deposit",
			stored: func(t *testing.T, db *database.Database, _ sqlExecer) {
				storeRegistration(t, db, 10)
			},
			certs: []lcommon.CertificateWrapper{registration},
			want:  "0",
		},
		{
			// Only the newest stored registration is after the
			// transaction; the earlier one still registers the pool.
			name: "registered pool re-registered after the transaction",
			stored: func(t *testing.T, db *database.Database, _ sqlExecer) {
				storeRegistration(t, db, 10)
				storeRegistration(t, db, 1000)
			},
			certs: []lcommon.CertificateWrapper{registration},
			want:  "0",
		},
		{
			// The block's epoch is 1, so a retirement for epoch 1 has been
			// reaped and the pool registers afresh.
			name: "reaped pool registers again with a deposit",
			stored: func(t *testing.T, db *database.Database, raw sqlExecer) {
				storeRegistration(t, db, 10)
				storeRetirement(t, raw, 20, 1)
			},
			certs: []lcommon.CertificateWrapper{registration},
			want:  "400000000",
		},
		{
			name: "pending retirement is cancelled without a deposit",
			stored: func(t *testing.T, db *database.Database, raw sqlExecer) {
				storeRegistration(t, db, 10)
				storeRetirement(t, raw, 20, 2)
			},
			certs: []lcommon.CertificateWrapper{registration},
			want:  "0",
		},
		{
			name: "registration earlier in the block",
			stored: func(t *testing.T, db *database.Database, _ sqlExecer) {
				storeRegistration(t, db, blockSlot)
			},
			earlier: []lcommon.CertificateWrapper{registration},
			certs:   []lcommon.CertificateWrapper{registration},
			want:    "0",
		},
		{
			name: "registration and retirement earlier in the block",
			stored: func(t *testing.T, db *database.Database, raw sqlExecer) {
				storeRegistration(t, db, blockSlot)
				storeRetirement(t, raw, blockSlot, 5)
			},
			earlier:      []lcommon.CertificateWrapper{registration, retirement},
			certs:        []lcommon.CertificateWrapper{registration},
			want:         "0",
			wantRetiring: new(uint64(5)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			adapter.slotTime = testSlotTime
			var txs []lcommon.Transaction
			if tc.earlier != nil {
				txs = append(txs, depositTestConwayTx(2, tc.earlier))
			}
			txs = append(txs, depositTestConwayTx(1, tc.certs))
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(conway.EraIdConway)),
			).
				WithBlockNumber(1).
				WithSlot(blockSlot).
				WithTransactions(txs...).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlockAt(
				t, adapter, db, raw, block, conway.EraIdConway, len(txs)-1,
			)
			pparams := mockledger.NewMockConwayProtocolParams()
			pparams.PoolDeposit = depositTestPoolDeposit
			ppCbor, err := cbor.Encode(&pparams)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				ppCbor, block.SlotNumber(), 1, conway.EraIdConway, nil,
			))
			if tc.stored != nil {
				tc.stored(t, db, raw)
			}

			got, err := adapter.Transaction(context.Background(), hash)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Deposit)
			if tc.wantRetiring != nil {
				state := &poolStateBefore{
					ctx:          context.Background(),
					db:           adapter.db(),
					slot:         blockSlot,
					storedBefore: blockSlot,
					preceding: bodiesAppliedBefore(
						txs[:len(txs)-1], txs[len(txs)-1],
					),
				}
				reg, retiring, err := state.PoolCurrentState(operator)
				require.NoError(t, err)
				require.NotNil(t, reg)
				require.NotNil(t, retiring)
				require.Equal(t, *tc.wantRetiring, *retiring)
			}
		})
	}
}

// A Dijkstra sub-transaction is applied before its enclosing body, so a pool
// it registers is registered for the bodies after it in the block, including
// the enclosing body itself.
func TestNodeAdapterTransactionPoolDepositReplaysSubTransactions(
	t *testing.T,
) {
	t.Parallel()
	const blockSlot = 100
	operator := lcommon.PoolKeyHash{0x0b}
	cert, err := mockcerts.NewPoolRegistration(0).
		WithOperator(operator[:]).
		WithVrfKeyHash(make([]byte, lcommon.Blake2b256Size)).
		WithRewardAccountKey(make([]byte, lcommon.Blake2b224Size)).
		WithCost(340_000_000).
		WithMargin(1, 100).
		Build()
	require.NoError(t, err)
	registration := []lcommon.CertificateWrapper{{
		Type:        uint(lcommon.CertificateTypePoolRegistration),
		Certificate: cert,
	}}
	dijkstraTx := func(
		fee uint64,
		certs, subCerts []lcommon.CertificateWrapper,
	) *dijkstra.DijkstraTransaction {
		tx := &dijkstra.DijkstraTransaction{
			Body: dijkstra.DijkstraTransactionBody{
				TxInputs: conway.NewConwayTransactionInputSet(
					[]shelley.ShelleyTransactionInput{
						{TxId: lcommon.Blake2b256{0x03}},
					},
				),
				TxFee:          fee,
				TxCertificates: certs,
			},
			TxIsValid: true,
		}
		if subCerts != nil {
			tx.Body.TxSubTransactions = cbor.NewSetType(
				[]dijkstra.DijkstraSubTransaction{{
					Body: dijkstra.DijkstraSubTransactionBody{
						TxCertificates: subCerts,
					},
				}},
				false,
			)
		}
		return tx
	}
	tests := []struct {
		name    string
		earlier []lcommon.Transaction
		tx      lcommon.Transaction
	}{
		{
			name: "sub-transaction of an earlier transaction",
			earlier: []lcommon.Transaction{
				dijkstraTx(2, nil, registration),
			},
			tx: dijkstraTx(1, registration, nil),
		},
		{
			name: "sub-transaction of the transaction",
			tx:   dijkstraTx(1, registration, registration),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, _, db := newDBBackedAdapter(t)
			require.NoError(t, db.SetEpoch(
				blockSlot, 1, nil, nil, nil, nil,
				dijkstra.EraIdDijkstra, 1000, 1000, nil,
			))
			pparams := dijkstra.DijkstraProtocolParameters{
				ConwayProtocolParameters: mockledger.NewMockConwayProtocolParams(),
			}
			pparams.PoolDeposit = depositTestPoolDeposit
			ppCbor, err := cbor.Encode(&pparams)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				ppCbor, blockSlot, 1, dijkstra.EraIdDijkstra, nil,
			))
			// The block's certificates are stored at its slot.
			require.NoError(t, db.Metadata().ImportPool(
				&models.Pool{PoolKeyHash: operator[:]},
				&models.PoolRegistration{
					PoolKeyHash:   operator[:],
					AddedSlot:     blockSlot,
					DepositAmount: types.Uint64(depositTestPoolDeposit),
				},
				nil,
			))

			got, err := adapter.transactionDeposit(
				context.Background(), tc.tx, dijkstra.EraIdDijkstra,
				blockSlot, tc.earlier,
			)
			require.NoError(t, err)
			require.Equal(t, uint64(0), got)
		})
	}
}

// depositTestConwayTx is a valid Conway transaction carrying certs; fee
// distinguishes the hashes of transactions with the same certificates.
func depositTestConwayTx(
	fee uint64,
	certs []lcommon.CertificateWrapper,
) lcommon.Transaction {
	addressBytes := make([]byte, 1+lcommon.AddressHashSize)
	addressBytes[0] = lcommon.AddressTypeKeyNone << 4
	address, _ := lcommon.NewAddressFromBytes(addressBytes)
	return &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{{
				OutputAddress: address,
				OutputAmount:  mary.MaryTransactionOutputValue{Amount: 1_000_000},
			}},
			TxFee:          fee,
			TxCertificates: certs,
		},
		TxIsValid: true,
	}
}
