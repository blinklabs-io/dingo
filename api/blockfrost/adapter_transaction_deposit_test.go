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
	"strconv"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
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
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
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
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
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
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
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
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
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
					preceding:    bodiesAppliedBefore(txs[:len(txs)-1]),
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
// the enclosing body itself. The enclosing transaction reports the deposits
// of its sub-transactions.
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
		want    string
	}{
		{
			name: "sub-transaction of an earlier transaction",
			earlier: []lcommon.Transaction{
				dijkstraTx(2, nil, registration),
			},
			tx:   dijkstraTx(1, registration, nil),
			want: "0",
		},
		{
			name: "sub-transaction of the transaction",
			tx:   dijkstraTx(1, registration, registration),
			want: strconv.FormatUint(depositTestPoolDeposit, 10),
		},
		{
			name: "only a sub-transaction registers",
			tx:   dijkstraTx(1, nil, registration),
			want: strconv.FormatUint(depositTestPoolDeposit, 10),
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
			require.Equal(t, tc.want, got.String())
		})
	}

	// A mempool transaction whose only deposit is in a sub-transaction is
	// priced like the applied one.
	t.Run("mempool, only a sub-transaction registers", func(t *testing.T) {
		t.Parallel()
		adapter := newDijkstraPParamsAdapter(t)
		pparams, ok := adapter.ledgerState.GetCurrentPParams().(*dijkstra.DijkstraProtocolParameters)
		require.True(t, ok)
		require.Positive(t, pparams.PoolDeposit)

		got, err := adapter.mempoolDeposit(
			context.Background(), dijkstraTx(1, nil, registration),
		)
		require.NoError(t, err)
		require.Equal(t,
			strconv.FormatUint(uint64(pparams.PoolDeposit), 10), got.String(),
		)
	})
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

// A transaction's deposit nets the deposits it pays against the refunds it
// collects, as the ledger's value conservation balances them: a stake
// deregistration refunds the key deposit, a Conway deregistration and a DRep
// retirement refund the amount they carry, a proposal pays its deposit, and a
// pool retirement refunds nothing in the transaction.
func TestNodeAdapterTransactionDepositNetsRefunds(t *testing.T) {
	t.Parallel()
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash{0x01},
	}
	cert := func(c lcommon.Certificate) lcommon.CertificateWrapper {
		return lcommon.CertificateWrapper{Type: uint(c.Type()), Certificate: c}
	}
	stakeDereg := cert(&lcommon.StakeDeregistrationCertificate{
		CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
		StakeCredential: credential,
	})
	rewardAccountBytes := make([]byte, 1+lcommon.AddressHashSize)
	rewardAccountBytes[0] = lcommon.AddressTypeNoneKey<<4 |
		lcommon.AddressNetworkTestnet
	rewardAccount, err := lcommon.NewAddressFromBytes(rewardAccountBytes)
	require.NoError(t, err)
	tests := []struct {
		name      string
		certs     []lcommon.CertificateWrapper
		proposals []conway.ConwayProposalProcedure
		// registered records a registration of credential before the
		// transaction, with this deposit.
		registered uint64
		want       string
	}{
		{
			name:       "stake deregistration",
			certs:      []lcommon.CertificateWrapper{stakeDereg},
			registered: 3_000_000,
			want:       "-3000000",
		},
		{
			name: "deregistration with an explicit refund",
			certs: []lcommon.CertificateWrapper{
				cert(&lcommon.DeregistrationCertificate{
					CertType:        uint(lcommon.CertificateTypeDeregistration),
					StakeCredential: credential,
					Amount:          5_000_000,
				}),
			},
			want: "-5000000",
		},
		{
			name: "DRep deregistration",
			certs: []lcommon.CertificateWrapper{
				cert(&lcommon.DeregistrationDrepCertificate{
					CertType:       uint(lcommon.CertificateTypeDeregistrationDrep),
					DrepCredential: credential,
					Amount:         7_000_000,
				}),
			},
			want: "-7000000",
		},
		{
			name: "registration and deregistration cancel",
			certs: []lcommon.CertificateWrapper{
				cert(&lcommon.StakeRegistrationCertificate{
					CertType:        uint(lcommon.CertificateTypeStakeRegistration),
					StakeCredential: credential,
				}),
				stakeDereg,
			},
			want: "0",
		},
		{
			name: "pool retirement",
			certs: []lcommon.CertificateWrapper{
				cert(&lcommon.PoolRetirementCertificate{
					CertType:    uint(lcommon.CertificateTypePoolRetirement),
					PoolKeyHash: lcommon.PoolKeyHash{0x03},
					Epoch:       5,
				}),
			},
			want: "0",
		},
		{
			name: "proposal",
			proposals: []conway.ConwayProposalProcedure{{
				PPDeposit:       9_000_000,
				PPRewardAccount: rewardAccount,
				PPGovAction: conway.ConwayGovAction{
					Action: &lcommon.InfoGovAction{
						Type: uint(lcommon.GovActionTypeInfo),
					},
				},
			}},
			want: "9000000",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
			tx := depositTestConwayTx(1, tc.certs).(*conway.ConwayTransaction)
			tx.Body.TxProposalProcedures = tc.proposals
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(conway.EraIdConway)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(tx).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlock(
				t, adapter, db, raw, block, conway.EraIdConway,
			)
			if tc.registered > 0 {
				depositTestRecordRegistration(
					t, raw, credential, 50, tc.registered,
				)
			}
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

// depositTestPreprodDeregistrationTx is Preprod transaction
// 8c6db967792ae28f8702254797a5aa99445900def7e09c2f3f82bda3854f35ab: a Babbage
// stake deregistration whose body encodes a validity start of 0 (key 8).
const depositTestPreprodDeregistrationTx = "84a60081825820552898a6d281122542029833f5e94f9d0716b3485f55145fc85330ee3591d055000181a2005839001344188674a83bc137f0af5933641738dd2a0f04f6dc7f46b337dc66d81f6bcfdd338a3d22a37366f299384983694482936e70efdd187544011a003a6b4f021a00029db1031a01528f36048182018200581cd81f6bcfdd338a3d22a37366f299384983694482936e70efdd1875440800a100828258207cc1149414801230ba1bbcdc9dc015b8336f0596210bfae6047a62f65e3a983b5840e37c3b161537f894ecd6ce5a2a14392465215a6e9c35301426f2c4681606e5a7a08eeeb10b16522d604120b1f622933458b3c199fdf3deace26b9664e5a2aa06825820d6d8d59d23966c3ba1d5e930317507ddebd598b566c83cb8f7b6f306e14fb6175840059a4670969804c84de6ef1007c6dbaa7cb78d6f6338a9061207d248754362dade31319c0b1f9c31615a8628b1b456ca3ec8d3a4eb4ae1128113a4325bb5b00cf5f6"

// A Babbage stake deregistration reports the refund of the deposit its
// registration paid as a negative deposit, and a validity start the body encodes as 0 is reported
// rather than taken for an absent one.
func TestNodeAdapterTransactionBabbageDeregistration(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	txCbor, err := hex.DecodeString(depositTestPreprodDeregistrationTx)
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(
		uint(babbage.TxTypeBabbage), txCbor,
	)
	require.NoError(t, err)
	block, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(uint8(babbage.EraIdBabbage)),
	).
		WithBlockNumber(1).
		WithSlot(100).
		WithTransactions(tx).
		Build()
	require.NoError(t, err)
	hash := indexDepositTestBlock(
		t, adapter, db, raw, block, babbage.EraIdBabbage,
	)
	registered, err := hex.DecodeString(
		"d81f6bcfdd338a3d22a37366f299384983694482936e70efdd187544",
	)
	require.NoError(t, err)
	depositTestRecordRegistration(
		t, raw, lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: lcommon.CredentialHash(registered),
		}, 50, 2_000_000,
	)
	pparams := mockledger.NewMockBabbageProtocolParams()
	pparams.KeyDeposit = depositTestKeyDeposit
	ppCbor, err := cbor.Encode(&pparams)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		ppCbor, block.SlotNumber(), 1, babbage.EraIdBabbage, nil,
	))

	got, err := adapter.Transaction(context.Background(), hash)
	require.NoError(t, err)
	require.Equal(t, "-2000000", got.Deposit)
	require.NotNil(t, got.InvalidBefore)
	require.Equal(t, "0", *got.InvalidBefore)
	require.NotNil(t, got.InvalidHereafter)
	require.Equal(t, "22187830", *got.InvalidHereafter)
}

// depositTestRecordRegistration stores a stake registration of cred at slot,
// recording the deposit it paid.
func depositTestRecordRegistration(
	t *testing.T,
	raw sqlExecer,
	cred lcommon.Credential,
	slot uint64,
	deposit uint64,
) {
	t.Helper()
	depositTestRecordRegistrationDeposit(
		t, raw, cred, slot, strconv.FormatUint(deposit, 10),
	)
}

// depositTestRecordRegistrationDeposit is depositTestRecordRegistration with
// the stored deposit column value, nil for a deposit not recorded at ingest.
func depositTestRecordRegistrationDeposit(
	t *testing.T,
	raw sqlExecer,
	cred lcommon.Credential,
	slot uint64,
	deposit any,
) {
	t.Helper()
	tx := &models.Transaction{
		Hash:  lcommon.Blake2b256{0xaa, byte(slot)}.Bytes(),
		Slot:  slot,
		Type:  int(babbage.TxTypeBabbage),
		Valid: true,
	}
	insertAdapterTransaction(t, raw, tx)
	result, err := raw.Exec(
		`INSERT INTO certs (transaction_id, certificate_id, slot, cert_index, cert_type)
		 VALUES (?, 0, ?, 0, ?)`,
		tx.ID,
		slot,
		uint(lcommon.CertificateTypeStakeRegistration),
	)
	require.NoError(t, err)
	certID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO stake_registration (staking_key, credential_tag, certificate_id, added_slot, deposit_amount)
		 VALUES (?, ?, ?, ?, ?)`,
		cred.Credential.Bytes(),
		cred.CredType,
		certID,
		slot,
		deposit,
	)
	require.NoError(t, err)
}

// A legacy stake deregistration refunds the deposit recorded when the
// credential registered, not the key deposit in effect at deregistration.
func TestNodeAdapterTransactionDeregistrationRefundsRecordedDeposit(
	t *testing.T,
) {
	t.Parallel()
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash{0x01},
	}
	certs := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeDeregistration),
		Certificate: &lcommon.StakeDeregistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
			StakeCredential: credential,
		},
	}}
	babbageTx := &babbage.BabbageTransaction{
		Body: babbage.BabbageTransactionBody{
			TxInputs: shelley.NewShelleyTransactionInputSet(
				[]shelley.ShelleyTransactionInput{
					{TxId: lcommon.Blake2b256{0x02}},
				},
			),
			TxOutputs: depositTestConwayTx(1, nil).(*conway.ConwayTransaction).
				Body.TxOutputs,
			TxFee:          1,
			TxCertificates: certs,
		},
		TxIsValid: true,
	}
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
			name:    "babbage",
			eraID:   babbage.EraIdBabbage,
			tx:      babbageTx,
			pparams: &babbagePParams,
		},
		{
			name:    "conway",
			eraID:   conway.EraIdConway,
			tx:      depositTestConwayTx(1, certs),
			pparams: &conwayPParams,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(tc.eraID)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(tc.tx).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlock(t, adapter, db, raw, block, tc.eraID)
			depositTestRecordRegistration(
				t, raw, credential, 50, 1_500_000,
			)
			ppCbor, err := cbor.Encode(tc.pparams)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				ppCbor, block.SlotNumber(), 1, tc.eraID, nil,
			))

			got, err := adapter.Transaction(context.Background(), hash)
			require.NoError(t, err)
			require.Equal(t, "-1500000", got.Deposit)
		})
	}
}

// A deregistration refunds a registration earlier in its block, which the
// stored rows before the block do not hold. As gouroboros'
// conwayValueConservationDeposits prices it, a credential that is not
// registered refunds nothing, and one whose deposit was not recorded refunds
// the key deposit.
func TestNodeAdapterTransactionDeregistrationRegistrationState(
	t *testing.T,
) {
	t.Parallel()
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash{0x01},
	}
	register := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeRegistration),
		Certificate: &lcommon.StakeRegistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: credential,
		},
	}}
	deregister := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeDeregistration),
		Certificate: &lcommon.StakeDeregistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
			StakeCredential: credential,
		},
	}}
	tests := []struct {
		name string
		txs  []lcommon.Transaction
		// unrecorded stores a registration before the block whose deposit
		// was not recorded.
		unrecorded bool
		want       string
	}{
		{
			name: "registered earlier in the block",
			txs: []lcommon.Transaction{
				depositTestConwayTx(1, register),
				depositTestConwayTx(2, deregister),
			},
			want: "-3000000",
		},
		{
			name: "never registered",
			txs: []lcommon.Transaction{
				depositTestConwayTx(1, nil),
				depositTestConwayTx(2, deregister),
			},
			want: "0",
		},
		{
			name: "registration deposit not recorded",
			txs: []lcommon.Transaction{
				depositTestConwayTx(1, nil),
				depositTestConwayTx(2, deregister),
			},
			unrecorded: true,
			want:       "-3000000",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newSlotTimeDBBackedAdapter(t)
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(conway.EraIdConway)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(tc.txs...).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlockAt(
				t, adapter, db, raw, block, conway.EraIdConway, 1,
			)
			if tc.unrecorded {
				depositTestRecordRegistrationDeposit(
					t, raw, credential, 50, nil,
				)
			}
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

// newConwayPParamsAdapter is an adapter whose started ledger is in Conway
// with key deposit depositTestKeyDeposit, and the ledger's live UTxO set.
func newConwayPParamsAdapter(t *testing.T) (*NodeAdapter, *utxoset.Set) {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath("devnet"),
	)
	require.NoError(t, err)
	fx := newAdapterFixtureWithLedgerConfig(t, dbtest.IndexerOptions{},
		ledger.LedgerStateConfig{
			CardanoNodeConfig:     nodeConfig,
			ManualBlockProcessing: true,
		},
	)
	epochLength := nodeConfig.ShelleyGenesis().EpochLength
	require.Positive(t, epochLength)
	require.NoError(t, fx.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Epochs: []models.Epoch{{
			LengthInSlots: uint(epochLength),
			SlotLength:    1000,
			EraId:         conway.EraIdConway,
		}},
	}))
	params := mockledger.NewMockConwayProtocolParams()
	params.KeyDeposit = depositTestKeyDeposit
	startAdapterLedgerWithPParams(t, fx.adapter, conway.EraIdConway, &params)
	return fx.adapter, fx.utxoSet
}

// A pending legacy stake deregistration refunds the deposit the ledger holds
// for the credential at the tip, which the ledger's own state records: the
// node's consensus database has no metadata store to read it from.
func TestNodeAdapterMempoolTransactionDeregistrationRefund(t *testing.T) {
	t.Parallel()
	const recorded = 1_500_000
	deposit := uint64(recorded)
	tests := []struct {
		name string
		// event is the credential's registration in the ledger, nil for a
		// credential never registered.
		event *ledger.StakeEvent
		want  string
	}{
		{
			name: "recorded deposit",
			event: &ledger.StakeEvent{
				Registered: true, Deposit: &deposit,
				Class: ledger.StakeClassOther,
			},
			want: "-1500000",
		},
		{
			name: "deposit not recorded",
			event: &ledger.StakeEvent{
				Registered: true, Class: ledger.StakeClassOther,
			},
			want: "-3000000",
		},
		{
			name: "never registered",
			want: "0",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, set := newConwayPParamsAdapter(t)
			credential := lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.CredentialHash{0x01},
			}
			if tc.event != nil {
				ref := models.NewStakeCredentialRef(
					uint8(credential.CredType), credential.Credential[:],
				)
				require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
					Accounts: []ledger.AccountChange{{
						Account: models.Account{
							StakingKey:    ref.Key,
							CredentialTag: ref.Tag,
							Active:        true,
						},
					}},
					StakeEvents: []ledger.StakeEventChange{{
						Ref: ref, Event: *tc.event,
					}},
				}))
			}
			tx := depositTestConwayTx(1, []lcommon.CertificateWrapper{{
				Type: uint(lcommon.CertificateTypeStakeDeregistration),
				Certificate: &lcommon.StakeDeregistrationCertificate{
					CertType: uint(
						lcommon.CertificateTypeStakeDeregistration,
					),
					StakeCredential: credential,
				},
			}})
			txCbor, err := cbor.Encode(tx)
			require.NoError(t, err)
			decoded, err := conway.NewConwayTransactionFromCbor(txCbor)
			require.NoError(t, err)
			adapter.mempool = &fakeMempool{txs: []mempool.MempoolTransaction{{
				Hash: decoded.Hash().String(),
				Cbor: txCbor,
				Type: uint(decoded.Type()),
			}}}

			got, err := adapter.MempoolTransaction(
				t.Context(), decoded.Hash().Bytes(),
			)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Tx.Deposit)
		})
	}
}

// A confirmed legacy stake deregistration of a credential the IndexerDB holds
// no registration or baseline for refunds the deposit of the snapshot import
// baseline the ledger's LedgerDB set holds, when the snapshot precedes the
// transaction. A baseline established after it says nothing about the state
// the transaction saw.
func TestNodeAdapterTransactionDeregistrationRefundsLedgerImportBaseline(
	t *testing.T,
) {
	t.Parallel()
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash{0x01},
	}
	deregister := []lcommon.CertificateWrapper{{
		Type: uint(lcommon.CertificateTypeStakeDeregistration),
		Certificate: &lcommon.StakeDeregistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
			StakeCredential: credential,
		},
	}}
	tests := []struct {
		name         string
		baselineSlot uint64
		want         string
	}{
		{name: "baseline before the transaction", baselineSlot: 50, want: "-1500000"},
		{name: "baseline after the transaction", baselineSlot: 150, want: "0"},
		// A snapshot at the transaction's slot already holds its block.
		{name: "baseline at the transaction's slot", baselineSlot: 100, want: "0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
				cardano.EmbeddedConfigFS,
				cardano.EmbeddedConfigPath("preview"),
			)
			require.NoError(t, err)
			cfg.ShelleyGenesis().SystemStart = time.Unix(0, 0).UTC()
			fx := newAdapterFixture(t, dbtest.IndexerOptions{}, cfg)
			adapter, raw, db := fx.adapter, fx.raw, fx.indexerDB
			seedEpochs(t, adapter, raw, 0, 1)
			block, err := mockfixtures.NewBlockBuilder(
				gledger.GetEraById(uint8(conway.EraIdConway)),
			).
				WithBlockNumber(1).
				WithSlot(100).
				WithTransactions(depositTestConwayTx(1, deregister)).
				Build()
			require.NoError(t, err)
			hash := indexDepositTestBlock(
				t, adapter, db, raw, block, conway.EraIdConway,
			)
			deposit := uint64(1_500_000)
			require.NoError(t, fx.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
				ImportBaselines: []ledger.ImportBaselineChange{{
					Slot: tc.baselineSlot,
					Baseline: ledger.ImportBaseline{
						Ref: models.NewStakeCredentialRef(
							uint8(credential.CredType),
							credential.Credential[:],
						),
						Active:    true,
						AddedSlot: tc.baselineSlot,
						Deposit:   &deposit,
					},
				}},
			}))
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
