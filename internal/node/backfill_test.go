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

package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestDB creates an in-memory database for tests.
func newTestDB(t *testing.T) *database.Database {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: "", // in-memory
		Logger:  logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		dbtest.CloseDatabase(db) //nolint:errcheck
	})
	return db
}

// indexerConsensus maps each IndexerDB newIndexerTestDB returns to the
// ledger's database beside it, which owns the blocks the backfill reads.
var indexerConsensus sync.Map

// newIndexerTestDB returns an IndexerDB, the database the backfill indexes
// and the deferred indexes are kept in, over an in-memory ledger database.
func newIndexerTestDB(t *testing.T) *database.Database {
	t.Helper()
	return newIndexerTestDBWithOptions(t, dbtest.IndexerOptions{})
}

func newIndexerTestDBWithOptions(
	t *testing.T,
	opts dbtest.IndexerOptions,
) *database.Database {
	t.Helper()
	consensus := newTestDB(t)
	db, err := dbtest.NewIndexerDatabase(t, consensus, opts)
	require.NoError(t, err)
	indexerConsensus.Store(db, consensus)
	// testing keeps a finished test's cleanups reachable until the run
	// ends; dropping the reference lets the closed database be collected.
	closing := db
	t.Cleanup(func() {
		key := closing
		closing = nil
		indexerConsensus.Delete(key)
	})
	return db
}

// consensusOf returns the ledger's database beside the IndexerDB db, where
// a test stores the blocks the backfill reads.
func consensusOf(t *testing.T, db *database.Database) *database.Database {
	t.Helper()
	consensus, ok := indexerConsensus.Load(db)
	require.True(t, ok, "db is not an IndexerDB from newIndexerTestDB")
	return consensus.(*database.Database)
}

func newFileTestDB(t *testing.T) *database.Database {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
		Logger:  logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		dbtest.CloseDatabase(db) //nolint:errcheck
	})
	return db
}

func TestBackfillProcessBlockGovernanceRecordsDRepActivityFromCertificateOnly(
	t *testing.T,
) {
	t.Parallel()

	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())

	credentialBytes := bytes.Repeat([]byte{0xAB}, 28)
	var credentialHash lcommon.CredentialHash
	copy(credentialHash[:], credentialBytes)
	require.NoError(t, db.CreateDrep(context.Background(), nil, &models.Drep{
		CredentialTag:     0,
		Credential:        credentialBytes,
		AddedSlot:         10,
		LastActivityEpoch: 5,
		ExpiryEpoch:       25,
		Active:            true,
	}))

	tx := mockledger.NewTransactionBuilder()
	tx.WithCertificates(&lcommon.UpdateDrepCertificate{
		CertType: uint(lcommon.CertificateTypeUpdateDrep),
		DrepCredential: lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: credentialHash,
		},
	})
	tx.WithValid(true)
	pparams := mockledger.NewMockConwayProtocolParams()
	pparams.DRepInactivityPeriod = 20

	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return backfill.processBlockGovernanceLevel(context.Background(),
			tx,
			ocommon.NewPoint(1000, bytes.Repeat([]byte{0xCD}, 32)),
			0,
			100,
			&pparams,
			txn,
		)
	}))

	drep, err := db.GetDrepByCredential(context.Background(),
		0,
		credentialBytes,
		true,
		nil,
	)
	require.NoError(t, err)
	assert.Equal(t, uint64(100), drep.LastActivityEpoch)
	// The replay renews the expiry as the live ledger does.
	assert.Equal(t, uint64(120), drep.ExpiryEpoch)
}

func TestBackfillReplaysRegistrationBeforeHistoricalWithdrawal(
	t *testing.T,
) {
	t.Parallel()
	testBackfillReplaysRegistrationBeforeHistoricalWithdrawal(t, newIndexerTestDB)
}

func testBackfillReplaysRegistrationBeforeHistoricalWithdrawal(
	t *testing.T,
	newDB func(*testing.T) *database.Database,
) {
	db := newDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	backfill.SetDelegatorInactivityEnabled(false)
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()

	stakeKeyBytes := bytes.Repeat([]byte{0x51}, lcommon.AddressHashSize)
	stakeKey := lcommon.NewBlake2b224(stakeKeyBytes)
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: stakeKey,
	}
	registration := &lcommon.StakeRegistrationCertificate{
		CertType:        uint(lcommon.CertificateTypeStakeRegistration),
		StakeCredential: credential,
	}
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x52}, lcommon.AddressHashSize),
		stakeKeyBytes,
	)
	require.NoError(t, err)
	_, err = db.GetAccountByCredential(context.Background(), 0, stakeKeyBytes, true, nil)
	require.ErrorIs(t, err, models.ErrAccountNotFound)

	makeTransaction := func(
		id byte,
		certificates []lcommon.Certificate,
		withdrawals map[*lcommon.Address]uint64,
	) lcommon.Transaction {
		idBytes := bytes.Repeat([]byte{id}, 32)
		input, inputErr := mockledger.NewTransactionInputBuilder().
			WithTxId(bytes.Repeat([]byte{id + 1}, 32)).
			WithIndex(0).
			Build()
		require.NoError(t, inputErr)
		output, outputErr := mockledger.NewTransactionOutputBuilder().
			WithAddress(address.String()).
			WithLovelace(1_000_000).
			Build()
		require.NoError(t, outputErr)

		tx := mockledger.NewTransactionBuilder().WithCertificates(certificates...)
		tx.WithId(idBytes)
		tx.WithInputs(input)
		tx.WithOutputs(output)
		tx.WithWithdrawals(withdrawals)
		tx.WithValid(true)
		built, buildErr := tx.Build()
		require.NoError(t, buildErr)
		return built
	}
	makeOffsets := func(
		tx lcommon.Transaction,
		slot uint64,
	) *database.BlockIngestionResult {
		var txHash [32]byte
		copy(txHash[:], tx.Hash().Bytes())
		utxoOffsets := make(map[database.UtxoRef]database.CborOffset)
		for _, produced := range tx.Produced() {
			var producedTxID [32]byte
			copy(producedTxID[:], produced.Id.Id().Bytes())
			utxoOffsets[database.UtxoRef{
				TxId:      producedTxID,
				OutputIdx: produced.Id.Index(),
			}] = database.CborOffset{BlockSlot: slot, ByteLength: 1}
		}
		return &database.BlockIngestionResult{
			TxOffsets: map[[32]byte]database.CborOffset{
				txHash: {BlockSlot: slot, ByteLength: 1},
			},
			UtxoOffsets: utxoOffsets,
		}
	}
	process := func(
		tx lcommon.Transaction,
		slot uint64,
	) error {
		return backfill.processBlockTxsBatched(context.Background(),
			[]lcommon.Transaction{tx},
			ocommon.Point{
				Slot: slot,
				Hash: bytes.Repeat([]byte{byte(slot)}, 32),
			},
			0,
			eras.ConwayEraDesc.Id,
			nil,
			makeOffsets(tx, slot),
			acc,
			txn,
			true,
		)
	}

	registrationTx := makeTransaction(
		0x61,
		[]lcommon.Certificate{registration},
		nil,
	)
	require.NoError(t, process(registrationTx, 100))

	withdrawalTx := makeTransaction(
		0x63,
		nil,
		map[*lcommon.Address]uint64{&address: 1},
	)
	require.NoError(t, process(withdrawalTx, 200))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	account, err := db.GetAccountByCredential(context.Background(), 0, stakeKeyBytes, true, nil)
	require.NoError(t, err)
	assert.True(t, account.Active)
	count, err := db.CountAccountWithdrawalHistoryByCredential(
		context.Background(),
		0, stakeKeyBytes, nil,
	)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestBackfillProcessBlockGovernanceRecordsDRepActivityInDijkstra(t *testing.T) {
	t.Parallel()

	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())

	credentialBytes := bytes.Repeat([]byte{0xBC}, 28)
	var credentialHash lcommon.CredentialHash
	copy(credentialHash[:], credentialBytes)
	require.NoError(t, db.CreateDrep(context.Background(), nil, &models.Drep{
		CredentialTag:     0,
		Credential:        credentialBytes,
		AddedSlot:         10,
		LastActivityEpoch: 5,
		ExpiryEpoch:       25,
		Active:            true,
	}))

	tx := mockledger.NewTransactionBuilder()
	tx.WithCertificates(&lcommon.UpdateDrepCertificate{
		CertType: uint(lcommon.CertificateTypeUpdateDrep),
		DrepCredential: lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: credentialHash,
		},
	})
	tx.WithValid(true)
	conwayPParams := mockledger.NewMockConwayProtocolParams()
	conwayPParams.DRepInactivityPeriod = 20
	pparams := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conwayPParams,
	}

	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return backfill.processBlockGovernanceLevel(context.Background(),
			tx,
			ocommon.NewPoint(1000, bytes.Repeat([]byte{0xCD}, 32)),
			0,
			100,
			pparams,
			txn,
		)
	}))

	drep, err := db.GetDrepByCredential(context.Background(),
		0,
		credentialBytes,
		true,
		nil,
	)
	require.NoError(t, err)
	assert.Equal(t, uint64(100), drep.LastActivityEpoch)
	// The replay renews the expiry as the live ledger does.
	assert.Equal(t, uint64(120), drep.ExpiryEpoch)
}

func TestBackfillProcessBlockGovernanceCleansDeregistrationVotes(t *testing.T) {
	t.Parallel()

	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	drepCredential := bytes.Repeat([]byte{0xA7}, 28)
	stakeCredential := bytes.Repeat([]byte{0xC9}, 28)
	require.NoError(t, db.Metadata().ImportDrep(
		&models.Drep{
			CredentialTag: uint8(lcommon.CredentialTypeAddrKeyHash),
			Credential:    drepCredential,
			AddedSlot:     900,
			Active:        true,
			Delegators: []models.StakeCredentialRef{{
				Tag: uint8(lcommon.CredentialTypeAddrKeyHash),
				Key: stakeCredential,
			}},
		},
		&models.RegistrationDrep{
			CredentialTag:  uint8(lcommon.CredentialTypeAddrKeyHash),
			DrepCredential: drepCredential,
			AddedSlot:      900,
			DepositAmount:  types.Uint64(500),
		},
		nil,
	))
	proposalHash := bytes.Repeat([]byte{0xB8}, 32)
	require.NoError(t, db.Metadata().ImportAccount(&models.Account{
		StakingKey:    stakeCredential,
		CredentialTag: uint8(lcommon.CredentialTypeAddrKeyHash),
		Drep:          drepCredential,
		DrepType:      models.DrepTypeAddrKeyHash,
		AddedSlot:     950,
		CreatedSlot:   950,
		Active:        true,
	}, nil))
	require.NoError(t, db.SetGovernanceProposal(context.Background(), &models.GovernanceProposal{
		TxHash:        proposalHash,
		ActionIndex:   0,
		ActionType:    uint8(lcommon.GovActionTypeInfo),
		ProposedEpoch: 100,
		ExpiresEpoch:  120,
		AddedSlot:     900,
	}, nil))
	proposal, err := db.GetGovernanceProposal(context.Background(), proposalHash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, proposal)
	require.NoError(t, db.SetGovernanceVote(context.Background(), &models.GovernanceVote{
		ProposalID:         proposal.ID,
		VoterType:          uint8(models.VoterTypeDRep),
		VoterCredentialTag: uint8(lcommon.CredentialTypeAddrKeyHash),
		VoterCredential:    drepCredential,
		Vote:               uint8(models.VoteYes),
		AddedSlot:          900,
	}, nil))

	var credentialHash lcommon.CredentialHash
	copy(credentialHash[:], drepCredential)
	tx := mockledger.NewTransactionBuilder()
	tx.WithCertificates(&lcommon.DeregistrationDrepCertificate{
		CertType: uint(lcommon.CertificateTypeDeregistrationDrep),
		DrepCredential: lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: credentialHash,
		},
	})
	tx.WithValid(true)
	pparams := mockledger.NewMockConwayProtocolParams()

	point := ocommon.NewPoint(1000, bytes.Repeat([]byte{0xCD}, 32))
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	offsets := &database.BlockIngestionResult{
		TxOffsets: map[[32]byte]database.CborOffset{
			txHash: {
				BlockSlot:  point.Slot,
				BlockHash:  blockHash,
				ByteLength: 1,
			},
		},
	}
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if err := backfill.processBlockTxsBatched(context.Background(), []lcommon.Transaction{tx},
			point,
			100,
			eras.ConwayEraDesc.Id,
			&pparams,
			offsets,
			acc,
			txn,
			false,
		); err != nil {
			return err
		}
		return db.FlushBatch(acc, txn)
	}))

	votes, err := db.GetGovernanceVotes(context.Background(), proposal.ID, nil)
	require.NoError(t, err)
	require.Empty(t, votes, "backfill must apply DRep deregistration cleanup")
	account, err := db.GetAccountByCredential(context.Background(), uint8(lcommon.CredentialTypeAddrKeyHash),
		stakeCredential,
		true,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, account)
	assert.Nil(t, account.Drep, "backfill must clear deregistered DRep delegations")
}

// Replay reads Conway parameters only for proposals (action lifetime) and
// votes. A transaction that only registers or deregisters DReps applies while
// no parameters are available; one that reads them must still fail.
func TestBackfillProcessBlockGovernanceLevelWithoutConwayParameters(
	t *testing.T,
) {
	t.Parallel()

	drepCredential := bytes.Repeat([]byte{0xA1}, lcommon.Blake2b224Size)
	var credentialHash lcommon.CredentialHash
	copy(credentialHash[:], drepCredential)
	deregistration := func() lcommon.Transaction {
		tx := mockledger.NewTransactionBuilder()
		tx.WithId(bytes.Repeat([]byte{0xA2}, lcommon.Blake2b256Size))
		tx.WithCertificates(&lcommon.DeregistrationDrepCertificate{
			CertType: uint(lcommon.CertificateTypeDeregistrationDrep),
			DrepCredential: lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: credentialHash,
			},
		})
		tx.WithValid(true)
		return tx
	}
	proposal := func() lcommon.Transaction {
		rewardAddress, err := lcommon.NewAddressFromBytes(
			append([]byte{0xE1}, bytes.Repeat([]byte{0xA6}, lcommon.Blake2b224Size)...),
		)
		require.NoError(t, err)
		tx := mockledger.NewTransactionBuilder()
		tx.WithId(bytes.Repeat([]byte{0xA3}, lcommon.Blake2b256Size))
		tx.WithProposalProcedures(conway.ConwayProposalProcedure{
			PPDeposit:       1,
			PPRewardAccount: rewardAddress,
			PPGovAction: conway.ConwayGovAction{
				Type:   uint(lcommon.GovActionTypeInfo),
				Action: &lcommon.InfoGovAction{Type: uint(lcommon.GovActionTypeInfo)},
			},
			PPAnchor: lcommon.GovAnchor{
				Url:      "https://example.com/no-params",
				DataHash: [32]byte{0xA7},
			},
		})
		tx.WithValid(true)
		return tx
	}
	point := ocommon.NewPoint(1000, bytes.Repeat([]byte{0xA4}, 32))

	for _, test := range []struct {
		name    string
		tx      func() lcommon.Transaction
		wantErr string
	}{
		{name: "deregistration only", tx: deregistration},
		{
			name:    "proposal",
			tx:      proposal,
			wantErr: "missing Conway protocol parameters",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			db := newIndexerTestDB(t)
			backfill := NewBackfill(db, nil, slog.Default())
			require.NoError(t, db.CreateDrep(context.Background(), nil, &models.Drep{
				CredentialTag: uint8(lcommon.CredentialTypeAddrKeyHash),
				Credential:    drepCredential,
				AddedSlot:     900,
				Active:        true,
			}))
			require.NoError(t, db.SetGovernanceProposal(context.Background(), &models.GovernanceProposal{
				TxHash:        bytes.Repeat([]byte{0xA5}, 32),
				ActionType:    uint8(lcommon.GovActionTypeInfo),
				ProposedEpoch: 100,
				ExpiresEpoch:  120,
				AddedSlot:     900,
			},
				nil,
			))
			proposal, err := db.GetGovernanceProposal(context.Background(), bytes.Repeat([]byte{0xA5}, 32), 0, nil)
			require.NoError(t, err)
			require.NoError(t, db.SetGovernanceVote(context.Background(), &models.GovernanceVote{
				ProposalID:         proposal.ID,
				VoterType:          uint8(models.VoterTypeDRep),
				VoterCredentialTag: uint8(lcommon.CredentialTypeAddrKeyHash),
				VoterCredential:    drepCredential,
				Vote:               uint8(models.VoteYes),
				AddedSlot:          900,
			}, nil))
			txn := db.Transaction(context.Background(), true)
			defer txn.Release()
			err = backfill.processBlockGovernanceLevel(context.Background(), test.tx(), point, 0, 100, nil, txn)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, txn.Commit())
			votes, err := db.GetGovernanceVotes(context.Background(), proposal.ID, nil)
			require.NoError(t, err)
			assert.Empty(t, votes)
		})
	}
}

func TestBackfillTransactionsUseBabbageProtocolMajorForDRepCertificates(
	t *testing.T,
) {
	t.Parallel()

	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	drepOne := bytes.Repeat([]byte{0x71}, lcommon.Blake2b224Size)
	drepTwo := bytes.Repeat([]byte{0x72}, lcommon.Blake2b224Size)
	stakeCredential := bytes.Repeat([]byte{0x73}, lcommon.Blake2b224Size)
	for _, credential := range [][]byte{drepOne, drepTwo} {
		require.NoError(t, db.CreateDrep(context.Background(), nil, &models.Drep{
			CredentialTag: 0,
			Credential:    credential,
			AddedSlot:     1,
			Active:        true,
		}))
	}
	delegation := func(id byte, drep []byte) lcommon.Transaction {
		credentialHash := lcommon.NewBlake2b224(stakeCredential)
		tx := mockledger.NewTransactionBuilder().WithCertificates(
			&lcommon.VoteDelegationCertificate{
				CertType:        uint(lcommon.CertificateTypeVoteDelegation),
				StakeCredential: lcommon.Credential{CredType: 0, Credential: credentialHash},
				Drep:            lcommon.Drep{Type: lcommon.DrepTypeAddrKeyHash, Credential: drep},
			},
		)
		tx.WithId(bytes.Repeat([]byte{id}, lcommon.Blake2b256Size))
		tx.WithValid(true)
		return tx
	}
	first := delegation(0x74, drepOne)
	move := delegation(0x75, drepTwo)
	credentialHash := lcommon.NewBlake2b224(drepOne)
	deregistration := mockledger.NewTransactionBuilder().WithCertificates(
		&lcommon.DeregistrationDrepCertificate{
			CertType:       uint(lcommon.CertificateTypeDeregistrationDrep),
			DrepCredential: lcommon.Credential{CredType: 0, Credential: credentialHash},
			Amount:         500,
		},
	)
	deregistration.WithId(bytes.Repeat([]byte{0x76}, lcommon.Blake2b256Size))
	deregistration.WithValid(true)
	txs := []lcommon.Transaction{first, move, deregistration}
	point := ocommon.Point{
		Slot: 1000,
		Hash: bytes.Repeat([]byte{0x77}, lcommon.Blake2b256Size),
	}
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	txOffsets := make(map[[32]byte]database.CborOffset, len(txs))
	for i, tx := range txs {
		var txHash [32]byte
		copy(txHash[:], tx.Hash().Bytes())
		txOffsets[txHash] = database.CborOffset{
			BlockSlot:  point.Slot,
			BlockHash:  blockHash,
			ByteOffset: uint32(i),
			ByteLength: 1,
		}
	}
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	pparams := &babbage.BabbageProtocolParameters{ProtocolMajor: 9}
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if err := backfill.processBlockTxsBatched(context.Background(),
			txs,
			point,
			100,
			babbage.EraIdBabbage,
			pparams,
			&database.BlockIngestionResult{
				TxOffsets:   txOffsets,
				UtxoOffsets: make(map[database.UtxoRef]database.CborOffset),
			},
			acc,
			txn,
			false,
		); err != nil {
			return err
		}
		return db.FlushBatch(acc, txn)
	}))
	account, err := db.GetAccountByCredential(context.Background(), 0, stakeCredential, true, nil)
	require.NoError(t, err)
	require.NotNil(t, account)
	require.Nil(t, account.Drep, "PV9 DRep deregistration clears the stale reverse delegation")
}

// TestBackfillResetsDormancyBeforeRegistrationCertificates replays a PV9
// transaction that registers a DRep and carries a proposal. The ledger resets
// the dormant-epoch count before the transaction's certificates, so the
// registration's expiry takes no dormant epochs.
func TestBackfillResetsDormancyBeforeRegistrationCertificates(t *testing.T) {
	t.Parallel()

	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	drepCredential := bytes.Repeat([]byte{0x79}, lcommon.Blake2b224Size)
	require.NoError(t, db.SetImportedDormantDRepEpochs(context.Background(), 3, nil))

	pparams := &conway.ConwayProtocolParameters{
		ProtocolVersion:         lcommon.ProtocolParametersProtocolVersion{Major: 9},
		DRepDeposit:             500,
		DRepInactivityPeriod:    20,
		GovActionValidityPeriod: 20,
	}
	rewardAddress, err := lcommon.NewAddressFromBytes(
		append([]byte{0xE1}, bytes.Repeat([]byte{0x7A}, lcommon.Blake2b224Size)...),
	)
	require.NoError(t, err)
	var anchorHash [32]byte
	copy(anchorHash[:], bytes.Repeat([]byte{0x7B}, lcommon.Blake2b256Size))
	proposal := conway.ConwayProposalProcedure{
		PPDeposit:       1,
		PPRewardAccount: rewardAddress,
		PPGovAction: conway.ConwayGovAction{
			Type:   uint(lcommon.GovActionTypeInfo),
			Action: &lcommon.InfoGovAction{Type: uint(lcommon.GovActionTypeInfo)},
		},
		PPAnchor: lcommon.GovAnchor{
			Url:      "https://example.com/backfill-dormancy",
			DataHash: anchorHash,
		},
	}
	credentialHash := lcommon.NewBlake2b224(drepCredential)
	tx := mockledger.NewTransactionBuilder().WithCertificates(
		&lcommon.RegistrationDrepCertificate{
			CertType:       uint(lcommon.CertificateTypeRegistrationDrep),
			DrepCredential: lcommon.Credential{CredType: 0, Credential: credentialHash},
			Amount:         500,
		},
	)
	tx.WithId(bytes.Repeat([]byte{0x7C}, lcommon.Blake2b256Size))
	tx.WithType(gledger.TxTypeConway)
	tx.WithValid(true)
	tx.WithProposalProcedures(proposal)
	point := ocommon.Point{
		Slot: 100,
		Hash: bytes.Repeat([]byte{0x7D}, lcommon.Blake2b256Size),
	}
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if err := backfill.processBlockTxsBatched(context.Background(),
			[]lcommon.Transaction{tx},
			point,
			100,
			uint(conway.EraIdConway),
			pparams,
			&database.BlockIngestionResult{
				TxOffsets: map[[32]byte]database.CborOffset{
					txHash: {BlockSlot: point.Slot, BlockHash: blockHash, ByteLength: 1},
				},
				UtxoOffsets: make(map[database.UtxoRef]database.CborOffset),
			},
			acc,
			txn,
			false,
		); err != nil {
			return err
		}
		return db.FlushBatch(acc, txn)
	}))

	drep, err := db.GetDrepByCredential(context.Background(), 0, drepCredential, true, nil)
	require.NoError(t, err)
	require.NotNil(t, drep)
	assert.Equal(t, uint64(100), drep.LastActivityEpoch)
	assert.Equal(t, uint64(120), drep.ExpiryEpoch, "dormant epochs counted")
}

type fixedBackfillBatchMetrics struct {
	rows  int
	bytes int64
}

func (fixedBackfillBatchMetrics) Reset() {}

func (m fixedBackfillBatchMetrics) Len() int {
	return m.rows
}

func (m fixedBackfillBatchMetrics) EstimatedSizeBytes() int64 {
	return m.bytes
}

func TestBackfillRowBufferFull(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		rows  int
		bytes int64
		want  bool
	}{
		{
			name:  "below both limits",
			rows:  DefaultBackfillBatchRows - 1,
			bytes: DefaultBackfillBatchBytes - 1,
		},
		{
			name: "row limit",
			rows: DefaultBackfillBatchRows,
			want: true,
		},
		{
			name:  "queued byte limit",
			bytes: DefaultBackfillBatchBytes,
			want:  true,
		},
		{
			// Bytes already written to the transaction do not force a
			// flush: the queue would only be split into smaller statements.
			name:  "small queue in a large transaction",
			rows:  1,
			bytes: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			acc := fixedBackfillBatchMetrics{
				rows: test.rows, bytes: test.bytes,
			}
			assert.Equal(t, test.want, backfillRowBufferFull(acc))
		})
	}
}

func TestBackfillFlushesFullRowBatchWithinBlock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	backfill.SetDelegatorInactivityEnabled(false)
	acc := db.NewBatchAccumulator()
	tracker, ok := acc.(interface{ EnableSizeTracking() })
	require.True(t, ok)
	tracker.EnableSizeTracking()
	txn := db.Transaction(ctx, true)
	defer txn.Release()
	defer acc.Reset()

	witnesses := make([]lcommon.VkeyWitness, 0, DefaultBackfillBatchRows)
	for i := range DefaultBackfillBatchRows {
		witnesses = append(witnesses, lcommon.VkeyWitness{
			Vkey:      []byte{byte(i >> 8), byte(i), 0x01},
			Signature: []byte{byte(i >> 8), byte(i), 0x02},
		})
	}
	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(bytes.Repeat([]byte{0xC3}, 32)).
		WithIndex(0).
		Build()
	require.NoError(t, err)
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xD4}, lcommon.AddressHashSize),
		bytes.Repeat([]byte{0xE5}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(address.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	txBuilder := mockledger.NewTransactionBuilder()
	txBuilder.WithId(bytes.Repeat([]byte{0xA1}, 32))
	txBuilder.WithInputs(input)
	txBuilder.WithOutputs(output)
	txBuilder.WithValid(true)
	txBuilder.WithWitnesses(
		mockledger.NewMockTransactionWitnessSet().WithVkeyWitnesses(witnesses...),
	)
	tx, err := txBuilder.Build()
	require.NoError(t, err)

	point := ocommon.Point{
		Slot: 100,
		Hash: bytes.Repeat([]byte{0xB2}, 32),
	}
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	utxoOffsets := make(map[database.UtxoRef]database.CborOffset)
	for _, produced := range tx.Produced() {
		var producedTxHash [32]byte
		copy(producedTxHash[:], produced.Id.Id().Bytes())
		utxoOffsets[database.UtxoRef{
			TxId:      producedTxHash,
			OutputIdx: produced.Id.Index(),
		}] = database.CborOffset{
			BlockSlot:  point.Slot,
			BlockHash:  blockHash,
			ByteLength: 1,
		}
	}
	offsets := &database.BlockIngestionResult{
		TxOffsets: map[[32]byte]database.CborOffset{
			txHash: {
				BlockSlot:  point.Slot,
				BlockHash:  blockHash,
				ByteLength: 1,
			},
		},
		UtxoOffsets: utxoOffsets,
	}

	require.NoError(t, backfill.processBlockTxsBatched(
		ctx,
		[]lcommon.Transaction{tx},
		point,
		0,
		eras.ConwayEraDesc.Id,
		nil,
		offsets,
		acc,
		txn,
		true,
	))
	sizer, ok := acc.(backfillBatchSizer)
	require.True(t, ok)
	assert.Zero(t, sizer.Len())
	assert.Greater(t, backfill.batchTxnEstimatedBytes, int64(0))

	stored, err := db.GetTransactionByHash(ctx, tx.Hash().Bytes(), txn)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Len(t, stored.KeyWitnesses, DefaultBackfillBatchRows)

	require.NoError(t, txn.Rollback())
	stored, err = db.GetTransactionByHash(ctx, tx.Hash().Bytes(), nil)
	require.NoError(t, err)
	assert.Nil(t, stored, "the row flush must remain inside the caller transaction")
}

func TestBackfillFlushesByteBatchWithinTransactionLevel(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	backfill.SetDelegatorInactivityEnabled(false)
	acc := db.NewBatchAccumulator()
	tracker, ok := acc.(interface{ EnableSizeTracking() })
	require.True(t, ok)
	tracker.EnableSizeTracking()
	txn := db.Transaction(ctx, true)
	defer txn.Release()
	defer acc.Reset()

	// One large datum makes the estimated byte threshold, rather than the row
	// threshold, flush the real SQL accumulator.
	payloadSize := uint32(DefaultBackfillBatchBytes + 1)
	rawDatum := make([]byte, 5+payloadSize)
	rawDatum[0] = 0x5a
	binary.BigEndian.PutUint32(rawDatum[1:5], payloadSize)
	var datum lcommon.Datum
	datum.SetCbor(rawDatum)

	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(bytes.Repeat([]byte{0xC3}, 32)).
		WithIndex(0).
		Build()
	require.NoError(t, err)
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xD4}, lcommon.AddressHashSize),
		bytes.Repeat([]byte{0xE5}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(address.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	txBuilder := mockledger.NewTransactionBuilder()
	txBuilder.WithId(bytes.Repeat([]byte{0xA1}, 32))
	txBuilder.WithInputs(input)
	txBuilder.WithOutputs(output)
	txBuilder.WithValid(true)
	txBuilder.WithWitnesses(
		mockledger.NewMockTransactionWitnessSet().WithPlutusData(datum),
	)
	tx, err := txBuilder.Build()
	require.NoError(t, err)

	point := ocommon.Point{
		Slot: 100,
		Hash: bytes.Repeat([]byte{0xB2}, 32),
	}
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	utxoOffsets := make(map[database.UtxoRef]database.CborOffset)
	for _, produced := range tx.Produced() {
		var producedTxHash [32]byte
		copy(producedTxHash[:], produced.Id.Id().Bytes())
		utxoOffsets[database.UtxoRef{
			TxId:      producedTxHash,
			OutputIdx: produced.Id.Index(),
		}] = database.CborOffset{
			BlockSlot:  point.Slot,
			BlockHash:  blockHash,
			ByteLength: 1,
		}
	}
	offsets := &database.BlockIngestionResult{
		TxOffsets: map[[32]byte]database.CborOffset{
			txHash: {
				BlockSlot:  point.Slot,
				BlockHash:  blockHash,
				ByteLength: 1,
			},
		},
		UtxoOffsets: utxoOffsets,
		// The datum is not in a block: it names it in the test archive.
		Payloads: testPayloads(t, db),
	}

	require.NoError(t, backfill.processBlockTxsBatched(
		ctx,
		[]lcommon.Transaction{tx},
		point,
		0,
		eras.ConwayEraDesc.Id,
		nil,
		offsets,
		acc,
		txn,
		true,
	))
	sizer, ok := acc.(backfillBatchSizer)
	require.True(t, ok)
	assert.Zero(t, sizer.Len())
	assert.GreaterOrEqual(
		t,
		backfill.batchTxnEstimatedBytes,
		DefaultBackfillBatchBytes,
	)

	stored, err := db.GetTransactionByHash(ctx, tx.Hash().Bytes(), txn)
	require.NoError(t, err)
	require.NotNil(t, stored)

	require.NoError(t, txn.Rollback())
	stored, err = db.GetTransactionByHash(ctx, tx.Hash().Bytes(), nil)
	require.NoError(t, err)
	assert.Nil(t, stored, "the row flush must remain inside the caller transaction")
}

func TestBackfillKeepsSmallQueueInTransactionPastByteEstimate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.Default())
	backfill.SetDelegatorInactivityEnabled(false)
	backfill.batchTxnEstimatedBytes = DefaultBackfillBatchBytes
	acc := db.NewBatchAccumulator()
	tracker, ok := acc.(interface{ EnableSizeTracking() })
	require.True(t, ok)
	tracker.EnableSizeTracking()
	txn := db.Transaction(ctx, true)
	defer txn.Release()
	defer acc.Reset()

	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(bytes.Repeat([]byte{0xC3}, 32)).
		WithIndex(0).
		Build()
	require.NoError(t, err)
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xD4}, lcommon.AddressHashSize),
		bytes.Repeat([]byte{0xE5}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(address.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	tx, err := mockledger.NewTransactionBuilder().
		WithId(bytes.Repeat([]byte{0xA1}, 32)).
		WithInputs(input).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)

	point := ocommon.Point{
		Slot: 100,
		Hash: bytes.Repeat([]byte{0xB2}, 32),
	}
	var blockHash [32]byte
	copy(blockHash[:], point.Hash)
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	offset := database.CborOffset{
		BlockSlot:  point.Slot,
		BlockHash:  blockHash,
		ByteLength: 1,
	}
	utxoOffsets := make(map[database.UtxoRef]database.CborOffset)
	for _, produced := range tx.Produced() {
		var producedTxHash [32]byte
		copy(producedTxHash[:], produced.Id.Id().Bytes())
		utxoOffsets[database.UtxoRef{
			TxId:      producedTxHash,
			OutputIdx: produced.Id.Index(),
		}] = offset
	}
	offsets := &database.BlockIngestionResult{
		TxOffsets:   map[[32]byte]database.CborOffset{txHash: offset},
		UtxoOffsets: utxoOffsets,
	}

	require.NoError(t, backfill.processBlockTxsBatched(
		ctx,
		[]lcommon.Transaction{tx},
		point,
		0,
		eras.ConwayEraDesc.Id,
		nil,
		offsets,
		acc,
		txn,
		true,
	))
	// The transaction is already past its byte estimate, but the queue is
	// small, so its rows stay queued for one multi-row flush later.
	sizer, ok := acc.(backfillBatchSizer)
	require.True(t, ok)
	assert.Positive(t, sizer.Len())
	assert.Equal(t, DefaultBackfillBatchBytes, backfill.batchTxnEstimatedBytes)
}

// TestStoredEpochPParamsIgnoresEraWithoutDecoder keeps resolvePParams from
// failing on a stored row for an era with no parameter decoder (Byron), which
// backfill never derives parameters for anyway.
func TestStoredEpochPParamsIgnoresEraWithoutDecoder(t *testing.T) {
	t.Parallel()

	db := newIndexerTestDB(t)
	require.NoError(t, db.SetPParams([]byte{0x80}, 0, 0, eras.ByronEraDesc.Id, nil))
	bf := NewBackfill(db, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pp, ok, err := bf.storedEpochPParams(
		t.Context(), 0, eras.ByronEraDesc.Id, nil,
	)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, pp)
}

// The IndexerDB reads the ledger's block store, where the ledger keeps the
// mark for its own rows. The API backfill must not take that mark for the
// IndexerDB's rows, or it would leave their offsets unwritten.
func TestImmutableUtxoOffsetsMarkIsPerDatabase(t *testing.T) {
	t.Parallel()

	ledgerDB := newTestDB(t)
	indexerDB, err := dbtest.NewIndexerDatabase(
		t, ledgerDB, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)

	require.NoError(t, MarkImmutableUtxoOffsetsComplete(ledgerDB, 4242))
	_, marked, err := ImmutableUtxoOffsetsTipSlot(indexerDB)
	require.NoError(t, err)
	require.False(t, marked, "the IndexerDB took the ledger's mark")

	require.NoError(t, MarkImmutableUtxoOffsetsComplete(indexerDB, 7))
	slot, marked, err := ImmutableUtxoOffsetsTipSlot(indexerDB)
	require.NoError(t, err)
	require.True(t, marked)
	require.Equal(t, uint64(7), slot)
	slot, marked, err = ImmutableUtxoOffsetsTipSlot(ledgerDB)
	require.NoError(t, err)
	require.True(t, marked)
	require.Equal(t, uint64(4242), slot)
}

func TestBackfillProcessBlockTxsBatchedStoresDijkstraSubtransaction(
	t *testing.T,
) {
	t.Parallel()
	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	rewardAddress, err := lcommon.NewAddressFromBytes(
		append([]byte{0xe0}, bytes.Repeat([]byte{0x42}, 28)...),
	)
	require.NoError(t, err)
	proposal := dijkstra.DijkstraProposalProcedure{
		PPDeposit:       42,
		PPRewardAccount: rewardAddress,
		PPGovAction: dijkstra.DijkstraGovAction{
			Type: uint(lcommon.GovActionTypeInfo),
			Action: &lcommon.InfoGovAction{
				Type: uint(lcommon.GovActionTypeInfo),
			},
		},
		PPAnchor: lcommon.GovAnchor{
			Url:      "https://example.invalid/dijkstra-backfill-child",
			DataHash: [32]byte(bytes.Repeat([]byte{0x24}, 32)),
		},
	}
	proposalCbor, err := cbor.Encode(proposal)
	require.NoError(t, err)
	childBody, err := cbor.Encode(map[uint]any{
		0:  []any{},
		1:  []any{map[uint]any{0: append([]byte{0x60}, bytes.Repeat([]byte{0x25}, 28)...), 1: uint64(1_000_000)}},
		20: []cbor.RawMessage{proposalCbor},
	})
	require.NoError(t, err)
	childTx, err := cbor.Encode([]any{
		cbor.RawMessage(childBody), map[uint]any{}, nil,
	})
	require.NoError(t, err)
	rootBody, err := cbor.Encode(map[uint]any{
		0:  []any{},
		1:  []any{},
		2:  uint64(0),
		23: cbor.NewSetType([]cbor.RawMessage{childTx}, true),
	})
	require.NoError(t, err)
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(rootBody), map[uint]any{}, nil,
	})
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(gledger.TxTypeDijkstra, txCbor)
	require.NoError(t, err)
	dijkstraTx := tx.(*dijkstra.DijkstraTransaction)
	childHash := dijkstraTx.Body.TxSubTransactions.Items()[0].Body.Id()
	rootHash := tx.Hash()
	block := &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber:  1,
					Slot:         1000,
					ProtoVersion: babbage.BabbageProtoVersion{Major: 12},
				},
			},
		},
		BlockBody: dijkstra.DijkstraBlockBody{
			Transactions: []dijkstra.DijkstraTransaction{*dijkstraTx},
		},
	}
	blockBodyCbor, err := block.BlockBody.MarshalCBOR()
	require.NoError(t, err)
	block.BlockHeader.Body.BlockBodySize = uint64(len(blockBodyCbor))
	blockCbor, err := block.MarshalCBOR()
	require.NoError(t, err)
	block.SetCbor(blockCbor)
	point := ocommon.Point{
		Slot: 1000,
		Hash: bytes.Repeat([]byte{0x26}, 32),
	}
	require.NoError(t, consensusOf(t, db).BlockCreate(models.Block{
		Slot:   point.Slot,
		Hash:   point.Hash,
		Number: 1,
		Cbor:   blockCbor,
		Type:   uint(block.Type()),
	}, nil))
	offsets, err := database.NewBlockIndexer(point.Slot, point.Hash).ComputeOffsets(
		blockCbor,
		block,
	)
	require.NoError(t, err)
	pparams := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			GovActionValidityPeriod: 20,
			DRepInactivityPeriod:    20,
		},
	}
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if err := backfill.processBlockTxsBatched(context.Background(), []lcommon.Transaction{tx},
			point,
			12,
			dijkstra.EraIdDijkstra,
			pparams,
			offsets,
			acc,
			txn,
			true,
		); err != nil {
			return err
		}
		return db.FlushBatch(acc, txn)
	}))

	childRow, err := db.Metadata().GetTransactionByHash(childHash.Bytes(), nil)
	require.NoError(t, err)
	require.Equal(t, uint32(0), childRow.BlockIndex)
	rootRow, err := db.Metadata().GetTransactionByHash(rootHash.Bytes(), nil)
	require.NoError(t, err)
	require.Equal(t, uint32(1), rootRow.BlockIndex)
	childUtxo, err := db.Metadata().GetUtxo(childHash.Bytes(), 0, nil)
	require.NoError(t, err)
	require.NotNil(t, childUtxo)
	rootUtxo, err := db.Metadata().GetUtxo(rootHash.Bytes(), 0, nil)
	require.NoError(t, err)
	require.Nil(t, rootUtxo)
	proposalRow, err := db.GetGovernanceProposal(context.Background(), childHash.Bytes(), 0, nil)
	require.NoError(t, err)
	require.Equal(t, childHash.Bytes(), proposalRow.TxHash)
}

// Backfill replays history that the imported snapshot's account balances
// already include, so a direct deposit in a replayed body must not credit the
// account a second time.
func TestBackfillProcessBlockTxsBatchedLeavesSnapshotBalanceForDirectDeposit(
	t *testing.T,
) {
	t.Parallel()
	db := newIndexerTestDB(t)
	backfill := NewBackfill(db, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	stakeKey := bytes.Repeat([]byte{0x42}, 28)
	require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
		StakingKey:    stakeKey,
		CredentialTag: 0,
		AddedSlot:     1,
		Reward:        5,
		Active:        true,
	}))
	body, err := cbor.Encode(map[uint]any{
		0: []any{},
		1: []any{},
		2: uint64(0),
		25: map[cbor.ByteString]uint64{
			cbor.NewByteString(append([]byte{0xe0}, stakeKey...)): 20,
		},
	})
	require.NoError(t, err)
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(body), map[uint]any{}, nil,
	})
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(gledger.TxTypeDijkstra, txCbor)
	require.NoError(t, err)
	dijkstraTx := tx.(*dijkstra.DijkstraTransaction)
	block := &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber:  1,
					Slot:         1000,
					ProtoVersion: babbage.BabbageProtoVersion{Major: 12},
				},
			},
		},
		BlockBody: dijkstra.DijkstraBlockBody{
			Transactions: []dijkstra.DijkstraTransaction{*dijkstraTx},
		},
	}
	blockBodyCbor, err := block.BlockBody.MarshalCBOR()
	require.NoError(t, err)
	block.BlockHeader.Body.BlockBodySize = uint64(len(blockBodyCbor))
	blockCbor, err := block.MarshalCBOR()
	require.NoError(t, err)
	block.SetCbor(blockCbor)
	point := ocommon.Point{Slot: 1000, Hash: bytes.Repeat([]byte{0x26}, 32)}
	require.NoError(t, consensusOf(t, db).BlockCreate(models.Block{
		Slot: point.Slot, Hash: point.Hash, Number: 1, Cbor: blockCbor,
		Type: uint(block.Type()),
	}, nil))
	offsets, err := database.NewBlockIndexer(point.Slot, point.Hash).ComputeOffsets(
		blockCbor,
		block,
	)
	require.NoError(t, err)
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if err := backfill.processBlockTxsBatched(context.Background(), []lcommon.Transaction{tx}, point, 12, dijkstra.EraIdDijkstra,
			&dijkstra.DijkstraProtocolParameters{}, offsets, acc, txn, true,
		); err != nil {
			return err
		}
		return db.FlushBatch(acc, txn)
	}))
	account, err := db.GetAccountByCredential(context.Background(), 0, stakeKey, false, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(5), uint64(account.Reward))
}

func closeTestDB(db *database.Database) error {
	return dbtest.CloseDatabase(db)
}

// Stored Dijkstra parameters carried forward by backfill include the genesis
// Plutus V4 cost model when the row has none.
func TestStoredEpochPParamsRestoresGenesisV4CostModel(t *testing.T) {
	t.Parallel()

	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	genesisV4 := cfg.DijkstraGenesis().PlutusV4CostModel
	require.NotEmpty(t, genesisV4)
	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
	require.NoError(t, err)
	stored := translated.(*dijkstra.DijkstraProtocolParameters)
	stored.CostModels = map[uint][]int64{2: {71, 72}}
	raw, err := cbor.Encode(stored)
	require.NoError(t, err)

	db := newIndexerTestDB(t)
	require.NoError(t, db.SetPParams(raw, 7*86400, 7, eras.DijkstraEraDesc.Id, nil))
	bf := NewBackfill(db, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pp, ok, err := bf.storedEpochPParams(
		t.Context(), 7, eras.DijkstraEraDesc.Id, nil,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(
		t, genesisV4,
		pp.(*dijkstra.DijkstraProtocolParameters).CostModels[3],
	)
}
