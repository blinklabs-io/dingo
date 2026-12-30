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

package ledger

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// seedRetiringPoolWithoutDeposit is fxRetiringPool for a pool whose state
// holds no deposit.
func seedRetiringPoolWithoutDeposit(
	t testing.TB,
	db *database.Database,
	keyHash, rewardAccount []byte,
	regSlot, retireEpoch, retireSlot uint64,
) {
	t.Helper()
	reg := &models.PoolRegistration{
		PoolKeyHash:   bytes.Clone(keyHash),
		RewardAccount: bytes.Clone(rewardAccount),
		AddedSlot:     regSlot,
	}
	fxSeed(t, db, LedgerChanges{
		Pools: []PoolChange{
			{Slot: regSlot, State: PoolState{
				Pool:   bytes.Clone(keyHash),
				Params: CleanPoolRegistration(reg),
			}},
			{Slot: retireSlot, State: PoolState{
				Pool:          bytes.Clone(keyHash),
				Params:        CleanPoolRegistration(reg),
				RetiringEpoch: &retireEpoch,
			}},
		},
		PoolEvents: []PoolEventChange{
			{
				Pool:  bytes.Clone(keyHash),
				Event: PoolEvent{Slot: regSlot, Registration: reg},
			},
			{
				Pool: bytes.Clone(keyHash),
				Event: PoolEvent{
					Slot: retireSlot, RetiringEpoch: retireEpoch,
				},
			},
		},
	})
}

// A retiring pool whose set state has no deposit must fail the boundary
// rather than refund zero to its reward account.
func TestApplyPoolRetirementsFailsWithoutPoolDeposit(t *testing.T) {
	t.Parallel()

	ls, db, _ := newPoolreapTestLedger(t)
	const newEpoch = uint64(5)
	seedRetiringPoolWithoutDeposit(
		t, db, reapCred28(0xAB), reapCred28(0x12), 100, newEpoch, 200,
	)

	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyPoolRetirements(
			context.Background(), txn, newEpoch, 1_000,
			eras.ConwayEraDesc.Id,
		)
	})
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A registered DRep with no recorded deposit fails GetDRepState, in both the
// unrestricted and the credential-filtered form, rather than reporting zero.
func TestQueryDRepStateFailsWithoutDRepDeposit(t *testing.T) {
	t.Parallel()

	cred := drepRefundTestCredential(0xe5)
	for name, creds := range map[string][]lcommon.Credential{
		"unrestricted": nil,
		"filtered":     {cred},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			drepSeedRegistered(t, db, cred, nil, 100, true)
			ls := &LedgerState{db: db}
			attachTestLiveSet(t, ls)
			ls.currentPParams = &conway.ConwayProtocolParameters{
				DRepDeposit: 500_000_000,
			}
			ls.publishSnapshotsLocked()

			_, err := ls.queryShelleyDRepState(
				context.Background(), creds, QueryPoint{}, nil,
			)
			require.ErrorIs(t, err, ErrRegisteredDepositMissing)
		})
	}
}

// A registered stake account whose baseline has no deposit fails
// GetStakeDelegDeposits rather than reporting zero.
func TestQueryStakeDelegDepositsFailsWithoutAccountDeposit(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	key := reapCred28(0x31)
	ref := models.NewStakeCredentialRef(0, key)
	fxSeed(t, db, LedgerChanges{
		Accounts: []AccountChange{{Slot: 100, Account: models.Account{
			StakingKey: key, Active: true, AddedSlot: 100,
		}}},
		ImportBaselines: []ImportBaselineChange{{
			Slot:     100,
			Baseline: ImportBaseline{Ref: ref, Active: true, AddedSlot: 100},
		}},
	})
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)

	_, err := ls.queryShelleyStakeDelegDeposits(
		context.Background(),
		[]olocalstatequery.StakeCredential{{
			Tag:   uint64(0),
			Bytes: gledger.NewBlake2b224(key),
		}},
		QueryPoint{}, nil,
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A DRep registered by a certificate whose deposit was never recorded fails
// GetDRepState at a pinned slot, as it does at the tip.
func TestQueryDRepStatePinnedFailsWithoutDRepDeposit(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	drep := repeatedBytes(28, 0xD7)
	cred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(drep),
	}
	// An empty deposit map is a certificate whose deposit was not computed.
	seedAccountTxAt(t, db, drep, 100, map[int]uint64{},
		func(tx *mockledger.MockTransaction) {
			tx.WithCertificates(&lcommon.RegistrationDrepCertificate{
				DrepCredential: cred, Amount: 500_000_000,
			})
		})
	require.NoError(t, seedDB(t, db).UpdateDRepActivity(
		t.Context(), 0, drep, 1, 20, 100, nil,
	))

	_, err := ls.queryShelleyDRepState(
		t.Context(), nil, QueryPoint{Slot: 150}, nil,
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A pool registered with no recorded deposit fails GetPoolState, at the tip
// and at a pinned point, instead of omitting or zeroing its deposit.
func TestQueryPoolStateFailsWithoutPoolDeposit(t *testing.T) {
	t.Parallel()

	ls := newStakePoolStateLedger(t)
	placeStakePoolStateTip(t, ls, 160)
	seedBlockAtSlot(t, ls, 130, repeatedBytes(32, 130))
	pool := repeatedBytes(28, 0x11)
	fxSeed(t, ls.db, LedgerChanges{PoolEvents: []PoolEventChange{{
		Pool: pool,
		Event: PoolEvent{
			Slot: 100,
			Registration: &models.PoolRegistration{
				PoolKeyHash:   pool,
				VrfKeyHash:    repeatedBytes(32, 0xAA),
				RewardAccount: repeatedBytes(28, 0x22),
				AddedSlot:     100,
			},
		},
	}}})
	for name, at := range map[string]QueryPoint{
		"tip":    {},
		"pinned": poolStateAt(130),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ls.Query(t.Context(), poolStateQuery([][]byte{pool}), at)
			require.ErrorIs(t, err, ErrRegisteredDepositMissing)
		})
	}
}

// Vote processing cannot recreate a DRep the set lost: the deposit it paid is
// not recoverable, so the repair fails closed and stages nothing.
func TestInsertDrepIfAbsentFailsWithoutRecordedDeposit(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)
	missing := repeatedBytes(28, 0xD8)
	err := ls.ledgerDB().InsertDrepIfAbsent(
		t.Context(), 0, missing, 100, "", nil, true, nil,
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
	got, err := ls.ledgerDB().GetDrepByCredential(
		t.Context(), 0, missing, true, nil,
	)
	require.ErrorIs(t, err, models.ErrDrepNotFound)
	require.Nil(t, got)

	// A DRep the set holds is left as it is.
	present := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(repeatedBytes(28, 0xD9)),
	}
	drepSeedRegistered(t, db, present, new(uint64(500_000_000)), 100, true)
	require.NoError(t, ls.ledgerDB().InsertDrepIfAbsent(
		t.Context(), 0, present.Credential[:], 200, "", nil, true, nil,
	))
}

// applyRegistrationsAsBoundaryBlock applies, as a block of the era before the
// ledger's, a transaction that registers a stake credential and a DRep, with
// the ledger holding currentPParams as the parameters of currentEra.
func applyRegistrationsAsBoundaryBlock(
	t *testing.T,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
) (*database.Database, error) {
	t.Helper()
	db := newTestDB(t)
	ls := &LedgerState{
		db:             db,
		currentEpoch:   models.Epoch{EpochId: 100},
		currentEra:     currentEra,
		currentPParams: currentPParams,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	attachTestLiveSet(t, ls)
	ls.epochCache = []models.Epoch{{
		EpochId: 100, StartSlot: 0, LengthInSlots: 10_000,
		EraId: currentEra.Id,
	}}
	ls.publishSnapshotsLocked()

	tx := mockledger.NewTransactionBuilder()
	tx.WithId(bytes.Repeat([]byte{0x54}, lcommon.Blake2b256Size))
	tx.WithValid(true)
	tx.WithCertificates(
		&lcommon.StakeRegistrationCertificate{
			CertType: uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.NewBlake2b224(repeatedBytes(28, 0x61)),
			},
		},
		&lcommon.RegistrationDrepCertificate{
			CertType: uint(lcommon.CertificateTypeRegistrationDrep),
			DrepCredential: lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.NewBlake2b224(repeatedBytes(28, 0x62)),
			},
			Amount: 1,
		},
	)
	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	point := ocommon.Point{Slot: 100, Hash: repeatedBytes(32, 0x55)}
	delta := NewLedgerDelta(point, eras.BabbageEraDesc.Id, point.Slot)
	defer delta.Release()
	delta.addTransaction(tx, 0)
	delta.Offsets = &database.BlockIngestionResult{
		TxOffsets:   map[[32]byte]database.CborOffset{txHash: {}},
		UtxoOffsets: make(map[database.UtxoRef]database.CborOffset),
	}
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	return db, txn.Do(func(txn *database.Txn) error {
		return delta.apply(context.Background(), ls, txn)
	})
}

// The block that opens an epoch can be of the era before the ledger's. Its
// certificates are applied under the ledger's parameters, so their deposits
// are the ledger era's, not an unknown one.
func TestLedgerDeltaRecordsDepositUnderTheLedgerEraForABoundaryBlock(
	t *testing.T,
) {
	t.Parallel()

	pparams := mockledger.NewMockConwayProtocolParams()
	pparams.ProtocolVersion.Major = 9
	pparams.KeyDeposit = 2_000_000
	pparams.DRepDeposit = 500_000_000
	pparams.DRepInactivityPeriod = 20
	pparams.GovActionValidityPeriod = 20
	db, err := applyRegistrationsAsBoundaryBlock(
		t, eras.ConwayEraDesc, &pparams,
	)
	require.NoError(t, err)

	history, err := seedDB(t, db).GetAccountRegistrationHistoryByCredential(
		context.Background(), 0, repeatedBytes(28, 0x61), 1, 0, "desc", nil,
	)
	require.NoError(t, err)
	require.Len(t, history, 1)
	require.NotNil(t, history[0].Deposit)
	require.Equal(t, uint64(2_000_000), *history[0].Deposit)
	deposit, err := seedDB(t, db).GetDrepLastRegistrationDeposit(
		context.Background(), 0, repeatedBytes(28, 0x62), nil,
	)
	require.NoError(t, err)
	require.NotNil(t, deposit)
	require.Equal(t, uint64(500_000_000), *deposit)
}

// A registration certificate whose deposit cannot be computed under the
// ledger's own era and parameters fails block application instead of recording
// a registered entity with none.
func TestLedgerDeltaFailsARegistrationWithoutADeposit(t *testing.T) {
	t.Parallel()

	// Shelley parameters under a Conway ledger era: not the era's own.
	_, err := applyRegistrationsAsBoundaryBlock(
		t, eras.ConwayEraDesc,
		&shelley.ShelleyProtocolParameters{
			ProtocolMajor: 9,
			KeyDeposit:    2_000_000,
		},
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// The epoch-boundary rollover reads the DRep state for the governance
// snapshot and fails on a DRep with no recorded deposit rather than snapshot
// a zero.
func TestEpochBoundaryFailsOnADRepWithoutDeposit(t *testing.T) {
	t.Parallel()

	h := newBoundaryReplayHarness(t)
	drepSeedRegistered(t, h.ls.db, drepRefundTestCredential(0xe6), nil, 50, true)
	pparams := mockledger.NewMockConwayProtocolParams()
	pparams.ProtocolVersion.Major = 10
	h.ls.Lock()
	h.ls.currentEra = eras.ConwayEraDesc
	h.ls.currentPParams = &pparams
	h.ls.Unlock()

	txn := h.ls.db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		_, err := h.ls.processEpochRolloverForTargetWithClassicPParamsContext(
			context.Background(), txn, h.ls.currentEpoch, h.next, h.next,
			h.ls.ledgerEpoch, h.ls.currentEra, h.ls.currentPParams,
			false, false, nil,
		)
		return err
	})
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
	require.ErrorContains(t, err, "read boundary DRep state")
}

// A pool registered with no recorded deposit fails GetStakePoolState instead
// of reporting a zero deposit.
func TestQueryStakePoolStateFailsWithoutPoolDeposit(t *testing.T) {
	t.Parallel()

	ls := newStakePoolStateLedger(t)
	pool := repeatedBytes(28, 0x12)
	reg := &models.PoolRegistration{
		PoolKeyHash:   pool,
		VrfKeyHash:    repeatedBytes(32, 0xAA),
		RewardAccount: repeatedBytes(28, 0x22),
		AddedSlot:     1,
	}
	fxSeed(t, ls.db, LedgerChanges{
		Pools: []PoolChange{{Slot: 1, State: PoolState{
			Pool: pool, Params: CleanPoolRegistration(reg),
		}}},
		PoolEvents: []PoolEventChange{{
			Pool: pool, Event: PoolEvent{Slot: 1, Registration: reg},
		}},
	})

	_, err := ls.Query(
		t.Context(),
		inLedgerEra(t, ls, stakePoolStateQuery(false, [][]byte{pool})),
		QueryPoint{},
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A DRep the set holds without a recorded deposit takes the snapshot's on
// import, so reads of it stop failing; a held DRep keeps a deposit it
// recorded.
func TestImportDrepStagesDepositOnlyForAHeldDRepWithoutOne(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		held *uint64
		want uint64
	}{
		"held without a deposit": {held: nil, want: 700},
		"held with a deposit":    {held: new(uint64(500)), want: 500},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newTestDBAwaitingSet(t, dbtypes.StorageModeCore)
			imp := fxImporter(t, db)
			key := repeatedBytes(28, 0xD3)
			drepSeedRegistered(t, db, lcommon.Credential{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.NewBlake2b224(key),
			}, tc.held, 50, true)

			require.NoError(t, imp.ImportDrep(&models.Drep{
				CredentialTag: 0, Credential: key, AddedSlot: 100, Active: true,
			}, 700, nil))

			got, err := seedDB(t, db).GetDrepLastRegistrationDeposit(
				context.Background(), 0, key, nil,
			)
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, tc.want, *got)
		})
	}
}
