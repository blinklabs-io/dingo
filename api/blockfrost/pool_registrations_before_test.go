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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	gcbor "github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// The store's pool carries only its latest registration. For an update that
// is the update itself, so the active epoch must come from the registration
// in effect before the certificate, read from the store's history.
func TestPoolRegistrationsBeforeReadsStoreHistory(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	importAt := func(slot uint64) {
		pool := &models.Pool{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    bytes32of(32, 0x77),
			RewardAccount: bytes32of(28, 0x66),
			Pledge:        types.Uint64(1),
			Cost:          types.Uint64(2),
		}
		require.NoError(t, db.Metadata().ImportPool(pool, &models.PoolRegistration{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    pool.VrfKeyHash,
			RewardAccount: pool.RewardAccount,
			Pledge:        pool.Pledge,
			Cost:          pool.Cost,
			AddedSlot:     slot,
		}, nil))
	}
	importAt(10)
	importAt(500)

	operator := lcommon.PoolKeyHash(lcommon.NewBlake2b224(fx.poolA))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	latest, err := db.GetPool(t.Context(), operator, true, txn)
	require.NoError(t, err)

	update, err := poolRegistrationsBefore(db, txn, latest, operator, 500, 500)
	require.NoError(t, err)
	require.Equal(t, uint64(8), poolRegistrationActiveEpoch(update, 500, 5))

	first, err := poolRegistrationsBefore(db, txn, latest, operator, 10, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(3), poolRegistrationActiveEpoch(first, 10, 1))
}

// A retirement that took effect before a re-registration makes it a first
// registration even when the pool has retired again since, which is all the
// store's pool carries.
func TestPoolRegistrationsBeforeReadsEarlierRetirement(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	importAt := func(slot uint64) {
		pool := &models.Pool{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    bytes32of(32, 0x77),
			RewardAccount: bytes32of(28, 0x66),
			Pledge:        types.Uint64(1),
			Cost:          types.Uint64(2),
		}
		require.NoError(t, db.Metadata().ImportPool(pool, &models.PoolRegistration{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    pool.VrfKeyHash,
			RewardAccount: pool.RewardAccount,
			Pledge:        pool.Pledge,
			Cost:          pool.Cost,
			AddedSlot:     slot,
		}, nil))
	}
	importAt(10)
	importAt(500)
	for _, retirement := range []struct{ epoch, slot uint64 }{
		{2, 100}, // effective from epoch 2, before the registration at 500
		{9, 700}, // filed after it
	} {
		_, err := fx.raw.Exec(
			`INSERT INTO pool_retirement (pool_key_hash, certificate_id, pool_id, epoch, added_slot)
			 VALUES (?, 0, (SELECT id FROM pool WHERE pool_key_hash = ?), ?, ?)`,
			fx.poolA, fx.poolA, retirement.epoch, retirement.slot,
		)
		require.NoError(t, err)
	}

	operator := lcommon.PoolKeyHash(lcommon.NewBlake2b224(fx.poolA))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	latest, err := db.GetPool(t.Context(), operator, true, txn)
	require.NoError(t, err)

	registration, err := poolRegistrationsBefore(
		db, txn, latest, operator, 500, 500,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(7), poolRegistrationActiveEpoch(registration, 500, 5))
}

// A certified closure's pool certificates take effect at its ledger context
// slot, which its stored registration carries; the applied slot would rank
// that registration before its own certificate.
func TestPoolCertificateSlotUsesClosureContext(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	closure := &models.Transaction{Hash: fill32(0x5a), Slot: 500, Valid: true}
	insertAdapterTransaction(t, fx.raw, closure)
	plain := &models.Transaction{Hash: fill32(0x5b), Slot: 600, Valid: true}
	insertAdapterTransaction(t, fx.raw, plain)
	_, err := fx.raw.Exec(
		`INSERT INTO leios_transaction_context (transaction_id, slot) VALUES (?, ?)`,
		closure.ID, 480,
	)
	require.NoError(t, err)

	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	slot, err := poolCertificateSlot(db, txn, closure)
	require.NoError(t, err)
	require.Equal(t, uint64(480), slot)
	slot, err = poolCertificateSlot(db, txn, plain)
	require.NoError(t, err)
	require.Equal(t, uint64(600), slot)
}

// A certified closure's retirement takes effect at the closure's ledger
// context slot. Effective before a later registration and applied by the
// registration's own transaction, it ends the registration that one follows;
// applied after that transaction, it was not in the ledger when the
// registration applied.
func TestPoolRegistrationsBeforeReadsClosureRetirementAtContextSlot(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	importAt := func(slot uint64) {
		pool := &models.Pool{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    bytes32of(32, 0x77),
			RewardAccount: bytes32of(28, 0x66),
			Pledge:        types.Uint64(1),
			Cost:          types.Uint64(2),
		}
		require.NoError(t, db.Metadata().ImportPool(pool, &models.PoolRegistration{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    pool.VrfKeyHash,
			RewardAccount: pool.RewardAccount,
			Pledge:        pool.Pledge,
			Cost:          pool.Cost,
			AddedSlot:     slot,
		}, nil))
	}
	importAt(10)
	importAt(500)
	closure := &models.Transaction{Hash: fill32(0x5d), Slot: 700, Valid: true}
	insertAdapterTransaction(t, fx.raw, closure)
	_, err := fx.raw.Exec(
		`INSERT INTO leios_transaction_context (transaction_id, slot) VALUES (?, ?)`,
		closure.ID, 100,
	)
	require.NoError(t, err)
	result, err := fx.raw.Exec(
		`INSERT INTO certs (transaction_id, certificate_id, slot, cert_index, cert_type) VALUES (?, 0, 700, 0, 4)`,
		closure.ID,
	)
	require.NoError(t, err)
	certID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = fx.raw.Exec(
		`INSERT INTO pool_retirement (pool_key_hash, certificate_id, pool_id, epoch, added_slot)
		 VALUES (?, ?, (SELECT id FROM pool WHERE pool_key_hash = ?), 2, 700)`,
		fx.poolA, certID, fx.poolA,
	)
	require.NoError(t, err)

	operator := lcommon.PoolKeyHash(lcommon.NewBlake2b224(fx.poolA))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	latest, err := db.GetPool(t.Context(), operator, true, txn)
	require.NoError(t, err)

	registration, err := poolRegistrationsBefore(
		db, txn, latest, operator, 500, 700,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(7), poolRegistrationActiveEpoch(registration, 500, 5))

	registration, err = poolRegistrationsBefore(
		db, txn, latest, operator, 500, 500,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(8), poolRegistrationActiveEpoch(registration, 500, 5))
}

// A certified closure's registration takes effect at the closure's ledger
// context slot. Effective before a pool's first registration but applied
// after that registration's transaction, it was not in the ledger when the
// registration applied, so it does not make it an update.
func TestPoolRegistrationsBeforeSkipsClosureRegistrationAppliedLater(
	t *testing.T,
) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	pool := &models.Pool{
		PoolKeyHash:   fx.poolA,
		VrfKeyHash:    bytes32of(32, 0x77),
		RewardAccount: bytes32of(28, 0x66),
		Pledge:        types.Uint64(1),
		Cost:          types.Uint64(2),
	}
	require.NoError(t, db.Metadata().ImportPool(pool, &models.PoolRegistration{
		PoolKeyHash:   fx.poolA,
		VrfKeyHash:    pool.VrfKeyHash,
		RewardAccount: pool.RewardAccount,
		Pledge:        pool.Pledge,
		Cost:          pool.Cost,
		AddedSlot:     500,
	}, nil))
	operator := lcommon.PoolKeyHash(lcommon.NewBlake2b224(fx.poolA))
	closureHash := fill32(0x5e)
	closure := mockledger.NewTransactionBuilder().WithCertificates(
		&lcommon.PoolRegistrationCertificate{
			CertType: uint(lcommon.CertificateTypePoolRegistration),
			Operator: operator,
			VrfKeyHash: lcommon.VrfKeyHash(
				lcommon.NewBlake2b256(pool.VrfKeyHash),
			),
			Pledge: 1,
			Cost:   2,
			Margin: gcbor.Rat{Rat: big.NewRat(1, 100)},
			RewardAccount: lcommon.AddrKeyHash(
				lcommon.NewBlake2b224(pool.RewardAccount),
			),
		},
	)
	closure.WithId(closureHash)
	closure.WithValid(true)
	require.NoError(t, db.Metadata().SetTransactionLeiosClosureInContext(
		closure, ocommon.Point{Slot: 700, Hash: closureHash}, 0,
		map[int]uint64{0: 500}, true, 100, nil, 0,
	))

	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	latest, err := db.GetPool(t.Context(), operator, true, txn)
	require.NoError(t, err)

	first, err := poolRegistrationsBefore(db, txn, latest, operator, 500, 500)
	require.NoError(t, err)
	require.Equal(t, uint64(7), poolRegistrationActiveEpoch(first, 500, 5))

	update, err := poolRegistrationsBefore(db, txn, latest, operator, 500, 700)
	require.NoError(t, err)
	require.Equal(t, uint64(8), poolRegistrationActiveEpoch(update, 500, 5))
}
