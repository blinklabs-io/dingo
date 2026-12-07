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
	"io"
	"log/slog"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ownerWitnessTestRegistration(
	operator lcommon.PoolKeyHash,
	cost uint64,
) *lcommon.PoolRegistrationCertificate {
	return &lcommon.PoolRegistrationCertificate{
		CertType:   uint(lcommon.CertificateTypePoolRegistration),
		Operator:   operator,
		VrfKeyHash: lcommon.NewBlake2b256(operator.Bytes()),
		Pledge:     1_000_000,
		Cost:       cost,
		Margin:     cbor.Rat{Rat: big.NewRat(1, 20)},
		RewardAccount: lcommon.AddrKeyHash(
			lcommon.NewBlake2b224([]byte{0xe3}),
		),
		PoolOwners: []lcommon.AddrKeyHash{
			lcommon.NewBlake2b224([]byte{0xe3}),
		},
	}
}

func ownerWitnessTestWithBlsKey(
	cert *lcommon.PoolRegistrationCertificate,
) *lcommon.PoolRegistrationCertificate {
	c := *cert
	c.LeiosKey = &lcommon.LeiosKey{
		PublicKey:       bytes.Repeat([]byte{0x77}, 96),
		PossessionProof: bytes.Repeat([]byte{0x78}, 192),
	}
	return &c
}

func ownerWitnessTestTx(
	t *testing.T,
	txIDSeed byte,
	cert *lcommon.PoolRegistrationCertificate,
) lcommon.Transaction {
	t.Helper()
	input, err := mockledger.NewSimpleTransactionInput(
		bytes.Repeat([]byte{txIDSeed}, lcommon.Blake2b256Size),
		0,
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	txBuilder := mockledger.NewTransactionBuilder()
	txBuilder.WithId(bytes.Repeat([]byte{txIDSeed}, lcommon.Blake2b256Size))
	txBuilder.WithType(gledger.TxTypeDijkstra)
	txBuilder.WithValid(true)
	txBuilder.WithInputs(input)
	txBuilder.WithOutputs(output)
	txBuilder.WithCertificates(cert)
	tx, err := txBuilder.Build()
	require.NoError(t, err)
	return tx
}

// TestLedgerViewPoolOwnerWitnessExemption requires the Dijkstra owner-witness
// rule to see a pool's pending parameters: a re-registration that changes only
// the BLS key needs no owner witness, whether it follows the epoch-effective
// registration or a registration made earlier in the same epoch.
func TestLedgerViewPoolOwnerWitnessExemption(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	lv := &LedgerView{ls: ls}

	poolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe1}, 28)),
	)
	newPoolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe2}, 28)),
	)
	registration := ownerWitnessTestRegistration
	withBlsKey := ownerWitnessTestWithBlsKey
	apply := func(slot uint64, txIDSeed byte, cert *lcommon.PoolRegistrationCertificate) {
		t.Helper()
		point := ocommon.Point{
			Slot: slot,
			Hash: bytes.Repeat([]byte{txIDSeed}, lcommon.Blake2b256Size),
		}
		fxApplyTx(
			t, db, ownerWitnessTestTx(t, txIDSeed, cert), point, 0,
			map[int]uint64{0: 500_000_000},
		)
	}

	apply(10, 0x01, registration(poolKeyHash, 340_000_000)) // in force
	lv.epochStartSlot = 30

	pending, err := lv.PoolPendingParameters(poolKeyHash)
	require.NoError(t, err)
	assert.Nil(t, pending, "no registration after the epoch-effective one")
	assert.False(t,
		lcommon.PoolOwnersWitnessRequired(
			lv, 40, withBlsKey(registration(poolKeyHash, 340_000_000)),
		),
		"a BLS-only change of the active parameters needs no owner witness",
	)
	assert.True(t,
		lcommon.PoolOwnersWitnessRequired(
			lv, 40, registration(poolKeyHash, 400_000_000),
		),
		"a changed cost needs the owner witnesses",
	)

	apply(50, 0x02, registration(poolKeyHash, 360_000_000)) // pending
	pending, err = lv.PoolPendingParameters(poolKeyHash)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t, uint64(360_000_000), pending.Cost)
	assert.False(t,
		lcommon.PoolOwnersWitnessRequired(
			lv, 60, withBlsKey(registration(poolKeyHash, 360_000_000)),
		),
		"a BLS-only change of the pending parameters needs no owner witness",
	)
	assert.True(t,
		lcommon.PoolOwnersWitnessRequired(
			lv, 60, withBlsKey(registration(poolKeyHash, 340_000_000)),
		),
		"the pending parameters, not the active ones, are the baseline",
	)

	apply(55, 0x03, registration(newPoolKeyHash, 340_000_000))
	pending, err = lv.PoolPendingParameters(newPoolKeyHash)
	require.NoError(t, err)
	assert.Nil(t, pending, "a pool first registered this epoch is in force")
	assert.False(t,
		lcommon.PoolOwnersWitnessRequired(
			lv, 60, withBlsKey(registration(newPoolKeyHash, 340_000_000)),
		),
	)

	unknown := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe9}, 28)),
	)
	pending, err = lv.PoolPendingParameters(unknown)
	require.NoError(t, err)
	assert.Nil(t, pending)

	require.NoError(t, dbtest.CloseDatabase(db))
}

// TestLedgerViewPoolPendingParametersWithStagedChanges reads a pool's pending
// parameters inside the block transaction that staged them, where the pool
// history as of a slot is not served.
func TestLedgerViewPoolPendingParametersWithStagedChanges(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	poolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe5}, 28)),
	)
	fxApplyTx(
		t, db,
		ownerWitnessTestTx(t, 0x11, ownerWitnessTestRegistration(poolKeyHash, 340_000_000)),
		ocommon.Point{Slot: 10, Hash: bytes.Repeat([]byte{0x11}, lcommon.Blake2b256Size)},
		0, map[int]uint64{0: 500_000_000},
	)

	point := ocommon.Point{
		Slot: 50, Hash: bytes.Repeat([]byte{0x12}, lcommon.Blake2b256Size),
	}
	fxBlock(t, ls, point, func(_ ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
		tx := ownerWitnessTestTx(
			t, 0x12, ownerWitnessTestRegistration(poolKeyHash, 360_000_000),
		)
		require.NoError(t, ls.stageAccountTransaction(
			txn, tx, point.Slot, 0, point.Hash,
			database.BatchedTxIngestOpts{}, map[int]uint64{0: 500_000_000},
		))
		lv := &LedgerView{ls: ls, txn: txn, epochStartSlot: 30}
		pending, err := lv.PoolPendingParameters(poolKeyHash)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, uint64(360_000_000), pending.Cost)
		assert.False(t, lcommon.PoolOwnersWitnessRequired(
			lv, 60,
			ownerWitnessTestWithBlsKey(
				ownerWitnessTestRegistration(poolKeyHash, 360_000_000),
			),
		))
		return nil
	})
	require.NoError(t, dbtest.CloseDatabase(db))
}

// TestLedgerViewPoolPendingParametersSameSlotRegistrations checks a pool
// first registered twice in one block, where the epoch query returns the
// earlier row and the later one is the pending parameters.
func TestLedgerViewPoolPendingParametersSameSlotRegistrations(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	poolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe6}, 28)),
	)
	point := ocommon.Point{
		Slot: 50, Hash: bytes.Repeat([]byte{0x32}, lcommon.Blake2b256Size),
	}
	fxBlock(t, ls, point, func(_ ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
		for i, cost := range []uint64{340_000_000, 360_000_000} {
			tx := ownerWitnessTestTx(
				t, byte(0x31+i),
				ownerWitnessTestRegistration(poolKeyHash, cost),
			)
			require.NoError(t, ls.stageAccountTransaction(
				txn, tx, point.Slot, uint32(i), point.Hash,
				database.BatchedTxIngestOpts{},
				map[int]uint64{0: 500_000_000},
			))
		}
		lv := &LedgerView{ls: ls, txn: txn, epochStartSlot: 30}
		pending, err := lv.PoolPendingParameters(poolKeyHash)
		require.NoError(t, err)
		require.NotNil(t, pending, "the later same-slot registration is pending")
		assert.Equal(t, uint64(360_000_000), pending.Cost)
		assert.False(t, lcommon.PoolOwnersWitnessRequired(
			lv, 60,
			ownerWitnessTestWithBlsKey(
				ownerWitnessTestRegistration(poolKeyHash, 360_000_000),
			),
		))
		return nil
	})
	require.NoError(t, dbtest.CloseDatabase(db))
}

// TestLedgerViewPoolPendingParametersKeepStoredFields checks that the pending
// parameters keep the reward account's script credential type and the Leios
// key of the stored registration.
func TestLedgerViewPoolPendingParametersKeepStoredFields(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	lv := &LedgerView{ls: ls, epochStartSlot: 30}
	poolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xe7}, 28)),
	)
	scriptReward := func(cost uint64) *lcommon.PoolRegistrationCertificate {
		cert := ownerWitnessTestRegistration(poolKeyHash, cost)
		require.NoError(t, cert.SetRewardAccountCredential(
			lcommon.Credential{
				CredType:   lcommon.CredentialTypeScriptHash,
				Credential: lcommon.CredentialHash(cert.RewardAccount),
			},
			0,
		))
		return cert
	}
	apply := func(slot uint64, seed byte, cert *lcommon.PoolRegistrationCertificate) {
		t.Helper()
		fxApplyTx(
			t, db, ownerWitnessTestTx(t, seed, cert),
			ocommon.Point{
				Slot: slot,
				Hash: bytes.Repeat([]byte{seed}, lcommon.Blake2b256Size),
			},
			0, map[int]uint64{0: 500_000_000},
		)
	}
	// The stored credential type comes from the certificate's wire form.
	onWire := func(cert *lcommon.PoolRegistrationCertificate) *lcommon.PoolRegistrationCertificate {
		t.Helper()
		data, err := cbor.Encode(cert)
		require.NoError(t, err)
		var decoded lcommon.PoolRegistrationCertificate
		_, err = cbor.Decode(data, &decoded)
		require.NoError(t, err)
		return &decoded
	}
	withKey := func(cert *lcommon.PoolRegistrationCertificate) *lcommon.PoolRegistrationCertificate {
		cert.LeiosKey = &lcommon.LeiosKey{
			PublicKey:       bytes.Repeat([]byte{0x77}, 96),
			PossessionProof: bytes.Repeat([]byte{0x78}, 48),
		}
		return cert
	}
	apply(10, 0x41, onWire(scriptReward(340_000_000)))
	apply(50, 0x42, onWire(withKey(scriptReward(360_000_000))))

	pending, err := lv.PoolPendingParameters(poolKeyHash)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t,
		uint(lcommon.CredentialTypeScriptHash),
		pending.RewardAccountCredential().CredType,
	)
	require.NotNil(t, pending.LeiosKey)
	assert.Equal(t, bytes.Repeat([]byte{0x77}, 96), pending.LeiosKey.PublicKey)
	assert.False(t, lcommon.PoolOwnersWitnessRequired(
		lv, 60, onWire(withKey(scriptReward(360_000_000))),
	), "a BLS-only change of a script reward account needs no owner witness")
	require.NoError(t, dbtest.CloseDatabase(db))
}
