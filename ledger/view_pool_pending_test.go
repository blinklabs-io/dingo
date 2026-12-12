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
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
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

// blsOnlyPoolReregistrationSlot is the slot, in the epoch after
// epochStartSlot 30, at which the tests below check a re-registration.
const blsOnlyPoolReregistrationSlot = 201226

func decodeHexBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// blsOnlyPoolRegistration returns registration parameters with a
// single-host name relay and pool metadata. pledge overrides the pledge.
func blsOnlyPoolRegistration(
	t *testing.T,
	pledge uint64,
) *lcommon.PoolRegistrationCertificate {
	t.Helper()
	port := uint32(3010)
	hostname := "ncoding.li"
	owner := lcommon.AddrKeyHash(lcommon.NewBlake2b224(decodeHexBytes(
		t, "85fa8716763b712348589ea5aa55c70bf13be7ca5822c75875fd1d02",
	)))
	metadataHash := lcommon.PoolMetadataHash(decodeHexBytes(
		t, "b7d110eb7f338f603a0dd1103889a0f88377d6a3cfa3f5674b096d29d4d63313",
	))
	return &lcommon.PoolRegistrationCertificate{
		CertType: uint(lcommon.CertificateTypePoolRegistration),
		Operator: lcommon.PoolKeyHash(lcommon.NewBlake2b224(decodeHexBytes(
			t, "00ed161c10e082ed8e27da68088aa3dc0db417c5bfccf276f7caa59a",
		))),
		VrfKeyHash: lcommon.VrfKeyHash(lcommon.NewBlake2b256(decodeHexBytes(
			t, "b0fff7bac4b563523372f94019609138eb02f12a2c2a3faf3ab29248117ea981",
		))),
		Pledge:        pledge,
		Cost:          170_000_000,
		Margin:        cbor.Rat{Rat: big.NewRat(1, 20)},
		RewardAccount: owner,
		PoolOwners:    []lcommon.AddrKeyHash{owner},
		Relays: []lcommon.PoolRelay{{
			Type:     lcommon.PoolRelayTypeSingleHostName,
			Port:     &port,
			Hostname: &hostname,
		}},
		PoolMetadata: &lcommon.PoolMetadata{
			Url:  "https://www.ncoding.li/ncode-metadata.json",
			Hash: metadataHash,
		},
	}
}

func newPoolPendingTestView(t *testing.T) (*LedgerView, *database.Database) {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	return &LedgerView{ls: ls}, db
}

// applyPoolRegistrationTx applies a Dijkstra transaction carrying cert in a
// block at slot.
func applyPoolRegistrationTx(
	t *testing.T,
	db *database.Database,
	slot uint64,
	txIDSeed byte,
	cert *lcommon.PoolRegistrationCertificate,
) {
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

// applyCurrentOrPending stores cert as the pool's current parameters, or as
// pending parameters over blsOnlyPoolRegistration when pending is set.
func applyCurrentOrPending(
	t *testing.T,
	db *database.Database,
	pending bool,
	cert *lcommon.PoolRegistrationCertificate,
) {
	t.Helper()
	if !pending {
		applyPoolRegistrationTx(t, db, 10, 0x01, cert)
		return
	}
	applyPoolRegistrationTx(
		t, db, 10, 0x01, blsOnlyPoolRegistration(t, 1_000_000_000),
	)
	applyPoolRegistrationTx(t, db, 50, 0x02, cert)
}

// TestDijkstraPoolParametersKeepRelayPortZero pins that the current and
// pending parameters keep a relay's port 0 apart from an absent port. The
// ledger's port is uint .le 65535 inside port / nil, so 0 is a valid port
// distinct from nil, and gouroboros compares the port pointers: an unchanged
// re-registration needs no owner witness, and one that switches between 0 and
// absent does.
func TestDijkstraPoolParametersKeepRelayPortZero(t *testing.T) {
	t.Parallel()
	zero := uint32(0)
	ports := map[string]*uint32{"zero": &zero, "absent": nil}
	for name, port := range ports {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pending=%t", name, pending), func(t *testing.T) {
				t.Parallel()
				lv, db := newPoolPendingTestView(t)
				cert := blsOnlyPoolRegistration(t, 1_000_000_000)
				cert.Relays[0].Port = port
				applyCurrentOrPending(t, db, pending, cert)
				lv.epochStartSlot = 30

				assert.False(t, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, cert,
				), "an unchanged re-registration needs no owner witness")
				switched := blsOnlyPoolRegistration(t, 1_000_000_000)
				switched.Relays[0].Port = &zero
				if port != nil {
					switched.Relays[0].Port = nil
				}
				assert.True(t, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, switched,
				), "switching between port 0 and no port needs the owner witness")
			})
		}
	}
}

// TestDijkstraPoolParametersKeepEmptyMetadata pins that the current and
// pending parameters keep metadata with an empty URL and an empty hash apart
// from absent metadata. The ledger's pool_metadata is [url, bytes] with url
// text .size (0 .. 128) and spsMetadata a StrictMaybe, so present-but-empty
// metadata is distinct from none, and gouroboros compares their nil-ness.
func TestDijkstraPoolParametersKeepEmptyMetadata(t *testing.T) {
	t.Parallel()
	metadata := map[string]*lcommon.PoolMetadata{
		"empty":  {Url: "", Hash: lcommon.PoolMetadataHash{}},
		"absent": nil,
	}
	for name, meta := range metadata {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pending=%t", name, pending), func(t *testing.T) {
				t.Parallel()
				lv, db := newPoolPendingTestView(t)
				cert := blsOnlyPoolRegistration(t, 1_000_000_000)
				cert.PoolMetadata = meta
				applyCurrentOrPending(t, db, pending, cert)
				lv.epochStartSlot = 30

				assert.False(t, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, cert,
				), "an unchanged re-registration needs no owner witness")
				switched := blsOnlyPoolRegistration(t, 1_000_000_000)
				switched.PoolMetadata = &lcommon.PoolMetadata{
					Hash: lcommon.PoolMetadataHash{},
				}
				if meta != nil {
					switched.PoolMetadata = nil
				}
				assert.True(t, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, switched,
				), "switching between empty and no metadata needs the owner witness")
			})
		}
	}
}

// legacyPoolRegistration is cert stored as a row written before the presence
// migration: the relay port and metadata presence flags are NULL.
func legacyPoolRegistration(
	t *testing.T,
	cert *lcommon.PoolRegistrationCertificate,
	slot uint64,
) *models.PoolRegistration {
	t.Helper()
	reg, err := models.PoolRegistrationFromCertificate(cert, slot)
	require.NoError(t, err)
	reg.MetadataPresent = nil
	for i := range reg.Relays {
		reg.Relays[i].PortPresent = nil
	}
	return &reg
}

// TestDijkstraPoolParametersLegacyRowNeedsOwnerWitness pins that a
// re-registration compared with parameters from a row written before the
// presence migration needs the owner witnesses when that row cannot tell a
// relay port 0 from no port, or empty metadata from none: the rebuilt
// parameters may differ from the registered ones, so the BLS-only exemption
// cannot be established. A legacy row whose presence the stored values do
// establish keeps the exemption.
func TestDijkstraPoolParametersLegacyRowNeedsOwnerWitness(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		set      func(*lcommon.PoolRegistrationCertificate)
		required bool
	}{
		"metadata-empty-or-absent": {
			set: func(c *lcommon.PoolRegistrationCertificate) {
				c.PoolMetadata = nil
			},
			required: true,
		},
		"port-zero-or-absent": {
			set: func(c *lcommon.PoolRegistrationCertificate) {
				c.Relays[0].Port = nil
			},
			required: true,
		},
		"known-from-values": {
			set: func(c *lcommon.PoolRegistrationCertificate) {
				c.Relays = append(c.Relays, lcommon.PoolRelay{
					Type:     lcommon.PoolRelayTypeMultiHostName,
					Hostname: c.Relays[0].Hostname,
				})
			},
			required: false,
		},
	}
	for name, tc := range cases {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pending=%t", name, pending), func(t *testing.T) {
				t.Parallel()
				lv, db := newPoolPendingTestView(t)
				cert := blsOnlyPoolRegistration(t, 1_000_000_000)
				tc.set(cert)
				pool := &models.Pool{PoolKeyHash: cert.Operator[:]}
				if pending {
					require.NoError(t, fxImportPool(
						t, db, t.Context(), nil, pool,
						legacyPoolRegistration(
							t, blsOnlyPoolRegistration(t, 1_000_000_000), 10,
						),
					))
					fxReregisterPool(t, db, legacyPoolRegistration(t, cert, 50))
				} else {
					require.NoError(t, fxImportPool(
						t, db, t.Context(), nil, pool,
						legacyPoolRegistration(t, cert, 10),
					))
				}
				lv.epochStartSlot = 30

				current, _, err := lv.PoolCurrentState(cert.Operator)
				require.NoError(t, err)
				require.NotNil(t, current, "the pool stays registered")
				assert.Equal(t, tc.required, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, cert,
				))
				assert.NoError(t, lv.storageErr,
					"unknown presence is not a storage fault")
			})
		}
	}
}

// poolPendingParameters reads the pending parameters through the interface
// gouroboros' owner-witness rule uses.
func poolPendingParameters(
	t *testing.T,
	lv *LedgerView,
	pkh lcommon.PoolKeyHash,
) *lcommon.PoolRegistrationCertificate {
	t.Helper()
	state, ok := any(lv).(lcommon.PendingPoolParametersState)
	require.True(
		t, ok, "LedgerView must implement common.PendingPoolParametersState",
	)
	pending, err := state.PoolPendingParameters(pkh)
	require.NoError(t, err)
	return pending
}

// TestDijkstraPoolParametersKnownPendingOverLegacyCurrent pins that a known
// pending registration is compared even when the current one, at the same
// slot as a snapshot's current and staged rows are, has an unknown presence
// and equals it in every stored value: the rows cannot be told apart by
// content, so they are not treated as one, and an unchanged re-registration
// of the pending parameters needs no owner witness.
func TestDijkstraPoolParametersKnownPendingOverLegacyCurrent(t *testing.T) {
	t.Parallel()
	lv, db := newPoolPendingTestView(t)
	cert := blsOnlyPoolRegistration(t, 1_000_000_000)
	cert.PoolMetadata = nil
	pool := &models.Pool{PoolKeyHash: cert.Operator[:]}
	require.NoError(t, fxImportPool(
		t, db, t.Context(), nil, pool, legacyPoolRegistration(t, cert, 40),
	))
	staged, err := models.PoolRegistrationFromCertificate(cert, 40)
	require.NoError(t, err)
	staged.RegistrationIndex = 1
	fxReregisterPool(t, db, &staged)
	lv.epochStartSlot = 30

	assert.False(t, lcommon.PoolOwnersWitnessRequired(
		lv, blsOnlyPoolReregistrationSlot, cert,
	), "an unchanged re-registration of the known pending parameters needs no owner witness")
	pending := poolPendingParameters(t, lv, cert.Operator)
	require.NotNil(t, pending)
	assert.Nil(t, pending.PoolMetadata)
}
