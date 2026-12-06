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
	"errors"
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
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blsOnlyPoolReregistrationTxHex is transaction
// 79d8caea0a5abaf196de503d9bb4c10e3a469e66538a3c1235eca5d3aefb4716, adopted
// by cardano-node in a Dijkstra block at slot 201226 on a Leios testnet, in
// its mempool encoding (the block form's trailing is_valid=true dropped). The
// testnet carries the BLS key and proof of possession uncompressed (192 and
// 96 bytes); here they are cut to the 96 and 48 bytes LeiosKey decodes, which
// changes the transaction ID. The needed-witness rule compares key hashes, not
// signatures, so the operator's and payment key's witnesses still count. It
// re-registers pool 00ed161c... with parameters equal to the registered ones
// except for the added BLS key. The pool owner 85fa8716... does not witness
// it; only the operator and the payment key do.
const blsOnlyPoolReregistrationTxHex = "83a400d901028182582018b4d9055a19de7ddd46a2a1481e7bf7cb283c699c1ec9cf54e872cc8b331a3900018182583900f7517743e55c8cd4336b1ff99d04ebbe5ea65f94c4e124f2fe13ca5b85fa8716763b712348589ea5aa55c70bf13be7ca5822c75875fd1d021b000000023614317c021a000339c104d90102818b03581c00ed161c10e082ed8e27da68088aa3dc0db417c5bfccf276f7caa59a5820b0fff7bac4b563523372f94019609138eb02f12a2c2a3faf3ab29248117ea9818258600f99dddeca10cf83ad82368b20179b227bb9b5f8cb0ecd991a70bb4f64160b846c96447d61989e7ce8b5da20f041e0580b37c7642082b6005bd20cfe59fee9f681b6eaf52c0ae645bf269a5c50b44fda58976197180bafb013bd1b7bda560fea583018a0dfc9082f218eea28e7dc7353b633a72f9776f3413d5ab6155db80bd72cfa51ba400610f5ab27f1975d84266366a61a3b9aca001a0a21fe80d81e820114581de085fa8716763b712348589ea5aa55c70bf13be7ca5822c75875fd1d02d9010281581c85fa8716763b712348589ea5aa55c70bf13be7ca5822c75875fd1d02818301190bc26a6e636f64696e672e6c6982782a68747470733a2f2f7777772e6e636f64696e672e6c692f6e636f64652d6d657461646174612e6a736f6e5820b7d110eb7f338f603a0dd1103889a0f88377d6a3cfa3f5674b096d29d4d63313a100d901028282582080e312f9faa0f19103da18b600805fb23e06d1fd9b51b1c0790de476283b754b584073e432da5355f2a4c66b92ee8e8d73e96ca7e3a4e28f4ea2cb21fcd566275475d1c81167ee73d4431406548f140b7e4d83e30ca1de09a5eed2adaa3cc4d8f803825820c92d3872e350bc8b0439a8e951950d9502c0dd046df4f3b6fdd232362f14adf75840e4ca733458137ba6c740c7406a3ad098a95d2aaca8fb345d785923d51302d564d49168193e3409094e89d0026566f7dbee913e74febaa28a267de08585402f03f6"

const blsOnlyPoolReregistrationSlot = 201226

func decodeHexBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// blsOnlyPoolRegistration returns the pool's registered parameters: those of
// the re-registration in blsOnlyPoolReregistrationTxHex without the BLS key,
// as cardano-node reports them for the pool before that transaction takes
// effect. pledge overrides the pledge.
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

func applyPoolRegistrationTx(
	t *testing.T,
	db *database.Database,
	slot uint64,
	txIDSeed byte,
	cert *lcommon.PoolRegistrationCertificate,
) {
	t.Helper()
	tx, point := poolRegistrationTx(t, slot, txIDSeed, cert)
	fxApplyTx(t, db, tx, point, 0, map[int]uint64{0: 500_000_000})
}

// poolRegistrationTx is a Dijkstra transaction carrying certs, in order, in a
// block at slot.
func poolRegistrationTx(
	t *testing.T,
	slot uint64,
	txIDSeed byte,
	certs ...*lcommon.PoolRegistrationCertificate,
) (lcommon.Transaction, ocommon.Point) {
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
	for _, cert := range certs {
		txBuilder.WithCertificates(cert)
	}
	tx, err := txBuilder.Build()
	require.NoError(t, err)
	point := ocommon.Point{
		Slot: slot,
		Hash: bytes.Repeat([]byte{txIDSeed}, lcommon.Blake2b256Size),
	}
	return tx, point
}

func decodeBlsOnlyPoolReregistrationTx(
	t *testing.T,
) *gdijkstra.DijkstraTransaction {
	t.Helper()
	tx, err := gdijkstra.NewDijkstraTransactionFromCbor(
		decodeHexBytes(t, blsOnlyPoolReregistrationTxHex),
	)
	require.NoError(t, err)
	require.Equal(
		t,
		"03d0794ffa86e8da64b1f4094aab8e0e0de3c87fc020805818cc26c98deaadcc",
		tx.Hash().String(),
	)
	return tx
}

// poolPendingParameters reads the pool's pending parameters through
// gouroboros' optional capability, the way the needed-witness rule does.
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

// readPoolPendingParameters is poolPendingParameters for use inside a block
// transaction, reporting a missing capability as an error.
func readPoolPendingParameters(
	lv *LedgerView,
	pkh lcommon.PoolKeyHash,
) (*lcommon.PoolRegistrationCertificate, error) {
	state, ok := any(lv).(lcommon.PendingPoolParametersState)
	if !ok {
		return nil, errors.New(
			"LedgerView must implement common.PendingPoolParametersState",
		)
	}
	return state.PoolPendingParameters(pkh)
}

// TestDijkstraBlsOnlyPoolReregistrationNeedsNoOwnerWitness replays a
// transaction cardano-node adopted: a re-registration that only adds a BLS key
// to a registered pool, witnessed by the operator but not the owner. The
// Dijkstra needed-witness rule exempts the owner, so the ledger view must let
// gouroboros compare the certificate with the pool's current and pending
// parameters instead of failing closed.
func TestDijkstraBlsOnlyPoolReregistrationNeedsNoOwnerWitness(
	t *testing.T,
) {
	t.Parallel()
	lv, db := newPoolPendingTestView(t)
	registered := blsOnlyPoolRegistration(t, 1_000_000_000)
	applyPoolRegistrationTx(t, db, 10, 0x01, registered)
	lv.epochStartSlot = 30

	tx := decodeBlsOnlyPoolReregistrationTx(t)
	require.NoError(t, gdijkstra.UtxoValidateRequiredVKeyWitnesses(
		tx, blsOnlyPoolReregistrationSlot, lv, nil,
	))

	pending := poolPendingParameters(t, lv, registered.Operator)
	assert.Nil(t, pending, "a pool with no re-registration has no pending parameters")
}

// TestDijkstraPoolReregistrationComparesPendingParameters pins that the
// exemption is judged against the pending parameters when the pool has a
// re-registration waiting for the epoch boundary: the BLS-only certificate
// matches the current parameters but not the pending ones, so the owner must
// witness it.
func TestDijkstraPoolReregistrationComparesPendingParameters(
	t *testing.T,
) {
	t.Parallel()
	lv, db := newPoolPendingTestView(t)
	registered := blsOnlyPoolRegistration(t, 1_000_000_000)
	applyPoolRegistrationTx(t, db, 10, 0x01, registered)
	applyPoolRegistrationTx(
		t, db, 50, 0x02, blsOnlyPoolRegistration(t, 2_000_000_000),
	)
	lv.epochStartSlot = 30

	current, _, err := lv.PoolCurrentState(registered.Operator)
	require.NoError(t, err)
	require.NotNil(t, current)
	assert.Equal(t, uint64(1_000_000_000), current.Pledge)

	pending := poolPendingParameters(t, lv, registered.Operator)
	require.NotNil(t, pending)
	assert.Equal(t, uint64(2_000_000_000), pending.Pledge)

	tx := decodeBlsOnlyPoolReregistrationTx(t)
	err = gdijkstra.UtxoValidateRequiredVKeyWitnesses(
		tx, blsOnlyPoolReregistrationSlot, lv, nil,
	)
	var missing lcommon.MissingRequiredVKeyWitnessForSignerError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, registered.PoolOwners[0], lcommon.AddrKeyHash(missing.Signer))
}

// TestDijkstraBlsOnlyPoolReregistrationInStagedBlock validates the BLS-only
// re-registration inside a block whose earlier transactions are staged but
// not committed, as block processing does. The pending parameters must be
// read from the state the block transaction sees: a read as of a slot is
// refused while the transaction holds staged changes.
func TestDijkstraBlsOnlyPoolReregistrationInStagedBlock(t *testing.T) {
	t.Parallel()
	lv, db := newPoolPendingTestView(t)
	ls := lv.ls
	registered := blsOnlyPoolRegistration(t, 1_000_000_000)
	applyPoolRegistrationTx(t, db, 10, 0x01, registered)
	lv.epochStartSlot = 30
	tx := decodeBlsOnlyPoolReregistrationTx(t)

	// An unrelated pool registers earlier in the same block.
	other := blsOnlyPoolRegistration(t, 1_000_000_000)
	other.Operator = lcommon.PoolKeyHash(bytes.Repeat([]byte{0x42}, 28))
	otherTx, point := poolRegistrationTx(t, 60, 0x03, other)
	var validateErr error
	var pending *lcommon.PoolRegistrationCertificate
	var pendingErr error
	fxBlock(t, ls, point, func(_ ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
		if err := ls.stageAccountTransaction(
			txn, otherTx, point.Slot, 0, point.Hash,
			database.BatchedTxIngestOpts{}, map[int]uint64{0: 500_000_000},
		); err != nil {
			return err
		}
		require.NotEmpty(t, ls.stagedOps(txn), "the block holds staged changes")
		lv.txn = txn
		defer func() { lv.txn = nil }()
		validateErr = gdijkstra.UtxoValidateRequiredVKeyWitnesses(
			tx, blsOnlyPoolReregistrationSlot, lv, nil,
		)
		pending, pendingErr = readPoolPendingParameters(lv, registered.Operator)
		return nil
	})
	require.NoError(t, validateErr)
	require.NoError(t, pendingErr)
	assert.Nil(t, pending)

	// A re-registration of the same pool staged in the block is its pending
	// parameters, so the BLS-only certificate no longer matches.
	reReg, point := poolRegistrationTx(
		t, 70, 0x04, blsOnlyPoolRegistration(t, 2_000_000_000),
	)
	fxBlock(t, ls, point, func(_ ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
		if err := ls.stageAccountTransaction(
			txn, reReg, point.Slot, 0, point.Hash,
			database.BatchedTxIngestOpts{}, map[int]uint64{0: 500_000_000},
		); err != nil {
			return err
		}
		lv.txn = txn
		defer func() { lv.txn = nil }()
		pending, pendingErr = readPoolPendingParameters(lv, registered.Operator)
		validateErr = gdijkstra.UtxoValidateRequiredVKeyWitnesses(
			tx, blsOnlyPoolReregistrationSlot, lv, nil,
		)
		return nil
	})
	require.NoError(t, pendingErr)
	require.NotNil(t, pending)
	assert.Equal(t, uint64(2_000_000_000), pending.Pledge)
	var missing lcommon.MissingRequiredVKeyWitnessForSignerError
	require.ErrorAs(t, validateErr, &missing)
}

// TestDijkstraPoolPendingParametersSameSlotRelayChange registers a pool and,
// later in the same transaction, re-registers it with another relay port. The
// two stored registrations share a slot and carry no row ID, so they differ
// only in their relays. The re-registration is the pending parameters, as the
// POOL rule's psFutureStakePoolParams insert makes it, and a BLS-only
// certificate restoring the first relay differs from it, so the owner must
// witness it.
func TestDijkstraPoolPendingParametersSameSlotRelayChange(t *testing.T) {
	t.Parallel()
	lv, db := newPoolPendingTestView(t)
	registered := blsOnlyPoolRegistration(t, 1_000_000_000)
	moved := blsOnlyPoolRegistration(t, 1_000_000_000)
	movedPort := uint32(3011)
	moved.Relays[0].Port = &movedPort
	regTx, point := poolRegistrationTx(t, 50, 0x01, registered, moved)
	fxApplyTx(t, db, regTx, point, 0, map[int]uint64{0: 500_000_000})
	lv.epochStartSlot = 30

	current, _, err := lv.PoolCurrentState(registered.Operator)
	require.NoError(t, err)
	require.NotNil(t, current)
	require.Len(t, current.Relays, 1)
	require.NotNil(t, current.Relays[0].Port)
	assert.Equal(t, uint32(3010), *current.Relays[0].Port)

	pending := poolPendingParameters(t, lv, registered.Operator)
	require.NotNil(t, pending, "the same-slot re-registration is pending")
	require.Len(t, pending.Relays, 1)
	require.NotNil(t, pending.Relays[0].Port)
	assert.Equal(t, movedPort, *pending.Relays[0].Port)

	tx := decodeBlsOnlyPoolReregistrationTx(t)
	err = gdijkstra.UtxoValidateRequiredVKeyWitnesses(
		tx, blsOnlyPoolReregistrationSlot, lv, nil,
	)
	var missing lcommon.MissingRequiredVKeyWitnessForSignerError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, registered.PoolOwners[0], lcommon.AddrKeyHash(missing.Signer))
}

// scriptRewardPoolRegistration is blsOnlyPoolRegistration paying its rewards
// to a script credential with the same hash, decoded from its CBOR as a
// certificate in a block is.
func scriptRewardPoolRegistration(
	t *testing.T,
	pledge uint64,
) *lcommon.PoolRegistrationCertificate {
	t.Helper()
	cert := blsOnlyPoolRegistration(t, pledge)
	require.NoError(t, cert.SetRewardAccountCredential(lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.CredentialHash(cert.RewardAccount),
	}, 0))
	data, err := cbor.Encode(cert)
	require.NoError(t, err)
	var decoded lcommon.PoolRegistrationCertificate
	_, err = cbor.Decode(data, &decoded)
	require.NoError(t, err)
	require.Equal(
		t,
		uint(lcommon.CredentialTypeScriptHash),
		decoded.RewardAccountCredential().CredType,
	)
	return &decoded
}

// TestDijkstraPoolParametersKeepScriptRewardCredential pins that the current
// and pending parameters keep a script reward credential. The BLS-only
// certificate pays a key credential with the same hash, so its parameters
// differ and the owner must witness it.
func TestDijkstraPoolParametersKeepScriptRewardCredential(t *testing.T) {
	t.Parallel()
	requireOwnerWitness := func(t *testing.T, lv *LedgerView) {
		t.Helper()
		tx := decodeBlsOnlyPoolReregistrationTx(t)
		err := gdijkstra.UtxoValidateRequiredVKeyWitnesses(
			tx, blsOnlyPoolReregistrationSlot, lv, nil,
		)
		var missing lcommon.MissingRequiredVKeyWitnessForSignerError
		require.ErrorAs(t, err, &missing)
	}
	t.Run("current", func(t *testing.T) {
		t.Parallel()
		lv, db := newPoolPendingTestView(t)
		registered := scriptRewardPoolRegistration(t, 1_000_000_000)
		applyPoolRegistrationTx(t, db, 10, 0x01, registered)
		lv.epochStartSlot = 30

		current, _, err := lv.PoolCurrentState(registered.Operator)
		require.NoError(t, err)
		require.NotNil(t, current)
		assert.Equal(
			t,
			registered.RewardAccountCredential(),
			current.RewardAccountCredential(),
		)
		require.Nil(t, poolPendingParameters(t, lv, registered.Operator))
		requireOwnerWitness(t, lv)
	})
	t.Run("pending", func(t *testing.T) {
		t.Parallel()
		lv, db := newPoolPendingTestView(t)
		applyPoolRegistrationTx(
			t, db, 10, 0x01, blsOnlyPoolRegistration(t, 1_000_000_000),
		)
		reReg := scriptRewardPoolRegistration(t, 1_000_000_000)
		applyPoolRegistrationTx(t, db, 50, 0x02, reReg)
		lv.epochStartSlot = 30

		pending := poolPendingParameters(t, lv, reReg.Operator)
		require.NotNil(t, pending)
		assert.Equal(
			t,
			reReg.RewardAccountCredential(),
			pending.RewardAccountCredential(),
		)
		requireOwnerWitness(t, lv)
	})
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

// TestDijkstraPoolParametersKeepEmptyRelayHostname pins that the current and
// pending parameters keep a name relay's empty hostname, which the ledger's
// dns_name allows, instead of dropping it: gouroboros compares the hostname
// pointers, so an unchanged re-registration would otherwise need the owners.
func TestDijkstraPoolParametersKeepEmptyRelayHostname(t *testing.T) {
	t.Parallel()
	relays := map[string]func(*lcommon.PoolRelay){
		"single-host-name": func(*lcommon.PoolRelay) {},
		"multi-host-name": func(r *lcommon.PoolRelay) {
			r.Type = lcommon.PoolRelayTypeMultiHostName
			r.Port = nil
		},
	}
	for relayName, setRelay := range relays {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pending=%t", relayName, pending), func(t *testing.T) {
				t.Parallel()
				lv, db := newPoolPendingTestView(t)
				cert := blsOnlyPoolRegistration(t, 1_000_000_000)
				empty := ""
				cert.Relays[0].Hostname = &empty
				setRelay(&cert.Relays[0])
				applyCurrentOrPending(t, db, pending, cert)
				lv.epochStartSlot = 30

				assert.False(t, lcommon.PoolOwnersWitnessRequired(
					lv, blsOnlyPoolReregistrationSlot, cert,
				), "an unchanged re-registration needs no owner witness")
				current, _, err := lv.PoolCurrentState(cert.Operator)
				require.NoError(t, err)
				require.NotNil(t, current)
				params := current
				if pending {
					params = poolPendingParameters(t, lv, cert.Operator)
					require.NotNil(t, params)
				}
				require.Len(t, params.Relays, 1)
				assert.Equal(t, cert.Relays[0].Type, params.Relays[0].Type)
				require.NotNil(t, params.Relays[0].Hostname)
				assert.Empty(t, *params.Relays[0].Hostname)
			})
		}
	}
}

// TestDijkstraPoolParametersKeepEmptyMetadataURL pins that the current and
// pending parameters keep metadata whose URL is empty, which the ledger's url
// allows, as its hash is stored: a re-registration removing that metadata
// differs from them and needs the owners, and an unchanged one does not.
func TestDijkstraPoolParametersKeepEmptyMetadataURL(t *testing.T) {
	t.Parallel()
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			t.Parallel()
			lv, db := newPoolPendingTestView(t)
			cert := blsOnlyPoolRegistration(t, 1_000_000_000)
			cert.PoolMetadata.Url = ""
			applyCurrentOrPending(t, db, pending, cert)
			lv.epochStartSlot = 30

			assert.False(t, lcommon.PoolOwnersWitnessRequired(
				lv, blsOnlyPoolReregistrationSlot, cert,
			), "an unchanged re-registration needs no owner witness")
			removed := blsOnlyPoolRegistration(t, 1_000_000_000)
			removed.PoolMetadata = nil
			assert.True(t, lcommon.PoolOwnersWitnessRequired(
				lv, blsOnlyPoolReregistrationSlot, removed,
			), "removing the metadata needs the owner witness")
		})
	}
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
