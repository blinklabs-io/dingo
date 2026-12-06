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

package database

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

func datumIndexTestTransaction(t *testing.T, raw []byte) lcommon.Transaction {
	t.Helper()
	var datum lcommon.Datum
	require.NoError(t, datum.UnmarshalCBOR(raw))
	return &dijkstra.DijkstraTransaction{
		TxIsValid: false,
		WitnessSet: dijkstra.DijkstraTransactionWitnessSet{
			WsPlutusData: cbor.NewSetType([]lcommon.Datum{datum}, false),
		},
	}
}

func TestIndexBlockDatumsWritesOnlyDatumRows(t *testing.T) {
	t.Parallel()
	pair := newIndexerTestDB(t, nil)
	db := pair.indexer
	raw := []byte{0xd8, 0x79, 0x80}
	txn := db.Transaction(t.Context(), true)
	defer txn.Rollback() //nolint:errcheck

	require.NoError(t, db.IndexBlockDatums(
		[]lcommon.Transaction{datumIndexTestTransaction(t, raw)},
		44,
		&BlockIngestionResult{Payloads: testPayloads(t, db)},
		txn,
	))
	require.NoError(t, txn.Commit())

	got, err := db.GetDatum(
		t.Context(),
		lcommon.Blake2b256Hash(raw).Bytes(),
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, raw, got.RawDatum)
	require.Equal(t, uint64(44), got.AddedSlot)

	rawDB := rawSQLiteMetadataFixture(t, db)
	for table, query := range map[string]string{
		"datum":       `SELECT COUNT(*) FROM datum`,
		"transaction": `SELECT COUNT(*) FROM "transaction"`,
		"utxo":        `SELECT COUNT(*) FROM utxo`,
		"script":      `SELECT COUNT(*) FROM script`,
	} {
		var count int
		require.NoError(t, rawDB.QueryRow(query).Scan(&count))
		if table == "datum" {
			require.Equal(t, 1, count)
		} else {
			require.Zero(t, count, table)
		}
	}
}

func TestIndexBlockDatumsRequiresPayloadOffsets(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t, nil).indexer
	txn := db.Transaction(t.Context(), true)
	defer txn.Rollback() //nolint:errcheck

	err := db.IndexBlockDatums(
		[]lcommon.Transaction{datumIndexTestTransaction(t, []byte{0x01})},
		1,
		nil,
		txn,
	)
	require.ErrorContains(t, err, "block payload offsets")
}

func TestIndexBlockDatumsRequiresMetadataTransaction(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t, nil).indexer
	err := db.IndexBlockDatums(nil, 1, &BlockIngestionResult{}, nil)
	require.ErrorIs(t, err, types.ErrNilTxn)
}

func TestDeleteIndexedDatumsAtOrAfterSlotIsAtomicWithCheckpoint(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t, nil).indexer
	rawBefore := []byte{0x01}
	rawBoundary := []byte{0x02}
	payloads := &BlockIngestionResult{Payloads: testPayloads(t, db)}

	for _, item := range []struct {
		raw  []byte
		slot uint64
	}{
		{raw: rawBefore, slot: 43},
		{raw: rawBoundary, slot: 44},
	} {
		txn := db.Transaction(t.Context(), true)
		require.NoError(t, db.IndexBlockDatums(
			[]lcommon.Transaction{datumIndexTestTransaction(t, item.raw)},
			item.slot,
			payloads,
			txn,
		))
		require.NoError(t, txn.Commit())
	}

	checkpoint := &models.BackfillCheckpoint{
		Phase:    "datum_index",
		LastSlot: 43,
	}
	txn := db.Transaction(t.Context(), true)
	require.NoError(t, db.DeleteIndexedDatumsAtOrAfterSlot(44, txn))
	require.NoError(t, db.Metadata().SetBackfillCheckpoint(
		checkpoint,
		txn.Metadata(),
	))
	require.NoError(t, txn.Rollback())

	_, err := db.GetDatum(
		t.Context(),
		lcommon.Blake2b256Hash(rawBoundary).Bytes(),
		nil,
	)
	require.NoError(t, err, "transaction rollback restores boundary datum")
	loaded, err := db.Metadata().GetBackfillCheckpoint("datum_index", nil)
	require.NoError(t, err)
	require.Nil(t, loaded, "transaction rollback restores checkpoint")

	txn = db.Transaction(t.Context(), true)
	require.NoError(t, db.DeleteIndexedDatumsAtOrAfterSlot(44, txn))
	require.NoError(t, db.Metadata().SetBackfillCheckpoint(
		checkpoint,
		txn.Metadata(),
	))
	require.NoError(t, txn.Commit())

	before, err := db.GetDatum(
		t.Context(),
		lcommon.Blake2b256Hash(rawBefore).Bytes(),
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(43), before.AddedSlot)
	_, err = db.GetDatum(
		t.Context(),
		lcommon.Blake2b256Hash(rawBoundary).Bytes(),
		nil,
	)
	require.ErrorIs(
		t,
		err,
		ErrDatumNotFound,
		"datum exactly at rollback slot must be removed",
	)
	loaded, err = db.Metadata().GetBackfillCheckpoint("datum_index", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(43), loaded.LastSlot)
}

func TestDeleteIndexedDatumsRequiresMetadataTransaction(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t, nil).indexer
	require.ErrorIs(
		t,
		db.DeleteIndexedDatumsAtOrAfterSlot(1, nil),
		types.ErrNilTxn,
	)
}
