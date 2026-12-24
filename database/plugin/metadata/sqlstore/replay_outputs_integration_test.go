//go:build dingo_db_integration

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

package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestPostgresReplayBatchWritesOutputsTogether(t *testing.T) {
	t.Parallel()
	testReplayBatchWritesOutputsTogether(
		t,
		func(reg *prometheus.Registry) *Store {
			dsn, schema := newPostgresIntegrationSchema(t)
			return newIntegrationSQLStoreWithRegistry(
				t, "pgx", dsn, "postgres", schema, reg,
			)
		},
		"select", "ReserveUtxoIDs", false,
	)
}

func TestMySQLReplayBatchWritesOutputsTogether(t *testing.T) {
	t.Parallel()
	testReplayBatchWritesOutputsTogether(
		t,
		func(reg *prometheus.Registry) *Store {
			dsn, database := newMySQLIntegrationDatabase(t)
			return newIntegrationSQLStoreWithRegistry(
				t, "mysql", dsn, "mysql", database, reg,
			)
		},
		"other", "GetUtxoAutoIncrement", true,
	)
}

// replayChainLength is the number of transactions replayChain applies for
// the first time.
const replayChainLength = 32

// replayChainTx builds a transaction hashed seed that spends (spent, 0). Its
// output 0 pays an enterprise address; output 1 pays a base address and
// carries an asset and a reference script.
func replayChainTx(
	t *testing.T,
	seed byte,
	spent []byte,
) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	txID := bytes.Repeat([]byte{seed}, 32)
	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(spent).WithIndex(0).Build()
	require.NoError(t, err)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{seed}, 28),
		nil,
	)
	require.NoError(t, err)
	plain, err := mockledger.NewUtxoBuilder().
		WithTxId(txID).WithIndex(0).
		WithAddress(addr.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	scriptRef, err := cbor.Encode(&lcommon.ScriptRef{
		Type:   lcommon.ScriptRefTypePlutusV2,
		Script: lcommon.PlutusV2Script{0x42, seed},
	})
	require.NoError(t, err)
	rich, err := mockledger.NewUtxoBuilder().
		WithTxId(txID).WithIndex(1).
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(2_000_000 + uint64(seed)).
		WithAssets(mockledger.Asset{
			PolicyId:  bytes.Repeat([]byte{0xa1}, 28),
			AssetName: []byte{seed},
			Amount:    uint64(seed),
		}).
		WithScriptRef(scriptRef).
		Build()
	require.NoError(t, err)
	tx, err := mockledger.NewTransactionBuilder().
		WithId(txID).
		WithInputs(input).
		WithOutputs(plain.Output, rich.Output).
		WithValid(true).
		Build()
	require.NoError(t, err)
	return tx, ocommon.Point{Slot: 100 + uint64(seed), Hash: txID}
}

// replayChain applies replayChainLength transactions, each spending the
// previous one's output 0 and the first a stored output, calls between
// after them, applies the second one again, and then applies one more
// transaction for the first time, so a batch reserves output ids again after
// between has written the queue.
func replayChain(
	t *testing.T,
	spent []byte,
	apply func(lcommon.Transaction, ocommon.Point),
	between func(),
) {
	t.Helper()
	for seed := byte(1); seed <= replayChainLength; seed++ {
		tx, point := replayChainTx(t, seed, spent)
		apply(tx, point)
		spent = bytes.Repeat([]byte{seed}, 32)
	}
	between()
	tx, point := replayChainTx(t, 2, bytes.Repeat([]byte{1}, 32))
	apply(tx, point)
	last := byte(replayChainLength)
	tx, point = replayChainTx(
		t, last+1, bytes.Repeat([]byte{last}, 32),
	)
	apply(tx, point)
}

// seedReplayChainOutput stores the live output replayChain spends first.
func seedReplayChainOutput(t *testing.T, store *Store) []byte {
	t.Helper()
	hash := bytes.Repeat([]byte{0xee}, 32)
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: hash, OutputIdx: 0, AddedSlot: 1, Amount: 5_000_000,
		PaymentKey: bytes.Repeat([]byte{0xee}, 28), Address: []byte{0x01},
	}))
	return hash
}

// replayOutputRows lists every output with its row id, producer, content,
// position, spend and child rows, in row id order, on any dialect.
func replayOutputRows(t *testing.T, db queryer) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
SELECT u.id, t.hash, u.output_idx, u.amount, pc.hash, sc.hash,
    u.credential_tag, u.added_slot, u.created_slot, u.created_block_index,
    s.slot, st.hash, ad.address, r.script_hash, i.policy_id, i.name, h.amount
FROM utxo u
JOIN transaction t ON t.id = u.tx_id
LEFT JOIN credential pc ON pc.id = u.payment_key_id
LEFT JOIN credential sc ON sc.id = u.staking_key_id
LEFT JOIN utxo_spend s ON s.utxo_id = u.id
LEFT JOIN transaction st ON st.id = s.spender_tx_id
LEFT JOIN utxo_address a ON a.utxo_id = u.id
LEFT JOIN address ad ON ad.id = a.address_id
LEFT JOIN utxo_reference_script r ON r.utxo_id = u.id
LEFT JOIN asset_holding h ON h.utxo_id = u.id
LEFT JOIN asset_identity i ON i.id = h.asset_id
ORDER BY u.id, i.policy_id, i.name`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		values := make([]sql.NullString, 17)
		dest := make([]any, len(values))
		for i := range values {
			dest[i] = &values[i]
		}
		require.NoError(t, rows.Scan(dest...))
		fields := make([]string, len(values))
		for i, v := range values {
			fields[i] = "-"
			if v.Valid {
				fields[i] = fmt.Sprintf("%x", v.String)
			}
		}
		out = append(out, strings.Join(fields, " "))
	}
	require.NoError(t, rows.Err())
	return out
}

// withoutRowIDs drops the leading row id of each row replayOutputRows lists.
func withoutRowIDs(rows []string) []string {
	out := make([]string, len(rows))
	for i, row := range rows {
		_, out[i], _ = strings.Cut(row, " ")
	}
	return out
}

// replayLiveStakeRows lists the live stake rows.
func replayLiveStakeRows(t *testing.T, store *Store) []string {
	t.Helper()
	rows, err := store.writeDB.QueryContext(t.Context(), `
SELECT credential_tag, staking_key, utxo_stake, total_stake
FROM reward_live_stake
ORDER BY credential_tag, staking_key`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var tag, key, utxo, total sql.NullString
		require.NoError(t, rows.Scan(&tag, &key, &utxo, &total))
		out = append(out, fmt.Sprintf(
			"%s %x %s %s", tag.String, key.String, utxo.String, total.String,
		))
	}
	require.NoError(t, rows.Err())
	return out
}

// testReplayBatchWritesOutputsTogether pins that a replay batch writes the
// outputs of the transactions it applies for the first time in a number of
// statements that does not grow with them, reserving ids once per write of
// the queue (idOp, idQuery), and that their rows, ids
// (their order only when exactIDs is false), child rows, spends and live
// stake equal those of the per-transaction path, including a read of the
// outputs inside the batch and a transaction the batch applies twice.
func testReplayBatchWritesOutputsTogether(
	t *testing.T,
	open func(*prometheus.Registry) *Store,
	idOp, idQuery string,
	exactIDs bool,
) {
	t.Helper()
	perRow := open(nil)
	perRowSeed := seedReplayChainOutput(t, perRow)
	perRowTxn := perRow.Transaction(context.Background())
	t.Cleanup(func() { _ = perRowTxn.Rollback() })
	bindTestPayloads(t, perRow, perRowTxn)
	replayChain(t, perRowSeed, func(
		tx lcommon.Transaction, point ocommon.Point,
	) {
		require.NoError(t, perRow.SetTransaction(
			tx, point, 0, nil, true, perRowTxn, 0,
		))
	}, func() {})
	require.NoError(t, perRowTxn.Commit())

	reg := prometheus.NewRegistry()
	store := open(reg)
	stored := seedReplayChainOutput(t, store)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	replayChain(t, stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	}, func() {
		db, ctx, err := store.dbFromTxn(txn)
		require.NoError(t, err)
		var count int
		require.NoError(t, db.QueryRowContext(
			ctx, "SELECT COUNT(*) FROM utxo",
		).Scan(&count), "a queued output must be visible to the batch")
		require.Equal(t, 1+2*replayChainLength, count)
	})
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	require.Equal(t, uint64(2), histogramSampleCount(
		t, reg, "insert", "InsertReplayUtxoBatch",
	), "a batch must write its new outputs once per queue, not per output")
	require.Equal(t, uint64(2), histogramSampleCount(
		t, reg, "insert", "InsertUtxoIfAbsent",
	)+histogramSampleCount(t, reg, "insert", "InsertUtxoBatch"),
		"only the second application inserts outputs on its own")
	require.Equal(t, uint64(2), histogramSampleCount(
		t, reg, idOp, idQuery,
	), "a batch must reserve its output ids once per queue it writes")
	require.Equal(t, uint64(2), histogramSampleCount(
		t, reg, "insert", "UpsertUtxoReferenceScriptBatch",
	), "a batch must write its reference script rows once per queue")
	want := replayOutputRows(t, perRow.writeDB)
	require.Len(t, want, 1+2*(replayChainLength+1))
	got := replayOutputRows(t, store.writeDB)
	if !exactIDs {
		// A sequence skips the ids of a block left unassigned when the
		// queue is written, so only the order of the rows is comparable.
		want, got = withoutRowIDs(want), withoutRowIDs(got)
	}
	require.Equal(t, want, got)
	require.Equal(t, replayLiveStakeRows(t, perRow), replayLiveStakeRows(t, store))
}
