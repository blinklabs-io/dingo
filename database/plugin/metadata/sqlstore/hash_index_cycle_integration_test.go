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
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestPostgresHashIndexDropReplayRebuild(t *testing.T) {
	t.Parallel()
	dsn, schema := newPostgresIntegrationSchema(t)
	testHashIndexDropReplayRebuild(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLHashIndexDropReplayRebuild(t *testing.T) {
	t.Parallel()
	dsn, database := newMySQLIntegrationDatabase(t)
	testHashIndexDropReplayRebuild(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

// testHashIndexDropReplayRebuild rolls a block back with the hash indexes
// resident, drops them, applies the block again from the live map along with
// later blocks and a rollback, and rebuilds the indexes as unique.
func testHashIndexDropReplayRebuild(t *testing.T, store *Store) {
	t.Helper()
	ctx := t.Context()
	count := func(query string, args ...any) int {
		var n int
		require.NoError(t, store.writeDB.QueryRowContext(
			ctx, store.dialect.Rebind(query), args...,
		).Scan(&n))
		return n
	}
	// Each block holds one transaction and takes its hash.
	blockRows := func(seed byte) int {
		return count(
			"SELECT COUNT(*) FROM block_identity WHERE hash = ?",
			bytes.Repeat([]byte{seed}, 32),
		)
	}
	missingHashIndexes := func() []string {
		missing, err := store.MissingDeferredIndexes()
		require.NoError(t, err)
		var names []string
		for _, name := range missing {
			for _, index := range deferred.HashIndexes {
				if index.Name == name {
					names = append(names, name)
				}
			}
		}
		return names
	}

	spent := seedReplayChainOutput(t, store)
	// Transaction seed spends the output of the one before it.
	chainTx := func(seed byte) (lcommon.Transaction, ocommon.Point) {
		prev := spent
		if seed > 1 {
			prev = bytes.Repeat([]byte{seed - 1}, 32)
		}
		return spenderOf(t, seed, prev, 0)
	}
	for seed := byte(1); seed <= 2; seed++ {
		tx, point := chainTx(seed)
		require.NoError(t, store.SetTransaction(
			tx, point, 0, nil, true, nil, 0,
		))
	}
	require.NoError(t, store.DeleteTransactionsAfterSlot(101, nil))
	require.Equal(t, 1, blockRows(2),
		"a rollback with the hash indexes resident keeps the identity row")

	require.NoError(t, store.DropHashIndexesContext(ctx))
	require.True(t, store.HashIndexesDeferred())
	require.ElementsMatch(t, []string{
		"idx_transaction_hash", "idx_block_identity_hash",
	}, missingHashIndexes())
	require.Equal(t, 1, blockRows(1), "a referenced identity row is kept")
	require.Zero(t, blockRows(2), "the rollback leftover is pruned")

	replay := func(seeds ...byte) {
		txn := store.Transaction(context.Background())
		t.Cleanup(func() { _ = txn.Rollback() })
		acc := store.NewBatchAccumulator()
		bindTestPayloads(t, store, acc)
		defer acc.Reset()
		for _, seed := range seeds {
			tx, point := chainTx(seed)
			require.NoError(t, store.SetTransactionBatchedHistorical(
				tx, point, 0, nil, true, true, acc, txn, 0,
			))
		}
		require.NoError(t, store.FlushBatch(acc, txn))
		require.NoError(t, txn.Commit())
	}
	replay(2, 3)
	require.NoError(t, store.DeleteTransactionsAfterSlot(102, nil))
	require.Equal(t, 1, blockRows(2), "the kept block keeps its identity row")
	require.Zero(t, blockRows(3), "a rollback in map mode removes the row")
	replay(3, 4)

	require.NoError(t, store.BuildHashIndexesContext(ctx))
	require.False(t, store.HashIndexesDeferred())
	require.Empty(t, missingHashIndexes())

	for seed := byte(1); seed <= 4; seed++ {
		hash := bytes.Repeat([]byte{seed}, 32)
		require.Equal(t, 1, blockRows(seed), "block %d", seed)
		require.Equal(t, 1, count(`
SELECT COUNT(*) FROM applied_transaction AS a
JOIN transaction AS t ON t.id = a.tx_id
JOIN block_identity AS b ON b.id = a.block_id
WHERE t.hash = ? AND b.hash = ?`, hash, hash), "block %d", seed)
	}
	require.Equal(t, 4, count("SELECT COUNT(*) FROM utxo_spend"),
		"every replayed input resolves to its output")

	for _, statement := range []string{
		"INSERT INTO block_identity (hash) VALUES (?)",
		"INSERT INTO transaction (hash) VALUES (?)",
	} {
		_, err := store.writeDB.ExecContext(
			ctx, store.dialect.Rebind(statement),
			bytes.Repeat([]byte{1}, 32),
		)
		require.Error(t, err, "rebuilt index is unique: %s", statement)
	}
}
