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
	"maps"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestPostgresSpendRows(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	testSpendRows(
		t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLSpendRows(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	testSpendRows(
		t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

// testSpendRows applies a spend, a second spend of the same output and a
// rollback of the first on a real server: the spend is an appended row, the
// second spender conflicts, and the rollback leaves the output live.
func testSpendRows(t *testing.T, store *Store) {
	t.Helper()
	hash := bytes.Repeat([]byte{0xd1}, 32)
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: hash, OutputIdx: 0, AddedSlot: 1, Amount: 7, Address: []byte{0x01},
	}))
	live, err := store.GetUtxo(hash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, live)

	first, firstPoint := spenderOf(t, 0x01, hash, 0)
	require.NoError(t, store.SetTransaction(
		first, firstPoint, 0, nil, false, nil, 0,
	))
	gone, err := store.GetUtxo(hash, 0, nil)
	require.NoError(t, err)
	require.Nil(t, gone)
	spent, err := store.GetUtxoIncludingSpent(hash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, spent)
	require.Equal(t, firstPoint.Slot, spent.DeletedSlot)
	require.EqualValues(t, firstPoint.Hash, spent.SpentAtTxHash)

	second, secondPoint := spenderOf(t, 0x02, hash, 0)
	require.ErrorIs(t, store.SetTransaction(
		second, secondPoint, 0, nil, false, nil, 0,
	), types.ErrUtxoConflict)

	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(
		firstPoint.Slot-1, nil,
	))
	restored, err := store.GetUtxo(hash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, restored)

	require.NoError(t, store.MarkUtxosDeletedAtSlot(
		nil, []types.UtxoKey{{TxId: hash, OutputIdx: 0}}, 90,
	))
	marked, err := store.GetUtxoIncludingSpent(hash, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(90), marked.DeletedSlot)
	require.NoError(t, store.SetUtxoDeletedAtSlot(
		mockInput(t, hash, 0), 90, firstPoint.Hash, nil,
	))
	named, err := store.GetUtxoIncludingSpent(hash, 0, nil)
	require.NoError(t, err)
	require.EqualValues(t, firstPoint.Hash, named.SpentAtTxHash)
}

func TestPostgresSpendPresence(t *testing.T) {
	t.Parallel()
	checks := maps.Clone(spendPresenceChecks)
	checks["concurrent"] = testConcurrentSpendConflicts
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dsn, schema := newPostgresIntegrationSchema(t)
			check(t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema))
		})
	}
}

func TestMySQLSpendPresence(t *testing.T) {
	t.Parallel()
	for name, check := range spendPresenceChecks {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dsn, database := newMySQLIntegrationDatabase(t)
			check(t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database))
		})
	}
}

var spendPresenceChecks = map[string]func(*testing.T, *Store){
	"slot zero":     testSlotZeroSpendIsSpent,
	"second insert": testSecondSpendInsertConflicts,
}

// testConcurrentSpendConflicts spends one output from two transactions
// whose lookups both find it live: the second waits on the first's
// uncommitted spend row and, once the first commits, is refused as a
// conflict rather than with the engine's duplicate-key error. It observes
// the wait through pg_stat_activity, so it runs on PostgreSQL only.
func testConcurrentSpendConflicts(t *testing.T, store *Store) {
	t.Helper()
	hash := bytes.Repeat([]byte{0xd3}, 32)
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId: hash, OutputIdx: 0, AddedSlot: 1, Amount: 7, Address: []byte{0x01},
	}))
	first, firstPoint := spenderOf(t, 0x03, hash, 0)
	second, secondPoint := spenderOf(t, 0x04, hash, 0)

	txn := store.Transaction(context.Background())
	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()
	require.NoError(t, store.SetTransaction(
		first, firstPoint, 0, nil, false, txn, 0,
	))
	done := make(chan error, 1)
	go func() {
		done <- store.SetTransaction(
			second, secondPoint, 0, nil, false, nil, 0,
		)
	}()
	waiting := "SELECT COUNT(*) FROM pg_stat_activity " +
		"WHERE wait_event_type = 'Lock' AND query LIKE '%utxo_spend%'"
	testutil.WaitForCondition(t, func() bool {
		var n int
		return store.writeDB.QueryRow(waiting).Scan(&n) == nil && n > 0
	}, 10*time.Second, "the second spend must wait on the first")
	require.NoError(t, txn.Commit())
	committed = true
	require.ErrorIs(t,
		testutil.RequireReceive(t, done, 10*time.Second, "second spend"),
		types.ErrUtxoConflict,
	)
}
