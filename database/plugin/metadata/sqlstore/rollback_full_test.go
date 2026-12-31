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
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// fillSQLite caps store's database two pages above its current size, so a
// large insert fails with SQLITE_FULL, which SQLite answers by rolling the
// whole transaction back itself.
func fillSQLite(t *testing.T, store *Store) {
	t.Helper()
	store.writeDB.SetMaxOpenConns(1)
	var pages int
	require.NoError(
		t,
		store.writeDB.QueryRow("PRAGMA page_count").Scan(&pages),
	)
	require.NoError(t, store.writeDB.QueryRow(
		fmt.Sprintf("PRAGMA max_page_count=%d", pages+2),
	).Scan(&pages))
}

const overflowingInsert = "INSERT INTO sync_state (sync_key, value) " +
	"VALUES ('full', hex(zeroblob(4000000)))"

func TestWriteTransactionReportsOnlyTheFullDiskError(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	fillSQLite(t, store)

	tx, err := store.beginWriteTx(t.Context())
	require.NoError(t, err)
	err = store.runWriteTransaction(
		t.Context(),
		tx,
		func(db queryer, ctx context.Context) error {
			_, err := db.ExecContext(ctx, overflowingInsert)
			return err
		},
	)
	require.ErrorContains(t, err, "database or disk is full")
	require.NotContains(t, err.Error(), "cannot rollback")

	// The store's only write connection is usable again.
	require.NoError(t, store.SetSyncState("after", "ok", nil))
}

func TestTransactionRollbackAfterSQLiteEndedItSucceeds(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	fillSQLite(t, store)

	txn := store.Transaction(t.Context())
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, overflowingInsert)
	require.ErrorContains(t, err, "database or disk is full")
	require.NoError(t, txn.Rollback())
}
