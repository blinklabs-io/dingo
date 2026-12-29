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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const identitySelectMarker = "SELECT id, policy_id, name FROM asset_identity"

func identityKeys(prefix byte, n int) []assetIdentityKey {
	keys := make([]assetIdentityKey, 0, n)
	for i := range n {
		keys = append(keys, assetIdentityKey{
			policy: string(bytesRepeat(prefix, 28)),
			name:   fmt.Sprintf("asset-%03d", i),
		})
	}
	return keys
}

// identitySelects returns the text of every identity lookup the store ran.
func identitySelects(recorder *statementRecorder) []string {
	var out []string
	for _, execution := range recorder.executions() {
		if strings.Contains(execution.query, identitySelectMarker) {
			out = append(out, execution.query)
		}
	}
	return out
}

func ensureInTxn(
	t *testing.T,
	store *Store,
	txn types.Txn,
	keys []assetIdentityKey,
) map[assetIdentityKey]int64 {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	ids, err := ensureAssetIdentities(
		ctx, db, store, keys, store.dialect.ParameterLimit(),
	)
	require.NoError(t, err)
	return ids
}

func requireIdentityRowsExist(
	t *testing.T,
	store *Store,
	ids map[assetIdentityKey]int64,
) {
	t.Helper()
	for key, id := range ids {
		var count int
		require.NoError(t, store.writeDB.QueryRowContext(
			context.Background(),
			`SELECT COUNT(*) FROM asset_identity
WHERE id = ? AND policy_id = ? AND name = ?`,
			id, []byte(key.policy), []byte(key.name),
		).Scan(&count))
		require.Equal(t, 1, count,
			"identity %x/%x id %d is not a committed row",
			key.policy, key.name, id)
	}
}

func TestEnsureAssetIdentitiesSecondFlushIssuesNoIdentitySelect(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	keys := identityKeys(0x31, 40)

	first := store.Transaction(context.Background())
	want := ensureInTxn(t, store, first, keys)
	require.NoError(t, first.Commit())
	require.NotEmpty(t, identitySelects(recorder))

	before := len(identitySelects(recorder))
	second := store.Transaction(context.Background())
	got := ensureInTxn(t, store, second, keys)
	require.NoError(t, second.Commit())

	require.Equal(t, want, got)
	require.Len(t, identitySelects(recorder), before,
		"a second flush of resolved assets must not select identities")
}

func TestEnsureAssetIdentitiesKeepsNoIdsFromRolledBackTransaction(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	keys := identityKeys(0x32, 12)

	rolledBack := store.Transaction(context.Background())
	ensureInTxn(t, store, rolledBack, keys)
	require.NoError(t, rolledBack.Rollback())

	var count int
	require.NoError(t, store.writeDB.QueryRowContext(
		context.Background(), `SELECT COUNT(*) FROM asset_identity`,
	).Scan(&count))
	require.Zero(t, count)

	next := store.Transaction(context.Background())
	ids := ensureInTxn(t, store, next, keys)
	require.NoError(t, next.Commit())
	require.Len(t, ids, len(keys))
	requireIdentityRowsExist(t, store, ids)
}

func TestEnsureAssetIdentitiesKeepsNoIdsFromRolledBackSavepoint(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	kept := identityKeys(0x33, 3)
	undone := identityKeys(0x34, 3)

	txn := store.Transaction(context.Background()).(*sqlTxn) //nolint:forcetypeassert
	ensureInTxn(t, store, txn, kept)
	require.NoError(t, txn.SavePoint("identities"))
	ensureInTxn(t, store, txn, undone)
	require.NoError(t, txn.RollbackTo("identities"))
	ids := ensureInTxn(t, store, txn, append(kept, undone...))
	require.NoError(t, txn.Commit())

	require.Len(t, ids, len(kept)+len(undone))
	requireIdentityRowsExist(t, store, ids)
}

// The DRep power batch issues its own SAVEPOINT on the transaction, and the
// overlay or replay rows it flushes may insert identities.
func TestEnsureAssetIdentitiesKeepsNoIdsFromRolledBackDRepPowerBatch(
	t *testing.T,
) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	keys := identityKeys(0x35, 3)
	errBatch := errors.New("batch failed")

	txn := store.Transaction(context.Background())
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	err = store.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
		_, err := ensureAssetIdentities(
			ctx, db, store, keys, store.dialect.ParameterLimit(),
		)
		require.NoError(t, err)
		return errBatch
	})
	require.ErrorIs(t, err, errBatch)
	ids := ensureInTxn(t, store, txn, keys)
	require.NoError(t, txn.Commit())

	require.Len(t, ids, len(keys))
	requireIdentityRowsExist(t, store, ids)
}

func TestEnsureAssetIdentitiesLookupTextDoesNotVaryWithBatchSize(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	txn := store.Transaction(context.Background())
	// Each call asks about a distinct number of assets the store has not seen.
	for i, size := range []int{1, 3, 7, 20, 41} {
		ensureInTxn(t, store, txn, identityKeys(byte(0x40+i), size))
	}
	require.NoError(t, txn.Commit())

	distinct := map[string]struct{}{}
	for _, query := range identitySelects(recorder) {
		distinct[query] = struct{}{}
	}
	require.Len(t, distinct, 1,
		"the lookup must have one statement text: %v", distinct)
}

func TestAssetIdentityCacheStaysBounded(t *testing.T) {
	t.Parallel()
	cache := newIDCache[assetIdentityKey](16)
	for i := range 1000 {
		cache.put(assetIdentityKey{name: fmt.Sprintf("n%d", i)}, int64(i))
	}
	require.LessOrEqual(t, len(cache.ids), 16)
}
