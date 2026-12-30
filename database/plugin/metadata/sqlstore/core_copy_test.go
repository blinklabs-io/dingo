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
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// TestCoreCopyPlanCarriesCoreModeTables verifies that the real copy planner
// preserves the SQL state needed for consensus and ledger adoption.
func TestCoreCopyPlanCarriesCoreModeTables(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	ctx := t.Context()
	copied, err := store.coreCopyTables(ctx)
	require.NoError(t, err)
	for _, table := range []string{
		"certs", "pool_stake_snapshot", "leios_transaction_context",
		"transaction", "applied_transaction",
		"move_instantaneous_rewards", "move_instantaneous_rewards_reward",
		"node_settings", "node_settings_gate", "sync_state", "tip",
		"commit_timestamp", "utxo", "account", "pool",
	} {
		require.Contains(t, copied, table)
	}
	for _, table := range []string{
		"address_transaction", "redeemer_script",
		"asset_identity", "asset_holding", "minted_asset",
	} {
		require.NotContains(t, copied, table)
	}
	var copiedWhole []string
	for _, table := range copied {
		key, err := store.primaryKey(ctx, table)
		require.NoError(t, err)
		if len(key) == 0 {
			copiedWhole = append(copiedWhole, table)
		}
	}
	if os.Getenv("DINGO_PRINT_CORE_COPY_PLAN") != "" {
		all, err := store.schemaTables(ctx)
		require.NoError(t, err)
		var droppedByForeignKey []string
		for _, table := range all {
			if !slices.Contains(coreCopyFixedExclusions, table) &&
				!slices.Contains(coreCopyAPITables, table) &&
				!slices.Contains(copied, table) {
				droppedByForeignKey = append(droppedByForeignKey, table)
			}
		}
		t.Logf("copied: %v", copied)
		t.Logf("dropped by foreign keys: %v", droppedByForeignKey)
		t.Logf("copied whole: %v", copiedWhole)
	}
	// A table with any primary key, composite included, has a resumable
	// cursor; only a table without one is copied in one transaction.
	require.Empty(t, copiedWhole)
}

func TestConsensusCopyCarriesCoreModeState(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, _ := newManagementTestStoreWithRawDB(t)
	testConsensusCopyCarriesCoreModeState(t, source, dest)
}

func testConsensusCopyCarriesCoreModeState(
	t *testing.T,
	source, dest *Store,
) {
	t.Helper()
	raw, target := source.writeDB, dest.writeDB
	ctx := context.Background()
	if _, err := raw.Exec("DELETE FROM sync_state"); err != nil {
		t.Fatal(err)
	}
	_, err := raw.Exec(
		`INSERT INTO node_settings (id,storage_mode,network) VALUES (1,'api','preview')`,
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		source.dialect.Rebind(
			`INSERT INTO tip(id,hash,slot,block_number) VALUES(1,?,1234,55)`,
		),
		[]byte{1, 2, 3},
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO commit_timestamp(id,timestamp) VALUES(1,9876)`,
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		source.dialect.Rebind(
			`INSERT INTO datum(id,hash,raw_datum,added_slot) VALUES(1,?,?,12)`,
		),
		[]byte{1},
		[]byte{2},
	)
	require.NoError(t, err)
	// A core-mode epoch boundary reads the MIR certificates of its epoch.
	for i := 1; i <= coreCopyBatchRows+2; i++ {
		_, err = raw.Exec(
			source.dialect.Rebind(
				`INSERT INTO move_instantaneous_rewards(id,pot,certificate_id,added_slot,other_pot) VALUES(?,0,?,?,'0')`,
			),
			i, i, 100+i,
		)
		require.NoError(t, err)
	}
	_, err = raw.Exec(
		source.dialect.Rebind(
			`INSERT INTO move_instantaneous_rewards_reward(id,credential,credential_tag,amount,mir_id) VALUES(1,?,0,'5',2)`,
		),
		[]byte{7},
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		source.dialect.Rebind(
			`INSERT INTO address_transaction(id,payment_key_id,transaction_id,slot,tx_index) VALUES(1,?,1,12,0)`,
		),
		int64(9),
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO epoch(id,epoch_id,start_slot,era_id,slot_length,length_in_slots) VALUES(1,4,1000,1,1000,432000)`,
	)
	require.NoError(t, err)
	// A table with a composite key, larger than one batch.
	for i := 0; i <= coreCopyBatchRows; i++ {
		_, err = raw.Exec(
			source.dialect.Rebind(
				`INSERT INTO account_inactivity_activation(credential_tag,staking_key) VALUES(0,?)`,
			),
			[]byte{byte(i >> 8), byte(i)},
		)
		require.NoError(t, err)
	}
	require.NoError(t, source.SetSyncState("zz:family-key", "x", nil))
	for i := range coreCopyBatchRows + 3 {
		require.NoError(
			t,
			source.SetSyncState(
				fmt.Sprintf("state:%08d", i),
				fmt.Sprintf("value:%d", i),
				nil,
			),
		)
	}
	injected := errors.New("interrupted after durable batch")
	err = source.CopyConsensusStateTo(ctx, dest, func(table string) error {
		if table == "sync_state" {
			return injected
		}
		return nil
	})
	require.ErrorIs(t, err, injected)
	var count int
	require.NoError(
		t,
		target.QueryRow(`SELECT count(*) FROM sync_state WHERE sync_key LIKE 'state:%'`).
			Scan(&count),
	)
	require.Equal(t, coreCopyBatchRows, count)
	require.NoError(t, source.CopyConsensusStateTo(ctx, dest, nil))
	require.NoError(
		t,
		target.QueryRow(`SELECT count(*) FROM sync_state WHERE sync_key LIKE 'state:%'`).
			Scan(&count),
	)
	require.Equal(t, coreCopyBatchRows+3, count)
	for table, want := range map[string]int{
		"datum":                             1,
		"move_instantaneous_rewards":        coreCopyBatchRows + 2,
		"move_instantaneous_rewards_reward": 1,
		"address_transaction":               0,
		"epoch":                             1,
		"account_inactivity_activation":     coreCopyBatchRows + 1,
	} {
		require.NoError(
			t,
			target.QueryRow(`SELECT count(*) FROM `+dest.dialect.QuoteIdentifier(table)).Scan(&count),
		)
		require.Equal(t, want, count, table)
	}
	require.NoError(t, target.QueryRow(
		`SELECT count(*) FROM sync_state WHERE sync_key = 'zz:family-key'`,
	).Scan(&count))
	require.Equal(t, 1, count, "a ledger-state family's sync state is copied")
	effects, err := dest.GetMIRCertsInSlotRange(100, 1000, nil)
	require.NoError(t, err)
	require.Len(t, effects, coreCopyBatchRows+2)
	// The destination's identity sequences continue past the copied keys.
	_, err = target.Exec(
		`INSERT INTO move_instantaneous_rewards(pot,certificate_id,added_slot,other_pot) VALUES(0,0,999,'0')`,
	)
	require.NoError(t, err)
	require.NoError(t, dest.FinishConsensusSettingsCopy(ctx, 4, 1234))
	settings, err := dest.GetNodeSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, "core", settings.StorageMode)
	original, err := source.GetNodeSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, "api", original.StorageMode)
	complete, err := dest.GetSyncState(CoreCopyCompleteKey, nil)
	require.NoError(t, err)
	require.Equal(t, "1", complete)
}

func TestConsensusCopyBatchAndCursorAreAtomic(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, target := newManagementTestStoreWithRawDB(t)
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, source.SetSyncState(key, key, nil))
	}
	_, err := target.Exec(
		`CREATE TRIGGER refuse_partial_copy BEFORE INSERT ON sync_state WHEN NEW.sync_key = 'b' BEGIN SELECT RAISE(ABORT,'injected batch failure'); END`,
	)
	require.NoError(t, err)
	require.ErrorContains(
		t,
		source.CopyConsensusStateTo(context.Background(), dest, nil),
		"injected batch failure",
	)
	var count int
	require.NoError(
		t,
		target.QueryRow(`SELECT count(*) FROM sync_state WHERE sync_key IN ('a','b','c')`).
			Scan(&count),
	)
	require.Zero(
		t,
		count,
		"a failed batch must leave no rows or advanced cursor",
	)
	cursor, err := dest.GetSyncState(coreCopyPrefix+"cursor:sync_state", nil)
	require.NoError(t, err)
	require.Empty(t, cursor)
	_, err = target.Exec(`DROP TRIGGER refuse_partial_copy`)
	require.NoError(t, err)
	require.NoError(
		t,
		source.CopyConsensusStateTo(context.Background(), dest, nil),
	)
	require.NoError(
		t,
		target.QueryRow(`SELECT count(*) FROM sync_state WHERE sync_key IN ('a','b','c')`).
			Scan(&count),
	)
	require.Equal(t, 3, count)
}

// The MySQL migration lock table lives beside the schema in the destination;
// copying the source's row over it would make two databases share a lock name.
func TestCoreCopyPlanSkipsMigrationLockTable(t *testing.T) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	ctx := t.Context()
	_, err := db.ExecContext(
		ctx,
		"CREATE TABLE "+migrations.LockTableName+
			" (id INTEGER PRIMARY KEY, secret TEXT NOT NULL)",
	)
	require.NoError(t, err)
	copied, err := store.coreCopyTables(ctx)
	require.NoError(t, err)
	require.NotContains(t, copied, migrations.LockTableName)
}

// TestConsensusCopyResumesCompositeKeyTable proves a table keyed by several
// columns commits in batches with a cursor, so an interrupted copy resumes
// after the last committed batch rather than from the first row.
func TestConsensusCopyResumesCompositeKeyTable(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, target := newManagementTestStoreWithRawDB(t)
	ctx := t.Context()
	total := coreCopyBatchRows*2 + 7
	want := make([]string, 0, total)
	for i := range total {
		// Epoch, pool and credential vary so the batch boundary falls
		// between rows that differ in different key columns.
		epoch := i % 3
		pool := []byte{byte(i % 5)}
		staking := []byte{byte(i >> 8), byte(i)}
		rewardType := []string{"member", "leader"}[i%2]
		_, err := source.writeDB.Exec(
			source.dialect.Rebind(
				`INSERT INTO reward_account_output(staking_key,pool_key_hash,reward_type,epoch,credential_tag,amount,spendable,captured_slot,boundary_slot) VALUES(?,?,?,?,?,'1',TRUE,1,1)`,
			),
			staking, pool, rewardType, epoch, i%2,
		)
		require.NoError(t, err)
		want = append(want, fmt.Sprintf(
			"%d/%x/%d/%x/%s", epoch, pool, i%2, staking, rewardType,
		))
	}
	slices.Sort(want)
	injected := errors.New("interrupted after durable batch")
	err := source.CopyConsensusStateTo(ctx, dest, func(table string) error {
		if table == "reward_account_output" {
			return injected
		}
		return nil
	})
	require.ErrorIs(t, err, injected)
	var count int
	require.NoError(t, target.QueryRow(
		`SELECT count(*) FROM reward_account_output`,
	).Scan(&count))
	require.Equal(
		t, coreCopyBatchRows, count,
		"an interrupted composite-key copy commits one batch at a time",
	)
	require.NoError(t, source.CopyConsensusStateTo(ctx, dest, nil))
	rows, err := target.Query(
		`SELECT epoch, pool_key_hash, credential_tag, staking_key, reward_type FROM reward_account_output`,
	)
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var (
			epoch, tag    int
			pool, staking []byte
			rewardType    string
		)
		require.NoError(t, rows.Scan(&epoch, &pool, &tag, &staking, &rewardType))
		got = append(got, fmt.Sprintf(
			"%d/%x/%d/%x/%s", epoch, pool, tag, staking, rewardType,
		))
	}
	require.NoError(t, rows.Err())
	slices.Sort(got)
	require.Equal(t, want, got, "resume neither skips nor repeats a row")
}

// TestConsensusCopyRestartsFromOldSingleColumnCursor proves a cursor left by
// a release whose table was keyed by one id does not fail the copy of the
// table, now keyed by several columns: the table is cleared and copied again.
func TestConsensusCopyRestartsFromOldSingleColumnCursor(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, target := newManagementTestStoreWithRawDB(t)
	ctx := t.Context()
	const insert = `INSERT INTO reward_account_output(staking_key,pool_key_hash,reward_type,epoch,credential_tag,amount,spendable,captured_slot,boundary_slot) VALUES(?,?,?,?,?,'1',TRUE,1,1)`
	for i := range 4 {
		_, err := source.writeDB.Exec(
			source.dialect.Rebind(insert),
			[]byte{byte(i)}, []byte{1}, "member", i, 0,
		)
		require.NoError(t, err)
	}
	// The interrupted copy left a row the source no longer has and a cursor
	// of the old shape.
	_, err := target.Exec(
		dest.dialect.Rebind(insert),
		[]byte{0xee}, []byte{9}, "leader", 99, 1,
	)
	require.NoError(t, err)
	_, err = target.Exec(
		dest.dialect.Rebind(
			`INSERT INTO sync_state(sync_key, value) VALUES(?, ?)`,
		),
		CoreCopyCursorPrefix+"reward_account_output",
		`{"after":"3","int":true,"done":false}`,
	)
	require.NoError(t, err)
	require.NoError(t, source.CopyConsensusStateTo(ctx, dest, nil))
	var count, stale int
	require.NoError(t, target.QueryRow(
		`SELECT count(*), count(CASE WHEN epoch = 99 THEN 1 END) FROM reward_account_output`,
	).Scan(&count, &stale))
	require.Equal(t, 4, count, "the table is copied again from its first row")
	require.Zero(t, stale, "rows of the abandoned copy are cleared")
}

// TestCopyKeyBoundMySQLUsesIndexRange proves the MySQL bound is a range on
// the leading key column with no row-value comparison, and that it selects
// the same rows as the row-value form the other dialects use.
func TestCopyKeyBoundMySQLUsesIndexRange(t *testing.T) {
	t.Parallel()
	keys := []string{"a", "b", "c"}
	clause, _ := copyKeyBound("mysql", keys, []any{1, 1, 1})
	require.True(
		t, strings.HasPrefix(clause, "a >= ? AND "),
		"the leading column is bounded by a range: %s", clause,
	)
	require.NotContains(t, clause, "(a, b, c)")
	pgClause, _ := copyKeyBound("postgres", keys, []any{1, 1, 1})
	require.Equal(t, "(a, b, c) > (?, ?, ?)", pgClause)

	_, db := newManagementTestStoreWithRawDB(t)
	_, err := db.Exec(`CREATE TABLE bound_probe(a INTEGER, b BLOB, c TEXT, PRIMARY KEY(a, b, c))`)
	require.NoError(t, err)
	var all [][]any
	for a := range 3 {
		for b := range 3 {
			for c := range 3 {
				all = append(all, []any{a, []byte{byte(b)}, fmt.Sprint(c)})
			}
		}
	}
	for _, row := range all {
		_, err := db.Exec(`INSERT INTO bound_probe VALUES(?,?,?)`, row...)
		require.NoError(t, err)
	}
	selected := func(dialect string, bound []any) []string {
		clause, args := copyKeyBound(dialect, keys, bound)
		rows, err := db.Query(
			`SELECT a, hex(b), c FROM bound_probe WHERE `+clause+
				` ORDER BY a, b, c`, args...,
		)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var a int
			var b, c string
			require.NoError(t, rows.Scan(&a, &b, &c))
			out = append(out, fmt.Sprintf("%d/%s/%s", a, b, c))
		}
		require.NoError(t, rows.Err())
		return out
	}
	for _, bound := range all {
		require.Equal(
			t, selected("postgres", bound), selected("mysql", bound),
			"bound %v", bound,
		)
	}
}
