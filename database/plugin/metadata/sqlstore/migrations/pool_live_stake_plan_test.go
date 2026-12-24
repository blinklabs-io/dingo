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

package migrations

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	sqlite "modernc.org/sqlite"
)

// queryCapture records each query a connection runs with its bound values.
type queryCapture struct {
	mu      sync.Mutex
	queries []string
	args    [][]driver.NamedValue
}

func (c *queryCapture) record(query string, args []driver.NamedValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, query)
	c.args = append(c.args, slices.Clone(args))
}

type captureConnector struct {
	dsn     string
	capture *queryCapture
}

func (c captureConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := (&sqlite.Driver{}).Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &captureConn{Conn: conn, capture: c.capture}, nil
}

func (captureConnector) Driver() driver.Driver { return &sqlite.Driver{} }

type captureConn struct {
	driver.Conn
	capture *queryCapture
}

func (c *captureConn) QueryContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	c.capture.record(query, args)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *captureConn) ExecContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Result, error) {
	c.capture.record(query, args)
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *captureConn) BeginTx(
	ctx context.Context,
	opts driver.TxOptions,
) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

// poolLiveStakePendingQuery runs one backfill batch over a database seeded
// with statements and returns the pending reward query the batch issued, its
// bound values, and the database.
func poolLiveStakePendingQuery(
	t *testing.T,
	statements []string,
) (string, []any, *sql.DB) {
	t.Helper()
	registry, err := SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m Migration) bool {
		return m.Name == poolLiveStakeSchemaRelease
	})
	require.GreaterOrEqual(t, index, 0)
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	SeedMigratedPrefix(t, path, index+1)
	dsn := "file:" + path + "?" + testDBPragmas
	capture := &queryCapture{}
	db := sql.OpenDB(captureConnector{dsn: dsn, capture: capture})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	for _, statement := range statements {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	result, err := poolLiveStakeBackfill(ctx, Batch{
		Tx:     tx,
		Limit:  poolLiveStakeBatchPools,
		Rebind: func(query string) string { return query },
	})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.Equal(t, int64(1), result.Rows)

	var pendingQuery string
	var pendingArgs []any
	for i, query := range capture.queries {
		if strings.Contains(query, "rao.amount") {
			pendingQuery = query
			pendingArgs = nil
			for _, arg := range capture.args[i] {
				pendingArgs = append(pendingArgs, arg.Value)
			}
		}
	}
	return pendingQuery, pendingArgs, db
}

// TestPoolLiveStakeBackfillPendingRewardSeeksCreditedEpochs runs one backfill
// batch and plans the pending reward query it issued. The credential index
// must be searched on its epoch column as well as the credential, driven by
// the credited rounds. Searching on the credential alone reads every
// historic reward row of every delegator in the batch.
func TestPoolLiveStakeBackfillPendingRewardSeeksCreditedEpochs(t *testing.T) {
	t.Parallel()
	pendingQuery, pendingArgs, db := poolLiveStakePendingQuery(t, []string{
		`INSERT INTO reward_live_stake (
    credential_tag, staking_key, pool_key_hash, utxo_stake, reward_stake,
    total_stake, registered, updated_slot
) VALUES (0, x'01', x'a1', '1000', '7', '1007', 1, 1)`,
		`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot)
VALUES (5, 100)`,
		`INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES
    (x'01', x'a1', 'member', 1, 0, '1', 1, 0, 90, 100, 1),
    (x'01', x'a1', 'member', 2, 0, '1', 1, 0, 90, 100, 1),
    (x'01', x'a1', 'member', 3, 0, '1', 1, 0, 90, 100, 1),
    (x'01', x'a1', 'member', 5, 0, '40', 1, 0, 90, 100, 0)`,
	})
	require.NotEmpty(t, pendingQuery, "backfill read no pending rewards")
	ctx := context.Background()
	rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+pendingQuery,
		pendingArgs...)
	require.NoError(t, err)
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	var credentialSearch string
	for _, detail := range plan {
		if strings.Contains(
			detail,
			"idx_reward_account_output_credential_epoch",
		) {
			credentialSearch = detail
		}
	}
	require.NotEmpty(t, credentialSearch,
		"plan does not use the credential index: %v", plan)
	require.Contains(t, credentialSearch, "epoch=?",
		"credential index is not searched on epoch: %v", plan)
}

// TestPoolLiveStakeBackfillPendingRewardSkipsFoldedRounds runs one backfill
// batch over credited rounds whose outputs compaction has folded and one
// round still holding pending credits. Only the round with pending credits
// may drive the pending reward query: every credited round stays recorded,
// and a folded round still matches each delegator's output of its epoch.
// The pool's pending reward is that round's unfolded credit; an unfolded
// output of an epoch with no credited round is not pending.
func TestPoolLiveStakeBackfillPendingRewardSkipsFoldedRounds(t *testing.T) {
	t.Parallel()
	pendingQuery, pendingArgs, db := poolLiveStakePendingQuery(t, []string{
		`INSERT INTO reward_live_stake (
    credential_tag, staking_key, pool_key_hash, utxo_stake, reward_stake,
    total_stake, registered, updated_slot
) VALUES (0, x'01', x'a1', '1000', '7', '1007', 1, 1)`,
		`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot)
VALUES (2, 40), (3, 60), (5, 100)`,
		`INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES
    (x'01', x'a1', 'member', 2, 0, '1', 1, 0, 30, 40, 1),
    (x'01', x'a1', 'member', 3, 0, '1', 1, 0, 50, 60, 1),
    (x'01', x'a1', 'member', 5, 0, '40', 1, 0, 90, 100, 0),
    (x'01', x'a1', 'member', 6, 0, '1000', 1, 0, 110, 120, 0)`,
	})
	require.NotEmpty(t, pendingQuery, "backfill read no pending rewards")
	require.Equal(t, int64(40), poolPendingReward(t, db, []byte{0xa1}))
	var epochs []int64
	for _, arg := range pendingArgs {
		if epoch, ok := arg.(int64); ok {
			epochs = append(epochs, epoch)
		}
	}
	require.Equal(t, []int64{5}, epochs,
		"pending reward query is not limited to rounds with pending credits")
}

// TestPoolLiveStakeBackfillPendingRewardAllRoundsFolded runs one backfill
// batch when compaction has folded every credited round. No round drives a
// pending reward query, and the pool's pending reward is zero.
func TestPoolLiveStakeBackfillPendingRewardAllRoundsFolded(t *testing.T) {
	t.Parallel()
	pendingQuery, _, db := poolLiveStakePendingQuery(t, []string{
		`INSERT INTO reward_live_stake (
    credential_tag, staking_key, pool_key_hash, utxo_stake, reward_stake,
    total_stake, registered, updated_slot
) VALUES (0, x'01', x'a1', '1000', '7', '1007', 1, 1)`,
		`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot)
VALUES (2, 40), (3, 60)`,
		`INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES
    (x'01', x'a1', 'member', 2, 0, '1', 1, 0, 30, 40, 1),
    (x'01', x'a1', 'member', 3, 0, '1', 1, 0, 50, 60, 1),
    (x'01', x'a1', 'member', 4, 0, '1000', 1, 0, 70, 80, 0)`,
	})
	require.Empty(t, pendingQuery,
		"backfill read pending rewards with no round holding any")
	require.Equal(t, int64(0), poolPendingReward(t, db, []byte{0xa1}))
}

// poolPendingReward reads the pending_reward the backfill wrote for pool.
func poolPendingReward(t *testing.T, db *sql.DB, pool []byte) int64 {
	t.Helper()
	var pending int64
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT pending_reward FROM pool_live_stake WHERE pool_key_hash = ?`,
		pool,
	).Scan(&pending))
	return pending
}
