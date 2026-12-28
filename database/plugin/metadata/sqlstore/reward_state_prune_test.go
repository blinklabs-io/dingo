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
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// seedRewardPruneFixture writes reward rows for epochs 0..5 whose flags
// exercise every branch of the prune predicate: credited rounds 1 and 3
// with unfolded credits (kept), folded credits (pruned), guarded and
// unspendable outputs (pruned), and outputs of rounds never credited
// (pruned). Every epoch also carries stake inputs. Extra prunable rows in
// epoch 0 take both tables beyond the initial batch size.
func seedRewardPruneFixture(t *testing.T, store *Store) {
	t.Helper()
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
			{SnapshotEpoch: 3, BoundarySlot: 300},
		}, nil,
	))
	var outputs []*models.RewardAccountOutput
	var inputs []*models.RewardStakeInput
	for epoch := range uint64(6) {
		for i := range 7 {
			key := bytesRepeat(0xd0, 28)
			key[26] = byte(epoch)
			key[27] = byte(i)
			outputs = append(outputs, &models.RewardAccountOutput{
				Epoch: epoch, CredentialTag: uint8(i % 2), StakingKey: key,
				PoolKeyHash: bytesRepeat(0xd1, 28), RewardType: "member",
				Amount:    types.Uint64(uint64(10*epoch) + uint64(i) + 1),
				Spendable: i%3 != 0, Guarded: i == 4,
				CapturedSlot: epoch * 100, BoundarySlot: epoch * 100,
			})
			inputs = append(inputs, &models.RewardStakeInput{
				Epoch: epoch, CredentialTag: uint8(i % 2), StakingKey: key,
				PoolKeyHash: bytesRepeat(0xd1, 28),
				Stake:       types.Uint64(uint64(i) + 1), Registered: true,
				CapturedSlot: epoch * 100, BoundarySlot: epoch * 100,
			})
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))
	_, err := store.writeDB.Exec(
		`UPDATE reward_account_output SET folded = TRUE WHERE credential_tag = 1 AND epoch IN (1, 3)`,
	)
	require.NoError(t, err)
	// Use set-based inserts for the padding; the mixed reward rows above
	// are written through their ordinary store APIs.
	for _, insert := range []string{
		`INSERT INTO reward_stake_input(
    epoch, credential_tag, staking_key, pool_key_hash,
    stake, registered, captured_slot, boundary_slot
)
SELECT 0, 0, CAST(printf('%028x', n) AS BLOB), ?, '1', TRUE, 0, 0 FROM keys`,
		`INSERT INTO reward_account_output(
    epoch, credential_tag, staking_key, pool_key_hash,
    reward_type, amount, spendable, captured_slot, boundary_slot
)
SELECT 0, 0, CAST(printf('%028x', n) AS BLOB), ?, 'member', '1', FALSE, 0, 0 FROM keys`,
	} {
		_, err := store.writeDB.ExecContext(
			t.Context(), rewardPruneKeySeries+insert, rewardStatePruneInitialRows, bytesRepeat(0xd1, 28),
		)
		require.NoError(t, err)
	}
}

const rewardPruneKeySeries = `
WITH RECURSIVE keys(n) AS (
    SELECT 1 UNION ALL SELECT n + 1 FROM keys WHERE n < ?
)
`

// rewardRowsSnapshot lists every remaining reward row with the columns the
// prune predicate reads, in a fixed order, for comparing two stores.
func rewardRowsSnapshot(t *testing.T, store *Store) []string {
	t.Helper()
	var ret []string
	for _, query := range []string{
		`SELECT 'output', epoch, credential_tag, staking_key, amount,
        spendable, guarded, folded
 FROM reward_account_output
 ORDER BY epoch, credential_tag, staking_key, amount`,
		`SELECT 'input', epoch, credential_tag, staking_key, stake, 0, 0, 0
 FROM reward_stake_input
 ORDER BY epoch, credential_tag, staking_key, stake`,
	} {
		rows, err := store.readDB.QueryContext(context.Background(), query)
		require.NoError(t, err)
		for rows.Next() {
			var kind, amount string
			var epoch, tag int64
			var key []byte
			var spendable, guarded, folded bool
			require.NoError(t, rows.Scan(
				&kind, &epoch, &tag, &key, &amount,
				&spendable, &guarded, &folded,
			))
			ret = append(ret, fmt.Sprintf("%s %d %d %x %s %v %v %v",
				kind, epoch, tag, key, amount, spendable, guarded, folded))
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	return ret
}

// TestDeleteRewardStateBeforeEpochBatchesMatchSingleDelete pins that the
// batched prune, which commits a bounded number of rows per transaction so
// block application can interleave, leaves exactly the rows the single
// statement inside a caller's transaction leaves.
func TestDeleteRewardStateBeforeEpochBatchesMatchSingleDelete(t *testing.T) {
	t.Parallel()
	single := newManagementTestStore(t)
	seedRewardPruneFixture(t, single)
	txn := single.Transaction(context.Background())
	require.NoError(
		t,
		single.DeleteRewardStateBeforeEpoch(context.Background(), 4, txn),
	)
	require.NoError(t, txn.Commit())
	want := rewardRowsSnapshot(t, single)
	require.NotEmpty(t, want)

	batched, observed := newRewardPruneStore(t)
	seedRewardPruneFixture(t, batched)
	before := rewardRowsSnapshot(t, batched)
	require.Greater(t, len(before), len(want), "the fixture has rows to prune")
	require.NoError(
		t,
		batched.DeleteRewardStateBeforeEpoch(context.Background(), 4, nil),
	)
	require.Equal(t, want, rewardRowsSnapshot(t, batched))
	var tables []string
	for _, batch := range observed.batches {
		tables = append(tables, batch.table)
	}
	require.Equal(t, []string{
		"reward_stake_input", "reward_stake_input",
		"reward_account_output", "reward_account_output",
	}, tables, "each table crosses a real commit boundary")

	for _, row := range want {
		var epoch, tag int
		var kind string
		_, err := fmt.Sscanf(row, "%s %d %d", &kind, &epoch, &tag)
		require.NoError(t, err)
		if kind == "input" {
			require.GreaterOrEqual(
				t,
				epoch,
				4,
				"stake inputs keep only the window: %s",
				row,
			)
			continue
		}
		if epoch < 4 {
			require.Contains(
				t,
				[]int{1, 3},
				epoch,
				"only a credited round's rows survive below the window: %s",
				row,
			)
			require.Contains(t, row, " true false false",
				"only unfolded spendable unguarded credits survive: %s", row)
		}
	}
}

// TestDeleteRewardStateBeforeEpochResumesAfterInterruptedBatch pins the
// crash-safety argument behind batching: a prune that stops between two
// committed batches leaves nothing inconsistent, and the next prune of the
// same epoch finishes the job to the identical end state.
func TestDeleteRewardStateBeforeEpochResumesAfterInterruptedBatch(
	t *testing.T,
) {
	t.Parallel()
	single := newManagementTestStore(t)
	seedRewardPruneFixture(t, single)
	txn := single.Transaction(context.Background())
	require.NoError(
		t,
		single.DeleteRewardStateBeforeEpoch(context.Background(), 4, txn),
	)
	require.NoError(t, txn.Commit())
	want := rewardRowsSnapshot(t, single)

	store, observed := newRewardPruneStore(t)
	seedRewardPruneFixture(t, store)
	initial := rewardRowsSnapshot(t, store)
	stop := errors.New("interrupted between batches")
	observed.afterCommit = func() error { return stop }
	err := store.DeleteRewardStateBeforeEpoch(context.Background(), 4, nil)
	require.ErrorIs(t, err, stop)
	require.Len(t, observed.batches, 1)
	require.EqualValues(t, rewardStatePruneInitialRows, observed.batches[0].deleted)
	partial := rewardRowsSnapshot(t, store)
	require.Equal(t, len(initial)-rewardStatePruneInitialRows, len(partial),
		"the first batch committed")
	require.Greater(t, len(partial), len(want), "the prune was cut short")
	for _, row := range want {
		require.Contains(t, partial, row,
			"an interrupted prune never removes a row the full prune keeps")
	}

	observed.afterCommit = nil
	require.NoError(
		t,
		store.DeleteRewardStateBeforeEpoch(context.Background(), 4, nil),
	)
	require.Equal(t, want, rewardRowsSnapshot(t, store))
	require.NoError(
		t,
		store.DeleteRewardStateBeforeEpoch(context.Background(), 4, nil),
		"a prune with nothing left to do succeeds",
	)
	require.Equal(t, want, rewardRowsSnapshot(t, store))
}

// rewardPruneBatch records a committed SQLite transaction that selected a
// page of reward rows. Counts come from the actual LIMIT and DELETE results.
type rewardPruneBatch struct {
	table     string
	requested int64
	deleted   int64
	started   time.Time
	hold      time.Duration
}

type rewardPruneObservation struct {
	selects      int
	batches      []rewardPruneBatch
	beforeSelect func() error
	afterCommit  func() error
}

type rewardPruneConn struct {
	*recordingConn
	observation *rewardPruneObservation
	batch       *rewardPruneBatch
}

func (c *rewardPruneConn) BeginTx(
	ctx context.Context, opts driver.TxOptions,
) (driver.Tx, error) {
	tx, err := c.recordingConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &rewardPruneTxn{Tx: tx, conn: c}, nil
}

func (c *rewardPruneConn) QueryContext(
	ctx context.Context, query string, args []driver.NamedValue,
) (driver.Rows, error) {
	for table, prefix := range map[string]string{
		"reward_stake_input":    "SELECT id FROM reward_stake_input\nWHERE id > ",
		"reward_account_output": "\nSELECT epoch, pool_key_hash, credential_tag, staking_key, reward_type\nFROM reward_account_output INDEXED BY sqlite_autoindex_reward_account_output_1",
	} {
		if strings.HasPrefix(query, prefix) {
			// Both end with the batch size: stake inputs as LIMIT, reward
			// outputs as the OFFSET of the batch's last key.
			limit, ok := args[len(args)-1].Value.(int64)
			if !ok {
				return nil, fmt.Errorf("reward prune size has type %T, want int64", args[len(args)-1].Value)
			}
			if table == "reward_account_output" {
				limit++
			}
			c.observation.selects++
			c.batch = &rewardPruneBatch{
				table: table, requested: limit, started: time.Now(),
			}
			if before := c.observation.beforeSelect; before != nil {
				if err := before(); err != nil {
					return nil, err
				}
			}
			break
		}
	}
	return c.recordingConn.QueryContext(ctx, query, args)
}

func (c *rewardPruneConn) ExecContext(
	ctx context.Context, query string, args []driver.NamedValue,
) (driver.Result, error) {
	result, err := c.recordingConn.ExecContext(ctx, query, args)
	if err != nil || c.batch == nil ||
		!(strings.HasPrefix(query, "DELETE FROM reward_stake_input WHERE id IN (") ||
			strings.HasPrefix(query, "DELETE FROM reward_account_output INDEXED BY sqlite_autoindex_reward_account_output_1 WHERE ")) {
		return result, err
	}
	rows, err := result.RowsAffected()
	c.batch.deleted += rows
	return result, err
}

type rewardPruneTxn struct {
	driver.Tx
	conn *rewardPruneConn
}

func (tx *rewardPruneTxn) Commit() error {
	batch := tx.conn.batch
	tx.conn.batch = nil
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	if batch != nil {
		batch.hold = time.Since(batch.started)
		observation := tx.conn.observation
		observation.batches = append(observation.batches, *batch)
		if after := observation.afterCommit; after != nil {
			return after()
		}
	}
	return nil
}

func (tx *rewardPruneTxn) Rollback() error {
	tx.conn.batch = nil
	return tx.Tx.Rollback()
}

func newRewardPruneStore(t *testing.T) (*Store, *rewardPruneObservation) {
	t.Helper()
	observation := &rewardPruneObservation{}
	store, _ := newRecordingSQLiteStoreWithConn(t, func(conn *recordingConn) driver.Conn {
		return &rewardPruneConn{recordingConn: conn, observation: observation}
	})
	// The prune owns one writer and its SELECT and DELETE run on that connection.
	store.writeDB.SetMaxOpenConns(1)
	return store, observation
}

// TestRewardStatePruneBatchesAreSizedByHoldTime pins the adaptive sizing:
// the batch grows while a transaction holds the write connection for less
// than the target, shrinks in proportion when it holds it for longer, moves
// by at most a factor of two per step within the bounds, and the size a
// prune settles on is where the next prune of the same table starts.
func TestRewardStatePruneBatchesAreSizedByHoldTime(t *testing.T) {
	t.Parallel()
	// The SELECT holds the write transaction for the specified time.
	// synctest advances the same monotonic clock the prune uses.
	holds := []time.Duration{
		100 * time.Millisecond,  // 5,000 rows, fast: grow to 10,000
		100 * time.Millisecond,  // 10,000 rows, fast: grow to 20,000
		3 * time.Second,         // 20,000 rows, slow: shrink to half, 10,000
		750 * time.Millisecond,  // 10,000 rows, on target: keep size
		1500 * time.Millisecond, // 10,000 rows, twice the target: shrink to 5,000
		10 * time.Second,        // 5,000 rows, far too slow: halve to 2,500
		0,                       // 2,500 rows, instant: grow to 5,000
		0,                       // 5,000 rows, instant: grow to 10,000
		0,                       // 10,000 requested, 7,500 left: keep size
		0,                       // next prune: no rows left, keep size
	}
	store, observed := newRewardPruneStore(t)
	observed.beforeSelect = func() error {
		at := len(observed.batches)
		if at >= len(holds) {
			return errors.New("unexpected reward prune batch")
		}
		time.Sleep(holds[at])
		return nil
	}
	// These inserts populate the batch window without a Go allocation per
	// row or measuring the time spent loading the fixture.
	_, err := store.writeDB.ExecContext(t.Context(), rewardPruneKeySeries+`
INSERT INTO reward_stake_input(
    epoch, credential_tag, staking_key, pool_key_hash,
    stake, registered, captured_slot, boundary_slot
)
SELECT 1, 0, CAST(printf('%028x', n) AS BLOB), ?, CAST(n AS TEXT), TRUE, 100, 100 FROM keys
`, 75_000, bytesRepeat(0xe1, 28))
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		require.NoError(
			t,
			store.DeleteRewardStakeInputBeforeEpoch(context.Background(), 2, nil),
		)
		var requested []int64
		for i, batch := range observed.batches {
			require.Equal(t, "reward_stake_input", batch.table)
			require.Equal(t, holds[i], batch.hold)
			requested = append(requested, batch.requested)
		}
		require.Equal(t, []int64{5_000, 10_000, 20_000, 10_000, 10_000, 5_000, 2_500, 5_000, 10_000},
			requested, "eight full batches remove 67,500 rows and the short batch removes the rest")
		require.EqualValues(t, 7_500, observed.batches[8].deleted)
		require.Equal(t, 10_000, store.rewardStatePruneBatchRows("reward_stake_input"),
			"the next prune starts from the size the last full batch settled on, "+
				"not one scaled from the short final batch")
		require.Equal(
			t,
			rewardStatePruneInitialRows,
			store.rewardStatePruneBatchRows("reward_account_output"),
			"each table learns its own size",
		)

		require.NoError(t, store.DeleteRewardStakeInputBeforeEpoch(
			context.Background(), 2, nil,
		))
		require.Len(t, observed.batches, len(holds))
		empty := observed.batches[len(observed.batches)-1]
		require.EqualValues(t, 10_000, empty.requested)
		require.Zero(t, empty.deleted)
		require.Zero(t, empty.hold)
		require.Equal(t, 10_000, store.rewardStatePruneBatchRows("reward_stake_input"),
			"an empty batch does not resize either")

		var remaining int
		require.NoError(t, store.readDB.QueryRow(
			`SELECT count(*) FROM reward_stake_input`).Scan(&remaining))
		require.Zero(t, remaining)
	})
}

// TestNextRewardStatePruneBatchRowsBounds pins the sizing bounds as
// literal row counts: growth caps at twenty times the initial size and
// shrinking floors at a fifth of it, but never below one row.
func TestNextRewardStatePruneBatchRowsBounds(t *testing.T) {
	t.Parallel()
	require.Equal(t, 100_000, nextRewardStatePruneBatchRows(5_000, 80_000, 0),
		"growth stops at twenty times the initial size")
	require.Equal(t, 100_000, nextRewardStatePruneBatchRows(5_000, 100_000, 0))
	require.Equal(t, 1_000, nextRewardStatePruneBatchRows(5_000, 1_200, time.Hour),
		"shrinking stops at a fifth of the initial size")
	require.Equal(t, 1, nextRewardStatePruneBatchRows(4, 1, time.Hour),
		"a fifth of a tiny initial size rounds up to one row")
}

// TestDeleteRewardStateBeforeEpochStopsWhenContextCancelled pins that the
// batched prune honours its caller's context between batches: a cancelled
// prune returns the cancellation and leaves the rest for the next boundary.
func TestDeleteRewardStateBeforeEpochStopsWhenContextCancelled(t *testing.T) {
	t.Parallel()
	store, observed := newRewardPruneStore(t)
	seedRewardPruneFixture(t, store)
	initial := rewardRowsSnapshot(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed.afterCommit = func() error {
		cancel()
		return nil
	}
	err := store.DeleteRewardStateBeforeEpoch(ctx, 4, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, observed.selects, "no batch selects rows after cancellation")
	require.Len(t, observed.batches, 1, "no batch commits after cancellation")
	require.EqualValues(t, rewardStatePruneInitialRows, observed.batches[0].deleted)
	require.Equal(t, len(initial)-rewardStatePruneInitialRows, len(rewardRowsSnapshot(t, store)),
		"only the batch committed before cancellation was removed")
}
