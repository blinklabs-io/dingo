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
	"database/sql"
	"database/sql/driver"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
	"modernc.org/sqlite"
)

// statementRecorder collects every SQL text the connections it wraps prepare,
// query or execute, with the values bound to each query or execution (none
// for a prepare). It separately collects every execution with its bound
// values, including those of prepared statements, which never reach the
// connection's own query and exec methods.
type statementRecorder struct {
	mu         sync.Mutex
	statements []string
	args       [][]any
	executed   []recordedExecution
}

// recordedExecution is one query or exec, direct or through a prepared
// statement, with the values bound to it.
type recordedExecution struct {
	query string
	args  []any
}

func namedValues(args []driver.NamedValue) []any {
	var values []any
	for _, arg := range args {
		values = append(values, arg.Value)
	}
	return values
}

func (r *statementRecorder) record(query string, args []driver.NamedValue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, query)
	r.args = append(r.args, namedValues(args))
}

func (r *statementRecorder) recordExecution(
	query string,
	args []driver.NamedValue,
) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.executed = append(r.executed, recordedExecution{
		query: query,
		args:  namedValues(args),
	})
}

// executions returns every execution recorded so far, in order.
func (r *statementRecorder) executions() []recordedExecution {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedExecution(nil), r.executed...)
}

func (r *statementRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.statements...)
}

// boundArgs returns the values recorded with each statement snapshot lists,
// in the same order.
func (r *statementRecorder) boundArgs() [][]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]any(nil), r.args...)
}

type recordingConnector struct {
	dsn      string
	recorder *statementRecorder
	wrap     func(*recordingConn) driver.Conn
}

func (c recordingConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := (&sqlite.Driver{}).Open(c.dsn)
	if err != nil {
		return nil, err
	}
	recorded := &recordingConn{Conn: conn, recorder: c.recorder}
	if c.wrap != nil {
		return c.wrap(recorded), nil
	}
	return recorded, nil
}

func (c recordingConnector) Driver() driver.Driver { return &sqlite.Driver{} }

// recordingConn forwards to the modernc connection, which implements the
// context-aware driver interfaces the wrapper delegates to.
type recordingConn struct {
	driver.Conn
	recorder *statementRecorder
}

func (c *recordingConn) PrepareContext(
	ctx context.Context,
	query string,
) (driver.Stmt, error) {
	c.recorder.record(query, nil)
	stmt, err := c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &recordingStmt{Stmt: stmt, query: query, recorder: c.recorder}, nil
}

// recordingStmt records each execution of a prepared statement with its bound
// values, then forwards to the modernc statement.
type recordingStmt struct {
	driver.Stmt
	query    string
	recorder *statementRecorder
}

func (s *recordingStmt) ExecContext(
	ctx context.Context,
	args []driver.NamedValue,
) (driver.Result, error) {
	s.recorder.recordExecution(s.query, args)
	return s.Stmt.(driver.StmtExecContext).ExecContext(ctx, args)
}

func (s *recordingStmt) QueryContext(
	ctx context.Context,
	args []driver.NamedValue,
) (driver.Rows, error) {
	s.recorder.recordExecution(s.query, args)
	return s.Stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
}

func (c *recordingConn) QueryContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	c.recorder.record(query, args)
	c.recorder.recordExecution(query, args)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *recordingConn) ExecContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Result, error) {
	c.recorder.record(query, args)
	c.recorder.recordExecution(query, args)
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *recordingConn) BeginTx(
	ctx context.Context,
	opts driver.TxOptions,
) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func newRecordingSQLiteStore(t *testing.T) (*Store, *statementRecorder) {
	t.Helper()
	return newRecordingSQLiteStoreWithConn(t, nil)
}

func newRecordingSQLiteStoreWithConn(
	t *testing.T,
	wrap func(*recordingConn) driver.Conn,
) (*Store, *statementRecorder) {
	t.Helper()
	recorder := &statementRecorder{}
	dsn := fmt.Sprintf(
		"file:sqlstore_%d?mode=memory&cache=shared",
		testStoreSequence.Add(1),
	)
	seedMigratedSQLiteDSN(t, dsn)
	db := sql.OpenDB(recordingConnector{
		dsn:      dsn,
		recorder: recorder,
		wrap:     wrap,
	})
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store, recorder
}

// TestClaimUnfoldedRewardCreditsDoesNotScanEveryUnfoldedRow drives the claim
// and checks the plan of every statement it issued. A plan that reaches
// reward_account_output through only the (spendable, guarded) prefix of the
// pending-round index visits every spendable, unguarded row, folded or not.
func TestClaimUnfoldedRewardCreditsDoesNotScanEveryUnfoldedRow(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
			{SnapshotEpoch: 2, BoundarySlot: 200},
		}, nil,
	))
	outputs := make([]*models.RewardAccountOutput, 0, 7)
	for i := range 5 {
		// An active account delegating to a DRep is what makes the claim move
		// the credential's credits between DRep totals.
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: bytesRepeat(byte(0x10+i), 28),
			DrepType:   models.DrepTypeAlwaysAbstain,
			Active:     true,
		}))
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch:         1,
			StakingKey:    bytesRepeat(byte(0x10+i), 28),
			PoolKeyHash:   bytesRepeat(0x31, 28),
			RewardType:    "member",
			Amount:        types.Uint64(uint64(i + 1)),
			Spendable:     true,
			BoundarySlot:  100,
			CredentialTag: 0,
		})
	}
	for i := range 2 {
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch:        2,
			StakingKey:   bytesRepeat(byte(0x40+i), 28),
			PoolKeyHash:  bytesRepeat(0x31, 28),
			RewardType:   "member",
			Amount:       types.Uint64(9),
			Spendable:    true,
			BoundarySlot: 200,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	var firstID int64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT MIN(id) FROM reward_account_output WHERE epoch = 1`,
	).Scan(&firstID))
	_, err := store.writeDB.Exec(
		`UPDATE reward_account_output SET folded = TRUE WHERE id = ?`, firstID,
	)
	require.NoError(t, err)

	mark := len(recorder.snapshot())
	first, err := store.ClaimUnfoldedRewardCredits(1, 3, nil)
	require.NoError(t, err)
	second, err := store.ClaimUnfoldedRewardCredits(1, 3, nil)
	require.NoError(t, err)
	third, err := store.ClaimUnfoldedRewardCredits(1, 3, nil)
	require.NoError(t, err)
	claimSQL := recorder.snapshot()[mark:]
	require.Len(t, first, 3)
	require.Len(t, second, 1, "four unfolded rows remain after the folded one")
	require.Empty(t, third)
	for i, output := range append(first, second...) {
		require.Equal(t, uint64(1), output.Epoch)
		require.Equal(t, firstID+int64(i)+1, int64(output.ID), "row order")
	}
	var otherEpochFolded int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM reward_account_output
WHERE epoch = 2 AND folded`,
	).Scan(&otherEpochFolded))
	require.Zero(t, otherEpochFolded)

	prefixOnly := regexp.MustCompile(
		`pending_round \(spendable=\? AND guarded=\?\)`,
	)
	// A plan that loses the index entirely scans the table instead, which
	// the prefix pattern above does not match.
	tableScan := regexp.MustCompile(`(?m)^SCAN (rao|o)\b`)
	// The id step must be answered from the index alone, seeking all four
	// columns, and in id order without a sort; the row step must then read
	// each claimed row by primary key.
	idSeek := regexp.MustCompile(
		`SEARCH o USING COVERING INDEX idx_reward_account_output_pending_round ` +
			`\(spendable=\? AND guarded=\? AND folded=\? AND epoch=\?\)`,
	)
	rowSeek := regexp.MustCompile(`SEARCH rao USING INTEGER PRIMARY KEY`)
	idFrom := regexp.MustCompile(`\bFROM reward_account_output o\b`)
	rowFrom := regexp.MustCompile(`\bFROM reward_account_output rao\b`)
	// The maintenance read is scoped to the folded credentials and to the
	// unfolded, spendable, unguarded credits, so an unrelated grouped read
	// cannot stand in for it.
	// SQLite drives it from the unfolded epochs, so it searches the
	// partial credential index on (credential, epoch).
	maintenanceRead := regexp.MustCompile(
		`(?s)FROM (unfolded_round CROSS JOIN reward_account_output\s+` +
			`INDEXED BY idx_reward_account_output_credential_unfolded|` +
			`reward_account_output)\s+WHERE \(credential_tag = \? AND ` +
			`staking_key IN \(\?(,\?)*\)\) AND spendable AND NOT guarded ` +
			`AND NOT folded(\s+AND epoch( IN \(\?(,\?)*\)| = round_epoch))?\s+` +
			`GROUP BY credential_tag, staking_key, epoch`,
	)
	pendingSeek := regexp.MustCompile(
		`idx_reward_account_output_credential_unfolded ` +
			`\(credential_tag=\? AND staking_key=\? AND epoch=\?\)`,
	)
	// The pending-credit read first finds the epochs holding an unfolded
	// credit, one seek of the pending-round index per epoch.
	epochProbe := regexp.MustCompile(
		`^SELECT MIN\(epoch\) FROM reward_account_output`,
	)
	epochSeek := regexp.MustCompile(
		`idx_reward_account_output_pending_round .*epoch>\?`,
	)
	var idStatements, rowStatements, maintenanceStatements int
	for _, statement := range claimSQL {
		if !strings.Contains(statement, "reward_account_output") ||
			strings.HasPrefix(strings.TrimSpace(statement), "UPDATE") {
			continue
		}
		args := make([]any, strings.Count(statement, "?"))
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.NotRegexp(t, prefixOnly, plan, "statement: %s", statement)
		require.NotRegexp(t, tableScan, plan, "statement: %s", statement)
		// A claim also keeps drep_pending_credit equal: it reads the pending
		// credits of each DRep-delegating credential it folds by their
		// credential index. The checks above already require neither to scan
		// the table.
		if epochProbe.MatchString(strings.TrimSpace(statement)) {
			require.Regexp(t, epochSeek, plan, "statement: %s", statement)
			continue
		}
		if strings.Contains(statement, "GROUP BY") {
			require.Regexp(t, maintenanceRead, statement)
			require.Regexp(t, pendingSeek, plan, "statement: %s", statement)
			maintenanceStatements++
			continue
		}
		switch {
		case idFrom.MatchString(statement):
			idStatements++
			require.Regexp(t, idSeek, plan, "statement: %s", statement)
			require.NotContains(
				t,
				plan,
				"TEMP B-TREE",
				"statement: %s",
				statement,
			)
		case rowFrom.MatchString(statement):
			rowStatements++
			require.Regexp(t, rowSeek, plan, "statement: %s", statement)
		default:
			require.Failf(t, "unexpected claim statement", "%s", statement)
		}
	}
	require.Equal(t, 3, idStatements, "one id selection per claim")
	require.Equal(t, 2, rowStatements, "one row read per non-empty claim")
	require.Positive(t, maintenanceStatements,
		"a claim must read the credits it moves between DRep totals")
}

// Statistics taken when reward_account_output was small put a few rows behind
// each epoch. With them SQLite searched the epoch index for every credited
// round to keep the listed ids, which visits every credit of every round; a
// claim by id must read its rows by primary key whatever the statistics say.
func TestClaimByIDReadsByPrimaryKeyUnderStaleStatistics(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	conn, err := store.writeDB.Conn(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	for _, statement := range []string{
		"ANALYZE",
		"DELETE FROM sqlite_stat1 WHERE tbl = 'reward_account_output'",
		`INSERT INTO sqlite_stat1 (tbl, idx, stat) VALUES
 ('reward_account_output', 'idx_reward_account_output_epoch_pool_cred_type', '3426181 3 1 1 1 1'),
 ('reward_account_output', 'idx_reward_account_output_credential_epoch', '3426181 12 12 3 1 1'),
 ('reward_account_output', 'idx_reward_account_output_pending_round', '3426181 12 12 12 3'),
 ('reward_account_output', 'idx_reward_account_output_captured_slot', '3426181 3')`,
		"ANALYZE sqlite_schema",
	} {
		_, err := conn.ExecContext(t.Context(), statement)
		require.NoError(t, err, statement)
	}
	ids := make([]any, 4_000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	query := store.claimUnfoldedRewardCreditsSQL(
		store.claimByIDFrom(), "rao.id IN ("+bindPlaceholders(len(ids))+")", 0,
	)
	rows, err := conn.QueryContext(
		t.Context(),
		"EXPLAIN QUERY PLAN "+query,
		ids...)
	require.NoError(t, err)
	var plan []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notUsed, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	joined := strings.Join(plan, "; ")
	require.Contains(t, joined, "SEARCH rao USING INTEGER PRIMARY KEY", joined)
	require.NotContains(t, joined, "epoch_pool_cred_type", joined)
}

func TestCredentialClaimSeeksOnlyUnfoldedCreditedEpochs(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	key, pool := bytesRepeat(0x51, 28), bytesRepeat(0x61, 28)
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: key, Active: true, Reward: types.Uint64(18),
		DrepType: models.DrepTypeAlwaysAbstain,
	}))
	row := func(epoch uint64, credential []byte, kind string, spendable, guarded bool) *models.RewardAccountOutput {
		return &models.RewardAccountOutput{
			Epoch: epoch, StakingKey: credential, PoolKeyHash: pool,
			RewardType: kind, Amount: 1, Spendable: spendable,
			Guarded: guarded, BoundarySlot: epoch * 100,
		}
	}
	var rounds []models.RewardCreditRound
	var outputs []*models.RewardAccountOutput
	for epoch := uint64(1); epoch <= 20; epoch++ {
		rounds = append(rounds, models.RewardCreditRound{
			SnapshotEpoch: epoch, BoundarySlot: epoch * 100,
		})
		outputs = append(outputs, row(epoch, key, "member", true, false))
	}
	outputs = append(outputs,
		row(19, key, "leader", false, false),
		row(20, key, "leader", true, true),
		row(21, key, "member", true, false),
		row(19, bytesRepeat(0x52, 28), "member", true, false),
	)
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	_, err := store.writeDB.Exec(
		`UPDATE reward_account_output SET folded = TRUE WHERE epoch < 19`,
	)
	require.NoError(t, err)
	require.NoError(t, store.SetPendingRewardCreditRounds(rounds, nil))
	mark := len(recorder.executions())
	claimed, err := store.ClaimPendingRewardCreditsForCredential(0, key, nil)
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	require.Equal(t, uint64(19), claimed[0].Epoch)
	require.Equal(t, uint64(20), claimed[1].Epoch)
	var claims int
	for _, execution := range recorder.executions()[mark:] {
		if !strings.Contains(
			execution.query,
			"FROM reward_account_output rao",
		) ||
			!strings.Contains(execution.query, "ORDER BY rao.id") {
			continue
		}
		claims++
		plan := queryPlan(t, store.writeDB, execution.query, execution.args...)
		require.Contains(
			t,
			plan,
			"idx_reward_account_output_credential_unfolded",
			plan,
		)
		// A full credited-round IN iterator probes folded history too. The
		// claim must instead seek credited rows by the unfolded epochs.
		require.Contains(
			t,
			plan,
			"SEARCH reward_credit_round USING INTEGER PRIMARY KEY",
			plan,
		)
	}
	require.Equal(t, 1, claims, "the real credential claim must be observed")
	again, err := store.ClaimPendingRewardCreditsForCredential(0, key, nil)
	require.NoError(t, err)
	require.Empty(
		t,
		again,
		"guarded, unspendable and uncredited rows stay excluded",
	)
}

func TestCredentialClaimUnfoldedEpochBound(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, maxUnfoldedCreditEpochs, maxUnfoldedCreditEpochs + 1} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			key := bytesRepeat(0x53, 28)
			require.NoError(
				t,
				store.CreateAccount(
					nil,
					&models.Account{StakingKey: key, Active: true},
				),
			)
			var rounds []models.RewardCreditRound
			var outputs []*models.RewardAccountOutput
			for index := range count {
				epoch := uint64(index + 1)
				rounds = append(
					rounds,
					models.RewardCreditRound{
						SnapshotEpoch: epoch,
						BoundarySlot:  epoch * 100,
					},
				)
				outputs = append(outputs, &models.RewardAccountOutput{
					Epoch: epoch, StakingKey: key, PoolKeyHash: bytesRepeat(0x62, 28),
					RewardType: "member", Amount: 1, Spendable: true, BoundarySlot: epoch * 100,
				})
			}
			require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
			require.NoError(t, store.SetPendingRewardCreditRounds(rounds, nil))
			claimed, err := store.ClaimPendingRewardCreditsForCredential(
				0,
				key,
				nil,
			)
			require.NoError(t, err)
			require.Len(t, claimed, count)
			again, err := store.ClaimPendingRewardCreditsForCredential(
				0,
				key,
				nil,
			)
			require.NoError(t, err)
			require.Empty(t, again)
		})
	}
}

func TestCredentialClaimSeesUncommittedRoundAndFold(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	key := bytesRepeat(0x54, 28)
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	require.NoError(
		t,
		store.CreateAccount(
			txn,
			&models.Account{StakingKey: key, Active: true},
		),
	)
	require.NoError(
		t,
		store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			{
				Epoch:        1,
				StakingKey:   key,
				PoolKeyHash:  bytesRepeat(0x63, 28),
				RewardType:   "member",
				Amount:       11,
				Spendable:    true,
				BoundarySlot: 100,
			},
		}, txn),
	)
	require.NoError(
		t,
		store.SetPendingRewardCreditRounds([]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
		}, txn),
	)
	claimed, err := store.ClaimPendingRewardCreditsForCredential(0, key, txn)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	again, err := store.ClaimPendingRewardCreditsForCredential(0, key, txn)
	require.NoError(t, err)
	require.Empty(t, again)
	require.NoError(t, txn.Rollback())
	rounds, err := store.GetPendingRewardCreditRounds(nil)
	require.NoError(t, err)
	require.Empty(t, rounds)
}

func TestCredentialClaimRollbackPreservesCommittedCredits(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	key := bytesRepeat(0x54, 28)
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	require.NoError(
		t,
		store.CreateAccount(
			txn,
			&models.Account{StakingKey: key, Active: true},
		),
	)
	require.NoError(
		t,
		store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			{
				Epoch:        1,
				StakingKey:   key,
				PoolKeyHash:  bytesRepeat(0x63, 28),
				RewardType:   "member",
				Amount:       11,
				Spendable:    true,
				BoundarySlot: 100,
			},
		}, txn),
	)
	require.NoError(
		t,
		store.SetPendingRewardCreditRounds([]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
		}, txn),
	)
	require.NoError(t, txn.Commit())
	txn = store.Transaction(t.Context())
	claimed, err := store.ClaimPendingRewardCreditsForCredential(0, key, txn)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	again, err := store.ClaimPendingRewardCreditsForCredential(0, key, txn)
	require.NoError(t, err)
	require.Empty(t, again)
	require.NoError(t, txn.Rollback())
	rounds, err := store.GetPendingRewardCreditRounds(nil)
	require.NoError(t, err)
	require.Len(t, rounds, 1)
	restored, err := store.ClaimPendingRewardCreditsForCredential(0, key, nil)
	require.NoError(t, err)
	require.Len(t, restored, 1)
	require.Equal(t, claimed[0].ID, restored[0].ID)
	require.Equal(t, claimed[0].Amount, restored[0].Amount)
}

func TestCredentialClaimRejectsMissingOutputTable(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	_, err := store.writeDB.Exec(`DROP TABLE reward_account_output`)
	require.NoError(t, err)
	_, err = store.ClaimPendingRewardCreditsForCredential(
		0,
		bytesRepeat(0x55, 28),
		nil,
	)
	require.ErrorContains(t, err, "reward_account_output")
}
