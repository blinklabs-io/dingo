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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// statementLogQueryer records every statement it runs.
type statementLogQueryer struct {
	queryer
	statements *[]string
}

func (q statementLogQueryer) ExecContext(
	ctx context.Context, query string, args ...any,
) (sql.Result, error) {
	*q.statements = append(*q.statements, query)
	return q.queryer.ExecContext(ctx, query, args...)
}

func (q statementLogQueryer) QueryContext(
	ctx context.Context, query string, args ...any,
) (*sql.Rows, error) {
	*q.statements = append(*q.statements, query)
	return q.queryer.QueryContext(ctx, query, args...)
}

func (q statementLogQueryer) QueryRowContext(
	ctx context.Context, query string, args ...any,
) *sql.Row {
	*q.statements = append(*q.statements, query)
	return q.queryer.QueryRowContext(ctx, query, args...)
}

func roundCredits(keys [][]byte, source string, slot, amount uint64) []models.AccountRewardCredit {
	credits := make([]models.AccountRewardCredit, 0, len(keys))
	for _, key := range keys {
		credits = append(credits, models.AccountRewardCredit{
			StakingKey: key, SourceHash: []byte(source), Amount: amount, Slot: slot,
		})
	}
	return credits
}

func journalRows(t *testing.T, store *Store) int {
	t.Helper()
	var n int
	require.NoError(t, fx(store).QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM account_reward_delta`).Scan(&n))
	return n
}

func rewardOf(t *testing.T, store *Store, key []byte) uint64 {
	t.Helper()
	account, err := store.GetAccountByCredential(0, key, false, nil)
	require.NoError(t, err)
	return uint64(account.Reward)
}

// When every credited account is present, the journal insert itself reports
// which credits are new, so the batch reads the journal no other way.
func TestRewardCreditBatchDoesNotProbeJournal(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 4, "1000", true)
	creditAccounts(t, store, keys[:2], 7)

	var statements []string
	db := statementLogQueryer{queryer: fx(store), statements: &statements}
	require.NoError(t, store.addAccountRewardCreditBatch(
		context.Background(), db, roundCredits(keys, "round-source", 2, 7), nil,
	))
	for _, statement := range statements {
		require.False(t,
			strings.Contains(statement, "FROM account_reward_delta"),
			"journal probed: %s", statement,
		)
	}
	// The two credits already journaled are skipped, the other two applied.
	for i, key := range keys {
		require.Equal(t, uint64(7), rewardOf(t, store, key), "account %d", i)
	}
	require.Equal(t, 4, journalRows(t, store))
}

// A credit to a missing account fails the batch before any of its journal
// rows is written, as callers route that amount elsewhere.
func TestRewardCreditBatchMissingAccountWritesNothing(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 2, "1000", true)
	missing := make([]byte, 28)
	missing[0] = 0xEE
	credits := roundCredits(append(keys, missing), "round-source", 2, 5)

	err := store.addAccountRewardCreditBatch(
		context.Background(), fx(store), credits, nil,
	)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
	require.Equal(t, 0, journalRows(t, store))
}

// A credit already applied to an account deactivated since is skipped, and
// the rest of the batch is credited.
func TestRewardCreditBatchSkipsAppliedCreditOfInactiveAccount(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 2, "1000", true)
	creditAccounts(t, store, keys[:1], 9)
	_, err := fx(store).ExecContext(context.Background(),
		`UPDATE account SET active = FALSE WHERE staking_key = ?`, keys[0])
	require.NoError(t, err)

	require.NoError(t, store.addAccountRewardCreditBatch(
		context.Background(), fx(store), roundCredits(keys, "round-source", 2, 9), nil,
	))
	require.Equal(t, uint64(9), rewardOf(t, store, keys[1]))
	require.Equal(t, 2, journalRows(t, store))
}

// Removing claimed credits from their pools reads the credentials' pools
// together, not one query per credential.
func TestClaimedPendingRewardReadsPoolsTogether(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 4, "1000", true)
	claimed := make([]*models.RewardAccountOutput, 0, len(keys))
	for _, key := range keys {
		claimed = append(claimed, &models.RewardAccountOutput{
			StakingKey: key, Amount: 3,
		})
	}

	var statements []string
	db := statementLogQueryer{queryer: fx(store), statements: &statements}
	require.NoError(t, store.removeClaimedPendingReward(
		context.Background(), db, claimed,
	))
	reads := 0
	for _, statement := range statements {
		if strings.Contains(statement, "FROM reward_live_stake") {
			reads++
		}
	}
	require.Equal(t, 1, reads)
}
