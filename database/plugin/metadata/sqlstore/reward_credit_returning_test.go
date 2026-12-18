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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

type rewardCreditNoReturningDialect struct{ Dialect }

func (rewardCreditNoReturningDialect) SupportsReturning() bool { return false }

func TestRewardCreditJournalUsesSingleConflictProbe(t *testing.T) {
	t.Parallel()
	for _, returning := range []bool{true, false} {
		name := "returning"
		if !returning {
			name = "portable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			if !returning {
				store.dialect = rewardCreditNoReturningDialect{store.dialect}
			}
			key := bytesRepeat(0x73, 28)
			for tag := range uint8(2) {
				require.NoError(
					t,
					store.CreateAccount(
						nil,
						&models.Account{
							StakingKey:    key,
							CredentialTag: tag,
							Active:        true,
						},
					),
				)
			}
			old := models.AccountRewardCredit{
				StakingKey:    key,
				CredentialTag: 0,
				SourceHash:    []byte("a"),
				Amount:        7,
				Slot:          10,
			}
			require.NoError(
				t,
				store.AddAccountRewardsByCredential(
					[]models.AccountRewardCredit{old},
					nil,
				),
			)
			credits := []models.AccountRewardCredit{
				{
					StakingKey:    key,
					CredentialTag: 1,
					SourceHash:    []byte("a"),
					Amount:        11,
					Slot:          10,
				},
				old,
				{
					StakingKey:    key,
					CredentialTag: 0,
					SourceHash:    []byte("a"),
					Amount:        13,
					Slot:          11,
				},
				{
					StakingKey:    key,
					CredentialTag: 0,
					SourceHash:    []byte("b"),
					Amount:        17,
					Slot:          10,
				},
				{StakingKey: key, CredentialTag: 0, Amount: 19, Slot: 12},
				old,
				{StakingKey: key, CredentialTag: 0, Amount: 0, Slot: 13},
			}
			var seen []recordedStatement
			require.NoError(
				t,
				store.withWriteTransaction(
					nil,
					func(db queryer, ctx context.Context) error {
						recorder := planRecorder{queryer: db, seen: &seen}
						return store.withDRepPowerBatch(
							ctx,
							recorder,
							func(ctx context.Context) error {
								return store.addAccountRewardCreditBatch(
									ctx,
									recorder,
									credits,
									nil,
									nil,
								)
							},
						)
					},
				),
			)
			reads := 0
			for _, stmt := range seen {
				query := strings.ToLower(strings.TrimSpace(stmt.query))
				if strings.HasPrefix(query, "select") &&
					strings.Contains(query, "from account_reward_delta") {
					reads++
				}
			}
			if returning {
				require.Zero(
					t,
					reads,
					"new credits must not probe the replay journal twice",
				)
			} else {
				require.Equal(t, 1, reads)
			}
			for tag, want := range map[uint8]uint64{0: 56, 1: 11} {
				account, err := store.GetAccountByCredential(
					tag,
					key,
					true,
					nil,
				)
				require.NoError(t, err)
				require.Equal(t, want, uint64(account.Reward))
			}
			require.NoError(
				t,
				store.AddAccountRewardsByCredential(credits, nil),
			)
			account, err := store.GetAccountByCredential(0, key, true, nil)
			require.NoError(t, err)
			require.Equal(t, uint64(56), uint64(account.Reward))
		})
	}
}

func TestRewardCreditJournalRollsBackFailedAccountUpdate(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"missing", "overflow", "inactive"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			key := bytesRepeat(0x74, 28)
			if failure != "missing" {
				require.NoError(
					t,
					store.CreateAccount(
						nil,
						&models.Account{
							StakingKey: key,
							Active:     failure != "inactive",
							Reward:     types.Uint64(^uint64(0)),
						},
					),
				)
			}
			credit := models.AccountRewardCredit{
				StakingKey: key,
				SourceHash: []byte("failed"),
				Amount:     1,
				Slot:       10,
			}
			txn := store.Transaction(t.Context())
			require.Error(
				t,
				store.AddAccountRewardsByCredential(
					[]models.AccountRewardCredit{credit},
					txn,
				),
			)
			require.NoError(t, txn.Commit())
			var count int
			require.NoError(
				t,
				store.readDB.QueryRow("SELECT COUNT(*) FROM account_reward_delta WHERE tx_hash = ?", credit.SourceHash).
					Scan(&count),
			)
			require.Zero(
				t,
				count,
				"a failed credit must not leave a journal entry even when its caller commits",
			)
		})
	}
}

type rewardCreditSmallBatchDialect struct{ Dialect }

func (rewardCreditSmallBatchDialect) ParameterLimit() int {
	return 2 * rewardCreditJournalInsertArgsPerRow
}

func TestRewardCreditCallRollsBackEarlierChunks(t *testing.T) {
	t.Parallel()
	for _, returning := range []bool{true, false} {
		name := "returning"
		if !returning {
			name = "portable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			store.dialect = rewardCreditSmallBatchDialect{store.dialect}
			if !returning {
				store.dialect = rewardCreditNoReturningDialect{store.dialect}
			}
			good := bytesRepeat(0x75, 28)
			require.NoError(
				t,
				store.CreateAccount(
					nil,
					&models.Account{StakingKey: good, Active: true},
				),
			)
			// Two credits per chunk: the first chunk succeeds, the second
			// names an account that does not exist.
			credits := []models.AccountRewardCredit{
				{StakingKey: good, SourceHash: []byte("a"), Amount: 5, Slot: 10},
				{StakingKey: good, SourceHash: []byte("b"), Amount: 6, Slot: 10},
				{
					StakingKey: bytesRepeat(0x76, 28),
					SourceHash: []byte("c"),
					Amount:     7,
					Slot:       10,
				},
			}
			txn := store.Transaction(t.Context())
			require.Error(
				t,
				store.AddAccountRewardsByCredential(credits, txn),
			)
			require.NoError(t, txn.Commit())
			var count int
			require.NoError(
				t,
				store.readDB.QueryRow("SELECT COUNT(*) FROM account_reward_delta").
					Scan(&count),
			)
			require.Zero(
				t,
				count,
				"an earlier chunk's journal rows must not survive a later chunk's failure",
			)
			account, err := store.GetAccountByCredential(0, good, true, nil)
			require.NoError(t, err)
			require.Zero(
				t,
				uint64(account.Reward),
				"an earlier chunk's balance must not survive a later chunk's failure",
			)
		})
	}
}

func BenchmarkRewardCreditJournalHistory(b *testing.B) {
	for _, returning := range []bool{false, true} {
		name := "portable"
		if returning {
			name = "returning"
		}
		b.Run(name, func(b *testing.B) {
			store := newMigratedSQLiteStore(b)
			if !returning {
				store.dialect = rewardCreditNoReturningDialect{store.dialect}
			}
			const accounts = 199
			credits := make([]models.AccountRewardCredit, accounts)
			for i := range accounts {
				key := make([]byte, 28)
				key[26], key[27] = byte(i>>8), byte(i)
				require.NoError(
					b,
					store.CreateAccount(
						nil,
						&models.Account{StakingKey: key, Active: true},
					),
				)
				credits[i] = models.AccountRewardCredit{
					StakingKey: key,
					SourceHash: []byte("new-round"),
					Amount:     1,
					Slot:       100001,
				}
			}
			_, err := store.writeDB.Exec(`WITH RECURSIVE n(i) AS (
SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 503
) INSERT INTO account_reward_delta
(staking_key, credential_tag, tx_hash, amount, previous_reward, added_slot, withdrawal)
SELECT a.staking_key, a.credential_tag, randomblob(32), '1', NULL, n.i, FALSE
FROM n CROSS JOIN account a LIMIT 100000`)
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				txn := store.Transaction(b.Context())
				require.NoError(
					b,
					store.AddAccountRewardsByCredential(credits, txn),
				)
				require.NoError(b, txn.Rollback())
			}
		})
	}
}

// queuedSpendFixture stores one UTxO and returns an accumulator, bound to
// txn, whose replay queue holds an unwritten spend of it.
func queuedSpendFixture(
	t *testing.T,
	store *Store,
	txn types.Txn,
) *transactionBatchAccumulator {
	t.Helper()
	require.NoError(t, store.ImportUtxos([]models.Utxo{{
		TxId:       bytesRepeat(0x91, 32),
		OutputIdx:  0,
		AddedSlot:  5,
		Amount:     types.Uint64(3_000_000),
		StakingKey: bytesRepeat(0x92, 28),
	}}, nil))
	acc, ok := store.NewBatchAccumulator().(*transactionBatchAccumulator)
	require.True(t, ok)
	t.Cleanup(acc.Reset)
	acc.replay = newReplayQueue()
	staged, err := acc.replay.stageSpends(
		[]models.UtxoId{{Hash: bytesRepeat(0x91, 32), Idx: 0}}, 6, 1, false,
	)
	require.NoError(t, err)
	acc.replay.commit(nil, nil, staged)
	require.True(t, acc.replay.dirty())
	sqlTransaction, ok := txn.(*sqlTxn)
	require.True(t, ok)
	require.NoError(t, sqlTransaction.bindBatch(acc))
	sqlTransaction.setOverlayAccumulator(acc)
	return acc
}

// rawQueryer reads past the read barrier, which would write the queued rows
// the test is counting.
func rawQueryer(t *testing.T, db queryer) queryer {
	t.Helper()
	barrier, ok := db.(barrierQueryer)
	require.True(t, ok)
	return barrier.queryer
}

func TestDRepPowerBatchRollbackRestoresReplayQueue(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := queuedSpendFixture(t, store, txn)
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)

	// The read drains the queued spend into SQL; the call then fails, so the
	// savepoint must put both the row and the queue back.
	failure := errors.New("injected failure")
	err = store.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
		if err := overlayReadBarrierAll(ctx, db); err != nil {
			return err
		}
		require.False(t, acc.replay.dirty(), "the barrier drains the queue")
		return failure
	})
	require.ErrorIs(t, err, failure)

	var spends int
	require.NoError(t, rawQueryer(t, db).QueryRowContext(
		ctx, "SELECT COUNT(*) FROM utxo_spend",
	).Scan(&spends))
	require.Zero(t, spends, "the failed call's spend row is rolled back")
	require.True(
		t, acc.replay.dirty(),
		"the queued spend must return to the queue with its row",
	)
	require.Len(t, acc.replay.pending, 1)
}

func TestRewardCreditCallRestoresReplayQueueInKeptTransaction(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	store.dialect = rewardCreditSmallBatchDialect{store.dialect}
	good := bytesRepeat(0x75, 28)
	require.NoError(t, store.CreateAccount(
		nil, &models.Account{StakingKey: good, Active: true},
	))
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := queuedSpendFixture(t, store, txn)

	credits := []models.AccountRewardCredit{
		{StakingKey: good, SourceHash: []byte("a"), Amount: 5, Slot: 10},
		{StakingKey: good, SourceHash: []byte("b"), Amount: 6, Slot: 10},
		{
			StakingKey: bytesRepeat(0x76, 28),
			SourceHash: []byte("c"),
			Amount:     7,
			Slot:       10,
		},
	}
	require.Error(t, store.AddAccountRewardsByCredential(credits, txn))

	// The caller keeps the transaction, as a block batch does after a
	// failed call, so the queue must still match the rows.
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var spends int
	require.NoError(t, rawQueryer(t, db).QueryRowContext(
		ctx, "SELECT COUNT(*) FROM utxo_spend",
	).Scan(&spends))
	require.Zero(t, spends)
	require.True(t, acc.replay.dirty(), "the spend must still be queued")
}

// requireDRepPowerBatchNeedsTransaction checks that the batch refuses the
// autocommit pool without sending a statement, and runs in a transaction.
func requireDRepPowerBatchNeedsTransaction(t *testing.T, store *Store) {
	t.Helper()
	db, ctx, err := store.dbFromTxn(nil)
	require.NoError(t, err)
	called := false
	err = store.withDRepPowerBatch(ctx, db, func(context.Context) error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, errDRepPowerBatchAutocommit)
	require.False(t, called)

	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	txnDB, txnCtx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	called = false
	require.NoError(t, store.withDRepPowerBatch(
		txnCtx, txnDB, func(context.Context) error {
			called = true
			return nil
		},
	))
	require.True(t, called)
}

func TestDRepPowerBatchNeedsTransaction(t *testing.T) {
	t.Parallel()
	requireDRepPowerBatchNeedsTransaction(t, newManagementTestStore(t))
}
