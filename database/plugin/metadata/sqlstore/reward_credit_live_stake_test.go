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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

type creditedStake struct {
	utxo, reward, total string
}

// seedCreditedAccounts registers count accounts that each hold one live UTxO
// of utxoAmount and returns their credentials. With runningTotal set each
// has a reward_live_stake row recording that UTxO total.
// fx is the store's write database with its placeholders and quoting
// translated for the dialect, so a fixture runs on every dialect.
func fx(store *Store) queryer {
	return newDialectQueryer(store.writeDB, store.dialect.Name())
}

func seedCreditedAccounts(
	t *testing.T,
	store *Store,
	count int,
	utxoAmount string,
	runningTotal bool,
) [][]byte {
	t.Helper()
	keys := make([][]byte, 0, count)
	for i := range count {
		key := make([]byte, 28)
		key[0] = 0xC0
		key[27] = byte(i)
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: key, Active: true, AddedSlot: 1,
		}))
		hash := []byte(fmt.Sprintf("%032d", i+1))
		txID := testutil.InsertAppliedTransaction(t, fx(store),
			testutil.AppliedTransaction{ID: int64(i + 1), Hash: hash, Slot: 1})
		_, err := fx(store).ExecContext(context.Background(),
			`INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id, added_slot,
     amount)
VALUES (?, 0, 0, ?, 1, ?)`,
			txID, testutil.CredentialID(t, fx(store), key), utxoAmount,
		)
		require.NoError(t, err)
		if runningTotal {
			require.NoError(t, store.refreshRewardLiveStakeAggregate(
				context.Background(), fx(store),
				models.NewStakeCredentialRef(0, key), 1,
			))
		} else {
			_, err := fx(store).ExecContext(context.Background(),
				`DELETE FROM reward_live_stake WHERE staking_key = ?`, key,
			)
			require.NoError(t, err)
		}
		keys = append(keys, key)
	}
	return keys
}

func creditAccounts(
	t *testing.T,
	store *Store,
	keys [][]byte,
	amount uint64,
) {
	t.Helper()
	credits := make([]models.AccountRewardCredit, 0, len(keys))
	for _, key := range keys {
		credits = append(credits, models.AccountRewardCredit{
			StakingKey: key,
			SourceHash: []byte("round-source"),
			Amount:     amount,
			Slot:       2,
		})
	}
	txn := store.Transaction(context.Background())
	require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
	require.NoError(t, txn.Commit())
}

func liveStakeOf(t *testing.T, store *Store, key []byte) creditedStake {
	t.Helper()
	var s creditedStake
	require.NoError(t, fx(store).QueryRowContext(context.Background(),
		`SELECT utxo_stake, reward_stake, total_stake FROM reward_live_stake
WHERE credential_tag = 0 AND staking_key = ?`, key,
	).Scan(&s.utxo, &s.reward, &s.total))
	return s
}

// A reward credit moves no UTxO, so it must not rescan the credential's
// UTxOs when the stored running total already records them.
func TestRewardCreditUsesRunningLiveUtxoStake(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 5, "5000", true)

	before := store.sumCredentialUtxoStakeCalls.Load()
	creditAccounts(t, store, keys, 700)
	require.Equal(t, before, store.sumCredentialUtxoStakeCalls.Load(),
		"crediting an account with a running UTxO total must not rescan its UTxOs")
	for _, key := range keys {
		require.Equal(t,
			creditedStake{utxo: "5000", reward: "700", total: "5700"},
			liveStakeOf(t, store, key),
		)
	}
}

// A credential with no running total has its UTxOs summed once, so the
// stored total is the table's.
func TestRewardCreditBaselinesMissingLiveUtxoStake(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedCreditedAccounts(t, store, 3, "5000", false)

	creditAccounts(t, store, keys, 700)
	for _, key := range keys {
		require.Equal(t,
			creditedStake{utxo: "5000", reward: "700", total: "5700"},
			liveStakeOf(t, store, key),
		)
	}
}

// creditPerAccount credits one account at a time and rescans its UTxOs, the
// way a credit batch was applied before it was set-based.
func creditPerAccount(
	t testing.TB,
	store *Store,
	credits []models.AccountRewardCredit,
) {
	t.Helper()
	ctx := context.Background()
	for _, c := range credits {
		var id int64
		var reward string
		require.NoError(t, fx(store).QueryRowContext(context.Background(),
			`SELECT id, reward FROM account
WHERE credential_tag = 0 AND staking_key = ?`, c.StakingKey,
		).Scan(&id, &reward))
		var current uint64
		_, err := fmt.Sscan(reward, &current)
		require.NoError(t, err)
		_, err = fx(store).ExecContext(context.Background(),
			`UPDATE account SET reward = ? WHERE id = ?`,
			fmt.Sprint(current+c.Amount), id,
		)
		require.NoError(t, err)
		require.NoError(t, store.refreshRewardLiveStakeAggregateNetOfPending(
			ctx, fx(store),
			models.NewStakeCredentialRef(0, c.StakingKey), c.Slot, 0,
		))
	}
}

// seedMixedCreditAccounts registers accounts with varied UTxO counts, pools
// and stored running totals.
func seedMixedCreditAccounts(t *testing.T, store *Store, count int) [][]byte {
	t.Helper()
	keys := seedCreditedAccounts(t, store, count, "5000", true)
	for i, key := range keys {
		ref := models.NewStakeCredentialRef(0, key)
		if i%5 == 2 {
			hash := []byte(fmt.Sprintf("%032d", 1000+i))
			txID := testutil.InsertAppliedTransaction(t, fx(store),
				testutil.AppliedTransaction{ID: int64(1000 + i), Hash: hash, Slot: 1})
			_, err := fx(store).ExecContext(context.Background(),
				`INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id, added_slot,
     amount)
VALUES (?, 1, 0, ?, 1, '777')`,
				txID, testutil.CredentialID(t, fx(store), key),
			)
			require.NoError(t, err)
		}
		if i%3 == 0 {
			pool := make([]byte, 28)
			pool[0] = byte(i%2 + 1)
			_, err := fx(store).ExecContext(context.Background(),
				`UPDATE account SET pool = ? WHERE staking_key = ?`, pool, key,
			)
			require.NoError(t, err)
		}
		require.NoError(t, store.refreshRewardLiveStakeAggregate(
			context.Background(), fx(store), ref, 1,
		))
		if i%4 == 1 {
			_, err := fx(store).ExecContext(context.Background(),
				`DELETE FROM reward_live_stake WHERE staking_key = ?`, key,
			)
			require.NoError(t, err)
		}
	}
	return keys
}

func rewardStateDigest(t *testing.T, store *Store) []string {
	t.Helper()
	var out []string
	rows, err := fx(store).QueryContext(context.Background(), `
SELECT a.staking_key, a.reward, a.pool, l.utxo_stake, l.reward_stake,
       l.total_stake, l.pool_key_hash, l.registered,
       l.pool_delegation_slot, l.updated_slot
FROM account a LEFT JOIN reward_live_stake l
  ON l.credential_tag = a.credential_tag AND l.staking_key = a.staking_key
ORDER BY a.staking_key`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		cols := make([]sql.NullString, 10)
		ptrs := make([]any, 10)
		for i := range cols {
			ptrs[i] = &cols[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		out = append(out, fmt.Sprintf("%x %v", cols[0].String, cols[1:]))
	}
	require.NoError(t, rows.Err())
	// The stored rows carry the ids the id sequence hands out, which a batch
	// UTxO overlay replays; the set path must reserve the same ones.
	if store.dialect.Name() == "sqlite" {
		var seq int64
		require.NoError(t, fx(store).QueryRowContext(
			context.Background(),
			`SELECT seq FROM sqlite_sequence WHERE name = 'reward_live_stake'`,
		).Scan(&seq))
		out = append(out, fmt.Sprintf("seq %d", seq))
	}
	return out
}

// The set path must leave every account and reward_live_stake row as the
// per-account path does, across credentials with and without stored totals,
// with several UTxOs and pools, a credential credited by two rounds, and a
// credited batch rolled back.
func TestRewardCreditSetMatchesPerAccountPath(t *testing.T) {
	t.Parallel()
	testRewardCreditSetMatchesPerAccountPath(t, newMigratedSQLiteStore(t), newMigratedSQLiteStore(t))
}

func testRewardCreditSetMatchesPerAccountPath(t *testing.T, setStore, refStore *Store) {
	t.Helper()
	const count = 40
	keys := seedMixedCreditAccounts(t, setStore, count)
	seedMixedCreditAccounts(t, refStore, count)
	require.Equal(t, rewardStateDigest(t, refStore), rewardStateDigest(t, setStore))

	round := func(source string, slot uint64, amount func(int) uint64) []models.AccountRewardCredit {
		credits := make([]models.AccountRewardCredit, 0, len(keys))
		for i, key := range keys {
			credits = append(credits, models.AccountRewardCredit{
				StakingKey: key, SourceHash: []byte(source),
				Amount: amount(i), Slot: slot,
			})
		}
		return credits
	}
	first := round("round-1", 2, func(i int) uint64 { return uint64(100 + i) })

	// A rolled-back credit leaves no trace.
	untouched := rewardStateDigest(t, setStore)
	txn := setStore.Transaction(context.Background())
	require.NoError(t, setStore.AddAccountRewardsByCredential(first, txn))
	require.NoError(t, txn.Rollback())
	require.Equal(t, untouched, rewardStateDigest(t, setStore))

	second := round("round-2", 3, func(i int) uint64 { return uint64(1_000 * (i + 1)) })
	for _, credits := range [][]models.AccountRewardCredit{first, second} {
		txn := setStore.Transaction(context.Background())
		require.NoError(t, setStore.AddAccountRewardsByCredential(credits, txn))
		require.NoError(t, txn.Commit())
		creditPerAccount(t, refStore, credits)
	}
	require.Equal(t, rewardStateDigest(t, refStore), rewardStateDigest(t, setStore))
}

// BenchmarkRewardCreditBatch credits accounts that each hold twenty live
// UTxOs, by the set path and by the per-account path with its UTxO rescan.
func BenchmarkRewardCreditBatch(b *testing.B) {
	const accounts, utxosPerAccount = 2_000, 20
	for _, mode := range []string{"set", "per-account"} {
		b.Run(mode, func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				store := newMigratedSQLiteStore(b)
				keys := make([][]byte, 0, accounts)
				txID := testutil.InsertAppliedTransaction(b, fx(store), testutil.AppliedTransaction{ID: 1, Hash: []byte(fmt.Sprintf("%032d", 1)), Slot: 1})
				for i := range accounts {
					key := make([]byte, 28)
					key[0], key[26], key[27] = 0xC0, byte(i>>8), byte(i)
					require.NoError(b, store.CreateAccount(nil, &models.Account{
						StakingKey: key, Active: true, AddedSlot: 1,
					}))
					for o := range utxosPerAccount {
						_, err := fx(store).ExecContext(context.Background(),
							`INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id, added_slot,
     amount)
VALUES (?, ?, 0, ?, 1, '1000')`, txID, i*utxosPerAccount+o,
							testutil.CredentialID(b, fx(store), key))
						require.NoError(b, err)
					}
					require.NoError(b, store.refreshRewardLiveStakeAggregate(
						context.Background(), fx(store),
						models.NewStakeCredentialRef(0, key), 1,
					))
					keys = append(keys, key)
				}
				credits := make([]models.AccountRewardCredit, 0, accounts)
				for _, key := range keys {
					credits = append(credits, models.AccountRewardCredit{
						StakingKey: key, SourceHash: []byte("r"),
						Amount: 5, Slot: 2,
					})
				}
				b.StartTimer()
				if mode == "set" {
					txn := store.Transaction(context.Background())
					require.NoError(b, store.AddAccountRewardsByCredential(credits, txn))
					require.NoError(b, txn.Commit())
				} else {
					creditPerAccount(b, store, credits)
				}
				b.StopTimer()
				require.NoError(b, store.Close())
			}
		})
	}
}
