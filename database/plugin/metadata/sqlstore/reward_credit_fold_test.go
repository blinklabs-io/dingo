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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const foldEpoch = uint64(1)

// seedFoldFixture registers credentials across pools and credits a round to
// them without writing their accounts: every credential holds a pending
// credit in the round, some hold a second one, some delegate to a DRep, and
// some move to another pool after the credit. Pool and DRep assignments
// depend only on the credential's index, so two stores get the same rows.
func seedFoldFixture(t *testing.T, store *Store, creds int) *stakeWorkload {
	t.Helper()
	w := newStakeWorkload(t, store, creds, 3)
	for _, pool := range w.pools {
		seedActivePool(t, store, pool)
	}
	seedPoolTip(t, store)
	w.register(10)
	w.slot += 20
	delegate := func(c *stakeWorkloadCred, state certificateAccountState) {
		t.Helper()
		state.active = true
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(
					ctx, db, 0, c.stake.Bytes(), w.slot, state,
				)
			}))
	}
	var outputs []*models.RewardAccountOutput
	for i, c := range w.creds {
		switch i % 4 {
		case 0:
			delegate(c, certificateAccountState{
				drepType: models.DrepTypeAlwaysAbstain,
			})
		case 1:
			delegate(c, certificateAccountState{
				drep: bytesRepeat(0xd1, 28), drepType: 0,
			})
		}
		kinds := []string{"member"}
		if i%3 == 0 {
			kinds = append(kinds, "leader")
		}
		for k, kind := range kinds {
			outputs = append(outputs, &models.RewardAccountOutput{
				StakingKey:   c.stake.Bytes(),
				PoolKeyHash:  c.pool,
				RewardType:   kind,
				Epoch:        foldEpoch,
				Amount:       types.Uint64(1_000 + 17*i + k),
				Spendable:    true,
				CapturedSlot: w.slot,
				BoundarySlot: w.slot,
			})
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: foldEpoch, BoundarySlot: w.slot},
		nil,
	))
	for i, c := range w.creds {
		if i%5 != 2 {
			continue
		}
		pool := w.pools[(i+1)%3]
		w.block(func(txn types.Txn) {
			w.apply(txn, stakeTxSpec{
				outputs:     []*stakeWorkloadCred{c},
				delegate:    pool,
				outputValue: 3_000_000,
			})
		})
	}
	return w
}

// foldRound folds the credits of foldEpoch chunk at a time as the indexer's
// compaction does: claim a chunk, then credit it to the accounts. With
// inTxn the two run in one transaction per chunk, as a fold does in
// production; otherwise each runs in a transaction of its own. It returns the
// number of chunks.
func foldRound(
	t *testing.T,
	store *Store,
	chunk int,
	inTxn bool,
) (chunks int) {
	t.Helper()
	for {
		var txn types.Txn
		if inTxn {
			txn = store.Transaction(context.Background())
		}
		claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, chunk, txn)
		require.NoError(t, err)
		if len(claimed) > 0 {
			chunks++
			require.NoError(t, store.AddAccountRewardsByCredential(
				foldCredits(claimed), txn,
			))
		}
		if inTxn {
			require.NoError(t, txn.Commit())
		}
		if len(claimed) < chunk {
			return chunks
		}
	}
}

func foldCredits(claimed []*models.RewardAccountOutput) []models.AccountRewardCredit {
	credits := make([]models.AccountRewardCredit, 0, len(claimed))
	for _, o := range claimed {
		credits = append(credits, models.AccountRewardCredit{
			CredentialTag: o.CredentialTag,
			StakingKey:    o.StakingKey,
			Amount:        uint64(o.Amount),
			Slot:          o.BoundarySlot,
			SourceHash: models.StakeRewardSourceHash(
				o.Epoch, o.PoolKeyHash, o.CredentialTag, o.StakingKey, o.RewardType,
			),
		})
	}
	return credits
}

// foldState returns the rows, without their surrogate ids, of the tables a
// fold writes or a reader of its result consults, as sorted lines by table.
func foldState(t *testing.T, store *Store) map[string][]string {
	t.Helper()
	var tables []string
	rows, err := store.writeDB.Query(`
SELECT name FROM sqlite_master
WHERE type = 'table' AND (name LIKE 'drep\_%' ESCAPE '\'
  OR name IN ('account', 'account_reward_delta', 'reward_account_output',
              'reward_live_stake', 'reward_stake_dirty', 'pool_live_stake',
              'pool_expiring_stake', 'reward_credit_round'))
ORDER BY name`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Contains(t, tables, "drep_voting_power")
	require.Contains(t, tables, "pool_live_stake")

	state := make(map[string][]string, len(tables))
	for _, table := range tables {
		data, err := store.writeDB.Query(`SELECT * FROM ` + table)
		require.NoError(t, err)
		columns, err := data.Columns()
		require.NoError(t, err)
		var tableLines []string
		for data.Next() {
			values := make([]any, len(columns))
			ptrs := make([]any, len(columns))
			for i := range values {
				ptrs[i] = &values[i]
			}
			require.NoError(t, data.Scan(ptrs...))
			var parts []string
			for i, column := range columns {
				if column == "id" {
					continue
				}
				parts = append(parts, fmt.Sprintf("%s=%v", column, values[i]))
			}
			tableLines = append(tableLines, strings.Join(parts, " "))
		}
		require.NoError(t, data.Err())
		require.NoError(t, data.Close())
		slices.Sort(tableLines)
		state[table] = tableLines
	}
	return state
}

func foldTableDigests(state map[string][]string) map[string]string {
	digests := make(map[string]string, len(state))
	for table, lines := range state {
		sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
		digests[table] = hex.EncodeToString(sum[:])
	}
	return digests
}

// requireFoldState requires every table of the store to hold the rows that
// want digests. A mismatch names the tables that differ and logs their rows.
func requireFoldState(t *testing.T, store *Store, want map[string]string) {
	t.Helper()
	state := foldState(t, store)
	got := foldTableDigests(state)
	if maps.Equal(want, got) {
		return
	}
	for _, table := range slices.Sorted(maps.Keys(got)) {
		if want[table] != got[table] {
			t.Logf("table %s differs; rows:\n%s", table,
				strings.Join(state[table], "\n"))
		}
	}
	require.Equal(t, want, got, "tables differ from the recorded state")
}

// foldDigests are the per-table digests of foldState for the fixture after
// folding it in chunks of 7 credits, recorded from the store as it was before
// a fold stopped reading each credential's pool on its own.
var foldDigests = map[string]string{
	"account":                      "9673871389290beb99f089f4472c453b144692149aed8a1a7b6bea912803ce8f",
	"account_reward_delta":         "2b1ccd97a77f6c1715d88497cd91d48c48cfd987302d012ad64262e455cb4237",
	"drep_delegator":               "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_dormancy_history":        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_dormancy_state":          "96bac604f10484d4a8c3529f91eb139992b239b83c8f9061969571b30fe5133f",
	"drep_expiring_pending_credit": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiring_power":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiry_epoch_event":      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiry_history":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_pending_credit":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_stake_snapshot":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_voting_power":            "fac1ba8f6f4b307d2d571dfb583f57ab8276074b4020f51d36eacccade25314b",
	"pool_expiring_stake":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"pool_live_stake":              "95c6c5c23f68b7f8c06d077c5cf49d68654c532e7a052702221a9eb2d9295b76",
	"reward_account_output":        "1485798f4162d8908dc85e21c06900551437d701387fe2fa80c90450b16a3108",
	"reward_credit_round":          "afdad3979d2bf10771fa2297ee7584981a3bb30e991f5c41ef27fd0cad5b7ec9",
	"reward_live_stake":            "43b832c0cb96e1bc53f9e36168f879165a5892ae979dc4120f05781c2bafa6f1",
	"reward_stake_dirty":           "b6998dd93f93ae6ada5efaf4c40db75827df719248cf75736efb290efaa5c724",
}

// TestFoldRewardCreditsMatchesRecordedState folds a round with credentials
// that share pools, delegate to DReps, hold several credits and changed pool
// after the credit, across chunk boundaries, and requires every table the
// fold touches to equal the state recorded from the per-credential path,
// whether the claim and the credit share a transaction or not.
func TestFoldRewardCreditsMatchesRecordedState(t *testing.T) {
	t.Parallel()
	for _, inTxn := range []bool{false, true} {
		t.Run(fmt.Sprintf("sharedTxn=%t", inTxn), func(t *testing.T) {
			t.Parallel()
			store := newMigratedSQLiteStore(t)
			seedFoldFixture(t, store, 40)
			require.Equal(t, 8, foldRound(t, store, 7, inTxn))
			requirePoolLiveStakeMatchesRows(t, store)
			requireFoldState(t, store, foldDigests)
		})
	}
}

// foldEdgeDigests are the per-table digests of foldState after folding the
// fixture of seedFoldEdgeFixture, recorded from the store as it was before a
// fold reused the claim's reads.
var foldEdgeDigests = map[string]string{
	"account":                      "9673871389290beb99f089f4472c453b144692149aed8a1a7b6bea912803ce8f",
	"account_reward_delta":         "2b1ccd97a77f6c1715d88497cd91d48c48cfd987302d012ad64262e455cb4237",
	"drep_delegator":               "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_dormancy_history":        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_dormancy_state":          "96bac604f10484d4a8c3529f91eb139992b239b83c8f9061969571b30fe5133f",
	"drep_expiring_pending_credit": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiring_power":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiry_epoch_event":      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_expiry_history":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_pending_credit":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_stake_snapshot":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"drep_voting_power":            "fac1ba8f6f4b307d2d571dfb583f57ab8276074b4020f51d36eacccade25314b",
	"pool_expiring_stake":          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	"pool_live_stake":              "5c81fccecdcbb153f1535d9dd18f3e7d2a3f173d9609108224a094d0f64bd9b3",
	"reward_account_output":        "1485798f4162d8908dc85e21c06900551437d701387fe2fa80c90450b16a3108",
	"reward_credit_round":          "afdad3979d2bf10771fa2297ee7584981a3bb30e991f5c41ef27fd0cad5b7ec9",
	"reward_live_stake":            "43b832c0cb96e1bc53f9e36168f879165a5892ae979dc4120f05781c2bafa6f1",
	"reward_stake_dirty":           "b6998dd93f93ae6ada5efaf4c40db75827df719248cf75736efb290efaa5c724",
}

// seedFoldEdgeFixture is the fold fixture with credentials whose
// reward_live_stake row does not match the usual shape: none, unregistered,
// an empty pool, no pool, and a pool other than the account's.
func seedFoldEdgeFixture(t *testing.T, store *Store) {
	t.Helper()
	w := seedFoldFixture(t, store, 40)
	edit := func(i int, set string, args ...any) {
		t.Helper()
		args = append(args, w.creds[i].stake.Bytes())
		_, err := store.writeDB.Exec(
			`UPDATE reward_live_stake SET `+set+
				` WHERE credential_tag = 0 AND staking_key = ?`, args...,
		)
		require.NoError(t, err)
	}
	_, err := store.writeDB.Exec(
		`DELETE FROM reward_live_stake WHERE credential_tag = 0 AND staking_key = ?`,
		w.creds[3].stake.Bytes(),
	)
	require.NoError(t, err)
	edit(4, `registered = FALSE`)
	edit(6, `pool_key_hash = x''`)
	edit(7, `pool_key_hash = NULL`)
	edit(8, `pool_key_hash = ?`, w.pools[(8+1)%3])
}

// TestFoldRewardCreditsEdgeCredentialsMatchRecordedState folds credentials
// that have no live stake row, an unregistered one, an empty or missing pool,
// and a row on another pool than their account, and requires the state
// recorded from the per-credential path, in and out of a shared transaction.
func TestFoldRewardCreditsEdgeCredentialsMatchRecordedState(t *testing.T) {
	t.Parallel()
	for _, inTxn := range []bool{false, true} {
		t.Run(fmt.Sprintf("sharedTxn=%t", inTxn), func(t *testing.T) {
			t.Parallel()
			store := newMigratedSQLiteStore(t)
			seedFoldEdgeFixture(t, store)
			require.Equal(t, 8, foldRound(t, store, 7, inTxn))
			requireFoldState(t, store, foldEdgeDigests)
		})
	}
}

// foldReadCounts counts the statements a fold ran after mark that read the
// account rows and the reward_live_stake rows of a set of credentials at once.
// A credential with no running UTxO total takes a statement of its own, which
// is not counted.
func foldReadCounts(
	recorder *statementRecorder,
	mark int,
) (accounts, liveStake int) {
	accountRead := regexp.MustCompile(
		`(?s)SELECT .*\bFROM account\s+WHERE .*staking_key IN`,
	)
	liveStakeRead := regexp.MustCompile(
		`(?s)SELECT .*\bFROM reward_live_stake\s+WHERE .*staking_key IN`,
	)
	for _, e := range recorder.executions()[mark:] {
		if accountRead.MatchString(e.query) {
			accounts++
		}
		if liveStakeRead.MatchString(e.query) {
			liveStake++
		}
	}
	return accounts, liveStake
}

// TestFoldReadsEachCredentialRowOnce folds a round in one transaction per
// chunk and requires one read of the account rows and one of the live stake
// rows per chunk, where the claim and the credit each read both before. The
// edge fixture holds credentials with no live stake row, which the credit's
// batched read must not look for again; they take the per-credential refresh.
func TestFoldReadsEachCredentialRowOnce(t *testing.T) {
	t.Parallel()
	for name, seed := range map[string]func(*testing.T, *Store){
		"usual": func(t *testing.T, store *Store) { seedFoldFixture(t, store, 40) },
		"edge":  seedFoldEdgeFixture,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			seed(t, store)
			mark := len(recorder.executions())
			chunks := foldRound(t, store, 1_000, true)
			require.Equal(t, 1, chunks)
			accounts, liveStake := foldReadCounts(recorder, mark)
			require.Equal(t, chunks, accounts, "account reads per fold")
			require.Equal(t, chunks, liveStake, "live stake reads per fold")
		})
	}
}

// TestFoldPendingClaimReadsCredentialRowsOnce claims one credential's pending
// credits and credits them in the same transaction, as a withdrawal does, and
// requires one read of the account rows and one of the live stake rows.
func TestFoldPendingClaimReadsCredentialRowsOnce(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	w := seedFoldFixture(t, store, 40)
	mark := len(recorder.executions())
	txn := store.Transaction(context.Background())
	claimed, err := store.ClaimPendingRewardCreditsForCredential(
		0, w.creds[1].stake.Bytes(), txn,
	)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	require.NoError(t, store.AddAccountRewardsByCredential(
		foldCredits(claimed), txn,
	))
	require.NoError(t, txn.Commit())
	accounts, liveStake := foldReadCounts(recorder, mark)
	require.Equal(t, 1, accounts, "account reads per pending fold")
	require.Equal(t, 1, liveStake, "live stake reads per pending fold")
}

// TestFoldCreditWithoutActiveAccountFails requires a credit to a credential
// whose account is gone or inactive to fail as it does when the claim and the
// credit do not share a transaction.
func TestFoldCreditWithoutActiveAccountFails(t *testing.T) {
	t.Parallel()
	for name, statement := range map[string]string{
		"deleted":  `DELETE FROM account WHERE credential_tag = 0 AND staking_key = ?`,
		"inactive": `UPDATE account SET active = FALSE WHERE credential_tag = 0 AND staking_key = ?`,
	} {
		for _, inTxn := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/sharedTxn=%t", name, inTxn), func(t *testing.T) {
				t.Parallel()
				store := newMigratedSQLiteStore(t)
				w := seedFoldFixture(t, store, 40)
				_, err := store.writeDB.Exec(statement, w.creds[5].stake.Bytes())
				require.NoError(t, err)
				var txn types.Txn
				if inTxn {
					txn = store.Transaction(context.Background())
					defer func() { _ = txn.Rollback() }()
				}
				claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
				require.NoError(t, err)
				require.ErrorIs(t, store.AddAccountRewardsByCredential(
					foldCredits(claimed), txn,
				), models.ErrAccountNotFound)
			})
		}
	}
}

// TestFoldReadsAgainAfterAnotherCall requires a credit that does not follow
// its claim directly to read the rows itself: a call in between may have
// written them.
func TestFoldReadsAgainAfterAnotherCall(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	seedFoldFixture(t, store, 40)
	mark := len(recorder.executions())
	txn := store.Transaction(context.Background())
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	_, err = store.GetPendingRewardCreditRounds(txn)
	require.NoError(t, err)
	require.NoError(t, store.AddAccountRewardsByCredential(
		foldCredits(claimed), txn,
	))
	require.NoError(t, txn.Commit())
	accounts, liveStake := foldReadCounts(recorder, mark)
	require.Equal(t, 2, accounts, "account reads: claim and credit")
	require.Equal(t, 2, liveStake, "live stake reads: claim and credit")
}

// TestFoldCreditSeesStakeChangedAfterClaim pays a claimed credential a UTxO
// and moves it to another pool between the claim and the credit. The credit
// must start from the row that write left, not from the one the claim read,
// or the pool sums stop matching the rows.
func TestFoldCreditSeesStakeChangedAfterClaim(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	w := seedFoldFixture(t, store, 40)
	txn := store.Transaction(context.Background())
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	w.slot += 20
	w.apply(txn, stakeTxSpec{
		outputs:     []*stakeWorkloadCred{w.creds[1]},
		delegate:    w.pools[(1+1)%3],
		outputValue: 3_000_000,
	})
	require.NoError(t, store.AddAccountRewardsByCredential(
		foldCredits(claimed), txn,
	))
	require.NoError(t, txn.Commit())
	requirePoolLiveStakeMatchesRows(t, store)
}

// TestFoldSkipsCreditsAlreadyJournaled folds a round of which one credit was
// already applied to its account while its output stayed unfolded. The fold
// must not credit it a second time.
func TestFoldSkipsCreditsAlreadyJournaled(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedFoldFixture(t, store, 40)
	probe := store.Transaction(context.Background())
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, probe)
	require.NoError(t, err)
	require.NoError(t, probe.Rollback())
	credits := foldCredits(claimed)
	require.NoError(t, store.AddAccountRewardsByCredential(credits[:1], nil))

	require.Equal(t, 1, foldRound(t, store, 1_000, true))
	want := uint64(0)
	for _, credit := range credits {
		if credit.CredentialTag == credits[0].CredentialTag &&
			bytes.Equal(credit.StakingKey, credits[0].StakingKey) {
			want += credit.Amount
		}
	}
	var reward string
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT reward FROM account WHERE credential_tag = ? AND staking_key = ?`,
		credits[0].CredentialTag, credits[0].StakingKey,
	).Scan(&reward))
	require.Equal(t, fmt.Sprint(want), reward)
}

// TestFoldRewardCreditsStatementsDoNotGrowWithCredentials folds the same
// round for four times as many credentials and requires the same number of
// statements: a fold may not issue one per credential.
func TestFoldRewardCreditsStatementsDoNotGrowWithCredentials(t *testing.T) {
	t.Parallel()
	count := func(creds int) int {
		store, recorder := newRecordingSQLiteStore(t)
		seedFoldFixture(t, store, creds)
		mark := len(recorder.snapshot())
		require.Equal(t, 1, foldRound(t, store, 1_000, true))
		return len(recorder.snapshot()) - mark
	}
	small, large := count(20), count(80)
	require.Equal(t, small, large,
		"statements to fold 20 and 80 credentials")
}

// TestFoldReadsAgainAfterTransactionState requires a credit to read the rows
// itself when a savepoint statement, or a call that only queues work in a
// batch accumulator bound to the transaction, ran after the claim: a rollback
// to the savepoint, or the accumulator's next flush or read barrier, may
// write the rows the claim read.
func TestFoldReadsAgainAfterTransactionState(t *testing.T) {
	t.Parallel()
	for name, between := range map[string]func(*testing.T, *Store, types.Txn){
		"savepoint": func(t *testing.T, _ *Store, txn types.Txn) {
			require.NoError(t, txn.(*sqlTxn).SavePoint("fold_between"))
		},
		"queued nonce": func(t *testing.T, store *Store, txn types.Txn) {
			require.NoError(t, store.QueueBlockNonce(
				models.BlockNonce{Hash: bytesRepeat(0xab, 32), Slot: 1},
				store.NewBatchAccumulator(), txn,
			))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			seedFoldFixture(t, store, 40)
			mark := len(recorder.executions())
			txn := store.Transaction(context.Background())
			defer func() { _ = txn.Rollback() }()
			claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
			require.NoError(t, err)
			require.NotEmpty(t, claimed)
			between(t, store, txn)
			require.NoError(t, store.AddAccountRewardsByCredential(
				foldCredits(claimed), txn,
			))
			accounts, liveStake := foldReadCounts(recorder, mark)
			require.Equal(t, 2, accounts, "account reads: claim and credit")
			require.Equal(t, 2, liveStake, "live stake reads: claim and credit")
		})
	}
}

// TestFoldCreditReleasesReads requires the credit that used a claim's reads to
// drop them, so a long transaction does not hold every claimed account until
// it ends.
func TestFoldCreditReleasesReads(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedFoldFixture(t, store, 40)
	txn := store.Transaction(context.Background())
	defer func() { _ = txn.Rollback() }()
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	sqlTx := txn.(*sqlTxn)
	require.NotNil(t, sqlTx.foldReads, "the claim stashed its reads")
	require.NoError(t, store.AddAccountRewardsByCredential(
		foldCredits(claimed), txn,
	))
	require.Nil(t, sqlTx.foldReads, "the credit released the stash")
}

// TestFoldCreditAcrossBatchesSeesEarlierBatch credits one claimed credential
// in two of the credit's batches. The second batch must start from the
// balance and live stake row the first one wrote, not from the claim's reads.
func TestFoldCreditAcrossBatchesSeesEarlierBatch(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedFoldFixture(t, store, 40)
	txn := store.Transaction(context.Background())
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	credits := foldCredits(claimed)
	target := credits[0]
	batch := min(
		maxRewardCreditBatchSize,
		store.dialect.ParameterLimit()/rewardCreditJournalInsertArgsPerRow,
	)
	for i := 0; len(credits) <= batch; i++ {
		extra := target
		extra.Amount = 1
		extra.SourceHash = sha256.New().Sum(fmt.Appendf(nil, "extra-%d", i))
		credits = append(credits, extra)
	}
	want := uint64(0)
	for _, credit := range credits {
		if credit.CredentialTag == target.CredentialTag &&
			bytes.Equal(credit.StakingKey, target.StakingKey) {
			want += credit.Amount
		}
	}
	require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
	require.NoError(t, txn.Commit())
	var reward string
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT reward FROM account WHERE credential_tag = ? AND staking_key = ?`,
		target.CredentialTag, target.StakingKey,
	).Scan(&reward))
	require.Equal(t, fmt.Sprint(want), reward)
	requirePoolLiveStakeMatchesRows(t, store)
}

// TestFoldRewardCreditsExecutionsDoNotGrowWithCredentials folds the same
// round for four times as many credentials and requires the same number of
// executed statements. Prepared statement texts alone do not show this: a
// per-credential read padded to the chunk size prepares once.
func TestFoldRewardCreditsExecutionsDoNotGrowWithCredentials(t *testing.T) {
	t.Parallel()
	count := func(creds int) int {
		store, recorder := newRecordingSQLiteStore(t)
		seedFoldFixture(t, store, creds)
		mark := len(recorder.executions())
		require.Equal(t, 1, foldRound(t, store, 1_000, true))
		return len(recorder.executions()) - mark
	}
	small, large := count(20), count(80)
	require.Equal(t, small, large,
		"statements executed to fold 20 and 80 credentials")
}
