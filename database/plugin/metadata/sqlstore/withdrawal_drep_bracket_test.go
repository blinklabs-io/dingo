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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

type testWithdrawal struct {
	tag    uint8
	key    []byte
	amount uint64
}

func withdrawalsTransaction(
	t *testing.T,
	id byte,
	withdrawals ...testWithdrawal,
) lcommon.Transaction {
	t.Helper()
	amounts := make(map[*lcommon.Address]uint64, len(withdrawals))
	for _, w := range withdrawals {
		addrType := uint8(lcommon.AddressTypeNoneKey)
		if w.tag == 1 {
			addrType = lcommon.AddressTypeNoneScript
		}
		addr, err := lcommon.NewAddressFromParts(
			addrType, lcommon.AddressNetworkTestnet, nil, w.key,
		)
		require.NoError(t, err)
		amounts[&addr] = w.amount
	}
	builder := mockledger.NewTransactionBuilder()
	builder.WithId(bytesRepeat(id, 32))
	builder.WithValid(true)
	builder.WithWithdrawals(amounts)
	return builder
}

// TestWithdrawalsReadDRepPowerOncePerTransaction applies one transaction with
// several withdrawals and requires their credentials' DRep power to be read
// once before the writes and once after, not once around each withdrawal.
func TestWithdrawalsReadDRepPowerOncePerTransaction(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingAPIStore(t)
	keys := seedCreditedAccounts(t, store, 3, "5000", true)
	creditAccounts(t, store, keys, 5_000_000)
	withdrawals := make([]testWithdrawal, 0, len(keys))
	for _, key := range keys {
		withdrawals = append(
			withdrawals,
			testWithdrawal{key: key, amount: 1_000_000},
		)
	}
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })

	mark := len(recorder.executions())
	require.NoError(t, store.SetTransaction(
		withdrawalsTransaction(t, 0xD1, withdrawals...),
		ocommon.Point{Slot: 300, Hash: bytesRepeat(0xD2, 32)},
		0, nil, false, txn, 0,
	))
	reads := 0
	for _, execution := range recorder.executions()[mark:] {
		if strings.Contains(execution.query, "a.drep, a.drep_type") &&
			strings.Contains(execution.query, "LEFT JOIN reward_live_stake r") {
			reads++
		}
	}
	require.Equal(t, 2, reads, "account power reads for 3 withdrawals")
}

type withdrawalScenarioAccount struct {
	tag      uint8
	drep     []byte
	drepType any
	pool     []byte
	expiry   int
	active   bool
}

var (
	bracketDRepA = []byte("drep-a-credential-28-bytes-a")
	bracketDRepB = []byte("drep-b-credential-28-bytes-b")
	bracketPool  = []byte("pool-key-hash-28-bytes-pad-p")
)

// seedWithdrawalScenario creates accounts that share a DRep, delegate to
// another, delegate to a predefined one, delegate to none, expire, use a
// script credential and are deregistered.
func seedWithdrawalScenario(t *testing.T, store *Store) []testWithdrawal {
	t.Helper()
	accounts := []withdrawalScenarioAccount{
		{drep: bracketDRepA, drepType: 0, pool: bracketPool, active: true},
		{
			drep:     bracketDRepA,
			drepType: 0,
			expiry:   7,
			pool:     bracketPool,
			active:   true,
		},
		{drep: bracketDRepB, drepType: 1, active: true},
		{drepType: int(models.DrepTypeAlwaysAbstain), active: true},
		{active: true},
		{tag: 1, drep: bracketDRepB, drepType: 1, active: true},
		{drep: bracketDRepA, drepType: 0},
	}
	keys := seedCreditedAccounts(t, store, len(accounts), "5000", true)
	withdrawals := make([]testWithdrawal, 0, len(accounts))
	credits := make([]models.AccountRewardCredit, 0, len(accounts))
	for i, account := range accounts {
		_, err := store.writeDB.Exec(
			`UPDATE account SET credential_tag = ?, drep = ?, drep_type = ?, pool = ?, expiration_epoch = ? WHERE staking_key = ?`,
			account.tag,
			account.drep,
			account.drepType,
			account.pool,
			account.expiry,
			keys[i],
		)
		require.NoError(t, err)
		credits = append(credits, models.AccountRewardCredit{
			CredentialTag: account.tag, StakingKey: keys[i],
			SourceHash: []byte("round-source"), Amount: 5_000_000, Slot: 2,
		})
		withdrawals = append(withdrawals, testWithdrawal{
			tag: account.tag, key: keys[i],
			amount: uint64(1_000_000 + 1000*i),
		})
	}
	// The zero withdrawal moves no balance.
	withdrawals[2].amount = 0
	txn := store.Transaction(context.Background())
	require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
	require.NoError(t, txn.Commit())
	// Unfolded reward outputs of an applied round give the DRep rows,
	// expiring ones included, a pending credit part.
	outputs := make([]*models.RewardAccountOutput, 0, len(accounts))
	for i, account := range accounts {
		if account.drep == nil {
			continue
		}
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey: keys[i], CredentialTag: account.tag,
			PoolKeyHash: bracketPool, RewardType: "member", Epoch: 5,
			Amount: types.Uint64(700 + i), Spendable: true,
			CapturedSlot: 250, BoundarySlot: 250,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 250}, nil,
	))
	for i, account := range accounts {
		if !account.active {
			_, err := store.writeDB.Exec(
				`UPDATE account SET active = FALSE WHERE staking_key = ?`,
				keys[i],
			)
			require.NoError(t, err)
		}
	}
	require.NoError(t, store.RebuildRewardLiveStake(99, nil))
	require.NoError(t, rebuildDRepVotingPower(store))
	return withdrawals
}

// withdrawalState renders the account state and every maintained total a
// withdrawal can move, without row ids or transaction hashes.
func withdrawalState(t *testing.T, store *Store) map[string][]string {
	t.Helper()
	queries := map[string]string{
		"account":                      `SELECT credential_tag, staking_key, reward, active FROM account ORDER BY staking_key`,
		"reward_live_stake":            `SELECT credential_tag, staking_key, utxo_stake, reward_stake, total_stake FROM reward_live_stake ORDER BY staking_key`,
		"drep_voting_power":            `SELECT drep_type, drep, power, missing FROM drep_voting_power ORDER BY drep_type, drep`,
		"drep_expiring_power":          `SELECT drep_type, drep, expiration_epoch, power, missing FROM drep_expiring_power ORDER BY drep_type, drep, expiration_epoch`,
		"drep_pending_credit":          `SELECT * FROM drep_pending_credit ORDER BY 1, 2, 3`,
		"drep_expiring_pending_credit": `SELECT * FROM drep_expiring_pending_credit ORDER BY 1, 2, 3, 4`,
		"pool_live_stake":              `SELECT * FROM pool_live_stake ORDER BY 1`,
		"pool_expiring_stake":          `SELECT * FROM pool_expiring_stake ORDER BY 1, 2`,
		"account_reward_delta":         `SELECT staking_key, amount, previous_reward, withdrawal FROM account_reward_delta ORDER BY staking_key, withdrawal`,
	}
	state := make(map[string][]string, len(queries))
	for name, query := range queries {
		rows, err := store.writeDB.Query(query)
		require.NoError(t, err, name)
		columns, err := rows.Columns()
		require.NoError(t, err, name)
		for rows.Next() {
			values := make([]any, len(columns))
			targets := make([]any, len(columns))
			for i := range values {
				targets[i] = &values[i]
			}
			require.NoError(t, rows.Scan(targets...), name)
			state[name] = append(state[name], fmt.Sprintf("%v", values))
		}
		require.NoError(t, rows.Err(), name)
		require.NoError(t, rows.Close(), name)
	}
	return state
}

// TestWithdrawalsMatchOnePerTransaction requires one transaction with every
// withdrawal of the scenario to leave the same balances and maintained totals
// as a transaction per withdrawal, when applied and when applied again.
func TestWithdrawalsMatchOnePerTransaction(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name              string
		historical, debit bool
	}{
		{name: "live", debit: true},
		{name: "historical", historical: true},
		{name: "historical debit", historical: true, debit: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			apply := func(t *testing.T, store *Store, txs []lcommon.Transaction) {
				t.Helper()
				txn := store.Transaction(context.Background())
				t.Cleanup(func() { _ = txn.Rollback() })
				acc := store.NewBatchAccumulator()
				defer acc.Reset()
				if mode.historical {
					acc.(*transactionBatchAccumulator).SetDebitWithdrawals(
						mode.debit,
					)
				}
				for i, tx := range txs {
					point := ocommon.Point{
						Slot: 300,
						Hash: bytesRepeat(0xE0, 32),
					}
					if mode.historical {
						require.NoError(
							t,
							store.SetTransactionBatchedHistorical(
								tx,
								point,
								uint32(i),
								nil,
								false,
								true,
								acc,
								txn,
								0,
							),
						)
					} else {
						require.NoError(t, store.SetTransaction(
							tx, point, uint32(i), nil, false, txn, 0,
						))
					}
				}
				if mode.historical {
					require.NoError(t, store.FlushBatch(acc, txn))
				}
				require.NoError(t, txn.Commit())
			}
			combined := newAPIModeSQLiteStore(t, nil)
			separate := newAPIModeSQLiteStore(t, nil)
			withdrawals := seedWithdrawalScenario(t, combined)
			seedWithdrawalScenario(t, separate)
			// A live withdrawal of a deregistered account is refused.
			if !mode.historical {
				withdrawals = withdrawals[:len(withdrawals)-1]
			}
			before := withdrawalState(t, combined)
			require.NotEmpty(t, before["drep_voting_power"])
			require.NotEmpty(t, before["drep_expiring_power"])
			require.NotEmpty(t, before["pool_expiring_stake"])
			require.NotEmpty(t, before["drep_pending_credit"])
			require.NotEmpty(t, before["drep_expiring_pending_credit"])

			whole := []lcommon.Transaction{
				withdrawalsTransaction(t, 0xF0, withdrawals...),
			}
			single := make([]lcommon.Transaction, 0, len(withdrawals))
			for i, w := range withdrawals {
				single = append(single, withdrawalsTransaction(t, byte(i+1), w))
			}
			for _, pass := range []string{"applied", "applied again"} {
				apply(t, combined, whole)
				apply(t, separate, single)
				got := withdrawalState(t, combined)
				require.Equal(t, withdrawalState(t, separate), got, pass)
				// A withdrawal moves no reward output, so the pending
				// credit both stores share must still be the seeded one.
				for _, table := range []string{
					"drep_pending_credit", "drep_expiring_pending_credit",
				} {
					require.Equal(
						t,
						before[table],
						got[table],
						"%s %s",
						pass,
						table,
					)
				}
				require.NoError(
					t,
					combined.CheckDRepVotingPower(context.Background()),
					pass,
				)
				if mode.debit {
					require.NotEqual(
						t,
						before["drep_voting_power"],
						got["drep_voting_power"],
						pass,
					)
				}
			}
			var deltas sql.NullInt64
			require.NoError(t, combined.writeDB.QueryRow(
				`SELECT COUNT(*) FROM account_reward_delta WHERE withdrawal = TRUE`,
			).Scan(&deltas))
			require.Positive(t, deltas.Int64)
		})
	}
}
