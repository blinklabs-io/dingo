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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func TestWithdrawalKeepsRunningUtxoStake(t *testing.T) {
	t.Parallel()
	for _, historical := range []bool{false, true} {
		for _, missing := range []bool{false, true} {
			t.Run(
				fmt.Sprintf("historical=%t/missing=%t", historical, missing),
				func(t *testing.T) {
					t.Parallel()
					store := newAPIModeSQLiteStore(t, nil)
					key := seedCreditedAccounts(t, store, 1, "5000", true)[0]
					creditAccounts(t, store, [][]byte{key}, 5_000_000)
					if missing {
						_, err := store.writeDB.Exec(
							`DELETE FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`,
							key,
						)
						require.NoError(t, err)
					}
					rewardAddr, err := lcommon.NewAddressFromParts(
						lcommon.AddressTypeNoneKey,
						lcommon.AddressNetworkTestnet,
						nil,
						key,
					)
					require.NoError(t, err)
					withdrawal := mockledger.NewTransactionBuilder()
					withdrawal.WithId(bytesRepeat(0xA7, 32))
					withdrawal.WithValid(true)
					withdrawal.WithWithdrawals(
						map[*lcommon.Address]uint64{&rewardAddr: 2_000_000},
					)
					point := ocommon.Point{
						Slot: 300,
						Hash: bytesRepeat(0xA8, 32),
					}
					apply := func(txn types.Txn) {
						before := store.sumCredentialUtxoStakeCalls.Load()
						if historical {
							acc := store.NewBatchAccumulator()
							defer acc.Reset()
							acc.(*transactionBatchAccumulator).SetDebitWithdrawals(
								true,
							)
							require.NoError(
								t,
								store.SetTransactionBatchedHistorical(
									withdrawal,
									point,
									0,
									nil,
									false,
									true,
									acc,
									txn,
									0,
								),
							)
							require.NoError(t, store.FlushBatch(acc, txn))
						} else {
							require.NoError(t, store.SetTransaction(withdrawal, point, 0, nil, false, txn, 0))
						}
						wantScans := int64(0)
						if missing {
							wantScans = 1
						}
						require.Equal(
							t,
							wantScans,
							store.sumCredentialUtxoStakeCalls.Load()-before,
						)
						db, ctx, err := store.dbFromTxn(txn)
						require.NoError(t, err)
						var got creditedStake
						require.NoError(
							t,
							db.QueryRowContext(ctx, `SELECT utxo_stake,reward_stake,total_stake FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`, key).
								Scan(&got.utxo, &got.reward, &got.total),
						)
						require.Equal(
							t,
							creditedStake{"5000", "3000000", "3005000"},
							got,
						)
					}
					txn := store.Transaction(t.Context())
					t.Cleanup(func() { _ = txn.Rollback() })
					apply(txn)
					require.NoError(t, txn.Rollback())
					var reward string
					require.NoError(
						t,
						store.writeDB.QueryRow(`SELECT reward FROM account WHERE credential_tag=0 AND staking_key=?`, key).
							Scan(&reward),
					)
					require.Equal(t, "5000000", reward)
					var claims int
					require.NoError(
						t,
						store.writeDB.QueryRow(`SELECT COUNT(*) FROM account_reward_delta WHERE withdrawal=TRUE`).
							Scan(&claims),
					)
					require.Zero(t, claims)
					txn = store.Transaction(t.Context())
					apply(txn)
					require.NoError(t, txn.Commit())
				},
			)
		}
	}
}

func TestHistoricalWithdrawalKeepsQueuedUtxoStake(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprint(missing), func(t *testing.T) {
			t.Parallel()
			store := newAPIModeSQLiteStore(t, nil)
			key := seedCreditedAccounts(t, store, 1, "5000", true)[0]
			creditAccounts(t, store, [][]byte{key}, 5_000_000)
			if missing {
				_, err := store.writeDB.Exec(
					`DELETE FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`,
					key,
				)
				require.NoError(t, err)
			}
			addr, err := lcommon.NewAddressFromParts(
				lcommon.AddressTypeKeyKey,
				lcommon.AddressNetworkTestnet,
				bytesRepeat(0xA9, 28),
				key,
			)
			require.NoError(t, err)
			out, err := mockledger.NewTransactionOutputBuilder().
				WithAddress(addr.String()).
				WithLovelace(700).
				Build()
			require.NoError(t, err)
			input, err := mockledger.NewTransactionInputBuilder().
				WithTxId([]byte(fmt.Sprintf("%032d", 1))).
				WithIndex(0).
				Build()
			require.NoError(t, err)
			change := mockledger.NewTransactionBuilder()
			change.WithId(bytesRepeat(0xAA, 32))
			change.WithValid(true)
			change.WithInputs(input)
			change.WithOutputs(out)
			rewardAddr, err := lcommon.NewAddressFromParts(
				lcommon.AddressTypeNoneKey,
				lcommon.AddressNetworkTestnet,
				nil,
				key,
			)
			require.NoError(t, err)
			withdrawal := mockledger.NewTransactionBuilder()
			withdrawal.WithId(bytesRepeat(0xAB, 32))
			withdrawal.WithValid(true)
			withdrawal.WithWithdrawals(
				map[*lcommon.Address]uint64{&rewardAddr: 2_000_000},
			)
			txn := store.Transaction(context.Background())
			t.Cleanup(func() { _ = txn.Rollback() })
			acc := store.NewBatchAccumulator()
			defer acc.Reset()
			acc.(*transactionBatchAccumulator).SetDebitWithdrawals(true)
			point := ocommon.Point{Slot: 300, Hash: bytesRepeat(0xAC, 32)}
			before := store.sumCredentialUtxoStakeCalls.Load()
			require.NoError(
				t,
				store.SetTransactionBatchedHistorical(
					change,
					point,
					0,
					nil,
					false,
					true,
					acc,
					txn,
					0,
				),
			)
			require.NoError(
				t,
				store.SetTransactionBatchedHistorical(
					withdrawal,
					point,
					1,
					nil,
					false,
					true,
					acc,
					txn,
					0,
				),
			)
			require.NoError(t, store.FlushBatch(acc, txn))
			require.NoError(t, txn.Commit())
			wantScans := int64(0)
			if missing {
				wantScans = 1
			}
			require.Equal(
				t,
				wantScans,
				store.sumCredentialUtxoStakeCalls.Load()-before,
			)
			require.Equal(
				t,
				creditedStake{"700", "3000000", "3000700"},
				liveStakeOf(t, store, key),
			)
		})
	}
}

func TestPriorLiveStakeReadsEndedOverlayStake(t *testing.T) {
	t.Parallel()
	store, txn, acc, _, transactions := openRetainedStakeWindow(t, 2, true)
	key := bytesRepeat(0x41, 28)
	raw := txn.(*sqlTxn).tx
	var prior string
	require.NoError(
		t,
		raw.QueryRowContext(t.Context(), `SELECT utxo_stake FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`, key).
			Scan(&prior),
	)
	require.Equal(t, "1000000", prior)
	require.NoError(
		t,
		applyRetainedStakeTransaction(store, txn, acc, transactions[0], 0),
	)
	require.NoError(t, store.FlushBatchStakeDeltas(acc, txn))
	overlay := acc.(*transactionBatchAccumulator).overlay
	require.NotEmpty(t, overlay.segments)
	require.Zero(t, overlay.stats.BarrierFlushes)
	require.NoError(
		t,
		raw.QueryRowContext(t.Context(), `SELECT utxo_stake FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`, key).
			Scan(&prior),
	)
	require.Equal(t, "1000000", prior, "the ended segment must still be queued")
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	stored, err := store.priorLiveStake(
		ctx,
		db,
		models.NewStakeCredentialRef(0, key),
	)
	require.NoError(t, err)
	require.True(t, stored.hasTotal)
	require.Zero(t, stored.utxo)
	require.Positive(t, overlay.stats.BarrierFlushes)
	var got creditedStake
	require.NoError(
		t,
		raw.QueryRowContext(t.Context(), `SELECT utxo_stake,reward_stake,total_stake FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`, key).
			Scan(&got.utxo, &got.reward, &got.total),
	)
	require.Equal(t, creditedStake{"0", "5", "5"}, got)
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	require.Equal(t, got, liveStakeOf(t, store, key))
}

func TestApplyAccountRewardWithdrawalKeepsRunningUtxoStake(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing=%t", missing), func(t *testing.T) {
			t.Parallel()
			store := newAPIModeSQLiteStore(t, nil)
			key := seedCreditedAccounts(t, store, 1, "5000", true)[0]
			creditAccounts(t, store, [][]byte{key}, 5_000_000)
			if missing {
				_, err := store.writeDB.Exec(
					`DELETE FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`,
					key,
				)
				require.NoError(t, err)
			}

			before := store.sumCredentialUtxoStakeCalls.Load()
			require.NoError(t, store.ApplyAccountRewardWithdrawal(
				0, key, 2_000_000, 300, bytesRepeat(0xA9, 32), nil,
			))

			// A stored running total makes the withdrawal scan nothing; a
			// missing one is rebuilt with a single scan.
			wantScans := int64(0)
			if missing {
				wantScans = 1
			}
			require.Equal(
				t, wantScans, store.sumCredentialUtxoStakeCalls.Load()-before,
			)
			var got creditedStake
			require.NoError(t, store.writeDB.QueryRow(
				`SELECT utxo_stake,reward_stake,total_stake FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`,
				key,
			).Scan(&got.utxo, &got.reward, &got.total))
			require.Equal(t, creditedStake{"5000", "0", "5000"}, got)
		})
	}
}

func TestAccountRewardWithdrawalKeepsPendingUtxoStake(t *testing.T) {
	t.Parallel()
	for _, pending := range []bool{false, true} {
		for _, missing := range []bool{false, true} {
			t.Run(
				fmt.Sprintf("pending=%t/missing=%t", pending, missing),
				func(t *testing.T) {
					t.Parallel()
					store := newAPIModeSQLiteStore(t, nil)
					key := seedCreditedAccounts(t, store, 1, "5000", true)[0]
					creditAccounts(t, store, [][]byte{key}, 5_000_000)
					if missing {
						_, err := store.writeDB.Exec(
							`DELETE FROM reward_live_stake WHERE credential_tag=0 AND staking_key=?`,
							key,
						)
						require.NoError(t, err)
					}
					var txn types.Txn
					var acc types.MetadataBatchAccumulator
					wantStake := "5000"
					if pending {
						txn = store.Transaction(t.Context())
						t.Cleanup(func() { _ = txn.Rollback() })
						acc = store.NewBatchAccumulator()
						t.Cleanup(acc.Reset)
						addr, err := lcommon.NewAddressFromParts(
							lcommon.AddressTypeKeyKey,
							lcommon.AddressNetworkTestnet,
							bytesRepeat(0xA9, 28),
							key,
						)
						require.NoError(t, err)
						output, err := mockledger.NewTransactionOutputBuilder().
							WithAddress(addr.String()).
							WithLovelace(700).
							Build()
						require.NoError(t, err)
						input, err := mockledger.NewTransactionInputBuilder().
							WithTxId([]byte(fmt.Sprintf("%032d", 1))).
							WithIndex(0).
							Build()
						require.NoError(t, err)
						change := mockledger.NewTransactionBuilder()
						change.WithId(bytesRepeat(0xB1, 32))
						change.WithValid(true)
						change.WithInputs(input)
						change.WithOutputs(output)
						point := ocommon.Point{
							Slot: 300,
							Hash: bytesRepeat(0xB2, 32),
						}
						require.NoError(
							t,
							store.SetTransactionBatchedHistorical(
								change,
								point,
								0,
								nil,
								false,
								true,
								acc,
								txn,
								0,
							),
						)
						wantStake = "700"
					}
					before := store.sumCredentialUtxoStakeCalls.Load()
					require.NoError(
						t,
						store.ApplyAccountRewardWithdrawal(
							0,
							key,
							5_000_000,
							300,
							bytesRepeat(0xB3, 32),
							txn,
						),
					)
					if pending {
						require.NoError(t, store.FlushBatch(acc, txn))
						require.NoError(t, txn.Commit())
					}
					wantScans := int64(0)
					if missing {
						wantScans = 1
					}
					require.Equal(
						t,
						wantScans,
						store.sumCredentialUtxoStakeCalls.Load()-before,
					)
					require.Equal(
						t,
						creditedStake{wantStake, "0", wantStake},
						liveStakeOf(t, store, key),
					)
				},
			)
		}
	}
}
