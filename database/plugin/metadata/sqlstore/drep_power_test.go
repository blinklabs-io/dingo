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
	"github.com/stretchr/testify/require"
)

func powerKey(n int) []byte {
	return []byte(fmt.Sprintf("stake-key-%02d-28-bytes-padding", n))
}

// TestDRepVotingPowerMaintainedMatchesDefinition drives delegation,
// re-delegation, deregistration, reward credits and withdrawals, UTxO stake
// moves, a rollback and a rebuild through the store's writers, and requires
// drep_voting_power to equal the per-delegator sums after every step.
func TestDRepVotingPowerMaintainedMatchesDefinition(t *testing.T) {
	t.Parallel()
	testDRepVotingPowerScenario(t, newMigratedSQLiteStore(t))
}

func testDRepVotingPowerScenario(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	drepA := []byte("drep-a-credential-28-bytes-aaaa")
	drepB := []byte("drep-b-credential-28-bytes-bbbb")
	check := func(step string) {
		t.Helper()
		require.NoError(t, store.CheckDRepVotingPower(ctx), step)
		// A matching empty table would pass the comparison vacuously.
	}
	stakeDelta := func(n int, delta int64, slot uint64) {
		t.Helper()
		ref := models.NewStakeCredentialRef(0, powerKey(n))
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(ctx, db, ref, slot, delta)
			}))
	}
	delegate := func(n int, active bool, drep []byte, drepType uint64, slot uint64) {
		t.Helper()
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(n), slot,
					certificateAccountState{active: active, drep: drep, drepType: drepType})
			}))
		// The rollback derives an account's state from the certificate
		// history, so record the certificate as the writer would.
		registration := "stake_registration"
		if !active {
			registration = "stake_deregistration"
		}
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO `+registration+` (staking_key, credential_tag, added_slot) VALUES (?, 0, ?)`),
			powerKey(n), slot)
		require.NoError(t, err)
		if active {
			_, err = store.writeDB.Exec(
				store.dialect.Rebind(`INSERT INTO vote_delegation (staking_key, credential_tag, drep, drep_type, added_slot) VALUES (?, 0, ?, ?, ?)`),
				powerKey(n), drep, drepType, slot)
			require.NoError(t, err)
		}
	}
	account := func(n int) *models.Account {
		t.Helper()
		got, err := store.GetAccountByCredential(0, powerKey(n), true, nil)
		require.NoError(t, err)
		require.NotNil(t, got)
		return got
	}
	power := func() map[drepPowerKey]drepPowerDelta {
		t.Helper()
		rows, err := store.writeDB.Query(`SELECT drep_type, drep, power, missing FROM drep_voting_power`)
		require.NoError(t, err)
		defer rows.Close()
		out := map[drepPowerKey]drepPowerDelta{}
		for rows.Next() {
			var k drepPowerKey
			var drep []byte
			var d drepPowerDelta
			require.NoError(t, rows.Scan(&k.typ, &drep, &d.power, &d.missing))
			k.drep = string(drep)
			out[k] = d
		}
		require.NoError(t, rows.Err())
		return out
	}

	check("empty")
	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: drepA, DrepType: 0, Active: true, Reward: 5},
		{StakingKey: powerKey(2), Drep: drepA, DrepType: 0, Active: true, Reward: 7},
		{StakingKey: powerKey(3), Drep: drepB, DrepType: 1, Active: true, Reward: 11},
		{StakingKey: powerKey(4), DrepType: models.DrepTypeAlwaysAbstain, Active: true, Reward: 13},
		{StakingKey: powerKey(5), DrepType: models.DrepTypeAlwaysNoConfidence, Active: true, Reward: 17},
		{StakingKey: powerKey(6), Active: true, Reward: 19},
		{StakingKey: powerKey(7), Drep: drepB, DrepType: 1, Active: false, Reward: 23},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	check("accounts created")
	require.Equal(t, drepPowerDelta{power: 5 + 7}, power()[drepPowerKey{typ: 0, drep: string(drepA)}])

	for n := 1; n <= 6; n++ {
		stakeDelta(n, int64(1000*n), uint64(20+n))
	}
	check("utxo stake gained")
	require.Equal(t, drepPowerDelta{power: 12 + 1000 + 2000}, power()[drepPowerKey{typ: 0, drep: string(drepA)}])
	stakeDelta(2, -500, 30)
	check("utxo stake spent")

	delegate(1, true, drepB, 0, 31)
	check("re-delegated to another drep")
	delegate(2, true, nil, models.DrepTypeAlwaysNoConfidence, 32)
	check("re-delegated to a predefined drep")
	delegate(4, false, nil, models.DrepTypeAlwaysAbstain, 33)
	check("deregistered")
	delegate(4, true, drepA, 1, 34)
	check("re-registered and delegated")

	require.NoError(t, store.AddAccountRewardByCredential(0, powerKey(3), 100, 40, []byte("credit-a"), nil))
	check("reward credited")
	require.NoError(t, store.AddAccountRewardsByCredential([]models.AccountRewardCredit{
		{CredentialTag: 0, StakingKey: powerKey(1), Amount: 9, Slot: 41, SourceHash: []byte("credit-b")},
		{CredentialTag: 0, StakingKey: powerKey(5), Amount: 4, Slot: 41, SourceHash: []byte("credit-b")},
		{CredentialTag: 0, StakingKey: powerKey(6), Amount: 3, Slot: 41, SourceHash: []byte("credit-b")},
	}, nil))
	check("reward batch credited")
	require.NoError(t, store.ApplyAccountRewardWithdrawal(0, powerKey(3), 111, 42, []byte("withdraw-a"), nil))
	check("reward withdrawn")

	require.NoError(t, store.DeactivateAccounts(nil, []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, powerKey(5)),
	}, 43))
	check("accounts deactivated")

	require.NoError(t, store.DeleteAccountRewardsAfterSlot(40, nil))
	check("reward rollback")
	require.True(t, account(4).Active)
	require.Equal(t, drepA, account(4).Drep)
	require.NoError(t, store.RestoreAccountStateAtSlot(33, nil))
	check("account rollback")
	// Account 4 was re-registered and delegated after slot 33, so the
	// rollback returns it to its slot-33 deregistered state.
	require.False(t, account(4).Active)
	require.Equal(t, drepB, account(1).Drep)
	require.NoError(t, store.RebuildRewardLiveStake(99, nil))
	check("live stake rebuilt")
}

// TestDRepVotingPowerReadsMaintainedTotals requires the ungated voting-power
// read to answer from drep_voting_power rather than the delegators' rows.
func TestDRepVotingPowerReadsMaintainedTotals(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: powerKey(1), Drep: drep, DrepType: 0, Active: true, Reward: 5,
	}))
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: powerKey(2), DrepType: models.DrepTypeAlwaysAbstain, Active: true, Reward: 3,
	}))
	for n, amount := range map[int]int64{1: 100, 2: 40} {
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(ctx, db,
					models.NewStakeCredentialRef(0, powerKey(n)), 5, amount)
			}))
	}
	ref := models.NewStakeCredentialRef(0, drep)
	got, err := store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(105), got[ref.MapKey()])
	byType, err := store.GetDRepVotingPowerByType([]uint64{models.DrepTypeAlwaysAbstain}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(43), byType[models.DrepTypeAlwaysAbstain])

	// Only the maintained row is changed: an answer that follows it came
	// from the table, not from re-summing the delegators.
	_, err = store.writeDB.Exec(`UPDATE drep_voting_power SET power = power + 7 WHERE drep_type IN (0, 2)`)
	require.NoError(t, err)
	got, err = store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(112), got[ref.MapKey()])
	byType, err = store.GetDRepVotingPowerByType([]uint64{models.DrepTypeAlwaysAbstain}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(50), byType[models.DrepTypeAlwaysAbstain])
	_, err = store.writeDB.Exec(`UPDATE drep_voting_power SET power = power - 7 WHERE drep_type IN (0, 2)`)
	require.NoError(t, err)

	// A delegator without a live stake row makes its DRep incomplete: the
	// UTxO-scanning fallback answers (no utxo rows here, so reward only).
	_, err = store.writeDB.Exec(store.dialect.Rebind(`DELETE FROM reward_live_stake WHERE staking_key = ?`), powerKey(1))
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`UPDATE drep_voting_power SET missing = 1 WHERE drep_type = 0`)
	require.NoError(t, err)
	got, err = store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(5), got[ref.MapKey()])
}

// TestWithdrawalKeepsDRepVotingPower applies a transaction's reward
// withdrawal against a delegated account and requires the DRep's total to
// follow the debited balance.
func TestWithdrawalKeepsDRepVotingPower(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	ctx := context.Background()
	txn := store.Transaction(ctx)
	t.Cleanup(func() { _ = txn.Rollback() })
	reg, regPoint := withdrawalDebitRegistration(t)
	require.NoError(t, store.SetTransaction(
		reg, regPoint, 0, map[int]uint64{0: 2_000_000}, false, txn, 0,
	))
	require.NoError(t, store.AddAccountRewardsByCredential(
		[]models.AccountRewardCredit{{
			StakingKey: withdrawalDebitStakeKey.Bytes(),
			SourceHash: []byte{0x77},
			Amount:     5_000_000,
			Slot:       200,
		}}, txn,
	))
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	require.NoError(t, store.withWriteTransaction(txn,
		func(db queryer, ctx context.Context) error {
			return store.updateCertificateAccount(ctx, db, 0,
				withdrawalDebitStakeKey.Bytes(), 250,
				certificateAccountState{active: true, drep: drep, drepType: 0})
		}))
	tx, point := withdrawalDebitWithdrawal(t, 2_000_000)
	require.NoError(t, store.SetTransaction(tx, point, 0, nil, false, txn, 0))
	require.NoError(t, txn.Commit())

	ref := models.NewStakeCredentialRef(0, drep)
	got, err := store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3_000_000), got[ref.MapKey()])
	require.NoError(t, store.CheckDRepVotingPower(ctx))
}

// TestRewardCreditSetKeepsDRepVotingPower credits delegated accounts through
// the set-based path, including rows of an older calculation version, and
// requires the DRep totals to follow.
func TestRewardCreditSetKeepsDRepVotingPower(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := seedMixedCreditAccounts(t, store, 40)
	ctx := context.Background()
	drepA := []byte("drep-a-credential-28-bytes-aaaa")
	drepB := []byte("drep-b-credential-28-bytes-bbbb")
	for i, key := range keys {
		drep, drepType := drepA, 0
		switch i % 3 {
		case 1:
			drep, drepType = drepB, 1
		case 2:
			drep, drepType = nil, int(models.DrepTypeAlwaysAbstain)
		}
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`UPDATE account SET drep = ?, drep_type = ? WHERE staking_key = ?`),
			drep, drepType, key)
		require.NoError(t, err)
		if i%5 == 0 {
			_, err = store.writeDB.Exec(
				store.dialect.Rebind(`UPDATE reward_live_stake SET calculation_version = 0 WHERE staking_key = ?`), key)
			require.NoError(t, err)
		}
	}
	require.NoError(t, rebuildDRepVotingPower(store))
	require.NoError(t, store.CheckDRepVotingPower(ctx))

	credits := make([]models.AccountRewardCredit, 0, len(keys))
	for i, key := range keys {
		credits = append(credits, models.AccountRewardCredit{
			StakingKey: key, SourceHash: []byte("round"),
			Amount: uint64(100 + i), Slot: 5,
		})
	}
	txn := store.Transaction(ctx)
	require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
	require.NoError(t, txn.Commit())
	require.NoError(t, store.CheckDRepVotingPower(ctx))
}
