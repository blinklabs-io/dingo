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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// TestPoolLiveStakeFundedAndDirtyFollowWriters drives stake moves,
// delegation, deregistration and reward credits, single and batched, and
// requires pool_live_stake, funded included, to equal the sums over
// reward_live_stake after every step, and exactly the credentials whose change
// moves a pool's live share to be in reward_stake_dirty. A change to an
// undelegated credential's stake is not marked, since it affects no pool.
func TestPoolLiveStakeFundedAndDirtyFollowWriters(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	poolA := []byte("pool-a-key-hash-28-bytes-aaaaaa")
	poolB := []byte("pool-b-key-hash-28-bytes-bbbbbb")
	dirty := func() map[string]bool {
		t.Helper()
		rows, err := store.writeDB.Query(
			`SELECT credential_tag, staking_key FROM reward_stake_dirty`)
		require.NoError(t, err)
		defer rows.Close()
		out := map[string]bool{}
		for rows.Next() {
			var tag int64
			var key []byte
			require.NoError(t, rows.Scan(&tag, &key))
			out[models.NewStakeCredentialRef(uint8(tag), key).MapKey()] = true
		}
		require.NoError(t, rows.Err())
		return out
	}
	clearDirty := func() {
		t.Helper()
		_, err := store.writeDB.Exec(`DELETE FROM reward_stake_dirty`)
		require.NoError(t, err)
	}
	key := func(n int) string {
		return models.NewStakeCredentialRef(0, powerKey(n)).MapKey()
	}
	// step runs fn and requires exactly want to have been marked dirty.
	step := func(name string, want []int, fn func()) {
		t.Helper()
		clearDirty()
		fn()
		requirePoolLiveStakeMatchesRows(t, store)
		expected := map[string]bool{}
		for _, n := range want {
			expected[key(n)] = true
		}
		require.Equal(t, expected, dirty(), name)
	}
	stakeDelta := func(n int, delta int64, slot uint64) {
		t.Helper()
		ref := models.NewStakeCredentialRef(0, powerKey(n))
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(ctx, db, ref, slot, delta)
			}))
	}

	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Pool: poolA, Active: true, Reward: 5},
		{StakingKey: powerKey(2), Pool: poolA, Active: true, Reward: 0},
		{StakingKey: powerKey(3), Pool: poolB, Active: true, Reward: 0},
		{StakingKey: powerKey(4), Active: true, Reward: 13},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	requirePoolLiveStakeMatchesRows(t, store)

	step("a delegated credential gains stake", []int{2}, func() {
		stakeDelta(2, 1000, 20)
	})
	step("a stake move that changes no row", nil, func() {
		stakeDelta(2, 0, 21)
	})
	step("an undelegated credential gains stake", nil, func() {
		stakeDelta(4, 1000, 22)
	})
	step("a delegated credential spends its stake", []int{2}, func() {
		stakeDelta(2, -1000, 23)
	})
	step("a credit funds an unfunded delegator", []int{3}, func() {
		require.NoError(t, store.AddAccountRewardByCredential(
			0, powerKey(3), 100, 30, []byte("credit-a"), nil))
	})
	step("a credit batch", []int{1, 3}, func() {
		require.NoError(t, store.AddAccountRewardsByCredential(
			[]models.AccountRewardCredit{
				{CredentialTag: 0, StakingKey: powerKey(1), Amount: 9, Slot: 31, SourceHash: []byte("credit-b")},
				{CredentialTag: 0, StakingKey: powerKey(3), Amount: 4, Slot: 31, SourceHash: []byte("credit-b")},
			}, nil))
	})
	step("a delegation move", []int{1}, func() {
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(1), 40,
					certificateAccountState{active: true, pool: poolB})
			}))
		stakeDelta(1, 0, 40)
	})
	step("a deregistration", []int{3}, func() {
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(3), 41,
					certificateAccountState{active: false, pool: poolB})
			}))
		stakeDelta(3, 0, 41)
	})
}
