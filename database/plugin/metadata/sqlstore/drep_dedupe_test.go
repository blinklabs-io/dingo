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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// smallLimitDialect shrinks the parameter limit so chunked statements split
// after a few values.
type smallLimitDialect struct {
	Dialect
	limit int
}

func (d smallLimitDialect) ParameterLimit() int { return d.limit }

// A DRep or type listed more than once must not be totalled once per chunk
// the repeats land in.
func TestDRepVotingPowerIgnoresRepeatedInputsAcrossChunks(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	store.dialect = smallLimitDialect{Dialect: store.dialect, limit: 2}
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
	got, err := store.GetDRepVotingPowerBatch(
		[]models.StakeCredentialRef{ref, ref, ref, ref, ref}, 0, nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(105), got[ref.MapKey()])
	byType, err := store.GetDRepVotingPowerByType(
		[]uint64{
			models.DrepTypeAlwaysAbstain,
			models.DrepTypeAlwaysAbstain,
			models.DrepTypeAlwaysAbstain,
		}, 0, nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(43), byType[models.DrepTypeAlwaysAbstain])
}

// A credential listed twice to DeactivateAccounts must have its contribution
// removed once.
func TestDeactivateAccountsRepeatedCredentialKeepsDRepPower(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	for n := 1; n <= 2; n++ {
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: powerKey(n), Drep: drep, DrepType: 0, Active: true,
			Reward: types.Uint64(10 * n), //nolint:gosec // small test value
		}))
	}
	ref := models.NewStakeCredentialRef(0, powerKey(1))
	require.NoError(t, store.DeactivateAccounts(
		nil, []models.StakeCredentialRef{ref, ref}, 50,
	))
	require.NoError(t, store.CheckDRepVotingPower(context.Background()))
}

// Reading contributions in chunks of one credential gives the answer of one
// read of all of them, including the pool split of the delegators that have an
// expiration, across credential tags and with absent credentials.
func TestReadAccountPowersChunksMatchSingleRead(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	pool := bytes.Repeat([]byte{0x71}, 28)
	var refs []models.StakeCredentialRef
	for n := 1; n <= 6; n++ {
		tag := uint8(n % 2) //nolint:gosec // 0 or 1
		ref := models.NewStakeCredentialRef(tag, powerKey(n))
		refs = append(refs, ref)
		if n == 6 {
			continue
		}
		slot := uint64(100 + n)
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			CredentialTag: tag, StakingKey: powerKey(n), Pool: pool,
			Drep: drep, DrepType: 0, Active: true, Reward: types.Uint64(n),
			AddedSlot: slot, ExpirationEpoch: uint64(3 + n%2), //nolint:gosec // small
		}))
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO stake_registration (staking_key, credential_tag, added_slot) VALUES (?, ?, ?)`),
			powerKey(n), tag, slot)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO stake_delegation (staking_key, credential_tag, pool_key_hash, added_slot) VALUES (?, ?, ?, ?)`),
			powerKey(n), tag, pool, slot)
		require.NoError(t, err)
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(
					ctx, db, ref, slot+10, int64(100*n),
				)
			}))
	}
	ctx := context.Background()
	whole, wholeSplits, err := store.drepPower().readAccountPowers(ctx, store.writeDB, refs)
	require.NoError(t, err)
	require.Len(t, whole, 5)
	require.NotEmpty(t, wholeSplits, "the pool split must have rows to compare")
	chunked, chunkedSplits, err := drepPowerOps{
		dialect: smallLimitDialect{Dialect: store.dialect, limit: 3},
	}.readAccountPowers(ctx, store.writeDB, refs)
	require.NoError(t, err)
	require.Equal(t, whole, chunked)
	require.Equal(t, wholeSplits, chunkedSplits)
}
