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

// A DRep is in the voting power maps exactly when a counted account delegates
// to it: at 0 when its delegators hold nothing, and absent once its last
// delegator leaves although drep_voting_power keeps its row at 0.
func TestDRepVotingPowerPresenceFollowsDelegators(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drepA := []byte("drep-a-credential-28-bytes-aaaa")
	drepB := []byte("drep-b-credential-28-bytes-bbbb")
	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: drepA, Active: true, Reward: 5},
		{StakingKey: powerKey(2), Drep: drepB, Active: true},
		{StakingKey: powerKey(3), DrepType: models.DrepTypeAlwaysAbstain, Active: true},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.updateCertificateAccount(ctx, db, 0, powerKey(1), 20,
				certificateAccountState{
					active:   true,
					drepType: models.DrepTypeAlwaysNoConfidence,
				})
		}))
	var lingering int64
	require.NoError(t, store.writeDB.QueryRow(
		store.dialect.Rebind(`SELECT COUNT(*) FROM drep_voting_power WHERE drep_type = 0 AND drep = ?`),
		drepA,
	).Scan(&lingering))
	require.Equal(t, int64(1), lingering, "fixture must leave drep A's row at zero")

	refA := models.NewStakeCredentialRef(0, drepA)
	refB := models.NewStakeCredentialRef(0, drepB)
	byCredential, err := store.GetDRepVotingPowerBatch(
		[]models.StakeCredentialRef{refA, refB}, 0, nil,
	)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{refB.MapKey(): 0}, byCredential)

	byType, err := store.GetDRepVotingPowerByType([]uint64{
		models.DrepTypeAlwaysAbstain, models.DrepTypeAlwaysNoConfidence,
	}, 0, nil)
	require.NoError(t, err)
	require.Equal(t, map[uint64]uint64{
		models.DrepTypeAlwaysAbstain:      0,
		models.DrepTypeAlwaysNoConfidence: 5,
	}, byType)
}

type delegatedReadQueryer struct {
	queryer
	args [][]any
}

func (q *delegatedReadQueryer) QueryContext(
	ctx context.Context,
	query string,
	args ...any,
) (*sql.Rows, error) {
	if strings.Contains(query, "SELECT DISTINCT drep_type, drep FROM account") {
		q.args = append(q.args, args)
	}
	return q.queryer.QueryContext(ctx, query, args...)
}

// Only a DRep at zero power needs the delegator read: positive power already
// proves a counted delegator, and the read visits every delegator of each DRep
// it names.
func TestDRepPresenceReadsOnlyZeroPowerDReps(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	staked := []byte("drep-s-credential-28-bytes-ssss")
	unstaked := []byte("drep-u-credential-28-bytes-uuuu")
	idle := []byte("drep-i-credential-28-bytes-iiii")
	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: staked, Active: true, Reward: 5},
		{StakingKey: powerKey(2), Drep: unstaked, Active: true},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	keyOf := func(drep []byte) string {
		return models.NewStakeCredentialRef(0, drep).MapKey()
	}
	candidates := map[string]any{
		keyOf(staked):   staked,
		keyOf(unstaked): unstaked,
		keyOf(idle):     idle,
	}
	db := &delegatedReadQueryer{queryer: store.instrumentedQueryer(store.readDB)}

	ret := map[string]uint64{keyOf(staked): 5}
	require.NoError(t, keepDelegatedZeroPower(
		store, context.Background(), db, ret, candidates, "drep", 0,
	))
	require.Equal(t, map[string]uint64{
		keyOf(staked):   5,
		keyOf(unstaked): 0,
	}, ret)
	require.Len(t, db.args, 1)
	require.ElementsMatch(t, []any{unstaked, idle}, db.args[0])

	db.args = nil
	ret = map[string]uint64{keyOf(staked): 5}
	require.NoError(t, keepDelegatedZeroPower(
		store, context.Background(), db, ret,
		map[string]any{keyOf(staked): staked}, "drep", 0,
	))
	require.Equal(t, map[string]uint64{keyOf(staked): 5}, ret)
	require.Empty(t, db.args)
}
