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
	"regexp"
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

// Power alone never makes a DRep present: a drep_voting_power row left at a
// positive power with no counted delegator, or one whose only delegator is
// expired under expiryEpoch, is absent from both maps.
func TestDRepVotingPowerOmitsPowerWithoutCountedDelegator(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	ghost := []byte("drep-g-credential-28-bytes-gggg")
	lapsed := []byte("drep-l-credential-28-bytes-llll")
	live := []byte("drep-v-credential-28-bytes-vvvv")
	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: live, Active: true, Reward: 5},
		{StakingKey: powerKey(2), Drep: lapsed, Active: true, ExpirationEpoch: 3},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	for _, row := range []struct {
		drepType uint64
		drep     []byte
	}{
		{0, ghost},
		{0, lapsed},
		{models.DrepTypeAlwaysNoConfidence, []byte{}},
	} {
		_, err := store.writeDB.Exec(`INSERT INTO drep_voting_power
  (drep_type, drep, power, missing) VALUES (?, ?, 7, 0)
  ON CONFLICT (drep_type, drep) DO UPDATE SET power = 7`,
			row.drepType, row.drep)
		require.NoError(t, err)
	}

	refGhost := models.NewStakeCredentialRef(0, ghost)
	refLapsed := models.NewStakeCredentialRef(0, lapsed)
	refLive := models.NewStakeCredentialRef(0, live)
	refs := []models.StakeCredentialRef{refGhost, refLapsed, refLive}
	byCredential, err := store.GetDRepVotingPowerBatch(refs, 0, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{
		refLapsed.MapKey(): 7,
		refLive.MapKey():   5,
	}, byCredential)
	byCredential, err = store.GetDRepVotingPowerBatch(refs, 4, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{refLive.MapKey(): 5}, byCredential)

	byType, err := store.GetDRepVotingPowerByType([]uint64{
		models.DrepTypeAlwaysAbstain, models.DrepTypeAlwaysNoConfidence,
	}, 0, nil)
	require.NoError(t, err)
	require.Empty(t, byType)
}

type presenceProbeQueryer struct {
	queryer
	statements []string
	args       [][]any
}

func (q *presenceProbeQueryer) QueryContext(
	ctx context.Context,
	query string,
	args ...any,
) (*sql.Rows, error) {
	q.statements = append(q.statements, query)
	q.args = append(q.args, args)
	return q.queryer.QueryContext(ctx, query, args...)
}

// TestDRepPresenceSeeksOneDelegatorPerDRep explains, with the values bound,
// every presence probe on a store with many delegators per DRep. Presence
// needs one counted delegator, so each DRep must be a LIMIT 1 seek through an
// account index; a plan that scans account, or one read over the DReps' full
// delegator sets, reads every delegating account for a tally over all DReps.
func TestDRepPresenceSeeksOneDelegatorPerDRep(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	target := bytesRepeat(0xab, 28)
	seedDRepVotingPowerFixture(t, store, target)
	credentials := map[string]drepPresenceProbe{
		"key":    {drepType: 0, drep: target},
		"script": {drepType: 1, drep: target},
		"absent": {drepType: 0, drep: bytesRepeat(0xcd, 28)},
	}
	types := map[uint64]drepPresenceProbe{
		models.DrepTypeAlwaysAbstain:      {drepType: 2},
		models.DrepTypeAlwaysNoConfidence: {drepType: 3},
	}
	for _, expiryEpoch := range []uint64{0, 6} {
		db := &presenceProbeQueryer{queryer: store.readDB}
		byCredential := map[string]uint64{"absent": 9}
		require.NoError(t, keepDelegatedDReps(
			store, t.Context(), db, byCredential, credentials, expiryEpoch,
		))
		require.Equal(t, map[string]uint64{"key": 0, "script": 0}, byCredential)
		byType := map[uint64]uint64{}
		require.NoError(t, keepDelegatedDReps(
			store, t.Context(), db, byType, types, expiryEpoch,
		))
		require.Equal(t, map[uint64]uint64{
			models.DrepTypeAlwaysAbstain:      0,
			models.DrepTypeAlwaysNoConfidence: 0,
		}, byType)
		require.Len(t, db.statements, 2)
		for i, statement := range db.statements {
			plan := queryPlan(t, store.writeDB, statement, db.args[i]...)
			require.NotRegexp(t, `(?m)^SCAN account\b`, plan,
				"statement: %s", statement)
			searches := regexp.MustCompile(
				`(?m)^SEARCH account USING (COVERING )?INDEX `+
					`idx_account_drep(_type)?_active_staking_key \(drep(_type)?=\? AND active=\?\)$`,
			).FindAllString(plan, -1)
			probes := strings.Count(statement, "LIMIT 1)")
			require.Len(t, searches, probes, "plan: %s", plan)
			if i == 0 {
				require.Equal(t, len(credentials), probes)
			} else {
				require.Equal(t, len(types), probes)
			}
		}
	}
}
