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
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// claimDRepSeed is a claim fixture: accounts 1 to 4 are delegated to a
// key-hash DRep, to the same DRep with an expiration epoch, to always
// abstain, and to none; each has an unfolded credit in epochs 5 to 7 and the
// rounds of epochs 5 and 6 are credited.
type claimDRepSeed struct {
	amount func(account int, epoch uint64) uint64
}

var claimDRepAmounts = claimDRepSeed{
	amount: func(account int, epoch uint64) uint64 {
		return uint64(1000*account) + 10*epoch + 3
	},
}

const claimDRepDRepName = "drep-claim-credential-28-bytes-"

func seedClaimDRep(t *testing.T, store *Store) {
	t.Helper()
	drep := []byte(claimDRepDRepName)
	for _, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: drep, DrepType: 0, Active: true},
		{
			StakingKey: powerKey(2), Drep: drep, DrepType: 0, Active: true,
			ExpirationEpoch: 50,
		},
		{
			StakingKey: powerKey(3), DrepType: models.DrepTypeAlwaysAbstain,
			Active: true,
		},
		{StakingKey: powerKey(4), Active: true},
	} {
		acct.AddedSlot = 10
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	var outputs []*models.RewardAccountOutput
	for account := 1; account <= 4; account++ {
		for epoch := uint64(5); epoch <= 7; epoch++ {
			outputs = append(outputs, pendingOutput(
				account, epoch, claimDRepAmounts.amount(account, epoch),
				true, epoch*100,
			))
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{
			{SnapshotEpoch: 5, BoundarySlot: 500},
			{SnapshotEpoch: 6, BoundarySlot: 600},
		}, nil,
	))
}

// expectedClaimDRepPending returns the pending sums per round epoch that the
// seed leaves in drep_pending_credit, keyed "epoch/type/drep", and in
// drep_expiring_pending_credit, keyed "epoch/type/drep/expiration", once the
// credits of the accounts and epochs for which claimed is true are folded.
// It derives them from the seed alone.
func expectedClaimDRepPending(
	claimed func(account int, epoch uint64) bool,
) (map[string]int64, map[string]int64) {
	pending := map[string]int64{}
	expiring := map[string]int64{}
	for account := 1; account <= 3; account++ {
		for epoch := uint64(5); epoch <= 7; epoch++ {
			if claimed(account, epoch) {
				continue
			}
			amount := int64(claimDRepAmounts.amount(account, epoch))
			typ, drep := 0, claimDRepDRepName
			if account == 3 {
				typ, drep = int(models.DrepTypeAlwaysAbstain), ""
			}
			pending[fmt.Sprintf("%d/%d/%s", epoch, typ, drep)] += amount
			if account == 2 {
				expiring[fmt.Sprintf("%d/%d/%s/50", epoch, typ, drep)] += amount
			}
		}
	}
	return pending, expiring
}

func readClaimDRepPending(
	t *testing.T,
	store *Store,
) (map[string]int64, map[string]int64) {
	t.Helper()
	pending := map[string]int64{}
	rows, err := store.writeDB.Query(
		`SELECT epoch, drep_type, drep, amount FROM drep_pending_credit`,
	)
	require.NoError(t, err)
	for rows.Next() {
		var epoch, typ, amount int64
		var drep []byte
		require.NoError(t, rows.Scan(&epoch, &typ, &drep, &amount))
		pending[fmt.Sprintf("%d/%d/%s", epoch, typ, drep)] = amount
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	expiring := map[string]int64{}
	rows, err = store.writeDB.Query(
		`SELECT epoch, drep_type, drep, expiration_epoch, amount
FROM drep_expiring_pending_credit`,
	)
	require.NoError(t, err)
	for rows.Next() {
		var epoch, typ, exp, amount int64
		var drep []byte
		require.NoError(t, rows.Scan(&epoch, &typ, &drep, &exp, &amount))
		expiring[fmt.Sprintf("%d/%d/%s/%d", epoch, typ, drep, exp)] = amount
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return pending, expiring
}

func requireClaimDRepPending(
	t *testing.T,
	store *Store,
	step string,
	claimed func(account int, epoch uint64) bool,
) {
	t.Helper()
	wantPending, wantExpiring := expectedClaimDRepPending(claimed)
	gotPending, gotExpiring := readClaimDRepPending(t, store)
	require.Equal(t, wantPending, gotPending, step+": drep_pending_credit")
	require.Equal(t, wantExpiring, gotExpiring, step+": drep_expiring_pending_credit")
	drift, err := store.drepPendingDrift(t.Context())
	require.NoError(t, err, step)
	require.Empty(t, drift, step)
}

// TestClaimKeepsDRepPendingCreditExact claims credits by round and by
// credential and requires the DRep pending tables to hold exactly what the
// unclaimed seed rows sum to.
func TestClaimKeepsDRepPendingCreditExact(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedClaimDRep(t, store)
	requireClaimDRepPending(t, store, "seeded",
		func(int, uint64) bool { return false })

	claimed, err := store.ClaimUnfoldedRewardCredits(5, 100, nil)
	require.NoError(t, err)
	require.Len(t, claimed, 4)
	requireClaimDRepPending(t, store, "round 5 claimed",
		func(_ int, epoch uint64) bool { return epoch == 5 })

	// Account 2 carries an expiration epoch and account 4 has no DRep.
	for _, account := range []int{2, 4} {
		claimed, err = store.ClaimPendingRewardCreditsForCredential(
			0, powerKey(account), nil,
		)
		require.NoError(t, err)
		require.Len(t, claimed, 1, "only the epoch 6 credit of the account is left to claim")
		require.Equal(t, uint64(6), claimed[0].Epoch)
	}
	requireClaimDRepPending(t, store, "accounts 2 and 4 claimed",
		func(account int, epoch uint64) bool {
			return epoch == 5 || (epoch == 6 && (account == 2 || account == 4))
		})

	claimed, err = store.ClaimUnfoldedRewardCredits(6, 100, nil)
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	requireClaimDRepPending(t, store, "round 6 claimed",
		func(_ int, epoch uint64) bool { return epoch <= 6 })
	var folded types.Uint64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM reward_account_output WHERE folded = TRUE`,
	).Scan(&folded))
	require.Equal(t, types.Uint64(8), folded)
}

// TestClaimDoesNotReadDRepPendingCredits requires a claim of delegated
// credentials to fold them without summing the credentials' pending credits
// by epoch.
func TestClaimDoesNotReadDRepPendingCredits(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	seedClaimDRep(t, store)
	mark := len(recorder.executions())
	claimed, err := store.ClaimPendingRewardCreditsForCredential(
		0, powerKey(1), nil,
	)
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	claimed, err = store.ClaimUnfoldedRewardCredits(5, 100, nil)
	require.NoError(t, err)
	require.Len(t, claimed, 3)
	var folds int
	for _, execution := range recorder.executions()[mark:] {
		query := execution.query
		require.NotContains(
			t, query, "SUM(CAST(amount AS",
			"claim summed the pending credits by epoch",
		)
		if strings.Contains(query, "SET folded = TRUE") {
			folds++
		}
	}
	require.Equal(t, 2, folds)
}
