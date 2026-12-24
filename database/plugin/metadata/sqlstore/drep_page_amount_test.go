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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// TestGetDrepsPageAmountIncludesOnlyPendingCredits pins the amount-ordered
// DRep page: each DRep's power is its delegators' live stake, reward balance
// and pending credits, where a pending credit is a spendable, unguarded,
// unfolded output of a credited round belonging to that exact credential.
// The excluded outputs are large enough that counting any of them, or
// matching credits by staking key alone, reorders the page.
func TestGetDrepsPageAmountIncludesOnlyPendingCredits(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
			{SnapshotEpoch: 2, BoundarySlot: 200},
		}, nil,
	))

	drepA := bytesRepeat(0xd1, 28)
	drepB := bytesRepeat(0xd2, 28)
	for i, cred := range [][]byte{drepA, drepB} {
		_, err := store.writeDB.Exec(`
INSERT INTO drep (credential, credential_tag, added_slot, last_activity_epoch,
  expiry_epoch, active)
VALUES (?, 0, ?, 0, 0, TRUE)`, cred, 10+i)
		require.NoError(t, err)
	}
	for _, drepType := range []uint64{
		models.DrepTypeAlwaysAbstain, models.DrepTypeAlwaysNoConfidence,
	} {
		_, err := store.writeDB.Exec(
			"INSERT INTO vote_delegation (drep_type, added_slot) VALUES (?, 1)",
			drepType,
		)
		require.NoError(t, err)
	}

	keyA := bytesRepeat(0xa1, 28)
	keyB := bytesRepeat(0xa2, 28)
	keyAbstain := bytesRepeat(0xa3, 28)
	keyNoConfidence := bytesRepeat(0xa4, 28)
	account := func(key []byte, drep []byte, drepType uint64, stake, reward string) {
		_, err := store.writeDB.Exec(`
INSERT INTO account (staking_key, credential_tag, pool, drep, added_slot,
  created_slot, reward, drep_type, active, expiration_epoch)
VALUES (?, 0, ?, ?, 10, 10, ?, ?, TRUE, 0)`,
			key, bytesRepeat(0xee, 28), drep, reward, drepType,
		)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(`
INSERT INTO reward_live_stake (
    pool_key_hash, staking_key, credential_tag, utxo_stake, reward_stake,
    total_stake, registered, updated_slot, calculation_version
) VALUES (?, ?, 0, ?, '0', ?, TRUE, 1, ?)`,
			bytesRepeat(0xee, 28), key, stake, stake,
			models.RewardStakeCalculationVersion,
		)
		require.NoError(t, err)
	}
	account(keyA, drepA, models.DrepTypeAddrKeyHash, "100", "5")
	account(keyB, drepB, models.DrepTypeAddrKeyHash, "150", "0")
	account(keyAbstain, nil, models.DrepTypeAlwaysAbstain, "50", "0")
	account(keyNoConfidence, nil, models.DrepTypeAlwaysNoConfidence, "200", "0")

	var pool byte
	output := func(
		epoch uint64, tag uint8, key []byte, amount uint64,
		spendable, guarded bool,
	) *models.RewardAccountOutput {
		pool++
		return &models.RewardAccountOutput{
			Epoch: epoch, CredentialTag: tag, StakingKey: key,
			PoolKeyHash: bytesRepeat(pool, 28), RewardType: "member",
			Amount: types.Uint64(amount), Spendable: spendable,
			Guarded: guarded, CapturedSlot: epoch * 100,
			BoundarySlot: epoch * 100,
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{
			output(1, 0, keyA, 20, true, false),
			output(2, 0, keyA, 7, true, false),
			output(2, 0, keyA, 1000, true, true),
			output(2, 0, keyA, 2000, false, false),
			output(3, 0, keyA, 4000, true, false),
			output(1, 0, keyA, 3000, true, false),
			// Same staking key as keyB, but a script credential.
			output(2, 1, keyB, 5000, true, false),
			output(2, 0, keyAbstain, 90, true, false),
			output(1, 0, keyNoConfidence, 6000, true, false),
		}, nil,
	))
	for _, folded := range []struct {
		key    []byte
		amount int
	}{{keyA, 3000}, {keyNoConfidence, 6000}} {
		_, err := store.writeDB.Exec(`
UPDATE reward_account_output SET folded = TRUE
WHERE staking_key = ? AND amount = ?`, folded.key, fmt.Sprint(folded.amount))
		require.NoError(t, err)
	}

	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		OrderByAmount: true, Limit: 10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 4, total)
	got := make([]string, 0, len(page))
	for _, row := range page {
		name := fmt.Sprintf("%x", row.Credential)
		if row.Predefined != nil {
			name = fmt.Sprintf("predefined-%d", *row.Predefined)
		}
		got = append(got, fmt.Sprintf("%s %d", name, row.Amount))
	}
	require.Equal(t, []string{
		fmt.Sprintf("%x %d", drepA, 100+5+20+7),
		fmt.Sprintf("predefined-%d %d", models.DrepTypeAlwaysAbstain, 50+90),
		fmt.Sprintf("%x %d", drepB, 150),
		fmt.Sprintf("predefined-%d %d", models.DrepTypeAlwaysNoConfidence, 200),
	}, got)

	// The per-account pending-credit subquery agrees on every delegator.
	for key, want := range map[string]int64{
		string(keyA): 27, string(keyB): 0,
		string(keyAbstain): 90, string(keyNoConfidence): 0,
	} {
		var pending int64
		require.NoError(t, store.readDB.QueryRow(`
SELECT `+store.pendingRewardCreditSubquery("a.credential_tag", "a.staking_key")+`
FROM account a WHERE a.staking_key = ?`, []byte(key)).Scan(&pending))
		require.Equal(t, want, pending, "pending credit of %x", key)
	}
}
