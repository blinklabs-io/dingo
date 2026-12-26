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
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestGetActivePoolKeyHashesPageOrdersAndBoundsInStorage(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	depositHeldEpochs(t, store, 1)
	for _, seed := range []byte{0x30, 0x10, 0x20} {
		seedPoolWithSingleRegistration(
			t, store, bytes.Repeat([]byte{seed}, 28), 100,
		)
	}
	require.NoError(t, store.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(200, make([]byte, 32)),
	}, nil))

	page, total, err := store.GetActivePoolKeyHashesPage(1, 1, false, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, [][]byte{bytes.Repeat([]byte{0x20}, 28)}, page)

	page, total, err = store.GetActivePoolKeyHashesPage(2, 0, true, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, [][]byte{
		bytes.Repeat([]byte{0x30}, 28),
		bytes.Repeat([]byte{0x20}, 28),
	}, page)

	page, total, err = store.GetActivePoolKeyHashesPage(10, 3, false, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Empty(t, page)
}

func TestGetRetiringPoolsPageOrdersAndBoundsInStorage(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	for i, seed := range []byte{0x30, 0x10, 0x20} {
		hash := bytes.Repeat([]byte{seed}, 28)
		seedPoolWithSingleRegistration(t, store, hash, 100)
		var poolID int64
		require.NoError(t, store.readDB.QueryRow(
			"SELECT id FROM pool WHERE pool_key_hash = ?", hash,
		).Scan(&poolID))
		_, err := store.writeDB.Exec(`
INSERT INTO pool_retirement (
    pool_key_hash, certificate_id, pool_id, epoch, added_slot
) VALUES (?, 0, ?, ?, ?)`, hash, poolID, i+5, i+200)
		require.NoError(t, err)
	}

	page, total, err := store.GetRetiringPoolsPage(0, 1, 1, false, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, uint64(6), page[0].Epoch)

	page, total, err = store.GetRetiringPoolsPage(0, 2, 0, true, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, []uint64{7, 6}, []uint64{page[0].Epoch, page[1].Epoch})

	page, total, err = store.GetRetiringPoolsPage(0, 10, 3, false, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Empty(t, page)
}

func TestGetDrepsPageFiltersAndBoundsInStorage(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	for epoch, start := range []int{0, 100, 200} {
		_, err := store.writeDB.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots)
VALUES (?, ?, 100)`, epoch, start)
		require.NoError(t, err)
	}
	for i, active := range []bool{true, false, true} {
		_, err := store.writeDB.Exec(`
INSERT INTO drep (
    credential, added_slot, last_activity_epoch, expiry_epoch, active
) VALUES (?, ?, 0, ?, ?)`, bytes.Repeat([]byte{byte(i + 1)}, 28),
			i*100+50, i+1, active)
		require.NoError(t, err)
	}
	retired := false
	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch: 10,
		Retired:      &retired,
		Descending:   true,
		Limit:        1,
		Offset:       1,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, page, 1)
	require.Equal(t, bytes.Repeat([]byte{0x01}, 28), page[0].Credential)

	page, total, err = store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch: 10,
		Retired:      &retired,
		Limit:        10,
		Offset:       2,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Empty(t, page)
}

func TestGetDrepsPageUsesLastActivityForDerivedExpiry(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	_, err := store.writeDB.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots)
VALUES (1, 100, 100), (9, 900, 100)`)
	require.NoError(t, err)
	credential := bytes.Repeat([]byte{0x44}, 28)
	_, err = store.writeDB.Exec(`
INSERT INTO drep (
    credential, added_slot, last_activity_epoch, expiry_epoch, active
) VALUES (?, 100, 9, 0, TRUE)`, credential)
	require.NoError(t, err)
	expired := false
	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     10,
		InactivityPeriod: 2,
		InactivityKnown:  true,
		Expired:          &expired,
		Limit:            10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.Equal(t, credential, page[0].Credential)
}

func TestGetDrepsPageKeepsPredefinedDrepsUnexpired(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	_, err := store.writeDB.Exec(
		"INSERT INTO vote_delegation (drep_type, added_slot) VALUES (?, 1)",
		models.DrepTypeAlwaysAbstain,
	)
	require.NoError(t, err)

	expired := false
	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     100,
		InactivityPeriod: 20,
		InactivityKnown:  true,
		Expired:          &expired,
		Limit:            10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.NotNil(t, page[0].Predefined)
	require.Equal(
		t,
		uint64(models.DrepTypeAlwaysAbstain),
		*page[0].Predefined,
	)
}

func TestGetDrepsPagePagesUnregisteredCredentialsFirstSeenTogether(
	t *testing.T,
) {
	t.Parallel()
	store := newDepositHeldStore(t)
	low := bytes.Repeat([]byte{0x11}, 28)
	high := bytes.Repeat([]byte{0x22}, 28)
	for _, credential := range [][]byte{high, low} {
		_, err := store.writeDB.Exec(`
INSERT INTO vote_delegation (drep, drep_type, added_slot) VALUES (?, 0, 5)`,
			credential)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name     string
		query    models.DrepListPageQuery
		expected [][]byte
	}{
		{"ascending", models.DrepListPageQuery{}, [][]byte{low, high}},
		{
			"descending",
			models.DrepListPageQuery{Descending: true},
			[][]byte{high, low},
		},
		{
			"amount ascending",
			models.DrepListPageQuery{OrderByAmount: true},
			[][]byte{low, high},
		},
		{
			"amount descending",
			models.DrepListPageQuery{OrderByAmount: true, Descending: true},
			[][]byte{low, high},
		},
	} {
		var got [][]byte
		for offset := range tc.expected {
			query := tc.query
			query.Limit = 1
			query.Offset = offset
			page, total, err := store.GetDrepsPage(query, nil)
			require.NoError(t, err, tc.name)
			require.Equal(t, 2, total, tc.name)
			require.Len(t, page, 1, tc.name)
			require.True(t, page[0].Unregistered, tc.name)
			got = append(got, page[0].Credential)
		}
		require.Equal(t, tc.expected, got, tc.name)
	}
}

func TestGetDrepsPageOrdersByVotingPowerBeforePaging(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	low := bytes.Repeat([]byte{0x11}, 28)
	high := bytes.Repeat([]byte{0x22}, 28)
	for i, credential := range [][]byte{low, high} {
		_, err := store.writeDB.Exec(`
INSERT INTO drep (credential, added_slot, active) VALUES (?, ?, TRUE)`,
			credential, i+1)
		require.NoError(t, err)
	}
	_, err := store.writeDB.Exec(`
INSERT INTO account (
    staking_key, credential_tag, drep, drep_type, reward, active
) VALUES (?, 0, ?, 0, '10', TRUE), (?, 0, ?, 0, '20', TRUE)`,
		bytes.Repeat([]byte{0xa1}, 28), low,
		bytes.Repeat([]byte{0xa2}, 28), high)
	require.NoError(t, err)
	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		OrderByAmount: true,
		Descending:    true,
		PowerAdjustments: []models.DrepPowerAdjustment{{
			Credential: low,
			Amount:     15,
		}},
		Limit:  1,
		Offset: 0,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, page, 1)
	require.Equal(t, low, page[0].Credential)
	require.Equal(t, uint64(25), page[0].Amount)
}

func TestGetDrepsPageAmountUsesMaintainedLiveStake(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	low := bytes.Repeat([]byte{0x31}, 28)
	high := bytes.Repeat([]byte{0x32}, 28)
	lowStake := bytes.Repeat([]byte{0xb1}, 28)
	highStake := bytes.Repeat([]byte{0xb2}, 28)
	for i, credential := range [][]byte{low, high} {
		_, err := store.writeDB.Exec(`
INSERT INTO drep (credential, added_slot, active) VALUES (?, ?, TRUE)`,
			credential, i+1)
		require.NoError(t, err)
	}
	_, err := store.writeDB.Exec(`
INSERT INTO account (
    staking_key, credential_tag, drep, drep_type, reward, active
) VALUES (?, 0, ?, 0, '0', TRUE), (?, 0, ?, 0, '20', TRUE)`,
		lowStake, low, highStake, high)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`
INSERT INTO utxo (
    tx_id, staking_key_id, credential_tag, amount, output_idx
) VALUES (?, ?, 0, '1', 0)`, bytes.Repeat([]byte{0xc1}, 32),
		testutil.CredentialID(t, store.writeDB, lowStake))
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`
INSERT INTO reward_live_stake (
    staking_key, credential_tag, utxo_stake, reward_stake, total_stake,
    registered, updated_slot, calculation_version
) VALUES (?, 0, '30', '0', '30', TRUE, 1, ?)`,
		lowStake, models.RewardStakeCalculationVersion)
	require.NoError(t, err)

	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		OrderByAmount: true,
		Descending:    true,
		Limit:         1,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, page, 1)
	require.Equal(t, low, page[0].Credential)
	require.Equal(t, uint64(30), page[0].Amount)
}

func TestGetDrepsPageAmountExcludesUndelegatedAccounts(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	credential := bytes.Repeat([]byte{0x41}, 28)
	_, err := store.writeDB.Exec(`
INSERT INTO drep (credential, added_slot, active) VALUES (?, 1, TRUE)`,
		credential)
	require.NoError(t, err)
	for i := range 2 {
		_, err = store.writeDB.Exec(`
INSERT INTO account (
    staking_key, credential_tag, drep, drep_type, reward, active
) VALUES (?, 0, NULL, 0, '9223372036854775807', TRUE)`,
			bytes.Repeat([]byte{byte(0xd1 + i)}, 28))
		require.NoError(t, err)
	}

	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		OrderByAmount: true,
		Descending:    true,
		Limit:         1,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.Equal(t, credential, page[0].Credential)
	require.Zero(t, page[0].Amount)
}

func TestGetDrepsPageExpiresAtLedgerExpiry(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	credential := bytes.Repeat([]byte{0x55}, 28)
	// Dormant epochs moved the ledger expiry to 20, past last activity plus
	// drep_activity (7): the ledger still counts the DRep's stake at epoch 10.
	_, err := store.writeDB.Exec(`
INSERT INTO drep (
    credential, added_slot, last_activity_epoch, expiry_epoch, active
) VALUES (?, 100, 5, 20, TRUE)`, credential)
	require.NoError(t, err)
	expired := false
	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     10,
		InactivityPeriod: 2,
		InactivityKnown:  true,
		Expired:          &expired,
		Limit:            10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.Equal(t, credential, page[0].Credential)
}

func TestGetDrepsPageListsRetirementAndUnregisteredDreps(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	_, err := store.writeDB.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots)
VALUES (0, 0, 100), (1, 100, 100), (2, 200, 100)`)
	require.NoError(t, err)
	retiredCredential := bytes.Repeat([]byte{0x11}, 28)
	_, err = store.writeDB.Exec(`
INSERT INTO drep (
    credential, added_slot, last_activity_epoch, expiry_epoch, active
) VALUES (?, 250, 1, 0, FALSE)`, retiredCredential)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`
INSERT INTO deregistration_drep (drep_credential, credential_tag, added_slot)
VALUES (?, 0, 250)`, retiredCredential)
	require.NoError(t, err)
	// Made inactive without a deregistration certificate: its added_slot is
	// its last update, not a retirement.
	deactivatedCredential := bytes.Repeat([]byte{0x33}, 28)
	_, err = store.writeDB.Exec(`
INSERT INTO drep (
    credential, added_slot, last_activity_epoch, expiry_epoch, active
) VALUES (?, 260, 1, 0, FALSE)`, deactivatedCredential)
	require.NoError(t, err)
	delegatedOnly := bytes.Repeat([]byte{0x22}, 28)
	_, err = store.writeDB.Exec(`
INSERT INTO vote_delegation (drep, drep_type, added_slot)
VALUES (?, 0, 150)`, delegatedOnly)
	require.NoError(t, err)

	page, total, err := store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     50,
		InactivityPeriod: 2,
		InactivityKnown:  true,
		Limit:            10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, page, 3)
	require.Equal(t, delegatedOnly, page[0].Credential)
	require.True(t, page[0].Unregistered)
	require.Equal(t, retiredCredential, page[1].Credential)
	require.False(t, page[1].Unregistered)
	require.Equal(t, uint64(2), page[1].RetirementEpoch)
	require.Equal(t, deactivatedCredential, page[2].Credential)
	require.Zero(t, page[2].RetirementEpoch)

	retired, expired := false, false
	page, total, err = store.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     50,
		InactivityPeriod: 2,
		InactivityKnown:  true,
		Retired:          &retired,
		Expired:          &expired,
		Limit:            10,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, page, 1)
	require.Equal(t, delegatedOnly, page[0].Credential)
}

func TestGetDRepDelegatorStakesOrdersPredefinedByDelegation(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	early := bytes.Repeat([]byte{0x01}, 28)
	late := bytes.Repeat([]byte{0x02}, 28)
	// early delegated first, then a pool delegation at slot 300 moved its
	// account's added_slot past late's.
	for _, row := range []struct {
		key         []byte
		addedSlot   int
		certificate int
	}{{early, 300, 10}, {late, 200, 20}} {
		_, err := store.writeDB.Exec(`
INSERT INTO account (staking_key, credential_tag, drep_type, active, added_slot)
VALUES (?, 0, ?, TRUE, ?)`, row.key, models.DrepTypeAlwaysAbstain, row.addedSlot)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(`
INSERT INTO vote_delegation (
    staking_key, credential_tag, drep_type, certificate_id, added_slot
) VALUES (?, 0, ?, ?, ?)`, row.key, models.DrepTypeAlwaysAbstain,
			row.certificate, row.certificate*10)
		require.NoError(t, err)
	}
	// Rows written directly skip the store's writers; record each account's
	// delegation position the way the migration backfill does.
	require.NoError(t, store.refreshDRepDelegationPositions(
		context.Background(), store.writeDB, []models.StakeCredentialRef{{Key: early}, {Key: late}},
	))
	predefined := uint64(models.DrepTypeAlwaysAbstain)
	for _, test := range []struct {
		order string
		want  [][]byte
	}{{"asc", [][]byte{early, late}}, {"desc", [][]byte{late, early}}} {
		rows, total, err := store.GetDRepDelegatorStakes(
			0, nil, &predefined, 10, 0, test.order, nil,
		)
		require.NoError(t, err)
		require.Equal(t, 2, total)
		got := make([][]byte, 0, len(rows))
		for _, row := range rows {
			got = append(got, row.StakingKey)
		}
		require.Equal(t, test.want, got, test.order)
	}
}

func TestGetDRepDelegatorStakesOrdersPredefinedByChainPosition(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	first := bytes.Repeat([]byte{0x01}, 28)
	second := bytes.Repeat([]byte{0x02}, 28)
	third := bytes.Repeat([]byte{0x03}, 28)
	// Certificate ids run against chain order: second is ingested before
	// first, and third precedes second in the same slot only by block
	// index, against staking-key order.
	for _, row := range []struct {
		key        []byte
		certID     int
		slot       int
		blockIndex int
	}{{third, 2, 200, 0}, {second, 1, 200, 1}, {first, 3, 100, 0}} {
		txResult, err := testutil.ExecTransactionInsert(store.writeDB,
			`INSERT INTO "transaction" (slot, block_index) VALUES (?, ?)`,
			row.slot, row.blockIndex,
		)
		require.NoError(t, err)
		txID, err := txResult.LastInsertId()
		require.NoError(t, err)
		_, err = store.writeDB.Exec(`
INSERT INTO certs (id, transaction_id, slot, cert_index) VALUES (?, ?, ?, 0)`,
			row.certID, txID, row.slot)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(`
INSERT INTO account (staking_key, credential_tag, drep_type, active, added_slot)
VALUES (?, 0, ?, TRUE, ?)`, row.key, models.DrepTypeAlwaysNoConfidence, row.slot)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(`
INSERT INTO vote_delegation (
    staking_key, credential_tag, drep_type, certificate_id, added_slot
) VALUES (?, 0, ?, ?, ?)`, row.key, models.DrepTypeAlwaysNoConfidence,
			row.certID, row.slot)
		require.NoError(t, err)
	}
	// Rows written directly skip the store's writers; record each account's
	// delegation position the way the migration backfill does.
	require.NoError(t, store.refreshDRepDelegationPositions(
		context.Background(), store.writeDB, []models.StakeCredentialRef{{Key: first}, {Key: second}, {Key: third}},
	))
	predefined := uint64(models.DrepTypeAlwaysNoConfidence)
	for _, test := range []struct {
		order string
		want  [][]byte
	}{
		{"asc", [][]byte{first, third, second}},
		{"desc", [][]byte{second, third, first}},
	} {
		rows, total, err := store.GetDRepDelegatorStakes(
			0, nil, &predefined, 10, 0, test.order, nil,
		)
		require.NoError(t, err)
		require.Equal(t, 3, total)
		got := make([][]byte, 0, len(rows))
		for _, row := range rows {
			got = append(got, row.StakingKey)
		}
		require.Equal(t, test.want, got, test.order)
	}
}
