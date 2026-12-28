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
	"database/sql"
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

type writeOrderCred struct {
	tag uint8
	key []byte
}

// shuffledWriteOrderCreds returns n distinct credentials in a fixed
// pseudo-random order, so a pass-through write is not already sorted.
func shuffledWriteOrderCreds(n int) []writeOrderCred {
	creds := make([]writeOrderCred, n)
	for i := range creds {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key, uint32(i*7919+13))
		creds[i] = writeOrderCred{tag: uint8(i % 2), key: key}
	}
	rng := rand.New(rand.NewPCG(3, 4))
	rng.Shuffle(len(creds), func(i, j int) {
		creds[i], creds[j] = creds[j], creds[i]
	})
	return creds
}

// requireIDOrderIsCredentialOrder reads query's (credential_tag, staking_key)
// rows in id order and requires them to ascend: row ids follow the order the
// store handed the rows to the insert, which is the order the credential-leading
// index is touched in.
func requireIDOrderIsCredentialOrder(
	t *testing.T,
	db *sql.DB,
	query string,
	want int,
) {
	t.Helper()
	rows, err := db.Query(query)
	require.NoError(t, err)
	defer rows.Close()
	var prev *writeOrderCred
	count := 0
	for rows.Next() {
		var cur writeOrderCred
		require.NoError(t, rows.Scan(&cur.tag, &cur.key))
		if prev != nil {
			ordered := prev.tag < cur.tag ||
				(prev.tag == cur.tag && bytes.Compare(prev.key, cur.key) <= 0)
			require.Truef(t, ordered,
				"row %d (%d/%x) was inserted after (%d/%x)",
				count, cur.tag, cur.key, prev.tag, prev.key)
		}
		prev = &cur
		count++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, want, count)
}

func TestSaveRewardAccountOutputsInsertsInCredentialOrder(t *testing.T) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	creds := shuffledWriteOrderCreds(300)
	outputs := make([]*models.RewardAccountOutput, 0, len(creds))
	for _, c := range creds {
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:    c.key,
			PoolKeyHash:   bytes.Repeat([]byte{0x41}, 28),
			RewardType:    "member",
			Epoch:         9,
			CredentialTag: c.tag,
			Amount:        types.Uint64(5),
			Spendable:     true,
		})
	}
	// The table is keyed by its natural key, so the order the rows were
	// handed to the insert is recorded by a trigger.
	for _, statement := range []string{
		`CREATE TABLE write_order (
    id INTEGER PRIMARY KEY, credential_tag INTEGER, staking_key BLOB)`,
		`CREATE TRIGGER write_order_log AFTER INSERT ON reward_account_output
BEGIN
    INSERT INTO write_order (credential_tag, staking_key)
    VALUES (NEW.credential_tag, NEW.staking_key);
END`,
	} {
		_, err := db.Exec(statement)
		require.NoError(t, err)
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	requireIDOrderIsCredentialOrder(
		t,
		db,
		`SELECT credential_tag, staking_key FROM write_order ORDER BY id`,
		len(creds),
	)
}

func TestSaveRewardStakeInputSetInsertsInCredentialOrder(t *testing.T) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	creds := shuffledWriteOrderCreds(300)
	inputs := make([]*models.RewardStakeInput, 0, len(creds))
	for _, c := range creds {
		inputs = append(inputs, &models.RewardStakeInput{
			PoolKeyHash:   bytes.Repeat([]byte{0x42}, 28),
			StakingKey:    c.key,
			CredentialTag: c.tag,
			Epoch:         9,
			Stake:         types.Uint64(7),
			Registered:    true,
		})
	}
	require.NoError(t, store.SaveRewardStakeInputSet(9, inputs, nil))
	requireIDOrderIsCredentialOrder(
		t,
		db,
		`SELECT credential_tag, staking_key FROM reward_stake_input_span ORDER BY id`,
		len(creds),
	)
}

func TestSaveRewardStakeInputsInsertsInCredentialOrder(t *testing.T) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	creds := shuffledWriteOrderCreds(300)
	inputs := make([]*models.RewardStakeInput, 0, len(creds)+1)
	for _, c := range creds {
		inputs = append(inputs, &models.RewardStakeInput{
			PoolKeyHash:   bytes.Repeat([]byte{0x42}, 28),
			StakingKey:    c.key,
			CredentialTag: c.tag,
			Epoch:         9,
			Stake:         types.Uint64(7),
			Registered:    true,
		})
	}
	// A repeated credential keeps its last row and one position.
	inputs = append(inputs, &models.RewardStakeInput{
		PoolKeyHash:   bytes.Repeat([]byte{0x42}, 28),
		StakingKey:    creds[0].key,
		CredentialTag: creds[0].tag,
		Epoch:         9,
		Stake:         types.Uint64(99),
		Registered:    true,
	})
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))
	for _, in := range inputs {
		require.NotZero(t, in.ID)
	}
	require.Equal(t, inputs[0].ID, inputs[len(inputs)-1].ID)
	requireIDOrderIsCredentialOrder(
		t,
		db,
		`SELECT credential_tag, staking_key FROM reward_stake_input ORDER BY id`,
		len(creds),
	)
	var stake string
	require.NoError(t, db.QueryRow(
		`SELECT stake FROM reward_stake_input WHERE id = ?`, inputs[0].ID,
	).Scan(&stake))
	require.Equal(t, "99", stake)
}

func TestAddAccountRewardsByCredentialJournalsInCredentialOrder(t *testing.T) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	creds := shuffledWriteOrderCreds(300)
	credits := make([]models.AccountRewardCredit, 0, len(creds))
	for i, c := range creds {
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey:    c.key,
			CredentialTag: c.tag,
			Active:        true,
		}))
		credits = append(credits, models.AccountRewardCredit{
			StakingKey:    c.key,
			CredentialTag: c.tag,
			SourceHash:    bytes.Repeat([]byte{0x43}, 32),
			Amount:        uint64(i + 1),
			Slot:          100,
		})
	}
	require.NoError(t, store.AddAccountRewardsByCredential(credits, nil))
	requireIDOrderIsCredentialOrder(
		t,
		db,
		`SELECT credential_tag, staking_key FROM account_reward_delta ORDER BY id`,
		len(creds),
	)
}

func TestAddAccountRewardsByCredentialKeepsACredentialsCreditsInOrder(
	t *testing.T,
) {
	t.Parallel()
	store, db := newManagementTestStoreWithRawDB(t)
	creds := shuffledWriteOrderCreds(40)
	const rounds = 3
	credits := make([]models.AccountRewardCredit, 0, len(creds)*rounds)
	for round := range rounds {
		for _, c := range creds {
			if round == 0 {
				require.NoError(t, store.CreateAccount(nil, &models.Account{
					StakingKey:    c.key,
					CredentialTag: c.tag,
					Active:        true,
				}))
			}
			credits = append(credits, models.AccountRewardCredit{
				StakingKey:    c.key,
				CredentialTag: c.tag,
				SourceHash:    bytes.Repeat([]byte{byte(0x50 + round)}, 32),
				Amount:        uint64(round + 1),
				Slot:          100,
			})
		}
	}
	require.NoError(t, store.AddAccountRewardsByCredential(credits, nil))

	rows, err := db.Query(
		`SELECT credential_tag, staking_key, amount FROM account_reward_delta ORDER BY id`,
	)
	require.NoError(t, err)
	defer rows.Close()
	last := map[string]uint64{}
	count := 0
	for rows.Next() {
		var tag uint8
		var key []byte
		var amount uint64
		require.NoError(t, rows.Scan(&tag, &key, &amount))
		id := string(append([]byte{tag}, key...))
		require.Greaterf(
			t,
			amount,
			last[id],
			"credential %d/%x journaled amount %d after %d",
			tag,
			key,
			amount,
			last[id],
		)
		last[id] = amount
		count++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, len(creds)*rounds, count)
}
