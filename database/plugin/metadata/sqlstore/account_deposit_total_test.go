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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetActiveAccountDepositTotal(t *testing.T) {
	t.Parallel()

	store := newMigratedTestStore(t)
	key := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.Exec(query, args...)
		require.NoError(t, err)
	}
	account := func(k []byte, active bool) {
		exec(`INSERT INTO account (staking_key, credential_tag, active, added_slot, created_slot, drep_type) VALUES (?, 0, ?, 1, 1, 0)`, k, active)
	}
	baseline := func(k []byte, slot uint64, deposit any) {
		exec(`INSERT INTO account_import_baseline (credential_tag, staking_key, drep_type, active, added_slot, deposit_amount) VALUES (0, ?, 0, TRUE, ?, ?)`, k, slot, deposit)
	}
	registration := func(table string, k []byte, slot uint64, deposit uint64) {
		exec(`INSERT INTO `+table+` (staking_key, credential_tag, certificate_id, added_slot, deposit_amount) VALUES (?, 0, 0, ?, ?)`, k, slot, deposit)
	}

	// A certificate, then a later one in another table that charges more.
	account(key(0x01), true)
	registration("stake_registration", key(0x01), 10, 2_000_000)
	registration("registration", key(0x01), 20, 5_000_000)
	// A genesis baseline alone.
	account(key(0x02), true)
	baseline(key(0x02), 0, 3_000_000)
	// A baseline a later certificate replaces.
	account(key(0x03), true)
	baseline(key(0x03), 0, 7_000_000)
	registration("vote_registration_delegation", key(0x03), 30, 2_000_000)
	// A baseline whose deposit was not recorded, and an account with no
	// registration at all: both unknown, neither counted as zero.
	account(key(0x04), true)
	baseline(key(0x04), 0, nil)
	account(key(0x05), true)
	// An inactive account holds no deposit.
	account(key(0x06), false)
	registration("registration", key(0x06), 10, 2_000_000)

	total, unknown, err := store.GetActiveAccountDepositTotal(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(5_000_000+3_000_000+2_000_000), total)
	require.Equal(t, uint64(2), unknown)
}
