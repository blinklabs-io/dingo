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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// GetAccountsActiveAtSlot orders a registration and a deregistration in the
// same slot by block index and then certificate index, and reads those
// positions only for such a pair: every other comparison is decided by slot,
// so the certificate table reads must not join the transaction table.
func TestAccountsActiveAtSlotReadPositionsOnlyForSameSlotPairs(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.ExecContext(context.Background(), query, args...)
		require.NoError(t, err)
	}
	certID := int64(0)
	// cert records a certificate of key in table at slot, in the transaction
	// at blockIndex, as certificate certIndex of that transaction.
	cert := func(table string, key []byte, slot, blockIndex, certIndex uint64) {
		certID++
		exec(`INSERT INTO applied_transaction (tx_id, slot, block_index)
VALUES (?, ?, ?)`, certID, slot, blockIndex)
		exec(`INSERT INTO certs (id, transaction_id, slot, cert_index)
VALUES (?, ?, ?, ?)`, certID, certID, slot, certIndex)
		exec(`INSERT INTO `+table+` (staking_key, credential_tag, certificate_id,
added_slot) VALUES (?, 0, ?, ?)`, key, certID, slot)
	}
	key := func(n byte) []byte {
		return []byte(strings.Repeat(string(rune('a'+n)), 28))
	}
	const reg, dereg = "stake_registration", "stake_deregistration"
	// Deregistered later in the same slot's block order.
	cert(reg, key(0), 100, 1, 0)
	cert(dereg, key(0), 100, 2, 0)
	// Registered again later in the same slot's block order.
	cert(dereg, key(1), 100, 1, 0)
	cert(reg, key(1), 100, 2, 0)
	// Registered after deregistering within one transaction.
	cert(dereg, key(2), 100, 3, 0)
	cert(reg, key(2), 100, 3, 1)
	// Registered again in a later slot.
	cert(reg, key(3), 50, 0, 0)
	cert(dereg, key(3), 80, 0, 0)
	cert(reg, key(3), 90, 0, 0)
	// Deregistered in a later slot.
	cert(reg, key(4), 50, 0, 0)
	cert(dereg, key(4), 80, 0, 0)
	// Registered after the queried slot.
	cert(reg, key(5), 300, 0, 0)

	refs := make([]models.StakeCredentialRef, 0, 6)
	for n := range byte(6) {
		refs = append(refs, models.NewStakeCredentialRef(0, key(n)))
	}
	start := len(recorder.snapshot())
	active, err := store.GetAccountsActiveAtSlot(refs, 200, nil)
	require.NoError(t, err)
	want := map[string]struct{}{}
	for _, n := range []byte{1, 2, 3} {
		want[models.NewStakeCredentialRef(0, key(n)).MapKey()] = struct{}{}
	}
	require.Equal(t, want, active)

	joins := 0
	for _, query := range recorder.snapshot()[start:] {
		if strings.Contains(query, "applied_transaction") {
			joins++
			require.NotContains(t, query, "FROM stake_registration",
				"certificate table read joins the transaction table")
		}
	}
	require.Equal(t, 1, joins,
		"the three same-slot pairs resolve their positions in one read")
}

// Rolling back transactions deletes their certs rows but not the rows that
// name them in the certificate tables. Such a row is not a certificate: a
// rolled-back registration must neither outrank an earlier deregistration nor
// hide the registration that preceded it.
func TestAccountsActiveAtSlotIgnoreRolledBackCertificates(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.ExecContext(context.Background(), query, args...)
		require.NoError(t, err)
	}
	certID := int64(0)
	cert := func(table string, key []byte, slot uint64) {
		certID++
		exec(`INSERT INTO applied_transaction (tx_id, slot, block_index)
VALUES (?, ?, 0)`, certID, slot)
		exec(`INSERT INTO certs (id, transaction_id, slot, cert_index)
VALUES (?, ?, ?, 0)`, certID, certID, slot)
		exec(`INSERT INTO `+table+` (staking_key, credential_tag, certificate_id,
added_slot) VALUES (?, 0, ?, ?)`, key, certID, slot)
	}
	deregistered := []byte(strings.Repeat("d", 28))
	registered := []byte(strings.Repeat("r", 28))
	reregistered := []byte(strings.Repeat("e", 28))
	cert("stake_registration", deregistered, 10)
	cert("stake_deregistration", deregistered, 20)
	cert("stake_registration", deregistered, 30)
	cert("stake_registration", registered, 10)
	cert("stake_deregistration", registered, 30)
	cert("stake_registration", reregistered, 10)
	cert("stake_registration", reregistered, 30)
	require.NoError(t, store.DeleteTransactionsAfterSlot(25, nil))
	var dangling int
	require.NoError(t, store.writeDB.QueryRowContext(
		context.Background(),
		`SELECT COUNT(*) FROM stake_registration WHERE added_slot = 30`,
	).Scan(&dangling))
	require.Equal(t, 2, dangling, "rollback kept the certificate table row")

	active, err := store.GetAccountsActiveAtSlot(
		[]models.StakeCredentialRef{
			models.NewStakeCredentialRef(0, deregistered),
			models.NewStakeCredentialRef(0, registered),
			models.NewStakeCredentialRef(0, reregistered),
		},
		40,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{
		models.NewStakeCredentialRef(0, registered).MapKey():   {},
		models.NewStakeCredentialRef(0, reregistered).MapKey(): {},
	}, active)
}

// A registration row that references no certificate, such as the slot-zero
// row genesis writes with certificate ID zero or a row whose certificate ID
// is null, is not a registration: the credential's state comes from its
// account row.
func TestAccountsActiveAtSlotIgnoreRegistrationsWithoutCertificate(
	t *testing.T,
) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.ExecContext(context.Background(), query, args...)
		require.NoError(t, err)
	}
	genesis := []byte(strings.Repeat("g", 28))
	unlinked := []byte(strings.Repeat("n", 28))
	exec(`INSERT INTO registration (staking_key, credential_tag,
certificate_id, added_slot, deposit_amount) VALUES (?, 0, 0, 0, '0')`, genesis)
	exec(`INSERT INTO stake_registration (staking_key, credential_tag,
certificate_id, added_slot) VALUES (?, 0, NULL, 10)`, unlinked)
	for _, key := range [][]byte{genesis, unlinked} {
		exec(`INSERT INTO account (staking_key, credential_tag, active,
added_slot, created_slot, drep_type) VALUES (?, 0, FALSE, 0, 0, 0)`, key)
	}

	active, err := store.GetAccountsActiveAtSlot(
		[]models.StakeCredentialRef{
			models.NewStakeCredentialRef(0, genesis),
			models.NewStakeCredentialRef(0, unlinked),
		},
		200,
		nil,
	)
	require.NoError(t, err)
	require.Empty(t, active)
}
