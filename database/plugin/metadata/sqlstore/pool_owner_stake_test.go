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

	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// ownerStakeRows runs a pool owner stake statement and returns one line per
// row in a fixed order.
func ownerStakeRows(
	t *testing.T,
	store *Store,
	query string,
	args []any,
) []string {
	t.Helper()
	rows, err := store.writeDB.QueryContext(t.Context(), query, args...)
	require.NoError(t, err)
	defer rows.Close()
	var ret []string
	for rows.Next() {
		var pool, key []byte
		var tag int64
		var amount *string
		require.NoError(t, rows.Scan(&pool, &key, &tag, &amount))
		ret = append(ret, fmt.Sprintf("%x %x %d %v", pool, key, tag, amount))
	}
	require.NoError(t, rows.Err())
	return ret
}

// TestPoolOwnerStakeSQLMatchesUnscoped pins that the owner stake statement,
// which reads delegation history only for the owner credentials, returns the
// rows the unscoped reconstruction returns for the same owners, through a
// surviving delegation, a de-registration, a reaped pool, an account with no
// certificate history, a non-owner delegator and an owner with no history.
func TestPoolOwnerStakeSQLMatchesUnscoped(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	depositHeldEpochs(t, store, 5)

	kept := depositHeldPoolKey(0xd1)
	reaped := depositHeldPoolKey(0xd2)
	writeDepositHeldCert(t, store, 100, 0, depositHeldRegistration(kept), 0)
	writeDepositHeldCert(t, store, 100, 1, depositHeldRegistration(reaped), 0)
	delegate := func(
		slot uint64, credential lcommon.Credential, pool lcommon.PoolKeyHash,
	) {
		writeDepositHeldCert(t, store, slot, 0, &lcommon.StakeRegistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: credential,
		}, 0)
		writeDepositHeldCert(t, store, slot+1, 0, &lcommon.StakeDelegationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDelegation),
			StakeCredential: &credential,
			PoolKeyHash:     pool,
		}, 0)
	}
	surviving := stakeCredential(0xe1)
	delegate(110, surviving, kept)
	deregistered := stakeCredential(0xe2)
	delegate(120, deregistered, kept)
	writeDepositHeldCert(t, store, 130, 0, &lcommon.StakeDeregistrationCertificate{
		CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
		StakeCredential: deregistered,
	}, 0)
	stale := stakeCredential(0xe3)
	delegate(140, stale, reaped)
	writeDepositHeldCert(t, store, 200, 0, depositHeldRetirement(reaped, 1), 0)
	writeDepositHeldCert(t, store, 1_500, 0, depositHeldRegistration(reaped), 0)
	imported := stakeCredential(0xe4)
	_, err := store.writeDB.ExecContext(t.Context(), `
INSERT INTO account (staking_key, credential_tag, pool, added_slot, created_slot, active)
VALUES (?, ?, ?, 150, 150, TRUE)`,
		imported.Credential.Bytes(), imported.CredType, kept.Bytes(),
	)
	require.NoError(t, err)
	delegate(160, stakeCredential(0xe5), kept)
	owners := [][]byte{
		surviving.Credential.Bytes(),
		deregistered.Credential.Bytes(),
		stale.Credential.Bytes(),
		imported.Credential.Bytes(),
		stakeCredential(0xe6).Credential.Bytes(),
	}

	const slot = 3_000
	for _, expiryEpoch := range []uint64{0, 4} {
		unscoped, unscopedArgs, err := store.historicalStakeCTE(
			t.Context(), store.writeDB, slot, 0, nil, expiryEpoch, 1,
			"active_delegation.credential_tag = 0 AND "+
				"active_delegation.staking_key IN ("+
				bindPlaceholders(len(owners))+")",
			byteSliceArgs(owners),
		)
		require.NoError(t, err)
		unscoped += `
SELECT pool_key_hash, staking_key, credential_tag, utxo_amount
FROM active_delegator_stake`
		want := ownerStakeRows(t, store, unscoped, unscopedArgs)
		if expiryEpoch == 0 {
			require.Len(t, want, 2, "fixture: the surviving and imported "+
				"owners hold an active delegation at slot")
		} else {
			require.NotEmpty(t, want)
		}

		query, args, err := store.poolOwnerStakeSQL(
			t.Context(), store.writeDB, owners, slot, expiryEpoch, 1,
		)
		require.NoError(t, err)
		require.ElementsMatch(t, want, ownerStakeRows(t, store, query, args),
			"expiry %d", expiryEpoch)
	}

	stake, err := store.GetPoolOwnerStakeAtSlot(owners, slot, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{
		types.PoolCredentialStakeKey(kept.Bytes(), 0, surviving.Credential.Bytes()): 0,
		types.PoolCredentialStakeKey(kept.Bytes(), 0, imported.Credential.Bytes()):  0,
	}, stake)
}

// TestPoolOwnerStakeSQLReadsHistoryByCredential pins the cost of the pool
// detail's live pledge: the owner stake statement reaches each delegation and
// registration source through its full credential key from the owner scope.
// Unscoped, SQLite pushes the owner predicate into the delegation sources but
// not the registration ranking, which then reads every key-hash
// credential's registrations by credential_tag alone.
func TestPoolOwnerStakeSQLReadsHistoryByCredential(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	analyzeStore(t, store)
	owners := [][]byte{
		stakeCredential(0xe1).Credential.Bytes(),
		stakeCredential(0xe2).Credential.Bytes(),
	}
	for _, expiryEpoch := range []uint64{0, 5} {
		query, args, err := store.poolOwnerStakeSQL(
			t.Context(), store.writeDB, owners, 3_000, expiryEpoch, 1,
		)
		require.NoError(t, err)
		plan := queryPlan(t, store.writeDB, query, args...)
		for step := range strings.SplitSeq(plan, "\n") {
			require.False(t,
				strings.HasPrefix(step, "SCAN account") ||
					strings.HasPrefix(step, "SCAN event") ||
					strings.HasPrefix(step, "SCAN baseline") ||
					strings.HasSuffix(step, "(credential_tag=?)"),
				"expiry %d: owner stake scans %q", expiryEpoch, step)
		}
		require.Contains(t, plan, "credential_scope")
	}
}
