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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// With planner statistics showing credential_tag holds few values, a lookup
// by staking_key alone reaches the (credential_tag, staking_key) index only
// by skip-scanning the tag. On mainnet that cost tens of times more per key
// and dominated the reward prefilter at every epoch boundary.
func TestAccountHistoryBatchLookupsSeekTheCredentialIndex(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	const rows = `WITH RECURSIVE s(i) AS
 (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < 20000) `
	for _, insert := range []string{
		`INSERT INTO stake_registration (staking_key, credential_tag, added_slot)
SELECT randomblob(28), i % 10 = 0, i FROM s`,
		`INSERT INTO stake_deregistration (staking_key, credential_tag, added_slot)
SELECT randomblob(28), i % 10 = 0, i FROM s`,
		`INSERT INTO account_reward_delta
 (staking_key, credential_tag, tx_hash, amount, added_slot)
SELECT randomblob(28), i % 10 = 0, randomblob(32), '1', i FROM s`,
	} {
		_, err := store.writeDB.Exec(rows + insert)
		require.NoError(t, err)
	}
	_, err := store.OptimizePlannerStatsContext(
		t.Context(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)

	keys := 400
	args := make([]any, 0, keys+2)
	args = append(args, 0)
	for i := range keys {
		args = append(args, []byte{byte(i), byte(i >> 8)})
	}
	args = append(args, 1_000_000)
	for name, query := range map[string]string{
		"registration slots":   accountCertificateSlotsSQL("stake_registration", keys, false),
		"deregistration slots": accountCertificateSlotsSQL("stake_deregistration", keys, false),
		"surviving registration slots": accountCertificateSlotsSQL(
			"stake_registration", keys, true,
		),
		"witness slots":    accountWitnessSlotsSQL("stake_registration", false, keys),
		"withdrawal slots": accountWitnessSlotsSQL("account_reward_delta", true, keys),
	} {
		plan := explainQueryPlan(t, store, query, args...)
		require.Contains(t, plan, "credential_tag=? AND staking_key=?",
			"%s: %s", name, plan)
		require.NotContains(t, plan, "ANY(credential_tag)",
			"%s: %s", name, plan)
	}
}

// The batched lookups group their keys by credential tag. A key hash shared
// by a key credential and a script credential must still answer each
// credential from its own certificates.
func TestAccountHistoryBatchLookupsKeepCredentialTagsApart(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	key := make([]byte, 28)
	key[0] = 7
	for _, stmt := range []struct {
		query string
		args  []any
	}{
		{`INSERT INTO certs (id, slot, cert_index, cert_type)
 VALUES (1, 10, 0, 0), (2, 20, 0, 0), (3, 30, 0, 1)`, nil},
		{`INSERT INTO stake_registration
 (staking_key, credential_tag, certificate_id, added_slot)
 VALUES (?, 0, 1, 10), (?, 1, 2, 20)`, []any{key, key}},
		{`INSERT INTO stake_deregistration
 (staking_key, credential_tag, certificate_id, added_slot)
 VALUES (?, 1, 3, 30)`, []any{key}},
	} {
		_, err := store.writeDB.Exec(stmt.query, stmt.args...)
		require.NoError(t, err)
	}
	keyRef := models.NewStakeCredentialRef(0, key)
	scriptRef := models.NewStakeCredentialRef(1, key)
	refs := []models.StakeCredentialRef{scriptRef, keyRef}

	active, err := store.GetAccountsActiveAtSlot(refs, 25, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{
		keyRef.MapKey(): {}, scriptRef.MapKey(): {},
	}, active)
	active, err = store.GetAccountsActiveAtSlot(refs, 40, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{keyRef.MapKey(): {}}, active)

	slots, err := store.AccountLastWitnessSlots(refs, 40, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{
		keyRef.MapKey(): 10, scriptRef.MapKey(): 30,
	}, slots)
}
