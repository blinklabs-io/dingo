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
	"regexp"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// seedDRepVotingPowerFixture delegates accounts to the key-hash and the
// script-hash DRep sharing hash target, and to other DReps, gives every
// account live and spent UTxOs, a reward balance and a reward_live_stake row
// equal to its live UTxO sum, then gathers planner statistics.
func seedDRepVotingPowerFixture(t *testing.T, store *Store, target []byte) {
	t.Helper()
	const accounts, utxos = 3000, 12000
	for _, stmt := range []struct {
		query string
		args  []any
	}{
		{`
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
INSERT INTO account (staking_key, credential_tag, added_slot, created_slot,
  reward, drep, drep_type, active, expiration_epoch)
SELECT zeroblob(24) || char(i / 256 + 1, i % 256 + 1, 7, 7), i % 2, 10, 10,
  CAST(i * 3 AS TEXT),
  CASE WHEN i <= 600 THEN ?2 WHEN i <= 1500 THEN zeroblob(27) || char(i % 90 + 1)
       ELSE NULL END,
  CASE WHEN i <= 400 THEN 0 WHEN i <= 600 THEN 1 WHEN i <= 1500 THEN 0
       WHEN i % 2 = 0 THEN 2 ELSE 3 END,
  i % 25 != 0, CASE WHEN i % 7 = 0 THEN 5 ELSE 0 END
FROM n`, []any{accounts, target}},
		{`
INSERT INTO credential (hash) SELECT DISTINCT staking_key FROM account
WHERE true
ON CONFLICT (hash) DO NOTHING`, nil},
		{`
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
INSERT INTO utxo (id, tx_id, output_idx, staking_key_id, credential_tag,
  added_slot, amount)
SELECT i, zeroblob(28) || char(i / 65536 + 1, i / 256 % 256 + 1, i % 256 + 1, 9),
  0, c.id, a.credential_tag, i, CAST(1000 + i AS TEXT)
FROM n JOIN account a ON a.id = 1 + i % ?
JOIN credential c ON c.hash = a.staking_key`, []any{utxos, accounts}},
		{`
WITH RECURSIVE n(i) AS (SELECT 3 UNION ALL SELECT i + 3 FROM n WHERE i + 3 <= ?)
INSERT INTO utxo_spend (utxo_id, slot) SELECT i, i + 1 FROM n`, []any{utxos}},
		{`
INSERT INTO reward_live_stake (staking_key, credential_tag, utxo_stake,
  reward_stake, total_stake, registered, updated_slot, calculation_version)
SELECT a.staking_key, a.credential_tag,
  CAST(COALESCE((SELECT SUM(CAST(u.amount AS INTEGER)) FROM utxo u
    WHERE u.credential_tag = a.credential_tag
      AND u.staking_key_id = (SELECT id FROM credential WHERE hash = a.staking_key) AND ` + liveUtxoOf("u.id") + `), 0) AS TEXT),
  a.reward, '0', TRUE, 1, ?
FROM account a`, []any{models.RewardStakeCalculationVersion}},
		{"ANALYZE", nil},
	} {
		_, err := store.writeDB.Exec(stmt.query, stmt.args...)
		require.NoError(t, err, stmt.query)
	}
	// The rows above bypass the writers that keep drep_voting_power.
	require.NoError(t, rebuildDRepVotingPower(store))
}

// drepVotingPowerOracle sums, straight from the account and utxo rows, the
// live UTxO balance plus reward balance of every active account delegated to
// the DRep and not expired before expiryEpoch.
func drepVotingPowerOracle(
	t *testing.T,
	store *Store,
	tag uint8,
	target []byte,
	expiryEpoch uint64,
) uint64 {
	t.Helper()
	var power uint64
	require.NoError(t, store.writeDB.QueryRow(`
SELECT COALESCE(SUM(CAST(a.reward AS INTEGER) + COALESCE((
  SELECT SUM(CAST(u.amount AS INTEGER)) FROM utxo u
  WHERE u.credential_tag = a.credential_tag
    AND u.staking_key_id = (SELECT id FROM credential WHERE hash = a.staking_key) AND `+liveUtxoOf("u.id")+`), 0)), 0)
FROM account a
WHERE a.drep = ? AND a.drep_type = ? AND a.active
  AND (? = 0 OR a.expiration_epoch = 0 OR a.expiration_epoch >= ?)`,
		target, tag, expiryEpoch, expiryEpoch).Scan(&power))
	return power
}

// TestGetDRepVotingPowerSeeksDelegators drives the single-DRep voting-power
// read on a store that keeps utxo rows, as the API's IndexerDB does, and
// explains every statement it issued. Its cost must follow the DRep's
// delegators: a plan that walks utxo and probes account for each live output
// grows with the whole UTxO set instead. The total must stay the exact live
// UTxO plus reward balance of the DRep's own delegators, apart from the
// script-hash DRep sharing its hash, with and without the CIP-0163 gate, and
// whether or not every delegator has a reward_live_stake row.
func TestGetDRepVotingPowerSeeksDelegators(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	target := bytesRepeat(0xab, 28)
	seedDRepVotingPowerFixture(t, store, target)
	utxoOrAccountScan := regexp.MustCompile(`(?m)^SCAN (utxo|account|a|ax)\b`)

	check := func(t *testing.T, tag uint8, expiryEpoch uint64) {
		t.Helper()
		want := drepVotingPowerOracle(t, store, tag, target, expiryEpoch)
		require.NotZero(t, want)
		mark := len(recorder.snapshot())
		got, err := store.GetDRepVotingPower(tag, target, expiryEpoch, nil)
		require.NoError(t, err)
		require.Equal(t, want, got)
		statements := recorder.snapshot()[mark:]
		bound := recorder.boundArgs()[mark:]
		require.NotEmpty(t, statements)
		for i, statement := range statements {
			if !strings.Contains(statement, "account") {
				continue
			}
			// The bound values, not NULLs: with sampled statistics SQLite
			// rates drep = NULL as matching every account without a DRep credential and
			// plans a LIMIT 1 read as a scan expected to stop at once.
			args := bound[i]
			if len(args) != strings.Count(statement, "?") {
				args = make([]any, strings.Count(statement, "?"))
			}
			plan := queryPlan(t, store.writeDB, statement, args...)
			require.NotRegexp(t, utxoOrAccountScan, plan,
				"statement: %s", statement)
		}
	}

	for _, tc := range []struct {
		name        string
		tag         uint8
		expiryEpoch uint64
	}{
		{"key hash", 0, 0},
		{"script hash", 1, 0},
		{"key hash gated", 0, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check(t, tc.tag, tc.expiryEpoch)
		})
	}

	// A delegator without a current reward_live_stake row sends the DRep to
	// the UTxO-summing query, which must also start from the delegators.
	_, err := store.writeDB.Exec(`
DELETE FROM reward_live_stake WHERE id = (
  SELECT rls.id FROM reward_live_stake rls
  JOIN account a ON a.credential_tag = rls.credential_tag
   AND a.staking_key = rls.staking_key
  WHERE a.drep = ? AND a.drep_type = 0 AND a.active LIMIT 1)`, target)
	require.NoError(t, err)
	require.NoError(t, rebuildDRepVotingPower(store))
	t.Run("incomplete live stake", func(t *testing.T) {
		check(t, 0, 0)
		check(t, 0, 6)
	})
}
