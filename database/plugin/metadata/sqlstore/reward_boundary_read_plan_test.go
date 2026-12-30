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

// The epoch-boundary reads of pending reward credits and open stake input
// spans must not visit each credential's history. On the credential indexes
// alone each read fetches every historic row of the credential, and the cost
// grows with the epochs the credential has seen.

// The pending-credit read names the epochs holding an unfolded credit, so the
// partial credential index is searched on (credential, epoch), and it does not walk
// the unfolded credits of every credential through the pending-round index.
func TestPendingCreditsByEpochSeekTheUnfoldedEpochs(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	refs := []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, []byte{1}),
		models.NewStakeCredentialRef(0, []byte{2}),
	}
	predicate, args := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, store.credentialChunk(),
	)
	query, args := store.drepPower().pendingByEpochQuery(
		predicate, args, []any{int64(4), int64(5)},
	)
	plan := queryPlan(t, store.readDB, store.dialect.Rebind(query), args...)
	require.Contains(t, plan, "idx_reward_account_output_credential_unfolded", plan)
	require.Contains(t, plan, "epoch=?", plan)
	require.NotContains(t, plan, "pending_round", plan)
}

// The epochs come from one index seek per epoch, never a walk of the
// unfolded credits.
func TestUnfoldedCreditEpochsSeekThePendingRoundIndex(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	plan := queryPlan(t, store.readDB,
		store.dialect.Rebind(unfoldedEpochProbeSQL), int64(-1))
	require.Contains(t, plan, "idx_reward_account_output_pending_round", plan)
	require.Contains(t, plan, "epoch>?", plan)
}

func TestOpenSpanReadUsesTheOpenSpanIndex(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	refs := []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, []byte{1}),
		models.NewStakeCredentialRef(0, []byte{2}),
	}
	predicate, args := credentialRefsPredicate(
		"credential_tag", "staking_key", refs,
	)
	query := store.dialect.Rebind(store.openSpanReadSQL(predicate))
	plan := queryPlan(t, store.readDB, query, args...)
	require.Contains(t, plan, "idx_reward_stake_input_span_open", plan)
}

// Statistics taken early in a sync count a few rows a credential, and with
// them SQLite searches the credential index on the credential alone and
// filters the epoch per row, reading hundreds of rows a credential by the
// later epochs. The pending-credit read must still search on (credential,
// epoch). The counts are those of a preview IndexerDB caught up to slot 90M.
func TestPendingCreditsByEpochSeekTheEpochsUnderStaleStatistics(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	ctx := t.Context()
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	for _, statement := range []string{
		"ANALYZE",
		"DELETE FROM sqlite_stat1 WHERE tbl = 'reward_account_output'",
		`INSERT INTO sqlite_stat1 (tbl, idx, stat) VALUES
 ('reward_account_output', 'idx_reward_account_output_epoch_pool_cred_type', '3622447 434 3 3 1 1'),
 ('reward_account_output', 'idx_reward_account_output_credential_epoch', '3622447 1810282 6 1 1 1'),
 ('reward_account_output', 'idx_reward_account_output_credential_unfolded', '3622447 1810282 6 1 1 1'),
 ('reward_account_output', 'idx_reward_account_output_pending_round', '3622447 1810282 1810282 1204877 30'),
 ('reward_account_output', 'idx_reward_account_output_captured_slot', '3622447 434')`,
		"ANALYZE sqlite_schema",
	} {
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	refs := make([]models.StakeCredentialRef, 256)
	for i := range refs {
		refs[i] = models.NewStakeCredentialRef(0, []byte{byte(i), byte(i >> 8), 1})
	}
	predicate, predicateArgs := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, store.credentialChunk(),
	)
	epochs := []any{int64(1043), int64(1044), int64(1045)}

	// The epoch IN (...) form alone, which these statistics turn to a
	// search on the credential alone or to a walk of the pending round.
	inForm := `SELECT credential_tag, staking_key, epoch, SUM(amount)
FROM reward_account_output
WHERE ` + predicate + ` AND ` + credentialUnfoldedRewardCreditPredicate +
		` AND epoch IN (?, ?, ?)
GROUP BY credential_tag, staking_key, epoch`
	plan := connQueryPlan(t, conn, inForm,
		append(append([]any{}, predicateArgs...), epochs...)...)
	require.NotContains(t, plan, "staking_key=? AND epoch=?",
		"fixture must show the statistics defeating the search: %s", plan)

	query, args := store.drepPower().pendingByEpochQuery(
		predicate, predicateArgs, epochs,
	)
	plan = connQueryPlan(t, conn, query, args...)
	require.Contains(t, plan,
		"idx_reward_account_output_credential_unfolded (credential_tag=? AND staking_key=? AND epoch=?)",
		plan)
	require.NotContains(t, plan, "pending_round", plan)
}
