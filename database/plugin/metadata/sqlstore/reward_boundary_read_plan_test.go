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
// credential index is searched on (credential, epoch), and it does not walk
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
	args = append(args, int64(4), int64(5))
	query := store.dialect.Rebind(
		store.drepPower().pendingByEpochSQL(predicate, 2),
	)
	plan := queryPlan(t, store.readDB, query, args...)
	require.Contains(t, plan, "idx_reward_account_output_credential_epoch", plan)
	require.Contains(t, plan, "epoch=?", plan)
	require.NotContains(t, plan, "pending_round", plan)
}

// The epochs come from one index seek per epoch, never a walk of the
// unfolded credits.
func TestUnfoldedCreditEpochsSeekThePendingRoundIndex(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	plan := queryPlan(t, store.readDB, store.dialect.Rebind(
		`SELECT MIN(epoch) FROM reward_account_output
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE AND epoch > ?`,
	), int64(-1))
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
