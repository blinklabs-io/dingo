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

// TestRewardOutputSaveReadsOnlyDRepDelegatedCredentials saves reward outputs
// for accounts of which one delegates to a DRep. The save must keep that
// DRep's pending credit and must not read the live stake or the pending
// credits of the accounts without a DRep, which an output write cannot move.
func TestRewardOutputSaveReadsOnlyDRepDelegatedCredentials(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, recorder := newRecordingSQLiteStore(t)
	drep := []byte("drep-key-hash-28-bytes-pad00")
	for n := 1; n <= 3; n++ {
		acct := models.Account{StakingKey: powerKey(n), Active: true, AddedSlot: uint64(n)}
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	// readsUndelegated reports a live stake read, or a pending credit read
	// naming another credential than delegated (none when delegated is nil).
	readsUndelegated := func(start int, delegated []byte) bool {
		args := recorder.boundArgs()[start:]
		for i, query := range recorder.snapshot()[start:] {
			if strings.Contains(query, "reward_live_stake") {
				return true
			}
			if delegated == nil &&
				strings.Contains(query, "SELECT MIN(epoch) FROM reward_account_output") {
				return true
			}
			if !strings.Contains(query, "SUM(CAST(amount") {
				continue
			}
			for _, arg := range args[i] {
				if b, ok := arg.([]byte); ok && strings.HasPrefix(string(b), "stake-key-") &&
					string(b) != string(delegated) {
					return true
				}
			}
		}
		return false
	}

	start := len(recorder.snapshot())
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
		pendingOutput(1, 5, 100, true, 500),
		pendingOutput(2, 5, 200, true, 500),
		pendingOutput(3, 5, 300, true, 500),
	}, nil))
	require.False(t, readsUndelegated(start, nil),
		"output save read DRep power state with no account delegated")

	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.updateCertificateAccount(ctx, db, 0, powerKey(1), 20,
				certificateAccountState{active: true, drep: drep, drepType: 0})
		}))
	start = len(recorder.snapshot())
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
		pendingOutput(1, 6, 40, true, 600),
		pendingOutput(2, 6, 50, true, 600),
		pendingOutput(3, 6, 60, true, 600),
	}, nil))
	require.False(t, readsUndelegated(start, powerKey(1)),
		"output save read DRep power state of an account without a DRep")

	var amount int64
	require.NoError(t, store.writeDB.QueryRowContext(ctx,
		`SELECT amount FROM drep_pending_credit WHERE epoch = 6 AND drep = ?`, drep,
	).Scan(&amount))
	require.Equal(t, int64(40), amount)
	drift, err := store.drepPendingDrift(ctx)
	require.NoError(t, err)
	require.Empty(t, drift)
}
