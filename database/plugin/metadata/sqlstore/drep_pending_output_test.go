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
	// naming another credential than delegated (none when delegated is nil),
	// and whether a pending credit read named delegated. It reads executions,
	// not prepares, so a prepared pending read's bound credentials are seen.
	readsUndelegated := func(start int, delegated []byte) (bool, bool) {
		sawDelegated := false
		for _, exec := range recorder.executions()[start:] {
			query := exec.query
			if strings.Contains(query, "reward_live_stake") {
				return true, sawDelegated
			}
			if delegated == nil &&
				strings.Contains(query, "SELECT MIN(epoch) FROM reward_account_output") {
				return true, sawDelegated
			}
			if !strings.Contains(query, "SUM(CAST(amount") {
				continue
			}
			for _, arg := range exec.args {
				b, ok := arg.([]byte)
				if !ok || !strings.HasPrefix(string(b), "stake-key-") {
					continue
				}
				if string(b) != string(delegated) {
					return true, sawDelegated
				}
				sawDelegated = true
			}
		}
		return false, sawDelegated
	}

	start := len(recorder.executions())
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
		pendingOutput(1, 5, 100, true, 500),
		pendingOutput(2, 5, 200, true, 500),
		pendingOutput(3, 5, 300, true, 500),
	}, nil))
	undelegated, _ := readsUndelegated(start, nil)
	require.False(t, undelegated,
		"output save read DRep power state with no account delegated")

	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.updateCertificateAccount(ctx, db, 0, powerKey(1), 20,
				certificateAccountState{active: true, drep: drep, drepType: 0})
		}))
	start = len(recorder.executions())
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
		pendingOutput(1, 6, 40, true, 600),
		pendingOutput(2, 6, 50, true, 600),
		pendingOutput(3, 6, 60, true, 600),
	}, nil))
	undelegated, sawDelegated := readsUndelegated(start, powerKey(1))
	require.False(t, undelegated,
		"output save read DRep power state of an account without a DRep")
	// The control: the recorder sees the bound credentials of these reads.
	require.True(t, sawDelegated,
		"output save recorded no pending credit read of the delegated account")

	var amount int64
	require.NoError(t, store.writeDB.QueryRowContext(ctx,
		`SELECT amount FROM drep_pending_credit WHERE epoch = 6 AND drep = ?`, drep,
	).Scan(&amount))
	require.Equal(t, int64(40), amount)
	drift, err := store.drepPendingDrift(ctx)
	require.NoError(t, err)
	require.Empty(t, drift)
}

// TestRewardCreditClaimReadsOnlyDRepDelegatedCredentials claims a credited
// round's outputs for accounts of which one delegates to a DRep. Folding the
// claimed outputs moves only that DRep's pending credit, so the claim must not
// read DRep power state or the pending credits of the accounts without a
// DRep.
func TestRewardCreditClaimReadsOnlyDRepDelegatedCredentials(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, recorder := newRecordingSQLiteStore(t)
	drep := []byte("drep-key-hash-28-bytes-pad01")
	for n := 1; n <= 3; n++ {
		acct := models.Account{StakingKey: powerKey(n), Active: true, AddedSlot: uint64(n)}
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.updateCertificateAccount(ctx, db, 0, powerKey(1), 20,
				certificateAccountState{active: true, drep: drep, drepType: 0})
		}))
	var outputs []*models.RewardAccountOutput
	for n := 1; n <= 3; n++ {
		outputs = append(outputs,
			pendingOutput(n, 5, uint64(100*n), true, 500),
			pendingOutput(n, 6, uint64(10*n), true, 600),
		)
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))

	start := len(recorder.executions())
	claimed, err := store.ClaimUnfoldedRewardCredits(5, 10, nil)
	require.NoError(t, err)
	require.Len(t, claimed, 3)
	// The delegated credential's pending read is the control: it shows the
	// recorder sees the bound credentials of these reads at all.
	sawDelegated := false
	for _, exec := range recorder.executions()[start:] {
		require.NotContains(t, exec.query, "FROM account a\nLEFT JOIN reward_live_stake",
			"claim read DRep power state")
		if !strings.Contains(exec.query, "SUM(CAST(amount") {
			continue
		}
		for _, arg := range exec.args {
			if b, ok := arg.([]byte); ok && strings.HasPrefix(string(b), "stake-key-") {
				require.Equal(t, string(powerKey(1)), string(b),
					"claim read the pending credits of an account without a DRep")
				sawDelegated = true
			}
		}
	}
	require.True(t, sawDelegated,
		"claim recorded no pending credit read of the delegated account")

	var amount int64
	require.NoError(t, store.writeDB.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(amount), 0) FROM drep_pending_credit WHERE epoch = 5 AND drep = ?`, drep,
	).Scan(&amount))
	require.Zero(t, amount)
	require.NoError(t, store.writeDB.QueryRowContext(ctx,
		`SELECT amount FROM drep_pending_credit WHERE epoch = 6 AND drep = ?`, drep,
	).Scan(&amount))
	require.Equal(t, int64(10), amount)
	drift, err := store.drepPendingDrift(ctx)
	require.NoError(t, err)
	require.Empty(t, drift)
}
