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
	"math"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const (
	pendingSumSQL = "staking_key, epoch,\n       SUM(CAST(amount"
	epochProbeSQL = "SELECT MIN(epoch) FROM reward_account_output"
)

// saveOutputsByPendingReads saves outputs one row at a time, taking the change
// to drep_pending_credit from the difference between each credential's pending
// credits read before and after the insert. It is the reference the save,
// which derives the change from the rows, is compared with.
func saveOutputsByPendingReads(
	t *testing.T,
	store *Store,
	outputs []*models.RewardAccountOutput,
) {
	t.Helper()
	ops := store.drepPower()
	for _, output := range outputs {
		params, err := rewardAccountOutputParams(output)
		require.NoError(t, err)
		ref := models.NewStakeCredentialRef(
			output.CredentialTag,
			output.StakingKey,
		)
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				keys, delegated, err := ops.delegatedPendingRefs(
					ctx,
					db,
					[]models.StakeCredentialRef{ref},
					ops.readDRepKeyChunk,
				)
				if err != nil {
					return err
				}
				pending := drepPendingBatch{}
				read := func(sign int64) error {
					if len(delegated) == 0 {
						return nil
					}
					epochs, err := ops.readUnfoldedCreditEpochs(ctx, db)
					if err != nil {
						return err
					}
					out := map[string]accountPower{ref.MapKey(): {ok: true}}
					if err := ops.readPendingByEpoch(ctx, db, delegated, epochs, out); err != nil {
						return err
					}
					pending.addAll(
						keys[ref.MapKey()],
						out[ref.MapKey()].pending,
						sign,
					)
					return nil
				}
				if err := read(-1); err != nil {
					return err
				}
				if err := store.insertRewardAccountOutputChunk(
					ctx, db, []sqlitequery.SaveRewardAccountOutputParams{params},
				); err != nil {
					return err
				}
				if err := read(1); err != nil {
					return err
				}
				return ops.flushDRepPending(ctx, db, pending)
			}))
	}
}

func deltaOutput(
	tag uint8,
	account int,
	epoch uint64,
	pool int,
	amount uint64,
) *models.RewardAccountOutput {
	return &models.RewardAccountOutput{
		CredentialTag: tag, StakingKey: powerKey(account),
		PoolKeyHash: deltaPoolKey(pool), RewardType: "member",
		Epoch: epoch, Amount: types.Uint64(amount), Spendable: true,
		CapturedSlot: epoch * 100, BoundarySlot: epoch * 100,
	}
}

func unspendable(o *models.RewardAccountOutput) *models.RewardAccountOutput {
	o.Spendable = false
	return o
}

func guardedOutput(o *models.RewardAccountOutput) *models.RewardAccountOutput {
	o.Guarded = true
	return o
}

// seedSaveDelta creates a DRep-delegated account (1), one with an expiration
// epoch (2), an always-abstain one (3), an undelegated one (4), an inactive one
// (5) and a delegated script credential sharing account 1's hash, then saves
// their epoch 5 credits. Account 1 also holds a non-spendable and a folded row,
// and epoch 8 holds nothing but a folded row.
func seedSaveDelta(t *testing.T, store *Store) {
	t.Helper()
	drepA := []byte("drep-a-credential-28-bytes-aaaa")
	drepB := []byte("drep-b-credential-28-bytes-bbbb")
	for _, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: drepA, Active: true},
		{StakingKey: powerKey(2), Drep: drepA, Active: true, ExpirationEpoch: 50},
		{StakingKey: powerKey(3), DrepType: models.DrepTypeAlwaysAbstain, Active: true},
		{StakingKey: powerKey(4), Active: true},
		{StakingKey: powerKey(5), Drep: drepA, Active: false},
		{
			StakingKey: powerKey(1), CredentialTag: 1, Drep: drepB,
			DrepType: 1, Active: true,
		},
	} {
		acct.AddedSlot = 10
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	outputs := []*models.RewardAccountOutput{
		unspendable(deltaOutput(0, 1, 5, 1, 70)),
		deltaOutput(0, 1, 5, 2, 90),
		deltaOutput(0, 1, 8, 0, 11),
		deltaOutput(1, 1, 5, 0, 600),
	}
	for n := 1; n <= 5; n++ {
		outputs = append(outputs, deltaOutput(0, n, 5, 0, uint64(100*n)))
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(ctx, store.dialect.Rebind(
				`UPDATE reward_account_output SET folded = TRUE
WHERE (epoch = 5 AND pool_key_hash = ?) OR epoch = 8`,
			), deltaPoolKey(2)); err != nil {
				return err
			}
			return store.drepPower().rebuildDRepPendingAll(ctx, db)
		}))
}

type saveDeltaScenario struct {
	name string
	// prior is saved on both stores before the compared save.
	prior   []*models.RewardAccountOutput
	outputs []*models.RewardAccountOutput
	// moves reports that the save changes drep_pending_credit.
	moves bool
}

func saveDeltaScenarios() []saveDeltaScenario {
	// More rows than one statement saves or looks up on any dialect.
	manyRows := func(amount uint64) []*models.RewardAccountOutput {
		var out []*models.RewardAccountOutput
		for account := 1; account <= 2; account++ {
			for epoch := uint64(6); epoch <= 7; epoch++ {
				for pool := 10; pool < 260; pool++ {
					out = append(out, deltaOutput(
						0, account, epoch, pool, amount+uint64(pool),
					))
				}
			}
		}
		return out
	}
	return []saveDeltaScenario{
		{
			name:    "fresh insert",
			outputs: []*models.RewardAccountOutput{deltaOutput(0, 1, 6, 0, 40)},
			moves:   true,
		},
		{
			name:    "replace counted amount",
			outputs: []*models.RewardAccountOutput{deltaOutput(0, 1, 5, 0, 7)},
			moves:   true,
		},
		{
			name: "replace counted with non-spendable",
			outputs: []*models.RewardAccountOutput{
				unspendable(deltaOutput(0, 1, 5, 0, 100)),
			},
			moves: true,
		},
		{
			name: "replace counted with guarded",
			outputs: []*models.RewardAccountOutput{
				guardedOutput(deltaOutput(0, 2, 5, 0, 200)),
			},
			moves: true,
		},
		{
			name:    "replace non-spendable with counted",
			outputs: []*models.RewardAccountOutput{deltaOutput(0, 1, 5, 1, 75)},
			moves:   true,
		},
		{
			name: "replace folded",
			outputs: []*models.RewardAccountOutput{
				deltaOutput(0, 1, 5, 2, 12345),
			},
			moves: false,
		},
		{
			name: "epoch without unfolded credits",
			outputs: []*models.RewardAccountOutput{
				deltaOutput(0, 1, 8, 1, 21), deltaOutput(0, 1, 9, 0, 22),
			},
			moves: true,
		},
		{name: "no contributing DRep", outputs: []*models.RewardAccountOutput{
			deltaOutput(0, 4, 5, 0, 1), deltaOutput(0, 5, 6, 0, 2),
		}, moves: false},
		{name: "mixed batch", outputs: []*models.RewardAccountOutput{
			deltaOutput(0, 1, 5, 0, 101), deltaOutput(1, 1, 5, 0, 601),
			deltaOutput(1, 1, 6, 0, 61), deltaOutput(0, 2, 6, 0, 62),
			deltaOutput(0, 3, 5, 0, 301), deltaOutput(0, 4, 6, 0, 63),
			deltaOutput(0, 1, 5, 2, 91),
		}, moves: true},
		{
			name: "duplicate keys, last wins",
			outputs: []*models.RewardAccountOutput{
				deltaOutput(0, 1, 5, 0, 1), deltaOutput(0, 1, 6, 0, 2),
				deltaOutput(
					0,
					1,
					5,
					0,
					3,
				), unspendable(deltaOutput(0, 1, 6, 0, 4)),
				deltaOutput(0, 1, 6, 0, 5),
			},
			moves: true,
		},
		{
			// PostgreSQL fails a cast of the stored amount to BIGINT; the
			// row counts toward no pending credit, so it is not cast.
			name: "replace non-spendable beyond int64",
			prior: []*models.RewardAccountOutput{
				unspendable(deltaOutput(0, 1, 10, 0, math.MaxUint64)),
			},
			outputs: []*models.RewardAccountOutput{
				unspendable(deltaOutput(0, 1, 10, 0, math.MaxUint64-1)),
			},
			moves: false,
		},
		{name: "many new rows", outputs: manyRows(1000), moves: true},
		{
			name: "many replaced rows", prior: manyRows(1000),
			outputs: manyRows(2000), moves: true,
		},
	}
}

// TestRewardOutputSaveDRepDeltaMatchesPendingReads saves each scenario on two
// identically seeded stores, one through SaveRewardAccountOutputs and one
// through the reference that reads the pending credits before and after, and
// requires the same pending tables without the save summing pending credits.
func TestRewardOutputSaveDRepDeltaMatchesPendingReads(t *testing.T) {
	t.Parallel()
	for _, scenario := range saveDeltaScenarios() {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			reference := newMigratedSQLiteStore(t)
			seedSaveDelta(t, store)
			seedSaveDelta(t, reference)
			seeded := testRewardOutputSaveDelta(t, store, reference, scenario)
			got, _ := readClaimDRepPending(t, store)
			if scenario.moves {
				require.NotEqual(t, seeded, got)
			} else {
				require.Equal(t, seeded, got)
			}
			// Neither the seed saves nor the scenario sums pending credits.
			for _, exec := range recorder.executions() {
				require.NotContains(t, exec.query, pendingSumSQL,
					"save summed the pending credits by epoch")
			}
		})
	}
}

// testRewardOutputSaveDelta applies scenario to two identically seeded stores,
// requires their pending tables to match, and returns the drep_pending_credit
// rows the compared save started from.
func testRewardOutputSaveDelta(
	t *testing.T,
	store, reference *Store,
	scenario saveDeltaScenario,
) map[string]int64 {
	t.Helper()
	require.NoError(t, store.SaveRewardAccountOutputs(scenario.prior, nil))
	require.NoError(t, reference.SaveRewardAccountOutputs(scenario.prior, nil))
	before, _ := readClaimDRepPending(t, store)
	require.NoError(t, store.SaveRewardAccountOutputs(scenario.outputs, nil))
	saveOutputsByPendingReads(t, reference, scenario.outputs)

	wantPending, wantExpiring := readClaimDRepPending(t, reference)
	gotPending, gotExpiring := readClaimDRepPending(t, store)
	require.Equal(t, wantPending, gotPending, "drep_pending_credit")
	require.Equal(t, wantExpiring, gotExpiring, "drep_expiring_pending_credit")
	drift, err := store.drepPendingDrift(t.Context())
	require.NoError(t, err)
	require.Empty(t, drift)
	return before
}

// TestRewardOutputSaveDoesNotReadPendingCredits requires a save for delegated
// credentials, including one replacing rows, to take the change from the rows:
// it neither probes the unfolded epochs nor sums pending credits, and looks up
// the rows it replaces by primary key.
func TestRewardOutputSaveDoesNotReadPendingCredits(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	seedSaveDelta(t, store)
	mark := len(recorder.executions())
	require.NoError(
		t,
		store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			deltaOutput(0, 1, 5, 0, 7), deltaOutput(0, 2, 6, 0, 8),
			deltaOutput(1, 1, 6, 0, 9),
		}, nil),
	)
	var lookups []recordedExecution
	for _, exec := range recorder.executions()[mark:] {
		require.NotContains(t, exec.query, pendingSumSQL,
			"save summed the pending credits by epoch")
		require.NotContains(t, exec.query, epochProbeSQL,
			"save probed the unfolded epochs")
		if strings.Contains(exec.query, "WITH saved_output") {
			lookups = append(lookups, exec)
		}
	}
	require.Len(t, lookups, 1, "one replaced-row lookup per chunk")
	_, name := classifySQLStatement(lookups[0].query)
	require.Equal(t, "GetReplacedRewardAccountOutputs", name)
	plan := queryPlan(t, store.writeDB, lookups[0].query, lookups[0].args...)
	require.Contains(t, plan, "SEARCH o USING")
	require.NotContains(t, plan, "SCAN o")
}

// TestRewardOutputSaveRejectsPendingOverflow saves two counted outputs of one
// delegated credential and epoch whose sum exceeds int64, which each fits
// alone. The save must fail and leave neither output nor any pending credit.
func TestRewardOutputSaveRejectsPendingOverflow(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedSaveDelta(t, store)
	seeded, _ := readClaimDRepPending(t, store)
	require.Error(t, store.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{
			deltaOutput(0, 1, 9, 1, 1<<62), deltaOutput(0, 1, 9, 2, 1<<62),
		}, nil,
	))
	got, _ := readClaimDRepPending(t, store)
	require.Equal(t, seeded, got)
	outputs, err := store.GetRewardAccountOutputs(9, nil)
	require.NoError(t, err)
	require.Empty(t, outputs)
}
