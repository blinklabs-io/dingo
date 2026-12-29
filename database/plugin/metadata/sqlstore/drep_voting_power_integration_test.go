//go:build dingo_db_integration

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
	"testing"

	"github.com/stretchr/testify/require"
)

// The Postgres and MySQL twins run the maintenance scenario, including the
// full-table rebuild statement, on a schema migrated through the registry.
func TestPostgresDRepVotingPowerMaintained(t *testing.T) {
	testDRepVotingPowerScenario(t, newAssetIntegrationStore(t, "postgres"))
}

func TestMySQLDRepVotingPowerMaintained(t *testing.T) {
	testDRepVotingPowerScenario(t, newAssetIntegrationStore(t, "mysql"))
}

func TestPostgresDRepPendingCreditMaintained(t *testing.T) {
	testDRepPendingCreditScenario(t, newAssetIntegrationStore(t, "postgres"))
}

func TestMySQLDRepPendingCreditMaintained(t *testing.T) {
	testDRepPendingCreditScenario(t, newAssetIntegrationStore(t, "mysql"))
}

func TestPostgresRewardOutputSaveDRepDelta(t *testing.T) {
	t.Parallel()
	testRewardOutputSaveDeltaScenarios(t, "postgres")
}

func TestMySQLRewardOutputSaveDRepDelta(t *testing.T) {
	t.Parallel()
	testRewardOutputSaveDeltaScenarios(t, "mysql")
}

// testRewardOutputSaveDeltaScenarios applies the scenarios in turn to one
// store, since migrating a store takes minutes on MySQL, and requires the
// pending tables after each save to equal their rebuild from the outputs and
// accounts. TestRewardOutputSaveDRepDeltaMatchesPendingReads compares the same
// scenarios with the reads the save replaced.
func testRewardOutputSaveDeltaScenarios(t *testing.T, engine string) {
	t.Helper()
	store := newAssetIntegrationStore(t, engine)
	seedSaveDelta(t, store)
	seeded, _ := readClaimDRepPending(t, store)
	require.NotEmpty(t, seeded, "seed left no pending credit")
	for _, scenario := range saveDeltaScenarios() {
		require.NoError(t, store.SaveRewardAccountOutputs(scenario.prior, nil))
		require.NoError(
			t,
			store.SaveRewardAccountOutputs(scenario.outputs, nil),
			scenario.name,
		)
		gotPending, gotExpiring := readClaimDRepPending(t, store)
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.drepPower().rebuildDRepPendingAll(ctx, db)
			}))
		wantPending, wantExpiring := readClaimDRepPending(t, store)
		require.Equal(t, wantPending, gotPending,
			"%s: drep_pending_credit", scenario.name)
		require.Equal(t, wantExpiring, gotExpiring,
			"%s: drep_expiring_pending_credit", scenario.name)
	}
}

func TestPostgresGatedDRepVotingPowerMatchesTheDelegatorScan(t *testing.T) {
	testGatedDRepVotingPowerScenario(t, newAssetIntegrationStore(t, "postgres"), 2)
}

func TestMySQLGatedDRepVotingPowerMatchesTheDelegatorScan(t *testing.T) {
	testGatedDRepVotingPowerScenario(t, newAssetIntegrationStore(t, "mysql"), 3)
}

func TestPostgresGatedPoolCaptureMatchesTheScan(t *testing.T) {
	testGatedPoolCaptureScenario(t, newAssetIntegrationStore(t, "postgres"), 2)
}

func TestMySQLGatedPoolCaptureMatchesTheScan(t *testing.T) {
	testGatedPoolCaptureScenario(t, newAssetIntegrationStore(t, "mysql"), 3)
}

func TestPostgresDeleteRewardOutputsForEpochClearsExpiringPendingCredit(t *testing.T) {
	t.Parallel()
	testDeleteRewardOutputsForEpochExpiring(t, newAssetIntegrationStore(t, "postgres"))
}

func TestMySQLDeleteRewardOutputsForEpochClearsExpiringPendingCredit(t *testing.T) {
	t.Parallel()
	testDeleteRewardOutputsForEpochExpiring(t, newAssetIntegrationStore(t, "mysql"))
}
