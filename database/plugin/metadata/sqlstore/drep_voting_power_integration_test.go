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

import "testing"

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
