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

// TestRewardStakeInputSetMatchesFullRowsOnEngines runs the stake input
// scenario on PostgreSQL and MySQL, so the span statements and the migration
// that creates their tables run on each real backend.
func TestRewardStakeInputSetMatchesFullRowsOnEngines(t *testing.T) {
	t.Parallel()
	for _, engine := range []string{"postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			t.Parallel()
			full := newAssetIntegrationStore(t, engine)
			delta := newAssetIntegrationStore(t, engine)
			runStakeInputSetScenario(t, full, delta)
		})
	}
}
