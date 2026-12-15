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

package ledger

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConwayRolloverTimesBoundaryStateRead pins that the DRep state and
// proposal vote reads taken for the governance boundary snapshot appear in
// the rollover phase telemetry, ahead of the governance phase.
func TestConwayRolloverTimesBoundaryStateRead(t *testing.T) {
	t.Parallel()

	fixture := newTreasuryRolloverFixture(t, 1_000)
	recorder := &epochBoundaryPhaseRecorder{}
	fixture.ls.config.Logger = slog.New(recorder)
	fixture.rollover(t, fixture.currentEpoch, fixture.currentPParams)

	boundaryRead, governance := -1, -1
	for i, phase := range recorder.snapshot() {
		switch phase.name {
		case "boundary_state_read":
			boundaryRead = i
		case "governance":
			governance = i
		}
	}
	require.NotEqual(t, -1, governance, "governance phase was not timed")
	require.NotEqual(t, -1, boundaryRead,
		"the boundary DRep state and vote reads ran outside any timed phase")
	require.Less(t, boundaryRead, governance)
}
