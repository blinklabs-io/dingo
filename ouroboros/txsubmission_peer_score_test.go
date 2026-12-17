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

package ouroboros

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTxsubmissionPeerScoreAcceptedReducesBeforeRejectedPenalty(t *testing.T) {
	t.Parallel()
	s := txsubmissionPeerScore{score: 3}
	s.observeBatch(2, 2)
	assert.InDelta(t, 3.0, s.score, 1e-9)

	s = txsubmissionPeerScore{score: 1}
	s.observeBatch(5, 2)
	assert.InDelta(t, 2.0, s.score, 1e-9,
		"reward beyond the existing score is discarded, not banked")
}

func TestTxsubmissionPeerScoreBounds(t *testing.T) {
	t.Parallel()
	var s txsubmissionPeerScore
	s.observeBatch(100, 0)
	assert.Zero(t, s.score)
	s.observeBatch(0, 1000)
	assert.InDelta(t, txsubmissionPeerScoreMax, s.score, 1e-9)
}

func TestTxsubmissionPeerScoreClaimDelay(t *testing.T) {
	t.Parallel()
	var s txsubmissionPeerScore
	assert.Zero(t, s.claimDelay())
	s.observeBatch(0, 4)
	assert.Zero(t, s.claimDelay(), "below the threshold")
	s.observeBatch(0, 1)
	assert.Equal(t, txsubmissionBaseBackoff, s.claimDelay())
	s.observeBatch(0, 1)
	assert.Equal(t, 2*txsubmissionBaseBackoff, s.claimDelay())
	s.observeBatch(0, 1000)
	assert.Equal(t, txsubmissionMaxBackoff, s.claimDelay())
	s.observeBatch(1000, 0)
	assert.Zero(t, s.claimDelay(), "accepted transactions restore priority")
}
