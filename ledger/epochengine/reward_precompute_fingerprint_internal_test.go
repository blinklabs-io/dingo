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

package epochengine

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/stretchr/testify/require"
)

// A persisted precompute round must not be reused once either pool minimum
// differs, because both change the leader and member amounts it holds.
func TestRewardPrecomputeInputFingerprintCoversPoolMinima(t *testing.T) {
	t.Parallel()

	fingerprint := func(params rewards.Parameters) string {
		e := &Engine{}
		return e.rewardPrecomputeInputFingerprint(&StakeRewardPrecomputeRound{
			Pots:           &models.RewardAdaPots{},
			RewardSnapshot: &models.RewardSnapshot{},
			Params:         params,
		})
	}
	base := fingerprint(rewards.Parameters{})
	require.Equal(t, base, fingerprint(rewards.Parameters{}))
	require.NotEqual(t, base, fingerprint(rewards.Parameters{MinPoolCost: 1}))
	require.NotEqual(
		t,
		base,
		fingerprint(rewards.Parameters{MinPoolMargin: big.NewRat(1, 100)}),
	)
	// A changed operator floor reaches the split through MinPoolMargin, so a
	// precompute built under another floor must not be reused.
	require.NotEqual(
		t,
		fingerprint(rewards.Parameters{MinPoolMargin: big.NewRat(1, 100)}),
		fingerprint(rewards.Parameters{MinPoolMargin: big.NewRat(2, 100)}),
	)
}
