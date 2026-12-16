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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/stretchr/testify/require"
)

// Only a zero leader row of a round with no pool outputs may lack its pool
// output; anywhere else the recheck must treat the missing output as corrupt.
func TestEmptyRoundZeroLeader(t *testing.T) {
	t.Parallel()
	leader := string(rewards.RewardTypeLeader)
	member := string(rewards.RewardTypeMember)
	for _, tc := range []struct {
		name        string
		amount      uint64
		rewardType  string
		poolOutputs int
		want        bool
	}{
		{"zero leader, no pool outputs", 0, leader, 0, true},
		{"zero leader, round has pool outputs", 0, leader, 3, false},
		{"zero member, no pool outputs", 0, member, 0, false},
		{"positive leader, no pool outputs", 5, leader, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			output := &models.RewardAccountOutput{
				RewardType: tc.rewardType,
			}
			output.Amount = types.Uint64(tc.amount)
			require.Equal(t, tc.want, emptyRoundZeroLeader(output, tc.poolOutputs))
		})
	}
}
