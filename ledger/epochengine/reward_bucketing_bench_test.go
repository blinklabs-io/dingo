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
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/rewards"
)

var bucketingStringSink map[string][]*models.RewardStakeInput
var bucketingPoolSink map[rewards.PoolID][]*models.RewardStakeInput

func BenchmarkRewardStakeInputBucketing(b *testing.B) {
	inputs := make([]*models.RewardStakeInput, 100_000)
	for i := range inputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key[20:], uint64(i/1000))
		inputs[i] = &models.RewardStakeInput{PoolKeyHash: key}
	}
	b.Run("strings", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			groups := make(map[string][]*models.RewardStakeInput, 100)
			for _, input := range inputs {
				key := string(input.PoolKeyHash)
				groups[key] = append(groups[key], input)
			}
			bucketingStringSink = groups
		}
	})
	b.Run("poolID", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			groups := make(map[rewards.PoolID][]*models.RewardStakeInput, 100)
			for _, input := range inputs {
				if len(input.PoolKeyHash) != len(rewards.PoolID{}) {
					continue
				}
				var key rewards.PoolID
				copy(key[:], input.PoolKeyHash)
				groups[key] = append(groups[key], input)
			}
			bucketingPoolSink = groups
		}
	})
}
