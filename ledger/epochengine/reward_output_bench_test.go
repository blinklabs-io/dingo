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

var rewardOutputBenchmarkSink []*models.RewardAccountOutput

func BenchmarkRewardAccountOutputs(b *testing.B) {
	const count = 5000
	input := make([]rewards.AccountReward, count)
	for i := range input {
		binary.BigEndian.PutUint64(
			input[i].Credential.Hash[rewards.CredentialHashSize-8:],
			uint64(i),
		)
		input[i].PoolID[0] = byte(i % 100)
		input[i].Type = rewards.RewardTypeMember
		input[i].Amount = uint64(i + 1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rewardOutputBenchmarkSink = rewardAccountOutputs(4, 100, 200, input)
	}
}
