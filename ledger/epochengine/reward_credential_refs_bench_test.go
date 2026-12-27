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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
)

var rewardCredentialRefsBenchSink []models.StakeCredentialRef

func BenchmarkRewardCredentialRefs(b *testing.B) {
	for _, size := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("refs=%d", size), func(b *testing.B) {
			inputs := make([]*models.RewardStakeInput, size)
			for i := range inputs {
				key := make([]byte, 28)
				binary.BigEndian.PutUint64(key[20:], uint64(size-i))
				inputs[i] = &models.RewardStakeInput{
					CredentialTag: uint8(i % 2),
					StakingKey:    key,
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				rewardCredentialRefsBenchSink = rewardCredentialRefs(nil, inputs)
			}
		})
	}
}
