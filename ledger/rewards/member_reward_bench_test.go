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

package rewards

import (
	"math/big"
	"testing"
)

var memberRewardBenchmarkSink uint64

func BenchmarkMemberRewardChecked(b *testing.B) {
	margin := big.NewRat(1, 20)
	b.ReportAllocs()
	for b.Loop() {
		amount, err := memberRewardChecked(
			10_000_000_000,
			340_000_000,
			margin,
			1_500_000,
			10_000_000_000,
		)
		if err != nil {
			b.Fatal(err)
		}
		memberRewardBenchmarkSink = amount
	}
}

func BenchmarkLeaderRewardCheckedAcrossPools(b *testing.B) {
	const pools = 1000
	margin := big.NewRat(1, 20)
	var leaderWork leaderRewardWorkspace
	b.ReportAllocs()
	for b.Loop() {
		for i := range pools {
			amount, err := leaderRewardCheckedWithWorkspace(
				10_000_000_000+uint64(i)*13_371,
				340_000_000,
				margin,
				1_500_000+uint64(i)*17,
				10_000_000_000+uint64(i)*131,
				&leaderWork,
			)
			if err != nil {
				b.Fatal(err)
			}
			memberRewardBenchmarkSink = amount
		}
	}
}
