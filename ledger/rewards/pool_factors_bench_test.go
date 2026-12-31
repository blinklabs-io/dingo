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

var poolFactorBenchmarkSink *big.Int
var apportionBenchmarkSink []uint64

func apportionBenchmarkRewards() []uint64 {
	const pools = 3000
	baseRewards := make([]uint64, pools)
	for i := range baseRewards {
		baseRewards[i] = 1_000_000_000 + uint64(i)*13_371
	}
	return baseRewards
}

func TestApportionFullPotAllocationBound(t *testing.T) {
	baseRewards := apportionBenchmarkRewards()
	allocs := testing.AllocsPerRun(10, func() {
		apportionBenchmarkSink = ApportionFullPot(
			baseRewards, 45_000_000_000_000_000,
		)
	})
	if allocs > 6000 {
		t.Fatalf("apportionment allocated %.0f times for 3000 pools", allocs)
	}
}

func BenchmarkApportionFullPot3000(b *testing.B) {
	baseRewards := apportionBenchmarkRewards()
	b.ReportAllocs()
	for b.Loop() {
		apportionBenchmarkSink = ApportionFullPot(
			baseRewards, 45_000_000_000_000_000,
		)
	}
}

func BenchmarkOptimalPoolRewardAcrossPools(b *testing.B) {
	const pools = 1000
	stakes := make([]uint64, pools)
	pledges := make([]uint64, pools)
	for i := range stakes {
		stakes[i] = 1_000_000 + uint64(i)*13_371
		pledges[i] = stakes[i] / 5
	}
	a0 := big.NewRat(3, 10)
	factors := prepareOptimalPoolRewardFactors(
		1_000_000_000_000, 500, a0, 10_000_000_000_000,
	)
	var optimalWork optimalPoolRewardWorkspace
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for i := range stakes {
			poolFactorBenchmarkSink = optimalPoolRewardCheckedWithFactors(
				factors, a0, stakes[i], pledges[i], 10_000_000_000_000, nil,
				&optimalWork,
			)
		}
	}
}
