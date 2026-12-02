//go:build linux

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

package benchci

import "math"

type centileFraction struct {
	Numerator   uint64
	Denominator uint64
}

// ioStandardCentiles matches Data.CDF.stdCentiles in cardano-node's locli.
func ioStandardCentiles() [29]centileFraction {
	return [29]centileFraction{
		{0, 1},
		{1, 100},
		{1, 20},
		{1, 10},
		{1, 5},
		{3, 10},
		{2, 5},
		{1, 2},
		{3, 5},
		{7, 10},
		{3, 4},
		{4, 5},
		{17, 20},
		{7, 8},
		{9, 10},
		{37, 40},
		{19, 20},
		{97, 100},
		{49, 50},
		{99, 100},
		{199, 200},
		{997, 1000},
		{499, 500},
		{999, 1000},
		{1999, 2000},
		{9997, 10000},
		{4999, 5000},
		{9999, 10000},
		{1, 1},
	}
}

// ioAdoptionCentiles matches the block-propagation adoptionCentiles set.
func ioAdoptionCentiles() [8]centileFraction {
	return [8]centileFraction{
		{1, 2},
		{4, 5},
		{9, 10},
		{23, 25},
		{47, 50},
		{24, 25},
		{49, 50},
		{1, 1},
	}
}

// ioCentileRank converts locli's binary64 zero-based
// min(floor(N*p), N-1) index to the one-based rank used by the bounded
// reducers. Callers validate a nonempty population and
// 0 <= numerator <= denominator before calling it.
func ioCentileRank(population, numerator, denominator uint64) uint64 {
	if numerator == 0 {
		return 1
	}
	if numerator == denominator {
		return population
	}
	centile := float64(numerator) / float64(denominator)
	index := math.Floor(float64(population) * centile)
	if index >= float64(population-1) {
		return population
	}
	return uint64(index) + 1
}
