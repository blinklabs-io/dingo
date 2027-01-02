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

package mempool

import (
	"math/big"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// AllocsPerRun measures process-wide allocations, so this test stays serial.
func TestAdmittedFeeDensitySelectionAllocationBound(t *testing.T) {
	const count = 100
	txs := make([]MempoolTransaction, count)
	for i := range txs {
		txs[i] = MempoolTransaction{
			Cbor: make([]byte, 256),
			selection: &feeDensityMetadata{
				fee: big.NewInt(int64(i + 1)),
			},
		}
	}
	var ordered []MempoolTransaction
	allocs := testing.AllocsPerRun(100, func() {
		ordered, _ = orderByFeeDensity(txs, true, true)
	})
	runtime.KeepAlive(ordered)
	require.LessOrEqual(t, allocs, float64(count))
}

// Not t.Parallel: AllocsPerRun measures process-wide allocations.
func TestAdmittedFeeDensitySelectionProducerCapacity(t *testing.T) {
	txs := syntheticSelectionMetadata(1000, false)
	var ordered []MempoolTransaction
	allocs := testing.AllocsPerRun(100, func() {
		ordered, _ = orderByFeeDensity(txs, true, true)
	})
	runtime.KeepAlive(ordered)
	require.LessOrEqual(t, allocs, 1510.0)
}
