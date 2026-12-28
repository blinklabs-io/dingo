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

package forging

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Not t.Parallel: testing.AllocsPerRun measures process-wide allocations.
func TestLeiosPrebuildCloneIsolationAndAllocation(t *testing.T) {
	sourceTxs := []MempoolTransaction{
		{Cbor: []byte{1, 2}},
		{Cbor: []byte{3, 4}},
		{Cbor: []byte{5, 6}},
	}
	sourceBodies := [][]byte{{7, 8}, {9, 10}, {11, 12}}
	var clonedTxs []MempoolTransaction
	var clonedBodies [][]byte
	allocs := testing.AllocsPerRun(100, func() {
		clonedTxs = cloneMempoolTransactions(sourceTxs)
		clonedBodies = cloneTransactionBodies(sourceBodies)
	})
	if allocs > 4 {
		t.Fatalf("cloning allocations = %g, want at most 4", allocs)
	}

	for i := range sourceTxs {
		require.Equal(t, sourceTxs[i].Cbor, clonedTxs[i].Cbor)
		require.Equal(t, sourceBodies[i], clonedBodies[i])
		require.Equal(t, len(clonedTxs[i].Cbor), cap(clonedTxs[i].Cbor))
		require.Equal(t, len(clonedBodies[i]), cap(clonedBodies[i]))
	}
	secondTxs := cloneMempoolTransactions(sourceTxs)
	secondBodies := cloneTransactionBodies(sourceBodies)
	clonedTxs[0].Cbor[0] = 42
	clonedBodies[0][0] = 43
	require.Equal(t, byte(1), sourceTxs[0].Cbor[0])
	require.Equal(t, byte(7), sourceBodies[0][0])
	require.Equal(t, byte(3), clonedTxs[1].Cbor[0])
	require.Equal(t, byte(9), clonedBodies[1][0])
	require.Equal(t, byte(1), secondTxs[0].Cbor[0])
	require.Equal(t, byte(7), secondBodies[0][0])
	sourceTxs[2].Cbor[0] = 44
	sourceBodies[2][0] = 45
	require.Equal(t, byte(5), clonedTxs[2].Cbor[0])
	require.Equal(t, byte(11), clonedBodies[2][0])

	require.Nil(t, cloneMempoolTransactions(nil))
	require.Nil(t, cloneTransactionBodies(nil))
	emptyTxs := cloneMempoolTransactions([]MempoolTransaction{
		{Cbor: nil}, {Cbor: []byte{}},
	})
	emptyBodies := cloneTransactionBodies([][]byte{nil, {}})
	require.Nil(t, emptyTxs[0].Cbor)
	require.NotNil(t, emptyTxs[1].Cbor)
	require.Nil(t, emptyBodies[0])
	require.NotNil(t, emptyBodies[1])
}
