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
	"bytes"
	"math/big"
	"testing"

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

var (
	benchmarkFeeDensityLess      bool
	benchmarkFeeDensityOrdered   []MempoolTransaction
	benchmarkDecodedTransactions []gledger.Transaction
)

func BenchmarkFeeDensityHeapLess(b *testing.B) {
	h := feeDensityHeap{
		candidates: []feeDensityCandidate{
			{fee: big.NewInt(200_000), size: big.NewInt(300)},
			{fee: big.NewInt(300_000), size: big.NewInt(400)},
		},
		items: []int{0, 1},
	}
	b.ReportAllocs()
	for b.Loop() {
		benchmarkFeeDensityLess = h.Less(0, 1)
	}
}
func BenchmarkOrderByFeeDensity(b *testing.B) {
	b.StopTimer()
	const candidateCount = 1000
	txs := make([]MempoolTransaction, candidateCount)
	for i := range txs {
		txs[i] = newSelectionTx(b, selectionTxSpec{
			fee:     200_000 + uint64(i),
			outputs: 1,
			inputs: []shelley.ShelleyTransactionInput{
				selectionTestInput(b, byte(i)),
			},
		})
	}
	b.StartTimer()
	b.ReportAllocs()
	for b.Loop() {
		benchmarkFeeDensityOrdered = OrderByFeeDensity(txs)
	}
}

func BenchmarkOrderByFeeDensityForForging(b *testing.B) {
	b.StopTimer()
	const candidateCount = 1000
	txs := make([]MempoolTransaction, candidateCount)
	for i := range txs {
		txs[i] = newSelectionTx(b, selectionTxSpec{
			fee: 200_000 + uint64(i), outputs: 1,
			inputs: []shelley.ShelleyTransactionInput{
				selectionTestInput(b, byte(i)),
			},
		})
	}
	b.StartTimer()
	b.ReportAllocs()
	for b.Loop() {
		benchmarkFeeDensityOrdered, benchmarkDecodedTransactions = orderByFeeDensity(txs, true)
		for i, decoded := range benchmarkDecodedTransactions {
			if decoded != nil && (decoded.Type() != int(benchmarkFeeDensityOrdered[i].Type) ||
				!bytes.Equal(decoded.Cbor(), benchmarkFeeDensityOrdered[i].Cbor)) {
				b.Fatal("decoded transaction differs from ordered CBOR")
			}
		}
	}
}
