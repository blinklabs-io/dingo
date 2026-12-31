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
	"context"
	"encoding/binary"
	"fmt"
	"math/big"
	"runtime"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

func syntheticSelectionMetadata(count int, chain bool) []MempoolTransaction {
	txs := make([]MempoolTransaction, count)
	var previous utxoref.Key
	for i := range txs {
		var key utxoref.Key
		binary.LittleEndian.PutUint64(key.TxId[:8], uint64(i))
		metadata := &feeDensityMetadata{
			fee:      big.NewInt(int64(i + 1)),
			produced: []utxoref.Key{key},
		}
		if chain && i > 0 {
			metadata.depends = []utxoref.Key{previous}
		}
		txs[i] = MempoolTransaction{Cbor: make([]byte, 256), selection: metadata}
		previous = key
	}
	return txs
}

func BenchmarkFeeDensityMetadataShape(b *testing.B) {
	for _, chain := range []bool{false, true} {
		name := "independent"
		if chain {
			name = "chain"
		}
		b.Run(name, func(b *testing.B) {
			txs := syntheticSelectionMetadata(1000, chain)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkFeeDensityOrdered, benchmarkDecodedTransactions = orderByFeeDensity(txs, true, true)
			}
		})
	}
}

var (
	benchmarkFeeDensityLess      bool
	benchmarkFeeDensityOrdered   []MempoolTransaction
	benchmarkDecodedTransactions []gledger.Transaction
)

func BenchmarkFeeDensityHeapLess(b *testing.B) {
	h := feeDensityHeap{
		candidates: []feeDensityCandidate{
			{fee: big.NewInt(200_000), size: 300},
			{fee: big.NewInt(300_000), size: 400},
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
		benchmarkFeeDensityOrdered, benchmarkDecodedTransactions = orderByFeeDensity(
			txs,
			true,
			false,
		)
		for i, decoded := range benchmarkDecodedTransactions {
			if decoded != nil &&
				(decoded.Type() != int(benchmarkFeeDensityOrdered[i].Type) ||
					!bytes.Equal(decoded.Cbor(), benchmarkFeeDensityOrdered[i].Cbor)) {
				b.Fatal("decoded transaction differs from ordered CBOR")
			}
		}
	}
}

func BenchmarkAdmittedFeeDensitySelection(b *testing.B) {
	const candidateCount = 1000
	txs := make([]MempoolTransaction, candidateCount)
	for i := range txs {
		input, err := shelley.NewShelleyTransactionInput(
			strings.Repeat("0", 64),
			i,
		)
		if err != nil {
			b.Fatal(err)
		}
		txs[i] = newSelectionTx(b, selectionTxSpec{
			fee: 200_000 + uint64(i), outputs: 1,
			inputs: []shelley.ShelleyTransactionInput{input},
		})
	}
	for _, consume := range []int{0, 100, 500, 1000} {
		b.Run(fmt.Sprint(consume), func(b *testing.B) {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			pool, err := NewFIFO(MempoolConfig{
				Validator: newMockValidator(), MempoolCapacity: 1 << 24,
				Selection: SelectionFeeDensity,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = pool.Stop(context.Background()) })
			for _, tx := range txs {
				if err := pool.AddTransaction(b.Context(), tx.Type, tx.Cbor); err != nil {
					b.Fatal(err)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			retained := float64(
				int64(after.HeapAlloc) - int64(before.HeapAlloc),
			)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ordered, decoded := pool.BlockCandidatesForForging()
				for i := range min(consume, len(ordered)) {
					if i < len(decoded) && decoded[i] != nil {
						continue
					}
					if _, err := gledger.NewTransactionFromCbor(ordered[i].Type, ordered[i].Cbor); err != nil {
						b.Fatal(err)
					}
				}
				benchmarkFeeDensityOrdered = ordered
			}
			b.ReportMetric(retained, "retained-B")
		})
	}
}

func BenchmarkAdmittedFeeDensityAdmission(b *testing.B) {
	const candidateCount = 1000
	txs := make([]MempoolTransaction, candidateCount)
	for i := range txs {
		input, err := shelley.NewShelleyTransactionInput(
			strings.Repeat("0", 64),
			i,
		)
		if err != nil {
			b.Fatal(err)
		}
		txs[i] = newSelectionTx(b, selectionTxSpec{
			fee: 200_000 + uint64(i), outputs: 1,
			inputs: []shelley.ShelleyTransactionInput{input},
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		pool, err := NewFIFO(MempoolConfig{
			Validator: newMockValidator(), MempoolCapacity: 1 << 24,
			Selection: SelectionFeeDensity,
		})
		if err != nil {
			b.Fatal(err)
		}
		for _, tx := range txs {
			if err := pool.AddTransaction(b.Context(), tx.Type, tx.Cbor); err != nil {
				b.Fatal(err)
			}
		}
		if err := pool.Stop(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
