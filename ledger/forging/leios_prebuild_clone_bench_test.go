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
	"fmt"
	"testing"
)

var (
	benchmarkClonedTransactions []MempoolTransaction
	benchmarkClonedBodies       [][]byte
)

func BenchmarkCloneLeiosPrebuildPrefix(b *testing.B) {
	for _, count := range []int{10, 64, 1024, 8854} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			txs := preparationCandidates(b, count)
			bodies := make([][]byte, count)
			for i := range txs {
				body, _, err := splitTxCbor(txs[i].Cbor)
				if err != nil {
					b.Fatal(err)
				}
				bodies[i] = body
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkClonedTransactions = cloneMempoolTransactions(txs)
				benchmarkClonedBodies = cloneTransactionBodies(bodies)
			}
		})
	}
}
