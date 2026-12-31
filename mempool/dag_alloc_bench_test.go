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
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

var benchmarkDAG *transactionDAG

func dagAllocationFixture(count int, chain bool) []appliedTx {
	txs := make([]appliedTx, count)
	var previous utxoref.Key
	for i := range txs {
		var key utxoref.Key
		binary.LittleEndian.PutUint64(key.TxId[:8], uint64(i))
		txs[i] = appliedTx{
			hash:    strconv.Itoa(i),
			created: map[utxoref.Key]lcommon.Utxo{key: {}},
		}
		if chain && i > 0 {
			txs[i].consumed = []utxoref.Key{previous}
		}
		previous = key
	}
	return txs
}

func BenchmarkTransactionDAGAdd(b *testing.B) {
	for _, chain := range []bool{false, true} {
		name := "independent"
		if chain {
			name = "chain"
		}
		b.Run(name, func(b *testing.B) {
			txs := dagAllocationFixture(1000, chain)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				graph := newTransactionDAG()
				for _, tx := range txs {
					graph.add(tx)
				}
				benchmarkDAG = graph
			}
		})
	}
}
