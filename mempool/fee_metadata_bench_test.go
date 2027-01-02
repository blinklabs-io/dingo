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
	"strconv"
	"testing"

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

var benchmarkFeeMetadata *feeDensityMetadata

func BenchmarkNewFeeDensityMetadata(b *testing.B) {
	inputs := make([]shelley.ShelleyTransactionInput, 4)
	for i := range inputs {
		inputs[i] = selectionTestInput(b, byte(i))
	}
	for _, outputs := range []int{1, 10, 50} {
		b.Run(strconv.Itoa(outputs), func(b *testing.B) {
			tx := newSelectionTx(b, selectionTxSpec{
				fee: 200_000, outputs: outputs, inputs: inputs,
			})
			decoded, err := gledger.NewTransactionFromCbor(tx.Type, tx.Cbor)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				benchmarkFeeMetadata = newFeeDensityMetadata(decoded)
			}
		})
	}
}
