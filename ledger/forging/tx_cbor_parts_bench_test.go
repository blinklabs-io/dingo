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

import "testing"

func BenchmarkSplitTxCbor(b *testing.B) {
	input := preparationCandidates(b, 1)[0].Cbor
	b.ReportAllocs()
	for range b.N {
		if _, _, err := splitTxCbor(input); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDijkstraBlockTransactionCbor(b *testing.B) {
	input := preparationCandidates(b, 1)[0].Cbor
	b.ReportAllocs()
	for range b.N {
		if _, err := dijkstraBlockTransactionCbor(input); err != nil {
			b.Fatal(err)
		}
	}
}
