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

package chainselection

import (
	"fmt"
	"testing"
)

func BenchmarkBestKnownBlockNumberGenesis(b *testing.B) {
	for _, peerCount := range []int{10, 50} {
		b.Run(fmt.Sprintf("peers=%d", peerCount), func(b *testing.B) {
			cs := NewChainSelector(ChainSelectorConfig{
				GenesisMode:        true,
				SecurityParam:      20,
				GenesisWindowSlots: 100,
			})
			for i := range peerCount {
				feedChain(cs, corrConn(i+1), "shared", 910, 1000, 10)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if best := cs.bestKnownBlockNumber(); best != 100 {
					b.Fatalf("best known block = %d, want 100", best)
				}
			}
		})
	}
}
