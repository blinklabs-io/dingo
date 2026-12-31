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
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
)

var benchmarkTransportResult ChainComparisonResult

func BenchmarkCompareTransportTie(b *testing.B) {
	cs := NewChainSelector(ChainSelectorConfig{})
	a, z := newTestConnectionId(1), newTestConnectionId(2)
	for _, tc := range []struct {
		name string
		a, b ouroboros.ConnectionId
		want ChainComparisonResult
	}{
		{name: "less", a: a, b: z, want: ChainABetter},
		{name: "greater", a: z, b: a, want: ChainBBetter},
		{name: "equal", a: a, b: a, want: ChainEqual},
	} {
		b.Run(tc.name, func(b *testing.B) {
			if got := cs.compareTransportLocked(tc.a, tc.b, false); got != tc.want {
				b.Fatalf("transport tie-breaker result: got %v, want %v", got, tc.want)
			}
			b.ReportAllocs()
			for b.Loop() {
				benchmarkTransportResult = cs.compareTransportLocked(tc.a, tc.b, false)
			}
		})
	}
}
