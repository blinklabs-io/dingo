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
	"strconv"
	"testing"
)

func BenchmarkEagernessFragmentStorage(b *testing.B) {
	for _, count := range []int{2, 10, 50} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			cs, _, _ := newLoEScenario(true, 20, 12)
			for i := 2; i < count; i++ {
				connId := newTestConnectionId(i + 100)
				feedLoEChain(cs, connId, "c", 1, 10)
				feedLoEChain(cs, connId, "p", 11, 12)
			}
			if limit := cs.EagernessLimit(); !limit.Intersected {
				b.Fatalf("limit not exercised: %+v", limit)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cs.mutex.Lock()
				cs.computeEagernessLimitLocked(nil, cs.localTip)
				cs.mutex.Unlock()
			}
		})
	}
}

