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

package ouroboros

import (
	"testing"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
)

func BenchmarkBlockfetchRawDisabledTracing(b *testing.B) {
	prior, enabled := tracing.CurrentConfig(), tracing.Enabled()
	tracing.Disable()
	b.Cleanup(func() {
		if enabled {
			tracing.Configure(prior)
		}
	})
	o := testOuroborosForDecodeCache(b)
	blockType, raw := benchConwayBlockFixture(b)
	ctx := blockfetch.CallbackContext{ConnectionId: testConnId()}
	if err := o.blockfetchClientBlockRaw(ctx, blockType, raw); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := o.blockfetchClientBlockRaw(ctx, blockType, raw); err != nil {
			b.Fatal(err)
		}
	}
}
