// Copyright 2027 Blink Labs Software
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

package types_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
)

var blobKeyBenchmarkSink []byte

// Not t.Parallel: AllocsPerRun measures process-wide allocation counters.
func TestBlobKeyBuildersSingleAllocation(t *testing.T) {
	hash := bytes.Repeat([]byte{0xab}, 32)
	for _, tc := range []struct {
		name  string
		build func() []byte
		want  []byte
	}{
		{
			name:  "block",
			build: func() []byte { return types.BlockBlobKey(42, hash) },
			want:  append(append([]byte("bp"), 0, 0, 0, 0, 0, 0, 0, 42), hash...),
		},
		{
			name:  "index",
			build: func() []byte { return types.BlockBlobIndexKey(42) },
			want:  []byte{'b', 'i', 0, 0, 0, 0, 0, 0, 0, 42},
		},
		{
			name:  "utxo",
			build: func() []byte { return types.UtxoBlobKey(hash, 1) },
			want:  append(append([]byte("u"), hash...), 0, 0, 0, 1),
		},
		{
			name:  "transaction",
			build: func() []byte { return types.TxBlobKey(hash) },
			want:  append([]byte("t"), hash...),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.build(); !bytes.Equal(got, tc.want) {
				t.Fatalf("key = %x, want %x", got, tc.want)
			}
			allocs := testing.AllocsPerRun(100, func() {
				blobKeyBenchmarkSink = tc.build()
			})
			if allocs > 1 {
				t.Fatalf("key builder allocated %.0f times", allocs)
			}
		})
	}
}

func BenchmarkBlobKeyBuilders(b *testing.B) {
	hash := make([]byte, 32)
	b.Run("block", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			blobKeyBenchmarkSink = types.BlockBlobKey(42, hash)
		}
	})
	b.Run("index", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			blobKeyBenchmarkSink = types.BlockBlobIndexKey(42)
		}
	})
	b.Run("utxo", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			blobKeyBenchmarkSink = types.UtxoBlobKey(hash, 1)
		}
	})
	b.Run("transaction", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			blobKeyBenchmarkSink = types.TxBlobKey(hash)
		}
	})
}
