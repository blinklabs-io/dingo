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

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

func TestDijkstraBodySizeMatchesEncoding(t *testing.T) {
	t.Parallel()
	largeTx, err := cbor.Encode(make([]byte, 100))
	require.NoError(t, err)
	emptyBody, err := encodeDijkstraBlockBodyCbor(nil, nil)
	require.NoError(t, err)
	size := uint64(len(emptyBody))
	transactions := make([]cbor.RawMessage, 0, 257)
	values := []cbor.RawMessage{nil, {0x00}, largeTx}
	for count := range 257 {
		transaction := values[count%len(values)]
		size = dijkstraBodySizeWithTransaction(
			size, len(transactions), transaction,
		)
		transactions = append(transactions, transaction)
		body, encodeErr := encodeDijkstraBlockBodyCbor(transactions, nil)
		require.NoError(t, encodeErr)
		require.Equalf(t, uint64(len(body)), size, "transaction count %d", count+1)
	}
}

func TestSegmentedBodySizeSparseMetadata(t *testing.T) {
	for _, count := range []int{0, 23, 24, 25, 255, 256, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var size segmentedBodySize
			transactions := make([]MempoolTransaction, count)
			for index := range transactions {
				transaction := bodyBudgetTransaction(
					t, eraConway, index, index == count-1,
				)
				transactions[index] = transaction
				var parts []cbor.RawMessage
				_, err := cbor.Decode(transaction.Cbor, &parts)
				require.NoError(t, err)
				var metadata cbor.RawMessage
				if index == count-1 {
					metadata = parts[3]
				}
				size = size.withTransaction(parts[0], parts[1], metadata, true)
			}
			require.Equal(t, bodyBudgetEncodedSize(t, eraConway, transactions),
				size.size(eraConway))
		})
	}
}

func TestSegmentedBodySizeCandidateDoesNotAllocate(t *testing.T) {
	body := cbor.RawMessage{0xa0}
	witnesses := cbor.RawMessage{0xa0}
	metadata := cbor.RawMessage{0xa0}
	var size segmentedBodySize
	allocations := testing.AllocsPerRun(100, func() {
		size = segmentedBodySize{}
		for range 1024 {
			size = size.withTransaction(body, witnesses, metadata, true)
		}
	})
	require.Equal(t, float64(0), allocations)
	require.Equal(t, 1024, size.txCount)
}

func BenchmarkSegmentedBodySize(b *testing.B) {
	for _, count := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("incremental/%d", count), func(b *testing.B) {
			body := cbor.RawMessage{0xa0}
			witnesses := cbor.RawMessage{0xa0}
			metadata := cbor.RawMessage{0xa0}
			b.ReportAllocs()
			for b.Loop() {
				var size segmentedBodySize
				for range count {
					size = size.withTransaction(body, witnesses, metadata, true)
					if size.size(eraConway) == 0 {
						b.Fatal("empty candidate size")
					}
				}
			}
		})
		b.Run(fmt.Sprintf("reencode/%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bodies := []cbor.RawMessage{}
				witnesses := []cbor.RawMessage{}
				metadata := map[uint]cbor.RawMessage{}
				for index := range count {
					bodies = append(bodies, cbor.RawMessage{0xa0})
					witnesses = append(witnesses, cbor.RawMessage{0xa0})
					metadata[uint(index)] = cbor.RawMessage{0xa0}
					for _, component := range []any{bodies, witnesses, metadata} {
						if _, err := cbor.Encode(component); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
		})
	}
}
