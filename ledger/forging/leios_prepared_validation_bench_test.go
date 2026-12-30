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
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func BenchmarkPreparedLeiosSelectionEarlyCapacity(b *testing.B) {
	txs := preparationCandidates(b, 8192)
	for _, test := range []struct {
		name     string
		provider PreparedLeiosSelectionProvider
	}{
		{"serial", serialPartitionTestProvider{}},
		{"parallel", parallelPartitionTestProvider{}},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ranking, selected, _, _, err := selectPreparedLeiosTransactions(
					context.Background(),
					txs,
					test.provider,
					leiosSelectionLimits{caps: leiosEBCaps{maxRefs: 1}},
					leiosSelectionBasis{},
				)
				if err != nil || len(ranking) != 0 || len(selected) != 1 {
					b.Fatalf(
						"selection: ranking=%d selected=%d err=%v",
						len(ranking), len(selected), err,
					)
				}
			}
		})
	}
}

func dijkstraRankingCapacityFixture(
	tb testing.TB,
) ([]byte, lcommon.Transaction) {
	tb.Helper()
	conwayTx, err := cbor.Encode([]any{
		map[uint]any{
			0: cbor.Tag{Number: 258, Content: []any{
				[]any{make([]byte, 32), uint64(0)},
			}},
			1: []any{
				[]any{
					append([]byte{0x61}, make([]byte, 28)...),
					uint64(1_000_000),
				},
			},
			2: uint64(200_000),
		},
		map[uint]any{}, true, nil,
	})
	if err != nil {
		tb.Fatal(err)
	}
	raw, err := leiosBlockTransactionCbor(conwayTx)
	if err != nil {
		tb.Fatal(err)
	}
	tx, err := safedecode.DijkstraBlockTransaction(raw)
	if err != nil {
		tb.Fatal(err)
	}
	return raw, tx
}

func dijkstraRankingCapacityBenchmarkLimits() pparamsLimits {
	return pparamsLimits{
		era:          eraDijkstra,
		maxBlockSize: math.MaxUint64,
		maxExUnits: lcommon.ExUnits{
			Memory: math.MaxInt64,
			Steps:  math.MaxInt64,
		},
		maxRefScriptSize: math.MaxUint64,
	}
}

func TestDijkstraRankingCapacityMatchesEncodedBody(t *testing.T) {
	t.Parallel()
	raw, tx := dijkstraRankingCapacityFixture(t)
	limits := dijkstraRankingCapacityBenchmarkLimits()
	capacity, err := newDijkstraRankingBlockCapacity(&limits)
	if err != nil {
		t.Fatal(err)
	}
	transactions := make([]cbor.RawMessage, 0, 256)
	for count := 1; count <= 256; count++ {
		fits, err := capacity.admit(raw, tx, 0)
		if err != nil || !fits {
			t.Fatalf("transaction %d: fits=%t err=%v", count, fits, err)
		}
		transactions = append(transactions, raw)
		if count == 23 || count == 24 || count == 255 || count == 256 {
			body, err := encodeDijkstraBlockBodyCbor(transactions, nil)
			if err != nil {
				t.Fatal(err)
			}
			if capacity.bodySize != uint64(len(body)) {
				t.Fatalf(
					"transaction %d: size=%d encoded=%d",
					count,
					capacity.bodySize,
					len(body),
				)
			}
		}
	}
	limits.maxBlockSize = capacity.bodySize
	capacity.limits = limits
	fits, err := capacity.admit(raw, tx, 0)
	if err != nil || fits {
		t.Fatalf("over-limit transaction: fits=%t err=%v", fits, err)
	}
	if capacity.txCount != 256 || capacity.bodySize != limits.maxBlockSize {
		t.Fatal("rejected transaction changed ranking capacity")
	}
}

func TestDijkstraRankingCapacityAllocationBound(t *testing.T) {
	// Not t.Parallel: AllocsPerRun measures process-wide allocations.
	raw, tx := dijkstraRankingCapacityFixture(t)
	limits := dijkstraRankingCapacityBenchmarkLimits()
	allocations := testing.AllocsPerRun(10, func() {
		capacity, err := newDijkstraRankingBlockCapacity(&limits)
		if err != nil {
			t.Fatal(err)
		}
		for range 256 {
			fits, err := capacity.admit(raw, tx, 0)
			if err != nil || !fits {
				t.Fatalf(
					"ranking capacity admission: fits=%t err=%v",
					fits,
					err,
				)
			}
		}
	})
	if allocations > 4_000 {
		t.Fatalf(
			"ranking capacity allocated %.0f times for 256 transactions",
			allocations,
		)
	}
}

func BenchmarkDijkstraRankingCapacity(b *testing.B) {
	raw, tx := dijkstraRankingCapacityFixture(b)
	for _, count := range []int{64, 256, 1024} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			limits := dijkstraRankingCapacityBenchmarkLimits()
			b.ReportAllocs()
			for b.Loop() {
				capacity, err := newDijkstraRankingBlockCapacity(&limits)
				if err != nil {
					b.Fatal(err)
				}
				for range count {
					fits, err := capacity.admit(raw, tx, 0)
					if err != nil || !fits {
						b.Fatalf(
							"ranking capacity admission: fits=%t err=%v",
							fits,
							err,
						)
					}
				}
			}
		})
	}
}
