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
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

var benchmarkForgedInputBlock []byte

func BenchmarkBuildBlockConsumedInputs(b *testing.B) {
	for _, era := range []struct {
		name   string
		txType uint
		params lcommon.ProtocolParameters
	}{
		{
			name:   "Conway",
			txType: conway.TxTypeConway,
			params: &conway.ConwayProtocolParameters{
				MaxTxSize: 16384, MaxBlockBodySize: 1 << 20,
				MaxBlockExUnits: lcommon.ExUnits{Memory: 62000000, Steps: 20000000000},
			},
		},
		{
			name:   "Dijkstra",
			txType: dijkstra.TxTypeDijkstra,
			params: &dijkstra.DijkstraProtocolParameters{
				ConwayProtocolParameters: conway.ConwayProtocolParameters{
					MaxTxSize: 16384, MaxBlockBodySize: 1 << 20,
					ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{Major: 10},
					MaxBlockExUnits: lcommon.ExUnits{Memory: 62000000, Steps: 20000000000},
				},
			},
		},
	} {
		for _, count := range []int{100, 1000} {
			b.Run(fmt.Sprintf("%s/%d", era.name, count), func(b *testing.B) {
				txs := preparationCandidates(b, count)
				for i := range txs {
					txs[i].Type = era.txType
					decoded, err := decodeMempoolTx(txs[i])
					if err != nil {
						b.Fatal(err)
					}
					txs[i].Hash = decoded.Hash().String()
					txs[i].Decoded = decoded
				}
				builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
					Mempool:         &mockMempool{transactions: txs},
					PParamsProvider: &mockPParamsProvider{pparams: era.params},
					ChainTip: &mockChainTip{tip: ochainsync.Tip{
						Point:       ocommon.Point{Slot: 1000, Hash: make([]byte, 32)},
						BlockNumber: 100,
					}},
					EpochNonce:  &mockEpochNonceProvider{epoch: 1, nonce: make([]byte, 32)},
					Credentials: setupTestCredentials(b),
				})
				if err != nil {
					b.Fatal(err)
				}
				block, _, err := builder.BuildBlock(context.Background(), 1001, 0)
				if err != nil {
					b.Fatal(err)
				}
				if got := len(block.Transactions()); got != count {
					b.Fatalf("selected %d transactions, want %d", got, count)
				}
				b.ReportAllocs()
				b.ResetTimer()
				var blockCbor []byte
				for b.Loop() {
					_, blockCbor, err = builder.BuildBlock(context.Background(), 1001, 0)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				benchmarkForgedInputBlock = blockCbor
			})
		}
	}
}
