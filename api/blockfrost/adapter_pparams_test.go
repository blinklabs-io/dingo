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

package blockfrost

import (
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func startConwayLedgerAtTip(
	t *testing.T,
	adapter *NodeAdapter,
	slot, blockNumber uint64,
) {
	t.Helper()
	ls := adapter.ledgerState
	blocks, err := mockfixtures.GenerateConwayChain(
		blockNumber, lcommon.Blake2b256{}, slot, 1, 1,
	)
	require.NoError(t, err)
	// Startup reconciles the applied tip with the primary chain and loads
	// the nonce at that point.
	require.NoError(t, ls.Chain().AddBlocks(t.Context(), blocks))
	tip := ls.Chain().Tip()
	setChainTip(t, adapter, tip)
	set, ok := livesettest.LedgerDBOf(ls.Database())
	require.True(t, ok)
	require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Nonces: []models.BlockNonce{{
			Slot:         slot,
			Hash:         tip.Point.Hash,
			Nonce:        fill32(1),
			IsCheckpoint: true,
		}},
	}))
	params := mockledger.NewMockConwayProtocolParams()
	params.NOpt = 500
	startAdapterLedgerWithPParams(t, adapter, conway.EraIdConway, &params)
	require.Equal(t, tip, ls.Tip())
}

func newDijkstraPParamsAdapter(t *testing.T) *NodeAdapter {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath("devnet"),
	)
	require.NoError(t, err)
	fx := newAdapterFixtureWithLedgerConfig(t, dbtest.IndexerOptions{},
		ledger.LedgerStateConfig{
			CardanoNodeConfig:     nodeConfig,
			EnableDijkstra:        true,
			StartInDijkstra:       true,
			ManualBlockProcessing: true,
		},
	)
	epochLength := nodeConfig.ShelleyGenesis().EpochLength
	require.Positive(t, epochLength)
	require.NoError(t, fx.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Epochs: []models.Epoch{{
			LengthInSlots: uint(epochLength),
			SlotLength:    1000,
			EraId:         dijkstra.EraIdDijkstra,
		}},
	}))
	conwayParams := mockledger.NewMockConwayProtocolParams()
	conwayParams.ProtocolVersion.Major = dijkstra.MinProtocolVersionDijkstra
	params, err := eras.HardForkDijkstra(nodeConfig, &conwayParams)
	require.NoError(t, err)
	startAdapterLedgerWithPParams(t, fx.adapter, dijkstra.EraIdDijkstra, params)
	return fx.adapter
}

func startAdapterLedgerWithPParams(
	t *testing.T,
	adapter *NodeAdapter,
	era uint,
	params lcommon.ProtocolParameters,
) {
	t.Helper()
	ls := adapter.ledgerState
	set, ok := livesettest.LedgerDBOf(ls.Database())
	require.True(t, ok)
	encoded := mustCbor(t, params)
	require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		PParams: []models.PParams{{
			Cbor:  encoded,
			Epoch: ls.CurrentEpoch(),
			EraId: era,
		}},
	}))
	t.Cleanup(func() { require.NoError(t, ls.Close()) })
	require.NoError(t, ls.Start(t.Context()))
	current := ls.GetCurrentPParams()
	require.IsType(t, params, current)
	require.Equal(t, encoded, mustCbor(t, current))
}
