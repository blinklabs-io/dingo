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

package eras_test

import (
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func previewDijkstraPParams(
	t *testing.T,
	models map[uint][]int64,
) (*cardano.CardanoNodeConfig, *dijkstra.DijkstraProtocolParameters) {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
	require.NoError(t, err)
	pp := translated.(*dijkstra.DijkstraProtocolParameters)
	pp.CostModels = models
	return cfg, pp
}

func TestRehydratePersistedPParams(t *testing.T) {
	t.Parallel()

	cfg, pp := previewDijkstraPParams(t, map[uint][]int64{2: {71, 72}})
	genesisV4 := cfg.DijkstraGenesis().PlutusV4CostModel
	require.NotEmpty(t, genesisV4)

	got, err := eras.RehydratePersistedPParams(cfg, pp)
	require.NoError(t, err)
	require.Equal(t, genesisV4, got.(*dijkstra.DijkstraProtocolParameters).CostModels[3])

	// An explicit model, even an empty one, is never replaced.
	_, pp = previewDijkstraPParams(t, map[uint][]int64{3: {}})
	got, err = eras.RehydratePersistedPParams(cfg, pp)
	require.NoError(t, err)
	require.Empty(t, got.(*dijkstra.DijkstraProtocolParameters).CostModels[3])

	// Without a genesis nothing is supplied.
	_, pp = previewDijkstraPParams(t, map[uint][]int64{2: {71, 72}})
	got, err = eras.RehydratePersistedPParams(nil, pp)
	require.NoError(t, err)
	require.NotContains(t, got.(*dijkstra.DijkstraProtocolParameters).CostModels, uint(3))

	// Other eras pass through untouched.
	conwayParams := mockledger.NewMockConwayProtocolParams()
	got, err = eras.RehydratePersistedPParams(cfg, &conwayParams)
	require.NoError(t, err)
	require.Same(t, &conwayParams, got)
}
