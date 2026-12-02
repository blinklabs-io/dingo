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
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

func TestNodeAdapterNetworkErasIncludesDijkstra(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	fx := newAdapterFixtureWithLedgerConfig(
		t,
		dbtest.IndexerOptions{},
		func(cfg *ledger.LedgerStateConfig) {
			cfg.CardanoNodeConfig = nodeConfig
			cfg.EnableDijkstra = true
		},
	)
	seedEpochsInEra(t, fx.adapter, fx.raw, 0, 2, eras.ConwayEraDesc.Id)
	seedEpochsInEra(t, fx.adapter, fx.raw, 2, 4, eras.DijkstraEraDesc.Id)

	got, err := fx.adapter.NetworkEras()
	require.NoError(t, err)
	names := make([]string, 0, len(got))
	for _, era := range got {
		names = append(names, era.Era)
	}
	require.Equal(
		t,
		[]string{eras.ConwayEraDesc.Name, eras.DijkstraEraDesc.Name},
		names,
		"Dijkstra-era epochs must be reported",
	)
	dijkstraEra := got[1]
	require.Equal(t, uint64(2), dijkstraEra.Start.Epoch)
	require.Equal(t, uint64(2*86400), dijkstraEra.Start.Slot)
	require.NotNil(t, dijkstraEra.End)
	require.Equal(t, uint64(4), dijkstraEra.End.Epoch)
	require.Equal(t, uint64(4*86400), dijkstraEra.End.Slot)
}
