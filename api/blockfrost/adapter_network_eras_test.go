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
		[]string{
			eras.ByronEraDesc.Name,
			eras.ShelleyEraDesc.Name,
			eras.AllegraEraDesc.Name,
			eras.MaryEraDesc.Name,
			eras.AlonzoEraDesc.Name,
			eras.BabbageEraDesc.Name,
			eras.ConwayEraDesc.Name,
			eras.DijkstraEraDesc.Name,
		},
		names,
		"Dijkstra-era epochs must be reported",
	)
	dijkstraEra := got[7]
	require.Equal(t, uint64(2), dijkstraEra.Start.Epoch)
	require.Equal(t, uint64(2*86400), dijkstraEra.Start.Slot)
	require.NotNil(t, dijkstraEra.End)
	require.Equal(t, uint64(4), dijkstraEra.End.Epoch)
	require.Equal(t, uint64(4*86400), dijkstraEra.End.Slot)
}

// TestNodeAdapterNetworkErasPreviewSummaries seeds Preview's era layout, where
// the chain forks from Byron straight to Alonzo at slot 0 and Babbage begins
// at epoch 3, and requires the summaries Blockfrost serves for Preview: every
// era from Byron on, the skipped ones with zero length, and times counted
// from the system start rather than as Unix timestamps.
func TestNodeAdapterNetworkErasPreviewSummaries(t *testing.T) {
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
		},
	)
	seedEpochsInEra(t, fx.adapter, fx.raw, 0, 3, eras.AlonzoEraDesc.Id)
	seedEpochsInEra(t, fx.adapter, fx.raw, 3, 5, eras.BabbageEraDesc.Id)

	got, err := fx.adapter.NetworkEras()
	require.NoError(t, err)
	zero := NetworkEraBoundInfo{}
	shelleyParams := NetworkEraParamsInfo{
		EpochLength: 86400, SlotLength: 1, SafeZone: 25920,
	}
	alonzoEnd := NetworkEraBoundInfo{Time: 259200, Slot: 259200, Epoch: 3}
	babbageEnd := NetworkEraBoundInfo{Time: 432000, Slot: 432000, Epoch: 5}
	want := []NetworkEraInfo{
		{
			Era: eras.ByronEraDesc.Name, Start: zero, End: &zero,
			Params: NetworkEraParamsInfo{
				EpochLength: 4320, SlotLength: 20, SafeZone: 864,
			},
		},
		{Era: eras.ShelleyEraDesc.Name, Start: zero, End: &zero, Params: shelleyParams},
		{Era: eras.AllegraEraDesc.Name, Start: zero, End: &zero, Params: shelleyParams},
		{Era: eras.MaryEraDesc.Name, Start: zero, End: &zero, Params: shelleyParams},
		{Era: eras.AlonzoEraDesc.Name, Start: zero, End: &alonzoEnd, Params: shelleyParams},
		{Era: eras.BabbageEraDesc.Name, Start: alonzoEnd, End: &babbageEnd, Params: shelleyParams},
	}
	require.Equal(t, want, got)
}
