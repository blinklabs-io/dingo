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
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// A Dijkstra row stored without a Plutus V4 cost model reports the genesis
// model, as the engine-loaded current parameters do.
func TestEpochProtocolParamsDijkstraRestoresGenesisV4CostModel(t *testing.T) {
	t.Parallel()

	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	genesisV4 := cfg.DijkstraGenesis().PlutusV4CostModel
	require.NotEmpty(t, genesisV4)
	adapter, store, _ := newDBBackedAdapter(t, cfg)

	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
	require.NoError(t, err)
	stored := translated.(*dijkstra.DijkstraProtocolParameters)
	stored.CostModels = map[uint][]int64{2: {71, 72}}
	raw, err := cbor.Encode(stored)
	require.NoError(t, err)
	_, err = store.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id, nonce)
VALUES (?, ?, ?, ?, ?, ?)`,
		7, 7*86400, 86400, 1000, eras.DijkstraEraDesc.Id, []byte{1},
	)
	require.NoError(t, err)
	_, err = store.Exec(`
INSERT INTO pparams (cbor, added_slot, epoch, era_id)
VALUES (?, ?, ?, ?)`,
		raw, 7*86400, 7, eras.DijkstraEraDesc.Id,
	)
	require.NoError(t, err)

	info, err := adapter.EpochProtocolParams(t.Context(), 7)
	require.NoError(t, err)
	require.NotNil(t, info.CostModelsRaw)
	models, ok := (*info.CostModelsRaw).(map[string][]int64)
	require.True(t, ok)
	require.Equal(t, genesisV4, models["PlutusV4"])
}
