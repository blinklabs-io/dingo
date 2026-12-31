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

package indexer

import (
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// Parameters carried forward from a Dijkstra row stored without a Plutus V4
// cost model include the genesis model.
func TestDeriverCurrentPParamsRestoresGenesisV4CostModel(t *testing.T) {
	t.Parallel()

	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	genesisV4 := cfg.DijkstraGenesis().PlutusV4CostModel
	require.NotEmpty(t, genesisV4)
	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
	require.NoError(t, err)
	stored := translated.(*gdijkstra.DijkstraProtocolParameters)
	stored.CostModels = map[uint][]int64{2: {71, 72}}
	raw, err := cbor.Encode(stored)
	require.NoError(t, err)

	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	db, err := dbtest.NewIndexerDatabase(t, consensus, dbtest.IndexerOptions{})
	require.NoError(t, err)
	d, err := NewDeriver(db, DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(raw, 7*86400, 7, eras.DijkstraEraDesc.Id, nil))

	txn := db.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	got, err := d.currentPParams(t.Context(), txn, models.Epoch{
		EpochId: 7, EraId: eras.DijkstraEraDesc.Id,
	})
	require.NoError(t, err)
	require.Equal(
		t, genesisV4,
		got.(*gdijkstra.DijkstraProtocolParameters).CostModels[3],
	)
}
