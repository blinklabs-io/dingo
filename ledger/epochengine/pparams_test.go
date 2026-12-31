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

package epochengine_test

import (
	"io"
	"log/slog"
	"maps"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func TestLoadPersistedDijkstraGenesisCostModel(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		stored     map[uint][]int64
		withConfig bool
		recovered  bool
	}{
		{name: "missing", stored: map[uint][]int64{2: {71, 72}}, withConfig: true, recovered: true},
		{name: "nil_models", withConfig: true, recovered: true},
		{name: "enacted", stored: map[uint][]int64{2: {71, 72}, 3: {81, 82}}, withConfig: true},
		{name: "explicit_empty", stored: map[uint][]int64{3: {}}, withConfig: true},
		{name: "no_genesis", stored: map[uint][]int64{2: {71, 72}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
				cardano.EmbeddedConfigFS,
				cardano.EmbeddedConfigPath("preview"),
			)
			require.NoError(t, err)
			require.Len(t, cfg.DijkstraGenesis().PlutusV4CostModel, 369)
			conwayParams := mockledger.NewMockConwayProtocolParams()
			translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
			require.NoError(t, err)
			stored := translated.(*dijkstra.DijkstraProtocolParameters)
			stored.CostModels = tc.stored
			stored.MinFeeA = 101
			stored.MinFeeB = 202
			stored.GovActionDeposit = 303
			stored.DRepDeposit = 404
			raw, err := cbor.Encode(stored)
			require.NoError(t, err)
			_, ldb := newEngine(t, 0)
			runWrite(t, ldb, func(txn ledgerdb.Txn) error {
				return ldb.SetPParams(raw, 500, 7, eras.DijkstraEraDesc.Id, txn)
			})
			engineConfig := epochengine.Config{
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			if tc.withConfig {
				engineConfig.CardanoNodeConfig = cfg
			}
			engine := epochengine.New(engineConfig, sqlHost{ldb: ldb})
			loaded, err := engine.LoadPersistedProtocolParameters(
				t.Context(),
				7,
				eras.DijkstraEraDesc,
				nil,
			)
			require.NoError(t, err)
			got := loaded.(*dijkstra.DijkstraProtocolParameters)
			want := *stored
			if tc.recovered {
				want.CostModels = maps.Clone(stored.CostModels)
				if want.CostModels == nil {
					want.CostModels = make(map[uint][]int64)
				}
				want.CostModels[3] = cfg.DijkstraGenesis().PlutusV4CostModel
			}
			expected, err := cbor.Encode(&want)
			require.NoError(t, err)
			actual, err := cbor.Encode(got)
			require.NoError(t, err)
			require.Equal(
				t,
				expected,
				actual,
				"only an absent V4 model may change",
			)
			if tc.recovered {
				got.CostModels[3][0]++
				require.NotEqual(
					t,
					got.CostModels[3],
					cfg.DijkstraGenesis().PlutusV4CostModel,
				)
			}
			persisted, err := ldb.GetPParams(
				7,
				eras.DijkstraEraDesc.Id,
				eras.DecodePParamsDijkstra,
				nil,
			)
			require.NoError(t, err)
			persistedRaw, err := cbor.Encode(persisted)
			require.NoError(t, err)
			require.Equal(
				t,
				raw,
				persistedRaw,
				"loading does not rewrite historical parameters",
			)
		})
	}
}
