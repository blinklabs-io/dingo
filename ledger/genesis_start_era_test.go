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

package ledger

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGenesisStartEraHonoursScheduledDijkstraFork pins the era a fresh
// database starts in when the Shelley genesis protocol major is Dijkstra's.
// A scheduled Dijkstra hard fork keeps the epochs before it in Conway, as a
// reference node does, so the genesis major alone must not pick the era.
func TestGenesisStartEraHonoursScheduledDijkstraFork(t *testing.T) {
	t.Parallel()

	epochOne := uint64(1)
	epochZero := uint64(0)
	tests := []struct {
		name         string
		experimental bool
		dijkstraAt   *uint64
		wantEra      eras.EraDesc
	}{
		{"fork scheduled at epoch 1", true, &epochOne, eras.ConwayEraDesc},
		{"fork scheduled at epoch 0", true, &epochZero, eras.DijkstraEraDesc},
		{"no fork scheduled", true, nil, eras.DijkstraEraDesc},
		{
			"schedule ignored without experimental forks",
			false, &epochOne, eras.DijkstraEraDesc,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := previewConfigForStartEra(t)
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Major =
				gdijkstra.MinProtocolVersionDijkstra
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Minor = 0
			cfg.ExperimentalHardForksEnabled = &tc.experimental
			cfg.TestDijkstraHardForkAtEpoch = tc.dijkstraAt

			ls := startFreshLedger(t, cfg, true)

			assert.Equal(t, uint64(0), ls.currentEpoch.EpochId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEpoch.EraId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEra.Id)
		})
	}
}

// TestGenesisStartEraHonoursScheduledForks pins the start era for forks
// before Dijkstra. The configured schedule decides it over the genesis major
// in both directions, as the reference node's hard-fork combinator does: an
// era scheduled after epoch 0 keeps the epochs before it in the previous era,
// and every era scheduled at epoch 0 is entered.
func TestGenesisStartEraHonoursScheduledForks(t *testing.T) {
	t.Parallel()

	at := func(epoch uint64) *uint64 { return &epoch }
	tests := []struct {
		name             string
		major            uint
		allegra, babbage *uint64
		conway           *uint64
		wantEra          eras.EraDesc
	}{
		{"conway scheduled at epoch 1", 10, nil, at(0), at(1), eras.BabbageEraDesc},
		{"conway scheduled at epoch 0", 10, nil, at(0), at(0), eras.ConwayEraDesc},
		{"babbage scheduled at epoch 2", 10, nil, at(2), at(3), eras.AlonzoEraDesc},
		{"allegra scheduled at epoch 1", 10, at(1), at(1), at(1), eras.ShelleyEraDesc},
		{"no fork scheduled after genesis", 10, nil, nil, nil, eras.ConwayEraDesc},
		{"babbage major, conway at epoch 0", 8, nil, at(0), at(0), eras.ConwayEraDesc},
		{"alonzo major, babbage and conway at epoch 0", 6, nil, at(0), at(0), eras.ConwayEraDesc},
		{"alonzo major, babbage at epoch 0, conway at 1", 6, nil, at(0), at(1), eras.BabbageEraDesc},
		{"babbage major, conway unscheduled", 8, nil, at(0), nil, eras.BabbageEraDesc},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := previewConfigForStartEra(t)
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Major = tc.major
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Minor = 0
			if tc.allegra != nil {
				cfg.TestAllegraHardForkAtEpoch = tc.allegra
			}
			cfg.TestBabbageHardForkAtEpoch = tc.babbage
			cfg.TestConwayHardForkAtEpoch = tc.conway

			ls := startFreshLedger(t, cfg, false)

			assert.Equal(t, uint64(0), ls.currentEpoch.EpochId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEpoch.EraId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEra.Id)
		})
	}
}

// TestGenesisStartEraFromByronMajorFollowsShelleySchedule pins the start era
// when the genesis major is Byron's. A Shelley fork scheduled at epoch 0 is
// entered, and the walk carries on through the eras after it, as the
// reference node does; without a Shelley schedule the network starts in Byron.
func TestGenesisStartEraFromByronMajorFollowsShelleySchedule(t *testing.T) {
	t.Parallel()

	epochZero := uint64(0)
	tests := []struct {
		name    string
		shelley *uint64
		wantEra eras.EraDesc
	}{
		{"shelley through alonzo at epoch 0", &epochZero, eras.AlonzoEraDesc},
		{"no shelley schedule", nil, eras.ByronEraDesc},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := previewConfigForStartEra(t)
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Major =
				eras.ByronEraDesc.MaxMajorVersion
			cfg.ShelleyGenesis().ProtocolParameters.ProtocolVersion.Minor = 0
			cfg.TestShelleyHardForkAtEpoch = tc.shelley

			ls := startFreshLedger(t, cfg, false)

			assert.Equal(t, uint64(0), ls.currentEpoch.EpochId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEpoch.EraId)
			assert.Equal(t, tc.wantEra.Id, ls.currentEra.Id)
		})
	}
}

func previewConfigForStartEra(t *testing.T) *cardano.CardanoNodeConfig {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromFile(
		"../config/cardano/preview/config.json",
	)
	require.NoError(t, err)
	return cfg
}

// startFreshLedger runs setEpochCache on an empty database, as a node's
// first start does.
func startFreshLedger(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	enableDijkstra bool,
) *LedgerState {
	t.Helper()
	db := newTestDB(t)
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	ls, err := NewLedgerState(LedgerStateConfig{
		Database:              db,
		UtxoSet:               OpenLiveSetForTest(t, db),
		ChainManager:          cm,
		CardanoNodeConfig:     cfg,
		Logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		PromRegistry:          prometheus.NewRegistry(),
		ManualBlockProcessing: true,
		EnableDijkstra:        enableDijkstra,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return ls.setEpochCache(context.Background(), txn, nil)
	}))
	return ls
}
