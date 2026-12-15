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

package node

import (
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/stretchr/testify/require"
)

func TestNetworkMagicOnlyServeGenesis(t *testing.T) {
	t.Parallel()
	cfg := config.GetConfig()
	cfg.Network = ""
	cfg.NetworkMagic = 3311
	cfg.SocketPath = ""
	cfg.RelayPort = 0
	cfg.PrivatePort = 0
	cfg.ApplyDefaults()
	var magic uint32
	// With no listeners the constructor stops before opening storage or sockets.
	err := Run(
		t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)),
		func(c *dingo.Config) {
			require.NotNil(t, c.CardanoNodeConfig())
			require.NotNil(t, c.CardanoNodeConfig().ShelleyGenesis())
			magic = c.CardanoNodeConfig().ShelleyGenesis().NetworkMagic
		},
	)
	require.ErrorContains(t, err, "no listeners defined")
	require.Equal(t, cfg.NetworkMagic, magic)
}

func TestNetworkMagicOnlyLoadRewardsGate(t *testing.T) {
	t.Parallel()
	err := LoadWithDB(
		t.Context(),
		&config.Config{NetworkMagic: 1, FullPotRewardsEnabled: true},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		"unused",
		nil,
	)
	require.ErrorContains(
		t,
		err,
		`fullPotRewardsEnabled is not permitted on standard network "preprod"`,
	)
}

func TestNetworkMagicOnlyGenesisSelection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  config.Config
		want uint32
	}{
		{"preprod", config.Config{NetworkMagic: 1}, 1},
		{"prime-testnet", config.Config{NetworkMagic: 3311}, 3311},
		{"preview default", config.Config{}, 2},
		{"explicit file", config.Config{
			Network: "custom", CardanoConfig: "prime-testnet/configuration.yaml",
		}, 3311},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			nodeCfg, err := nodestorage.LoadNodeConfig(&tc.cfg)
			require.NoError(t, err)
			require.NotNil(t, nodeCfg.ShelleyGenesis())
			require.Equal(t, tc.want, nodeCfg.ShelleyGenesis().NetworkMagic)
		})
	}
	unknown, err := nodestorage.LoadNodeConfig(
		&config.Config{NetworkMagic: 9999},
	)
	require.ErrorContains(t, err, "network magic 9999")
	require.Nil(t, unknown)
}
