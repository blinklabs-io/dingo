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

package nodestorage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/stretchr/testify/require"
)

func shelleyMagic(t *testing.T, cfg *config.Config) uint32 {
	t.Helper()
	nodeCfg, err := nodestorage.LoadNodeConfig(cfg)
	require.NoError(t, err)
	require.NotNil(t, nodeCfg.ShelleyGenesis())
	return nodeCfg.ShelleyGenesis().NetworkMagic
}

// A config carrying only a magic still holds the built-in preview name from
// its defaults, so the magic decides the embedded genesis.
func TestLoadNodeConfigMagicOnlyOverDefaultName(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		magic uint32
	}{
		{"preprod", 1},
		{"prime-testnet", 3311},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.magic, shelleyMagic(t, &config.Config{
				Network: "preview", NetworkMagic: tc.magic,
			}))
		})
	}
	t.Run("matching preview magic", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, uint32(2), shelleyMagic(t, &config.Config{
			Network: "preview", NetworkMagic: 2,
		}))
	})
	t.Run("unknown magic", func(t *testing.T) {
		t.Parallel()
		nodeCfg, err := nodestorage.LoadNodeConfig(&config.Config{
			Network: "preview", NetworkMagic: 9999,
		})
		require.ErrorContains(t, err, "network magic 9999")
		require.Nil(t, nodeCfg)
	})
}

// An operator-supplied network name is never replaced by the magic.
func TestLoadNodeConfigExplicitNameKept(t *testing.T) {
	t.Parallel()
	explicit := func(t *testing.T, network string, magic uint32) *config.Config {
		t.Helper()
		file := filepath.Join(t.TempDir(), "dingo.yaml")
		require.NoError(t, os.WriteFile(file, []byte("network: "+network+"\n"), 0o600))
		cfg := &config.Config{Network: network, NetworkMagic: magic}
		require.NoError(t, cfg.RecordSourceProvenance(file))
		require.True(t, cfg.Provenance().IsExplicit("Network"))
		return cfg
	}
	t.Run("explicit preview with matching magic", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, uint32(2), shelleyMagic(t, explicit(t, "preview", 2)))
	})
	t.Run("explicit preview with preprod magic", func(t *testing.T) {
		t.Parallel()
		// The operator's name wins; the node refuses the pairing when it
		// compares the configured magic with this genesis.
		require.Equal(t, uint32(2), shelleyMagic(t, explicit(t, "preview", 1)))
	})
	t.Run("explicit preprod without magic", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, uint32(1), shelleyMagic(t, explicit(t, "preprod", 0)))
	})
}
