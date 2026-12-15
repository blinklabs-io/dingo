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

package cardano

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func loadConfigWithShelleyOverrides(
	t *testing.T,
	overrides map[string]any,
) (*CardanoNodeConfig, error) {
	t.Helper()
	tmpDir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(tmpDir, "shelley-genesis.json"),
		shelleyGenesisForConsistencyTest(t, overrides),
		0o600,
	))
	configPath := filepath.Join(tmpDir, "config.json")
	require.NoError(t, os.WriteFile(
		configPath,
		[]byte(`{"ShelleyGenesisFile": "shelley-genesis.json"}`),
		0o600,
	))
	return NewCardanoNodeConfigFromFile(configPath)
}

func TestPQConfigAbsentFromGenesisIsDisabled(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(t, nil)
	require.NoError(t, err)
	require.False(t, cfg.PQConfig().Active())
}

func TestPQConfigReadFromShelleyGenesis(t *testing.T) {
	t.Parallel()
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	cfg, err := loadConfigWithShelleyOverrides(t, map[string]any{
		"pqCrypto": map[string]any{
			"enabled":       true,
			"vrfParamsSeed": hex.EncodeToString(seed),
		},
	})
	require.NoError(t, err)
	pq := cfg.PQConfig()
	require.True(t, pq.Active())
	require.Equal(t, seed, pq.VRFSeed[:])
	require.Same(t, pq, cfg.PQConfig(), "config is shared by reference")
}

func TestPQConfigExplicitlyDisabled(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(t, map[string]any{
		"pqCrypto": map[string]any{"enabled": false},
	})
	require.NoError(t, err)
	require.False(t, cfg.PQConfig().Active())
}

func TestPQConfigRejectsBadSeed(t *testing.T) {
	t.Parallel()
	for name, seed := range map[string]string{
		"missing":   "",
		"not hex":   "zz",
		"too short": "0102",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := loadConfigWithShelleyOverrides(t, map[string]any{
				"pqCrypto": map[string]any{
					"enabled":       true,
					"vrfParamsSeed": seed,
				},
			})
			require.ErrorContains(t, err, "vrfParamsSeed")
		})
	}
}
