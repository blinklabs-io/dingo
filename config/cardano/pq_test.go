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

	"github.com/blinklabs-io/gouroboros/pqcrypto"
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

func pqGenesisWithLeiosVotes(votes any, enabled bool) map[string]any {
	seed := make([]byte, 32)
	return map[string]any{
		"pqCrypto": map[string]any{
			"enabled":       enabled,
			"vrfParamsSeed": hex.EncodeToString(seed),
			"leiosVotes":    votes,
		},
	}
}

func TestPQLeiosVotesDefaultToBLS(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(t, nil)
	require.NoError(t, err)
	require.Equal(t, pqcrypto.AlgID(0), cfg.PQLeiosVoteAlg())

	cfg, err = loadConfigWithShelleyOverrides(
		t, pqGenesisWithLeiosVotes("", true),
	)
	require.NoError(t, err)
	require.True(t, cfg.PQConfig().Active())
	require.Equal(t, pqcrypto.AlgID(0), cfg.PQLeiosVoteAlg())
}

func TestPQLeiosVotesReadFromShelleyGenesis(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(
		t, pqGenesisWithLeiosVotes("fn-dsa-512", true),
	)
	require.NoError(t, err)
	require.Equal(t, pqcrypto.AlgFNDSA512, cfg.PQLeiosVoteAlg())
}

func TestPQLeiosVotesRequirePQGate(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(
		t, pqGenesisWithLeiosVotes("fn-dsa-512", false),
	)
	require.NoError(t, err)
	require.Equal(t, pqcrypto.AlgID(0), cfg.PQLeiosVoteAlg())
}

func TestPQLeiosVotesRejectUnknownScheme(t *testing.T) {
	t.Parallel()
	_, err := loadConfigWithShelleyOverrides(
		t, pqGenesisWithLeiosVotes("ml-dsa-44", true),
	)
	require.ErrorContains(t, err, "leiosVotes")
}

func pqGenesisWithKES(kesScheme string) map[string]any {
	gate := map[string]any{
		"enabled":       true,
		"vrfParamsSeed": hex.EncodeToString(make([]byte, 32)),
	}
	if kesScheme != "" {
		gate["kes"] = kesScheme
	}
	return map[string]any{"pqCrypto": gate}
}

func TestPQKESSchemeDefaultsToSum6(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", "sum6-fn-dsa-512"} {
		cfg, err := loadConfigWithShelleyOverrides(t, pqGenesisWithKES(name))
		require.NoError(t, err, name)
		require.Equal(t, pqcrypto.AlgSum6KESFNDSA512, cfg.PQConfig().KESAlgorithm())
	}
}

func TestPQKESSchemeReadFromShelleyGenesis(t *testing.T) {
	t.Parallel()
	cfg, err := loadConfigWithShelleyOverrides(
		t, pqGenesisWithKES("hashed-compact-sum6-fn-dsa-512"),
	)
	require.NoError(t, err)
	require.Equal(
		t,
		pqcrypto.AlgHashedCompactSum6KESFNDSA512,
		cfg.PQConfig().KESAlgorithm(),
	)
}

func TestPQKESSchemeReadsMLDSA44Names(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]pqcrypto.AlgID{
		"sum6-ml-dsa-44":                pqcrypto.AlgSum6KESMLDSA44,
		"hashed-compact-sum6-ml-dsa-44": pqcrypto.AlgHashedCompactSum6KESMLDSA44,
	} {
		cfg, err := loadConfigWithShelleyOverrides(t, pqGenesisWithKES(name))
		require.NoError(t, err, name)
		require.Equal(t, want, cfg.PQConfig().KESAlgorithm(), name)
	}
}

func TestPQKESSchemeRejectsUnknownScheme(t *testing.T) {
	t.Parallel()
	_, err := loadConfigWithShelleyOverrides(t, pqGenesisWithKES("sum7"))
	require.ErrorContains(t, err, "pqCrypto kes")
}

func TestPQConfigOpCertReuseIsOptIn(t *testing.T) {
	t.Parallel()
	seed := hex.EncodeToString(make([]byte, 32))
	for name, tc := range map[string]struct {
		gate map[string]any
		want bool
	}{
		"absent": {
			map[string]any{"enabled": true, "vrfParamsSeed": seed}, false,
		},
		"false": {
			map[string]any{
				"enabled": true, "vrfParamsSeed": seed, "opcertReuse": false,
			}, false,
		},
		"true": {
			map[string]any{
				"enabled": true, "vrfParamsSeed": seed, "opcertReuse": true,
			}, true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := loadConfigWithShelleyOverrides(
				t, map[string]any{"pqCrypto": tc.gate},
			)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.PQConfig().OpCertReuseActive())
		})
	}
}

func TestPQConfigPlutusBuiltinsIsOptIn(t *testing.T) {
	t.Parallel()
	seed := hex.EncodeToString(make([]byte, 32))
	for name, tc := range map[string]struct {
		gate map[string]any
		want bool
	}{
		"absent": {
			map[string]any{"enabled": true, "vrfParamsSeed": seed}, false,
		},
		"false": {
			map[string]any{
				"enabled": true, "vrfParamsSeed": seed, "plutusBuiltins": false,
			}, false,
		},
		"true": {
			map[string]any{
				"enabled": true, "vrfParamsSeed": seed, "plutusBuiltins": true,
			}, true,
		},
		"true without the gate": {
			map[string]any{"enabled": false, "plutusBuiltins": true}, false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := loadConfigWithShelleyOverrides(
				t, map[string]any{"pqCrypto": tc.gate},
			)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.PQConfig().PlutusBuiltinsActive())
		})
	}
}

func TestPQConfigPlutusBuiltinsRejectsNonBoolean(t *testing.T) {
	t.Parallel()
	_, err := loadConfigWithShelleyOverrides(t, map[string]any{
		"pqCrypto": map[string]any{
			"enabled":        true,
			"vrfParamsSeed":  hex.EncodeToString(make([]byte, 32)),
			"plutusBuiltins": "yes",
		},
	})
	require.ErrorContains(t, err, "pqCrypto")
}
