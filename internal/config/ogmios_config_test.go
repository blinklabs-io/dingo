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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// Not t.Parallel: LoadConfig updates package-global state and t.Setenv
// supplies configuration to the same process.
func TestOgmiosProviderConfiguration(t *testing.T) {
	defaults := defaultPluginsConfig()
	require.Equal(t, "builtin", defaults.API.Ogmios.Provider)
	require.Zero(t, APIPluginPort(defaults.API.Ogmios))

	resetGlobalConfig()
	t.Cleanup(resetGlobalConfig)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DINGO_PLUGINS_API_OGMIOS_PROVIDER", "environment")
	t.Setenv("DINGO_PLUGINS_API_OGMIOS_CONFIG_PORT", "1337")
	path := filepath.Join(t.TempDir(), "dingo.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
plugins:
  api:
    ogmios:
      provider: yaml
      config:
        port: 1338
        tls:
          mode: disabled
`), 0o600))
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, "environment", cfg.Plugins.API.Ogmios.Provider)
	require.Equal(t, uint(1337), APIPluginPort(cfg.Plugins.API.Ogmios))
	require.Equal(
		t, map[string]any{"mode": "disabled"},
		cfg.Plugins.API.Ogmios.Config["tls"],
	)

	cmd := &cobra.Command{Use: "dingo"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{"--ogmios-provider=builtin"}))
	require.NoError(t, ApplyFlags(cmd, cfg))
	require.Equal(t, "builtin", cfg.Plugins.API.Ogmios.Provider)
	require.Equal(t, uint(1337), APIPluginPort(cfg.Plugins.API.Ogmios))
}
