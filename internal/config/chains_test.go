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

package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeNamedChainsConfig(t *testing.T, contents string) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	configFile := filepath.Join(t.TempDir(), "dingo.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte(contents), 0o600))
	return configFile
}

func TestLoadConfig_OrdinaryConfigHasCardanoChain(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
network: mainnet
databasePath: /var/lib/dingo/mainnet
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)

	chains := cfg.ChainConfigs()
	require.Len(t, chains, 1)
	assert.False(t, cfg.HasNamedChains())
	assert.Equal(t, "cardano", chains[0].Name)
	assert.True(t, reflect.DeepEqual(cfg, chains[0].Config))
}

func TestLoadConfig_NamedChainsOverlayAndSort(t *testing.T) {
	resetGlobalConfig()
	unsetEnv(t, "CARDANO_NETWORK")
	configFile := writeNamedChainsConfig(t, `
network: preview
databasePath: /var/lib/dingo/template
plugins:
  mempool:
    provider: fifo
    config:
      capacity: 2097152
chains:
  zeta:
    network: mainnet
    plugins:
      mempool:
        provider: dag
  alpha:
    databasePath: /var/lib/dingo/alpha
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)

	chains := cfg.ChainConfigs()
	require.Len(t, chains, 2)
	assert.True(t, cfg.HasNamedChains())
	assert.Equal(t, []string{"alpha", "zeta"}, []string{
		chains[0].Name,
		chains[1].Name,
	})
	assert.Equal(t, "preview", chains[0].Config.Network)
	assert.Equal(t, "/var/lib/dingo/alpha", chains[0].Config.DatabasePath)
	assert.Equal(t, "fifo", chains[0].Config.Plugins.Mempool.Provider)
	assert.Equal(t, "mainnet", chains[1].Config.Network)
	assert.Equal(t, "/var/lib/dingo/template", chains[1].Config.DatabasePath)
	assert.Equal(t, "dag", chains[1].Config.Plugins.Mempool.Provider)
	assert.EqualValues(
		t,
		2097152,
		chains[1].Config.Plugins.Mempool.Config["capacity"],
	)
}

func TestLoadConfig_NamedChainDMQOverlayInheritsRoot(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
dmq:
  socketPath: /run/dingo/root-dmq.socket
  networkMagic: 7654321
  minPeers: 7
  maxPeers: 9
chains:
  preview:
    dmq:
      enabled: true
      minPeers: 0
      maxPeers: null
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	chain := cfg.ChainConfigs()[0].Config
	require.True(t, chain.DMQ.Enabled)
	require.Equal(t, "/run/dingo/root-dmq.socket", chain.DMQ.SocketPath)
	require.EqualValues(t, 7654321, chain.DMQ.NetworkMagic)
	require.Zero(t, chain.DMQ.MinPeers)
	require.EqualValues(t, 9, chain.DMQ.MaxPeers)
	require.True(t, chain.DMQ.NetworkMagicExplicit())
}

func TestLoadConfig_NamedChainDMQNullNetworkMagicExplicitness(t *testing.T) {
	tests := []struct {
		name         string
		rootDMQ      string
		wantExplicit bool
	}{
		{
			name:         "absent remains absent",
			rootDMQ:      "dmq: {}\n",
			wantExplicit: false,
		},
		{
			name: "inherited explicit remains explicit",
			rootDMQ: `dmq:
  networkMagic: 0
`,
			wantExplicit: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetGlobalConfig()
			unsetEnv(t, "DINGO_DMQ_NETWORK_MAGIC")
			configFile := writeNamedChainsConfig(t, test.rootDMQ+`chains:
  preview:
    dmq:
      networkMagic: null
`)

			cfg, err := LoadConfig(configFile)
			require.NoError(t, err)
			chain := cfg.ChainConfigs()[0].Config
			require.Zero(t, chain.DMQ.NetworkMagic)
			require.Equal(
				t,
				test.wantExplicit,
				chain.DMQ.NetworkMagicExplicit(),
			)
		})
	}
}

func TestLoadConfig_NamedChainExtraPluginOverlayInheritsRoot(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
plugins:
  example:
    widget:
      provider: external
      config:
        endpoint: root.example
        timeout: 10
chains:
  preview:
    plugins:
      example:
        widget:
          config:
            timeout: 20
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	selection := cfg.ChainConfigs()[0].Config.Plugins.Extra["example.widget"]
	require.Equal(t, "external", selection.Provider)
	require.Equal(t, "root.example", selection.Config["endpoint"])
	require.EqualValues(t, 20, selection.Config["timeout"])
}

func TestLoadConfig_NamedChainsWrappedConfig(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
config:
  network: preview
  chains:
    mainnet:
      network: mainnet
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	chains := cfg.ChainConfigs()
	require.Len(t, chains, 1)
	assert.Equal(t, "mainnet", chains[0].Name)
	assert.Equal(t, "mainnet", chains[0].Config.Network)
}

func TestLoadConfig_NamedChainsPreserveRootAliases(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
plugins: &shared_plugins
  mempool:
    provider: fifo
chains:
  mainnet:
    plugins: *shared_plugins
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	chains := cfg.ChainConfigs()
	require.Len(t, chains, 1)
	assert.Equal(t, "fifo", chains[0].Config.Plugins.Mempool.Provider)
}

func TestLoadConfig_NamedChainsEnvironmentOverridesEveryChain(t *testing.T) {
	resetGlobalConfig()
	t.Setenv("CARDANO_NETWORK", "preprod")
	t.Setenv("DINGO_PLUGINS_MEMPOOL_PROVIDER", "dag")
	configFile := writeNamedChainsConfig(t, `
network: preview
chains:
  first:
    network: mainnet
    plugins:
      mempool:
        provider: fifo
  second:
    network: preview
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	assert.Equal(t, "preprod", cfg.Network)
	for _, chain := range cfg.ChainConfigs() {
		assert.Equal(t, "preprod", chain.Config.Network, chain.Name)
		assert.Equal(t, "dag", chain.Config.Plugins.Mempool.Provider, chain.Name)
	}
}

func TestApplyFlagsOverridesEveryNamedChain(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
chains:
  first:
    network: mainnet
  second:
    network: preview
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	cmd := &cobra.Command{Use: "test"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.PersistentFlags().Set("network", "preprod"))
	require.NoError(t, ApplyFlags(cmd, cfg))

	assert.Equal(t, "preprod", cfg.Network)
	for _, chain := range cfg.ChainConfigs() {
		assert.Equal(t, "preprod", chain.Config.Network, chain.Name)
	}
}

func TestApplyFlagsPreservesNamedChainMidnightYAML(t *testing.T) {
	resetGlobalConfig()
	previewPolicy := midnightNetworkDefaults["preview"].CNightPolicyID
	configFile := writeNamedChainsConfig(t, `
network: preview
chains:
  inherited:
    databasePath: /var/lib/dingo/inherited
  explicit:
    databasePath: /var/lib/dingo/explicit
    midnight:
      cnightPolicyId: "`+previewPolicy+`"
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	cmd := &cobra.Command{Use: "test"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.PersistentFlags().Set("network", "mainnet"))
	require.NoError(t, ApplyFlags(cmd, cfg))

	chains := cfg.ChainConfigs()
	require.Len(t, chains, 2)
	assert.Equal(t, "explicit", chains[0].Name)
	assert.Equal(t, previewPolicy, chains[0].Config.Midnight.CNightPolicyID)
	assert.Equal(t, "inherited", chains[1].Name)
	assert.Equal(
		t,
		midnightNetworkDefaults["mainnet"].CNightPolicyID,
		chains[1].Config.Midnight.CNightPolicyID,
	)
}

func TestApplyFlagsPreservesMergedNamedChainMidnightYAML(t *testing.T) {
	resetGlobalConfig()
	previewPolicy := midnightNetworkDefaults["preview"].CNightPolicyID
	configFile := writeNamedChainsConfig(t, `
network: preview
chains:
  source:
    midnight: &midnight_settings
      cnightPolicyId: "`+previewPolicy+`"
  merged:
    midnight:
      <<: *midnight_settings
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	cmd := &cobra.Command{Use: "test"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.PersistentFlags().Set("network", "mainnet"))
	require.NoError(t, ApplyFlags(cmd, cfg))

	chains := cfg.ChainConfigs()
	require.Len(t, chains, 2)
	require.Equal(t, "merged", chains[0].Name)
	require.Equal(t, previewPolicy, chains[0].Config.Midnight.CNightPolicyID)
}

func TestApplyFlagsPreservesMergedRootMidnightYAML(t *testing.T) {
	resetGlobalConfig()
	previewPolicy := midnightNetworkDefaults["preview"].CNightPolicyID
	mainnetPolicy := midnightNetworkDefaults["mainnet"].CNightPolicyID
	configFile := writeNamedChainsConfig(t, `
network: preview
midnight:
  <<:
    - cnightPolicyId: "`+previewPolicy+`"
    - cnightPolicyId: "`+mainnetPolicy+`"
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	require.Equal(t, previewPolicy, cfg.Midnight.CNightPolicyID)

	cmd := &cobra.Command{Use: "test"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.PersistentFlags().Set("network", "mainnet"))
	require.NoError(t, ApplyFlags(cmd, cfg))
	require.Equal(t, previewPolicy, cfg.Midnight.CNightPolicyID)
}

func TestRecordSourceProvenanceVisitsNamedChains(t *testing.T) {
	resetGlobalConfig()
	t.Setenv("DINGO_STORAGE_MODE", "api")
	configFile := writeNamedChainsConfig(t, `
network: preview
chains:
  inherited:
    databasePath: /var/lib/dingo/inherited
  overridden:
    databasePath: /var/lib/dingo/overridden
    network: mainnet
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	require.NoError(t, cfg.RecordSourceProvenance(configFile))

	for _, chain := range cfg.ChainConfigs() {
		provenance := chain.Config.Provenance()
		assert.Equal(t, SourceYAML, provenance["Network"], chain.Name)
		assert.Equal(t, SourceEnv, provenance["StorageMode"], chain.Name)
	}
}

func TestRecordSourceProvenanceFollowsNamedChainYAMLMerge(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
chains:
  first:
    <<: &network_settings
      network: mainnet
  second:
    <<: *network_settings
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	require.NoError(t, cfg.RecordSourceProvenance(configFile))

	for _, chain := range cfg.ChainConfigs() {
		require.Equal(t, "mainnet", chain.Config.Network, chain.Name)
		require.Equal(
			t,
			SourceYAML,
			chain.Config.Provenance()["Network"],
			chain.Name,
		)
	}
}

func TestLoadConfig_NamedChainsRejectInvalidShapes(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{name: "empty", yaml: "chains: {}\n", wantErr: "chains must contain at least one chain"},
		{name: "not mapping", yaml: "chains: []\n", wantErr: "chains must be a mapping"},
		{name: "invalid name", yaml: "chains:\n  Mainnet: {}\n", wantErr: `invalid chain name "Mainnet"`},
		{name: "non-string name", yaml: "chains:\n  1: {}\n", wantErr: "must have a string name"},
		{name: "entry not mapping", yaml: "chains:\n  mainnet: []\n", wantErr: "chains.mainnet must be a mapping"},
		{name: "duplicate name", yaml: "chains:\n  mainnet: {}\n  mainnet: {}\n", wantErr: `duplicate chain name "mainnet"`},
		{name: "unknown field", yaml: "chains:\n  mainnet:\n    notAField: true\n", wantErr: "field notAField not found"},
		{name: "nested unknown field", yaml: "chains:\n  mainnet:\n    cache:\n      notAField: true\n", wantErr: "field notAField not found"},
		{name: "unknown dmq field", yaml: "chains:\n  mainnet:\n    dmq:\n      notAField: true\n", wantErr: "field notAField not found"},
		{name: "unknown merged dmq field", yaml: "chains:\n  mainnet:\n    dmq:\n      <<: {notAField: true}\n", wantErr: "field notAField not found"},
		{name: "nested chains", yaml: "chains:\n  mainnet:\n    chains:\n      nested: {}\n", wantErr: "field chains not found"},
		{name: "secret and file", yaml: "chains:\n  mainnet:\n    koiosParity:\n      apiKey: literal\n      apiKeyFile: /secret\n", wantErr: "koiosParity.apiKey and koiosParity.apiKeyFile are both set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetGlobalConfig()
			configFile := writeNamedChainsConfig(t, tt.yaml)
			_, err := LoadConfig(configFile)
			require.ErrorContains(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), configFile)
		})
	}
}

func TestChainConfigs_ReturnsDeeplyIsolatedClones(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
plugins:
  mempool:
    config:
      nested:
        values: [one, two]
shelleyKesAgentAddresses: [kes-a, kes-b]
blockProducerPools:
  - shelleyKesAgentAddresses: [pool-kes-a, pool-kes-b]
chains:
  second:
    network: preview
  first:
    network: mainnet
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)

	firstRead := cfg.ChainConfigs()
	firstNested := firstRead[0].Config.Plugins.Mempool.Config["nested"].(map[string]any)
	firstNested["values"].([]any)[0] = "changed"
	firstRead[0].Config.Network = "changed"
	firstRead[0].Config.ShelleyKESAgentAddresses[0] = "changed"
	firstRead[0].Config.BlockProducerPools[0].ShelleyKESAgentAddresses[0] = "changed"

	secondRead := cfg.ChainConfigs()
	secondNested := secondRead[0].Config.Plugins.Mempool.Config["nested"].(map[string]any)
	assert.Equal(t, "one", secondNested["values"].([]any)[0])
	assert.Equal(t, "mainnet", secondRead[0].Config.Network)
	assert.Equal(t, "preview", secondRead[1].Config.Network)
	assert.Equal(t, "kes-a", secondRead[0].Config.ShelleyKESAgentAddresses[0])
	assert.Equal(
		t,
		"pool-kes-a",
		secondRead[0].Config.BlockProducerPools[0].ShelleyKESAgentAddresses[0],
	)

	snapshot := GetConfig()
	assert.Equal(t, "mainnet", snapshot.ChainConfigs()[0].Config.Network)
}

func TestApplyDefaults_AppliesToNamedChains(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
storageMode: core
chains:
  mainnet:
    network: mainnet
`)
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)

	cfg.ApplyDefaults()
	chains := cfg.ChainConfigs()
	require.Len(t, chains, 1)
	assert.True(t, chains[0].Config.BlockPipelineEnabled)
	capacity, _, _ := chains[0].Config.MempoolSettings()
	assert.Positive(t, capacity)
}

func TestLoadConfig_OrdinaryLoadClearsEarlierNamedChains(t *testing.T) {
	resetGlobalConfig()
	namedFile := writeNamedChainsConfig(t, `
chains:
  mainnet:
    network: mainnet
`)
	_, err := LoadConfig(namedFile)
	require.NoError(t, err)

	flatFile := writeNamedChainsConfig(t, "network: preview\n")
	cfg, err := LoadConfig(flatFile)
	require.NoError(t, err)
	chains := cfg.ChainConfigs()
	require.Len(t, chains, 1)
	assert.Equal(t, "cardano", chains[0].Name)
}

func TestNamedChainYAMLSecretFormsReplaceRootTemplate(t *testing.T) {
	tests := []struct {
		name            string
		root            string
		overlay         string
		wantValue       string
		wantFile        string
		resolveMustPass bool
	}{
		{
			name:            "literal replaces file",
			root:            "apiKeyFile: /missing/root-secret",
			overlay:         "apiKey: child-secret",
			wantValue:       "child-secret",
			resolveMustPass: true,
		},
		{
			name:     "file replaces literal",
			root:     "apiKey: root-secret",
			overlay:  "apiKeyFile: /child-secret",
			wantFile: "/child-secret",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetGlobalConfig()
			configFile := writeNamedChainsConfig(t, "koiosParity:\n  "+
				test.root+"\nchains:\n  preview:\n    koiosParity:\n      "+
				test.overlay+"\n")
			cfg, err := LoadConfig(configFile)
			require.NoError(t, err)
			chain := cfg.ChainConfigs()[0].Config
			require.Equal(t, test.wantValue, chain.KoiosParity.APIKey)
			require.Equal(t, test.wantFile, chain.KoiosParity.APIKeyFile)
			if test.resolveMustPass {
				require.NoError(t, cfg.ResolveSecretFiles())
			}
		})
	}
}

func TestResolveSecretFiles_VisitsNamedChains(t *testing.T) {
	resetGlobalConfig()
	configFile := writeNamedChainsConfig(t, `
chains:
  mainnet:
    koiosParity:
      apiKeyFile: /missing/named-chain-koios-key
`)

	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	err = cfg.ResolveSecretFiles()
	require.ErrorContains(t, err, "chains.mainnet")
	require.ErrorContains(t, err, "koiosParity.apiKeyFile")
}
