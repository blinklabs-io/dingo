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
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// Not t.Parallel: LoadConfig reads and writes the process-global config and
// the subtests set environment variables.
func TestOffchainMetadataEnabledSources(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		env  string
		flag string
		want bool
	}{
		{name: "default", want: true},
		{
			name: "yaml section without the key",
			yaml: "offchainMetadata:\n  batchSize: 5\n",
			want: true,
		},
		{
			name: "yaml false",
			yaml: "offchainMetadata:\n  enabled: false\n",
		},
		{name: "env false", env: "false"},
		{name: "flag false", flag: "--offchain-metadata-enabled=false"},
		{
			name: "flag overrides env",
			env:  "false",
			flag: "--offchain-metadata-enabled=true",
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobalConfig()
			t.Cleanup(resetGlobalConfig)
			t.Setenv("HOME", t.TempDir())
			// Both spellings envconfig reads, so an exported value cannot
			// override the case.
			unsetEnv(t, "DINGO_OFFCHAIN_METADATA_ENABLED")
			unsetEnv(
				t,
				"CARDANO_OFFCHAINMETADATA_DINGO_OFFCHAIN_METADATA_ENABLED",
			)
			if tc.env != "" {
				t.Setenv("DINGO_OFFCHAIN_METADATA_ENABLED", tc.env)
			}
			configFile := filepath.Join(t.TempDir(), "dingo.yaml")
			require.NoError(
				t, os.WriteFile(configFile, []byte(tc.yaml), 0o600),
			)
			cfg, err := LoadConfig(configFile)
			require.NoError(t, err)

			cmd := &cobra.Command{Use: "dingo"}
			RegisterFlags(cmd)
			if tc.flag != "" {
				require.NoError(t, cmd.ParseFlags([]string{tc.flag}))
			}
			require.NoError(t, ApplyFlags(cmd, cfg))

			require.Equal(t, tc.want, cfg.OffchainMetadata.FetcherEnabled())
		})
	}
}

func TestCloneConfigDoesNotShareOffchainMetadataEnabled(t *testing.T) {
	t.Parallel()

	cfg := &Config{
		OffchainMetadata: OffchainMetadataConfig{Enabled: new(true)},
	}
	clone := cloneConfig(cfg)
	*clone.OffchainMetadata.Enabled = false
	require.True(t, cfg.OffchainMetadata.FetcherEnabled())
}
