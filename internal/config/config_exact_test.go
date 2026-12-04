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

	"github.com/stretchr/testify/require"
)

func TestLoadConfigFileExactIgnoresAmbientConfiguration(t *testing.T) {
	t.Setenv("CARDANO_DATABASE_PATH", filepath.Join(t.TempDir(), "ambient"))
	path := filepath.Join(t.TempDir(), "node.yaml")
	require.NoError(t, os.WriteFile(path, []byte(
		"network: mainnet\nnetworkMagic: 764824073\ndatabasePath: /prepared/state\n",
	), 0o600))

	cfg, err := LoadConfigFileExact(path)
	require.NoError(t, err)
	require.Equal(t, "mainnet", cfg.Network)
	require.Equal(t, uint32(764824073), cfg.NetworkMagic)
	require.Equal(t, "/prepared/state", cfg.DatabasePath)
	require.Equal(t, RunModeServe, cfg.RunMode)
	require.Equal(t, SourceYAML, cfg.Provenance()["Network"])
}

func TestLoadConfigFileExactRequiresExplicitAbsolutePath(t *testing.T) {
	t.Parallel()
	_, err := LoadConfigFileExact("node.yaml")
	require.ErrorContains(t, err, "not absolute")
}

func TestLoadConfigFileExactRejectsFileBackedSecrets(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	path := filepath.Join(root, "node.yaml")
	require.NoError(t, os.WriteFile(path, []byte(
		"koiosParity:\n  apiKeyFile: /unattested/secret\n",
	), 0o600))

	_, err := LoadConfigFileExact(path)
	require.ErrorContains(t, err, "unattested koiosParity.apiKeyFile")
}
