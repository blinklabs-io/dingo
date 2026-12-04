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

package nodestorage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/require"
)

func TestLoadNodeConfigUsesEmbeddedDefault(t *testing.T) {
	// os.Chdir is process-global, so this test must not run in parallel.
	original, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Chdir(original)) })

	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "mainnet"), 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(root, "mainnet", "config.json"),
		[]byte("{}"),
		0o600,
	))
	require.NoError(t, os.Chdir(root))

	nodeCfg, err := LoadNodeConfig(&config.Config{Network: "mainnet"})
	require.NoError(t, err)
	require.NotNil(t, nodeCfg.ShelleyGenesis())
	require.Equal(t, uint32(764824073), nodeCfg.ShelleyGenesis().NetworkMagic)
}
