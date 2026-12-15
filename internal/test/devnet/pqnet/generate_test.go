//go:build linux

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

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/stretchr/testify/require"
)

func TestGenerateProducesAPostQuantumNetworkNodesCanLoad(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	require.NoError(t, generate(config{
		out:               out,
		templates:         filepath.Join("..", "..", "..", "..", "config", "cardano", "devnet"),
		pools:             2,
		networkMagic:      42,
		startDelaySeconds: 30,
		epochLength:       200,
		slotsPerKESPeriod: 100,
		basePort:          4100,
	}))

	nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(out, "config", "config.json"),
	)
	require.NoError(t, err)
	pq := nodeCfg.PQConfig()
	require.True(t, pq.Active(), "genesis switches the gate on")

	keys := filepath.Join(out, "keys", "pool1")
	creds := forging.NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		pq,
		filepath.Join(keys, "vrf.skey"),
		filepath.Join(keys, "kes.skey"),
		filepath.Join(keys, "opcert.cert"),
	))
	require.NoError(t, creds.ValidateOpCert())

	info, err := os.Stat(filepath.Join(keys, "kes.skey"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}
