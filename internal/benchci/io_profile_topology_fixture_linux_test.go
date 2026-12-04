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

package benchci

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func writeIOProfileTopologyFixture(
	t *testing.T,
	directory string,
	topology experiment.IOProfileTopology,
) experiment.IOProfileInput {
	t.Helper()
	require.Equal(t, "uni-circle", topology.Kind)
	require.Len(t, topology.Locations, 1)
	require.Zero(t, topology.BFTHosts)
	require.Equal(t, topology.Hosts, topology.PoolHosts)
	require.Equal(t, topology.Hosts, topology.SingularHosts)
	require.EqualValues(t, 1, topology.DensePoolDensity)
	require.Equal(t, topology.Hosts, topology.Pools)
	require.Equal(t, topology.Hosts, topology.SingularPools)
	require.False(t, topology.WithExplorer)

	coreNodes := make([]map[string]any, topology.Hosts)
	for id := uint64(0); id < topology.Hosts; id++ {
		producers := []string{}
		if topology.Hosts > 1 {
			producers = append(
				producers,
				"node-"+strconv.FormatUint((id+1)%topology.Hosts, 10),
			)
		}
		coreNodes[id] = map[string]any{
			"name":   "node-" + strconv.FormatUint(id, 10),
			"nodeId": id, "region": topology.Locations[0],
			"producers": producers, "org": "IOHK",
			"pools": 1, "stakePool": true,
		}
	}
	raw, err := json.Marshal(map[string]any{
		"coreNodes": coreNodes, "relayNodes": []any{},
	})
	require.NoError(t, err)
	path := filepath.Join(directory, "io-topology.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return experiment.IOProfileInput{
		Disposition: "artifact", Path: path, SHA256: digest,
	}
}
