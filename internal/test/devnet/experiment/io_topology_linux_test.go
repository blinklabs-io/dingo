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

package experiment

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

type ioTopologyTestDocument struct {
	CoreNodes  []ioTopologyTestNode `json:"coreNodes"`
	RelayNodes []ioTopologyTestNode `json:"relayNodes"`
}

type ioTopologyTestNode struct {
	Name      string   `json:"name"`
	NodeID    uint64   `json:"nodeId"`
	Region    string   `json:"region"`
	Producers []string `json:"producers"`
	Org       string   `json:"org"`
	Pools     any      `json:"pools"`
	StakePool any      `json:"stakePool"`
}

func TestIOProfileTopologyArtifactNormalizesRoleAwareNodes(t *testing.T) {
	t.Parallel()
	topology := IOProfileTopology{
		Locations: []string{"loopback"}, Kind: "line", Hosts: 3,
		BFTHosts: 1, PoolHosts: 2, SingularHosts: 1, DenseHosts: 1,
		DensePoolDensity: 3, Pools: 4, SingularPools: 1, DensePools: 3,
	}
	document := ioTopologyFixture(t, topology)
	document.CoreNodes[0], document.CoreNodes[2] =
		document.CoreNodes[2], document.CoreNodes[0]
	artifact, err := LoadIOProfileTopologyArtifact(
		topology,
		writeIOTopologyFixture(t, document),
	)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2}, []uint64{
		artifact.CoreNodes[0].NodeID,
		artifact.CoreNodes[1].NodeID,
		artifact.CoreNodes[2].NodeID,
	})
	require.Equal(t, []string{
		IOProfileTopologyRoleBFT,
		IOProfileTopologyRolePool,
		IOProfileTopologyRolePool,
	}, []string{
		artifact.CoreNodes[0].Role,
		artifact.CoreNodes[1].Role,
		artifact.CoreNodes[2].Role,
	})
	require.Equal(t, []uint64{0, 1, 3}, []uint64{
		artifact.CoreNodes[0].PoolCount,
		artifact.CoreNodes[1].PoolCount,
		artifact.CoreNodes[2].PoolCount,
	})
}

func TestIOProfileTopologyArtifactPinsWorkbenchProjections(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name          string
		topology      IOProfileTopology
		wantNode      uint64
		wantRegion    string
		wantProducers []string
	}{
		{
			name: "two-host torus",
			topology: ioTopologyWithSingularPools(
				"torus",
				[]string{"eu-central-1", "us-east-1"},
				2,
			),
			wantNode: 0, wantRegion: "eu-central-1",
			wantProducers: []string{"node-1"},
		},
		{
			name: "52-host torus-dense",
			topology: func() IOProfileTopology {
				result := ioTopologyWithSingularPools(
					"torus-dense",
					[]string{
						"eu-central-1",
						"us-east-1",
						"ap-southeast-2",
					},
					52,
				)
				result.WithExplorer = true
				return result
			}(),
			wantNode: 0, wantRegion: "eu-central-1",
			wantProducers: []string{
				"node-1", "node-2", "node-3", "node-51", "node-18", "node-36",
			},
		},
		{
			name: "one-host remote",
			topology: ioTopologyWithSingularPools(
				"uni-circle",
				[]string{"us-east-1"},
				1,
			),
			wantNode: 0, wantRegion: "us-east-1",
			wantProducers: []string{},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			document := ioTopologyFixture(t, test.topology)
			slices.Reverse(document.CoreNodes)
			artifact, err := LoadIOProfileTopologyArtifact(
				test.topology,
				writeIOTopologyFixture(t, document),
			)
			require.NoError(t, err)
			node := artifact.CoreNodes[test.wantNode]
			require.Equal(t, test.wantRegion, node.Region)
			require.Equal(t, test.wantProducers, node.Producers)
			if test.topology.Hosts == 52 {
				require.Equal(t, []string{
					"node-48", "node-49", "node-2", "node-47", "node-14", "node-32",
				}, artifact.CoreNodes[50].Producers)
				require.NotNil(t, artifact.Explorer)
				require.Equal(t, uint64(52), artifact.Explorer.NodeID)
				require.Len(t, artifact.Explorer.Producers, 52)
				require.Equal(t, "node-0", artifact.Explorer.Producers[0])
				require.Equal(t, "node-51", artifact.Explorer.Producers[51])
			}
		})
	}
}

func TestIOProfileTopologyArtifactRejectsDuplicateAndUnknownNodes(
	t *testing.T,
) {
	t.Parallel()
	topology := ioTopologyWithSingularPools(
		"uni-circle",
		[]string{"loopback"},
		3,
	)
	topology.WithExplorer = true
	for _, test := range []struct {
		name      string
		change    func(*ioTopologyTestDocument)
		wantError string
	}{
		{
			name: "duplicate core ID",
			change: func(document *ioTopologyTestDocument) {
				document.CoreNodes[1].NodeID = document.CoreNodes[0].NodeID
			},
			wantError: "duplicate or unknown core ID",
		},
		{
			name: "unknown core ID",
			change: func(document *ioTopologyTestDocument) {
				document.CoreNodes[1].NodeID = 99
			},
			wantError: "duplicate or unknown core ID",
		},
		{
			name: "unknown producer",
			change: func(document *ioTopologyTestDocument) {
				document.CoreNodes[0].Producers = []string{"node-99"}
			},
			wantError: "declared network shape",
		},
		{
			name: "duplicate explorer",
			change: func(document *ioTopologyTestDocument) {
				document.RelayNodes = append(
					document.RelayNodes,
					document.RelayNodes[0],
				)
			},
			wantError: "exact explorer",
		},
		{
			name: "unknown explorer producer",
			change: func(document *ioTopologyTestDocument) {
				document.RelayNodes[0].Producers[2] = "node-99"
			},
			wantError: "declared network shape",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			document := ioTopologyFixture(t, topology)
			test.change(&document)
			_, err := LoadIOProfileTopologyArtifact(
				topology,
				writeIOTopologyFixture(t, document),
			)
			require.ErrorContains(t, err, test.wantError)
		})
	}
}

func ioTopologyWithSingularPools(
	kind string,
	locations []string,
	hosts uint64,
) IOProfileTopology {
	return IOProfileTopology{
		Locations: slices.Clone(locations), Kind: kind, Hosts: hosts,
		PoolHosts: hosts, SingularHosts: hosts, DensePoolDensity: 1,
		Pools: hosts, SingularPools: hosts,
	}
}

func ioTopologyFixture(
	t *testing.T,
	topology IOProfileTopology,
) ioTopologyTestDocument {
	t.Helper()
	nodes, err := expectedIOProfileTopologyNodes(topology)
	require.NoError(t, err)
	document := ioTopologyTestDocument{
		CoreNodes:  make([]ioTopologyTestNode, len(nodes)),
		RelayNodes: []ioTopologyTestNode{},
	}
	for index, node := range nodes {
		pools, stakePool := any(nil), any(false)
		if node.Role == IOProfileTopologyRolePool {
			pools, stakePool = uint64(1), true
		}
		document.CoreNodes[index] = ioTopologyTestNode{
			Name: node.Name, NodeID: node.NodeID, Region: node.Region,
			Producers: slices.Clone(node.Producers), Org: "IOHK",
			Pools: pools, StakePool: stakePool,
		}
	}
	if topology.WithExplorer {
		explorer := expectedIOProfileExplorer(topology)
		document.RelayNodes = []ioTopologyTestNode{{
			Name: explorer.Name, NodeID: explorer.NodeID, Region: explorer.Region,
			Producers: slices.Clone(explorer.Producers), Org: "IOHK",
			Pools: nil, StakePool: nil,
		}}
	}
	return document
}

func writeIOTopologyFixture(
	t *testing.T,
	document ioTopologyTestDocument,
) IOProfileInput {
	t.Helper()
	data, err := json.Marshal(document)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "topology.json")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	return IOProfileInput{
		Disposition: "artifact",
		Path:        path,
		SHA256:      digest,
	}
}
