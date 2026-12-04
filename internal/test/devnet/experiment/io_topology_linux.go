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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
)

const (
	IOProfileTopologyRoleBFT      = "bft"
	IOProfileTopologyRolePool     = "pool"
	IOProfileTopologyRoleExplorer = "explorer"
)

// IOProfileTopologyNode is one source-bound Workbench topology node. PoolCount
// is the resolved profile density; the source artifact carries only a pool-host
// marker.
type IOProfileTopologyNode struct {
	Name      string   `json:"name"`
	NodeID    uint64   `json:"node_id"`
	Region    string   `json:"region"`
	Role      string   `json:"role"`
	PoolCount uint64   `json:"pool_count"`
	Producers []string `json:"producers"`
}

// IOProfileTopologyArtifact is the validated Workbench topology projection.
// CoreNodes are normalized by NodeID even though torus artifacts are grouped by
// region. Explorer is separate because it is not part of the measured core.
type IOProfileTopologyArtifact struct {
	CoreNodes []IOProfileTopologyNode `json:"core_nodes"`
	Explorer  *IOProfileTopologyNode  `json:"explorer,omitempty"`
}

type ioProfileTopologyDocument struct {
	CoreNodes  []ioProfileTopologyDocumentNode `json:"coreNodes"`
	RelayNodes []ioProfileTopologyDocumentNode `json:"relayNodes"`
}

func (d *ioProfileTopologyDocument) UnmarshalJSON(data []byte) error {
	var raw struct {
		CoreNodes  *[]ioProfileTopologyDocumentNode `json:"coreNodes"`
		RelayNodes *[]ioProfileTopologyDocumentNode `json:"relayNodes"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO topology document has trailing data")
	}
	if raw.CoreNodes == nil || raw.RelayNodes == nil {
		return errors.New("IO topology document is incomplete")
	}
	d.CoreNodes = *raw.CoreNodes
	d.RelayNodes = *raw.RelayNodes
	return nil
}

type ioProfileTopologyDocumentNode struct {
	Name      *string         `json:"name"`
	NodeID    *uint64         `json:"nodeId"`
	Region    *string         `json:"region"`
	Producers *[]string       `json:"producers"`
	Org       *string         `json:"org"`
	Pools     json.RawMessage `json:"pools"`
	StakePool json.RawMessage `json:"stakePool"`
}

func (n *ioProfileTopologyDocumentNode) UnmarshalJSON(data []byte) error {
	type plain ioProfileTopologyDocumentNode
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode((*plain)(n)); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO topology node has trailing data")
	}
	if n.Name == nil || n.NodeID == nil || n.Region == nil ||
		n.Producers == nil || n.Org == nil || n.Pools == nil ||
		n.StakePool == nil {
		return errors.New("IO topology node is incomplete")
	}
	return nil
}

// LoadIOProfileTopologyArtifact reads, hashes and validates a Workbench
// topology artifact against its resolved profile composition.
func LoadIOProfileTopologyArtifact(
	topology IOProfileTopology,
	input IOProfileInput,
) (IOProfileTopologyArtifact, error) {
	var result IOProfileTopologyArtifact
	if err := topology.Validate(); err != nil {
		return result, err
	}
	if input.Disposition != "artifact" || !filepath.IsAbs(input.Path) ||
		input.SHA256 == "" || input.Reason != "" {
		return result, errors.New(
			"IO profile lacks a checksummed topology artifact",
		)
	}
	data, err := os.ReadFile(input.Path)
	if err != nil {
		return result, fmt.Errorf("reading IO topology artifact: %w", err)
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	if digest != input.SHA256 {
		return result, errors.New("IO topology artifact digest mismatch")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var document ioProfileTopologyDocument
	if err = decoder.Decode(&document); err != nil {
		return result, fmt.Errorf("decoding IO topology artifact: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return result, errors.New("IO topology artifact has trailing data")
	}
	return validateIOProfileTopologyDocument(topology, document)
}

func validateIOProfileTopologyDocument(
	topology IOProfileTopology,
	document ioProfileTopologyDocument,
) (IOProfileTopologyArtifact, error) {
	var result IOProfileTopologyArtifact
	if topology.Hosts > math.MaxInt ||
		uint64(len(document.CoreNodes)) != topology.Hosts {
		return result, errors.New(
			"IO topology artifact has a different core population",
		)
	}
	want, err := expectedIOProfileTopologyNodes(topology)
	if err != nil {
		return result, err
	}
	result.CoreNodes = make([]IOProfileTopologyNode, len(want))
	indexByID := make(map[uint64]int, len(want))
	for index, node := range want {
		indexByID[node.NodeID] = index
	}
	seen := make(map[uint64]bool, len(want))
	for _, node := range document.CoreNodes {
		index, ok := indexByID[*node.NodeID]
		if !ok || seen[*node.NodeID] {
			return IOProfileTopologyArtifact{}, errors.New(
				"IO topology artifact has a duplicate or unknown core ID",
			)
		}
		seen[*node.NodeID] = true
		expected := want[index]
		if err = validateIOProfileTopologyNode(node, expected); err != nil {
			return IOProfileTopologyArtifact{}, err
		}
		result.CoreNodes[index] = expected
	}
	if !topology.WithExplorer {
		if len(document.RelayNodes) != 0 {
			return IOProfileTopologyArtifact{}, errors.New(
				"IO topology artifact has an unexpected explorer",
			)
		}
		return result, nil
	}
	if len(document.RelayNodes) != 1 {
		return IOProfileTopologyArtifact{}, errors.New(
			"IO topology artifact lacks its exact explorer",
		)
	}
	explorer := expectedIOProfileExplorer(topology)
	if err = validateIOProfileTopologyNode(
		document.RelayNodes[0],
		explorer,
	); err != nil {
		return IOProfileTopologyArtifact{}, err
	}
	result.Explorer = &explorer
	return result, nil
}

func validateIOProfileTopologyNode(
	node ioProfileTopologyDocumentNode,
	want IOProfileTopologyNode,
) error {
	if *node.Name != want.Name || *node.NodeID != want.NodeID ||
		*node.Region != want.Region || *node.Org != "IOHK" {
		return errors.New(
			"IO topology artifact has an unexpected node identity",
		)
	}
	if !slices.Equal(*node.Producers, want.Producers) {
		return errors.New(
			"IO topology artifact differs from its declared network shape",
		)
	}
	var pools *uint64
	if !bytes.Equal(bytes.TrimSpace(node.Pools), []byte("null")) {
		var value uint64
		if err := json.Unmarshal(node.Pools, &value); err != nil {
			return errors.New("IO topology artifact has an invalid pool marker")
		}
		pools = &value
	}
	var stakePool *bool
	if !bytes.Equal(bytes.TrimSpace(node.StakePool), []byte("null")) {
		var value bool
		if err := json.Unmarshal(node.StakePool, &value); err != nil {
			return errors.New(
				"IO topology artifact has an invalid stake-pool marker",
			)
		}
		stakePool = &value
	}
	switch want.Role {
	case IOProfileTopologyRoleBFT:
		if pools != nil || stakePool == nil || *stakePool {
			return errors.New("IO topology artifact has an unexpected BFT role")
		}
	case IOProfileTopologyRolePool:
		if pools == nil || *pools != 1 || stakePool == nil || !*stakePool ||
			want.PoolCount == 0 {
			return errors.New(
				"IO topology artifact has an unexpected pool marker",
			)
		}
	case IOProfileTopologyRoleExplorer:
		if pools != nil || stakePool != nil {
			return errors.New(
				"IO topology artifact has an unexpected explorer role",
			)
		}
	default:
		return errors.New("IO topology projection has an unknown role")
	}
	return nil
}

func expectedIOProfileTopologyNodes(
	topology IOProfileTopology,
) ([]IOProfileTopologyNode, error) {
	if len(topology.Locations) == 0 {
		return nil, errors.New("IO profile topology lacks locations")
	}
	locations := make(map[string]bool, len(topology.Locations))
	for _, location := range topology.Locations {
		if locations[location] {
			return nil, errors.New("IO profile topology repeats a location")
		}
		locations[location] = true
	}
	if (topology.Kind == "line" || topology.Kind == "uni-circle") &&
		len(topology.Locations) != 1 {
		return nil, errors.New(
			"IO profile line or circle topology requires one location",
		)
	}
	links := expectedIOProfileTopologyLinks(topology)
	nodes := make([]IOProfileTopologyNode, topology.Hosts)
	nextPool := uint64(1)
	for id := uint64(0); id < topology.Hosts; id++ {
		role := IOProfileTopologyRoleBFT
		poolCount := uint64(0)
		if id >= topology.BFTHosts {
			role = IOProfileTopologyRolePool
			poolIndex := id - topology.BFTHosts
			poolCount = 1
			if poolIndex >= topology.SingularHosts {
				poolCount = topology.DensePoolDensity
			}
			if nextPool > math.MaxUint64-poolCount {
				return nil, errors.New(
					"IO topology projection pool population overflows",
				)
			}
			nextPool += poolCount
		}
		producers := make([]string, len(links[id]))
		for index, producer := range links[id] {
			producers[index] = "node-" + strconv.FormatUint(producer, 10)
		}
		nodes[id] = IOProfileTopologyNode{
			Name:      "node-" + strconv.FormatUint(id, 10),
			NodeID:    id,
			Region:    topology.Locations[id%uint64(len(topology.Locations))],
			Role:      role,
			PoolCount: poolCount,
			Producers: producers,
		}
	}
	if nextPool-1 != topology.Pools {
		return nil, errors.New(
			"IO topology projection has a different pool population",
		)
	}
	return nodes, nil
}

func expectedIOProfileExplorer(
	topology IOProfileTopology,
) IOProfileTopologyNode {
	producers := make([]string, topology.Hosts)
	for id := uint64(0); id < topology.Hosts; id++ {
		producers[id] = "node-" + strconv.FormatUint(id, 10)
	}
	return IOProfileTopologyNode{
		Name:      "explorer",
		NodeID:    topology.Hosts,
		Region:    topology.Locations[0],
		Role:      IOProfileTopologyRoleExplorer,
		Producers: producers,
	}
}

func expectedIOProfileTopologyLinks(
	topology IOProfileTopology,
) [][]uint64 {
	links := make([][]uint64, topology.Hosts)
	switch topology.Kind {
	case "line", "uni-circle":
		ids := make([]uint64, topology.Hosts)
		for id := range ids {
			ids[id] = uint64(id)
		}
		addIOProfileRingLinks(
			links,
			ids,
			false,
			topology.Kind == "line",
		)
		if topology.Kind == "line" && len(ids) > 1 {
			links[ids[0]] = slices.DeleteFunc(
				links[ids[0]],
				func(id uint64) bool { return id == ids[len(ids)-1] },
			)
			links[ids[len(ids)-1]] = slices.DeleteFunc(
				links[ids[len(ids)-1]],
				func(id uint64) bool { return id == ids[0] },
			)
		}
	case "torus", "torus-dense":
		groups := make([][]uint64, len(topology.Locations))
		for id := uint64(0); id < topology.Hosts; id++ {
			group := id % uint64(len(topology.Locations))
			groups[group] = append(groups[group], id)
		}
		groups = slices.DeleteFunc(groups, func(group []uint64) bool {
			return len(group) == 0
		})
		for _, group := range groups {
			addIOProfileRingLinks(
				links,
				group,
				topology.Kind == "torus-dense",
				true,
			)
		}
		if len(groups) > 1 {
			for groupIndex, group := range groups {
				for position, id := range group {
					crossRegion := make([]uint64, 0, len(groups)-1)
					for offset := 1; offset < len(groups); offset++ {
						other := groups[(groupIndex+offset)%len(groups)]
						crossRegion = append(
							crossRegion,
							other[position%len(other)],
						)
					}
					links[id] = append(crossRegion, links[id]...)
				}
			}
		}
	}
	return links
}

func addIOProfileRingLinks(
	links [][]uint64,
	ids []uint64,
	dense bool,
	bidirectional bool,
) {
	if len(ids) <= 1 {
		return
	}
	if len(ids) == 2 {
		prependIOProfileRingLink(links, ids, 1)
		return
	}
	if dense {
		if len(ids) >= 9 {
			prependIOProfileRingLink(links, ids, len(ids)*2/3)
		}
		prependIOProfileRingLink(links, ids, len(ids)/3)
	}
	if bidirectional {
		prependIOProfileRingLink(links, ids, len(ids)-1)
	}
	prependIOProfileRingLink(links, ids, 1)
}

func prependIOProfileRingLink(
	links [][]uint64,
	ids []uint64,
	offset int,
) {
	for index, id := range ids {
		producer := ids[(index+offset)%len(ids)]
		links[id] = append([]uint64{producer}, links[id]...)
	}
}
