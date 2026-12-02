//go:build linux && devnet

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

package devnet

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestNetworkExperimentAcceptsDeclaredMeasuredTopologies(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		nodes []ExperimentNode
	}{
		{
			name: "solo Dingo with independent verifier",
			nodes: []ExperimentNode{
				topologyExperimentNode("dingo", 5101, true, true),
				topologyExperimentNode("verifier", 5102, false, false),
			},
		},
		{
			name: "solo reference",
			nodes: []ExperimentNode{
				topologyExperimentNode("reference", 5101, false, true),
			},
		},
		{
			name: "homogeneous Dingo cluster with independent verifier",
			nodes: []ExperimentNode{
				topologyExperimentNode("dingo-1", 5101, true, true),
				topologyExperimentNode("dingo-2", 5102, true, true),
				topologyExperimentNode("verifier", 5103, false, false),
			},
		},
		{
			name: "homogeneous reference cluster",
			nodes: []ExperimentNode{
				topologyExperimentNode("reference-1", 5101, false, true),
				topologyExperimentNode("reference-2", 5102, false, true),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan := topologyExperiment(test.nodes...)
			require.NoError(
				t,
				plan.Validate(),
				"declared measured topology must be accepted",
			)
		})
	}
}

func TestNetworkExperimentRejectsNoMeasuredNodes(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("verifier", 5101, false, false),
	)
	require.ErrorContains(
		t,
		plan.Validate(),
		"at least one explicitly eligible node",
	)
}

func TestMeasuredExperimentEndpointsExcludeCorrectnessVerifier(t *testing.T) {
	t.Parallel()
	dingo := topologyExperimentNode("dingo", 5101, true, true)
	verifier := topologyExperimentNode("verifier", 5102, false, false)
	require.Equal(
		t,
		[]NodeEndpoint{dingo.Endpoint},
		measuredExperimentEndpoints([]ExperimentNode{dingo, verifier}),
		"the correctness verifier must not enter measured endpoints",
	)
}

func TestExperimentHeaderAboveSupportsSoloMeasurement(t *testing.T) {
	t.Parallel()
	group := NewChainGroup("dingo")
	node := group.Chain("dingo")
	node.Connected()
	want := hdr(241, 44, 'a')
	node.RollForward(want, tipOf(want))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	got, err := awaitExperimentHeaderAbove(
		ctx,
		group,
		"solo progress",
		240,
	)
	require.NoError(
		t,
		err,
		"one connected measured chain must establish progress",
	)
	require.Equal(t, want, got)
}

func TestStableExperimentHeaderSupportsSoloMeasurement(t *testing.T) {
	t.Parallel()
	want := hdr(241, 44, 'a')
	snapshot := ChainSnapshot{
		Node:      "dingo",
		Connected: true,
		Headers:   []ObservedHeader{want},
		Tip: ChainTip{
			SlotNumber:  243,
			BlockNumber: 46,
			Hash:        []byte{'b'},
		},
	}
	got, ok := stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.True(
		t,
		ok,
		"one measured chain at the declared depth must be stable",
	)
	require.Equal(t, want, got)

	snapshot.Tip.BlockNumber = 45
	_, ok = stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.False(t, ok, "the measured chain must reach the declared depth")
	snapshot.Tip.BlockNumber = 46
	snapshot.Connected = false
	_, ok = stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.False(
		t,
		ok,
		"a disconnected measured node cannot establish stability",
	)
}

func topologyExperiment(nodes ...ExperimentNode) NetworkExperiment {
	return NetworkExperiment{
		Version:           1,
		ID:                "topology",
		ArtifactDirectory: "/trial",
		MeasurementNS:     int64(time.Minute),
		ReadinessNS:       int64(time.Second),
		DrainNS:           int64(time.Second),
		HostCachePolicy:   "uncontrolled",
		StabilityBlocks:   1,
		BodyQueueCapacity: 1,
		Nodes:             nodes,
		Workload:          "idle",
	}
}

func topologyExperimentNode(
	name string,
	port int,
	dingo bool,
	eligible bool,
) ExperimentNode {
	node := ExperimentNode{
		Process: experiment.ProcessSpec{
			Name:           name,
			StateDirectory: "/trial/" + name,
		},
		Mode: "managed",
		Endpoint: NodeEndpoint{
			Name:        name,
			Address:     "127.0.0.1:" + fmt.Sprint(port),
			Role:        "relay",
			IsDingo:     dingo,
			IsReference: !dingo,
		},
		NtC:         "/trial/" + name + ".socket",
		Eligible:    eligible,
		StatePolicy: "fresh",
	}
	if eligible {
		node.Outcomes = &OutcomeExpectation{}
	}
	return node
}
