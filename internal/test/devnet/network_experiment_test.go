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
	"os"
	"path/filepath"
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

func TestNetworkExperimentRequiresResolvedProfileForIOAnalysis(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.IOAnalysis = &experiment.IOAnalysisPlan{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"IO analysis requires a resolved IO profile",
	)
}

func TestNetworkExperimentAcceptsPinnedIOAnalysis(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "locli-report.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"cdfMetric":{}}`), 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.Nodes[0].Process.InputFiles = map[string]string{path: digest}
	profileInputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		profileInputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "not used by this validation fixture",
		}
	}
	delay := int64(0)
	plan.IOProfile = &experiment.IOProfileResolution{
		SourceRevision:     experiment.IOProfileSourceRevision,
		Name:               "fast",
		Family:             "empty",
		PopulationIdentity: experiment.IOProfilePopulationDefined,
		MeasurementNS:      plan.MeasurementNS,
		Inputs:             profileInputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": experiment.IOProfileSourceRevision,
		},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"dingo": {
				TransactionSubmissionStartupNS: &delay,
				StorageBackend:                 "immutable-db",
				RuntimeOptions:                 []string{},
				TracingMode:                    "structured",
				SnapshotPolicy:                 "disabled",
			},
		},
	}
	plan.IOAnalysis = &experiment.IOAnalysisPlan{
		SourceRevision:        experiment.IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}

	require.NoError(t, plan.Validate())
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
