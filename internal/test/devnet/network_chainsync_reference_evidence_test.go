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
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func referenceChainSyncEvidenceFixture(
	t *testing.T,
) (NetworkExperiment, experiment.ProcessSpec, experiment.ProcessSpec, experiment.ProcessSpec) {
	t.Helper()
	root := t.TempDir()
	digest := strings.Repeat("a", 64)
	process := func(name string) experiment.ProcessSpec {
		return experiment.ProcessSpec{
			Name: name, Executable: filepath.Join(root, "cardano-node"),
			SHA256: digest, Directory: root,
			StateDirectory: filepath.Join(root, name), Generation: 1,
		}
	}
	tracer := process("reference-tracer")
	server := process(referenceNodeServerName)
	explorer := process(referenceNodeExplorerName)
	explorer.WaitBeforeReap = true
	reference := referenceChainSyncProfile("chainsync-early-byron")
	measurementNS := int64(reference.ShutdownOnSlotSynced) * int64(time.Second)
	profile := &experiment.IOProfileResolution{
		Name: "chainsync-early-byron", Scenario: "chainsync",
		MeasurementNS: measurementNS, ChainSync: reference,
		Lifecycle: experiment.IOProfileLifecycle{
			ShutdownTimeNS: &measurementNS,
		},
		Tracer: &experiment.IOProfileTracer{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TraceForwarding: true, TracingBackend: "trace-dispatcher",
		},
	}
	node := func(spec experiment.ProcessSpec, eligible bool) ExperimentNode {
		return ExperimentNode{
			Process: spec, Mode: "managed", StatePolicy: "fresh",
			Endpoint: NodeEndpoint{
				Name: spec.Name, Address: "127.0.0.1:3001",
				IsReference: true,
			},
			NtC: filepath.Join(root, spec.Name+".socket"), Eligible: eligible,
		}
	}
	trial := NetworkExperiment{
		Version: 1, ID: "reference-chainsync", ArtifactDirectory: root,
		NetworkMagic: mainnetNetworkMagic, MeasurementNS: measurementNS,
		ReadinessNS: int64(time.Second), DrainNS: int64(time.Second),
		HostCachePolicy: "uncontrolled", Workload: "chainsync",
		Nodes: []ExperimentNode{
			node(server, false), node(explorer, true),
		},
		IOProfile: profile,
	}
	return trial, tracer, server, explorer
}

func TestReferenceChainSyncEvidenceRequiresExactMeasuredRoles(t *testing.T) {
	t.Parallel()
	trial, tracer, server, explorer := referenceChainSyncEvidenceFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	runCtx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	evidence, err := newReferenceChainSyncEvidence(
		runCtx,
		fail,
		trial,
		tracer,
		server,
		explorer,
		experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	require.NoError(t, evidence.Prepare())
	require.ErrorContains(
		t,
		evidence.Finish(),
		"evidence lifecycle is incomplete",
	)

	trial.Nodes[0].Eligible = true
	_, err = newReferenceChainSyncEvidence(
		runCtx,
		fail,
		trial,
		tracer,
		server,
		explorer,
		experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "differs from its measured role")

	trial, tracer, server, explorer = referenceChainSyncEvidenceFixture(t)
	explorer.WaitBeforeReap = false
	trial.Nodes[1].Process = explorer
	_, err = newReferenceChainSyncEvidence(
		runCtx,
		fail,
		trial,
		tracer,
		server,
		explorer,
		experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "incomplete role bindings")
}

func completedReferenceChainSyncEvidenceFixture() *referenceChainSyncEvidence {
	sampling, cancel := context.WithCancel(context.Background())
	completed := func(name string) referenceChainSyncSampler {
		result := make(chan error, 1)
		result <- nil
		close(result)
		return referenceChainSyncSampler{name: name, result: result}
	}
	return &referenceChainSyncEvidence{
		plan: experiment.ChainSyncReferencePlan{
			Tracer:        experiment.ProcessSpec{Name: "reference-tracer"},
			ChainDBServer: referenceNodeServerName,
			Explorer:      referenceNodeExplorerName,
		},
		prepared: true,
		ready:    true,
		tracked: map[string]bool{
			"reference-tracer":        true,
			referenceNodeServerName:   true,
			referenceNodeExplorerName: true,
		},
		measurementAt:  time.Now().Add(-time.Second),
		measurementEnd: time.Now(),
		sampling:       sampling,
		cancelSampling: cancel,
		samplers: []referenceChainSyncSampler{
			completed("benchmark-collector"),
			completed("reference-tracer"),
			completed(referenceNodeServerName),
			completed(referenceNodeExplorerName),
		},
	}
}

func TestReferenceChainSyncEvidenceFinishRequiresCompleteLifecycle(
	t *testing.T,
) {
	t.Parallel()
	require.NoError(t, completedReferenceChainSyncEvidenceFixture().Finish())

	for _, test := range []struct {
		name   string
		mutate func(*referenceChainSyncEvidence)
	}{
		{name: "not prepared", mutate: func(e *referenceChainSyncEvidence) {
			e.prepared = false
		}},
		{name: "missing tracked process", mutate: func(e *referenceChainSyncEvidence) {
			delete(e.tracked, referenceNodeExplorerName)
		}},
		{name: "not ready", mutate: func(e *referenceChainSyncEvidence) {
			e.ready = false
		}},
		{name: "missing start", mutate: func(e *referenceChainSyncEvidence) {
			e.measurementAt = time.Time{}
		}},
		{name: "missing end", mutate: func(e *referenceChainSyncEvidence) {
			e.measurementEnd = time.Time{}
		}},
		{name: "missing sampler completion", mutate: func(e *referenceChainSyncEvidence) {
			e.samplers = e.samplers[:3]
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			evidence := completedReferenceChainSyncEvidenceFixture()
			test.mutate(evidence)
			require.ErrorContains(
				t,
				evidence.Finish(),
				"evidence lifecycle is incomplete",
			)
		})
	}
}
