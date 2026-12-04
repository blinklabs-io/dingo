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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/stretchr/testify/require"
)

type fakeReferencePrefixMaterialization struct {
	mu     sync.Mutex
	events *[]string
	closed bool
}

type recordingReferenceChainSyncEvidence struct {
	events    *[]string
	finishErr error
}

func (e *recordingReferenceChainSyncEvidence) Prepare() error {
	*e.events = append(*e.events, "evidence-prepare")
	return nil
}

func (e *recordingReferenceChainSyncEvidence) Track(
	process *experiment.Process,
) error {
	*e.events = append(*e.events, "track-"+process.Spec.Name)
	return nil
}

func (e *recordingReferenceChainSyncEvidence) Ready(
	mithrilidentity.Prefix,
	mithrilidentity.Prefix,
) error {
	*e.events = append(*e.events, "evidence-ready")
	return nil
}

func (e *recordingReferenceChainSyncEvidence) Start() error {
	*e.events = append(*e.events, "evidence-start")
	return nil
}

func (e *recordingReferenceChainSyncEvidence) End(
	referenceNodeTargetEvidence,
) error {
	*e.events = append(*e.events, "evidence-end")
	return nil
}

func (e *recordingReferenceChainSyncEvidence) Finish() error {
	*e.events = append(*e.events, "evidence-finish")
	return e.finishErr
}

func (m *fakeReferencePrefixMaterialization) CopyVerifiedPrefix(
	context.Context,
	string,
	*mithril.CertifiedImmutablePrefix,
) error {
	return nil
}

func (m *fakeReferencePrefixMaterialization) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	*m.events = append(*m.events, "materialization-close")
	return nil
}

func tracerBackedChainSyncPlan(t *testing.T) NetworkExperiment {
	t.Helper()
	plan := preparedChainSyncPlan(t)
	plan.IOProfile.Name = strings.TrimSuffix(plan.IOProfile.Name, "-notracer")
	plan.IOProfile.ReferenceNode.TraceForwarding = true
	resolved := plan.IOProfile.Inputs["resolved-profile"]
	data, err := os.ReadFile(resolved.Path)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(data, &document))
	document["name"] = plan.IOProfile.Name
	document["node"].(map[string]any)["tracer"] = true
	data, err = json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resolved.Path, data, 0o600))
	resolved.SHA256, err = experiment.FileSHA256(resolved.Path)
	require.NoError(t, err)
	plan.IOProfile.Inputs["resolved-profile"] = resolved
	plan.Nodes = nil
	plan.ChainSyncPrepared = nil

	sourceDirectory := filepath.Join(
		filepath.Dir(plan.ArtifactDirectory),
		"reference-sources",
	)
	require.NoError(t, os.Mkdir(sourceDirectory, 0o700))
	write := func(name string, data []byte, mode os.FileMode) ChainSyncReferenceInput {
		t.Helper()
		path := filepath.Join(sourceDirectory, name)
		require.NoError(t, os.WriteFile(path, data, mode))
		digest, digestErr := experiment.FileSHA256(path)
		require.NoError(t, digestErr)
		return ChainSyncReferenceInput{Path: path, SHA256: digest}
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	executableBytes, err := os.ReadFile(executable)
	require.NoError(t, err)
	plan.ChainSyncReference = &ChainSyncReferencePlan{
		CardanoNode:       write("cardano-node", executableBytes, 0o700),
		DBAnalyser:        write("db-analyser", executableBytes, 0o700),
		CardanoTracer:     write("cardano-tracer", executableBytes, 0o700),
		TracerMetricsHelp: write("metrics-help.json", []byte("{}\n"), 0o600),
		Genesis: ChainSyncReferenceGenesis{
			Byron: write(
				"byron.json",
				[]byte("{\"era\":\"byron\"}\n"),
				0o600,
			),
			Shelley: write(
				"shelley.json",
				[]byte("{\"era\":\"shelley\"}\n"),
				0o600,
			),
			Alonzo: write(
				"alonzo.json",
				[]byte("{\"era\":\"alonzo\"}\n"),
				0o600,
			),
			Conway: write(
				"conway.json",
				[]byte("{\"era\":\"conway\"}\n"),
				0o600,
			),
			Dijkstra: write(
				"dijkstra.json",
				[]byte("{\"era\":\"dijkstra\"}\n"),
				0o600,
			),
		},
		Mithril: ChainSyncReferenceMithril{
			GenesisVerificationKey: "verified-mainnet-key",
		},
	}
	return plan
}

func TestReferenceChainSyncPlanMaterializesLeasedInputs(t *testing.T) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	require.NoError(t, validateReferenceChainSyncPlan(plan))
	resources, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, resources.Close()) })
	inputs, err := materializeReferenceChainSyncInputs(plan, resources)
	require.NoError(t, err)
	connection, err := validateReferenceChainSyncTracerPlan(inputs.tracer)
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Join(plan.ArtifactDirectory, "tracer", "tracer.socket"),
		connection.SocketPath,
	)
	require.Equal(
		t,
		resources.ChainDBServerPort,
		inputs.nodes.ChainDBServerPort,
	)
	require.Equal(t, resources.ExplorerPort, inputs.nodes.ExplorerPort)
	require.Equal(
		t,
		fmt.Sprintf("127.0.0.1:%d", resources.TracerEKGPort),
		connection.EKGAddress,
	)
	require.Equal(
		t,
		fmt.Sprintf("127.0.0.1:%d", resources.TracerPromPort),
		connection.PrometheusAddress,
	)
	require.NoError(t, resources.Validate(
		plan.ArtifactDirectory,
		inputs.nodes.ChainDBServerPort,
		inputs.nodes.ExplorerPort,
	))
	require.FileExists(
		t,
		filepath.Join(plan.ArtifactDirectory, "inputs", "cardano-node"),
	)
	require.FileExists(
		t,
		filepath.Join(
			plan.ArtifactDirectory,
			"genesis",
			"genesis.dijkstra.json",
		),
	)
	for _, role := range []struct {
		name string
		plan referenceChainSyncNodeRolePlan
		port uint16
	}{
		{
			experiment.IOProfileChainSyncRoleChainDBServer,
			inputs.nodes.ChainDBServer,
			resources.ChainDBServerPort,
		},
		{
			experiment.IOProfileChainSyncRoleExplorer,
			inputs.nodes.Explorer,
			resources.ExplorerPort,
		},
	} {
		prefix := certifiedPrefixFromIdentity(
			role.plan.DatabasePlan.Role.CertifiedPrefix,
		)
		require.NoError(
			t,
			validateReferenceChainDBPlan(role.plan.DatabasePlan, prefix),
		)
		runtime, err := referenceNodeRoleRuntime(
			role.name,
			role.plan,
			connection,
			plan.IOProfile.ChainSync.ShutdownOnSlotSynced,
			role.port,
		)
		require.NoError(t, err)
		require.NoError(t, validateReferenceNodeInputs(
			&runtime,
			resources.ChainDBServerPort,
		))
	}
	topologyData, err := os.ReadFile(inputs.nodes.Explorer.Topology.Path)
	require.NoError(t, err)
	var topology referenceNodeTopology
	require.NoError(t, json.Unmarshal(topologyData, &topology))
	require.Equal(
		t,
		resources.ChainDBServerPort,
		topology.LocalRoots[0].AccessPoints[0].Port,
	)
}

func TestReferenceChainSyncConcurrentTrialsLeaseDistinctTracerEndpoints(
	t *testing.T,
) {
	t.Parallel()
	firstPlan := tracerBackedChainSyncPlan(t)
	secondPlan := tracerBackedChainSyncPlan(t)
	acquireAtGroup := func(path string, group int) (*referenceNodeResourceLease, error) {
		canonical, err := canonicalReferenceArtifactDirectory(path)
		if err != nil {
			return nil, err
		}
		return acquireReferenceNodeResourceLeaseFromGroup(canonical, group)
	}
	preferredGroup := referenceNodeResourceGroups / 2
	first, err := acquireAtGroup(
		firstPlan.ArtifactDirectory,
		preferredGroup,
	)
	require.NoError(t, err)
	second, err := acquireAtGroup(
		secondPlan.ArtifactDirectory,
		preferredGroup,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, first.Close())
		require.NoError(t, second.Close())
	})
	firstInputs, err := materializeReferenceChainSyncInputs(firstPlan, first)
	require.NoError(t, err)
	secondInputs, err := materializeReferenceChainSyncInputs(secondPlan, second)
	require.NoError(t, err)
	ports := map[uint16]bool{}
	for _, lease := range []*referenceNodeResourceLease{first, second} {
		for _, port := range []uint16{
			lease.ChainDBServerPort,
			lease.ExplorerPort,
			lease.TracerEKGPort,
			lease.TracerPromPort,
		} {
			require.False(t, ports[port], "duplicate leased port %d", port)
			ports[port] = true
		}
	}
	require.Len(t, ports, 8)
	for _, trial := range []struct {
		inputs referenceChainSyncProductionInputs
		lease  *referenceNodeResourceLease
	}{
		{firstInputs, first},
		{secondInputs, second},
	} {
		data, readErr := os.ReadFile(trial.inputs.tracer.Configuration.Path)
		require.NoError(t, readErr)
		var config referenceTracerConfig
		require.NoError(t, json.Unmarshal(data, &config))
		require.Equal(t, trial.lease.TracerEKGPort, config.HasEKG.Port)
		require.Equal(
			t,
			trial.lease.TracerPromPort,
			config.HasPrometheus.Port,
		)
	}
	firstPorts := [4]uint16{
		first.ChainDBServerPort, first.ExplorerPort,
		first.TracerEKGPort, first.TracerPromPort,
	}
	secondPorts := [4]uint16{
		second.ChainDBServerPort, second.ExplorerPort,
		second.TracerEKGPort, second.TracerPromPort,
	}
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	firstGroup := int(first.ChainDBServerPort-referenceNodePortBase) /
		referenceNodePortsPerGroup
	secondGroup := int(second.ChainDBServerPort-referenceNodePortBase) /
		referenceNodePortsPerGroup
	firstAgain, err := acquireAtGroup(
		firstPlan.ArtifactDirectory,
		firstGroup,
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, firstAgain.Close()) }()
	secondAgain, err := acquireAtGroup(
		secondPlan.ArtifactDirectory,
		secondGroup,
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, secondAgain.Close()) }()
	require.Equal(t, firstPorts, [4]uint16{
		firstAgain.ChainDBServerPort, firstAgain.ExplorerPort,
		firstAgain.TracerEKGPort, firstAgain.TracerPromPort,
	})
	require.Equal(t, secondPorts, [4]uint16{
		secondAgain.ChainDBServerPort, secondAgain.ExplorerPort,
		secondAgain.TracerEKGPort, secondAgain.TracerPromPort,
	})
}

func TestReferenceChainSyncRejectsSymlinkedArtifactAncestorBeforeLease(
	t *testing.T,
) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	parent := t.TempDir()
	realParent := filepath.Join(parent, "real")
	require.NoError(t, os.Mkdir(realParent, 0o700))
	linkedParent := filepath.Join(parent, "linked")
	require.NoError(t, os.Symlink(realParent, linkedParent))
	plan.ArtifactDirectory = filepath.Join(linkedParent, "artifacts")
	lease, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	require.ErrorContains(t, err, "symlink-substituted ancestor")
	require.Nil(t, lease)
	require.ErrorContains(
		t,
		validateReferenceChainSyncPlan(plan),
		"symlink-substituted ancestor",
	)
	acquired := false
	deps := productionReferenceChainSyncDeps()
	deps.acquireResources = func(string) (*referenceNodeResourceLease, error) {
		acquired = true
		return nil, errors.New("unexpected lease acquisition")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err = runReferenceChainSyncReference(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		deps,
	)
	require.ErrorContains(t, err, "symlink-substituted ancestor")
	require.False(t, acquired)
	_, err = os.Lstat(filepath.Join(realParent, "artifacts"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReferenceChainSyncProductionCompositionOrder(t *testing.T) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	var events []string
	materialized := &fakeReferencePrefixMaterialization{events: &events}
	deps := referenceChainSyncProductionDeps{
		acquireResources: func(root string) (*referenceNodeResourceLease, error) {
			events = append(events, "lease")
			return acquireReferenceNodeResourceLease(root)
		},
		materializeInputs: func(_ NetworkExperiment, resources *referenceNodeResourceLease) (referenceChainSyncProductionInputs, error) {
			events = append(events, "inputs")
			require.NoError(t, resources.Validate(
				plan.ArtifactDirectory,
				resources.ChainDBServerPort,
				resources.ExplorerPort,
			))
			return referenceChainSyncProductionInputs{
				tracer: referenceChainSyncTracerPlan{
					Profile: plan.IOProfile.Name,
				},
				nodes: referenceChainSyncNodePlan{
					Profile: plan.IOProfile.Name,
					ChainDBServer: referenceChainSyncNodeRolePlan{
						DatabasePlan: referenceChainDBPlan{
							Role: plan.IOProfile.ChainSync.ChainDBServer,
						},
						Generation: 1,
					},
					Explorer: referenceChainSyncNodeRolePlan{
						DatabasePlan: referenceChainDBPlan{
							Role: plan.IOProfile.ChainSync.Explorer,
						},
						Generation: 1,
					},
				},
			}, nil
		},
		resolvePrefix: func(_ context.Context, _ mithril.BootstrapConfig, chunk uint64) (*mithril.CertifiedImmutablePrefix, error) {
			if chunk == plan.IOProfile.ChainSync.ChainDBServer.MainnetChunk {
				events = append(events, "resolve-server")
				return certifiedPrefixFromIdentity(
					plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
				), nil
			}
			events = append(events, "resolve-explorer")
			return certifiedPrefixFromIdentity(
				plan.IOProfile.ChainSync.Explorer.CertifiedPrefix,
			), nil
		},
		materializePrefix: func(context.Context, mithril.BootstrapConfig, *mithril.CertifiedImmutablePrefix) (referenceChainDBPrefixMaterialization, error) {
			events = append(events, "materialize-prefix")
			return materialized, nil
		},
		prepareRole: func(_ context.Context, role referenceChainDBPlan, _ referenceChainDBPrefixCopier, _ *mithril.CertifiedImmutablePrefix, _ *experiment.Journal) (referenceChainDBResult, error) {
			events = append(events, "prepare-"+role.Role.Role)
			return referenceChainDBResult{}, nil
		},
		runTracer: func(ctx context.Context, tracerPlan referenceChainSyncTracerPlan, _ *experiment.Journal, run func(context.Context, referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error)) (referenceTracerArtifact, error) {
			events = append(events, "tracer")
			require.NoError(t, tracerPlan.TrackProcess(&experiment.Process{
				Spec: experiment.ProcessSpec{
					Name: "reference-tracer", Generation: 1,
				},
			}))
			_, runErr := run(ctx, referenceChainSyncTracerConnection{})
			return referenceTracerArtifact{}, runErr
		},
		runNodes: func(_ context.Context, nodePlan referenceChainSyncNodePlan, _ referenceChainSyncTracerConnection, _ *experiment.Journal) (referenceNodeLifecycleArtifact, error) {
			events = append(events, "server")
			require.NoError(t, nodePlan.Evidence.Track(&experiment.Process{
				Spec: experiment.ProcessSpec{
					Name: referenceNodeServerName, Generation: 1,
				},
			}))
			events = append(events, "explorer")
			require.NoError(t, nodePlan.Evidence.Track(&experiment.Process{
				Spec: experiment.ProcessSpec{
					Name: referenceNodeExplorerName, Generation: 1,
				},
			}))
			require.NoError(t, nodePlan.Evidence.Ready(
				plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
				plan.IOProfile.ChainSync.Explorer.CertifiedPrefix,
			))
			require.NoError(t, nodePlan.Evidence.Start())
			require.NoError(t, nodePlan.Evidence.End(
				referenceNodeTargetEvidence{},
			))
			events = append(events, "target-final")
			return referenceNodeLifecycleArtifact{}, nil
		},
		newEvidence: func(context.Context, context.CancelCauseFunc, NetworkExperiment, referenceChainSyncTracerPlan, referenceChainSyncNodePlan, *experiment.Journal) (referenceChainSyncEvidenceLifecycle, error) {
			events = append(events, "evidence-declare")
			return &recordingReferenceChainSyncEvidence{events: &events}, nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := runReferenceChainSyncReference(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		deps,
	)
	require.NoError(t, err)
	require.Equal(t, []string{
		"lease",
		"inputs",
		"resolve-server",
		"resolve-explorer",
		"materialize-prefix",
		"evidence-declare",
		"evidence-prepare",
		"tracer",
		"track-reference-tracer",
		"prepare-explorer",
		"prepare-chaindb_server",
		"materialization-close",
		"server",
		"track-node-0",
		"explorer",
		"track-explorer",
		"evidence-ready",
		"evidence-start",
		"evidence-end",
		"target-final",
		"evidence-finish",
	}, events)
}

func TestReferenceChainSyncProductionDeclaresExactEvidenceGenerations(
	t *testing.T,
) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	resources, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, resources.Close()) })
	inputs, err := materializeReferenceChainSyncInputs(plan, resources)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	runCtx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	declared, err := newProductionReferenceChainSyncEvidence(
		runCtx,
		fail,
		plan,
		inputs.tracer,
		inputs.nodes,
		experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	evidence, ok := declared.(*referenceChainSyncEvidence)
	require.True(t, ok)
	defer evidence.cancelSampling()
	require.Equal(
		t,
		referenceChainSyncTracerProcessSpec(inputs.tracer),
		evidence.plan.Tracer,
	)
	require.Len(t, evidence.trial.Nodes, 2)
	for _, node := range evidence.trial.Nodes {
		require.Equal(t, uint64(1), node.Process.Generation)
		require.Equal(t, node.Process.Name, node.Endpoint.Name)
		require.Equal(t, "managed", node.Mode)
		require.True(t, node.Endpoint.IsReference)
		require.Equal(
			t,
			node.Process.Name == referenceNodeExplorerName,
			node.Process.WaitBeforeReap,
		)
		require.Equal(
			t,
			node.Process.Name == referenceNodeExplorerName,
			node.Eligible,
		)
	}
}

func TestReferenceChainSyncProductionFinishesEvidenceAfterTracerFailure(
	t *testing.T,
) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	var events []string
	materialized := &fakeReferencePrefixMaterialization{events: &events}
	deps := productionReferenceChainSyncDeps()
	deps.materializeInputs = func(NetworkExperiment, *referenceNodeResourceLease) (referenceChainSyncProductionInputs, error) {
		return referenceChainSyncProductionInputs{
			tracer: referenceChainSyncTracerPlan{Profile: plan.IOProfile.Name},
			nodes:  referenceChainSyncNodePlan{Profile: plan.IOProfile.Name},
		}, nil
	}
	deps.resolvePrefix = func(_ context.Context, _ mithril.BootstrapConfig, chunk uint64) (*mithril.CertifiedImmutablePrefix, error) {
		if chunk == plan.IOProfile.ChainSync.ChainDBServer.MainnetChunk {
			return certifiedPrefixFromIdentity(
				plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
			), nil
		}
		return certifiedPrefixFromIdentity(
			plan.IOProfile.ChainSync.Explorer.CertifiedPrefix,
		), nil
	}
	deps.materializePrefix = func(context.Context, mithril.BootstrapConfig, *mithril.CertifiedImmutablePrefix) (referenceChainDBPrefixMaterialization, error) {
		return materialized, nil
	}
	deps.newEvidence = func(context.Context, context.CancelCauseFunc, NetworkExperiment, referenceChainSyncTracerPlan, referenceChainSyncNodePlan, *experiment.Journal) (referenceChainSyncEvidenceLifecycle, error) {
		return &recordingReferenceChainSyncEvidence{events: &events}, nil
	}
	deps.runTracer = func(context.Context, referenceChainSyncTracerPlan, *experiment.Journal, func(context.Context, referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error)) (referenceTracerArtifact, error) {
		events = append(events, "tracer-failure")
		return referenceTracerArtifact{}, errors.New("tracer failed")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := runReferenceChainSyncReference(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		deps,
	)
	require.ErrorContains(t, err, "tracer failed")
	require.Equal(t, []string{
		"evidence-prepare",
		"tracer-failure",
		"evidence-finish",
		"materialization-close",
	}, events)
	reacquired, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	require.NoError(t, err)
	require.NoError(t, reacquired.Close())
}

func TestReferenceChainSyncProductionReleasesLeaseAfterInputFailure(
	t *testing.T,
) {
	t.Parallel()
	plan := tracerBackedChainSyncPlan(t)
	var leased *referenceNodeResourceLease
	deps := productionReferenceChainSyncDeps()
	deps.acquireResources = func(root string) (*referenceNodeResourceLease, error) {
		var err error
		leased, err = acquireReferenceNodeResourceLease(root)
		return leased, err
	}
	deps.materializeInputs = func(NetworkExperiment, *referenceNodeResourceLease) (referenceChainSyncProductionInputs, error) {
		return referenceChainSyncProductionInputs{}, errors.New("materialize")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := runReferenceChainSyncReference(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		deps,
	)
	require.ErrorContains(t, err, "materializing reference inputs: materialize")
	reacquired, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reacquired.Close()) })
	require.Equal(t, leased.ChainDBServerPort, reacquired.ChainDBServerPort)
	require.Equal(t, leased.ExplorerPort, reacquired.ExplorerPort)
}
