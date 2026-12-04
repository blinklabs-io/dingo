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
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
)

// ChainSyncReferenceInput identifies one immutable source consumed while
// materializing the managed reference lifecycle.
type ChainSyncReferenceInput struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// ChainSyncReferenceGenesis identifies the five mainnet genesis inputs shared
// by the ChainDB server and explorer.
type ChainSyncReferenceGenesis struct {
	Byron    ChainSyncReferenceInput `json:"byron"`
	Shelley  ChainSyncReferenceInput `json:"shelley"`
	Alonzo   ChainSyncReferenceInput `json:"alonzo"`
	Conway   ChainSyncReferenceInput `json:"conway"`
	Dijkstra ChainSyncReferenceInput `json:"dijkstra"`
}

// ChainSyncReferencePrecedent identifies an optional earlier ledger snapshot
// from which db-analyser may resume immutable replay.
type ChainSyncReferencePrecedent struct {
	Slot  uint64                  `json:"slot"`
	Input ChainSyncReferenceInput `json:"input"`
}

// ChainSyncReferenceMithril retains the authenticated artifact transport
// settings needed to reproduce the pinned certified immutable prefix.
type ChainSyncReferenceMithril struct {
	AggregatorURL            string `json:"aggregator_url,omitempty"`
	GenesisVerificationKey   string `json:"genesis_verification_key"`
	AncillaryVerificationKey string `json:"ancillary_verification_key,omitempty"`
	DownloadDirectory        string `json:"download_directory,omitempty"`
	DownloadIdleNS           int64  `json:"download_idle_ns,omitempty"`
	DownloadMaxIdleRetries   int    `json:"download_max_idle_retries,omitempty"`
	DownloadMaxBytes         int64  `json:"download_max_bytes,omitempty"`
}

// ChainSyncReferencePlan declares the immutable sources from which the
// controller constructs one tracer-backed reference ChainSync lifecycle.
// Runtime configuration and topology are rendered under ArtifactDirectory
// only after the controller owns the run's cooperative port lease.
type ChainSyncReferencePlan struct {
	CardanoNode       ChainSyncReferenceInput      `json:"cardano_node"`
	DBAnalyser        ChainSyncReferenceInput      `json:"db_analyser"`
	CardanoTracer     ChainSyncReferenceInput      `json:"cardano_tracer"`
	TracerMetricsHelp ChainSyncReferenceInput      `json:"tracer_metrics_help"`
	Genesis           ChainSyncReferenceGenesis    `json:"genesis"`
	ChainDBServerBase *ChainSyncReferencePrecedent `json:"chaindb_server_precedent,omitempty"`
	ExplorerBase      *ChainSyncReferencePrecedent `json:"explorer_precedent,omitempty"`
	Mithril           ChainSyncReferenceMithril    `json:"mithril"`
}

type referenceChainSyncProductionInputs struct {
	tracer    referenceChainSyncTracerPlan
	nodes     referenceChainSyncNodePlan
	bootstrap mithril.BootstrapConfig
}

type referenceChainSyncProductionArtifact struct {
	Tracer referenceTracerArtifact        `json:"tracer"`
	Nodes  referenceNodeLifecycleArtifact `json:"nodes"`
}

type referenceChainSyncProductionDeps struct {
	acquireResources  func(string) (*referenceNodeResourceLease, error)
	materializeInputs func(
		NetworkExperiment,
		*referenceNodeResourceLease,
	) (referenceChainSyncProductionInputs, error)
	resolvePrefix func(
		context.Context,
		mithril.BootstrapConfig,
		uint64,
	) (*mithril.CertifiedImmutablePrefix, error)
	materializePrefix func(
		context.Context,
		mithril.BootstrapConfig,
		*mithril.CertifiedImmutablePrefix,
	) (referenceChainDBPrefixMaterialization, error)
	prepareRole func(
		context.Context,
		referenceChainDBPlan,
		referenceChainDBPrefixCopier,
		*mithril.CertifiedImmutablePrefix,
		*experiment.Journal,
	) (referenceChainDBResult, error)
	runTracer func(
		context.Context,
		referenceChainSyncTracerPlan,
		*experiment.Journal,
		func(
			context.Context,
			referenceChainSyncTracerConnection,
		) ([]referenceTracerNodeBinding, error),
	) (referenceTracerArtifact, error)
	runNodes func(
		context.Context,
		referenceChainSyncNodePlan,
		referenceChainSyncTracerConnection,
		*experiment.Journal,
	) (referenceNodeLifecycleArtifact, error)
	newEvidence func(
		context.Context,
		context.CancelCauseFunc,
		NetworkExperiment,
		referenceChainSyncTracerPlan,
		referenceChainSyncNodePlan,
		*experiment.Journal,
	) (referenceChainSyncEvidenceLifecycle, error)
}

type referenceChainSyncEvidenceLifecycle interface {
	referenceChainSyncNodeEvidence
	Prepare() error
	Finish() error
}

type referenceChainDBPrefixMaterialization interface {
	referenceChainDBPrefixCopier
	Close() error
}

func productionReferenceChainSyncDeps() referenceChainSyncProductionDeps {
	return referenceChainSyncProductionDeps{
		acquireResources:  acquireReferenceNodeResourceLease,
		materializeInputs: materializeReferenceChainSyncInputs,
		resolvePrefix:     mithril.ResolveCertifiedImmutablePrefix,
		materializePrefix: func(ctx context.Context, cfg mithril.BootstrapConfig, prefix *mithril.CertifiedImmutablePrefix) (referenceChainDBPrefixMaterialization, error) {
			return mithril.MaterializeCertifiedImmutablePrefix(ctx, cfg, prefix)
		},
		prepareRole: prepareReferenceChainDBRole,
		runTracer:   runReferenceChainSyncTracer,
		runNodes:    runReferenceChainSyncNodes,
		newEvidence: newProductionReferenceChainSyncEvidence,
	}
}

func newProductionReferenceChainSyncEvidence(
	ctx context.Context,
	fail context.CancelCauseFunc,
	trial NetworkExperiment,
	tracerPlan referenceChainSyncTracerPlan,
	nodePlan referenceChainSyncNodePlan,
	journal *experiment.Journal,
) (referenceChainSyncEvidenceLifecycle, error) {
	connection, err := validateReferenceChainSyncTracerPlan(tracerPlan)
	if err != nil {
		return nil, err
	}
	reference := referenceChainSyncProfile(nodePlan.Profile)
	if reference == nil {
		return nil, errors.New("reference ChainSync evidence profile is unavailable")
	}
	serverPlan := nodePlan.ChainDBServer
	serverPlan.DatabaseResult.Destination = serverPlan.DatabasePlan.Destination
	server, err := referenceNodeRoleRuntime(
		experiment.IOProfileChainSyncRoleChainDBServer,
		serverPlan,
		connection,
		reference.ShutdownOnSlotSynced,
		nodePlan.ChainDBServerPort,
	)
	if err != nil {
		return nil, err
	}
	explorerPlan := nodePlan.Explorer
	explorerPlan.DatabaseResult.Destination = explorerPlan.DatabasePlan.Destination
	explorer, err := referenceNodeRoleRuntime(
		experiment.IOProfileChainSyncRoleExplorer,
		explorerPlan,
		connection,
		reference.ShutdownOnSlotSynced,
		nodePlan.ExplorerPort,
	)
	if err != nil {
		return nil, err
	}
	trial.Nodes = []ExperimentNode{
		referenceChainSyncEvidenceNode(server, false),
		referenceChainSyncEvidenceNode(explorer, true),
	}
	return newReferenceChainSyncEvidence(
		ctx,
		fail,
		trial,
		referenceChainSyncTracerProcessSpec(tracerPlan),
		server.spec,
		explorer.spec,
		journal,
	)
}

func referenceChainSyncEvidenceNode(
	runtime referenceNodeRuntime,
	eligible bool,
) ExperimentNode {
	return ExperimentNode{
		Process: runtime.spec,
		Mode:    "managed",
		Endpoint: NodeEndpoint{
			Name: runtime.spec.Name, Address: runtime.address,
			IsReference: true,
		},
		NtC: runtime.socket, Eligible: eligible, StatePolicy: "fresh",
	}
}

func runReferenceChainSyncReference(
	ctx context.Context,
	plan NetworkExperiment,
	journal *experiment.Journal,
	deps referenceChainSyncProductionDeps,
) (artifact referenceChainSyncProductionArtifact, resultErr error) {
	if ctx == nil || journal == nil {
		return artifact, errors.New(
			"incomplete reference ChainSync production lifecycle",
		)
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return artifact, errors.New(
			"reference ChainSync production lifecycle requires a declared deadline",
		)
	}
	canonical, err := canonicalReferenceArtifactDirectory(
		plan.ArtifactDirectory,
	)
	if err != nil {
		return artifact, err
	}
	plan.ArtifactDirectory = canonical
	runCtx, failRun := context.WithCancelCause(ctx)
	ctx = runCtx
	defer func() { failRun(resultErr) }()
	resources, err := deps.acquireResources(plan.ArtifactDirectory)
	if err != nil {
		return artifact, fmt.Errorf(
			"acquiring reference node resources: %w",
			err,
		)
	}
	defer func() { resultErr = errors.Join(resultErr, resources.Close()) }()
	inputs, err := deps.materializeInputs(plan, resources)
	if err != nil {
		return artifact, fmt.Errorf("materializing reference inputs: %w", err)
	}
	reference := plan.IOProfile.ChainSync
	serverPrefix, err := deps.resolvePrefix(
		ctx,
		inputs.bootstrap,
		reference.ChainDBServer.MainnetChunk,
	)
	if err != nil {
		return artifact, fmt.Errorf(
			"resolving reference ChainDB server prefix: %w",
			err,
		)
	}
	if serverPrefix.Identity() != reference.ChainDBServer.CertifiedPrefix {
		return artifact, errors.New(
			"resolved reference ChainDB server prefix differs from the pinned profile",
		)
	}
	explorerPrefix, err := deps.resolvePrefix(
		ctx,
		inputs.bootstrap,
		reference.Explorer.MainnetChunk,
	)
	if err != nil {
		return artifact, fmt.Errorf(
			"resolving reference explorer prefix: %w",
			err,
		)
	}
	if explorerPrefix.Identity() != reference.Explorer.CertifiedPrefix {
		return artifact, errors.New(
			"resolved reference explorer prefix differs from the pinned profile",
		)
	}
	materialized, err := deps.materializePrefix(
		ctx,
		inputs.bootstrap,
		serverPrefix,
	)
	if err != nil {
		return artifact, fmt.Errorf(
			"materializing reference ChainDB prefix: %w",
			err,
		)
	}
	defer func() { resultErr = errors.Join(resultErr, materialized.Close()) }()
	evidence, err := deps.newEvidence(
		ctx,
		failRun,
		plan,
		inputs.tracer,
		inputs.nodes,
		journal,
	)
	if err != nil {
		return artifact, fmt.Errorf(
			"declaring reference ChainSync evidence: %w",
			err,
		)
	}
	defer func() { resultErr = errors.Join(resultErr, evidence.Finish()) }()
	if err = evidence.Prepare(); err != nil {
		return artifact, fmt.Errorf(
			"preparing reference ChainSync evidence: %w",
			err,
		)
	}
	inputs.tracer.TrackProcess = evidence.Track
	inputs.nodes.Evidence = evidence

	artifact.Tracer, err = deps.runTracer(
		ctx,
		inputs.tracer,
		journal,
		func(nodesCtx context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			explorer := &inputs.nodes.Explorer
			explorer.DatabasePrefix = explorerPrefix
			var prepareErr error
			explorer.DatabaseResult, prepareErr = deps.prepareRole(
				nodesCtx,
				explorer.DatabasePlan,
				materialized,
				explorerPrefix,
				journal,
			)
			if prepareErr != nil {
				return nil, fmt.Errorf(
					"preparing reference explorer: %w",
					prepareErr,
				)
			}
			server := &inputs.nodes.ChainDBServer
			server.DatabasePrefix = serverPrefix
			server.DatabaseResult, prepareErr = deps.prepareRole(
				nodesCtx,
				server.DatabasePlan,
				materialized,
				serverPrefix,
				journal,
			)
			if prepareErr != nil {
				return nil, fmt.Errorf(
					"preparing reference ChainDB server: %w",
					prepareErr,
				)
			}
			if closeErr := materialized.Close(); closeErr != nil {
				return nil, fmt.Errorf(
					"closing materialized reference prefix: %w",
					closeErr,
				)
			}
			var nodeErr error
			artifact.Nodes, nodeErr = deps.runNodes(
				nodesCtx,
				inputs.nodes,
				connection,
				journal,
			)
			bindings := []referenceTracerNodeBinding{
				{
					Name: referenceNodeServerName, Identity: artifact.Nodes.ChainDBServer.Process,
					Generation: inputs.nodes.ChainDBServer.Generation,
				},
				{
					Name: referenceNodeExplorerName, Identity: artifact.Nodes.Explorer.Process,
					Generation: inputs.nodes.Explorer.Generation,
				},
			}
			return bindings, nodeErr
		},
	)
	return artifact, err
}

func materializeReferenceChainSyncInputs(
	plan NetworkExperiment,
	resources *referenceNodeResourceLease,
) (referenceChainSyncProductionInputs, error) {
	var result referenceChainSyncProductionInputs
	if err := resources.Validate(
		plan.ArtifactDirectory,
		resources.ChainDBServerPort,
		resources.ExplorerPort,
	); err != nil {
		return result, err
	}
	root := filepath.Clean(plan.ArtifactDirectory)
	if err := os.Mkdir(root, 0o700); err != nil &&
		!errors.Is(err, os.ErrExist) {
		return result, err
	}
	rootInfo, err := os.Lstat(root)
	if err != nil || rootInfo.Mode()&os.ModeSymlink != 0 ||
		!rootInfo.IsDir() || rootInfo.Mode().Perm() != 0o700 {
		return result, errors.Join(
			errors.New("reference ChainSync artifact root is unsafe"),
			err,
		)
	}
	directories := []string{
		filepath.Join(root, "inputs"),
		filepath.Join(root, "genesis"),
		filepath.Join(root, "preparation"),
		filepath.Join(root, "preparation", referenceNodeServerName),
		filepath.Join(root, "preparation", referenceNodeExplorerName),
		filepath.Join(root, "tracer"),
		filepath.Join(root, referenceNodeServerName),
		filepath.Join(root, referenceNodeExplorerName),
	}
	for _, directory := range directories {
		if err := os.Mkdir(directory, 0o700); err != nil {
			return result, err
		}
	}
	sources := plan.ChainSyncReference
	inputs := filepath.Join(root, "inputs")
	genesisDirectory := filepath.Join(root, "genesis")
	copyInput := func(source ChainSyncReferenceInput, destination string, executable bool) (referenceChainDBFile, error) {
		if err := copyAttestedReferenceChainDBFile(
			source.Path,
			destination,
			source.SHA256,
		); err != nil {
			return referenceChainDBFile{}, err
		}
		if executable {
			if err := os.Chmod(destination, 0o700); err != nil {
				return referenceChainDBFile{}, err
			}
		}
		return referenceChainDBFile{
			Path:   destination,
			SHA256: source.SHA256,
		}, nil
	}
	cardanoNode, err := copyInput(
		sources.CardanoNode,
		filepath.Join(inputs, "cardano-node"),
		true,
	)
	if err != nil {
		return result, fmt.Errorf("copying cardano-node: %w", err)
	}
	dbAnalyser, err := copyInput(
		sources.DBAnalyser,
		filepath.Join(inputs, "db-analyser"),
		true,
	)
	if err != nil {
		return result, fmt.Errorf("copying db-analyser: %w", err)
	}
	cardanoTracer, err := copyInput(
		sources.CardanoTracer,
		filepath.Join(inputs, "cardano-tracer"),
		true,
	)
	if err != nil {
		return result, fmt.Errorf("copying cardano-tracer: %w", err)
	}
	metricsHelp, err := copyInput(
		sources.TracerMetricsHelp,
		filepath.Join(inputs, "tracer-metrics-help.json"),
		false,
	)
	if err != nil {
		return result, fmt.Errorf("copying tracer metrics help: %w", err)
	}
	genesisSources := []struct {
		source ChainSyncReferenceInput
		name   string
	}{
		{sources.Genesis.Byron, "genesis.byron.json"},
		{sources.Genesis.Shelley, "genesis.shelley.json"},
		{sources.Genesis.Alonzo, "genesis.alonzo.json"},
		{sources.Genesis.Conway, "genesis.conway.json"},
		{sources.Genesis.Dijkstra, "genesis.dijkstra.json"},
	}
	genesisFiles := make([]referenceChainDBFile, 0, len(genesisSources))
	for _, source := range genesisSources {
		input, copyErr := copyInput(
			source.source,
			filepath.Join(genesisDirectory, source.name),
			false,
		)
		if copyErr != nil {
			return result, fmt.Errorf("copying %s: %w", source.name, copyErr)
		}
		genesisFiles = append(genesisFiles, input)
	}
	genesis := referenceChainDBGenesis{
		Byron: genesisFiles[0], Shelley: genesisFiles[1],
		Alonzo: genesisFiles[2], Conway: genesisFiles[3],
	}
	dijkstra := genesisFiles[4]
	copyPrecedent := func(name string, source *ChainSyncReferencePrecedent) (*referenceChainDBPrecedent, error) {
		if source == nil {
			return nil, nil
		}
		input, copyErr := copyInput(
			source.Input,
			filepath.Join(inputs, name+"-precedent"),
			false,
		)
		if copyErr != nil {
			return nil, copyErr
		}
		return &referenceChainDBPrecedent{
			Slot: source.Slot, referenceChainDBFile: input,
		}, nil
	}
	serverPrecedent, err := copyPrecedent(
		referenceNodeServerName,
		sources.ChainDBServerBase,
	)
	if err != nil {
		return result, fmt.Errorf("copying ChainDB server precedent: %w", err)
	}
	explorerPrecedent, err := copyPrecedent(
		referenceNodeExplorerName,
		sources.ExplorerBase,
	)
	if err != nil {
		return result, fmt.Errorf("copying explorer precedent: %w", err)
	}

	reference := plan.IOProfile.ChainSync
	makeRole := func(
		name string,
		role experiment.IOProfileChainSyncRole,
		precedent *referenceChainDBPrecedent,
	) (referenceChainSyncNodeRolePlan, error) {
		working := filepath.Join(root, name)
		configuration, configErr := writeReferenceNodeConfiguration(
			working,
			name,
			genesis,
			dijkstra,
		)
		if configErr != nil {
			return referenceChainSyncNodeRolePlan{}, configErr
		}
		topology, topologyErr := writeReferenceNodeTopology(
			working,
			role.Role,
			resources.ChainDBServerPort,
		)
		if topologyErr != nil {
			return referenceChainSyncNodeRolePlan{}, topologyErr
		}
		databasePlan := referenceChainDBPlan{
			Role: role, Destination: filepath.Join(working, "db"),
			ArtifactDirectory: root,
			WorkingDirectory:  filepath.Join(root, "preparation", name),
			Executable:        dbAnalyser, Generation: 1, Genesis: genesis,
			Precedent: precedent,
		}
		return referenceChainSyncNodeRolePlan{
			WorkingDirectory: working,
			Executable:       cardanoNode,
			Configuration:    configuration,
			Topology:         topology,
			DijkstraGenesis:  dijkstra,
			DatabasePlan:     databasePlan,
			Generation:       1,
		}, nil
	}
	server, err := makeRole(
		referenceNodeServerName,
		reference.ChainDBServer,
		serverPrecedent,
	)
	if err != nil {
		return result, fmt.Errorf(
			"materializing ChainDB server inputs: %w",
			err,
		)
	}
	explorer, err := makeRole(
		referenceNodeExplorerName,
		reference.Explorer,
		explorerPrecedent,
	)
	if err != nil {
		return result, fmt.Errorf("materializing explorer inputs: %w", err)
	}
	tracerConfiguration, err := writeReferenceTracerConfiguration(
		inputs,
		metricsHelp.Path,
		resources.TracerEKGPort,
		resources.TracerPromPort,
	)
	if err != nil {
		return result, fmt.Errorf("materializing tracer configuration: %w", err)
	}
	result.tracer = referenceChainSyncTracerPlan{
		Profile:           plan.IOProfile.Name,
		ArtifactDirectory: root,
		WorkingDirectory:  filepath.Join(root, "tracer"),
		Executable:        cardanoTracer,
		Configuration:     tracerConfiguration,
		MetricsHelp:       metricsHelp,
		Generation:        1,
		TraceForwarding:   plan.IOProfile.ReferenceNode.TraceForwarding,
		Tracer:            *plan.IOProfile.Tracer,
		EKGPort:           resources.TracerEKGPort,
		PrometheusPort:    resources.TracerPromPort,
		ExpectedLogDirectories: []string{
			referenceNodeServerName,
			referenceNodeExplorerName,
		},
		RequireNodeBindings: true,
	}
	result.nodes = referenceChainSyncNodePlan{
		Profile: plan.IOProfile.Name, ArtifactDirectory: root,
		ReadinessTimeout:  time.Duration(plan.ReadinessNS),
		DrainTimeout:      time.Duration(plan.DrainNS),
		ChainDBServerPort: resources.ChainDBServerPort,
		ExplorerPort:      resources.ExplorerPort,
		Resources:         resources,
		ChainDBServer:     server,
		Explorer:          explorer,
	}
	result.bootstrap = mithril.BootstrapConfig{
		Network:                  "mainnet",
		Backend:                  mithril.BackendV2,
		AggregatorURL:            sources.Mithril.AggregatorURL,
		DownloadDir:              sources.Mithril.DownloadDirectory,
		VerifyCertificateChain:   true,
		GenesisVerificationKey:   sources.Mithril.GenesisVerificationKey,
		AncillaryVerificationKey: sources.Mithril.AncillaryVerificationKey,
		DownloadIdleTimeout:      time.Duration(sources.Mithril.DownloadIdleNS),
		DownloadMaxIdleRetries:   sources.Mithril.DownloadMaxIdleRetries,
		DownloadMaxBytes:         sources.Mithril.DownloadMaxBytes,
		PinnedDigest:             reference.ChainDBServer.CertifiedPrefix.Artifact.Digest,
		CertificateCache:         mithril.NewCertificateCache(),
		Logger: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		})),
	}
	return result, nil
}

func writeReferenceNodeConfiguration(
	directory string,
	name string,
	genesis referenceChainDBGenesis,
	dijkstra referenceChainDBFile,
) (referenceChainDBFile, error) {
	value := referenceNodeConfig{
		ByronGenesisFile: genesis.Byron.Path, ShelleyGenesisFile: genesis.Shelley.Path,
		AlonzoGenesisFile: genesis.Alonzo.Path, ConwayGenesisFile: genesis.Conway.Path,
		DijkstraGenesisFile: dijkstra.Path,
		ByronGenesisHash:    "5f20df933584822601f9e3f8c024eb5eb252fe8cefb24d1317dc3d432e940ebb",
		ShelleyGenesisHash:  referenceChainDBShelleyGenesisHash,
		AlonzoGenesisHash:   "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
		Protocol:            "Cardano", RequiresNetworkMagic: "RequiresNoMagic",
		ChainSyncIdleTimeout: 0, PeerSharing: false,
		SnapshotInterval: 4230, LastKnownBlockVersionMajor: 3,
		SyncTargetNumberOfActivePeers: 15, SyncTargetNumberOfEstablishedPeers: 40,
		TargetNumberOfActivePeers: 15, TargetNumberOfEstablishedPeers: 40,
		TraceOptionNodeName: name, TraceOptionResourceFrequency: 1000,
		TraceOptions: referenceNodeCanonicalTraceOptions(),
	}
	enabled := true
	zero, queueSize := uint64(0), uint64(192)
	value.ExperimentalHardForksEnabled = &enabled
	value.ExperimentalProtocolsEnabled = &enabled
	value.EnableP2P = &enabled
	value.TraceOptionForwarder.QueueSize = queueSize
	value.LedgerDB.Snapshots.SnapshotInterval = 4230
	value.LedgerDB.Snapshots.SlotOffset = 1000
	value.LedgerDB.Snapshots.RateLimit = &zero
	value.LedgerDB.Snapshots.MinDelay = &zero
	value.LedgerDB.Snapshots.MaxDelay = &zero
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return referenceChainDBFile{}, err
	}
	return writeReferenceGeneratedInput(
		filepath.Join(directory, "config.json"),
		append(data, '\n'),
	)
}

func writeReferenceNodeTopology(
	directory string,
	role string,
	serverPort uint16,
) (referenceChainDBFile, error) {
	value := map[string]any{
		"bootstrapPeers":     nil,
		"localRoots":         []any{},
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
	if role == experiment.IOProfileChainSyncRoleExplorer {
		value["localRoots"] = []any{map[string]any{
			"accessPoints": []any{map[string]any{
				"address": referenceNodeHost,
				"port":    serverPort,
			}},
			"advertise": false,
			"trustable": true,
			"valency":   1,
		}}
	} else if role != experiment.IOProfileChainSyncRoleChainDBServer {
		return referenceChainDBFile{}, errors.New("unknown reference topology role")
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return referenceChainDBFile{}, err
	}
	return writeReferenceGeneratedInput(
		filepath.Join(directory, "topology.json"),
		append(data, '\n'),
	)
}

func writeReferenceTracerConfiguration(
	directory string,
	metricsHelp string,
	ekgPort uint16,
	prometheusPort uint16,
) (referenceChainDBFile, error) {
	data, err := json.MarshalIndent(map[string]any{
		"networkMagic": referenceTracerNetworkMagic,
		"network": map[string]any{
			"tag": "AcceptAt", "contents": "tracer.socket",
		},
		"ekgRequestFreq": 1,
		"hasEKG": map[string]any{
			"epHost": "127.0.0.1", "epPort": ekgPort,
		},
		"hasPrometheus": map[string]any{
			"epHost": "127.0.0.1", "epPort": prometheusPort,
		},
		"logging": []map[string]any{{
			"logRoot": ".", "logMode": "FileMode", "logFormat": "ForMachine",
		}},
		"rotation": map[string]any{
			"rpFrequencySecs": 15, "rpKeepFilesNum": 10,
			"rpLogLimitBytes": 1_000_000_000, "rpMaxAgeHours": 24,
		},
		"metricsHelp":  metricsHelp,
		"resourceFreq": nil,
	}, "", "  ")
	if err != nil {
		return referenceChainDBFile{}, err
	}
	return writeReferenceGeneratedInput(
		filepath.Join(directory, "tracer-config.json"),
		append(data, '\n'),
	)
}

func writeReferenceGeneratedInput(
	path string,
	data []byte,
) (referenceChainDBFile, error) {
	if err := writeExclusiveFile(path, data); err != nil {
		return referenceChainDBFile{}, err
	}
	digest, err := experiment.FileSHA256(path)
	if err != nil {
		return referenceChainDBFile{}, err
	}
	return referenceChainDBFile{Path: path, SHA256: digest}, nil
}

func referenceChainSyncPlanInputs(
	plan ChainSyncReferencePlan,
) []ChainSyncReferenceInput {
	result := []ChainSyncReferenceInput{
		plan.CardanoNode, plan.DBAnalyser, plan.CardanoTracer,
		plan.TracerMetricsHelp, plan.Genesis.Byron, plan.Genesis.Shelley,
		plan.Genesis.Alonzo, plan.Genesis.Conway, plan.Genesis.Dijkstra,
	}
	for _, precedent := range []*ChainSyncReferencePrecedent{
		plan.ChainDBServerBase,
		plan.ExplorerBase,
	} {
		if precedent != nil {
			result = append(result, precedent.Input)
		}
	}
	return result
}

func validateReferenceChainSyncSources(plan NetworkExperiment) error {
	if plan.ChainSyncReference == nil {
		return errors.New("reference ChainSync source plan is missing")
	}
	paths := make(map[string]bool)
	artifactRoot := filepath.Clean(plan.ArtifactDirectory)
	for _, input := range referenceChainSyncPlanInputs(*plan.ChainSyncReference) {
		if !filepath.IsAbs(input.Path) ||
			!validReferenceTracerDigest(input.SHA256) {
			return errors.New(
				"reference ChainSync source identity is incomplete",
			)
		}
		path := filepath.Clean(input.Path)
		if chainSyncPathContains(artifactRoot, path, true) {
			return errors.New(
				"reference ChainSync source is inside its artifact root",
			)
		}
		if paths[path] {
			return errors.New(
				"reference ChainSync sources must have distinct paths",
			)
		}
		paths[path] = true
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 ||
			!info.Mode().IsRegular() {
			return errors.Join(
				errors.New("reference ChainSync source is not a regular file"),
				err,
			)
		}
		digest, err := experiment.FileSHA256(path)
		if err != nil || digest != input.SHA256 {
			return errors.Join(
				errors.New("reference ChainSync source digest mismatch"),
				err,
			)
		}
	}
	if plan.ChainSyncReference.Mithril.GenesisVerificationKey == "" ||
		plan.ChainSyncReference.Mithril.DownloadIdleNS < 0 ||
		plan.ChainSyncReference.Mithril.DownloadMaxIdleRetries < 0 ||
		plan.ChainSyncReference.Mithril.DownloadMaxBytes < 0 {
		return errors.New(
			"reference ChainSync Mithril declaration is incomplete",
		)
	}
	if plan.ChainSyncReference.Mithril.DownloadDirectory != "" &&
		!filepath.IsAbs(plan.ChainSyncReference.Mithril.DownloadDirectory) {
		return errors.New(
			"reference ChainSync Mithril download directory is not absolute",
		)
	}
	for _, precedent := range []struct {
		name string
		base *ChainSyncReferencePrecedent
		role experiment.IOProfileChainSyncRole
	}{
		{"ChainDB server", plan.ChainSyncReference.ChainDBServerBase, plan.IOProfile.ChainSync.ChainDBServer},
		{"explorer", plan.ChainSyncReference.ExplorerBase, plan.IOProfile.ChainSync.Explorer},
	} {
		if precedent.base != nil &&
			(precedent.base.Slot >= precedent.role.LedgerSnapshotSlot ||
				precedent.base.Slot >= precedent.role.CertifiedPrefix.Tip.Slot) {
			return fmt.Errorf(
				"reference %s precedent is not before its requested snapshot",
				precedent.name,
			)
		}
	}
	return nil
}

func validateReferenceChainSyncPlan(plan NetworkExperiment) error {
	if plan.IOProfile == nil || plan.IOProfile.ChainSync == nil ||
		plan.IOProfile.Scenario != "chainsync" ||
		plan.ChainSyncReference == nil {
		return errors.New(
			"reference ChainSync requires a resolved IO profile and source plan",
		)
	}
	if plan.IOProfile.Name != "chainsync-early-byron" &&
		plan.IOProfile.Name != "chainsync-early-alonzo" {
		return errors.New(
			"reference ChainSync requires a pinned tracer-backed profile",
		)
	}
	if plan.Version != 1 || plan.ID == "" ||
		!filepath.IsAbs(plan.ArtifactDirectory) || plan.MeasurementNS <= 0 ||
		plan.ReadinessNS <= 0 || plan.DrainNS <= 0 ||
		plan.HostCachePolicy != "uncontrolled" ||
		plan.NetworkMagic != mainnetNetworkMagic || plan.Workload != "chainsync" {
		return errors.New("incomplete reference ChainSync trial declaration")
	}
	canonical, err := canonicalReferenceArtifactDirectory(
		plan.ArtifactDirectory,
	)
	if err != nil {
		return err
	}
	if _, err = os.Lstat(canonical); !errors.Is(
		err,
		os.ErrNotExist,
	) {
		return errors.Join(
			errors.New(
				"reference ChainSync artifact directory must initially be absent",
			),
			err,
		)
	}
	if plan.ChainSyncPrepared != nil || len(plan.Nodes) != 0 ||
		plan.Peer != nil || plan.Generator != nil ||
		plan.GeneratorPrelaunch != nil || plan.GeneratedGenesisBaseline != nil ||
		plan.IOAnalysis != nil || len(plan.Actions) != 0 || len(plan.Plutus) != 0 ||
		len(
			plan.BodyArchive,
		) != 0 || plan.Termination != nil || plan.RequireUTC ||
		plan.ClockUncertaintyNS != 0 || plan.StabilityBlocks != 0 ||
		plan.BodyQueueCapacity != 0 || plan.MinimumInitialUTxOEntries != 0 ||
		plan.GeneratedStakeDelegators != 0 || plan.MinimumNewBlocks != 0 ||
		plan.MinimumEpochTransitions != 0 {
		return errors.New(
			"reference ChainSync cannot include a generic workload lifecycle",
		)
	}
	if plan.IOProfile.Tracer == nil ||
		plan.IOProfile.Tracer.EKG || plan.IOProfile.Tracer.WithResources ||
		plan.IOProfile.Tracer.Timeseries ||
		!plan.IOProfile.ReferenceNode.TraceForwarding {
		return errors.New(
			"reference ChainSync tracing differs from the pinned profile",
		)
	}
	declaredInputs := make(map[string]string)
	for _, input := range referenceChainSyncPlanInputs(*plan.ChainSyncReference) {
		declaredInputs[input.Path] = input.SHA256
	}
	for _, input := range plan.IOProfile.Inputs {
		if input.Disposition == "artifact" {
			declaredInputs[input.Path] = input.SHA256
		}
	}
	if err := plan.IOProfile.ValidateReferenceChainSyncEvidence(
		plan.MeasurementNS,
		referenceNodeExplorerName,
		declaredInputs,
	); err != nil {
		return err
	}
	if err := validateReferenceChainSyncSources(plan); err != nil {
		return err
	}
	return nil
}

func runReferenceChainSyncProduction(
	ctx context.Context,
	plan NetworkExperiment,
) (resultErr error) {
	canonical, err := canonicalReferenceArtifactDirectory(
		plan.ArtifactDirectory,
	)
	if err != nil {
		return err
	}
	plan.ArtifactDirectory = canonical
	watchdog := time.Duration(plan.MeasurementNS) +
		2*time.Duration(plan.ReadinessNS) + time.Duration(plan.DrainNS)
	runCtx, cancel := context.WithTimeout(ctx, watchdog)
	defer cancel()
	resources, err := acquireReferenceNodeResourceLease(plan.ArtifactDirectory)
	if err != nil {
		return fmt.Errorf("acquiring reference node resources: %w", err)
	}
	defer func() { resultErr = errors.Join(resultErr, resources.Close()) }()
	if err = os.Mkdir(plan.ArtifactDirectory, 0o700); err != nil {
		return err
	}
	journalPath := filepath.Join(plan.ArtifactDirectory, "execution.jsonl")
	journal, file, err := experiment.OpenJournal(journalPath)
	if err != nil {
		return err
	}
	deps := productionReferenceChainSyncDeps()
	deps.acquireResources = func(string) (*referenceNodeResourceLease, error) {
		return resources, nil
	}
	_, resultErr = runReferenceChainSyncReference(runCtx, plan, journal, deps)
	resultErr = experiment.FinishRecording(
		journal,
		file,
		plan.ArtifactDirectory,
		resultErr,
		nil,
	)
	if resultErr != nil {
		return resultErr
	}
	_, resultErr = readCompletedReferenceArtifacts(plan.ArtifactDirectory, nil)
	return resultErr
}
