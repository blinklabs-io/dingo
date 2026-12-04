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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"time"

	mithrilidentity "github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
	"golang.org/x/sys/unix"
)

const (
	referenceNodeHost              = "127.0.0.1"
	referenceNodeServerName        = "node-0"
	referenceNodeExplorerName      = "explorer"
	referenceNodeReadinessInterval = 20 * time.Millisecond
)

type referenceChainSyncNodeRolePlan struct {
	WorkingDirectory string
	Executable       referenceChainDBFile
	Configuration    referenceChainDBFile
	Topology         referenceChainDBFile
	DijkstraGenesis  referenceChainDBFile
	DatabasePlan     referenceChainDBPlan
	DatabasePrefix   *mithril.CertifiedImmutablePrefix
	DatabaseResult   referenceChainDBResult
	Generation       uint64
}

type referenceChainSyncNodePlan struct {
	Profile             string
	ArtifactDirectory   string
	ReadinessTimeout    time.Duration
	DrainTimeout        time.Duration
	ChainDBServerPort   uint16
	ExplorerPort        uint16
	Resources           *referenceNodeResourceLease
	Evidence            referenceChainSyncNodeEvidence
	StartTargetObserver referenceNodeTargetObserverFactory
	ChainDBServer       referenceChainSyncNodeRolePlan
	Explorer            referenceChainSyncNodeRolePlan
}

type referenceChainSyncNodeEvidence interface {
	Track(*experiment.Process) error
	Ready(mithrilidentity.Prefix, mithrilidentity.Prefix) error
	Start() error
	End(referenceNodeTargetEvidence) error
}

type referenceNodeTargetEvidence struct {
	Source              string                         `json:"source"`
	Endpoint            string                         `json:"endpoint"`
	Session             uint64                         `json:"session"`
	Occurrence          uint64                         `json:"occurrence"`
	Point               mithrilidentity.Point          `json:"point"`
	ObservedAt          time.Time                      `json:"observed_at"`
	ObservedMonotonicNS int64                          `json:"observed_monotonic_ns"`
	Controller          experiment.ProcessIdentity     `json:"controller"`
	PeerCredentials     experiment.UnixPeerCredentials `json:"peer_credentials"`
	Process             experiment.ProcessIdentity     `json:"process"`
	ProcessGeneration   uint64                         `json:"process_generation"`
	HostClock           experiment.HostClockPair       `json:"host_clock"`
	Clock               experiment.ClockQuality        `json:"clock"`

	observerStarted time.Time
}

const referenceNodeTargetBoundaryKind = "reference.target.final"

type referenceNodeTargetBoundary struct {
	Evidence          referenceNodeTargetEvidence `json:"evidence"`
	ExitedAt          time.Time                   `json:"exited_at"`
	ExitedMonotonicNS int64                       `json:"exited_monotonic_ns"`
}

type referenceNodeLedgerArtifact struct {
	Slot   uint64 `json:"slot"`
	Source string `json:"source"`
	referenceTracerFileArtifact
}

type referenceNodeRoleArtifact struct {
	Role                     string                            `json:"role"`
	PreparedRole             experiment.IOProfileChainSyncRole `json:"prepared_role"`
	Process                  experiment.ProcessIdentity        `json:"process"`
	Arguments                []string                          `json:"arguments"`
	Configuration            referenceChainDBFile              `json:"configuration"`
	Topology                 referenceChainDBFile              `json:"topology"`
	InputFiles               map[string]string                 `json:"input_files"`
	Database                 string                            `json:"database"`
	PreparedLedgerSnapshots  []referenceNodeLedgerArtifact     `json:"prepared_ledger_snapshots"`
	SnapshotInfoSHA256       string                            `json:"snapshot_info_sha256"`
	GCStats                  referenceTracerFileArtifact       `json:"gcstats"`
	RuntimeLedger            []referenceNodeLedgerArtifact     `json:"runtime_ledger"`
	Socket                   string                            `json:"socket"`
	Address                  string                            `json:"address"`
	Ready                    bool                              `json:"ready"`
	NaturalTargetTermination bool                              `json:"natural_target_termination"`
	ExitedAt                 time.Time                         `json:"exited_at"`
	ExitedMonotonicNS        int64                             `json:"exited_monotonic_ns"`
	OwnerTerminated          bool                              `json:"owner_terminated"`
	Target                   referenceNodeTargetEvidence       `json:"target"`
	Stdout                   experiment.RawArtifact            `json:"stdout"`
	Stderr                   experiment.RawArtifact            `json:"stderr"`
}

type referenceNodeLifecycleArtifact struct {
	Profile       string                    `json:"profile"`
	ChainDBServer referenceNodeRoleArtifact `json:"chaindb_server"`
	Explorer      referenceNodeRoleArtifact `json:"explorer"`
	Complete      bool                      `json:"complete"`
	Error         string                    `json:"error,omitempty"`
}

type referenceNodeTraceOption struct {
	Severity string   `json:"severity,omitempty"`
	Backends []string `json:"backends,omitempty"`
	Detail   string   `json:"detail,omitempty"`
}

type referenceNodeConfig struct {
	ByronGenesisFile                   string `json:"ByronGenesisFile"`
	ShelleyGenesisFile                 string `json:"ShelleyGenesisFile"`
	AlonzoGenesisFile                  string `json:"AlonzoGenesisFile"`
	ConwayGenesisFile                  string `json:"ConwayGenesisFile"`
	DijkstraGenesisFile                string `json:"DijkstraGenesisFile"`
	AlonzoGenesisHash                  string `json:"AlonzoGenesisHash"`
	ByronGenesisHash                   string `json:"ByronGenesisHash"`
	ShelleyGenesisHash                 string `json:"ShelleyGenesisHash"`
	Protocol                           string `json:"Protocol"`
	RequiresNetworkMagic               string `json:"RequiresNetworkMagic"`
	ChainSyncIdleTimeout               uint64 `json:"ChainSyncIdleTimeout"`
	PeerSharing                        bool   `json:"PeerSharing"`
	ExperimentalHardForksEnabled       *bool  `json:"ExperimentalHardForksEnabled"`
	ExperimentalProtocolsEnabled       *bool  `json:"ExperimentalProtocolsEnabled"`
	EnableP2P                          *bool  `json:"EnableP2P"`
	SyncTargetNumberOfActivePeers      uint64 `json:"SyncTargetNumberOfActivePeers"`
	SyncTargetNumberOfEstablishedPeers uint64 `json:"SyncTargetNumberOfEstablishedPeers"`
	TargetNumberOfActivePeers          uint64 `json:"TargetNumberOfActivePeers"`
	TargetNumberOfEstablishedPeers     uint64 `json:"TargetNumberOfEstablishedPeers"`
	LastKnownBlockVersionMajor         uint64 `json:"LastKnownBlockVersion-Major"`
	SnapshotInterval                   uint64 `json:"SnapshotInterval"`
	TraceOptionNodeName                string `json:"TraceOptionNodeName"`
	TraceOptionResourceFrequency       uint64 `json:"TraceOptionResourceFrequency"`
	TraceOptionForwarder               struct {
		QueueSize uint64 `json:"queueSize"`
	} `json:"TraceOptionForwarder"`
	TraceOptions map[string]referenceNodeTraceOption `json:"TraceOptions"`
	LedgerDB     struct {
		Snapshots struct {
			SnapshotInterval   uint64  `json:"SnapshotInterval"`
			NumOfDiskSnapshots *uint64 `json:"NumOfDiskSnapshots"`
			SlotOffset         uint64  `json:"SlotOffset"`
			RateLimit          *uint64 `json:"RateLimit"`
			MinDelay           *uint64 `json:"MinDelay"`
			MaxDelay           *uint64 `json:"MaxDelay"`
		} `json:"Snapshots"`
	} `json:"LedgerDB"`
}

type referenceNodeTopology struct {
	BootstrapPeers json.RawMessage `json:"bootstrapPeers"`
	LocalRoots     []struct {
		AccessPoints []struct {
			Address string `json:"address"`
			Port    uint16 `json:"port"`
		} `json:"accessPoints"`
		Advertise *bool  `json:"advertise"`
		Trustable bool   `json:"trustable"`
		Valency   uint64 `json:"valency"`
	} `json:"localRoots"`
	PublicRoots        []json.RawMessage `json:"publicRoots"`
	UseLedgerAfterSlot int64             `json:"useLedgerAfterSlot"`
}

func referenceNodeCanonicalTraceOptions() map[string]referenceNodeTraceOption {
	result := map[string]referenceNodeTraceOption{
		"": {
			Severity: "Notice",
			Backends: []string{
				"Stdout MachineFormat", "EKGBackend", "Forwarder",
			},
		},
	}
	bySeverity := map[string][]string{
		"Debug": {
			"BlockFetch.Client", "BlockFetch.Server", "ChainDB",
			"ChainSync.Client", "ChainSync.ServerHeader", "Forge.Loop",
			"Forge.StateInfo", "Mempool", "Net.AcceptPolicy",
			"Net.ConnectionManager.Local", "Net.ConnectionManager.Remote",
			"Net.ErrorPolicy", "Net.Handshake.Local", "Net.Handshake.Remote",
			"Net.InboundGovernor.Local", "Net.InboundGovernor.Remote",
			"Net.InboundGovernor.Transition", "Net.PeerSelection.Actions",
			"Net.PeerSelection.Counters", "Net.PeerSelection.Selection",
			"Net.Peers.Ledger", "Net.Peers.LocalRoot", "Net.Peers.PublicRoot",
			"Net.Server.Local", "Net.Server.Remote", "Resources",
			"Startup.DiffusionInit", "TxSubmission.TxInbound",
		},
		"Notice": {
			"BlockFetch.Decision", "BlockFetch.Remote",
			"BlockFetch.Remote.Serialised", "BlockchainTime",
			"ChainDB.ReplayBlock.LedgerReplay", "ChainSync.Local",
			"ChainSync.Remote", "ChainSync.Remote.Serialised",
			"ChainSync.ServerBlock", "Net", "Net.DNSResolver",
			"Net.Mux.Local", "Net.Mux.Remote", "Net.PeerSelection.Initiator",
			"Net.PeerSelection.Responder", "NodeState", "Shutdown", "Startup",
			"StateQueryServer", "TxSubmission.Local",
			"TxSubmission.LocalServer", "TxSubmission.MonitorClient",
			"TxSubmission.Remote", "TxSubmission.TxOutbound",
		},
		"Info": {
			"Consensus.GSM", "Net.InboundGovernor.Local.RemoteState",
			"LedgerMetrics", "Version.NodeVersion",
		},
		"Silence": {
			"ChainDB.LedgerEvent.Flavor.V1", "ChainDB.LedgerEvent.Flavor.V2",
			"ChainDB.PerasCertDbEvent", "Mempool.Synced",
			"ChainDB.LedgerEvent.Forker", "Mempool.AttemptAdd",
			"Mempool.LedgerFound", "Mempool.LedgerNotFound",
			"Mempool.SyncNotNeeded",
		},
	}
	for severity, names := range bySeverity {
		for _, name := range names {
			result[name] = referenceNodeTraceOption{Severity: severity}
		}
	}
	counters := result["Net.PeerSelection.Counters"]
	counters.Detail = "DMinimal"
	result["Net.PeerSelection.Counters"] = counters
	return result
}

type referenceNodeRuntime struct {
	role     string
	name     string
	address  string
	socket   string
	spec     experiment.ProcessSpec
	plan     referenceChainSyncNodeRolePlan
	process  *experiment.Process
	identity os.FileInfo
}

func referenceNodeRoleRuntime(
	role string,
	plan referenceChainSyncNodeRolePlan,
	tracer referenceChainSyncTracerConnection,
	shutdownSlot uint64,
	port uint16,
) (referenceNodeRuntime, error) {
	var name string
	switch role {
	case experiment.IOProfileChainSyncRoleChainDBServer:
		name = referenceNodeServerName
	case experiment.IOProfileChainSyncRoleExplorer:
		name = referenceNodeExplorerName
	default:
		return referenceNodeRuntime{}, errors.New("unknown reference node role")
	}
	socket := filepath.Join(plan.WorkingDirectory, "node.socket")
	arguments := make([]string, 0, 13+len(tracer.NodeArguments)+5)
	arguments = append(arguments,
		"run",
		"--config", plan.Configuration.Path,
		"--database-path", plan.DatabaseResult.Destination,
		"--topology", plan.Topology.Path,
		"--host-addr", referenceNodeHost,
		"--port", strconv.FormatUint(uint64(port), 10),
		"--socket-path", socket,
	)
	arguments = append(arguments, tracer.NodeArguments...)
	arguments = append(arguments,
		"+RTS", "-scardano-node.gcstats", "-RTS",
	)
	if role == experiment.IOProfileChainSyncRoleExplorer {
		arguments = append(
			arguments,
			"--shutdown-on-slot-synced",
			strconv.FormatUint(shutdownSlot, 10),
		)
	}
	inputs := map[string]string{
		plan.Configuration.Path:                plan.Configuration.SHA256,
		plan.Topology.Path:                     plan.Topology.SHA256,
		plan.DatabasePlan.Genesis.Byron.Path:   plan.DatabasePlan.Genesis.Byron.SHA256,
		plan.DatabasePlan.Genesis.Shelley.Path: plan.DatabasePlan.Genesis.Shelley.SHA256,
		plan.DatabasePlan.Genesis.Alonzo.Path:  plan.DatabasePlan.Genesis.Alonzo.SHA256,
		plan.DatabasePlan.Genesis.Conway.Path:  plan.DatabasePlan.Genesis.Conway.SHA256,
		plan.DijkstraGenesis.Path:              plan.DijkstraGenesis.SHA256,
	}
	return referenceNodeRuntime{
		role: role, name: name,
		address: fmt.Sprintf("%s:%d", referenceNodeHost, port),
		socket:  socket, plan: plan,
		spec: experiment.ProcessSpec{
			Name: name, Executable: plan.Executable.Path,
			SHA256: plan.Executable.SHA256, Arguments: arguments,
			Directory: plan.WorkingDirectory,
			Environment: []string{
				"TRACE_DISPATCHER_LOGGING_HOSTNAME=" + name,
			},
			StateDirectory: plan.DatabaseResult.Destination,
			InputFiles:     inputs,
			Generation:     plan.Generation,
			WaitBeforeReap: role == experiment.IOProfileChainSyncRoleExplorer,
		},
	}, nil
}

func validateReferenceChainSyncNodePlan(
	plan referenceChainSyncNodePlan,
	tracer referenceChainSyncTracerConnection,
) (referenceNodeRuntime, referenceNodeRuntime, error) {
	if plan.Profile != "chainsync-early-byron" &&
		plan.Profile != "chainsync-early-alonzo" {
		return referenceNodeRuntime{}, referenceNodeRuntime{}, errors.New(
			"reference nodes require a pinned tracer-backed ChainSync profile",
		)
	}
	if !filepath.IsAbs(plan.ArtifactDirectory) ||
		plan.ReadinessTimeout <= 0 || plan.DrainTimeout <= 0 ||
		plan.ChainDBServerPort == 0 || plan.ExplorerPort == 0 ||
		plan.ChainDBServerPort == plan.ExplorerPort || plan.Resources == nil ||
		plan.StartTargetObserver == nil ||
		len(tracer.NodeArguments) != 2 ||
		tracer.NodeArguments[0] != "--tracer-socket-path-connect" ||
		tracer.NodeArguments[1] != tracer.SocketPath {
		return referenceNodeRuntime{}, referenceNodeRuntime{}, errors.New(
			"incomplete reference node lifecycle declaration",
		)
	}
	if err := plan.Resources.Validate(
		plan.ArtifactDirectory,
		plan.ChainDBServerPort,
		plan.ExplorerPort,
	); err != nil {
		return referenceNodeRuntime{}, referenceNodeRuntime{}, err
	}
	reference := referenceChainSyncProfile(plan.Profile)
	if reference == nil {
		return referenceNodeRuntime{}, referenceNodeRuntime{}, errors.New(
			"reference node profile is unavailable",
		)
	}
	server, err := referenceNodeRoleRuntime(
		experiment.IOProfileChainSyncRoleChainDBServer,
		plan.ChainDBServer,
		tracer,
		reference.ShutdownOnSlotSynced,
		plan.ChainDBServerPort,
	)
	if err != nil {
		return server, referenceNodeRuntime{}, err
	}
	explorer, err := referenceNodeRoleRuntime(
		experiment.IOProfileChainSyncRoleExplorer,
		plan.Explorer,
		tracer,
		reference.ShutdownOnSlotSynced,
		plan.ExplorerPort,
	)
	if err != nil {
		return server, explorer, err
	}
	if server.socket == explorer.socket ||
		server.plan.Generation != explorer.plan.Generation ||
		chainSyncPathsOverlap(
			server.plan.WorkingDirectory,
			explorer.plan.WorkingDirectory,
		) ||
		chainSyncPathsOverlap(
			server.plan.DatabaseResult.Destination,
			explorer.plan.DatabaseResult.Destination,
		) {
		return server, explorer, errors.New(
			"reference node generations must match and working, database and socket paths must be distinct",
		)
	}
	if err = validateReferenceNodeLayout(plan, tracer, server, explorer); err != nil {
		return server, explorer, err
	}
	for _, runtime := range []*referenceNodeRuntime{&server, &explorer} {
		if err = validateReferenceNodeRole(plan, runtime); err != nil {
			return server, explorer, fmt.Errorf(
				"validating reference %s: %w", runtime.role, err,
			)
		}
	}
	return server, explorer, nil
}

func validateReferenceNodeLayout(
	plan referenceChainSyncNodePlan,
	tracer referenceChainSyncTracerConnection,
	server referenceNodeRuntime,
	explorer referenceNodeRuntime,
) error {
	root := filepath.Clean(plan.ArtifactDirectory)
	if tracer.SocketPath != filepath.Join(root, "tracer", "tracer.socket") ||
		server.plan.WorkingDirectory != filepath.Join(
			root,
			referenceNodeServerName,
		) ||
		explorer.plan.WorkingDirectory != filepath.Join(
			root,
			referenceNodeExplorerName,
		) {
		return errors.New(
			"reference tracer and role layout differ from the run artifact root",
		)
	}
	for _, runtime := range []referenceNodeRuntime{server, explorer} {
		if runtime.plan.DatabaseResult.Destination !=
			filepath.Join(runtime.plan.WorkingDirectory, "db") ||
			runtime.plan.Configuration.Path !=
				filepath.Join(runtime.plan.WorkingDirectory, "config.json") ||
			runtime.plan.Topology.Path !=
				filepath.Join(runtime.plan.WorkingDirectory, "topology.json") ||
			runtime.plan.Executable.Path != filepath.Join(
				root,
				"inputs",
				"cardano-node",
			) {
			return errors.New(
				"reference node inputs differ from the exact role layout",
			)
		}
	}
	expectedGenesis := []struct {
		server   referenceChainDBFile
		explorer referenceChainDBFile
		path     string
	}{
		{
			server.plan.DatabasePlan.Genesis.Byron,
			explorer.plan.DatabasePlan.Genesis.Byron,
			"genesis.byron.json",
		},
		{
			server.plan.DatabasePlan.Genesis.Shelley,
			explorer.plan.DatabasePlan.Genesis.Shelley,
			"genesis.shelley.json",
		},
		{
			server.plan.DatabasePlan.Genesis.Alonzo,
			explorer.plan.DatabasePlan.Genesis.Alonzo,
			"genesis.alonzo.json",
		},
		{
			server.plan.DatabasePlan.Genesis.Conway,
			explorer.plan.DatabasePlan.Genesis.Conway,
			"genesis.conway.json",
		},
		{
			server.plan.DijkstraGenesis,
			explorer.plan.DijkstraGenesis,
			"genesis.dijkstra.json",
		},
	}
	for _, input := range expectedGenesis {
		path := filepath.Join(root, "genesis", input.path)
		if input.server != input.explorer || input.server.Path != path {
			return errors.New(
				"reference roles do not share the exact read-only genesis inputs",
			)
		}
	}
	return nil
}

func validateReferenceNodeRole(
	plan referenceChainSyncNodePlan,
	runtime *referenceNodeRuntime,
) error {
	role := runtime.plan
	if role.DatabasePlan.Role.Role != runtime.role ||
		role.DatabasePlan.ArtifactDirectory != plan.ArtifactDirectory ||
		role.DatabasePlan.Destination != role.DatabaseResult.Destination ||
		role.Generation == 0 || !filepath.IsAbs(role.WorkingDirectory) ||
		role.DatabasePrefix == nil {
		return errors.New("prepared database does not match its reference role")
	}
	artifactRoot, err := normalizeChainSyncStatePath(plan.ArtifactDirectory)
	if err != nil {
		return err
	}
	workingRoot, err := normalizeChainSyncStatePath(role.WorkingDirectory)
	if err != nil || !chainSyncPathContains(artifactRoot, workingRoot, false) {
		return errors.Join(
			errors.New(
				"reference node working directory is outside its artifact directory",
			),
			err,
		)
	}
	workingInfo, err := os.Lstat(role.WorkingDirectory)
	if err != nil || workingInfo.Mode()&os.ModeSymlink != 0 ||
		!workingInfo.IsDir() {
		return errors.Join(
			errors.New("reference node working directory is unavailable"), err,
		)
	}
	if !knownReferenceChainDBRole(role.DatabasePlan.Role) ||
		(role.DatabasePlan.Role != referenceChainDBRoleForProfile(plan.Profile, runtime.role)) {
		return errors.New("reference role differs from the pinned profile")
	}
	if err := validateReferenceChainDB(
		role.DatabasePlan, role.DatabasePrefix, role.DatabaseResult,
	); err != nil {
		return fmt.Errorf("validating prepared ChainDB: %w", err)
	}
	if err := validateReferenceNodeInputs(
		runtime,
		plan.ChainDBServerPort,
	); err != nil {
		return err
	}
	if _, err = os.Lstat(runtime.socket); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(
			errors.New(
				"reference node socket path is not initially absent",
			),
			err,
		)
	}
	return runtime.spec.Validate()
}

func referenceChainDBRoleForProfile(
	profile string,
	role string,
) experiment.IOProfileChainSyncRole {
	for _, entry := range experiment.IOProfileCatalog() {
		if entry.Name != profile || entry.ChainSyncReference == nil {
			continue
		}
		if role == experiment.IOProfileChainSyncRoleChainDBServer {
			return entry.ChainSyncReference.ChainDBServer
		}
		return entry.ChainSyncReference.Explorer
	}
	return experiment.IOProfileChainSyncRole{}
}

func referenceChainSyncProfile(
	profile string,
) *experiment.IOProfileChainSyncReference {
	for _, entry := range experiment.IOProfileCatalog() {
		if entry.Name == profile {
			return entry.ChainSyncReference
		}
	}
	return nil
}

func validateReferenceNodeInputs(
	runtime *referenceNodeRuntime,
	serverPort uint16,
) error {
	role := runtime.plan
	files := []referenceChainDBFile{
		role.Executable, role.Configuration, role.Topology,
		role.DatabasePlan.Genesis.Byron, role.DatabasePlan.Genesis.Shelley,
		role.DatabasePlan.Genesis.Alonzo, role.DatabasePlan.Genesis.Conway,
		role.DijkstraGenesis,
	}
	paths := make(map[string]bool, len(files))
	for _, file := range files {
		if !filepath.IsAbs(file.Path) ||
			!validReferenceTracerDigest(file.SHA256) ||
			paths[filepath.Clean(file.Path)] {
			return errors.New(
				"reference node inputs require distinct absolute identities",
			)
		}
		paths[filepath.Clean(file.Path)] = true
		info, err := os.Lstat(file.Path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 ||
			!info.Mode().IsRegular() {
			return errors.Join(
				errors.New("reference node input is not a regular file"),
				err,
			)
		}
		digest, err := experiment.FileSHA256(file.Path)
		if err != nil || digest != file.SHA256 {
			return errors.Join(
				errors.New("reference node input digest mismatch"),
				err,
			)
		}
	}
	data, err := os.ReadFile(role.Configuration.Path)
	if err != nil {
		return err
	}
	var config referenceNodeConfig
	var configFields map[string]json.RawMessage
	if err = json.Unmarshal(data, &configFields); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err = decoder.Decode(&config); err != nil {
		return err
	}
	var extra any
	if err = decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("reference node configuration has trailing data")
	}
	for _, field := range []string{
		"ChainSyncIdleTimeout", "PeerSharing", "SnapshotInterval",
		"ExperimentalHardForksEnabled", "ExperimentalProtocolsEnabled",
		"EnableP2P", "SyncTargetNumberOfActivePeers",
		"SyncTargetNumberOfEstablishedPeers", "TargetNumberOfActivePeers",
		"TargetNumberOfEstablishedPeers", "LastKnownBlockVersion-Major",
		"TraceOptionNodeName", "TraceOptionResourceFrequency",
		"TraceOptionForwarder", "TraceOptions", "LedgerDB",
	} {
		if _, ok := configFields[field]; !ok {
			return errors.New(
				"reference node configuration omits a pinned Workbench field",
			)
		}
	}
	if err = validateReferenceNodeTraceOptions(
		configFields["TraceOptions"],
	); err != nil {
		return errors.Join(
			errors.New(
				"reference node configuration differs from the pinned Workbench semantics",
			),
			err,
		)
	}
	retention := uint64(2)
	if config.LedgerDB.Snapshots.NumOfDiskSnapshots != nil {
		retention = *config.LedgerDB.Snapshots.NumOfDiskSnapshots
	}
	if config.TraceOptionNodeName != runtime.name ||
		config.TraceOptionResourceFrequency != 1000 ||
		config.TraceOptionForwarder.QueueSize != 192 ||
		config.ChainSyncIdleTimeout != 0 || config.PeerSharing ||
		config.ExperimentalHardForksEnabled == nil ||
		!*config.ExperimentalHardForksEnabled ||
		config.ExperimentalProtocolsEnabled == nil ||
		!*config.ExperimentalProtocolsEnabled || config.EnableP2P == nil ||
		!*config.EnableP2P || config.SyncTargetNumberOfActivePeers != 15 ||
		config.SyncTargetNumberOfEstablishedPeers != 40 ||
		config.TargetNumberOfActivePeers != 15 ||
		config.TargetNumberOfEstablishedPeers != 40 ||
		config.LastKnownBlockVersionMajor != 3 ||
		config.SnapshotInterval != 4230 ||
		config.LedgerDB.Snapshots.SnapshotInterval != 4230 ||
		config.LedgerDB.Snapshots.SlotOffset != 1000 ||
		config.LedgerDB.Snapshots.RateLimit == nil ||
		*config.LedgerDB.Snapshots.RateLimit != 0 ||
		config.LedgerDB.Snapshots.MinDelay == nil ||
		*config.LedgerDB.Snapshots.MinDelay != 0 ||
		config.LedgerDB.Snapshots.MaxDelay == nil ||
		*config.LedgerDB.Snapshots.MaxDelay != 0 || retention != 2 ||
		config.Protocol != "Cardano" ||
		config.RequiresNetworkMagic != "RequiresNoMagic" ||
		config.ByronGenesisHash != "5f20df933584822601f9e3f8c024eb5eb252fe8cefb24d1317dc3d432e940ebb" ||
		config.ShelleyGenesisHash != referenceChainDBShelleyGenesisHash ||
		config.AlonzoGenesisHash != "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874" {
		return errors.New(
			"reference node configuration differs from the pinned Workbench semantics",
		)
	}
	declared := []struct {
		path string
		file referenceChainDBFile
	}{
		{config.ByronGenesisFile, role.DatabasePlan.Genesis.Byron},
		{config.ShelleyGenesisFile, role.DatabasePlan.Genesis.Shelley},
		{config.AlonzoGenesisFile, role.DatabasePlan.Genesis.Alonzo},
		{config.ConwayGenesisFile, role.DatabasePlan.Genesis.Conway},
		{config.DijkstraGenesisFile, role.DijkstraGenesis},
	}
	for _, input := range declared {
		resolved := input.path
		if !filepath.IsAbs(resolved) {
			resolved = filepath.Join(role.WorkingDirectory, resolved)
		}
		resolved, err = filepath.EvalSymlinks(resolved)
		if err != nil {
			return err
		}
		want, err := filepath.EvalSymlinks(input.file.Path)
		if err != nil || resolved != want {
			return errors.Join(
				errors.New(
					"reference node configuration selects an undeclared genesis file",
				),
				err,
			)
		}
	}
	var topology referenceNodeTopology
	topologyData, err := os.ReadFile(role.Topology.Path)
	if err != nil {
		return err
	}
	decoder = json.NewDecoder(bytes.NewReader(topologyData))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&topology); err != nil {
		return err
	}
	if err = decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("reference node topology has trailing data")
	}
	var topologyFields map[string]json.RawMessage
	if err = json.Unmarshal(topologyData, &topologyFields); err != nil {
		return err
	}
	for _, field := range []string{"localRoots", "publicRoots", "useLedgerAfterSlot"} {
		if value, ok := topologyFields[field]; !ok || bytes.Equal(
			bytes.TrimSpace(value), []byte("null"),
		) {
			return errors.New(
				"reference node topology omits a pinned Workbench field",
			)
		}
	}
	bootstrap, ok := topologyFields["bootstrapPeers"]
	if !ok || !bytes.Equal(bytes.TrimSpace(bootstrap), []byte("null")) ||
		!bytes.Equal(bytes.TrimSpace(topology.BootstrapPeers), []byte("null")) {
		return errors.New(
			"reference node topology requires bootstrapPeers null",
		)
	}
	if len(topology.PublicRoots) != 0 || topology.UseLedgerAfterSlot != -1 {
		return errors.New(
			"reference node topology differs from the pinned Workbench policy",
		)
	}
	if runtime.role == experiment.IOProfileChainSyncRoleChainDBServer {
		if len(topology.LocalRoots) != 0 {
			return errors.New("reference ChainDB server topology is not empty")
		}
		return nil
	}
	if len(topology.LocalRoots) != 1 ||
		len(topology.LocalRoots[0].AccessPoints) != 1 ||
		topology.LocalRoots[0].AccessPoints[0].Address != referenceNodeHost ||
		topology.LocalRoots[0].AccessPoints[0].Port != serverPort ||
		topology.LocalRoots[0].Advertise == nil ||
		*topology.LocalRoots[0].Advertise ||
		!topology.LocalRoots[0].Trustable || topology.LocalRoots[0].Valency != 1 {
		return errors.New(
			"reference explorer topology does not select the exact ChainDB server",
		)
	}
	return nil
}

func validateReferenceNodeTraceOptions(data []byte) error {
	var options map[string]referenceNodeTraceOption
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&options); err != nil {
		return errors.Join(
			errors.New(
				"reference node TraceOptions differ from Workbench",
			),
			err,
		)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("reference node TraceOptions have trailing data")
	}
	if !reflect.DeepEqual(options, referenceNodeCanonicalTraceOptions()) {
		return errors.New("reference node TraceOptions differ from Workbench")
	}
	return nil
}

func runReferenceChainSyncNodes(
	ctx context.Context,
	plan referenceChainSyncNodePlan,
	tracer referenceChainSyncTracerConnection,
	journal *experiment.Journal,
) (artifact referenceNodeLifecycleArtifact, resultErr error) {
	defer func() {
		if plan.Resources == nil {
			return
		}
		cleanupErr := plan.Resources.Close()
		resultErr = errors.Join(resultErr, cleanupErr)
		if cleanupErr != nil {
			artifact.Complete = false
		}
		artifact.Error = referenceTracerErrorText(resultErr)
	}()
	if ctx == nil || journal == nil {
		return artifact, errors.New("incomplete reference node lifecycle")
	}
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return artifact, errors.New(
			"reference node lifecycle requires a declared deadline",
		)
	}
	if plan.StartTargetObserver == nil {
		plan.StartTargetObserver = startReferenceNodeTargetObserver
	}
	server, explorer, err := validateReferenceChainSyncNodePlan(plan, tracer)
	if err != nil {
		return artifact, err
	}
	reference := referenceChainSyncProfile(plan.Profile)
	if reference == nil {
		return artifact, errors.New("reference node profile is unavailable")
	}
	artifact.Profile = plan.Profile
	if err = initializeReferenceNodeArtifact(
		&artifact.ChainDBServer,
		server,
	); err != nil {
		return artifact, err
	}
	if err = initializeReferenceNodeArtifact(
		&artifact.Explorer,
		explorer,
	); err != nil {
		return artifact, err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx), plan.DrainTimeout,
		)
		defer cancel()
		for _, entry := range []struct {
			runtime  *referenceNodeRuntime
			artifact *referenceNodeRoleArtifact
		}{
			{&explorer, &artifact.Explorer},
			{&server, &artifact.ChainDBServer},
		} {
			if entry.runtime.process == nil {
				continue
			}
			resultErr = errors.Join(
				resultErr,
				entry.runtime.process.Stop(stopCtx),
			)
			entry.artifact.OwnerTerminated = entry.runtime.process.OwnerStopInitiated()
			resultErr = errors.Join(
				resultErr,
				cleanupReferenceNodeSocket(
					entry.runtime.socket,
					entry.runtime.identity,
				),
			)
			entry.artifact.Stdout, err = entry.runtime.process.FinalizedStreamArtifact(
				"stdout",
			)
			resultErr = errors.Join(resultErr, err)
			entry.artifact.Stderr, err = entry.runtime.process.FinalizedStreamArtifact(
				"stderr",
			)
			resultErr = errors.Join(resultErr, err)
			entry.artifact.GCStats, entry.artifact.RuntimeLedger, err = captureReferenceNodeRuntimeOutputs(
				*entry.runtime,
			)
			resultErr = errors.Join(resultErr, err)
		}
		if artifact.Explorer.NaturalTargetTermination {
			if artifact.Explorer.OwnerTerminated {
				resultErr = errors.Join(resultErr, errors.New(
					"reference explorer target exit was owner-initiated",
				))
			}
		} else if explorer.process != nil {
			resultErr = errors.Join(resultErr, errors.New(
				"reference explorer lacks natural target termination",
			))
		}
		if server.process != nil && !artifact.ChainDBServer.OwnerTerminated {
			resultErr = errors.Join(resultErr, errors.New(
				"reference ChainDB server was not terminated by its owner",
			))
		}
		artifact.Complete = resultErr == nil &&
			artifact.ChainDBServer.Ready && artifact.Explorer.Ready &&
			artifact.Explorer.NaturalTargetTermination
		artifact.Error = referenceTracerErrorText(resultErr)
		appendErr := journal.Append(
			"reference-nodes", server.spec.Generation,
			"reference.nodes.final", time.Time{}, artifact,
		)
		if appendErr != nil {
			resultErr = errors.Join(resultErr, appendErr)
			artifact.Complete = false
			artifact.Error = referenceTracerErrorText(resultErr)
		}
	}()
	server.process, err = experiment.StartProcess(
		ctx, server.spec, plan.ArtifactDirectory, journal, nil, nil,
	)
	if err != nil {
		return artifact, err
	}
	if plan.Evidence != nil {
		if err = plan.Evidence.Track(server.process); err != nil {
			return artifact, fmt.Errorf(
				"tracking reference ChainDB server evidence: %w",
				err,
			)
		}
	}
	artifact.ChainDBServer.Process = server.process.Identity
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.process.Wait(context.WithoutCancel(ctx)) }()
	readyCtx, cancelReady := context.WithTimeout(ctx, plan.ReadinessTimeout)
	server.identity, err = awaitReferenceNodeReady(readyCtx, &server, nil)
	cancelReady()
	if err != nil {
		return artifact, fmt.Errorf(
			"waiting for reference ChainDB server readiness: %w",
			err,
		)
	}
	artifact.ChainDBServer.Ready = true
	target := reference.ChainDBServer.CertifiedPrefix.Tip
	targetObserver, err := plan.StartTargetObserver(
		ctx,
		explorer.socket,
		target,
		journal,
	)
	if err != nil {
		return artifact, fmt.Errorf(
			"starting reference explorer target observer: %w",
			err,
		)
	}
	defer targetObserver.Stop()
	explorer.process, err = experiment.StartProcess(
		ctx, explorer.spec, plan.ArtifactDirectory, journal, nil, nil,
	)
	if err != nil {
		return artifact, err
	}
	if plan.Evidence != nil {
		if err = plan.Evidence.Track(explorer.process); err != nil {
			return artifact, fmt.Errorf(
				"tracking reference explorer evidence: %w",
				err,
			)
		}
	}
	artifact.Explorer.Process = explorer.process.Identity
	explorerDone := make(chan error, 1)
	go func() { explorerDone <- explorer.process.Wait(context.WithoutCancel(ctx)) }()
	readyCtx, cancelReady = context.WithTimeout(ctx, plan.ReadinessTimeout)
	explorer.identity, err = awaitReferenceNodeReady(
		readyCtx,
		&explorer,
		server.process,
	)
	cancelReady()
	if err != nil {
		return artifact, fmt.Errorf(
			"waiting for reference explorer readiness: %w",
			err,
		)
	}
	artifact.Explorer.Ready = true
	if err = targetObserver.Bind(explorer.process); err != nil {
		return artifact, fmt.Errorf(
			"binding reference explorer target observer: %w",
			err,
		)
	}
	if err = journal.Append(
		"reference-nodes", server.spec.Generation,
		"reference.nodes.ready", time.Time{},
		map[string]any{
			"chaindb_server": artifact.ChainDBServer,
			"explorer":       artifact.Explorer,
		},
	); err != nil {
		return artifact, err
	}
	if plan.Evidence != nil {
		if err = plan.Evidence.Ready(
			server.plan.DatabasePrefix.Identity(),
			explorer.plan.DatabasePrefix.Identity(),
		); err != nil {
			return artifact, fmt.Errorf(
				"recording reference ChainSync readiness: %w",
				err,
			)
		}
		if err = plan.Evidence.Start(); err != nil {
			return artifact, fmt.Errorf(
				"starting reference ChainSync measurement: %w",
				err,
			)
		}
	}
	if err = targetObserver.Release(
		func(evidence referenceNodeTargetEvidence) error {
			if aliveErr := server.process.Alive(); aliveErr != nil {
				return fmt.Errorf(
					"reference target arrived after the ChainDB server exited: %w",
					aliveErr,
				)
			}
			var endErr error
			if plan.Evidence != nil {
				endErr = plan.Evidence.End(evidence)
			}
			return errors.Join(endErr, explorer.process.ReleaseReap())
		},
	); err != nil {
		return artifact, fmt.Errorf(
			"releasing reference explorer target delivery: %w",
			err,
		)
	}
	targetResult := make(chan referenceNodeTargetResult, 1)
	go func() {
		evidence, observeErr := targetObserver.Wait(ctx)
		targetResult <- referenceNodeTargetResult{Evidence: evidence, Err: observeErr}
	}()
	complete := func(evidence referenceNodeTargetEvidence, exitedAt time.Time) error {
		exitedMonotonicNS, completionErr := validateReferenceNodeTargetCompletion(
			evidence,
			target,
			explorer.socket,
			explorer.process,
			exitedAt,
			deadline,
		)
		if completionErr != nil {
			return completionErr
		}
		if appendErr := journal.Append(
			referenceNodeExplorerName+".selected_chain",
			evidence.Session,
			referenceNodeTargetBoundaryKind,
			exitedAt,
			referenceNodeTargetBoundary{
				Evidence:          evidence,
				ExitedAt:          exitedAt,
				ExitedMonotonicNS: exitedMonotonicNS,
			},
		); appendErr != nil {
			return appendErr
		}
		artifact.Explorer.Target = evidence
		artifact.Explorer.ExitedAt = exitedAt
		artifact.Explorer.ExitedMonotonicNS = exitedMonotonicNS
		artifact.Explorer.NaturalTargetTermination = true
		return nil
	}
	awaitExit := func(evidence referenceNodeTargetEvidence) error {
		select {
		case waitErr := <-explorerDone:
			if waitErr != nil {
				return fmt.Errorf(
					"reference explorer exited unsuccessfully: %w",
					waitErr,
				)
			}
			if aliveErr := server.process.Alive(); aliveErr != nil {
				return fmt.Errorf(
					"reference ChainDB server exited before explorer: %w",
					aliveErr,
				)
			}
			exitedAt, completed := explorer.process.CompletionTime()
			if !completed {
				return errors.New(
					"reference explorer completion time is unavailable",
				)
			}
			return complete(evidence, exitedAt)
		case waitErr := <-serverDone:
			return errors.Join(
				errors.New("reference ChainDB server exited before explorer"),
				waitErr,
			)
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	select {
	case observation := <-targetResult:
		if observation.Err != nil {
			return artifact, fmt.Errorf(
				"observing reference explorer target: %w",
				observation.Err,
			)
		}
		targetObserver.Stop()
		if err = awaitExit(observation.Evidence); err != nil {
			return artifact, err
		}
	case err = <-explorerDone:
		targetObserver.Stop()
		if err != nil {
			return artifact, fmt.Errorf(
				"reference explorer exited unsuccessfully: %w",
				err,
			)
		}
		if err = server.process.Alive(); err != nil {
			return artifact, fmt.Errorf(
				"reference ChainDB server exited before explorer: %w",
				err,
			)
		}
		exitedAt, completed := explorer.process.CompletionTime()
		if !completed {
			return artifact, errors.New(
				"reference explorer completion time is unavailable",
			)
		}
		observation := <-targetResult
		if observation.Err != nil {
			return artifact, fmt.Errorf(
				"observing reference explorer target: %w",
				observation.Err,
			)
		}
		if err = complete(observation.Evidence, exitedAt); err != nil {
			return artifact, err
		}
	case err = <-serverDone:
		return artifact, errors.Join(
			errors.New("reference ChainDB server exited before explorer"), err,
		)
	case <-ctx.Done():
		return artifact, context.Cause(ctx)
	}
	return artifact, nil
}

func validateReferenceNodeTargetCompletion(
	evidence referenceNodeTargetEvidence,
	target mithrilidentity.Point,
	endpoint string,
	process *experiment.Process,
	exitedAt time.Time,
	deadline time.Time,
) (int64, error) {
	if process == nil || evidence.Source != "node-to-client" ||
		evidence.Endpoint != endpoint || evidence.Session == 0 ||
		evidence.Occurrence == 0 || evidence.Point != target ||
		evidence.ObservedAt.IsZero() || evidence.ObservedMonotonicNS < 0 ||
		evidence.ProcessGeneration != process.Spec.Generation ||
		evidence.PeerCredentials.PID != evidence.Process.PID ||
		!reflect.DeepEqual(evidence.Process, process.Identity) ||
		evidence.Controller.Attestation != "running-image" ||
		evidence.Controller.BootID != evidence.Process.BootID ||
		evidence.Controller.TimeNamespace != evidence.Process.TimeNamespace {
		return 0, errors.New(
			"reference explorer lacks independent exact target evidence",
		)
	}
	if _, _, err := evidence.HostClock.OffsetBounds(); err != nil ||
		evidence.Clock.At.IsZero() || evidence.Clock.Error != "" ||
		!evidence.Clock.Synchronized || evidence.Clock.UncertaintyNS < 0 {
		return 0, errors.Join(
			errors.New(
				"reference explorer target evidence lacks clock qualification",
			),
			err,
		)
	}
	exitedMonotonicNS := exitedAt.Sub(evidence.observerStarted).Nanoseconds()
	if evidence.observerStarted.IsZero() || exitedAt.IsZero() ||
		evidence.ObservedMonotonicNS > exitedMonotonicNS {
		return 0, errors.New(
			"reference explorer target evidence follows owned process exit",
		)
	}
	if deadline.IsZero() || exitedAt.After(deadline) {
		return 0, errors.New(
			"reference explorer natural exit is outside the declared deadline",
		)
	}
	return exitedMonotonicNS, nil
}

func initializeReferenceNodeArtifact(
	artifact *referenceNodeRoleArtifact,
	runtime referenceNodeRuntime,
) error {
	digest := sha256.Sum256(runtime.plan.DatabaseResult.SnapshotInfoData)
	prepared, err := captureReferenceNodeLedgerArtifacts(
		runtime,
		runtime.plan.DatabaseResult.SnapshotSHA256,
		"prepared",
	)
	if err != nil {
		return err
	}
	*artifact = referenceNodeRoleArtifact{
		Role: runtime.role, PreparedRole: runtime.plan.DatabasePlan.Role,
		Arguments:     slices.Clone(runtime.spec.Arguments),
		Configuration: runtime.plan.Configuration, Topology: runtime.plan.Topology,
		InputFiles: cloneReferenceNodeInputs(
			runtime.spec.InputFiles,
		),
		Database:                runtime.plan.DatabaseResult.Destination,
		PreparedLedgerSnapshots: prepared,
		SnapshotInfoSHA256:      hex.EncodeToString(digest[:]),
		Socket:                  runtime.socket,
		Address:                 runtime.address,
	}
	return nil
}

func captureReferenceNodeRuntimeOutputs(
	runtime referenceNodeRuntime,
) (referenceTracerFileArtifact, []referenceNodeLedgerArtifact, error) {
	gcstats, err := captureReferenceNodeOutputFile(filepath.Join(
		runtime.plan.WorkingDirectory, "cardano-node.gcstats",
	))
	if err != nil {
		return gcstats, nil, fmt.Errorf(
			"sealing reference node gcstats: %w",
			err,
		)
	}
	ledger := filepath.Join(runtime.plan.DatabaseResult.Destination, "ledger")
	entries, err := os.ReadDir(ledger)
	if err != nil {
		return gcstats, nil, err
	}
	runtimeFiles := make([]referenceNodeLedgerArtifact, 0)
	for _, entry := range entries {
		slot, parseErr := strconv.ParseUint(entry.Name(), 10, 64)
		if parseErr != nil || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return gcstats, nil, errors.New(
				"reference node ledger contains an unexpected runtime output",
			)
		}
		path := filepath.Join(ledger, entry.Name())
		if want, prepared := runtime.plan.DatabaseResult.SnapshotSHA256[slot]; prepared {
			file, captureErr := captureReferenceNodeOutputFile(path)
			if captureErr != nil || file.SHA256 != want {
				return gcstats, nil, errors.Join(
					errors.New(
						"prepared reference ledger snapshot changed at runtime",
					),
					captureErr,
				)
			}
			continue
		}
		file, fileErr := captureReferenceNodeOutputFile(path)
		if fileErr != nil {
			return gcstats, nil, fileErr
		}
		runtimeFiles = append(runtimeFiles, referenceNodeLedgerArtifact{
			Slot: slot, Source: "runtime", referenceTracerFileArtifact: file,
		})
	}
	sort.Slice(runtimeFiles, func(left, right int) bool {
		return runtimeFiles[left].Slot < runtimeFiles[right].Slot
	})
	if runtime.role == experiment.IOProfileChainSyncRoleExplorer &&
		len(runtimeFiles) == 0 {
		return gcstats, nil, errors.New(
			"reference explorer produced no runtime ledger snapshot",
		)
	}
	return gcstats, runtimeFiles, nil
}

func captureReferenceNodeLedgerArtifacts(
	runtime referenceNodeRuntime,
	snapshots map[uint64]string,
	source string,
) ([]referenceNodeLedgerArtifact, error) {
	result := make([]referenceNodeLedgerArtifact, 0, len(snapshots))
	for slot, want := range snapshots {
		file, err := captureReferenceNodeOutputFile(filepath.Join(
			runtime.plan.DatabaseResult.Destination,
			"ledger",
			strconv.FormatUint(slot, 10),
		))
		if err != nil {
			return nil, err
		}
		if file.SHA256 != want {
			return nil, errors.New(
				"prepared reference ledger snapshot changed before launch",
			)
		}
		result = append(result, referenceNodeLedgerArtifact{
			Slot: slot, Source: source, referenceTracerFileArtifact: file,
		})
	}
	sort.Slice(result, func(left, right int) bool {
		return result[left].Slot < result[right].Slot
	})
	return result, nil
}

func captureReferenceNodeOutputFile(
	path string,
) (referenceTracerFileArtifact, error) {
	result := referenceTracerFileArtifact{Path: path}
	var before unix.Stat_t
	if err := unix.Lstat(path, &before); err != nil ||
		before.Mode&unix.S_IFMT != unix.S_IFREG || before.Nlink != 1 {
		return referenceTracerFileArtifact{}, errors.Join(
			errors.New("reference node output is not one regular file"), err,
		)
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return result, err
	}
	file := os.NewFile(uintptr(fd), filepath.Base(path))
	var opened unix.Stat_t
	if err = unix.Fstat(fd, &opened); err != nil ||
		!sameReferenceTracerSnapshot(before, opened) {
		_ = file.Close()
		return result, errors.Join(
			errors.New("reference node output changed before capture"),
			err,
		)
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	var after unix.Stat_t
	statErr := unix.Fstat(fd, &after)
	var current unix.Stat_t
	currentErr := unix.Lstat(path, &current)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err = errors.Join(
		copyErr,
		statErr,
		currentErr,
		syncErr,
		closeErr,
	); err != nil {
		return result, err
	}
	if !sameReferenceTracerSnapshot(opened, after) ||
		!sameReferenceTracerSnapshot(after, current) {
		return result, errors.New(
			"reference node output changed during capture",
		)
	}
	result.Bytes = after.Size
	result.SHA256 = hex.EncodeToString(hash.Sum(nil))
	return result, nil
}

func cloneReferenceNodeInputs(inputs map[string]string) map[string]string {
	result := make(map[string]string, len(inputs))
	for path, digest := range inputs {
		result[path] = digest
	}
	return result
}

func awaitReferenceNodeReady(
	ctx context.Context,
	runtime *referenceNodeRuntime,
	support *experiment.Process,
) (os.FileInfo, error) {
	ticker := time.NewTicker(referenceNodeReadinessInterval)
	defer ticker.Stop()
	for {
		if err := runtime.process.Alive(); err != nil {
			return nil, err
		}
		if support != nil {
			if err := support.Alive(); err != nil {
				return nil, fmt.Errorf("support process exited: %w", err)
			}
		}
		identity, err := os.Lstat(runtime.socket)
		if err == nil && identity.Mode()&os.ModeSocket != 0 {
			if err = runtime.process.VerifyState(); err == nil {
				err = runtime.process.VerifyEndpoint(ctx, runtime.address)
			}
			if err == nil {
				err = runtime.process.VerifyEndpoint(ctx, runtime.socket)
			}
			if err == nil {
				return identity, runtime.process.Alive()
			}
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func cleanupReferenceNodeSocket(path string, identity os.FileInfo) error {
	if identity == nil {
		return nil
	}
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.Mode()&os.ModeSocket == 0 || !os.SameFile(current, identity) {
		return errors.New(
			"refusing to remove a substituted reference node socket",
		)
	}
	return os.Remove(path)
}
