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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"golang.org/x/sys/unix"
)

// RecordedResourceSample preserves native sampler semantics and clock quality.
type RecordedResourceSample struct {
	JournalSequence uint64                    `json:"journal_sequence"`
	Sample          experiment.ResourceSample `json:"sample"`
}

// NodeResources keeps node eligibility separate from collector identity.
type NodeResources struct {
	IOSlotCadence               *IOSlotCadenceAnalysis                `json:"io_slot_cadence"`
	IOSlotCadenceUnavailable    string                                `json:"io_slot_cadence_unavailable"`
	IOHighCPUSpans              *IOHighCPUSpanAnalysis                `json:"io_high_cpu_spans"`
	IOHighCPUUnavailable        string                                `json:"io_high_cpu_spans_unavailable"`
	IOTransactionProjection     *IOTransactionProjection              `json:"io_transaction_projection"`
	IOProjectionUnavailable     string                                `json:"io_transaction_projection_unavailable"`
	ResourceDistributions       *ResourceDistributionResult           `json:"resource_distributions"`
	FirstReceptions             []FirstReception                      `json:"first_receptions"`
	FirstReceptionDistributions []FirstReceptionDistribution          `json:"first_reception_distributions"`
	UnavailableSamplerReads     []UnavailableSamplerRead              `json:"unavailable_sampler_reads"`
	DiffusionDistributions      []DiffusionDistribution               `json:"diffusion_distributions"`
	GoRuntimeRestarts           []GoRuntimeRestart                    `json:"go_runtime_restarts"`
	ForgePhaseDistributions     []ForgePhaseDistribution              `json:"forge_phase_distributions"`
	ForgeTardinessDistributions []ForgeTardinessDistribution          `json:"forge_tardiness_distributions"`
	ForgeTardiness              []ForgeTardiness                      `json:"forge_tardiness"`
	ReferenceBlocks             []ReferenceBlockLifecycle             `json:"reference_blocks"`
	ReferencePublications       []ReferencePublication                `json:"reference_publications"`
	ReferenceHeaderDispatches   []ReferenceHeaderDispatch             `json:"reference_header_dispatches"`
	SelectedChain               *SelectedChainRecording               `json:"selected_chain"`
	SelectedChainUnavailable    string                                `json:"selected_chain_unavailable"`
	FinalCounter                *RecordedResourceSample               `json:"final_counter,omitempty"`
	ReferenceFetchTimings       []ReferenceFetchTiming                `json:"reference_fetch_timings"`
	ReferenceHeaderNotices      []ReferenceHeaderNotice               `json:"reference_header_notices"`
	NativeBlocks                *NativeBlockAnalysis                  `json:"native_blocks"`
	NativeDiffusion             *NativeDiffusionAnalysis              `json:"native_diffusion"`
	NativeTransport             *NativeTransportAnalysis              `json:"native_transport"`
	ServedRanges                []experiment.NativeObservation        `json:"native_served_ranges"`
	ReferenceFetchRequests      []ReferenceFetchRequest               `json:"reference_fetch_requests"`
	ReferenceFetchReceipts      []ReferenceFetchReceipt               `json:"reference_fetch_receipts"`
	SlotClocks                  []RecordedSlotClock                   `json:"slot_clocks"`
	SlotClockUnavailable        string                                `json:"slot_clock_unavailable"`
	Role                        string                                `json:"role"`
	NativeForgeHostTimings      []NativeForgeHostTiming               `json:"native_forge_host_timings"`
	ReferenceForgeHostTimings   []ReferenceForgeHostTiming            `json:"reference_forge_host_timings"`
	AdmissionWindow             *AdmissionWindow                      `json:"admission_window"`
	HostClockUnavailable        string                                `json:"host_clock_unavailable"`
	GHCHostTimings              []GHCCollectionHostTiming             `json:"ghc_host_timings"`
	ReferenceHostSnapshots      []ReferenceSnapshotHostTiming         `json:"reference_host_snapshots"`
	GHCHostSnapshotLiveData     []GHCHostSnapshotLiveData             `json:"ghc_host_snapshot_live_data"`
	Name                        string                                `json:"name"`
	Eligible                    bool                                  `json:"eligible"`
	Implementation              string                                `json:"implementation"`
	Identity                    experiment.ProcessIdentity            `json:"identity"`
	Samples                     []RecordedResourceSample              `json:"samples"`
	Intervals                   []ResourceInterval                    `json:"intervals"`
	WholeNodeCPU                *WholeNodeCPUWindow                   `json:"whole_node_cpu"`
	Snapshots                   []NativeSnapshot                      `json:"lifetime_snapshots"`
	Admissions                  *NativeAdmissionAnalysis              `json:"lifetime_admissions"`
	Forge                       *NativeForgeAnalysis                  `json:"lifetime_forge"`
	Reference                   []ReferenceObservation                `json:"reference_observations"`
	MempoolSamples              []MonitoredMempool                    `json:"monitored_mempool"`
	GoRuntime                   []RecordedGoRuntime                   `json:"go_runtime"`
	ReferenceRuntime            []ReferenceRuntimeDiagnostics         `json:"reference_runtime"`
	ReferenceAdmissions         *ReferenceAdmissionAnalysis           `json:"lifetime_reference_admissions"`
	ReferenceForge              *ReferenceForgeAnalysis               `json:"lifetime_reference_forge"`
	ReferenceForgeTimings       []ReferenceForgeTiming                `json:"reference_forge_timings"`
	ReferenceSnapshots          []ReferenceSnapshot                   `json:"reference_snapshots"`
	ReferenceEventLog           *experiment.ReferenceEventLogArtifact `json:"reference_eventlog"`
	GHCCollections              *GHCCollections                       `json:"ghc_collections"`
	GHCClockCoverage            *GHCClockCoverage                     `json:"ghc_clock_coverage"`
	GHCTimings                  []GHCCollectionTiming                 `json:"ghc_timings"`
	GHCSnapshotLiveData         []GHCSnapshotLiveData                 `json:"ghc_snapshot_live_data"`
	LedgerViews                 []NativeLedgerView                    `json:"native_ledger_views"`
}

// ResourceRecording describes resource arithmetic, not full-suite acceptance.
// The complete declared plan and all boundary intervals remain attached.
type ResourceRecording struct {
	ClusterFirstReceptionDistributions []FirstReceptionDistribution     `json:"cluster_first_reception_distributions"`
	ClusterFirstReceptions             []ClusterFirstReception          `json:"cluster_first_receptions"`
	ClusterPublicationDistributions    []ClusterPublicationDistribution `json:"cluster_publication_distributions"`
	ClusterPublications                []ClusterPublicationPropagation  `json:"cluster_publications"`
	IOChainFilters                     *IOChainFilterAnalysis           `json:"io_chain_filters,omitempty"`
	IOSnapshotSchedule                 *IOSnapshotScheduleEvidence      `json:"io_snapshot_schedule,omitempty"`
	Plan                               json.RawMessage                  `json:"plan"`
	Window                             MeasurementWindow                `json:"window"`
	UTCWindow                          UTCWindow                        `json:"utc_window"`
	Nodes                              []NodeResources                  `json:"nodes"`
	Collector                          *NodeResources                   `json:"collector"`
	Tracer                             *NodeResources                   `json:"tracer,omitempty"`
	ReferenceChainSyncTarget           *ReferenceChainSyncTarget        `json:"reference_chainsync_target,omitempty"`
	HostClock                          *HostClockModel                  `json:"host_clock"`
	HostWindow                         *HostWindow                      `json:"host_window"`
	HostClockUnavailable               string                           `json:"host_clock_unavailable"`
}

// ReferenceChainSyncTarget retains the independently observed target and its
// natural-exit boundary after exact process, session and clock validation.
type ReferenceChainSyncTarget struct {
	TargetJournalSequence   uint64                     `json:"target_journal_sequence"`
	BoundaryJournalSequence uint64                     `json:"boundary_journal_sequence"`
	Session                 uint64                     `json:"session"`
	Occurrence              uint64                     `json:"occurrence"`
	Point                   mithrilidentity.Point      `json:"point"`
	ObservedAt              time.Time                  `json:"observed_at"`
	ObservedMonotonicNS     int64                      `json:"observed_monotonic_ns"`
	Process                 experiment.ProcessIdentity `json:"process"`
	ProcessGeneration       uint64                     `json:"process_generation"`
	HostClock               experiment.HostClockPair   `json:"host_clock"`
	Clock                   experiment.ClockQuality    `json:"clock"`
	ExitedAt                time.Time                  `json:"exited_at"`
	ExitedMonotonicNS       int64                      `json:"exited_monotonic_ns"`
}

// WriteResourceRecording verifies a completed trial before writing its resource,
// source-native and runtime results. It refuses to replace an earlier result.
// This component result does not certify full experiment-catalogue acceptance.
func WriteResourceRecording(directory string) (resultErr error) {
	result, err := ReadResourceRecording(directory)
	if err != nil {
		return err
	}
	return writeResourceRecording(directory, result)
}

func writeResourceRecording(
	directory string,
	result *ResourceRecording,
) (resultErr error) {
	file, err := os.OpenFile(
		filepath.Join(directory, "resources.json"),
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, file.Sync(), file.Close()) }()
	return json.NewEncoder(file).Encode(result)
}

type resourceNodePlan struct {
	Process                  experiment.ProcessSpec               `json:"process"`
	ProfileName              string                               `json:"profile_name"`
	Mode                     string                               `json:"mode"`
	PID                      int                                  `json:"pid"`
	Eligible                 bool                                 `json:"eligible"`
	RequireNative            bool                                 `json:"require_native"`
	StatePolicy              string                               `json:"state_policy"`
	NtC                      string                               `json:"ntc"`
	RequiredPoint            *json.RawMessage                     `json:"required_point"`
	Outcomes                 *json.RawMessage                     `json:"expected_outcomes"`
	MempoolSampling          *experiment.MempoolSampling          `json:"mempool_sampling,omitempty"`
	GoRuntimeSampling        *experiment.GoRuntimeSampling        `json:"go_runtime_sampling,omitempty"`
	ReferenceTxConfiguration *experiment.ReferenceTxConfiguration `json:"reference_tx_configuration,omitempty"`
	ReferenceEventLog        *experiment.ReferenceEventLog        `json:"reference_eventlog,omitempty"`
	Endpoint                 struct {
		Name        string `json:"Name"`
		Address     string `json:"Address"`
		Role        string `json:"Role"`
		IsDingo     bool   `json:"IsDingo"`
		IsReference bool   `json:"IsReference"`
		Container   string `json:"Container"`
	} `json:"endpoint"`
}

type resourceChainSyncPreparedPlan struct {
	ChainDBServer string `json:"chaindb_server"`
	Explorer      string `json:"explorer"`
}

type resourceGeneratorPrelaunchPlan struct {
	SystemStart time.Time `json:"system_start"`
}

type resourceGeneratedGenesisBaselinePlan struct {
	Path        string `json:"path"`
	SHA256      string `json:"sha256"`
	UTxOEntries uint64 `json:"utxo_entries"`
}

type resourcePlan struct {
	Actions                   []runtimeAction                       `json:"actions"`
	ArtifactDirectory         string                                `json:"artifact_directory"`
	Version                   int                                   `json:"version"`
	ID                        string                                `json:"id"`
	NetworkMagic              uint32                                `json:"network_magic"`
	MeasurementNS             int64                                 `json:"measurement_ns"`
	ReadinessNS               int64                                 `json:"readiness_ns"`
	DrainNS                   int64                                 `json:"drain_ns"`
	HostCachePolicy           string                                `json:"host_cache_policy"`
	RequireUTC                bool                                  `json:"require_utc"`
	ClockUncertaintyNS        int64                                 `json:"clock_uncertainty_ns"`
	StabilityBlocks           uint64                                `json:"stability_blocks"`
	BodyQueueCapacity         int                                   `json:"body_queue_capacity"`
	Nodes                     []resourceNodePlan                    `json:"nodes"`
	Peer                      *experiment.PeerPlan                  `json:"peer"`
	Workload                  string                                `json:"workload"`
	Generator                 *experiment.GeneratorPlan             `json:"generator"`
	GeneratorPrelaunch        *resourceGeneratorPrelaunchPlan       `json:"generator_prelaunch"`
	GeneratedGenesisBaseline  *resourceGeneratedGenesisBaselinePlan `json:"generated_genesis_baseline"`
	MinimumInitialUTxOEntries uint64                                `json:"minimum_initial_utxo_entries"`
	GeneratedStakeDelegators  uint64                                `json:"generated_stake_delegators"`
	MinimumNewBlocks          uint64                                `json:"minimum_new_blocks"`
	MinimumEpochTransitions   uint64                                `json:"minimum_epoch_transitions"`
	Termination               *experiment.ChainTermination          `json:"termination"`
	Plutus                    []json.RawMessage                     `json:"plutus"`
	BodyArchive               []experiment.BlockArtifact            `json:"body_archive"`
	IOProfile                 *experiment.IOProfileResolution       `json:"io_profile"`
	IOAnalysis                *experiment.IOAnalysisPlan            `json:"io_analysis"`
	ChainSyncPrepared         *resourceChainSyncPreparedPlan        `json:"chainsync_prepared"`
	ChainSyncReference        *experiment.ChainSyncReferencePlan    `json:"chainsync_reference"`
}

type resourceTermination struct {
	Target    experiment.ChainTermination `json:"target"`
	Snapshots []struct {
		Node      string `json:"node"`
		Connected bool   `json:"connected"`
		Tip       struct {
			Slot  uint64 `json:"slot"`
			Block uint64 `json:"block"`
		} `json:"tip"`
	} `json:"snapshots"`
}

type preparedChainSyncMeasurement struct {
	Target      mithrilidentity.Point `json:"target"`
	NtNObserved mithrilidentity.Point `json:"ntn_observed"`
	NtCObserved mithrilidentity.Point `json:"ntc_observed"`
	DurationNS  int64                 `json:"duration_ns"`
}

type preparedChainSyncRoles struct {
	ChainDBServer mithrilidentity.Prefix `json:"chaindb_server"`
	Explorer      mithrilidentity.Prefix `json:"explorer"`
}

func preparedResourcePathContains(root, path string, allowEqual bool) bool {
	relative, err := filepath.Rel(root, path)
	if err != nil || filepath.IsAbs(relative) {
		return false
	}
	if relative == "." {
		return allowEqual
	}
	return relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(os.PathSeparator))
}

func validatePreparedChainSyncPlan(plan resourcePlan) error {
	if plan.ChainSyncPrepared == nil {
		return nil
	}
	if plan.Version != 1 || plan.ID == "" ||
		!filepath.IsAbs(plan.ArtifactDirectory) ||
		plan.NetworkMagic != 764824073 || plan.MeasurementNS <= 0 ||
		plan.ReadinessNS <= 0 || plan.DrainNS <= 0 ||
		plan.HostCachePolicy != "uncontrolled" || plan.Workload != "chainsync" {
		return errors.New("incomplete prepared ChainSync trial declaration")
	}
	if plan.Peer != nil || plan.Generator != nil ||
		plan.GeneratorPrelaunch != nil ||
		plan.GeneratedGenesisBaseline != nil || plan.IOAnalysis != nil ||
		len(plan.Actions) != 0 || len(plan.Plutus) != 0 ||
		len(plan.BodyArchive) != 0 || plan.Termination != nil ||
		plan.RequireUTC || plan.ClockUncertaintyNS != 0 ||
		plan.StabilityBlocks != 0 || plan.BodyQueueCapacity != 0 ||
		plan.MinimumInitialUTxOEntries != 0 ||
		plan.GeneratedStakeDelegators != 0 || plan.MinimumNewBlocks != 0 ||
		plan.MinimumEpochTransitions != 0 {
		return errors.New(
			"prepared ChainSync cannot include a generic workload lifecycle",
		)
	}
	if plan.IOProfile == nil || plan.IOProfile.Scenario != "chainsync" ||
		plan.IOProfile.ChainSync == nil ||
		!strings.HasSuffix(plan.IOProfile.Name, "-notracer") {
		return errors.New(
			"prepared ChainSync lacks its no-tracer IO profile declaration",
		)
	}
	roles := map[string]string{
		plan.ChainSyncPrepared.ChainDBServer: experiment.IOProfileChainSyncRoleChainDBServer,
		plan.ChainSyncPrepared.Explorer:      experiment.IOProfileChainSyncRoleExplorer,
	}
	if len(roles) != 2 || len(plan.Nodes) != 2 {
		return errors.New(
			"prepared ChainSync requires two distinct role bindings",
		)
	}
	artifact := filepath.Clean(plan.ArtifactDirectory)
	stateRoots := make([]string, 0, 2)
	addresses := make(map[string]bool, 2)
	sockets := make(map[string]bool, 2)
	seen := make(map[string]bool, 2)
	for _, node := range plan.Nodes {
		role, ok := roles[node.Process.Name]
		state := filepath.Clean(node.Process.StateDirectory)
		if !ok || seen[role] || node.Mode != "managed" || node.PID != 0 ||
			node.StatePolicy != "fresh" ||
			node.Eligible !=
				(role == experiment.IOProfileChainSyncRoleExplorer) ||
			node.RequireNative || node.ProfileName != "" ||
			node.RequiredPoint != nil || node.Outcomes != nil ||
			node.MempoolSampling != nil || node.GoRuntimeSampling != nil ||
			node.ReferenceTxConfiguration != nil ||
			node.ReferenceEventLog != nil || !node.Endpoint.IsDingo ||
			node.Endpoint.IsReference ||
			node.Endpoint.Name != node.Process.Name ||
			node.Endpoint.Address == "" || node.Endpoint.Role != "" ||
			node.Endpoint.Container != "" || node.NtC == "" ||
			!preparedResourcePathContains(artifact, state, false) ||
			node.Process.StartGate !=
				(role == experiment.IOProfileChainSyncRoleExplorer) ||
			addresses[node.Endpoint.Address] || sockets[node.NtC] {
			return errors.New(
				"prepared ChainSync node differs from its exact Dingo role",
			)
		}
		for _, other := range stateRoots {
			if preparedResourcePathContains(other, state, true) ||
				preparedResourcePathContains(state, other, true) {
				return errors.New("prepared ChainSync state roots overlap")
			}
		}
		stateRoots = append(stateRoots, state)
		addresses[node.Endpoint.Address] = true
		sockets[node.NtC] = true
		seen[role] = true
	}
	if len(seen) != 2 {
		return errors.New("prepared ChainSync role binding is incomplete")
	}
	return nil
}

func validateReferenceChainSyncPlan(plan resourcePlan) error {
	if plan.ChainSyncReference == nil {
		return nil
	}
	if plan.ChainSyncPrepared != nil || plan.Version != 1 || plan.ID == "" ||
		!filepath.IsAbs(plan.ArtifactDirectory) ||
		plan.NetworkMagic != 764824073 || plan.MeasurementNS <= 0 ||
		plan.ReadinessNS <= 0 || plan.DrainNS <= 0 ||
		plan.HostCachePolicy != "uncontrolled" || plan.Workload != "chainsync" {
		return errors.New("incomplete reference ChainSync trial declaration")
	}
	if plan.Peer != nil || plan.Generator != nil ||
		plan.GeneratorPrelaunch != nil ||
		plan.GeneratedGenesisBaseline != nil || plan.IOAnalysis != nil ||
		len(plan.Actions) != 0 || len(plan.Plutus) != 0 ||
		len(plan.BodyArchive) != 0 || plan.Termination != nil ||
		plan.StabilityBlocks != 0 || plan.BodyQueueCapacity != 0 ||
		plan.MinimumInitialUTxOEntries != 0 ||
		plan.GeneratedStakeDelegators != 0 || plan.MinimumNewBlocks != 0 ||
		plan.MinimumEpochTransitions != 0 {
		return errors.New(
			"reference ChainSync cannot include a generic workload lifecycle",
		)
	}
	profile := plan.IOProfile
	if profile == nil || profile.Scenario != "chainsync" ||
		profile.ChainSync == nil ||
		(profile.Name != "chainsync-early-byron" &&
			profile.Name != "chainsync-early-alonzo") ||
		profile.Tracer == nil || profile.Tracer.EKG ||
		profile.Tracer.WithResources || profile.Tracer.Timeseries ||
		!profile.ReferenceNode.TraceForwarding ||
		profile.ReferenceNode.TracingBackend != "trace-dispatcher" {
		return errors.New(
			"reference ChainSync lacks its tracer-backed IO profile declaration",
		)
	}
	declaration := plan.ChainSyncReference
	if declaration.Tracer.Name != "reference-tracer" ||
		declaration.Tracer.StartGate || declaration.Tracer.WaitBeforeReap ||
		!preparedResourcePathContains(
			filepath.Clean(plan.ArtifactDirectory),
			filepath.Clean(declaration.Tracer.StateDirectory),
			false,
		) {
		return errors.New("reference ChainSync tracer declaration is invalid")
	}
	roles := map[string]string{
		declaration.ChainDBServer: experiment.IOProfileChainSyncRoleChainDBServer,
		declaration.Explorer:      experiment.IOProfileChainSyncRoleExplorer,
	}
	if len(roles) != 2 || len(plan.Nodes) != 2 {
		return errors.New("reference ChainSync requires two distinct role bindings")
	}
	artifact := filepath.Clean(plan.ArtifactDirectory)
	states := make([]string, 0, 3)
	states = append(states, filepath.Clean(declaration.Tracer.StateDirectory))
	seen := make(map[string]bool, 2)
	for _, node := range plan.Nodes {
		role, ok := roles[node.Process.Name]
		state := filepath.Clean(node.Process.StateDirectory)
		if !ok || seen[role] || node.Mode != "managed" || node.PID != 0 ||
			node.StatePolicy != "fresh" ||
			node.Eligible != (role == experiment.IOProfileChainSyncRoleExplorer) ||
			node.RequireNative || node.ProfileName != "" ||
			node.RequiredPoint != nil || node.Outcomes != nil ||
			node.MempoolSampling != nil || node.GoRuntimeSampling != nil ||
			node.ReferenceEventLog != nil || !node.Endpoint.IsReference ||
			node.Endpoint.IsDingo || node.Endpoint.Name != node.Process.Name ||
			node.Endpoint.Address == "" || node.Endpoint.Role != "" ||
			node.Endpoint.Container != "" || node.NtC == "" ||
			node.Process.StartGate ||
			node.Process.WaitBeforeReap !=
				(role == experiment.IOProfileChainSyncRoleExplorer) ||
			!preparedResourcePathContains(artifact, state, false) ||
			node.ReferenceTxConfiguration != nil {
			return errors.New(
				"reference ChainSync node differs from its exact reference role",
			)
		}
		for _, other := range states {
			if preparedResourcePathContains(other, state, true) ||
				preparedResourcePathContains(state, other, true) {
				return errors.New("reference ChainSync state roots overlap")
			}
		}
		states = append(states, state)
		seen[role] = true
	}
	if len(seen) != 2 {
		return errors.New("reference ChainSync role binding is incomplete")
	}
	return nil
}

func validatePreparedChainSyncMeasurement(
	plan resourcePlan,
	observed *preparedChainSyncMeasurement,
	windowNS int64,
) error {
	if plan.ChainSyncPrepared == nil {
		if observed != nil {
			return errors.New(
				"prepared ChainSync completion lacks its declared lifecycle",
			)
		}
		return nil
	}
	if plan.Termination != nil || plan.IOProfile == nil ||
		plan.IOProfile.ChainSync == nil || observed == nil ||
		windowNS <= 0 || windowNS > plan.MeasurementNS ||
		observed.DurationNS != windowNS {
		return errors.New(
			"prepared ChainSync completion lacks a positive bounded measurement window",
		)
	}
	bindings := map[string]bool{
		plan.ChainSyncPrepared.ChainDBServer: false,
		plan.ChainSyncPrepared.Explorer:      false,
	}
	if len(bindings) != 2 || len(plan.Nodes) != 2 {
		return errors.New(
			"prepared ChainSync completion lacks two distinct Dingo role bindings",
		)
	}
	for _, node := range plan.Nodes {
		if _, ok := bindings[node.Process.Name]; !ok ||
			bindings[node.Process.Name] || node.Mode != "managed" ||
			node.PID != 0 ||
			node.Eligible !=
				(node.Process.Name == plan.ChainSyncPrepared.Explorer) ||
			node.RequireNative ||
			node.MempoolSampling != nil || node.GoRuntimeSampling != nil ||
			node.ReferenceTxConfiguration != nil ||
			node.ReferenceEventLog != nil || !node.Endpoint.IsDingo ||
			node.Endpoint.IsReference ||
			node.Process.StartGate !=
				(node.Process.Name == plan.ChainSyncPrepared.Explorer) {
			return errors.New(
				"prepared ChainSync completion differs from its Dingo role bindings",
			)
		}
		bindings[node.Process.Name] = true
	}
	expected := plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
	digest, err := hex.DecodeString(expected.Hash)
	if err != nil || len(digest) != 32 ||
		expected.Hash != strings.ToLower(expected.Hash) ||
		expected.Slot == 0 ||
		expected.Slot != plan.IOProfile.ChainSync.ShutdownOnSlotSynced {
		return errors.New(
			"prepared ChainSync profile lacks an exact terminal full point",
		)
	}
	if observed.Target != expected || observed.NtNObserved != expected ||
		observed.NtCObserved != expected {
		return errors.New(
			"prepared ChainSync completion differs from its exact terminal full point",
		)
	}
	return nil
}

func validateReferenceChainSyncMeasurement(
	plan resourcePlan,
	ready *experiment.ChainSyncReferenceReadiness,
	observed *experiment.ChainSyncReferenceMeasurement,
	windowNS int64,
) error {
	if plan.ChainSyncReference == nil {
		if ready != nil || observed != nil {
			return errors.New(
				"reference ChainSync evidence lacks its declared lifecycle",
			)
		}
		return nil
	}
	if plan.IOProfile == nil || plan.IOProfile.ChainSync == nil ||
		ready == nil || observed == nil || windowNS <= 0 ||
		windowNS > plan.MeasurementNS || observed.DurationNS != windowNS ||
		observed.ObservedAt.IsZero() {
		return errors.New(
			"reference ChainSync completion lacks a positive bounded measurement window",
		)
	}
	wantReady := experiment.ChainSyncReferenceReadiness{
		ChainDBServer: plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
		Explorer:      plan.IOProfile.ChainSync.Explorer.CertifiedPrefix,
	}
	wantTarget := wantReady.ChainDBServer.Tip
	if *ready != wantReady || observed.Target != wantTarget ||
		wantTarget.Slot == 0 ||
		wantTarget.Slot != plan.IOProfile.ChainSync.ShutdownOnSlotSynced {
		return errors.New(
			"reference ChainSync completion differs from its exact prefixes or target",
		)
	}
	return nil
}

type referenceTargetEvidence struct {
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
}

type referenceTargetBoundary struct {
	Evidence          referenceTargetEvidence `json:"evidence"`
	ExitedAt          time.Time               `json:"exited_at"`
	ExitedMonotonicNS int64                   `json:"exited_monotonic_ns"`
}

type referenceTargetSelected struct {
	Header    experiment.RecordedBodyHeader `json:"header"`
	Tip       json.RawMessage               `json:"tip"`
	BlockType uint                          `json:"block_type"`
	BlockCBOR []byte                        `json:"block_cbor"`
	Endpoint  string                        `json:"endpoint"`
	Peer      *struct {
		Credentials experiment.UnixPeerCredentials `json:"Credentials"`
		Process     experiment.ProcessIdentity     `json:"Process"`
	} `json:"peer"`
}

type referenceTargetReducer struct {
	active           bool
	connected        bool
	session          uint64
	occurrence       uint64
	targetRow        *experiment.Record
	target           *referenceTargetSelected
	targetOccurrence uint64
	boundaryRow      *experiment.Record
	boundary         *referenceTargetBoundary
}

func (r *referenceTargetReducer) observe(
	row experiment.Record,
	want mithrilidentity.Point,
) error {
	if row.Session == 0 || row.Occurrence.IsZero() {
		return errors.New(
			"reference selected-chain observation lacks its session or callback time",
		)
	}
	switch row.Kind {
	case "chain.connect_attempt":
		if r.active || row.Session != r.session+1 {
			return errors.New(
				"reference selected-chain session overlaps or skips an incarnation",
			)
		}
		r.session = row.Session
		r.active = true
		r.connected = false
	case "chain.connected":
		if !r.active || r.connected || row.Session != r.session {
			return errors.New(
				"reference selected-chain connection is reordered",
			)
		}
		r.connected = true
	case "chain.intersect", "chain.roll_backward":
		if !r.active || row.Session != r.session {
			return errors.New(
				"reference selected-chain point has no active session",
			)
		}
		r.occurrence++
	case "chain.await_reply":
		if !r.active || !r.connected || row.Session != r.session {
			return errors.New(
				"reference selected-chain await has no active session",
			)
		}
	case "chain.roll_forward":
		if !r.active || !r.connected || row.Session != r.session {
			return errors.New(
				"reference selected-chain target has no active session",
			)
		}
		r.occurrence++
		if err := exactResourceFields(
			row.Data,
			"header",
			"tip",
			"block_type",
			"block_cbor",
			"endpoint",
			"peer",
		); err != nil {
			return err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(row.Data, &fields); err != nil {
			return err
		}
		if err := exactResourceFields(
			fields["peer"],
			"Credentials",
			"Process",
		); err != nil {
			return err
		}
		var selected referenceTargetSelected
		if err := json.Unmarshal(row.Data, &selected); err != nil {
			return err
		}
		block, err := decodeSelectedChainBlockEvidence(row.Data)
		if err != nil {
			return err
		}
		selected.Header = block.Header
		selected.BlockType = block.Type
		selected.BlockCBOR = block.CBOR
		if selected.Header.Slot == want.Slot &&
			hex.EncodeToString(selected.Header.Hash) == want.Hash {
			if r.targetRow != nil || selected.Endpoint == "" ||
				len(selected.Tip) == 0 || len(selected.BlockCBOR) == 0 ||
				selected.Peer == nil {
				return errors.New(
					"reference selected-chain target is incomplete or repeated",
				)
			}
			copy := row
			r.targetRow = &copy
			r.target = &selected
			r.targetOccurrence = r.occurrence
		}
	case "chain.disconnect":
		if !r.active || row.Session != r.session {
			return errors.New(
				"reference selected-chain disconnect has no active session",
			)
		}
		r.active = false
		r.connected = false
	case "reference.target.final":
		if r.boundaryRow != nil || r.active || row.Session != r.session {
			return errors.New(
				"reference selected-chain target boundary is repeated or premature",
			)
		}
		if err := exactResourceFields(
			row.Data,
			"evidence",
			"exited_at",
			"exited_monotonic_ns",
		); err != nil {
			return err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(row.Data, &fields); err != nil {
			return err
		}
		if err := exactResourceFields(
			fields["evidence"],
			"source",
			"endpoint",
			"session",
			"occurrence",
			"point",
			"observed_at",
			"observed_monotonic_ns",
			"controller",
			"peer_credentials",
			"process",
			"process_generation",
			"host_clock",
			"clock",
		); err != nil {
			return err
		}
		var boundary referenceTargetBoundary
		if err := json.Unmarshal(row.Data, &boundary); err != nil {
			return err
		}
		copy := row
		r.boundaryRow = &copy
		r.boundary = &boundary
	default:
		return errors.New(
			"unknown reference selected-chain protocol observation",
		)
	}
	return nil
}

func validateReferenceTargetEvidence(
	plan resourcePlan,
	reducer *referenceTargetReducer,
	explorer *resourceNodeCapture,
	collector *resourceNodeCapture,
	measurement *experiment.ChainSyncReferenceMeasurement,
	measurementSequence uint64,
	end *experiment.MeasurementBoundary,
	endSequence uint64,
) error {
	if plan.ChainSyncReference == nil {
		if reducer != nil {
			return errors.New(
				"reference selected-chain evidence lacks its declared lifecycle",
			)
		}
		return nil
	}
	if reducer == nil || reducer.active || reducer.targetRow == nil ||
		reducer.target == nil || reducer.boundaryRow == nil ||
		reducer.boundary == nil || explorer == nil || collector == nil ||
		measurement == nil || end == nil || measurementSequence == 0 ||
		endSequence == 0 {
		return errors.New(
			"reference ChainSync measurement lacks sealed selected-chain evidence",
		)
	}
	want := plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
	evidence := reducer.boundary.Evidence
	selected := reducer.target
	if evidence.Source != "node-to-client" ||
		evidence.Endpoint != explorer.plan.NtC || evidence.Session == 0 ||
		evidence.Session != reducer.targetRow.Session ||
		evidence.Occurrence != reducer.targetOccurrence || evidence.Point != want ||
		!evidence.ObservedAt.Equal(reducer.targetRow.Occurrence) ||
		evidence.ProcessGeneration != explorer.plan.Process.Generation ||
		evidence.PeerCredentials.PID != evidence.Process.PID ||
		!reflect.DeepEqual(evidence.Process, explorer.result.Identity) ||
		!reflect.DeepEqual(selected.Peer.Process, evidence.Process) ||
		selected.Peer.Credentials != evidence.PeerCredentials ||
		selected.Endpoint != evidence.Endpoint ||
		!reflect.DeepEqual(evidence.Controller, collector.result.Identity) {
		return errors.New(
			"reference selected-chain target differs from its exact process generation",
		)
	}
	if evidence.ObservedMonotonicNS < 0 ||
		reducer.boundary.ExitedMonotonicNS < evidence.ObservedMonotonicNS ||
		reducer.boundary.ExitedAt.Before(evidence.ObservedAt) ||
		!reducer.boundaryRow.Occurrence.Equal(reducer.boundary.ExitedAt) ||
		reducer.boundaryRow.Session != evidence.Session ||
		!measurement.ObservedAt.Equal(evidence.ObservedAt) ||
		measurement.Target != evidence.Point ||
		!end.Scheduled.Equal(evidence.ObservedAt) {
		return errors.New(
			"reference selected-chain target has inconsistent measurement or monotonic boundaries",
		)
	}
	if _, _, err := evidence.HostClock.OffsetBounds(); err != nil ||
		evidence.Clock.At.IsZero() || evidence.Clock.Error != "" ||
		!evidence.Clock.Synchronized || evidence.Clock.UncertaintyNS < 0 ||
		evidence.Clock.Status&(unix.STA_UNSYNC|unix.STA_CLOCKERR) != 0 ||
		evidence.HostClock.WallUTC.Before(evidence.ObservedAt) ||
		evidence.Clock.At.Before(evidence.HostClock.WallUTC) {
		return errors.Join(
			errors.New(
				"reference selected-chain target lacks qualified clock evidence",
			),
			err,
		)
	}
	if reducer.targetRow.Sequence >= measurementSequence ||
		measurementSequence >= endSequence ||
		endSequence >= reducer.boundaryRow.Sequence ||
		reducer.targetRow.At.Before(reducer.targetRow.Occurrence) {
		return errors.New(
			"reference selected-chain target and measurement are reordered",
		)
	}
	return nil
}

func validateResourceTermination(
	plan resourcePlan,
	observed *resourceTermination,
	windowNS int64,
) error {
	if plan.Termination == nil {
		if observed != nil || windowNS != plan.MeasurementNS {
			return errors.New(
				"fixed resource trial has an inconsistent measurement window",
			)
		}
		return nil
	}
	if err := plan.Termination.Validate(); err != nil {
		return err
	}
	compatibleActions := true
	for _, action := range plan.Actions {
		compatibleActions = compatibleActions && action.Kind == "snapshot" &&
			action.AtSlot != nil && action.EverySlots > 0
	}
	if plan.IOProfile == nil || !compatibleActions || plan.Peer != nil ||
		observed == nil ||
		windowNS > plan.MeasurementNS {
		return errors.New(
			"selected-chain termination lacks a bounded compatible measurement window",
		)
	}
	if !reflect.DeepEqual(observed.Target, *plan.Termination) {
		return errors.New(
			"observed selected-chain termination differs from its declaration",
		)
	}
	eligible := make(map[string]bool)
	for _, node := range plan.Nodes {
		if node.Eligible {
			eligible[node.Process.Name] = true
		}
	}
	if len(observed.Snapshots) != len(eligible) {
		return errors.New(
			"selected-chain termination omits an eligible node",
		)
	}
	for _, snapshot := range observed.Snapshots {
		if !eligible[snapshot.Node] || !snapshot.Connected {
			return errors.New(
				"selected-chain termination has an invalid node snapshot",
			)
		}
		eligible[snapshot.Node] = false
		if plan.Termination.SlotSynced != nil &&
			snapshot.Tip.Slot < *plan.Termination.SlotSynced ||
			plan.Termination.BlockSynced != nil &&
				snapshot.Tip.Block < *plan.Termination.BlockSynced {
			return errors.New(
				"selected-chain termination target was not reached by every eligible node",
			)
		}
	}
	for _, unseen := range eligible {
		if unseen {
			return errors.New(
				"selected-chain termination omits an eligible node",
			)
		}
	}
	return nil
}

func resourcePlanProcesses(plan *resourcePlan) []*experiment.ProcessSpec {
	processes := make([]*experiment.ProcessSpec, 0, len(plan.Nodes)+3)
	for index := range plan.Nodes {
		processes = append(processes, &plan.Nodes[index].Process)
	}
	if plan.Generator != nil {
		processes = append(processes, &plan.Generator.Process)
	}
	if plan.Peer != nil {
		processes = append(processes, &plan.Peer.Process)
	}
	if plan.ChainSyncReference != nil {
		processes = append(processes, &plan.ChainSyncReference.Tracer)
	}
	return processes
}

func validateResourceProcessDeclarations(plan *resourcePlan) error {
	for _, process := range resourcePlanProcesses(plan) {
		if err := process.ValidateDeclaration(); err != nil {
			return fmt.Errorf("process %q declaration: %w", process.Name, err)
		}
	}
	return nil
}

func validateResourceGeneratorPrelaunchPlan(plan resourcePlan) error {
	if plan.GeneratorPrelaunch == nil && plan.GeneratedGenesisBaseline == nil {
		return nil
	}
	prelaunch := plan.GeneratorPrelaunch
	baseline := plan.GeneratedGenesisBaseline
	if prelaunch == nil || baseline == nil || plan.Generator == nil ||
		prelaunch.SystemStart.IsZero() || !filepath.IsAbs(baseline.Path) ||
		!referenceHash(baseline.SHA256) || baseline.UTxOEntries == 0 ||
		baseline.UTxOEntries != plan.MinimumInitialUTxOEntries {
		return errors.New(
			"resource generator prelaunch lacks its exact generated-genesis baseline",
		)
	}
	for _, node := range plan.Nodes {
		if node.Mode != "managed" ||
			node.Process.InputFiles[baseline.Path] != baseline.SHA256 {
			return errors.New(
				"resource generator prelaunch baseline is not bound to every managed node",
			)
		}
	}
	return nil
}

func verifiedResourceInputs(
	processes []*experiment.ProcessSpec,
	inputRoot string,
) (map[string]string, func(string) (string, error), error) {
	declaredInputs := make(map[string]string)
	inputProcesses := make([]*experiment.ProcessSpec, 0, len(processes))
	for _, process := range processes {
		if len(process.InputFiles) != 0 {
			inputProcesses = append(inputProcesses, process)
		}
		for path, digest := range process.InputFiles {
			if previous := declaredInputs[path]; previous != "" &&
				previous != digest {
				return nil, nil, errors.New(
					"resource plan disagrees on an input digest",
				)
			}
			declaredInputs[path] = digest
		}
	}
	relocate := func(path string) (string, error) { return path, nil }
	if inputRoot != "" {
		var err error
		inputRoot, err = filepath.Abs(inputRoot)
		if err != nil {
			return nil, nil, err
		}
		originalRoot := ""
		for _, process := range inputProcesses {
			if !filepath.IsAbs(process.Directory) {
				return nil, nil, errors.New(
					"process lacks an absolute input directory",
				)
			}
			if originalRoot == "" {
				originalRoot = filepath.Clean(process.Directory)
			} else if originalRoot != filepath.Clean(process.Directory) {
				return nil, nil, errors.New(
					"processes have different input directory roots",
				)
			}
		}
		if originalRoot == "" && len(declaredInputs) != 0 {
			return nil, nil, errors.New(
				"resource plan has no process input root",
			)
		}
		relocate = func(path string) (string, error) {
			relative, err := filepath.Rel(originalRoot, path)
			if err != nil || !filepath.IsAbs(path) || relative == "." ||
				relative == ".." || strings.HasPrefix(
				relative,
				".."+string(os.PathSeparator),
			) {
				return "", errors.New(
					"process input escapes declared directory",
				)
			}
			return filepath.Join(inputRoot, relative), nil
		}
	}
	relocated := make(map[string]string, len(declaredInputs))
	for path, digest := range declaredInputs {
		resolved, err := relocate(path)
		if err != nil {
			return nil, nil, err
		}
		if previous := relocated[resolved]; previous != "" &&
			previous != digest {
			return nil, nil, errors.New(
				"relocated process inputs have conflicting digests",
			)
		}
		relocated[resolved] = digest
	}
	for path, want := range relocated {
		got, err := experiment.FileSHA256(path)
		if err != nil {
			return nil, nil, fmt.Errorf("process input %s: %w", path, err)
		}
		if got != want {
			return nil, nil, fmt.Errorf(
				"process input digest mismatch: %s",
				path,
			)
		}
	}
	return relocated, relocate, nil
}

func relocatedIOProfile(
	profile experiment.IOProfileResolution,
	declaredInputs map[string]string,
	relocate func(string) (string, error),
) (experiment.IOProfileResolution, map[string]string, error) {
	profile.Inputs = maps.Clone(profile.Inputs)
	for name, input := range profile.Inputs {
		if input.Disposition != "artifact" {
			continue
		}
		resolved, err := relocate(input.Path)
		if err != nil {
			return profile, nil, fmt.Errorf(
				"IO profile input %s: %w",
				name,
				err,
			)
		}
		input.Path = resolved
		profile.Inputs[name] = input
	}
	return profile, declaredInputs, nil
}

type resourceNodeCapture struct {
	selected              *selectedChainReducer
	plan                  resourceNodePlan
	result                NodeResources
	anchor                *resourceAnchor
	resourceFinal         bool
	resourceFinalSequence uint64
	native                *experiment.NativeCapture
	finalized             map[string]bool
	admissions            NativeAdmissionReducer
	forge                 NativeForgeReducer
	transport             []experiment.NativeObservation
	diffusion             []experiment.NativeObservation
	mempoolStart          *int64
	mempoolFinal          bool
	mempoolSamples        []experiment.MempoolSample
	goRuntimeStart        *int64
	goRuntimeFinal        bool
	goRuntimeSamples      []experiment.GoRuntimeSample
	runtimeActions        []runtimeAction
	runtimeActionRows     []experiment.Record
	referenceRows         map[uint64]experiment.Record
	snapshotRows          []experiment.Record
	snapshotDeletionRows  []experiment.Record
}

type resourceAnchor struct {
	ControllerNS int64     `json:"controller_elapsed_ns"`
	PeriodNS     int64     `json:"period_ns"`
	ToleranceNS  int64     `json:"tolerance_ns"`
	UTC          time.Time `json:"-"`
}

// ReadResourceRecording independently verifies the journal, raw streams,
// declared daemon identities, native finalizers and resource cadence. It returns
// no result on failure. Missing native window offsets cannot be replaced with
// wall timestamps or collection times.
func ReadResourceRecording(directory string) (*ResourceRecording, error) {
	return readResourceRecording(directory, "")
}

// readResourceRecording resolves declared process inputs through inputRoot when
// a suite is replayed from its relocated, byte-attested input directory.
func readResourceRecording(
	directory string,
	inputRoot string,
) (*ResourceRecording, error) {
	var result ResourceRecording
	var plan resourcePlan
	var start, end *experiment.MeasurementBoundary
	var termination *resourceTermination
	var chainSyncMeasurement *preparedChainSyncMeasurement
	var chainSyncPrepared, chainSyncReady *preparedChainSyncRoles
	var genericReady bool
	var referenceReady *experiment.ChainSyncReferenceReadiness
	var referenceMeasurement *experiment.ChainSyncReferenceMeasurement
	var referenceMeasurementSequence uint64
	var referenceTarget *referenceTargetReducer
	var startSequence uint64
	var endSequence uint64
	var collector *resourceNodeCapture
	var tracer *resourceNodeCapture
	var hostStart, hostFinal *experiment.HostClockPair
	nodes := make(map[string]*resourceNodeCapture)
	err := experiment.ReadCompletedStreams(
		directory,
		func(row experiment.Record, frame *experiment.JSONRecord) error {
			if before, ok := strings.CutSuffix(row.Source, ".selected_chain"); ok {
				if plan.ChainSyncReference != nil &&
					before == plan.ChainSyncReference.Explorer {
					if referenceTarget == nil {
						referenceTarget = &referenceTargetReducer{}
					}
					return referenceTarget.observe(
						row,
						plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip,
					)
				}
				node := nodes[before]
				if node == nil || node.selected == nil ||
					node.result.Identity.PID == 0 {
					return errors.New(
						"selected-chain evidence lacks its declared node and collector role",
					)
				}
				return node.selected.observe(row)
			}
			switch row.Kind {
			case "collector.roles":
				if row.Source != "selected-chain-collector" {
					return nil
				}
				if row.Session != 0 {
					return errors.New(
						"selected-chain role has an invalid controller session",
					)
				}
				var role struct {
					Kind      string `json:"kind"`
					Eligible  *bool  `json:"eligible_nodes"`
					Endpoints []struct {
						Name        string `json:"Name"`
						Address     string `json:"Address"`
						IsReference bool   `json:"IsReference"`
					} `json:"endpoints"`
				}
				if err := json.Unmarshal(row.Data, &role); err != nil {
					return err
				}
				if role.Kind != "selected-chain-node-to-client" ||
					role.Eligible == nil ||
					*role.Eligible ||
					len(role.Endpoints) == 0 {
					return errors.New(
						"selected-chain collector role is incomplete or eligible as a measured node",
					)
				}
				expected := 0
				for _, node := range nodes {
					if node.plan.Eligible &&
						(plan.Termination != nil || node.plan.Endpoint.IsReference) {
						expected++
					}
				}
				if len(role.Endpoints) != expected {
					return errors.New(
						"selected-chain role omits declared reference members",
					)
				}
				for _, ep := range role.Endpoints {
					node := nodes[ep.Name]
					if node == nil || node.selected != nil ||
						!node.plan.Eligible ||
						(plan.Termination == nil &&
							!node.plan.Endpoint.IsReference) ||
						ep.IsReference != node.plan.Endpoint.IsReference ||
						ep.Address != node.plan.NtC {
						return errors.New(
							"selected-chain role differs from its declared reference NtC endpoint",
						)
					}
					node.selected = &selectedChainReducer{}
				}
				return nil
			case "trial.measurement.termination":
				if result.Plan == nil || row.Source != "controller" ||
					row.Session != 0 || start == nil || end != nil ||
					termination != nil {
					return errors.New(
						"invalid or reordered selected-chain termination",
					)
				}
				var observed resourceTermination
				if err := json.Unmarshal(row.Data, &observed); err != nil {
					return err
				}
				termination = &observed
				return nil
			case "trial.reference.ready":
				if result.Plan == nil || plan.ChainSyncReference == nil ||
					row.Source != "controller" || row.Session != 0 ||
					start != nil || end != nil || referenceReady != nil ||
					tracer == nil || tracer.anchor == nil ||
					len(tracer.result.Samples) == 0 {
					return errors.New(
						"invalid or reordered reference ChainSync readiness",
					)
				}
				for _, declared := range plan.Nodes {
					node := nodes[declared.Process.Name]
					if node == nil || node.anchor == nil ||
						len(node.result.Samples) == 0 {
						return errors.New(
							"reference ChainSync readiness lacks process baselines",
						)
					}
				}
				if err := exactResourceFields(
					row.Data,
					"chaindb_server",
					"explorer",
				); err != nil {
					return err
				}
				var observed experiment.ChainSyncReferenceReadiness
				if err := json.Unmarshal(row.Data, &observed); err != nil {
					return err
				}
				if err := exactDecodedResourceValue(row.Data, observed); err != nil {
					return err
				}
				referenceReady = &observed
				return nil
			case "trial.measurement.chainsync_reference":
				if result.Plan == nil || plan.ChainSyncReference == nil ||
					row.Source != "controller" || row.Session != 0 ||
					start == nil || end != nil || referenceReady == nil ||
					referenceMeasurement != nil {
					return errors.New(
						"invalid or reordered reference ChainSync completion",
					)
				}
				if err := exactResourceFields(
					row.Data,
					"target",
					"observed_at",
					"duration_ns",
				); err != nil {
					return err
				}
				var observed experiment.ChainSyncReferenceMeasurement
				if err := json.Unmarshal(row.Data, &observed); err != nil {
					return err
				}
				if err := exactDecodedResourceValue(row.Data, observed); err != nil {
					return err
				}
				referenceMeasurement = &observed
				referenceMeasurementSequence = row.Sequence
				return nil
			case "trial.measurement.chainsync_prepared":
				if result.Plan == nil || row.Source != "controller" ||
					row.Session != 0 || start == nil || end != nil ||
					chainSyncMeasurement != nil {
					return errors.New(
						"invalid or reordered prepared ChainSync completion",
					)
				}
				if err := exactResourceFields(
					row.Data,
					"target",
					"ntn_observed",
					"ntc_observed",
					"duration_ns",
				); err != nil {
					return err
				}
				var observed preparedChainSyncMeasurement
				if err := json.Unmarshal(row.Data, &observed); err != nil {
					return err
				}
				if err := exactDecodedResourceValue(
					row.Data,
					observed,
				); err != nil {
					return err
				}
				chainSyncMeasurement = &observed
				return nil
			case "trial.prepared":
				if result.Plan == nil || plan.ChainSyncPrepared == nil ||
					row.Source != "controller" || row.Session != 0 ||
					start != nil || end != nil {
					return errors.New(
						"invalid prepared ChainSync lifecycle declaration",
					)
				}
				if err := exactResourceFields(
					row.Data,
					"chaindb_server",
					"explorer",
				); err != nil {
					return err
				}
				var roles preparedChainSyncRoles
				if err := json.Unmarshal(row.Data, &roles); err != nil {
					return err
				}
				if err := exactDecodedResourceValue(row.Data, roles); err != nil {
					return err
				}
				if chainSyncPrepared != nil || chainSyncReady != nil {
					return errors.New(
						"duplicate or reordered prepared ChainSync declaration",
					)
				}
				for _, declared := range plan.Nodes {
					node := nodes[declared.Process.Name]
					if node == nil || node.result.Identity.PID != 0 ||
						len(node.result.Samples) != 0 {
						return errors.New(
							"prepared ChainSync declaration followed process startup",
						)
					}
				}
				chainSyncPrepared = &roles
				return nil
			case "trial.ready":
				if result.Plan == nil || row.Source != "controller" ||
					row.Session != 0 || start != nil || end != nil {
					return errors.New(
						"invalid or reordered resource trial readiness",
					)
				}
				if plan.ChainSyncReference != nil {
					return errors.New(
						"reference ChainSync readiness used a generic lifecycle declaration",
					)
				}
				if plan.ChainSyncPrepared != nil {
					if chainSyncPrepared == nil || chainSyncReady != nil {
						return errors.New(
							"duplicate or reordered prepared ChainSync readiness",
						)
					}
					if err := exactResourceFields(
						row.Data,
						"chaindb_server",
						"explorer",
					); err != nil {
						return err
					}
					var roles preparedChainSyncRoles
					if err := json.Unmarshal(row.Data, &roles); err != nil {
						return err
					}
					if err := exactDecodedResourceValue(
						row.Data,
						roles,
					); err != nil {
						return err
					}
					for _, declared := range plan.Nodes {
						node := nodes[declared.Process.Name]
						if node == nil || node.result.Identity.PID == 0 ||
							node.anchor == nil || len(node.result.Samples) == 0 {
							return errors.New(
								"prepared ChainSync readiness lacks process baselines",
							)
						}
					}
					chainSyncReady = &roles
					return nil
				}
				if genericReady {
					return errors.New(
						"duplicate generic resource trial readiness",
					)
				}
				genericReady = true
				return nil
			case "trial.preparation":
				if result.Plan != nil || row.Source != "controller" ||
					row.Session != 0 {
					return errors.New(
						"duplicate or invalid resource trial declaration",
					)
				}
				if err := json.Unmarshal(row.Data, &plan); err != nil {
					return err
				}
				if plan.Version != 1 || plan.ID == "" ||
					plan.MeasurementNS <= 0 ||
					len(plan.Nodes) == 0 ||
					plan.RequireUTC && plan.ClockUncertaintyNS <= 0 {
					return errors.New(
						"missing resource trial population, duration or clock bound",
					)
				}
				if err := validateResourceProcessDeclarations(&plan); err != nil {
					return err
				}
				if err := validateResourceGeneratorPrelaunchPlan(plan); err != nil {
					return err
				}
				if err := validatePreparedChainSyncPlan(plan); err != nil {
					return err
				}
				if err := validateReferenceChainSyncPlan(plan); err != nil {
					return err
				}
				result.Plan = bytes.Clone(row.Data)
				for _, n := range plan.Nodes {
					if n.Process.Name == "" ||
						n.Process.Name == "benchmark-collector" ||
						n.Process.Generation == 0 ||
						nodes[n.Process.Name] != nil ||
						n.Endpoint.IsDingo == n.Endpoint.IsReference ||
						(n.Mode != "managed" && n.Mode != "attach") ||
						n.RequireNative && !n.Endpoint.IsDingo {
						return errors.New(
							"invalid or duplicate resource node declaration",
						)
					}
					implementation := "reference"
					if n.Endpoint.IsDingo {
						implementation = "dingo"
					}
					capture := &resourceNodeCapture{
						plan: n,
						result: NodeResources{
							Name:           n.Process.Name,
							Role:           n.Endpoint.Role,
							Eligible:       n.Eligible,
							Implementation: implementation,
						},
						finalized:     make(map[string]bool),
						referenceRows: make(map[uint64]experiment.Record),
					}
					for _, action := range plan.Actions {
						if action.Node == n.Process.Name {
							capture.runtimeActions = append(
								capture.runtimeActions,
								action,
							)
						}
					}
					if n.RequireNative {
						capture.native = &experiment.NativeCapture{}
					}
					nodes[n.Process.Name] = capture
				}
				if plan.ChainSyncReference != nil {
					tracer = &resourceNodeCapture{
						plan: resourceNodePlan{
							Process: plan.ChainSyncReference.Tracer,
							Mode:    "managed",
						},
						result: NodeResources{
							Name:           plan.ChainSyncReference.Tracer.Name,
							Role:           "tracer",
							Implementation: "reference-tracer",
						},
						finalized:     make(map[string]bool),
						referenceRows: make(map[uint64]experiment.Record),
					}
					if nodes[tracer.plan.Process.Name] != nil {
						return errors.New(
							"reference tracer conflicts with the declared node population",
						)
					}
					nodes[tracer.plan.Process.Name] = tracer
				}
			case "trial.measurement.start", "trial.measurement.end":
				if result.Plan == nil || row.Source != "controller" ||
					row.Session != 0 {
					return errors.New(
						"measurement boundary lacks its controller declaration",
					)
				}
				if err := requiredResourceFields(row.Data, "scheduled", "scheduled_elapsed_ns", "occurred_elapsed_ns", "duration_ns", "wake_lateness_ns"); err != nil {
					return err
				}
				var b experiment.MeasurementBoundary
				if err := json.Unmarshal(row.Data, &b); err != nil {
					return err
				}
				if b.Scheduled.IsZero() || b.ScheduledNS < 0 ||
					b.OccurredNS < b.ScheduledNS ||
					b.OccurredNS > row.ElapsedNS ||
					b.WakeLatenessNS != b.OccurredNS-b.ScheduledNS ||
					b.DurationNS != plan.MeasurementNS {
					return errors.New("invalid native measurement boundary")
				}
				if row.Kind == "trial.measurement.start" {
					if start != nil || end != nil {
						return errors.New(
							"duplicate or reordered measurement start",
						)
					}
					if plan.ChainSyncPrepared != nil &&
						(chainSyncPrepared == nil || chainSyncReady == nil) {
						return errors.New(
							"prepared ChainSync measurement precedes readiness",
						)
					}
					if plan.ChainSyncReference != nil && referenceReady == nil {
						return errors.New(
							"reference ChainSync measurement precedes readiness",
						)
					}
					if plan.ChainSyncPrepared == nil &&
						plan.ChainSyncReference == nil && !genericReady {
						return errors.New(
							"generic resource trial measurement precedes readiness",
						)
					}
					start = &b
					startSequence = row.Sequence
				} else {
					if start == nil || end != nil {
						return errors.New("duplicate or reordered measurement end")
					}
					end = &b
					endSequence = row.Sequence
				}
			case "collector.declaration":
				if result.Plan == nil || collector != nil ||
					row.Source != "controller" ||
					row.Session != 0 {
					return errors.New(
						"invalid or repeated collector declaration",
					)
				}
				var declaration struct {
					Process experiment.ProcessSpec `json:"process"`
					PID     int                    `json:"pid"`
				}
				if err := json.Unmarshal(row.Data, &declaration); err != nil {
					return err
				}
				if declaration.Process.Name != "benchmark-collector" ||
					declaration.Process.Generation != 1 ||
					declaration.PID <= 0 ||
					nodes[declaration.Process.Name] != nil {
					return errors.New(
						"collector identity conflicts with the declared node population",
					)
				}
				if err := declaration.Process.ValidateDeclaration(); err != nil {
					return fmt.Errorf("collector process declaration: %w", err)
				}
				collector = &resourceNodeCapture{
					plan: resourceNodePlan{
						Process: declaration.Process,
						Mode:    "attach",
						PID:     declaration.PID,
					},
					result: NodeResources{
						Name:           declaration.Process.Name,
						Role:           "collector",
						Implementation: "collector",
					},
				}
				nodes[declaration.Process.Name] = collector
			case "process.start", "process.attach":
				if node := nodes[row.Source]; node != nil {
					if plan.ChainSyncPrepared != nil && node != collector &&
						(row.Kind != "process.start" ||
							chainSyncPrepared == nil || chainSyncReady != nil ||
							start != nil) {
						return errors.New(
							"prepared ChainSync process startup is reordered",
						)
					}
					if plan.ChainSyncReference != nil && node != collector &&
						(row.Kind != "process.start" || referenceReady != nil ||
							start != nil) {
						return errors.New(
							"reference ChainSync process startup is reordered",
						)
					}
					if err := node.process(row); err != nil {
						return err
					}
				}
			case "host.clock.start", "host.clock.final":
				if collector == nil || collector.result.Identity.PID == 0 ||
					row.Source != "benchmark-collector" ||
					row.Session != collector.plan.Process.Generation {
					return errors.New(
						"host clock lacks its attested collector generation",
					)
				}
				if err := requiredResourceFields(row.Data, "identity", "clock"); err != nil {
					return err
				}
				var data struct {
					Identity experiment.ProcessIdentity `json:"identity"`
					Clock    experiment.HostClockPair   `json:"clock"`
				}
				if err := json.Unmarshal(row.Data, &data); err != nil {
					return err
				}
				if !reflect.DeepEqual(
					data.Identity,
					collector.result.Identity,
				) {
					return errors.New("host clock collector identity changed")
				}
				if _, _, err := data.Clock.OffsetBounds(); err != nil {
					return err
				}
				if row.Kind == "host.clock.start" {
					if hostStart != nil || hostFinal != nil {
						return errors.New(
							"duplicate or reordered initial host clock",
						)
					}
					for _, n := range plan.Nodes {
						if nodes[n.Process.Name].result.Identity.PID != 0 {
							return errors.New(
								"initial host clock followed daemon startup",
							)
						}
					}
					hostStart = &data.Clock
				} else {
					if hostStart == nil || hostFinal != nil || !collector.resourceFinal {
						return errors.New("missing, repeated or premature final host clock")
					}
					hostFinal = &data.Clock
				}
			case "resource.sampler.start",
				"resource.sample",
				"resource.final_counter",
				"resource.sampler.final":
				node := nodes[row.Source]
				if node == nil || row.Session != node.plan.Process.Generation ||
					node.result.Identity.PID == 0 {
					return errors.New(
						"resource sample lacks a declared daemon generation",
					)
				}
				if err := node.observeSample(row, plan.RequireUTC, plan.ClockUncertaintyNS); err != nil {
					return err
				}
			case "mempool.sampler.start",
				"mempool.sample",
				"mempool.sampler.final":
				node := nodes[row.Source]
				if node == nil || row.Session != node.plan.Process.Generation ||
					node.result.Identity.PID == 0 {
					return errors.New(
						"mempool sample lacks a declared daemon generation",
					)
				}
				if err := node.observeMempool(row); err != nil {
					return err
				}
			case "action.start",
				"action.end",
				"restart.accepted",
				"restart.ready",
				"restart.native_lifetimes":
				if node := nodes[row.Source]; node != nil &&
					(node.plan.GoRuntimeSampling != nil || node.plan.MempoolSampling != nil) {
					node.runtimeActionRows = append(node.runtimeActionRows, row)
				}
			case "snapshot.verified":
				node := nodes[row.Source]
				if node == nil || row.Session != 0 ||
					!node.plan.Endpoint.IsDingo ||
					plan.ChainSyncPrepared != nil &&
						(start == nil || end != nil ||
							chainSyncMeasurement != nil) {
					return errors.New(
						"snapshot verification lacks its declared Dingo",
					)
				}
				node.snapshotRows = append(node.snapshotRows, row)
			case "snapshot.retention.deleted":
				node := nodes[row.Source]
				if node == nil || row.Session != 0 ||
					!node.plan.Endpoint.IsDingo ||
					plan.ChainSyncPrepared != nil &&
						(start == nil || end != nil ||
							chainSyncMeasurement != nil) {
					return errors.New(
						"snapshot retention deletion lacks its declared Dingo",
					)
				}
				node.snapshotDeletionRows = append(
					node.snapshotDeletionRows,
					row,
				)
			case "go_runtime.sampler.start",
				"go_runtime.sample",
				"go_runtime.sampler.final":
				node := nodes[row.Source]
				if node == nil || row.Session != node.plan.Process.Generation ||
					node.result.Identity.PID == 0 ||
					!node.plan.Endpoint.IsDingo {
					return errors.New(
						"go runtime sample lacks a declared Dingo generation",
					)
				}
				if err := node.observeGoRuntime(row); err != nil {
					return err
				}
			case "epoch.baseline",
				"epoch.stable_candidate",
				"ledger.snapshot",
				"epoch.clock_horizon":
				node := nodes[row.Source]
				if node == nil ||
					node.plan.Process.Name == "benchmark-collector" {
					return errors.New("ledger clock has no declared node")
				}
				if err := node.observeSlotClock(row); err != nil {
					return err
				}
			case "reference.eventlog.final":
				node := nodes[row.Source]
				if node == nil {
					return errors.New("reference eventlog has no declared node")
				}
				if err := node.observeReferenceEventLog(row, plan.ArtifactDirectory, directory); err != nil {
					return err
				}
			case "stream.final":
				for _, suffix := range []string{".stdout", ".stderr"} {
					if node := nodes[strings.TrimSuffix(row.Source, suffix)]; node != nil &&
						strings.HasSuffix(row.Source, suffix) {
						if row.Session != node.plan.Process.Generation {
							return errors.New(
								"resource stream belongs to a different daemon generation",
							)
						}
						node.finalized[suffix] = true
					}
				}
			}
			if frame != nil && strings.HasSuffix(row.Source, ".stdout") {
				if node := nodes[strings.TrimSuffix(row.Source, ".stdout")]; node != nil &&
					node.plan.Endpoint.IsReference {
					if row.Session != node.plan.Process.Generation {
						return errors.New(
							"reference observation belongs to a different daemon generation",
						)
					}
					observation, err := DecodeReferenceObservation(
						node.result.Name,
						row.Session,
						row.SourceSequence,
						frame.Raw,
					)
					if err != nil {
						return err
					}
					if observation != nil {
						if _, exists := node.referenceRows[observation.Sequence]; exists {
							return errors.New(
								"reference observation has duplicate source sequence",
							)
						}
						node.referenceRows[observation.Sequence] = row
						node.result.Reference = append(
							node.result.Reference,
							*observation,
						)
						if observation.Namespace == "Resources" {
							var previous *ReferenceRuntimeDiagnostics
							if count := len(node.result.ReferenceRuntime); count > 0 {
								previous = &node.result.ReferenceRuntime[count-1]
							}
							runtime, err := ReduceReferenceRuntime(
								*observation,
								previous,
							)
							if err != nil {
								return err
							}
							node.result.ReferenceRuntime = append(
								node.result.ReferenceRuntime,
								runtime,
							)
						}
					}
				}
			}
			if frame != nil && strings.HasSuffix(row.Source, ".stdout") {
				if node := nodes[strings.TrimSuffix(row.Source, ".stdout")]; node != nil &&
					node.native != nil {
					if row.Session != node.plan.Process.Generation {
						return errors.New(
							"native resource source belongs to a different generation",
						)
					}
					if err := node.native.Observe(frame.Raw); err != nil {
						return err
					}
					observations, err := experiment.NativeObservations(
						frame.Raw,
					)
					if err != nil {
						return err
					}
					for _, observation := range observations {
						if observation.Name == "blockfetch.request.transport" ||
							observation.Name == "blockfetch.body.transport" ||
							observation.Name == "blockfetch.frame.transport" {
							node.transport = append(node.transport, observation)
						}

						if observation.Name == "block.header.decode" ||
							observation.Name == "block.body.decode" || nativeBlockStageName(observation.Name) {
							node.diffusion = append(node.diffusion, observation)
						}

						if observation.Name == "blockfetch.range.served" {
							node.result.ServedRanges = append(
								node.result.ServedRanges,
								observation,
							)
						}
						if observation.Name == "ledger.view.published" {
							view, err := ReduceNativeLedgerView(observation)
							if err != nil {
								return err
							}
							node.result.LedgerViews = append(
								node.result.LedgerViews,
								view,
							)
						}
						if err := node.forge.Observe(observation); err != nil {
							return err
						}
						if err := node.admissions.Observe(observation); err != nil {
							return err
						}
						if observation.Name == "snapshot.local" {
							snapshot, err := ReduceNativeSnapshot(observation)
							if err != nil {
								return err
							}
							node.result.Snapshots = append(
								node.result.Snapshots,
								snapshot,
							)
						}
					}
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	// Executable bytes are independently bound by each process identity row.
	// Inputs are portable artifacts, so authenticate them at their replay root.
	declaredProcesses := resourcePlanProcesses(&plan)
	if collector != nil {
		declaredProcesses = append(
			declaredProcesses,
			&collector.plan.Process,
		)
	}
	relocatedInputs, relocateInput, err := verifiedResourceInputs(
		declaredProcesses,
		inputRoot,
	)
	if err != nil {
		return nil, err
	}
	if plan.ChainSyncPrepared != nil {
		expected := preparedChainSyncRoles{
			ChainDBServer: plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
			Explorer:      plan.IOProfile.ChainSync.Explorer.CertifiedPrefix,
		}
		if chainSyncPrepared == nil || chainSyncReady == nil ||
			*chainSyncPrepared != expected || *chainSyncReady != expected {
			return nil, errors.New(
				"prepared ChainSync lifecycle differs from its certified prefixes",
			)
		}
		if collector == nil || hostStart == nil || hostFinal == nil {
			return nil, errors.New(
				"prepared ChainSync lifecycle lacks collector clock coverage",
			)
		}
	}
	if plan.ChainSyncReference != nil &&
		(collector == nil || tracer == nil || hostStart == nil || hostFinal == nil) {
		return nil, errors.New(
			"reference ChainSync lifecycle lacks tracer or collector clock coverage",
		)
	}
	if plan.ChainSyncReference != nil {
		captures := []*resourceNodeCapture{collector, tracer}
		for _, declared := range plan.Nodes {
			captures = append(captures, nodes[declared.Process.Name])
		}
		for _, capture := range captures {
			if capture == nil || capture.result.FinalCounter == nil ||
				!capture.resourceFinal {
				return nil, errors.New(
					"reference ChainSync lifecycle lacks a completed final counter",
				)
			}
		}
	}
	if start == nil || end == nil || end.ScheduledNS <= start.ScheduledNS {
		return nil, errors.New(
			"missing or inconsistent native measurement window",
		)
	}
	windowNS := end.ScheduledNS - start.ScheduledNS
	if err := validatePreparedChainSyncMeasurement(
		plan,
		chainSyncMeasurement,
		windowNS,
	); err != nil {
		return nil, err
	}
	if err := validateReferenceChainSyncMeasurement(
		plan,
		referenceReady,
		referenceMeasurement,
		windowNS,
	); err != nil {
		return nil, err
	}
	if referenceMeasurement != nil &&
		!referenceMeasurement.ObservedAt.Equal(end.Scheduled) {
		return nil, errors.New(
			"reference ChainSync completion differs from its measurement end",
		)
	}
	var referenceExplorer *resourceNodeCapture
	if plan.ChainSyncReference != nil {
		referenceExplorer = nodes[plan.ChainSyncReference.Explorer]
	}
	if err := validateReferenceTargetEvidence(
		plan,
		referenceTarget,
		referenceExplorer,
		collector,
		referenceMeasurement,
		referenceMeasurementSequence,
		end,
		endSequence,
	); err != nil {
		return nil, err
	}
	if plan.ChainSyncReference != nil {
		if referenceTarget == nil || referenceTarget.targetRow == nil ||
			referenceTarget.boundaryRow == nil || referenceTarget.boundary == nil {
			return nil, errors.New(
				"reference ChainSync lifecycle lacks target evidence",
			)
		}
		evidence := referenceTarget.boundary.Evidence
		result.ReferenceChainSyncTarget = &ReferenceChainSyncTarget{
			TargetJournalSequence:   referenceTarget.targetRow.Sequence,
			BoundaryJournalSequence: referenceTarget.boundaryRow.Sequence,
			Session:                 evidence.Session,
			Occurrence:              evidence.Occurrence,
			Point:                   evidence.Point,
			ObservedAt:              evidence.ObservedAt,
			ObservedMonotonicNS:     evidence.ObservedMonotonicNS,
			Process:                 evidence.Process,
			ProcessGeneration:       evidence.ProcessGeneration,
			HostClock:               evidence.HostClock,
			Clock:                   evidence.Clock,
			ExitedAt:                referenceTarget.boundary.ExitedAt,
			ExitedMonotonicNS:       referenceTarget.boundary.ExitedMonotonicNS,
		}
		captures := []*resourceNodeCapture{collector, tracer}
		for _, declared := range plan.Nodes {
			captures = append(captures, nodes[declared.Process.Name])
		}
		for _, capture := range captures {
			final := capture.result.FinalCounter
			if final.JournalSequence <= referenceTarget.targetRow.Sequence ||
				final.JournalSequence >= capture.resourceFinalSequence ||
				capture.resourceFinalSequence >= referenceMeasurementSequence ||
				capture.anchor.ControllerNS+final.Sample.CounterStartNS <
					end.ScheduledNS {
				return nil, errors.New(
					"reference ChainSync final counter does not bracket measurement end",
				)
			}
		}
	}
	if plan.ChainSyncPrepared != nil || plan.ChainSyncReference != nil {
		if termination != nil {
			return nil, errors.New(
				"ChainSync trial includes generic chain termination",
			)
		}
	} else if err := validateResourceTermination(
		plan,
		termination,
		windowNS,
	); err != nil {
		return nil, err
	}
	result.Window = MeasurementWindow{
		StartNS: start.ScheduledNS,
		EndNS:   end.ScheduledNS,
	}
	processes := make(map[string]bool)
	for _, declared := range plan.Nodes {
		node := nodes[declared.Process.Name]
		if node == nil {
			return nil, errors.New("declared node has no resource capture")
		}
		if declared.Endpoint.IsReference {
			forge, err := ReduceReferenceForge(node.result.Reference)
			if err != nil {
				return nil, err
			}
			node.result.ReferenceForge = forge
		}
		if declared.ReferenceTxConfiguration != nil {
			if !declared.Endpoint.IsReference {
				return nil, errors.New(
					"reference admission configuration on a non-reference node",
				)
			}
			if err := declared.ReferenceTxConfiguration.Validate(declared.Process); err != nil {
				return nil, err
			}
			admissions, err := ReduceReferenceAdmissionsV1(
				node.result.Reference,
			)
			if err != nil {
				return nil, err
			}
			node.result.ReferenceAdmissions = admissions
		}
		if node.plan.ReferenceEventLog != nil &&
			node.result.ReferenceEventLog == nil {
			return nil, errors.New("missing sealed reference eventlog")
		}
		if err := node.finishGoRuntime(result.Window); err != nil {
			return nil, fmt.Errorf(
				"go runtime source %s: %w",
				declared.Process.Name,
				err,
			)
		}
		if err := node.finishMempool(result.Window); err != nil {
			return nil, fmt.Errorf(
				"mempool source %s: %w",
				declared.Process.Name,
				err,
			)
		}
		if err := node.finish(result.Window); err != nil {
			return nil, fmt.Errorf(
				"resource source %s: %w",
				declared.Process.Name,
				err,
			)
		}
		if node.selected != nil {
			selected, err := node.selected.finish()
			if err != nil {
				return nil, err
			}
			if selected.FirstAwaitSequence == nil ||
				*selected.FirstAwaitSequence >= startSequence {
				return nil, errors.New(
					"selected-chain initial backlog was not caught up before measurement",
				)
			}
			node.result.SelectedChain = selected
		} else if node.plan.Endpoint.IsReference {
			node.result.SelectedChainUnavailable = "an independent NtC selected-chain follower was not recorded"
		}
		if plan.ChainSyncReference != nil &&
			declared.Process.Name == plan.ChainSyncReference.Explorer {
			node.result.SelectedChainUnavailable = ""
		}
		if node.native != nil {
			transport, err := ReduceNativeTransport(node.transport)
			if err != nil {
				return nil, err
			}
			node.result.NativeTransport = transport
			diffusion, err := ReduceNativeDiffusion(node.diffusion, transport)
			if err != nil {
				return nil, err
			}
			node.result.NativeDiffusion = diffusion
			blocks, err := ReduceNativeBlocks(node.diffusion, diffusion)
			if err != nil {
				return nil, err
			}
			node.result.NativeBlocks = blocks
		}
		id := node.result.Identity
		key := fmt.Sprintf("%s/%d/%d", id.BootID, id.PID, id.StartTicks)
		if processes[key] {
			return nil, errors.New(
				"one resource process appears as multiple declared nodes",
			)
		}
		processes[key] = true
		result.Nodes = append(result.Nodes, node.result)
	}
	if tracer != nil {
		if err := tracer.finish(result.Window); err != nil {
			return nil, fmt.Errorf("reference tracer resources: %w", err)
		}
		id := tracer.result.Identity
		key := fmt.Sprintf("%s/%d/%d", id.BootID, id.PID, id.StartTicks)
		if processes[key] {
			return nil, errors.New(
				"reference tracer process also appears in the node population",
			)
		}
		processes[key] = true
		result.Tracer = &tracer.result
	}
	if collector != nil {
		if err := collector.finish(result.Window); err != nil {
			return nil, fmt.Errorf("collector resources: %w", err)
		}
		id := collector.result.Identity
		if processes[fmt.Sprintf("%s/%d/%d", id.BootID, id.PID, id.StartTicks)] {
			return nil, errors.New(
				"collector process also appears in the node population",
			)
		}
		result.Collector = &collector.result
	}
	if end.Scheduled.Sub(start.Scheduled) != time.Duration(windowNS) {
		return nil, errors.New(
			"UTC window contradicts its monotonic duration declaration",
		)
	}
	result.UTCWindow = UTCWindow{Start: start.Scheduled, End: end.Scheduled}
	controllerBound := UTCBound{Synchronized: plan.RequireUTC}
	clockSamples := make([]*NodeResources, 0, len(result.Nodes)+1)
	for i := range result.Nodes {
		clockSamples = append(clockSamples, &result.Nodes[i])
	}
	if result.Tracer != nil {
		clockSamples = append(clockSamples, result.Tracer)
	}
	if result.Collector != nil {
		clockSamples = append(clockSamples, result.Collector)
	}
	for _, node := range clockSamples {
		for _, sample := range node.Samples {
			q := sample.Sample.Clock
			controllerBound.Synchronized = controllerBound.Synchronized &&
				q.Synchronized &&
				q.Error == "" &&
				q.UncertaintyNS > 0
			controllerBound.UncertaintyNS = max(
				controllerBound.UncertaintyNS,
				q.UncertaintyNS,
			)
		}
		if node.FinalCounter != nil {
			q := node.FinalCounter.Sample.Clock
			controllerBound.Synchronized = controllerBound.Synchronized &&
				q.Synchronized && q.Error == "" && q.UncertaintyNS > 0
			controllerBound.UncertaintyNS = max(
				controllerBound.UncertaintyNS,
				q.UncertaintyNS,
			)
		}
	}
	result.UTCWindow.Clock = controllerBound
	if hostStart == nil && hostFinal == nil {
		result.HostClockUnavailable = "paired host clock coverage was not recorded"
	} else {
		if hostStart == nil || hostFinal == nil || result.Collector == nil {
			return nil, errors.New("incomplete paired host clock capture")
		}
		pairs := []experiment.HostClockPair{*hostStart}
		for _, sample := range result.Collector.Samples {
			if sample.Sample.HostClock == nil {
				return nil, errors.New("paired host clock capture lost a collector observation")
			}
			pairs = append(pairs, *sample.Sample.HostClock)
		}
		if result.Collector.FinalCounter != nil {
			if result.Collector.FinalCounter.Sample.HostClock == nil {
				return nil, errors.New(
					"paired host clock capture lost the collector final counter",
				)
			}
			pairs = append(
				pairs,
				*result.Collector.FinalCounter.Sample.HostClock,
			)
		}
		pairs = append(pairs, *hostFinal)
		identity := result.Collector.Identity
		if identity.TimeNamespace == "" {
			result.HostClockUnavailable = "collector time namespace is not attested"
		} else {
			model, err := ReduceHostClockPairs(identity.BootID, identity.TimeNamespace, pairs)
			if err != nil {
				return nil, err
			}
			window, err := model.Window(result.UTCWindow.Start, result.UTCWindow.End)
			if err != nil {
				return nil, err
			}
			result.HostClock, result.HostWindow = model, &window
		}
	}
	if err := verifyRecordedClockCorrespondence(result.Nodes); err != nil {
		return nil, err
	}
	var fetchGraph FetchBodyGraph
	for _, node := range result.Nodes {
		if node.SelectedChain == nil {
			continue
		}
		for _, event := range node.SelectedChain.Events {
			if event.Header != nil {
				if err := fetchGraph.Add(*event.Header); err != nil {
					return nil, err
				}
			}
		}
	}

	needFetchGraph := false
	for _, node := range result.Nodes {
		for _, o := range node.Reference {
			if o.Namespace == "ChainDB.AddBlockEvent.AddedToCurrentChain" ||
				o.Namespace == "ChainDB.AddBlockEvent.SwitchedToAFork" {
				needFetchGraph = true
			}
		}
		needFetchGraph = needFetchGraph ||
			node.Implementation == "reference" &&
				len(
					node.SlotClocks,
				) > 0 || node.NativeBlocks != nil && len(node.NativeBlocks.Blocks) > 0
	}
	if needFetchGraph {
		if err := experiment.ReadCompletedBodies(directory, func(_ experiment.Record, e experiment.BodyEvidence) error {
			return fetchGraph.Add(e.Body.Header)
		}); err != nil {
			return nil, err
		}
	}
	for i := range result.Nodes {
		node := &result.Nodes[i]
		capture := nodes[node.Name]
		if capture == nil {
			return nil, errors.New("result node has no resource capture")
		}
		tardiness, err := ReduceForgeTardiness(
			*node,
			capture.plan.Process.Generation,
			controllerBound,
			result.UTCWindow,
		)
		if err != nil {
			return nil, err
		}
		node.ForgeTardiness = tardiness
		distributions, err := ReduceForgeTardinessDistributions(tardiness)
		if err != nil {
			return nil, err
		}
		node.ForgeTardinessDistributions = distributions
		if node.NativeBlocks != nil {
			if err := VerifyNativeBlockContext(node.NativeBlocks, fetchGraph, node.LedgerViews); err != nil {
				return nil, err
			}
		}
		if node.Implementation == "reference" {
			snapshots, err := ReduceReferenceSnapshots(
				node.Reference,
				controllerBound,
				result.UTCWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceSnapshots = snapshots
		}
		if node.GHCCollections != nil {
			coverage := GHCClockCoverage{Clock: controllerBound}
			if result.Collector != nil &&
				result.Collector.Identity.BootID == node.Identity.BootID {
				for _, sample := range result.Collector.Samples {
					at := sample.Sample.Clock.At
					if coverage.Start.IsZero() || at.Before(coverage.Start) {
						coverage.Start = at
					}
					if coverage.End.IsZero() || at.After(coverage.End) {
						coverage.End = at
					}
				}
			} else {
				coverage.Clock.Synchronized = false
			}
			timings, err := QualifyGHCCollections(
				node.GHCCollections,
				coverage,
				result.UTCWindow,
			)
			if err != nil {
				return nil, err
			}
			node.GHCClockCoverage, node.GHCTimings = &coverage, timings
			live, err := correlateGHCLiveWithSnapshots(
				node.GHCCollections,
				timings,
				node.ReferenceSnapshots,
			)
			if err != nil {
				return nil, err
			}
			node.GHCSnapshotLiveData = live
		}
		if node.Implementation == "reference" {
			var hostModel *HostClockModel
			var hostWindow *HostWindow
			if result.HostClock != nil &&
				node.Identity.BootID == result.HostClock.BootID &&
				node.Identity.TimeNamespace == result.HostClock.TimeNamespace {
				hostModel, hostWindow = result.HostClock, result.HostWindow
			}
			receipts, err := ReduceReferenceFetchReceipts(
				node.Reference,
				node.SlotClocks,
				fetchGraph,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			requests, err := ReduceReferenceFetchRequests(
				*node,
				result.Nodes,
				fetchGraph,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceFetchRequests = requests
			causal, err := QualifyReferenceFetchCausality(
				receipts,
				requests,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceFetchReceipts = causal
			headerNotices, err := ReduceReferenceHeaderNotices(
				*node,
				result.Nodes,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceHeaderNotices = headerNotices
			fetchTimings, err := ReduceReferenceFetchTimings(
				headerNotices,
				causal,
				requests,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceFetchTimings = fetchTimings
			dispatches, err := ReduceReferenceHeaderDispatches(
				*node,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceHeaderDispatches = dispatches
			publications, err := ReduceReferencePublications(
				*node,
				fetchGraph,
				hostModel,
				hostWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferencePublications = publications
			blocks, err := ReduceReferenceBlocks(*node, hostModel, hostWindow)
			if err != nil {
				return nil, err
			}
			node.ReferenceBlocks = blocks
		}
		if len(node.SlotClocks) == 0 {
			node.SlotClockUnavailable = "queried system-start and era-history replies were not recorded"
		}
		node.HostClockUnavailable = result.HostClockUnavailable
		if result.HostClock != nil && result.HostWindow != nil {
			if node.Identity.BootID != result.HostClock.BootID ||
				node.Identity.TimeNamespace != result.HostClock.TimeNamespace {
				node.HostClockUnavailable = "node and collector do not attest the same boot and time namespace"
			} else {
				if node.NativeDiffusion != nil {
					for j := range node.NativeDiffusion.Fetches {
						fetch := &node.NativeDiffusion.Fetches[j]
						fetch.Timings = QualifyNativeDiffusionHost(fetch.Timings, *result.HostClock, *result.HostWindow)
					}
				}
				if node.NativeBlocks != nil {
					for j := range node.NativeBlocks.Blocks {
						block := &node.NativeBlocks.Blocks[j]
						block.Timings = QualifyNativeDiffusionHost(block.Timings, *result.HostClock, *result.HostWindow)
					}
				}
				if node.NativeTransport != nil {
					timings, err := QualifyNativeTransportHost(node.NativeTransport, *result.HostClock, *result.HostWindow)
					if err != nil {
						return nil, err
					}
					node.NativeTransport.Timings = timings
				}
				if node.Forge != nil {
					timings, err := QualifyNativeHostForge(node.Forge, *result.HostClock, *result.HostWindow)
					if err != nil {
						return nil, err
					}
					node.NativeForgeHostTimings = timings
				}
				if node.ReferenceForge != nil {
					timings, err := QualifyReferenceHostForge(node.ReferenceForge, *result.HostClock, *result.HostWindow)
					if err != nil {
						return nil, err
					}
					node.ReferenceForgeHostTimings = timings
				}
				if node.Admissions != nil || node.ReferenceAdmissions != nil {
					admissions, err := ReduceAdmissionWindow(node.Admissions, node.ReferenceAdmissions, *result.HostClock, *result.HostWindow, node.WholeNodeCPU, result.Window)
					if err != nil {
						return nil, err
					}
					node.AdmissionWindow = admissions
				}
				if node.Implementation == "reference" {
					snapshots, err := QualifyReferenceHostSnapshots(node.ReferenceSnapshots, *result.HostClock, *result.HostWindow)
					if err != nil {
						return nil, err
					}
					node.ReferenceHostSnapshots = snapshots
				}
				if node.GHCCollections != nil {
					timings, err := QualifyGHCHostCollections(node.GHCCollections, *result.HostClock, *result.HostWindow)
					if err != nil {
						return nil, err
					}
					live, err := correlateGHCHostSnapshots(node.GHCCollections, timings, node.ReferenceHostSnapshots)
					if err != nil {
						return nil, err
					}
					node.GHCHostTimings, node.GHCHostSnapshotLiveData = timings, live
				}
			}
		}
		if node.ReferenceForge != nil {
			timings, err := QualifyReferenceForge(
				node.ReferenceForge,
				controllerBound,
				result.UTCWindow,
			)
			if err != nil {
				return nil, err
			}
			node.ReferenceForgeTimings = timings
		}
		phases, err := ReduceForgePhaseDistributions(
			*node,
			capture.plan.Process.Generation,
		)
		if err != nil {
			return nil, err
		}
		node.ForgePhaseDistributions = phases
		diffusion, err := ReduceDiffusionDistributions(
			*node,
			capture.plan.Process.Generation,
		)
		if err != nil {
			return nil, err
		}
		node.DiffusionDistributions = diffusion
		receptions, err := ReduceFirstReceptions(
			*node,
			capture.plan.Process.Generation,
			fetchGraph,
			result.HostClock,
			result.UTCWindow.Clock,
			result.UTCWindow,
		)
		if err != nil {
			return nil, err
		}
		node.FirstReceptions = receptions
		receptionDistributions, err := ReduceFirstReceptionDistributions(
			receptions,
		)
		if err != nil {
			return nil, err
		}
		node.FirstReceptionDistributions = receptionDistributions
		resourceDistributions, err := ReduceResourceDistributions(
			*node,
			capture.plan.Process.Generation,
			result.Window,
			result.HostClock,
			result.HostWindow,
		)
		if err != nil {
			return nil, err
		}
		node.ResourceDistributions = resourceDistributions
	}
	publicationGenerations := map[string]uint64{}
	for _, node := range result.Nodes {
		capture := nodes[node.Name]
		if capture == nil {
			return nil, errors.New("publication node has no resource capture")
		}
		publicationGenerations[node.Name] = capture.plan.Process.Generation
	}
	clusterReceptions, err := ReduceClusterFirstReceptions(
		result.Nodes,
		publicationGenerations,
	)
	if err != nil {
		return nil, err
	}
	result.ClusterFirstReceptions = clusterReceptions
	clusterReceptionDistributions, err := ReduceClusterFirstReceptionDistributions(
		clusterReceptions,
	)
	if err != nil {
		return nil, err
	}
	result.ClusterFirstReceptionDistributions = clusterReceptionDistributions
	cluster, err := ReduceClusterPublications(
		result.Nodes,
		publicationGenerations,
		fetchGraph,
		controllerBound,
		result.UTCWindow,
	)
	if err != nil {
		return nil, err
	}
	result.ClusterPublications = cluster
	clusterDistributions, err := ReduceClusterPublicationDistributions(cluster)
	if err != nil {
		return nil, err
	}
	result.ClusterPublicationDistributions = clusterDistributions
	var resolvedIOProfile *experiment.IOProfileResolution
	if plan.IOProfile != nil {
		eligible := []string{}
		for _, node := range plan.Nodes {
			if node.Eligible {
				eligible = append(eligible, node.Process.Name)
			}
		}
		resolved, profileInputs, err := relocatedIOProfile(
			*plan.IOProfile,
			relocatedInputs,
			relocateInput,
		)
		if err != nil {
			return nil, fmt.Errorf("IO profile declaration: %w", err)
		}
		resolvedIOProfile = &resolved
		if plan.ChainSyncPrepared != nil {
			measuredNode := ""
			if len(eligible) == 1 {
				measuredNode = eligible[0]
			}
			err = resolved.ValidatePreparedChainSync(
				plan.MeasurementNS,
				measuredNode,
				profileInputs,
			)
		} else if plan.ChainSyncReference != nil {
			measuredNode := ""
			if len(eligible) == 1 {
				measuredNode = eligible[0]
			}
			err = resolved.ValidateReferenceChainSyncEvidence(
				plan.MeasurementNS,
				measuredNode,
				profileInputs,
			)
		} else {
			err = resolved.Validate(
				plan.MeasurementNS,
				eligible,
				profileInputs,
			)
		}
		if err != nil {
			return nil, fmt.Errorf("IO profile declaration: %w", err)
		}
		bindings := make(
			[]experiment.IOProfileProcessBinding,
			0,
			len(plan.Nodes),
		)
		for _, node := range plan.Nodes {
			bindings = append(bindings, experiment.IOProfileProcessBinding{
				Process:                  node.Process,
				Eligible:                 node.Eligible,
				IsDingo:                  node.Endpoint.IsDingo,
				IsReference:              node.Endpoint.IsReference,
				ReferenceTxConfiguration: node.ReferenceTxConfiguration,
			})
		}
		if plan.ChainSyncReference == nil {
			if err := resolved.ValidateProcessSettings(bindings); err != nil {
				return nil, fmt.Errorf("IO profile process settings: %w", err)
			}
		}
		if plan.ChainSyncPrepared == nil && plan.ChainSyncReference == nil {
			profileTermination, err := resolved.ChainTermination()
			if err != nil {
				return nil, fmt.Errorf("IO profile declaration: %w", err)
			}
			if (profileTermination == nil) != (plan.Termination == nil) ||
				profileTermination != nil &&
					!profileTermination.Equal(*plan.Termination) {
				return nil, errors.New(
					"resource termination differs from its resolved IO profile",
				)
			}
		}
	}
	if plan.ChainSyncPrepared != nil {
		snapshotSchedule, err := reducePreparedChainSyncSnapshots(
			plan,
			resolvedIOProfile,
			&result,
			nodes,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"prepared ChainSync snapshot schedule: %w",
				err,
			)
		}
		result.IOSnapshotSchedule = snapshotSchedule
		return &result, nil
	}
	if plan.ChainSyncReference != nil {
		return &result, nil
	}
	ioFilters, err := reduceIOChainFilterAnalysis(
		plan.IOProfile,
		resolvedIOProfile,
		&result,
	)
	if err != nil {
		return nil, fmt.Errorf("IO chain-filter analysis: %w", err)
	}
	if err := attachIOChainFilterAnalysis(
		&result,
		ioFilters,
		publicationGenerations,
	); err != nil {
		return nil, fmt.Errorf("IO filtered distributions: %w", err)
	}
	snapshotSchedule, err := reduceIOSnapshotSchedule(
		plan,
		resolvedIOProfile,
		&result,
		nodes,
	)
	if err != nil {
		return nil, fmt.Errorf("IO snapshot schedule: %w", err)
	}
	result.IOSnapshotSchedule = snapshotSchedule
	if err := populateIOTransactionProjections(&result); err != nil {
		return nil, fmt.Errorf("IO transaction projection: %w", err)
	}
	if err := populateIOSlotCadence(&result); err != nil {
		return nil, fmt.Errorf("IO slot cadence: %w", err)
	}
	if err := populateIOHighCPUSpans(&result); err != nil {
		return nil, fmt.Errorf("IO high-CPU spans: %w", err)
	}

	return &result, nil
}

func requiredResourceFields(raw json.RawMessage, keys ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, key := range keys {
		if len(fields[key]) == 0 || bytes.Equal(fields[key], []byte("null")) {
			return fmt.Errorf("resource recording lacks %s", key)
		}
	}
	return nil
}

func exactResourceFields(raw json.RawMessage, keys ...string) error {
	if err := requiredResourceFields(raw, keys...); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if len(fields) != len(keys) {
		return errors.New("resource recording contains unexpected fields")
	}
	return nil
}

func exactDecodedResourceValue(raw json.RawMessage, value any) error {
	canonical, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var observed, expected any
	for _, input := range []struct {
		raw    []byte
		result *any
	}{
		{raw: raw, result: &observed},
		{raw: canonical, result: &expected},
	} {
		decoder := json.NewDecoder(bytes.NewReader(input.raw))
		decoder.UseNumber()
		if err = decoder.Decode(input.result); err != nil {
			return err
		}
	}
	if !reflect.DeepEqual(observed, expected) {
		return errors.New(
			"resource recording contains an incomplete or extended declaration",
		)
	}
	return nil
}

func (n *resourceNodeCapture) process(row experiment.Record) error {
	var data struct {
		Identity experiment.ProcessIdentity `json:"identity"`
		Spec     experiment.ProcessSpec     `json:"spec"`
	}
	if err := json.Unmarshal(row.Data, &data); err != nil {
		return err
	}
	if n.result.Identity.PID != 0 || row.Session != n.plan.Process.Generation ||
		!reflect.DeepEqual(
			data.Spec,
			n.plan.Process,
		) || data.Identity.Attestation != "running-image" ||
		data.Identity.PID <= 0 || data.Identity.BootID == "" || data.Identity.StartTicks == 0 ||
		data.Identity.NetworkNamespace == "" || data.Identity.WorkingDirectory != n.plan.Process.Directory ||
		!reflect.DeepEqual(
			data.Identity.Arguments,
			append(
				[]string{n.plan.Process.Executable},
				n.plan.Process.Arguments...),
		) ||
		data.Identity.SHA256 != n.plan.Process.SHA256 ||
		(n.plan.Mode == "managed") != (row.Kind == "process.start") ||
		n.plan.Mode == "attach" && n.plan.PID != data.Identity.PID {
		return errors.New(
			"resource process differs from its declared ownership or image",
		)
	}
	n.result.Identity = data.Identity
	return nil
}

func (n *resourceNodeCapture) observeSample(
	row experiment.Record,
	requireUTC bool,
	bound int64,
) error {
	if n.resourceFinal {
		return errors.New("resource sample follows sampler finalization")
	}
	if row.Kind == "resource.final_counter" {
		if n.anchor == nil || n.result.FinalCounter != nil ||
			len(n.result.Samples) == 0 {
			return errors.New(
				"resource final counter lacks one sampler lifetime",
			)
		}
		if err := requiredResourceFields(
			row.Data,
			"identity",
			"scheduled",
			"at",
			"elapsed_ns",
			"interval_ns",
			"read_ns",
			"counter_start_ns",
			"counter_end_ns",
			"cpu_seconds",
			"rss_bytes",
			"os_threads",
			"read_bytes",
			"write_bytes",
			"read_chars",
			"write_chars",
			"clock",
		); err != nil {
			return err
		}
		var sample experiment.ResourceSample
		if err := json.Unmarshal(row.Data, &sample); err != nil {
			return err
		}
		last := n.result.Samples[len(n.result.Samples)-1].Sample
		terminal := n.plan.Process.WaitBeforeReap
		if sample.Error != "" ||
			!reflect.DeepEqual(sample.Identity, n.result.Identity) ||
			sample.Terminal != terminal ||
			sample.GaugesCarried != terminal ||
			terminal && (sample.RSSBytes != last.RSSBytes ||
				sample.OSThreads != last.OSThreads) ||
			sample.Scheduled.IsZero() || sample.At.IsZero() ||
			sample.At.Before(sample.Scheduled) ||
			sample.At.Sub(sample.Scheduled) > 100*time.Millisecond ||
			sample.IntervalNS != 0 ||
			sample.CounterStartNS < last.CounterEndNS ||
			sample.CounterEndNS < sample.CounterStartNS ||
			sample.ReadNS < sample.CounterEndNS-sample.CounterStartNS ||
			sample.ReadNS > int64(100*time.Millisecond) ||
			n.anchor.ControllerNS+sample.CounterEndNS > row.ElapsedNS {
			return errors.New(
				"resource final counter has invalid identity, bracket or quality",
			)
		}
		if requireUTC && (!sample.Clock.Synchronized ||
			sample.Clock.Error != "" || sample.Clock.UncertaintyNS <= 0 ||
			sample.Clock.UncertaintyNS > bound || sample.Clock.At.IsZero()) {
			return errors.New(
				"resource final counter has an unqualified required UTC clock",
			)
		}
		final := RecordedResourceSample{
			JournalSequence: row.Sequence,
			Sample:          sample,
		}
		n.result.FinalCounter = &final
		return nil
	}
	if row.Kind == "resource.sampler.final" {
		if err := requiredResourceFields(row.Data, "samples", "controller_elapsed_ns", "complete"); err != nil {
			return err
		}
		var final struct {
			Samples   uint64 `json:"samples"`
			StoppedNS int64  `json:"controller_elapsed_ns"`
			Complete  bool   `json:"complete"`
			Error     string `json:"error"`
		}
		if err := json.Unmarshal(row.Data, &final); err != nil {
			return err
		}
		count := len(n.result.Samples)
		if n.anchor == nil || count == 0 || !final.Complete ||
			final.Error != "" ||
			final.Samples != uint64(count) ||
			final.StoppedNS > row.ElapsedNS ||
			final.StoppedNS < n.anchor.ControllerNS+n.result.Samples[count-1].Sample.CounterEndNS ||
			n.result.FinalCounter != nil &&
				final.StoppedNS < n.anchor.ControllerNS+
					n.result.FinalCounter.Sample.CounterEndNS {
			return errors.New(
				"resource sampler final population or stop boundary is invalid",
			)
		}
		n.resourceFinal = true
		n.resourceFinalSequence = row.Sequence
		return nil
	}
	if row.Kind == "resource.sampler.start" {
		if n.anchor != nil {
			return errors.New("duplicate daemon resource sampler")
		}
		if err := requiredResourceFields(row.Data, "controller_elapsed_ns", "period_ns", "tolerance_ns"); err != nil {
			return err
		}
		var anchor resourceAnchor
		if err := json.Unmarshal(row.Data, &anchor); err != nil {
			return err
		}
		if anchor.ControllerNS < 0 || anchor.ControllerNS > row.ElapsedNS ||
			row.Occurrence.IsZero() ||
			anchor.PeriodNS != int64(time.Second) ||
			anchor.ToleranceNS != int64(100*time.Millisecond) {
			return errors.New(
				"invalid resource sampler monotonic anchor or cadence",
			)
		}
		anchor.UTC = row.Occurrence
		n.anchor = &anchor
		return nil
	}
	if n.anchor == nil {
		return errors.New("resource sample precedes sampler anchor")
	}
	if err := requiredResourceFields(row.Data, "identity", "scheduled", "at", "elapsed_ns", "interval_ns", "read_ns", "counter_start_ns", "counter_end_ns", "cpu_seconds", "rss_bytes", "os_threads", "read_bytes", "write_bytes", "read_chars", "write_chars", "clock"); err != nil {
		return err
	}
	var s experiment.ResourceSample
	if err := json.Unmarshal(row.Data, &s); err != nil {
		return err
	}
	index := int64(len(n.result.Samples))
	if index > (math.MaxInt64-n.anchor.ToleranceNS)/n.anchor.PeriodNS {
		return errors.New("resource sample schedule overflows")
	}
	scheduled := index * n.anchor.PeriodNS
	if s.Error != "" || !reflect.DeepEqual(s.Identity, n.result.Identity) ||
		s.At.IsZero() || !s.Scheduled.Equal(n.anchor.UTC.Add(time.Duration(scheduled))) ||
		s.CounterStartNS < scheduled || s.CounterEndNS < s.CounterStartNS ||
		s.CounterEndNS > scheduled+n.anchor.ToleranceNS || s.ElapsedNS != s.CounterEndNS ||
		s.ReadNS < s.CounterEndNS-s.CounterStartNS || s.ReadNS > n.anchor.ToleranceNS ||
		s.CounterEndNS > math.MaxInt64-n.anchor.ControllerNS || n.anchor.ControllerNS+s.CounterEndNS > row.ElapsedNS {
		return errors.New(
			"resource sample has invalid identity, schedule, read bracket or quality",
		)
	}
	if requireUTC && (!s.Clock.Synchronized || s.Clock.Error != "" ||
		s.Clock.UncertaintyNS <= 0 || s.Clock.UncertaintyNS > bound || s.Clock.At.IsZero()) {
		return errors.New(
			"resource sample has an unqualified required UTC clock",
		)
	}
	if index == 0 {
		if s.IntervalNS != 0 {
			return errors.New("resource baseline has a preceding interval")
		}
	} else if s.IntervalNS != s.CounterEndNS-n.result.Samples[index-1].Sample.CounterEndNS {
		return errors.New("resource interval differs from its native counter times")
	}
	n.result.Samples = append(
		n.result.Samples,
		RecordedResourceSample{JournalSequence: row.Sequence, Sample: s},
	)
	return nil
}

func (n *resourceNodeCapture) finish(window MeasurementWindow) error {
	if len(n.result.Samples) == 0 ||
		len(n.result.Samples) < 2 && n.result.FinalCounter == nil ||
		n.anchor == nil || !n.resourceFinal ||
		n.result.Identity.PID == 0 ||
		n.plan.Mode == "managed" &&
			(!n.finalized[".stdout"] || !n.finalized[".stderr"]) {
		return errors.New("missing daemon samples or completed output streams")
	}
	if n.native != nil {
		if err := n.native.Verify(); err != nil {
			return err
		}
		analysis, err := n.admissions.Finish()
		if err != nil {
			return err
		}
		n.result.Admissions = analysis
		forge, err := n.forge.Finish()
		if err != nil {
			return err
		}
		n.result.Forge = forge
	}
	convert := func(row RecordedResourceSample) ResourceCounters {
		s := row.Sample
		return ResourceCounters{
			Identity: ResourceIdentity{
				Source: n.result.Name, Session: n.plan.Process.Generation,
				BootID: s.Identity.BootID, PID: s.Identity.PID, StartTicks: s.Identity.StartTicks, ImageSHA256: s.Identity.SHA256,
			},
			Sequence: row.JournalSequence, Read: ReadBracket{StartNS: n.anchor.ControllerNS + s.CounterStartNS, EndNS: n.anchor.ControllerNS + s.CounterEndNS},
			CPUSeconds: s.CPUSeconds, ReadBytes: s.ReadBytes, WriteBytes: s.WriteBytes, ReadChars: s.ReadChars, WriteChars: s.WriteChars,
			RSSBytes: s.RSSBytes, OSThreads: s.OSThreads,
		}
	}
	counters := make([]ResourceCounters, 0, len(n.result.Samples)+1)
	for _, sample := range n.result.Samples {
		counters = append(counters, convert(sample))
	}
	if n.result.FinalCounter != nil {
		counters = append(counters, convert(*n.result.FinalCounter))
	}
	first := counters[0]
	last := counters[len(counters)-1]
	if first.Read.EndNS > window.StartNS || last.Read.StartNS < window.EndNS {
		return errors.New(
			"resource samples do not bracket the complete declared measurement window",
		)
	}
	cpu, err := boundWholeNodeCPU(
		counters,
		window,
		n.result.FinalCounter != nil,
	)
	if err != nil {
		return err
	}
	n.result.WholeNodeCPU = cpu
	inside := 0
	for i := 1; i < len(n.result.Samples); i++ {
		interval, err := ReduceResourceInterval(
			counters[i-1],
			counters[i],
			window,
		)
		if err != nil {
			return err
		}
		if interval.Location == "inside" {
			inside++
		}
		n.result.Intervals = append(n.result.Intervals, interval)
	}
	if inside == 0 {
		return errors.New(
			"measurement window contains no complete resource interval",
		)
	}
	return nil
}
