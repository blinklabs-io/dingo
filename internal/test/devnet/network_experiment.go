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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"gopkg.in/yaml.v3"
)

// ExperimentNode declares eligibility independently of the collector clients.
type ExperimentNode struct {
	Process                  experiment.ProcessSpec               `json:"process"`
	ProfileName              string                               `json:"profile_name,omitempty"`
	Mode                     string                               `json:"mode"`
	PID                      int                                  `json:"pid,omitempty"`
	Endpoint                 NodeEndpoint                         `json:"endpoint"`
	NtC                      string                               `json:"ntc"`
	Eligible                 bool                                 `json:"eligible"`
	RequireNative            bool                                 `json:"require_native"`
	StatePolicy              string                               `json:"state_policy"`
	RequiredPoint            *experiment.HeaderFact               `json:"required_point,omitempty"`
	Outcomes                 *OutcomeExpectation                  `json:"expected_outcomes"`
	MempoolSampling          *experiment.MempoolSampling          `json:"mempool_sampling,omitempty"`
	GoRuntimeSampling        *experiment.GoRuntimeSampling        `json:"go_runtime_sampling,omitempty"`
	ReferenceTxConfiguration *experiment.ReferenceTxConfiguration `json:"reference_tx_configuration,omitempty"`
	ReferenceEventLog        *experiment.ReferenceEventLog        `json:"reference_eventlog,omitempty"`
}

// GeneratorPrelaunch binds the one reference-generator process to the pinned
// Workbench lifecycle: local setup begins after socket readiness and must be
// observed complete before system start.
type GeneratorPrelaunch struct {
	SystemStart time.Time `json:"system_start"`
}

// ChainSyncPreparedPlan selects the two managed Dingo processes that consume
// the pinned ChainSync roles. The role coordinates and full points remain in
// IOProfile. This plan only binds those immutable identities to runtime nodes.
type ChainSyncPreparedPlan struct {
	ChainDBServer string `json:"chaindb_server"`
	Explorer      string `json:"explorer"`
}

// NetworkExperiment declares one fixed trial. Independent repetitions use new
// artifact directories and restored state, never Go benchmark calibration.
type NetworkExperiment struct {
	Version                   int                             `json:"version"`
	ID                        string                          `json:"id"`
	ArtifactDirectory         string                          `json:"artifact_directory"`
	NetworkMagic              uint32                          `json:"network_magic"`
	MeasurementNS             int64                           `json:"measurement_ns"`
	ReadinessNS               int64                           `json:"readiness_ns"`
	DrainNS                   int64                           `json:"drain_ns"`
	HostCachePolicy           string                          `json:"host_cache_policy"`
	RequireUTC                bool                            `json:"require_utc"`
	ClockUncertaintyNS        int64                           `json:"clock_uncertainty_ns"`
	StabilityBlocks           uint64                          `json:"stability_blocks"`
	BodyQueueCapacity         int                             `json:"body_queue_capacity"`
	Nodes                     []ExperimentNode                `json:"nodes"`
	Peer                      *experiment.PeerPlan            `json:"peer,omitempty"`
	Workload                  string                          `json:"workload"`
	Generator                 *experiment.GeneratorPlan       `json:"generator,omitempty"`
	GeneratorPrelaunch        *GeneratorPrelaunch             `json:"generator_prelaunch,omitempty"`
	GeneratedGenesisBaseline  *GeneratedGenesisBaseline       `json:"generated_genesis_baseline,omitempty"`
	MinimumInitialUTxOEntries uint64                          `json:"minimum_initial_utxo_entries"`
	GeneratedStakeDelegators  uint64                          `json:"generated_stake_delegators,omitempty"`
	MinimumNewBlocks          uint64                          `json:"minimum_new_blocks"`
	MinimumEpochTransitions   uint64                          `json:"minimum_epoch_transitions,omitempty"`
	Actions                   []NetworkAction                 `json:"actions,omitempty"`
	Termination               *experiment.ChainTermination    `json:"termination,omitempty"`
	Plutus                    []PlutusCheck                   `json:"plutus,omitempty"`
	BodyArchive               []experiment.BlockArtifact      `json:"body_archive,omitempty"`
	IOProfile                 *experiment.IOProfileResolution `json:"io_profile,omitempty"`
	IOAnalysis                *experiment.IOAnalysisPlan      `json:"io_analysis,omitempty"`
	ChainSyncPrepared         *ChainSyncPreparedPlan          `json:"chainsync_prepared,omitempty"`
	ChainSyncReference        *ChainSyncReferencePlan         `json:"chainsync_reference,omitempty"`
	ReferenceTracer           *ManagedReferenceTracerPlan     `json:"reference_tracer,omitempty"`

	referenceTracerPortLease *ManagedReferenceTracerPortLease
}

type generatorRunResult struct {
	completion experiment.GeneratorCompletion
	err        error
}

type selectedTerminationResult struct {
	snapshots  []ChainSnapshot
	observedAt time.Time
	err        error
}

// BindManagedReferenceTracerPortLease retains a prepared tracer reservation
// through execution. RunNetworkExperiment owns and releases a bound lease.
func BindManagedReferenceTracerPortLease(
	p *NetworkExperiment,
	lease *ManagedReferenceTracerPortLease,
) error {
	if p == nil {
		return errors.New(
			"managed reference tracer port lease lacks an experiment",
		)
	}
	if p.ReferenceTracer == nil {
		return errors.New(
			"managed reference tracer port lease lacks a tracer declaration",
		)
	}
	if p.referenceTracerPortLease != nil {
		return errors.New(
			"managed reference tracer port lease is already bound",
		)
	}
	if err := lease.validate(p.ArtifactDirectory, *p.ReferenceTracer); err != nil {
		return err
	}
	p.referenceTracerPortLease = lease
	return nil
}

// LoadNetworkExperiment rejects unknown configuration rather than silently
// omitting a requested workload, reset, collector or correctness check.
func LoadNetworkExperiment(path string) (NetworkExperiment, error) {
	var p NetworkExperiment
	raw, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err = d.Decode(&p); err != nil {
		return p, err
	}
	var extra any
	if err = d.Decode(&extra); !errors.Is(err, io.EOF) {
		return p, errors.New(
			"multiple or malformed trailing experiment definitions",
		)
	}
	return p, p.Validate()
}

// Validate checks the declared population and lifecycle before starting work.
func (p NetworkExperiment) Validate() error {
	if p.Version != 1 || p.ID == "" || !filepath.IsAbs(p.ArtifactDirectory) ||
		p.MeasurementNS < int64(time.Second) ||
		p.ReadinessNS <= 0 ||
		p.DrainNS <= 0 ||
		p.HostCachePolicy == "" ||
		(p.ChainSyncPrepared == nil && p.ChainSyncReference == nil &&
			(p.StabilityBlocks == 0 || p.BodyQueueCapacity <= 0)) {
		return errors.New(
			"incomplete fixed-trial, stability or cache declaration",
		)
	}
	if p.RequireUTC && p.ClockUncertaintyNS <= 0 {
		return errors.New(
			"UTC measurements require a positive clock uncertainty bound",
		)
	}
	if p.HostCachePolicy != "uncontrolled" {
		return errors.New(
			"host cache treatment must be declared uncontrolled; the runner does not evict or certify host page caches",
		)
	}
	if p.ChainSyncReference != nil {
		return validateReferenceChainSyncPlan(p)
	}
	if p.IOProfile != nil && p.IOProfile.Scenario == "chainsync" &&
		p.ChainSyncPrepared == nil {
		blocker := experiment.IOProfileChainSyncExecutionBlocker
		if p.IOProfile.Name != "" &&
			!strings.HasSuffix(p.IOProfile.Name, "-notracer") {
			blocker = experiment.IOProfileChainSyncTracerExecutionBlocker
		}
		return fmt.Errorf(
			"IO ChainSync execution is unavailable: %s",
			blocker,
		)
	}
	if p.ChainSyncPrepared != nil {
		return p.validatePreparedChainSync()
	}
	if err := p.validateManagedReferenceTracer(); err != nil {
		return err
	}
	if p.Termination != nil {
		if err := p.Termination.Validate(); err != nil {
			return err
		}
		for _, action := range p.Actions {
			if action.Kind != "snapshot" || action.EverySlots == 0 {
				return errors.New(
					"selected-chain termination cannot be combined with fixed-offset actions; only chain-slot snapshot schedules are allowed",
				)
			}
		}
		if p.Peer != nil {
			return errors.New(
				"selected-chain termination cannot be combined with an external peer",
			)
		}
		if p.IOProfile == nil {
			return errors.New(
				"selected-chain termination requires a resolved IO profile",
			)
		}
	}
	if err := validateGeneratorPrelaunch(p); err != nil {
		return err
	}
	names := make(map[string]bool)
	addresses := make(map[string]bool)
	eligible := 0
	references := 0
	actualGeneratorOutcomes := 0
	for _, n := range p.Nodes {
		if n.Process.Name == "benchmark-collector" {
			return errors.New(
				"benchmark-collector is reserved for the controller resource sampler",
			)
		}
		if n.ReferenceTxConfiguration != nil {
			if n.Mode != "managed" {
				return errors.New(
					"reference admission requires a sealed managed source",
				)
			}
			if !n.Endpoint.IsReference {
				return errors.New(
					"reference admission configuration requires a reference node",
				)
			}
			if err := n.ReferenceTxConfiguration.Validate(n.Process); err != nil {
				return err
			}
		}
		if n.ReferenceEventLog != nil {
			if !n.Endpoint.IsReference || n.Mode != "managed" {
				return errors.New(
					"reference eventlog requires a managed reference node",
				)
			}
			if err := n.ReferenceEventLog.Validate(n.Process, p.ArtifactDirectory); err != nil {
				return err
			}
		}
		if n.GoRuntimeSampling != nil {
			if !n.Endpoint.IsDingo {
				return errors.New("go runtime sampling requires a Dingo node")
			}
			if err := n.GoRuntimeSampling.Validate(); err != nil {
				return err
			}
		}
		if n.MempoolSampling != nil {
			if err := n.MempoolSampling.Validate(); err != nil {
				return err
			}
		}
		if n.Process.Name == "" || n.Endpoint.Name != n.Process.Name ||
			names[n.Process.Name] ||
			n.Endpoint.Address == "" ||
			addresses[n.Endpoint.Address] ||
			n.Endpoint.Container != "" ||
			n.NtC == "" ||
			n.Endpoint.IsDingo == n.Endpoint.IsReference {
			return errors.New(
				"missing, duplicate or ambiguous daemon/endpoint identity",
			)
		}
		names[n.Process.Name] = true
		addresses[n.Endpoint.Address] = true
		if n.Endpoint.Role != "producer" && n.Endpoint.Role != "relay" {
			return errors.New(
				"observer and fetcher clients cannot be cluster nodes",
			)
		}
		if n.Eligible {
			if n.Outcomes == nil {
				return errors.New(
					"eligible node lacks explicit workload outcome expectations",
				)
			}
			switch n.Outcomes.Population {
			case "":
			case OutcomePopulationActualGeneratorOffers:
				if n.Outcomes.Confirmed != 0 ||
					n.Outcomes.ConfirmedValid != 0 ||
					n.Outcomes.Rejected != 0 ||
					n.Outcomes.Outstanding != 0 ||
					p.Generator == nil || p.Termination == nil ||
					p.Termination.BlockSynced == nil {
					return errors.New(
						"actual generator outcomes require zero static counts and an owned block-target generator",
					)
				}
				actualGeneratorOutcomes++
			default:
				return errors.New("unknown workload outcome population")
			}
			if p.Workload == "corpus" && n.RequiredPoint == nil {
				return errors.New(
					"corpus replay requires an explicit final full point for each eligible node",
				)
			}
			eligible++
		}
		if n.Endpoint.IsReference {
			references++
		}
		switch n.Mode {
		case "managed":
			if n.PID != 0 || n.StatePolicy != "fresh" {
				return errors.New("managed trials require fresh isolated state")
			}
			rel, err := filepath.Rel(
				p.ArtifactDirectory,
				n.Process.StateDirectory,
			)
			if err != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) ||
				strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
				return errors.New(
					"managed state must be isolated inside this trial's artifact directory",
				)
			}
		case "attach":
			if n.PID <= 0 || n.StatePolicy != "retained" {
				return errors.New(
					"attachments require a live PID and retained-state declaration",
				)
			}
		default:
			return errors.New("unknown process ownership mode")
		}
		if n.Outcomes != nil &&
			n.Outcomes.ConfirmedValid > n.Outcomes.Confirmed {
			return errors.New(
				"successful confirmations exceed declared confirmed work",
			)
		}
		if n.RequiredPoint != nil {
			h := n.RequiredPoint
			hash, hashErr := hex.DecodeString(h.Hash)
			parent, parentErr := hex.DecodeString(h.Parent)
			if hashErr != nil || parentErr != nil || len(hash) != 32 ||
				len(parent) != 32 ||
				hex.EncodeToString(hash) != h.Hash ||
				hex.EncodeToString(parent) != h.Parent ||
				h.Hash == h.Parent {
				return errors.New(
					"corpus target requires canonical full header identities",
				)
			}
		}
		if n.RequireNative && (!n.Endpoint.IsDingo || n.Mode == "attach") {
			return errors.New(
				"native completeness requires a managed Dingo source with shutdown finalization",
			)
		}
	}
	if eligible == 0 {
		return errors.New(
			"network measurement requires at least one explicitly eligible node",
		)
	}
	requiresActualGeneratorOutcomes := p.IOProfile != nil &&
		p.Generator != nil && p.Termination != nil &&
		p.Termination.BlockSynced != nil
	if requiresActualGeneratorOutcomes && actualGeneratorOutcomes != eligible {
		return errors.New(
			"block-target IO workload requires actual generator outcomes for every eligible node",
		)
	}
	if requiresActualGeneratorOutcomes && p.GeneratorPrelaunch == nil {
		return errors.New(
			"block-target IO workload requires generator prelaunch",
		)
	}
	switch p.Workload {
	case "idle":
		if p.Peer != nil || p.Generator != nil {
			return errors.New("idle trials cannot hide an active workload")
		}
	case "corpus":
		if p.Peer == nil || p.Generator != nil || p.Peer.Run != p.ID ||
			p.Peer.DurationNS <= 0 ||
			p.Peer.DurationNS > p.MeasurementNS {
			return errors.New(
				"corpus workload must match the trial identity and fixed window",
			)
		}
	case "reference":
		if p.MinimumNewBlocks == 0 {
			return errors.New(
				"live reference workload requires positive declared chain progress",
			)
		}
		if p.Generator == nil || p.Peer != nil || !names[p.Generator.Target] {
			return errors.New(
				"reference workload requires a declared target and generator",
			)
		}
		destinations := p.Generator.Destinations
		if len(destinations) == 0 {
			if p.IOProfile != nil {
				return errors.New(
					"IO reference workload requires explicit generator destinations",
				)
			}
			destinations = []experiment.GeneratorDestination{{
				Target: p.Generator.Target, Endpoint: p.Generator.Endpoint,
			}}
		}
		for _, n := range p.Nodes {
			if n.Process.Name == p.Generator.Target &&
				p.Generator.Endpoint != n.Endpoint.Address {
				return errors.New(
					"generator endpoint differs from its declared node",
				)
			}
		}
		destinationTargets := make(map[string]bool, len(destinations))
		destinationEndpoints := make(map[string]bool, len(destinations))
		primaryDestination := false
		for _, destination := range destinations {
			if destinationTargets[destination.Target] ||
				destinationEndpoints[destination.Endpoint] {
				return errors.New(
					"generator has duplicate or ambiguous destinations",
				)
			}
			destinationTargets[destination.Target] = true
			destinationEndpoints[destination.Endpoint] = true
			if destination.Target == p.Generator.Target &&
				destination.Endpoint == p.Generator.Endpoint {
				primaryDestination = true
			}
			matched := false
			for _, n := range p.Nodes {
				if n.Process.Name == destination.Target &&
					n.Endpoint.Address == destination.Endpoint &&
					n.Eligible &&
					(p.IOProfile == nil || n.Endpoint.Role == "producer" &&
						n.ProfileName == destination.ProfileName) {
					matched = true
					break
				}
			}
			if !matched {
				return errors.New(
					"generator destination is not an exact eligible node",
				)
			}
		}
		if !primaryDestination {
			return errors.New(
				"generator target is not one of its exact destinations",
			)
		}
		if p.IOProfile != nil {
			if uint64(len(destinations)) != p.IOProfile.Topology.Hosts {
				return errors.New(
					"IO generator destinations differ from the profile producer population",
				)
			}
			expectedProfileNames := make([]string, len(destinations))
			for i := range expectedProfileNames {
				expectedProfileNames[i] = fmt.Sprintf("node-%d", i)
			}
			slices.Sort(expectedProfileNames)
			for i, destination := range destinations {
				if destination.ProfileName != expectedProfileNames[i] {
					return errors.New(
						"IO generator destinations differ from pinned Workbench profile order",
					)
				}
			}
			for _, n := range p.Nodes {
				if n.Eligible && n.Endpoint.Role == "producer" &&
					!destinationTargets[n.Process.Name] {
					return errors.New(
						"IO generator destinations do not cover every measured producer",
					)
				}
			}
		}
	default:
		return errors.New(
			"workload must explicitly select idle, corpus or reference",
		)
	}
	if references == 0 {
		return errors.New(
			"network ledger checks require an independent reference daemon",
		)
	}
	if p.IOAnalysis != nil && p.IOProfile == nil {
		return errors.New("IO analysis requires a resolved IO profile")
	}
	if p.Generator != nil && p.Generator.PlutusWorkload != nil &&
		p.IOProfile == nil {
		return errors.New("IO Plutus workload requires a resolved IO profile")
	}
	if p.IOProfile != nil || p.IOAnalysis != nil {
		eligibleNames := make([]string, 0, eligible)
		declaredInputs := map[string]string{}
		addInputs := func(inputs map[string]string) error {
			for path, digest := range inputs {
				if prior := declaredInputs[path]; prior != "" &&
					prior != digest {
					return errors.New(
						"processes disagree on a shared profile input",
					)
				}
				declaredInputs[path] = digest
			}
			return nil
		}
		for _, node := range p.Nodes {
			if node.Eligible {
				eligibleNames = append(eligibleNames, node.Process.Name)
			}
			if err := addInputs(node.Process.InputFiles); err != nil {
				return err
			}
		}
		if p.Generator != nil {
			if err := addInputs(p.Generator.Process.InputFiles); err != nil {
				return err
			}
		}
		if p.Peer != nil {
			if err := addInputs(p.Peer.Process.InputFiles); err != nil {
				return err
			}
		}
		if p.IOProfile != nil {
			if err := p.IOProfile.Validate(
				p.MeasurementNS,
				eligibleNames,
				declaredInputs,
			); err != nil {
				return err
			}
			profileInputs, err := p.IOProfile.DeclaredArtifactDigests()
			if err != nil {
				return err
			}
			for _, node := range p.Nodes {
				if node.Mode != "managed" {
					continue
				}
				if err := requireIOProfileInputSubset(
					"managed node "+node.Process.Name,
					node.Process.InputFiles,
					profileInputs,
				); err != nil {
					return err
				}
			}
			if p.IOProfile.Scenario == "fixed-loaded" {
				if p.Generator == nil {
					return errors.New(
						"fixed-loaded IO profile lacks a generator process",
					)
				}
				if err := requireIOProfileInputSubset(
					"fixed-loaded generator",
					p.Generator.Process.InputFiles,
					profileInputs,
				); err != nil {
					return err
				}
			}
			if p.ReferenceTracer != nil {
				if len(p.ReferenceTracer.ProfileInputs) != len(profileInputs) {
					return errors.New(
						"managed tracer profile inputs differ from the complete IO profile subset",
					)
				}
				if err := requireIOProfileInputSubset(
					"managed tracer profile declaration",
					p.ReferenceTracer.ProfileInputs,
					profileInputs,
				); err != nil {
					return err
				}
				if err := requireIOProfileInputSubset(
					"managed tracer process",
					p.ReferenceTracer.Process.InputFiles,
					profileInputs,
				); err != nil {
					return err
				}
			}
			if err := validateIOProfileProcessSettings(p.IOProfile, p.Nodes); err != nil {
				return err
			}
			profileTermination, err := p.IOProfile.ChainTermination()
			if err != nil {
				return err
			}
			if (profileTermination == nil) != (p.Termination == nil) ||
				profileTermination != nil &&
					!profileTermination.Equal(*p.Termination) {
				return errors.New(
					"selected-chain termination differs from the resolved IO profile",
				)
			}
			if p.Generator != nil && p.Generator.PlutusWorkload != nil {
				if err := validateIOPlutusWorkload(
					*p.IOProfile,
					*p.Generator,
					p.Nodes,
				); err != nil {
					return err
				}
			}
		}
		if p.IOAnalysis != nil {
			if err := p.IOAnalysis.Validate(declaredInputs); err != nil {
				return err
			}
		}
	}
	checks := make(map[string]bool)
	for _, check := range p.Plutus {
		if checks[check.ID] {
			return errors.New("duplicate Plutus check identity")
		}
		checks[check.ID] = true
		if err := check.validate(p.Nodes); err != nil {
			return err
		}
	}
	if p.Peer != nil {
		for _, r := range p.Peer.Roles {
			if !names[r.Target] {
				return errors.New(
					"external peer role targets an undeclared node",
				)
			}
			for _, n := range p.Nodes {
				if r.Target == n.Process.Name && r.Kind != "upstream" &&
					r.Endpoint != n.Endpoint.Address {
					return errors.New(
						"external peer endpoint differs from its declared target",
					)
				}
			}
		}
	}
	return p.validateActions()
}

func requireIOProfileInputSubset(
	owner string,
	inputs map[string]string,
	profileInputs map[string]string,
) error {
	for path, digest := range profileInputs {
		if inputs[path] != digest {
			return fmt.Errorf(
				"%s lacks exact IO profile input %s",
				owner,
				path,
			)
		}
	}
	return nil
}

func (p NetworkExperiment) validateManagedReferenceTracer() error {
	wantsForwarding := p.IOProfile != nil &&
		p.IOProfile.ReferenceNode.TraceForwarding
	if !wantsForwarding {
		if p.ReferenceTracer != nil {
			return errors.New(
				"managed reference tracer requires resolved profile forwarding",
			)
		}
		if p.Generator != nil && (p.Generator.TracerSocket != "" ||
			declaresTracerArgument(p.Generator.Process.Arguments)) {
			return errors.New(
				"generator forwarding requires a managed reference tracer",
			)
		}
		for _, node := range p.Nodes {
			forwardingConfig := node.ReferenceTxConfiguration != nil &&
				node.ReferenceTxConfiguration.TraceForwarding
			forwardingEnvironment := false
			for _, value := range node.Process.Environment {
				if strings.HasPrefix(
					value,
					"TRACE_DISPATCHER_LOGGING_HOSTNAME=",
				) {
					forwardingEnvironment = true
					break
				}
			}
			if forwardingConfig || forwardingEnvironment || declaresArgument(
				node.Process.Arguments,
				"--tracer-socket-path-connect",
			) {
				return errors.New(
					"reference node forwarding requires a managed reference tracer",
				)
			}
		}
		return nil
	}
	if p.ReferenceTracer == nil || p.IOProfile.Tracer == nil {
		return errors.New(
			"resolved profile forwarding requires a managed reference tracer",
		)
	}
	generatorForwarding := false
	switch p.IOProfile.Scenario {
	case "fixed-loaded":
		if p.Workload != "reference" || p.Generator == nil {
			return errors.New(
				"fixed-loaded trace forwarding requires a managed reference workload and generator",
			)
		}
		generatorForwarding = true
	case "idle":
		if p.Workload != "idle" || p.Generator != nil {
			return errors.New(
				"idle trace forwarding requires an idle workload without a generator",
			)
		}
	default:
		return errors.New(
			"managed reference tracer supports only fixed-loaded and idle profiles",
		)
	}
	plan := *p.ReferenceTracer
	if err := plan.validateDeclaration(); err != nil {
		return err
	}
	resolved := *p.IOProfile.Tracer
	if plan.Profile != p.IOProfile.Name ||
		plan.NetworkMagic != uint64(p.NetworkMagic) ||
		plan.Tracer.EKG != resolved.EKG ||
		plan.Tracer.WithResources != resolved.WithResources ||
		plan.Tracer.Timeseries != resolved.Timeseries ||
		plan.Process.Name != "reference-tracer" {
		return errors.New(
			"managed reference tracer differs from the resolved profile",
		)
	}
	socket := filepath.Join(plan.Process.Directory, "tracer.socket")
	wantLogs := make([]string, 0, len(p.Nodes)+1)
	if generatorForwarding {
		wantLogs = append(wantLogs, "TxGenerator")
	}
	for _, node := range p.Nodes {
		if !node.Endpoint.IsReference {
			continue
		}
		wantLogs = append(wantLogs, node.Process.Name)
		if !containsExactArgumentPair(
			node.Process.Arguments,
			"--tracer-socket-path-connect",
			socket,
		) || !containsExactEnvironment(
			node.Process.Environment,
			"TRACE_DISPATCHER_LOGGING_HOSTNAME="+node.Process.Name,
		) || node.ReferenceTxConfiguration == nil ||
			!node.ReferenceTxConfiguration.TraceForwarding {
			return errors.New(
				"reference node forwarding is not bound to the managed tracer",
			)
		}
	}
	if generatorForwarding {
		if !containsExactArgumentPair(
			p.Generator.Process.Arguments,
			"--cardano-tracer",
			socket,
		) || p.Generator.TracerSocket != socket ||
			declaresShortOrEqualTracerArgument(p.Generator.Process.Arguments) {
			return errors.New(
				"reference generator forwarding is not bound to the managed tracer",
			)
		}
	}
	slices.Sort(wantLogs)
	gotLogs := slices.Clone(plan.ExpectedLogDirectories)
	slices.Sort(gotLogs)
	if !slices.Equal(gotLogs, wantLogs) {
		return errors.New(
			"managed reference tracer log owners differ from forwarded processes",
		)
	}
	return nil
}

func declaresTracerArgument(arguments []string) bool {
	for _, argument := range arguments {
		if argument == "--cardano-tracer" ||
			strings.HasPrefix(argument, "-t") ||
			strings.HasPrefix(argument, "--cardano-tracer=") {
			return true
		}
	}
	return false
}

func declaresArgument(arguments []string, name string) bool {
	for _, argument := range arguments {
		if argument == name || strings.HasPrefix(argument, name+"=") {
			return true
		}
	}
	return false
}

func declaresShortOrEqualTracerArgument(arguments []string) bool {
	for _, argument := range arguments {
		if strings.HasPrefix(argument, "-t") ||
			strings.HasPrefix(argument, "--cardano-tracer=") {
			return true
		}
	}
	return false
}

func containsExactArgumentPair(
	arguments []string,
	name string,
	value string,
) bool {
	count := 0
	for index, argument := range arguments {
		if argument != name {
			if strings.HasPrefix(argument, name+"=") {
				return false
			}
			continue
		}
		if index+1 >= len(arguments) || arguments[index+1] != value {
			return false
		}
		count++
	}
	return count == 1
}

func containsExactEnvironment(environment []string, value string) bool {
	count := 0
	for _, entry := range environment {
		if !strings.HasPrefix(
			entry,
			"TRACE_DISPATCHER_LOGGING_HOSTNAME=",
		) {
			continue
		}
		if entry != value {
			return false
		}
		count++
	}
	return count == 1
}

func validateGeneratorPrelaunch(p NetworkExperiment) error {
	if p.GeneratorPrelaunch == nil {
		return nil
	}
	prelaunch := p.GeneratorPrelaunch
	hasManagedWorkload := p.Generator != nil &&
		(p.Generator.ValueWorkload != nil) !=
			(p.Generator.PlutusWorkload != nil)
	slotTermination := p.Termination != nil &&
		p.Termination.SlotSynced != nil &&
		p.Termination.BlockSynced == nil &&
		p.IOProfile != nil &&
		p.IOProfile.Lifecycle.ShutdownTimeNS != nil &&
		*p.IOProfile.Lifecycle.ShutdownTimeNS ==
			p.IOProfile.Lifecycle.GeneratorDurationNS
	blockTermination := p.Termination != nil &&
		p.Termination.BlockSynced != nil &&
		p.Termination.SlotSynced == nil
	if prelaunch.SystemStart.IsZero() || p.Workload != "reference" ||
		!hasManagedWorkload || len(p.Plutus) != 0 ||
		p.IOProfile == nil || (!slotTermination && !blockTermination) ||
		p.IOProfile.Genesis.FutureOffsetNS <= 0 ||
		p.MinimumEpochTransitions != 0 {
		return errors.New(
			"generator prelaunch requires a managed IO workload with supported selected-chain termination and a positive future offset",
		)
	}
	if p.GeneratedGenesisBaseline == nil {
		return errors.New(
			"generator prelaunch requires an attested generated-genesis baseline",
		)
	}
	return p.GeneratedGenesisBaseline.validate(p)
}

func validateIOProfileProcessSettings(
	profile *experiment.IOProfileResolution,
	nodes []ExperimentNode,
) error {
	bindings := make([]experiment.IOProfileProcessBinding, 0, len(nodes))
	for _, node := range nodes {
		bindings = append(bindings, experiment.IOProfileProcessBinding{
			Process:                  node.Process,
			Eligible:                 node.Eligible,
			IsDingo:                  node.Endpoint.IsDingo,
			IsReference:              node.Endpoint.IsReference,
			ReferenceTxConfiguration: node.ReferenceTxConfiguration,
		})
	}
	return profile.ValidateProcessSettings(bindings)
}

func validateIOPlutusWorkload(
	profile experiment.IOProfileResolution,
	generator experiment.GeneratorPlan,
	nodes []ExperimentNode,
) error {
	evidence := generator.PlutusWorkload
	if evidence == nil {
		return nil
	}
	if profile.Plutus == nil ||
		evidence.SourceRevision != profile.SourceRevision ||
		evidence.ProfileName != profile.Name {
		return errors.New(
			"generator Plutus workload differs from its resolved IO profile",
		)
	}
	if profile.Plutus.InputsPerTx != 1 {
		return fmt.Errorf(
			"IO Plutus budget projection requires one script input per transaction, got %d",
			profile.Plutus.InputsPerTx,
		)
	}
	if evidence.Workload.Type != profile.Plutus.Type ||
		evidence.Workload.Script != profile.Plutus.Script ||
		!bytes.Equal(evidence.Workload.Redeemer, profile.Plutus.Redeemer) ||
		evidence.Workload.TransactionsPerSecond !=
			profile.Plutus.TransactionsPerSecond ||
		evidence.Workload.TransactionCount != profile.Plutus.TransactionCount ||
		evidence.Workload.InputsPerTx != profile.Plutus.InputsPerTx ||
		evidence.Workload.OutputsPerTx != profile.Plutus.OutputsPerTx ||
		evidence.Workload.FeeLovelace != profile.Plutus.FeeLovelace {
		return errors.New(
			"generator Plutus workload differs from its resolved IO profile",
		)
	}
	protocol, err := experiment.ResolveIOProfilePlutusProtocol(profile)
	if err != nil {
		return err
	}
	if !evidence.Budget.Equal(protocol.Expectation) {
		return errors.New(
			"IO Plutus budget differs from its resolved protocol parameters",
		)
	}
	genesisInputs := map[string]string{
		evidence.ShelleyGenesisPath: evidence.ShelleyGenesisSHA256,
		evidence.AlonzoGenesisPath:  evidence.AlonzoGenesisSHA256,
	}
	for path, digest := range genesisInputs {
		if generator.Process.InputFiles[path] != digest {
			return errors.New(
				"IO Plutus generated genesis is not bound to the generator process",
			)
		}
		got, hashErr := experiment.FileSHA256(path)
		if hashErr != nil {
			return hashErr
		}
		if got != digest {
			return errors.New("IO Plutus generated genesis checksum mismatch")
		}
	}
	if err := experiment.ValidatePlutusProtocolGenesis(
		evidence.ShelleyGenesisPath,
		evidence.AlonzoGenesisPath,
		protocol,
	); err != nil {
		return err
	}
	if len(nodes) == 0 {
		return errors.New("IO Plutus workload lacks a generated node process")
	}
	for _, node := range nodes {
		for path, digest := range genesisInputs {
			if node.Process.InputFiles[path] != digest {
				return fmt.Errorf(
					"IO Plutus generated genesis is not bound to node %s",
					node.Process.Name,
				)
			}
		}
		configPath, configErr := plutusNodeCardanoConfig(node)
		if configErr != nil {
			return configErr
		}
		configDigest, ok := node.Process.InputFiles[configPath]
		if !ok {
			return fmt.Errorf(
				"IO Plutus node %s lacks its cardano configuration input",
				node.Process.Name,
			)
		}
		got, hashErr := experiment.FileSHA256(configPath)
		if hashErr != nil {
			return hashErr
		}
		if got != configDigest {
			return fmt.Errorf(
				"IO Plutus node %s cardano configuration checksum mismatch",
				node.Process.Name,
			)
		}
		config, configErr := cardano.NewCardanoNodeConfigFromFile(configPath)
		if configErr != nil {
			return configErr
		}
		resolve := func(path string) string {
			if filepath.IsAbs(path) {
				return filepath.Clean(path)
			}
			return filepath.Join(filepath.Dir(configPath), path)
		}
		if resolve(config.ShelleyGenesisFile) !=
			filepath.Clean(evidence.ShelleyGenesisPath) ||
			resolve(config.AlonzoGenesisFile) !=
				filepath.Clean(evidence.AlonzoGenesisPath) {
			return fmt.Errorf(
				"IO Plutus node %s consumes different genesis files",
				node.Process.Name,
			)
		}
	}
	if len(generator.Process.Arguments) < 2 ||
		generator.Process.Arguments[0] != "json_highlevel" {
		return errors.New(
			"IO Plutus workload lacks its high-level generator script argument",
		)
	}
	path := generator.Process.Arguments[1]
	input := profile.Inputs["generator"]
	if input.Disposition != "artifact" ||
		input.Path != evidence.SourceGeneratorPath ||
		input.SHA256 != evidence.SourceGeneratorSHA256 ||
		generator.Process.InputFiles[input.Path] !=
			evidence.SourceGeneratorSHA256 || path == input.Path ||
		generator.Process.InputFiles[path] != evidence.GeneratorScriptSHA256 {
		return errors.New(
			"IO Plutus workload is not bound to the resolved generator artifact",
		)
	}
	redeemerBound := false
	for _, input := range profile.Inputs {
		if input.Disposition == "artifact" &&
			input.Path == evidence.RedeemerPath &&
			generator.Process.InputFiles[input.Path] == input.SHA256 {
			redeemerBound = true
			break
		}
	}
	if !redeemerBound {
		return errors.New(
			"IO Plutus redeemer is not bound to a resolved checksummed input",
		)
	}
	return nil
}

func plutusNodeCardanoConfig(node ExperimentNode) (string, error) {
	configPath := ""
	for i := 0; i+1 < len(node.Process.Arguments); i++ {
		if node.Process.Arguments[i] == "--config" {
			configPath = node.Process.Arguments[i+1]
			break
		}
	}
	if configPath == "" {
		return "", fmt.Errorf(
			"IO Plutus node %s lacks a configuration argument",
			node.Process.Name,
		)
	}
	if !node.Endpoint.IsDingo {
		return configPath, nil
	}
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return "", err
	}
	var config struct {
		CardanoConfig string `yaml:"cardanoConfig"`
	}
	if err = yaml.Unmarshal(raw, &config); err != nil {
		return "", err
	}
	if !filepath.IsAbs(config.CardanoConfig) {
		return "", errors.New(
			"IO Plutus Dingo cardano configuration is not absolute",
		)
	}
	return config.CardanoConfig, nil
}

func (p NetworkExperiment) referenceTracerPortLeaseForRun() (
	*ManagedReferenceTracerPortLease,
	error,
) {
	if p.ReferenceTracer == nil {
		if p.referenceTracerPortLease != nil {
			return nil, errors.New(
				"managed reference tracer port lease lacks a tracer declaration",
			)
		}
		return nil, nil
	}
	lease := p.referenceTracerPortLease
	if lease == nil {
		var err error
		lease, err = acquireManagedReferenceTracerPortLeaseForPlan(
			p.ArtifactDirectory,
			*p.ReferenceTracer,
		)
		if err != nil {
			return nil, err
		}
	}
	if err := lease.validate(p.ArtifactDirectory, *p.ReferenceTracer); err != nil {
		return nil, errors.Join(err, lease.Close())
	}
	return lease, nil
}

// RunNetworkExperiment executes real daemons through readiness, a fixed window
// and stable drain. Raw recordings are finalized even on partial startup or a
// testing.TB fatal assertion. It does not compute final metric distributions.
func RunNetworkExperiment(
	tb testing.TB,
	ctx context.Context,
	p NetworkExperiment,
) (resultErr error) {
	tb.Helper()
	tracerPorts, err := p.referenceTracerPortLeaseForRun()
	if err != nil {
		return err
	}
	if tracerPorts != nil {
		defer func() {
			resultErr = errors.Join(resultErr, tracerPorts.Close())
		}()
	}
	if err := p.Validate(); err != nil {
		return err
	}
	if p.ChainSyncPrepared != nil {
		return runPreparedChainSyncProduction(tb, ctx, p)
	}
	if p.ChainSyncReference != nil {
		return runReferenceChainSyncProduction(ctx, p)
	}
	runCtx, failRun := context.WithCancelCause(ctx)
	defer failRun(nil)
	ctx = runCtx
	if err := os.Mkdir(p.ArtifactDirectory, 0o700); err != nil {
		return err
	}
	j, f, err := experiment.OpenJournal(
		filepath.Join(p.ArtifactDirectory, "execution.jsonl"),
	)
	if err != nil {
		return err
	}
	var nodes []*experiment.Process
	var collector *experiment.Process
	var captures []*experiment.NativeCapture
	nativeSources := make(map[string]*experiment.NativeCapture)
	processes := make(map[string]*experiment.Process)
	var actionsDone <-chan error
	var cancelActions context.CancelFunc
	var observers *ChainObservers
	var selectedObservers *ChainObservers
	var bodies *BodyCollector
	var peer *experiment.ExternalPeer
	var peerResult <-chan error
	var generator *experiment.ReferenceGenerator
	var generatorResult <-chan generatorRunResult
	var generatorCompletion *experiment.GeneratorCompletion
	var selectedTermination <-chan selectedTerminationResult
	var referenceTracer *managedReferenceTracer
	var cancelReferenceTracerMonitor context.CancelFunc
	var samplerResults []<-chan error
	var samplerStarts []<-chan time.Time
	var prelaunchTiming *prelaunchMeasurement
	runtimeSamplersStarted := false
	measurementStarted := false
	trialReady := false
	eventlogsCaptured := false
	clockFinalized := false
	finishHostClock := func() error {
		if collector == nil || clockFinalized {
			return nil
		}
		clockFinalized = true
		return collector.RecordHostClock("final", j)
	}
	captureEventLogs := func() error {
		if eventlogsCaptured {
			return nil
		}
		eventlogsCaptured = true
		var captureErr error
		for i, node := range nodes {
			if plan := p.Nodes[i].ReferenceEventLog; plan != nil {
				captureErr = errors.Join(captureErr, plan.Capture(node, j))
			}
		}
		return captureErr
	}
	transactions := &trialTransactions{plan: p}
	sampling, cancelSampling := context.WithCancel(context.WithoutCancel(ctx))
	startSampler := func(node *experiment.Process) {
		ch := make(chan error, 1)
		samplerResults = append(samplerResults, ch)
		go func() {
			defer close(ch)
			err := experiment.SampleResources(
				sampling,
				node,
				j,
				p.RequireUTC,
				time.Duration(p.ClockUncertaintyNS),
			)
			if err != nil {
				failRun(err)
			}
			ch <- err
		}()
	}
	defer func() {
		if resultErr != nil {
			failRun(resultErr)
		}
		if actionsDone != nil {
			cancelActions()
			resultErr = errors.Join(resultErr, <-actionsDone)
		}
		cancelSampling()
		for _, ch := range samplerResults {
			resultErr = errors.Join(resultErr, <-ch)
		}
		stop, stopCancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			time.Duration(p.DrainNS),
		)
		defer stopCancel()
		if peer != nil {
			resultErr = errors.Join(resultErr, peer.Abort(stop))
			if peerResult != nil {
				resultErr = errors.Join(resultErr, <-peerResult)
			}
		}
		if generator != nil {
			resultErr = errors.Join(resultErr, generator.Process.Stop(stop))
		}
		if selectedObservers != nil {
			selectedObservers.Stop()
			resultErr = errors.Join(resultErr, selectedObservers.Err())
		}
		if observers != nil {
			observers.Stop()
			resultErr = errors.Join(resultErr, observers.Err())
		}
		if bodies != nil {
			resultErr = errors.Join(resultErr, bodies.Finish(stop))
		}
		for i, node := range slices.Backward(nodes) {
			if p.Nodes[i].Mode == "managed" {
				resultErr = errors.Join(resultErr, node.Stop(stop))
			}
		}
		if cancelReferenceTracerMonitor != nil {
			cancelReferenceTracerMonitor()
		}
		if referenceTracer != nil {
			bindings := make([]referenceTracerNodeBinding, 0, len(nodes)+1)
			for i, node := range nodes {
				if p.Nodes[i].Endpoint.IsReference {
					bindings = append(bindings, referenceTracerNodeBinding{
						Name: node.Spec.Name, Identity: node.Identity,
						Generation: node.Spec.Generation,
					})
				}
			}
			if generator != nil {
				bindings = append(bindings, referenceTracerNodeBinding{
					Name: "TxGenerator", Identity: generator.Process.Identity,
					Generation: generator.Process.Spec.Generation,
				})
			}
			tracerArtifact, tracerErr := referenceTracer.finish(stop, bindings)
			if tracerErr == nil && !tracerArtifact.Complete {
				tracerErr = errors.New(
					"managed reference tracer produced incomplete evidence",
				)
			}
			resultErr = errors.Join(
				resultErr,
				managedReferenceTracerStopError(
					referenceTracer.plan.Profile,
					tracerErr,
				),
			)
		}
		resultErr = errors.Join(resultErr, captureEventLogs())
		resultErr = errors.Join(resultErr, finishHostClock())
		for _, capture := range captures {
			resultErr = errors.Join(resultErr, capture.Verify())
		}
		if tb.Failed() {
			resultErr = errors.Join(
				resultErr,
				errors.New("benchmark correctness assertion failed"),
			)
		}
		cleanup := func() (cleanupErr error) {
			for i, n := range nodes {
				if p.Nodes[i].Mode == "managed" {
					cleanupErr = errors.Join(
						cleanupErr,
						os.RemoveAll(n.Spec.StateDirectory),
					)
				}
			}
			for _, action := range p.Actions {
				if action.Kind == "snapshot" {
					cleanupErr = errors.Join(
						cleanupErr,
						os.RemoveAll(action.SnapshotDirectory),
					)
				}
			}
			return cleanupErr
		}
		resultErr = experiment.FinishRecording(
			j,
			f,
			p.ArtifactDirectory,
			resultErr,
			cleanup,
		)
	}()
	if err = j.Append("controller", 0, "trial.preparation", time.Now(), p); err != nil {
		return err
	}
	collectorIdentity, err := experiment.InspectProcess(os.Getpid())
	if err != nil {
		return err
	}
	collectorSpec := experiment.ProcessSpec{
		Name: "benchmark-collector", Generation: 1, Executable: collectorIdentity.Executable, SHA256: collectorIdentity.SHA256,
		Arguments: collectorIdentity.Arguments[1:], Directory: collectorIdentity.WorkingDirectory, StateDirectory: p.ArtifactDirectory,
	}
	if err = j.Append("controller", 0, "collector.declaration", time.Now(), map[string]any{"process": collectorSpec, "pid": collectorIdentity.PID}); err != nil {
		return err
	}
	collector, err = experiment.AttachProcess(
		collectorSpec,
		collectorIdentity.PID,
		j,
	)
	if err != nil {
		return err
	}
	if err = collector.RecordHostClock("start", j); err != nil {
		return err
	}
	startSampler(collector)
	if p.ReferenceTracer != nil {
		ready, cancel := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		referenceTracer, err = startManagedReferenceTracer(
			ready,
			*p.ReferenceTracer,
			p.ArtifactDirectory,
			j,
		)
		cancel()
		if err != nil {
			return err
		}
		startSampler(referenceTracer.process)
		cancelReferenceTracerMonitor = referenceTracer.monitor(ctx, failRun)
	}
	bodyArchive, err := experiment.OpenBodyArchive(p.BodyArchive)
	if err != nil {
		return err
	}
	if err = j.Append("body-archive", 0, "collector.roles", time.Now(), map[string]any{"kind": "retained-corpus-artifacts", "eligible_nodes": false, "inputs": p.BodyArchive}); err != nil {
		return err
	}
	for _, n := range p.Nodes {
		var capture *experiment.NativeCapture
		var observe func(experiment.JSONRecord) error
		if n.RequireNative {
			capture = &experiment.NativeCapture{}
			observe = func(r experiment.JSONRecord) error {
				if err := capture.Observe(r.Raw); err != nil {
					return err
				}
				return transactions.native(n.Process.Name, r.Raw)
			}
		}
		var proc *experiment.Process
		if n.Mode == "managed" {
			if err = prepareFreshExperimentState(n.Process.StateDirectory); err != nil {
				return err
			}
			startup, cancel := context.WithTimeout(
				ctx,
				time.Duration(p.ReadinessNS),
			)
			proc, err = experiment.StartProcess(
				startup,
				n.Process,
				p.ArtifactDirectory,
				j,
				nil,
				observe,
			)
			cancel()
		} else {
			proc, err = experiment.AttachProcess(n.Process, n.PID, j)
		}
		if err != nil {
			return err
		}
		nodes = append(nodes, proc)
		processes[n.Process.Name] = proc
		startSampler(proc)
		if capture != nil {
			captures = append(captures, capture)
			nativeSources[n.Process.Name] = capture
		}
	}
	if p.Peer != nil {
		ready, cancel := context.WithTimeout(ctx, time.Duration(p.ReadinessNS))
		peer, err = experiment.StartPeer(
			ready,
			*p.Peer,
			p.ArtifactDirectory,
			j,
			transactions.peer,
		)
		if err != nil {
			cancel()
			return err
		}
		err = peer.WaitReady(ready)
		cancel()
		if err != nil {
			return err
		}
		ch := make(chan error, 1)
		peerResult = ch
		go func() {
			defer close(ch)
			err := peer.Finish(ctx)
			if err == nil {
				err = j.Append(
					"controller",
					0,
					"trial.peer_offers.end",
					time.Now(),
					map[string]any{"duration_ns": p.Peer.DurationNS},
				)
			}
			if err != nil {
				failRun(err)
			}
			ch <- err
		}()
	}
	endpoints := measuredExperimentEndpoints(p.Nodes)
	if err = j.Append("header-collector", 0, "collector.roles", time.Now(), map[string]any{"kind": "header-only", "endpoints": endpoints, "eligible_nodes": false}); err != nil {
		return err
	}
	bodies, err = StartBodyCollector(
		ctx,
		endpoints,
		p.NetworkMagic,
		p.ArtifactDirectory,
		p.BodyQueueCapacity,
		j,
		transactions.body,
		failRun,
		BodyCollectionSources{
			Archive:     bodyArchive,
			IsCanonical: transactions.state.IsCanonical,
		},
	)
	if err != nil {
		return err
	}
	observers = StartObservers(
		ctx,
		endpoints,
		p.NetworkMagic,
		tb.Logf,
		WithObservationJournal(j),
		WithChainEvidenceSink(func(e ChainObservation) error {
			if err := transactions.header(e); err != nil {
				return err
			}
			return bodies.Enqueue(e)
		}),
	)
	var selectedEndpoints []NodeEndpoint
	needsSelectedChain := p.Termination != nil
	for _, action := range p.Actions {
		needsSelectedChain = needsSelectedChain || action.EverySlots != 0
	}
	for _, node := range p.Nodes {
		if !node.Eligible ||
			(!needsSelectedChain && !node.Endpoint.IsReference) {
			continue
		}
		ep := node.Endpoint
		ep.Address = node.NtC
		selectedEndpoints = append(selectedEndpoints, ep)
	}
	if len(selectedEndpoints) > 0 {
		if err = j.Append("selected-chain-collector", 0, "collector.roles", time.Now(), map[string]any{"kind": "selected-chain-node-to-client", "endpoints": selectedEndpoints, "eligible_nodes": false}); err != nil {
			return err
		}
		selectedObservers = StartObservers(
			ctx,
			selectedEndpoints,
			p.NetworkMagic,
			tb.Logf,
			WithSelectedChainProtocol(),
			WithObservationJournal(j),
		)
	}
	h := newTestHarness(
		ctx,
		tb,
		endpoints,
		WithNetworkMagic(p.NetworkMagic),
		WithChainObservers(observers),
	)
	defer h.closeTipConnections(context.WithoutCancel(ctx))
	if err = h.waitForAllNodesReady(ctx, time.Duration(p.ReadinessNS)); err != nil {
		return err
	}
	selectedReady := false
	if p.GeneratorPrelaunch != nil {
		if selectedObservers == nil {
			return errors.New(
				"generator prelaunch lacks a selected-chain observer",
			)
		}
		ready, cancel := context.WithTimeout(ctx, time.Duration(p.ReadinessNS))
		err = selectedObservers.AwaitSelectedReady(ready)
		cancel()
		if err != nil {
			return err
		}
		selectedReady = true
	}
	verifyNodeEndpoints := func() error {
		for i, node := range nodes {
			if endpointErr := node.VerifyState(); endpointErr != nil {
				return fmt.Errorf(
					"%s state identity: %w", node.Spec.Name, endpointErr,
				)
			}
			if endpointErr := node.VerifyEndpoint(
				ctx,
				p.Nodes[i].Endpoint.Address,
			); endpointErr != nil {
				return fmt.Errorf(
					"%s NtN endpoint identity: %w", node.Spec.Name, endpointErr,
				)
			}
			if endpointErr := node.VerifyEndpoint(
				ctx,
				p.Nodes[i].NtC,
			); endpointErr != nil {
				return fmt.Errorf(
					"%s NtC endpoint identity: %w", node.Spec.Name, endpointErr,
				)
			}
		}
		return nil
	}
	disruptions := &experiment.SamplingDisruptions{}
	startRuntimeSamplers := func() {
		if runtimeSamplersStarted {
			return
		}
		runtimeSamplersStarted = true
		for i, node := range nodes {
			if plan := p.Nodes[i].MempoolSampling; plan != nil {
				ch := make(chan error, 1)
				started := make(chan time.Time, 1)
				samplerResults = append(samplerResults, ch)
				samplerStarts = append(samplerStarts, started)
				go func() {
					defer close(ch)
					err := experiment.SampleMempool(
						sampling,
						node,
						p.Nodes[i].NtC,
						p.NetworkMagic,
						*plan,
						j,
						started,
						disruptions,
					)
					if err != nil {
						failRun(err)
					}
					ch <- err
				}()
			}
		}
		for i, node := range nodes {
			if plan := p.Nodes[i].GoRuntimeSampling; plan != nil {
				ch := make(chan error, 1)
				started := make(chan time.Time, 1)
				samplerResults = append(samplerResults, ch)
				samplerStarts = append(samplerStarts, started)
				go func() {
					defer close(ch)
					err := experiment.SampleGoRuntime(
						sampling,
						node,
						*plan,
						j,
						started,
						disruptions,
					)
					if err != nil {
						failRun(err)
					}
					ch <- err
				}()
			}
		}
	}
	startSelectedTermination := func(deadline time.Time) error {
		if selectedTermination != nil {
			return errors.New("selected-chain termination is already armed")
		}
		if p.Termination == nil || selectedObservers == nil {
			return errors.New(
				"selected-chain termination lacks an observer group",
			)
		}
		terminationCtx, cancel := context.WithDeadline(ctx, deadline)
		result := make(chan selectedTerminationResult, 1)
		selectedTermination = result
		target := *p.Termination
		ownedGenerator := generator
		go func() {
			defer cancel()
			snapshots, terminationErr := awaitExperimentTermination(
				terminationCtx,
				selectedObservers.Group(),
				target,
			)
			observedAt := time.Time{}
			if terminationErr == nil {
				observedAt = time.Now()
			}
			if terminationErr == nil && target.BlockSynced != nil &&
				ownedGenerator != nil {
				stop, cancelStop := context.WithTimeout(
					context.WithoutCancel(ctx),
					time.Duration(p.DrainNS),
				)
				terminationErr = ownedGenerator.Interrupt(stop, observedAt)
				cancelStop()
			}
			if terminationErr != nil {
				failRun(terminationErr)
			}
			result <- selectedTerminationResult{
				snapshots:  snapshots,
				observedAt: observedAt,
				err:        terminationErr,
			}
		}()
		return nil
	}
	endpointsVerified := false
	if p.GeneratorPrelaunch != nil {
		if err = verifyNodeEndpoints(); err != nil {
			return err
		}
		endpointsVerified = true
		configuredStart, baselineAt, baselineErr := verifyGeneratedGenesisBaseline(
			p,
			j,
		)
		if baselineErr != nil {
			return baselineErr
		}
		startCtx, cancelStart := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		systemStartAt, startErr := verifyManagedPrelaunchSystemStarts(
			startCtx,
			p,
			configuredStart,
			nodes,
			j,
		)
		cancelStart()
		if startErr != nil {
			return startErr
		}
		timing := beginPrelaunchMeasurement(p)
		prelaunchTiming = &timing
		start := timing.Start
		if !time.Now().Before(start) {
			return errors.New(
				"generator prelaunch system start has already elapsed",
			)
		}
		startRuntimeSamplers()
		samplersAt, samplerErr := awaitSamplerStarts(ctx, samplerStarts, start)
		if samplerErr != nil {
			return samplerErr
		}
		generatorPlan := *p.Generator
		prelaunchEnd := timing.end(p)
		generatorDeadline := prelaunchEnd
		if p.Termination != nil && p.Termination.BlockSynced != nil {
			generatorDeadline = timing.terminationDeadline(p)
		}
		offers, cancel := context.WithDeadline(ctx, generatorDeadline)
		generator, err = experiment.StartGenerator(
			offers,
			generatorPlan,
			p.ArtifactDirectory,
			j,
			transactions.generator,
		)
		if err != nil {
			cancel()
			return err
		}
		done := make(chan generatorRunResult, 1)
		generatorResult = done
		go func() {
			defer cancel()
			completion, finishErr := generator.Finish(offers, prelaunchEnd)
			if finishErr != nil {
				failRun(finishErr)
			}
			done <- generatorRunResult{
				completion: completion,
				err:        finishErr,
			}
		}()
		setupCtx, cancelSetup := context.WithDeadline(ctx, start)
		setup, setupErr := generator.WaitSetup(setupCtx, start)
		cancelSetup()
		if setupErr != nil {
			return setupErr
		}
		readiness := prelaunchReadiness{
			GenesisBaseline: baselineAt,
			SystemStart:     systemStartAt,
			SamplerCount:    len(samplerStarts),
			Samplers:        samplersAt,
			SetupSource:     setup.At,
			SetupObserved:   setup.ObservedAt,
		}
		if selectedObservers == nil {
			return errors.New(
				"generator prelaunch lacks a selected-chain observer group",
			)
		}
		if terminationSatisfied(
			*p.Termination,
			selectedObservers.Group().Snapshots(),
		) {
			return errors.New(
				"selected-chain termination target was reached before measurement",
			)
		}
		if err = j.Append(
			"controller",
			0,
			"trial.ready",
			time.Now(),
			observers.Group().Snapshots(),
		); err != nil {
			return err
		}
		trialReady = true
		if err = timing.record(
			ctx,
			j,
			p,
			readiness,
			func() error {
				return startSelectedTermination(timing.terminationDeadline(p))
			},
		); err != nil {
			return err
		}
		if b, ok := tb.(*testing.B); ok {
			b.StartTimer()
			defer b.StopTimer()
		}
		measurementStarted = true
	}
	ready, cancelReady := context.WithTimeout(ctx, time.Duration(p.ReadinessNS))
	initial, progressErr := awaitExperimentHeaderAbove(
		ready,
		observers.Group(),
		"initial real chain progress",
		0,
	)
	err = progressErr
	cancelReady()
	if err != nil {
		return err
	}
	if requiresLiveInitialState(p) {
		stateCtx, cancel := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		err = verifyInitialState(stateCtx, p, initial, j)
		cancel()
		if err != nil {
			return err
		}
	}
	var epochBaseline map[string]uint64
	if p.MinimumEpochTransitions > 0 {
		baselineCtx, cancel := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		epochBaseline, err = recordEpochBaseline(baselineCtx, p, initial, j)
		cancel()
		if err != nil {
			return err
		}
	}
	if !endpointsVerified {
		if err = verifyNodeEndpoints(); err != nil {
			return err
		}
	}
	startRuntimeSamplers()
	if selectedObservers != nil && !selectedReady {
		ready, cancel := context.WithTimeout(ctx, time.Duration(p.ReadinessNS))
		err = selectedObservers.AwaitSelectedReady(ready)
		cancel()
		if err != nil {
			return err
		}
	}
	if !trialReady {
		if err = j.Append("controller", 0, "trial.ready", time.Now(), observers.Group().Snapshots()); err != nil {
			return err
		}
	}
	for _, check := range p.Plutus {
		checkCtx, cancel := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		err = runPlutusCheck(checkCtx, p, check, nodes, j)
		cancel()
		if err != nil {
			return err
		}
	}
	start := time.Now().Add(250 * time.Millisecond)
	if prelaunchTiming != nil {
		start = prelaunchTiming.Start
	}
	if p.Termination != nil && !measurementStarted {
		if selectedObservers == nil {
			return errors.New(
				"selected-chain termination lacks an observer group",
			)
		}
		if terminationSatisfied(
			*p.Termination,
			selectedObservers.Group().Snapshots(),
		) {
			return errors.New(
				"selected-chain termination target was reached before measurement",
			)
		}
		if p.GeneratorPrelaunch == nil {
			start = time.Now()
		}
	}
	if peer != nil {
		if err = peer.Start(start); err != nil {
			return err
		}
	}
	if !measurementStarted {
		if err = waitExperimentTime(ctx, start); err != nil {
			return err
		}
		if b, ok := tb.(*testing.B); ok {
			b.StartTimer()
			defer b.StopTimer()
		}
		if err = j.MeasureBoundary(
			"start",
			start,
			time.Duration(p.MeasurementNS),
		); err != nil {
			return err
		}
	}
	end := start.Add(time.Duration(p.MeasurementNS))
	if prelaunchTiming != nil {
		end = prelaunchTiming.end(p)
	}
	if p.Generator != nil && generator == nil {
		generatorPlan := *p.Generator
		// Validate has already rejected this omission for IO profiles.
		if len(generatorPlan.Destinations) == 0 {
			generatorPlan.Destinations = []experiment.GeneratorDestination{{
				Target: generatorPlan.Target, Endpoint: generatorPlan.Endpoint,
			}}
		}
		windowEnd := end
		generatorDeadline := windowEnd
		if p.Termination != nil && p.Termination.BlockSynced != nil {
			generatorDeadline = selectedTerminationDeadline(start, p)
		}
		offers, cancel := context.WithDeadline(ctx, generatorDeadline)
		generator, err = experiment.StartGenerator(
			offers,
			generatorPlan,
			p.ArtifactDirectory,
			j,
			transactions.generator,
		)
		if err != nil {
			cancel()
			return err
		}
		done := make(chan generatorRunResult, 1)
		generatorResult = done
		go func(windowEnd time.Time) {
			defer cancel()
			completion, finishErr := generator.Finish(offers, windowEnd)
			if finishErr != nil {
				failRun(finishErr)
			}
			done <- generatorRunResult{
				completion: completion,
				err:        finishErr,
			}
		}(windowEnd)
	}
	if len(p.Actions) > 0 {
		done := make(chan error, 1)
		actionsDone = done
		var actionsCtx context.Context
		actionsCtx, cancelActions = context.WithDeadline(ctx, end)
		defer cancelActions()
		var selectedGroup *ChainGroup
		if selectedObservers != nil {
			selectedGroup = selectedObservers.Group()
		}
		runner := &networkActions{
			sampling:  disruptions,
			plan:      p,
			journal:   j,
			processes: processes,
			native:    nativeSources,
			bodies:    bodies,
			peerDone:  peerResult,
			selected:  selectedGroup,
		}
		go func() {
			defer close(done)
			err := runner.run(actionsCtx, start)
			if err != nil {
				failRun(err)
			}
			done <- err
		}()
	}
	if p.Termination == nil {
		if err = waitExperimentTime(ctx, end); err != nil {
			return err
		}
	} else {
		if selectedTermination == nil {
			if err = startSelectedTermination(
				selectedTerminationDeadline(start, p),
			); err != nil {
				return err
			}
		}
		termination := <-selectedTermination
		if termination.err != nil {
			return termination.err
		}
		end = termination.observedAt
		if err = j.Append(
			"controller",
			0,
			"trial.measurement.termination",
			end,
			map[string]any{
				"target":    p.Termination,
				"snapshots": termination.snapshots,
			},
		); err != nil {
			return err
		}
	}
	if cancelActions != nil {
		cancelActions()
	}
	if b, ok := tb.(*testing.B); ok {
		b.StopTimer()
	}
	if err = j.MeasureBoundary("end", end, time.Duration(p.MeasurementNS)); err != nil {
		return err
	}
	if actionsDone != nil {
		if err = <-actionsDone; err != nil {
			return err
		}
	}
	if generatorResult != nil {
		result := <-generatorResult
		if result.err != nil {
			return result.err
		}
		if generator == nil {
			return errors.New("generator result lacks its owned process")
		}
		if p.Termination != nil && !result.completion.Interrupted &&
			(result.completion.SummaryAt == nil ||
				!result.completion.SummaryAt.Before(end)) {
			return errors.New(
				"reference generator summary did not precede selected-chain termination",
			)
		}
		completion := result.completion
		generatorCompletion = &completion
		if err = j.Append(
			generator.Process.Spec.Name,
			generator.Process.Spec.Generation,
			"generator.complete",
			time.Now(),
			completion,
		); err != nil {
			return err
		}
	}
	if err = j.Append("controller", 0, "trial.workers.complete", time.Now(), nil); err != nil {
		return err
	}
	drain, cancelDrain := context.WithTimeout(ctx, time.Duration(p.DrainNS))
	defer cancelDrain()
	if peer != nil {
		select {
		case err = <-peerResult:
			if err != nil {
				return err
			}
		case <-drain.Done():
			return context.Cause(drain)
		}
	}
	nextStable := func(ctx context.Context) (ObservedHeader, error) {
		var selected ObservedHeader
		err := observers.Group().
			Await(ctx, "post-workload stability", func(snaps []ChainSnapshot) bool {
				for _, n := range p.Nodes {
					if n.Eligible && n.RequiredPoint != nil &&
						!transactions.state.HasHeader(
							n.Process.Name,
							n.RequiredPoint.Hash,
						) {
						return false
					}
				}
				var ok bool
				selected, ok = stableExperimentHeader(
					snaps,
					0,
					p.StabilityBlocks,
				)
				if ok &&
					(selected.BlockNumber < initial.BlockNumber || selected.BlockNumber-initial.BlockNumber < p.MinimumNewBlocks) {
					return false
				}
				return ok
			})
		return selected, err
	}
	agreed, err := awaitStableEpochPoint(
		drain,
		p.MinimumEpochTransitions,
		epochBaseline,
		nextStable,
		func(ctx context.Context, candidate ObservedHeader) (map[string]uint64, error) {
			return recordEpochPoint(
				ctx,
				p,
				candidate,
				j,
				"epoch.stable_candidate",
			)
		},
	)
	if err != nil {
		return err
	}
	point := pcommon.NewPoint(agreed.Slot, agreed.Hash)
	var reference *nodeparity.Snapshot
	var referenceName string
	snapshots := make(map[string]*nodeparity.Snapshot)
	epochs := make(map[string]uint64)
	var referenceEpoch uint64
	var referenceEra uint64
	eras := make(map[string]uint64)
	appliedTips := make(map[string]ChainPoint)
	appliedNumbers := make(map[string]uint64)
	for _, n := range p.Nodes {
		conn, err := nodeparity.Dial(drain, n.NtC, p.NetworkMagic)
		if err != nil {
			return err
		}
		if ^uint64(0)-agreed.BlockNumber < p.StabilityBlocks {
			_ = conn.Close(context.WithoutCancel(drain))
			return errors.New("stability block number overflow")
		}
		minimum := agreed.BlockNumber + p.StabilityBlocks
		if n.RequiredPoint != nil && n.RequiredPoint.Number > minimum {
			minimum = n.RequiredPoint.Number
		}
		applied, number, tipErr := awaitAppliedMinimum(drain, conn, minimum)
		if tipErr != nil {
			_ = conn.Close(context.WithoutCancel(drain))
			return tipErr
		}
		appliedTips[n.Process.Name] = applied
		appliedNumbers[n.Process.Name] = number
		if err = j.Append(n.Process.Name, n.Process.Generation, "ledger.applied_tip", time.Now(), map[string]any{"point": applied, "block_number": number}); err != nil {
			_ = conn.Close(context.WithoutCancel(drain))
			return err
		}
		snapshot, queryErr := nodeparity.QuerySnapshot(conn, &point)
		clockContext, epochErr := queryPinnedClockContext(conn, &point)
		ledgerContext := clockContext.Context
		queryErr = errors.Join(queryErr, epochErr)
		if queryErr == nil && n.Endpoint.IsReference {
			horizonPoint := pcommon.NewPoint(applied.Slot, applied.Hash)
			horizon, horizonErr := queryPinnedClockContext(conn, &horizonPoint)
			queryErr = errors.Join(queryErr, horizonErr)
			if horizonErr == nil {
				queryErr = j.Append(
					n.Process.Name,
					n.Process.Generation,
					"epoch.clock_horizon",
					time.Now(),
					map[string]any{
						"point": horizonPoint, "epoch": horizon.Context.Epoch, "era": horizon.Context.Era, "slot_clock": horizon.Clock,
					},
				)
			}
		}
		closeErr := conn.Close(context.WithoutCancel(drain))
		if err = errors.Join(queryErr, closeErr); err != nil {
			return err
		}
		if snapshot == nil {
			return errors.New("final state query returned no ledger snapshot")
		}
		recording, recordErr := recordLedgerSnapshot(snapshot)
		if recordErr != nil {
			return recordErr
		}
		if err = j.Append(n.Process.Name, n.Process.Generation, "ledger.snapshot", time.Now(), map[string]any{"point": point, "snapshot": recording, "epoch": ledgerContext.Epoch, "era": ledgerContext.Era, "slot_clock": clockContext.Clock}); err != nil {
			return err
		}
		snapshots[n.Process.Name] = snapshot
		epochs[n.Process.Name] = ledgerContext.Epoch
		eras[n.Process.Name] = ledgerContext.Era
		if n.Endpoint.IsReference {
			reference = snapshot
			referenceName = n.Process.Name
			referenceEpoch = ledgerContext.Epoch
			referenceEra = ledgerContext.Era
		}
	}
	if reference == nil {
		return errors.New(
			"network trial has no independent reference ledger snapshot",
		)
	}
	if err = verifyEpochTransitions(epochBaseline, epochs, p.MinimumEpochTransitions); err != nil {
		return err
	}
	for name, epoch := range epochs {
		if epoch != referenceEpoch || eras[name] != referenceEra {
			return fmt.Errorf(
				"epoch or era differs from reference at the explicit point for %s",
				name,
			)
		}
	}
	for name, snapshot := range snapshots {
		if snapshot == nil {
			return errors.New("final comparison lacks a node ledger snapshot")
		}
		diff := nodeparity.DiffSnapshots(snapshot, reference)
		if !diff.Empty() {
			return fmt.Errorf(
				"ledger state differs from reference at the explicit point for %s: %v",
				name,
				diff.Lines(),
			)
		}
	}
	if err = verifyCorpusCheckpoints(drain, p, j); err != nil {
		return err
	}
	if err = observers.Group().Await(drain, "applied-tip headers", func(_ []ChainSnapshot) bool {
		for _, n := range p.Nodes {
			if n.Eligible && !transactions.state.HasHeader(n.Process.Name, hex.EncodeToString(appliedTips[n.Process.Name].Hash)) {
				return false
			}
		}
		return true
	}); err != nil {
		return err
	}
	for _, n := range p.Nodes {
		if n.Eligible {
			tip := appliedTips[n.Process.Name]
			if err = transactions.state.VerifyAppliedHeader(n.Process.Name, hex.EncodeToString(tip.Hash), tip.Slot, appliedNumbers[n.Process.Name]); err != nil {
				return err
			}
		}
	}
	observers.Stop()
	if err = errors.Join(observers.Err(), bodies.Finish(drain)); err != nil {
		return err
	}
	cancelSampling()
	for _, ch := range samplerResults {
		if sampleErr := <-ch; sampleErr != nil {
			return sampleErr
		}
	}
	for i, node := range nodes {
		if p.Nodes[i].Mode == "managed" {
			if err = node.Stop(drain); err != nil {
				return err
			}
		}
	}
	if err = captureEventLogs(); err != nil {
		return err
	}
	if err = finishHostClock(); err != nil {
		return err
	}
	for _, capture := range captures {
		if err = capture.Verify(); err != nil {
			return err
		}
	}
	referenceArtifacts := make(map[string]experiment.RawArtifact)
	for _, node := range p.Nodes {
		if node.ReferenceTxConfiguration == nil {
			continue
		}
		process := processes[node.Process.Name]
		if process == nil {
			return fmt.Errorf("missing reference process %s", node.Process.Name)
		}
		artifact, artifactErr := process.FinalizedStreamArtifact("stdout")
		if artifactErr != nil {
			return artifactErr
		}
		referenceArtifacts[node.Process.Name] = artifact
	}
	if err = transactions.referenceAdmissions(referenceArtifacts); err != nil {
		return err
	}
	for _, n := range p.Nodes {
		if !n.Eligible {
			continue
		}
		rows, outcomeErr := transactions.state.Outcomes(
			n.Process.Name,
			hex.EncodeToString(agreed.Hash),
			hex.EncodeToString(appliedTips[n.Process.Name].Hash),
			p.StabilityBlocks,
		)
		if outcomeErr != nil {
			return outcomeErr
		}
		unattributed := transactions.state.Unattributed(n.Process.Name)
		outcomePayload := map[string]any{
			"point": ChainPoint{Slot: agreed.Slot, Hash: agreed.Hash},
			"rows":  rows, "unattributed_native": unattributed,
		}
		if n.Outcomes.Population == OutcomePopulationActualGeneratorOffers {
			if generatorCompletion == nil {
				return errors.New(
					"actual generator outcomes lack verified generator completion",
				)
			}
			partition, partitionErr := classifyActualGeneratorOutcomes(
				rows,
				generatorCompletion.OfferIDs,
				unattributed,
			)
			if partitionErr != nil {
				return fmt.Errorf(
					"%s actual generator outcomes: %w",
					n.Process.Name,
					partitionErr,
				)
			}
			if partition.Rejected != 0 {
				return fmt.Errorf(
					"%s actual generator outcomes contain %d rejected transactions",
					n.Process.Name,
					partition.Rejected,
				)
			}
			outcomePayload["actual_partition"] = partition
		}
		if err = j.Append(n.Process.Name, n.Process.Generation, "transactions.outcomes", time.Now(), outcomePayload); err != nil {
			return err
		}
		if n.RequiredPoint != nil {
			if err = transactions.state.VerifyRequiredPoint(n.Process.Name, *n.RequiredPoint, hex.EncodeToString(appliedTips[n.Process.Name].Hash)); err != nil {
				return err
			}
		}
		if n.Outcomes.Population == "" {
			err = verifyExpectedOutcomes(rows, *n.Outcomes)
		}
		if err != nil {
			return fmt.Errorf("%s workload outcomes: %w", n.Process.Name, err)
		}
	}
	if err = j.Append("controller", 0, "trial.drain.end", time.Now(), map[string]any{"reference": referenceName, "point": point}); err != nil {
		return err
	}
	return nil
}

func awaitExperimentTermination(
	ctx context.Context,
	group *ChainGroup,
	target experiment.ChainTermination,
) ([]ChainSnapshot, error) {
	var observed []ChainSnapshot
	err := group.Await(ctx, "selected-chain termination", func(
		snapshots []ChainSnapshot,
	) bool {
		if !terminationSatisfied(target, snapshots) {
			return false
		}
		observed = snapshots
		return true
	})
	return observed, err
}

func terminationSatisfied(
	target experiment.ChainTermination,
	snapshots []ChainSnapshot,
) bool {
	if len(snapshots) == 0 {
		return false
	}
	for _, snapshot := range snapshots {
		if !snapshot.Connected ||
			(target.SlotSynced != nil &&
				snapshot.Tip.SlotNumber < *target.SlotSynced) ||
			(target.BlockSynced != nil &&
				snapshot.Tip.BlockNumber < *target.BlockSynced) {
			return false
		}
	}
	return true
}

func stableExperimentHeader(
	snaps []ChainSnapshot,
	minSlot, depth uint64,
) (ObservedHeader, bool) {
	if len(snaps) == 0 {
		return ObservedHeader{}, false
	}
	for _, h := range slices.Backward(snaps[0].Headers) {
		if h.Slot <= minSlot {
			continue
		}
		stable := true
		for _, s := range snaps {
			hash, ok := s.HashAt(h.Slot)
			if !s.Connected || !ok || !bytes.Equal(hash, h.Hash) ||
				s.Tip.BlockNumber < h.BlockNumber ||
				s.Tip.BlockNumber-h.BlockNumber < depth {
				stable = false
				break
			}
		}
		if stable {
			return h, true
		}
	}
	return ObservedHeader{}, false
}

func measuredExperimentEndpoints(nodes []ExperimentNode) []NodeEndpoint {
	endpoints := make([]NodeEndpoint, 0, len(nodes))
	for _, n := range nodes {
		if n.Eligible {
			endpoints = append(endpoints, n.Endpoint)
		}
	}
	return endpoints
}

func awaitExperimentHeaderAbove(
	ctx context.Context,
	group *ChainGroup,
	desc string,
	minSlot uint64,
) (ObservedHeader, error) {
	// Multiple measured nodes must prove agreement after chain progress. A solo
	// measured node can prove only its own connected progress.
	if len(group.Chains()) > 1 {
		return group.AwaitAgreementAbove(ctx, desc, minSlot)
	}
	var observed ObservedHeader
	err := group.Await(ctx, desc, func(snaps []ChainSnapshot) bool {
		if len(snaps) != 1 || !snaps[0].Connected ||
			snaps[0].Tip.SlotNumber <= minSlot {
			return false
		}
		var ok bool
		observed, ok = AgreedHeaderAbove(snaps, minSlot)
		return ok
	})
	return observed, err
}

func prepareFreshExperimentState(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("managed state requires an absolute isolated path")
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		return fmt.Errorf("fresh state must not already exist: %w", err)
	}
	return nil
}

func waitExperimentTime(ctx context.Context, at time.Time) error {
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Workbench's selected-chain watchdog adds this fixed tolerance after the
// resolved shutdown time (workbench scenario.sh, pinned by the IO profile).
const workbenchTerminationTolerance = 40 * time.Second

func selectedTerminationDeadline(
	start time.Time,
	p NetworkExperiment,
) time.Time {
	duration := time.Duration(p.MeasurementNS)
	if p.Termination != nil && p.IOProfile != nil &&
		p.IOProfile.Lifecycle.ShutdownTimeNS != nil {
		duration = time.Duration(*p.IOProfile.Lifecycle.ShutdownTimeNS)
	}
	if p.Termination != nil {
		duration += workbenchTerminationTolerance
	}
	return start.Add(duration)
}

func reanchorExperimentTime(at time.Time) time.Time {
	now := time.Now()
	return now.Add(at.Sub(now))
}
