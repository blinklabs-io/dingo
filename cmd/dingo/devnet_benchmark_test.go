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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/benchci"
	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type liveBenchmarkBinary struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type liveDevnetBenchmark struct {
	DingoNativeObservation  *bool                                `json:"dingo_native_observation,omitempty"`
	TransactionFeeLovelace  *uint64                              `json:"transaction_fee_lovelace,omitempty"`
	MinimumUTxOLovelace     uint64                               `json:"minimum_utxo_lovelace"`
	InputsPerTx             *uint64                              `json:"inputs_per_tx,omitempty"`
	OutputsPerTx            *uint64                              `json:"outputs_per_tx,omitempty"`
	AddTxSize               *uint64                              `json:"add_tx_size,omitempty"`
	TransactionTTL          *uint64                              `json:"transaction_ttl,omitempty"`
	InitCooldownSeconds     *float64                             `json:"init_cooldown_seconds,omitempty"`
	ExpectedOutcomes        map[string]devnet.OutcomeExpectation `json:"expected_outcomes,omitempty"`
	ActiveSlotsCoefficient  *float64                             `json:"active_slots_coefficient,omitempty"`
	ReferenceSnapshots      *liveReferenceSnapshotPolicy         `json:"reference_snapshots,omitempty"`
	Actions                 []devnet.NetworkAction               `json:"actions,omitempty"`
	Workers                 int                                  `json:"workers"`
	GeneratorTarget         string                               `json:"generator_target"`
	TransactionCount        uint64                               `json:"transaction_count"`
	TransactionsPerSecond   float64                              `json:"transactions_per_second"`
	StuffedUTxO             uint64                               `json:"stuffed_utxo"`
	StakeDelegators         *uint64                              `json:"stake_delegators,omitempty"`
	Producer                string                               `json:"producer"`
	Directory               string                               `json:"directory"`
	Dingo                   liveBenchmarkBinary                  `json:"dingo"`
	Reference               liveBenchmarkBinary                  `json:"reference"`
	Generator               liveBenchmarkBinary                  `json:"generator"`
	CLI                     liveBenchmarkBinary                  `json:"cli"`
	Tracer                  liveBenchmarkBinary                  `json:"tracer,omitempty"`
	TracerMetricsHelp       liveBenchmarkBinary                  `json:"tracer_metrics_help,omitempty"`
	MeasurementNS           int64                                `json:"measurement_ns"`
	ReadinessNS             int64                                `json:"readiness_ns"`
	DrainNS                 int64                                `json:"drain_ns"`
	StabilityBlocks         uint64                               `json:"stability_blocks"`
	RequireUTC              bool                                 `json:"require_utc"`
	MinimumEpochTransitions uint64                               `json:"minimum_epoch_transitions,omitempty"`
	ClockUncertaintyNS      int64                                `json:"clock_uncertainty_ns"`
	MempoolSampling         *experiment.MempoolSampling          `json:"mempool_sampling,omitempty"`
	GoRuntimeSampling       *experiment.GoRuntimeSampling        `json:"go_runtime_sampling,omitempty"`
	IOProfile               *experiment.IOProfileResolution      `json:"io_profile,omitempty"`
	IOAnalysis              *experiment.IOAnalysisPlan           `json:"io_analysis,omitempty"`
	MeasuredCluster         *liveMeasuredCluster                 `json:"measured_cluster,omitempty"`
	Termination             *experiment.ChainTermination         `json:"-"`
	PrelaunchGenerator      bool                                 `json:"-"`
}

type liveMeasuredCluster struct {
	Implementation string `json:"implementation"`
	Nodes          int    `json:"nodes"`
}

type liveBenchmarkNode struct {
	Name           string
	ProfileName    string
	Implementation string
	Role           string
	Pools          []string
	Port           int
	Eligible       bool
	ProfilePeers   []int
}

type liveBenchmarkNodes []liveBenchmarkNode

func (n liveBenchmarkNodes) find(name string) (liveBenchmarkNode, bool) {
	for _, node := range n {
		if node.Name == name {
			return node, true
		}
	}
	return liveBenchmarkNode{}, false
}

func (n liveBenchmarkNodes) generatorTarget(
	name string,
) (liveBenchmarkNode, error) {
	target, ok := n.find(name)
	if !ok || !target.Eligible {
		return liveBenchmarkNode{}, errors.New(
			"generator target must be a measured node",
		)
	}
	return target, nil
}

func (n liveBenchmarkNodes) generatorDestinations(
	profile *experiment.IOProfileResolution,
	target liveBenchmarkNode,
) ([]liveBenchmarkNode, error) {
	if profile == nil {
		return []liveBenchmarkNode{target}, nil
	}
	if target.ProfileName != "node-0" || target.Role != "producer" {
		return nil, errors.New(
			"IO profile generator target must be its node-0 producer",
		)
	}
	destinations := make([]liveBenchmarkNode, 0, profile.Topology.Hosts)
	names := make(map[string]bool)
	profiles := make(map[string]bool)
	ports := make(map[int]bool)
	for _, node := range n {
		if node.ProfileName == "" {
			continue
		}
		if !node.Eligible || node.Role != "producer" || node.Port <= 0 ||
			names[node.Name] || profiles[node.ProfileName] || ports[node.Port] {
			return nil, errors.New(
				"IO profile generator destinations are missing, duplicate, or ambiguous",
			)
		}
		names[node.Name] = true
		profiles[node.ProfileName] = true
		ports[node.Port] = true
		destinations = append(destinations, node)
	}
	if uint64(len(destinations)) != profile.Topology.Hosts {
		return nil, errors.New(
			"IO profile generator destinations do not cover every producer",
		)
	}
	// Workbench constructs targetNodes as a Nix attribute set. Its values are
	// emitted in attribute-name order, so retain that exact deterministic order.
	slices.SortFunc(destinations, func(a, b liveBenchmarkNode) int {
		return strings.Compare(a.ProfileName, b.ProfileName)
	})
	return destinations, nil
}

func (n liveBenchmarkNodes) eligibleNames() []string {
	names := make([]string, 0, len(n))
	for _, node := range n {
		if node.Eligible {
			names = append(names, node.Name)
		}
	}
	return names
}

func (n liveBenchmarkNodes) countImplementation(implementation string) int {
	count := 0
	for _, node := range n {
		if node.Implementation == implementation {
			count++
		}
	}
	return count
}

func (n liveBenchmarkNodes) peerPorts(name string) []int {
	current, ok := n.find(name)
	if !ok {
		return nil
	}
	if current.ProfileName != "" {
		return current.ProfilePeers
	}

	ports := make([]int, 0, len(n)-1)
	for _, node := range n {
		if node.Name == name {
			continue
		}
		if current.Eligible && !node.Eligible {
			continue
		}
		if !current.Eligible && (!node.Eligible || node.Role != "producer") {
			continue
		}
		ports = append(ports, node.Port)
	}
	return ports
}

type liveIOProfileNode struct {
	Name      string
	Producers []string
	Pools     []string
}

func loadLiveIOProfileTopology(
	profile *experiment.IOProfileResolution,
) ([]liveIOProfileNode, error) {
	if profile == nil {
		return nil, nil
	}
	input, ok := profile.Inputs["topology"]
	if !ok {
		return nil, errors.New(
			"IO profile lacks a checksummed topology artifact",
		)
	}
	artifact, err := experiment.LoadIOProfileTopologyArtifact(
		profile.Topology,
		input,
	)
	if err != nil {
		return nil, err
	}
	topology := profile.Topology
	if topology.WithProxy || topology.WithExplorer ||
		topology.WithChainDBServer ||
		artifact.Explorer != nil {
		return nil, errors.New(
			"live preparer cannot reproduce IO proxy, explorer, or chain-DB hosts",
		)
	}
	if len(topology.Locations) != 1 || topology.Locations[0] != "loopback" ||
		(topology.Kind != "line" && topology.Kind != "uni-circle") {
		return nil, errors.New(
			"live preparer cannot reproduce the resolved IO profile placement",
		)
	}
	if topology.Pools > math.MaxInt {
		return nil, errors.New(
			"IO topology pool population exceeds native limits",
		)
	}
	result := make([]liveIOProfileNode, len(artifact.CoreNodes))
	nextPool := uint64(1)
	for i, node := range artifact.CoreNodes {
		if node.Role != experiment.IOProfileTopologyRolePool {
			return nil, errors.New(
				"live preparer cannot reproduce IO BFT hosts",
			)
		}
		if node.PoolCount > math.MaxInt {
			return nil, errors.New(
				"IO topology host pool population exceeds native limits",
			)
		}
		pools := make([]string, node.PoolCount)
		for j := range pools {
			pools[j] = "pool" + strconv.FormatUint(nextPool, 10)
			nextPool++
		}
		result[i] = liveIOProfileNode{
			Name: node.Name, Producers: slices.Clone(node.Producers), Pools: pools,
		}
	}
	if nextPool-1 != topology.Pools {
		return nil, errors.New(
			"IO topology projection has a different pool population",
		)
	}
	return result, nil
}

func resolveLiveIOProfileNodes(
	cluster *liveMeasuredCluster,
	producer liveProducerProfile,
	profileNodes []liveIOProfileNode,
) (liveBenchmarkNodes, error) {
	if cluster == nil || cluster.Nodes != len(profileNodes) ||
		(cluster.Implementation != "dingo" && cluster.Implementation != "reference") {
		return nil, errors.New(
			"measured cluster differs from the resolved IO profile topology",
		)
	}
	if len(profileNodes) == 0 || producer.Pools <= 0 {
		return nil, errors.New(
			"IO profile lacks an executable producer population",
		)
	}
	if cluster.Implementation == "dingo" &&
		(producer.DingoPool == "" || producer.ReferencePool != "") ||
		cluster.Implementation == "reference" &&
			(producer.ReferencePool == "" || producer.DingoPool != "") {
		return nil, errors.New(
			"IO profile requires a homogeneous measured producer implementation",
		)
	}
	maximumNodes := math.MaxUint16 - 5100
	if cluster.Implementation == "dingo" {
		maximumNodes--
	}
	if cluster.Nodes > maximumNodes {
		return nil, errors.New("measured cluster exhausts available node ports")
	}
	nodes := make(liveBenchmarkNodes, 0, cluster.Nodes+1)
	profileIndex := make(map[string]int, len(profileNodes))
	poolCount := 0
	for _, profileNode := range profileNodes {
		poolCount += len(profileNode.Pools)
	}
	if poolCount != producer.Pools {
		return nil, errors.New(
			"IO profile credential population differs from generated genesis",
		)
	}
	for i, profileNode := range profileNodes {
		profileIndex[profileNode.Name] = i
		if len(profileNode.Pools) == 0 {
			return nil, fmt.Errorf(
				"IO profile node %s has no pool credential sets",
				profileNode.Name,
			)
		}
		if cluster.Implementation == "reference" && len(profileNode.Pools) != 1 {
			return nil, fmt.Errorf(
				"IO profile node %s requires %d pool credential sets; the reference benchmark process accepts exactly one",
				profileNode.Name,
				len(profileNode.Pools),
			)
		}
		name := cluster.Implementation
		if i > 0 {
			name += "-" + strconv.Itoa(i+1)
		}
		nodes = append(nodes, liveBenchmarkNode{
			Name: name, ProfileName: profileNode.Name,
			Implementation: cluster.Implementation, Role: "producer",
			Pools: slices.Clone(profileNode.Pools),
			Port:  5101 + i, Eligible: true,
		})
	}
	for i, profileNode := range profileNodes {
		peers := make([]int, len(profileNode.Producers))
		for j, peer := range profileNode.Producers {
			peerIndex, ok := profileIndex[peer]
			if !ok {
				return nil, errors.New(
					"IO topology artifact names an unknown producer",
				)
			}
			peers[j] = 5101 + peerIndex
		}
		nodes[i].ProfilePeers = peers
	}
	if cluster.Implementation == "dingo" {
		nodes = append(nodes, liveBenchmarkNode{
			Name: "reference-verifier", Implementation: "reference",
			Role: "relay", Port: 5101 + cluster.Nodes,
		})
	}
	return nodes, nil
}

func resolveLiveBenchmarkNodes(
	cluster *liveMeasuredCluster,
	producer liveProducerProfile,
) (liveBenchmarkNodes, error) {
	if cluster == nil {
		return []liveBenchmarkNode{
			{
				Name: "dingo", Implementation: "dingo",
				Role:  liveRole(livePools(producer.DingoPool)),
				Pools: livePools(producer.DingoPool), Port: 5101, Eligible: true,
			},
			{
				Name: "reference", Implementation: "reference",
				Role:  liveRole(livePools(producer.ReferencePool)),
				Pools: livePools(producer.ReferencePool), Port: 5102, Eligible: true,
			},
		}, nil
	}
	if cluster.Nodes <= 0 ||
		(cluster.Implementation != "dingo" && cluster.Implementation != "reference") {
		return nil, errors.New(
			"measured cluster requires a positive Dingo or reference node count",
		)
	}
	maximumNodes := math.MaxUint16 - 5100
	if cluster.Implementation == "dingo" {
		maximumNodes--
	}
	if cluster.Nodes > maximumNodes {
		return nil, errors.New("measured cluster exhausts available node ports")
	}
	pool := producer.DingoPool
	if cluster.Implementation == "reference" {
		pool = producer.ReferencePool
	}
	if pool == "" || producer.Pools != 1 {
		return nil, errors.New(
			"homogeneous measured cluster requires its implementation as the sole producer",
		)
	}
	nodes := make(liveBenchmarkNodes, 0, cluster.Nodes+1)
	for i := range cluster.Nodes {
		name := cluster.Implementation
		if i > 0 {
			name += "-" + strconv.Itoa(i+1)
		}
		var nodePools []string
		if i == 0 {
			nodePools = []string{pool}
		}
		nodes = append(nodes, liveBenchmarkNode{
			Name: name, Implementation: cluster.Implementation,
			Role: liveRole(nodePools), Pools: nodePools,
			Port: 5101 + i, Eligible: true,
		})
	}
	if cluster.Implementation == "dingo" {
		nodes = append(nodes, liveBenchmarkNode{
			Name: "reference-verifier", Implementation: "reference",
			Role: "relay", Port: 5101 + cluster.Nodes,
		})
	}
	return nodes, nil
}

func validateLiveIOProfileTopology(
	profile *experiment.IOProfileResolution,
	nodes liveBenchmarkNodes,
	producer liveProducerProfile,
	profileNodes []liveIOProfileNode,
) error {
	if profile == nil {
		return nil
	}
	measured := make(liveBenchmarkNodes, 0, len(nodes))
	for _, node := range nodes {
		if node.Eligible {
			measured = append(measured, node)
		}
	}
	if len(measured) != len(profileNodes) ||
		strconv.FormatInt(int64(producer.Pools), 10) !=
			strconv.FormatUint(profile.Topology.Pools, 10) {
		return errors.New(
			"live measured cluster differs from the resolved IO profile topology",
		)
	}
	ports := make(map[string]int, len(measured))
	for _, node := range measured {
		ports[node.ProfileName] = node.Port
	}
	for i, node := range measured {
		profileNode := profileNodes[i]
		wantPeers := make([]int, len(profileNode.Producers))
		for j, peer := range profileNode.Producers {
			wantPeers[j] = ports[peer]
		}
		if node.ProfileName != profileNode.Name || node.Role != "producer" ||
			!slices.Equal(node.Pools, profileNode.Pools) ||
			!slices.Equal(node.ProfilePeers, wantPeers) {
			return errors.New(
				"live measured cluster differs from the resolved IO profile topology",
			)
		}
	}
	return nil
}

func validateLiveIOProfileObserverCapacity(
	profile *experiment.IOProfileResolution,
	nodes liveBenchmarkNodes,
) error {
	if profile == nil {
		return nil
	}
	return benchci.ValidateIOChainFilterObserverCapacity(
		profile.Inputs["filters"],
		len(nodes.eligibleNames()),
	)
}

func livePools(pool string) []string {
	if pool == "" {
		return nil
	}
	return []string{pool}
}

func liveRole(pools []string) string {
	if len(pools) != 0 {
		return "producer"
	}
	return "relay"
}

func livePoolKeyConfiguration(
	cardanoDirectory string,
	pool string,
) map[string]any {
	poolDirectory := filepath.Join(cardanoDirectory, "pools-keys", pool)
	return map[string]any{
		"shelleyVrfKey": filepath.Join(poolDirectory, "vrf.skey"),
		"shelleyKesKey": filepath.Join(poolDirectory, "kes.skey"),
		"shelleyOperationalCertificate": filepath.Join(
			poolDirectory,
			"opcert.cert",
		),
	}
}

func configureLiveDingoPools(
	config map[string]any,
	cardanoDirectory string,
	pools []string,
) {
	if len(pools) == 0 {
		return
	}
	config["blockProducer"] = true
	if len(pools) == 1 {
		maps.Copy(
			config,
			livePoolKeyConfiguration(cardanoDirectory, pools[0]),
		)
		return
	}
	configured := make([]map[string]any, len(pools))
	for i, pool := range pools {
		configured[i] = livePoolKeyConfiguration(cardanoDirectory, pool)
	}
	config["blockProducerPools"] = configured
}

type liveReferenceSnapshotPolicy struct {
	IntervalSlots    uint64 `json:"interval_slots"`
	OffsetSlots      uint64 `json:"offset_slots"`
	Keep             uint64 `json:"keep"`
	RateLimitSeconds uint32 `json:"rate_limit_seconds"`
	MinDelaySeconds  uint32 `json:"min_delay_seconds"`
	MaxDelaySeconds  uint32 `json:"max_delay_seconds"`
}

func (p liveReferenceSnapshotPolicy) configuration() (map[string]any, error) {
	if p.IntervalSlots == 0 || p.Keep == 0 ||
		p.MinDelaySeconds > p.MaxDelaySeconds {
		return nil, errors.New("invalid explicit reference snapshot policy")
	}
	return map[string]any{
		"SnapshotInterval": p.IntervalSlots, "SlotOffset": p.OffsetSlots,
		"NumOfDiskSnapshots": p.Keep, "RateLimit": p.RateLimitSeconds,
		"MinDelay": p.MinDelaySeconds, "MaxDelay": p.MaxDelaySeconds,
	}, nil
}

// BenchmarkLiveDevnet runs a declared mixed or homogeneous local-devnet network
// with an explicitly selected producer and the actual Haskell generator. The
// reference CLI creates a new network from the declared Shelley timing
// specification; generated network files stay immutable.
func BenchmarkLiveDevnet(b *testing.B) {
	b.StopTimer()
	path := os.Getenv("DEVNET_LIVE_BENCHMARK_PLAN")
	if path == "" {
		b.Skip("set DEVNET_LIVE_BENCHMARK_PLAN for a fresh managed live trial")
	}
	if flag.Lookup("test.benchtime").Value.String() != "1x" ||
		flag.Lookup("test.count").Value.String() != "1" ||
		strings.Contains(flag.Lookup("test.cpu").Value.String(), ",") ||
		b.N != 1 {
		b.Fatal("live trials require -benchtime=1x -count=1")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	var plan liveDevnetBenchmark
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&plan); err != nil {
		b.Fatal(err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		b.Fatal("trailing live trial configuration")
	}
	network, err := prepareLiveDevnet(b.Context(), plan)
	if err != nil {
		b.Fatal(err)
	}
	if err = devnet.RunNetworkExperiment(b, b.Context(), network); err != nil {
		b.Fatal(err)
	}
	if err = benchci.WriteTrialArtifacts(
		network.ArtifactDirectory,
		network.IOAnalysis,
	); err != nil {
		b.Fatal(err)
	}
}

func (p liveDevnetBenchmark) dingoNativeObservation(
	outcomes map[string]devnet.OutcomeExpectation,
	names []string,
) (bool, error) {
	enabled := p.DingoNativeObservation == nil || *p.DingoNativeObservation
	if enabled {
		return true, nil
	}
	if len(p.Actions) != 0 || p.Termination != nil {
		return false, errors.New(
			"native-observation baseline requires an uninterrupted workload",
		)
	}
	for _, name := range names {
		outcome, ok := outcomes[name]
		if !ok || outcome.Confirmed != p.TransactionCount ||
			outcome.ConfirmedValid != p.TransactionCount || outcome.Rejected != 0 ||
			outcome.Outstanding != 0 {
			return false, errors.New(
				"native-observation baseline requires every transaction confirmed valid at every measured node",
			)
		}
	}
	return false, nil
}

func mergeLiveInputDigests(
	destination map[string]string,
	source map[string]string,
) error {
	for path, digest := range source {
		if path == "" || digest == "" {
			return errors.New("live process input lacks an exact artifact identity")
		}
		if _, exists := destination[path]; exists {
			return fmt.Errorf("live process input collision at %s", path)
		}
	}
	for path, digest := range source {
		destination[path] = digest
	}
	return nil
}

func prepareLiveDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
) (trial devnet.NetworkExperiment, err error) {
	var tracerPortLease *devnet.ManagedReferenceTracerPortLease
	defer func() {
		if err != nil && tracerPortLease != nil {
			err = errors.Join(err, tracerPortLease.Close())
		}
	}()
	p, err = p.applyIOProfile()
	if err != nil {
		return trial, err
	}
	externalInputs := map[string]string{}
	if p.IOProfile != nil {
		externalInputs, err = p.IOProfile.PreflightExternalInputs(p.Directory)
		if err != nil {
			return trial, err
		}
	}
	producer, err := liveProducerConfiguration(p.Producer)
	if err != nil {
		return trial, err
	}
	profileNodes, err := loadLiveIOProfileTopology(p.IOProfile)
	if err != nil {
		return trial, err
	}
	if p.IOProfile != nil {
		if p.MeasuredCluster == nil ||
			p.Producer != p.MeasuredCluster.Implementation {
			return trial, errors.New(
				"IO profile requires a homogeneous measured producer implementation",
			)
		}
		if p.IOProfile.Topology.Pools > math.MaxInt {
			return trial, errors.New(
				"IO profile pool population exceeds native limits",
			)
		}
		producer.Pools = int(p.IOProfile.Topology.Pools)
	}
	stakeDelegators, err := p.resolvedStakeDelegators(producer)
	if err != nil {
		return trial, err
	}
	var nodes liveBenchmarkNodes
	if p.IOProfile == nil {
		nodes, err = resolveLiveBenchmarkNodes(p.MeasuredCluster, producer)
	} else {
		nodes, err = resolveLiveIOProfileNodes(
			p.MeasuredCluster,
			producer,
			profileNodes,
		)
	}
	if err != nil {
		return trial, err
	}
	if err = validateLiveIOProfileTopology(
		p.IOProfile,
		nodes,
		producer,
		profileNodes,
	); err != nil {
		return trial, err
	}
	if p.IOProfile != nil {
		if err = p.IOProfile.Validate(
			p.MeasurementNS,
			nodes.eligibleNames(),
			externalInputs,
		); err != nil {
			return trial, err
		}
		if err = validateLiveIOProfileObserverCapacity(
			p.IOProfile,
			nodes,
		); err != nil {
			return trial, err
		}
	}
	idleProfile := p.IOProfile != nil && p.IOProfile.Scenario == "idle"
	var target liveBenchmarkNode
	var destinations []liveBenchmarkNode
	var valueWorkload experiment.ValueWorkloadEvidence
	var expectedOutcomes map[string]devnet.OutcomeExpectation
	if idleProfile {
		expectedOutcomes = make(
			map[string]devnet.OutcomeExpectation,
			len(nodes.eligibleNames()),
		)
		for _, name := range nodes.eligibleNames() {
			expectedOutcomes[name] = devnet.OutcomeExpectation{}
		}
	} else {
		target, err = nodes.generatorTarget(p.GeneratorTarget)
		if err != nil {
			return trial, err
		}
		destinations, err = nodes.generatorDestinations(p.IOProfile, target)
		if err != nil {
			return trial, err
		}
		valueWorkload, expectedOutcomes, err = p.valueWorkloadParameters(
			nodes.eligibleNames(),
		)
		if err != nil {
			return trial, err
		}
	}
	nativeObservation, err := p.dingoNativeObservation(
		expectedOutcomes,
		nodes.eligibleNames(),
	)
	if err != nil {
		return trial, err
	}
	var referenceSnapshots map[string]any
	if p.ReferenceSnapshots != nil {
		var err error
		referenceSnapshots, err = p.ReferenceSnapshots.configuration()
		if err != nil {
			return trial, err
		}
	}
	invalidWorkload := !idleProfile && (p.TransactionCount == 0 ||
		p.TransactionCount > math.MaxInt64 ||
		math.IsNaN(p.TransactionsPerSecond) ||
		math.IsInf(p.TransactionsPerSecond, 0) ||
		p.TransactionsPerSecond <= 0)
	if p.Workers <= 0 || invalidWorkload {
		return trial, errors.New(
			"live trial requires explicit matched workers and any declared workload requires a positive bounded count and rate",
		)
	}
	if p.MempoolSampling != nil {
		if err := p.MempoolSampling.Validate(); err != nil {
			return trial, err
		}
	}
	if p.GoRuntimeSampling != nil {
		if err := p.GoRuntimeSampling.Validate(); err != nil {
			return trial, err
		}
		if nodes.countImplementation("dingo") != 1 {
			return trial, errors.New(
				"Go runtime sampling requires exactly one Dingo node",
			)
		}
	}
	if !filepath.IsAbs(p.Directory) || p.MeasurementNS <= 0 ||
		p.ReadinessNS <= 0 ||
		p.DrainNS <= 0 ||
		p.StabilityBlocks == 0 {
		return trial, errors.New("incomplete live trial")
	}
	binaries := []liveBenchmarkBinary{p.Reference, p.CLI}
	if !idleProfile {
		binaries = append(binaries, p.Generator)
	}
	if nodes.countImplementation("dingo") != 0 {
		binaries = append(binaries, p.Dingo)
	}
	traceForwarding := p.IOProfile != nil &&
		p.IOProfile.ReferenceNode.TraceForwarding
	if traceForwarding {
		if p.IOProfile.Tracer == nil {
			return trial, errors.New(
				"IO profile trace forwarding lacks resolved tracer settings",
			)
		}
		binaries = append(binaries, p.Tracer, p.TracerMetricsHelp)
	}
	for _, binary := range binaries {
		if !filepath.IsAbs(binary.Path) || len(binary.SHA256) != 64 {
			return trial, errors.New("incomplete live executable identity")
		}
		got, err := experiment.FileSHA256(binary.Path)
		if err != nil {
			return trial, err
		}
		if got != binary.SHA256 {
			return trial, errors.New("live executable checksum mismatch")
		}
	}
	var plutusProtocol *experiment.PlutusProtocolConfiguration
	if p.IOProfile != nil && p.IOProfile.Plutus != nil {
		resolved, resolveErr := experiment.ResolveIOProfilePlutusProtocol(
			*p.IOProfile,
		)
		if resolveErr != nil {
			return trial, resolveErr
		}
		plutusProtocol = &resolved
	}
	if err := os.Mkdir(p.Directory, 0o700); err != nil {
		return trial, err
	}
	start := p.genesisStart(time.Now())
	generationCtx, cancelGeneration := context.WithTimeout(
		ctx,
		time.Duration(p.ReadinessNS),
	)
	generationErr := generateReferenceDevnet(
		generationCtx,
		p,
		producer,
		start,
		stakeDelegators,
		plutusProtocol,
	)
	cancelGeneration()
	if err := generationErr; err != nil {
		return trial, err
	}
	cardanoDir := filepath.Join(p.Directory, "cardano")
	configRaw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/config.json")
	if err != nil {
		return trial, err
	}
	writeJSON := func(path string, v any) error {
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(path, append(raw, '\n'), 0o600)
	}
	enableP2P := true
	if p.IOProfile != nil {
		enableP2P = p.IOProfile.EnableP2P
	}
	for _, implementation := range []string{"dingo", "reference"} {
		if nodes.countImplementation(implementation) == 0 {
			continue
		}
		base, configErr := liveNodeConfiguration(
			configRaw,
			implementation,
			p.Producer,
			referenceSnapshots,
			enableP2P,
			traceForwarding,
		)
		if configErr != nil {
			return trial, configErr
		}
		configPath := filepath.Join(cardanoDir, implementation+"-config.json")
		if err = writeJSON(configPath, base); err != nil {
			return trial, err
		}
		if _, err = cardano.NewCardanoNodeConfigFromFile(configPath); err != nil {
			return trial, fmt.Errorf(
				"validating generated %s genesis: %w",
				implementation,
				err,
			)
		}
	}
	if traceForwarding {
		commonPath := filepath.Join(cardanoDir, "reference-config.json")
		commonRaw, readErr := os.ReadFile(commonPath)
		if readErr != nil {
			return trial, readErr
		}
		for _, node := range nodes {
			if node.Implementation != "reference" {
				continue
			}
			var nodeConfig map[string]any
			if err = json.Unmarshal(commonRaw, &nodeConfig); err != nil {
				return trial, err
			}
			nodeConfig["TraceOptionNodeName"] = node.Name
			path := filepath.Join(
				cardanoDir,
				node.Name+"-reference-config.json",
			)
			if err = writeJSON(path, nodeConfig); err != nil {
				return trial, err
			}
			if _, err = cardano.NewCardanoNodeConfigFromFile(path); err != nil {
				return trial, fmt.Errorf(
					"validating generated reference tracer config: %w",
					err,
				)
			}
		}
	}
	for _, node := range nodes {
		topology := livePeerTopology(nodes.peerPorts(node.Name)...)
		if node.ProfileName != "" {
			topology = liveIOPeerTopology(nodes.peerPorts(node.Name)...)
		}
		if err = writeJSON(
			filepath.Join(p.Directory, node.Name+"-topology.json"),
			topology,
		); err != nil {
			return trial, err
		}
	}
	artifact := filepath.Join(p.Directory, "run")
	var tracerPlan *devnet.ManagedReferenceTracerPlan
	var tracerSocket string
	if traceForwarding {
		tracerPortLease, err = devnet.AcquireManagedReferenceTracerPortLease(
			artifact,
			p.IOProfile.Tracer.Timeseries,
		)
		if err != nil {
			return trial, err
		}
		tracerDirectory := filepath.Join(p.Directory, "reference-tracer")
		if err = os.Mkdir(tracerDirectory, 0o700); err != nil {
			return trial, err
		}
		tracerSocket = filepath.Join(tracerDirectory, "tracer.socket")
		tracerConfig := filepath.Join(
			p.Directory,
			"reference-tracer-config.json",
		)
		if err = writeLiveTracerConfiguration(
			tracerConfig,
			p.TracerMetricsHelp.Path,
			*p.IOProfile.Tracer,
			tracerPortLease.EKGPort,
			tracerPortLease.PrometheusPort,
			tracerPortLease.TimeseriesPort,
		); err != nil {
			return trial, err
		}
		configDigest, hashErr := experiment.FileSHA256(tracerConfig)
		if hashErr != nil {
			return trial, hashErr
		}
		arguments := []string{"--config", tracerConfig}
		if p.IOProfile.Tracer.WithResources {
			arguments = append(
				arguments,
				"+RTS",
				"-scardano-tracer.gcstats",
				"-RTS",
			)
		}
		tracerInputs := make(map[string]string)
		if err = mergeLiveInputDigests(tracerInputs, map[string]string{
			tracerConfig: configDigest,
		}); err != nil {
			return trial, err
		}
		if err = mergeLiveInputDigests(tracerInputs, map[string]string{
			p.TracerMetricsHelp.Path: p.TracerMetricsHelp.SHA256,
		}); err != nil {
			return trial, err
		}
		if err = mergeLiveInputDigests(tracerInputs, externalInputs); err != nil {
			return trial, err
		}
		tracerProcess := experiment.ProcessSpec{
			Name: "reference-tracer", Generation: 1,
			Executable: p.Tracer.Path, SHA256: p.Tracer.SHA256,
			Arguments: arguments, Directory: tracerDirectory,
			StateDirectory: tracerDirectory,
			InputFiles:     tracerInputs,
		}
		tracerPlan = &devnet.ManagedReferenceTracerPlan{
			Profile: p.IOProfile.Name, Process: tracerProcess,
			Configuration: devnet.ReferenceTracerInput{
				Path: tracerConfig, SHA256: configDigest,
			},
			MetricsHelp: devnet.ReferenceTracerInput{
				Path: p.TracerMetricsHelp.Path, SHA256: p.TracerMetricsHelp.SHA256,
			},
			NetworkMagic: 42, TraceForwarding: true,
			Tracer: *p.IOProfile.Tracer, EKGPort: tracerPortLease.EKGPort,
			PrometheusPort: tracerPortLease.PrometheusPort,
			ProfileInputs:  externalInputs,
		}
		if p.IOProfile.Tracer.Timeseries {
			tracerPlan.TimeseriesPort = tracerPortLease.TimeseriesPort
		}
	}
	for _, node := range nodes {
		if node.Implementation != "dingo" {
			continue
		}
		config := map[string]any{
			"runMode": "serve", "network": "devnet", "networkMagic": 42,
			"bindAddr": "127.0.0.1", "relayPort": node.Port, "privatePort": 0,
			"socketPath":    filepath.Join(artifact, node.Name+".socket"),
			"databasePath":  filepath.Join(artifact, node.Name+"-state"),
			"cardanoConfig": filepath.Join(cardanoDir, "dingo-config.json"),
			"topology": filepath.Join(
				p.Directory,
				node.Name+"-topology.json",
			),
			"blockProducer": false, "validateHistorical": true,
			"tracing": nativeObservation, "tracingComplete": nativeObservation,
			"tracingStdout": nativeObservation,
			"metricsPort":   0, "healthPort": 0, "barkPort": 0,
		}
		if p.GoRuntimeSampling != nil {
			host, port, splitErr := net.SplitHostPort(
				p.GoRuntimeSampling.Address,
			)
			if splitErr != nil {
				return trial, splitErr
			}
			number, parseErr := strconv.ParseUint(port, 10, 16)
			if parseErr != nil {
				return trial, parseErr
			}
			config["metricsBindAddr"], config["metricsPort"] = host, number
		}
		if err = configureLiveActions(
			p.Actions,
			node.Name,
			artifact,
			config,
		); err != nil {
			return trial, err
		}
		configureLiveDingoPools(config, cardanoDir, node.Pools)
		configBytes, marshalErr := yaml.Marshal(config)
		if marshalErr != nil {
			return trial, marshalErr
		}
		if err = os.WriteFile(filepath.Join(p.Directory, node.Name+".yaml"), configBytes, 0o600); err != nil {
			return trial, err
		}
	}
	if len(p.Actions) != 0 && nodes.countImplementation("dingo") == 0 {
		return trial, errors.New("live lifecycle actions require a Dingo node")
	}
	genesis, err := shelley.NewShelleyGenesisFromFile(
		filepath.Join(cardanoDir, "shelley-genesis.json"),
	)
	if err != nil {
		return trial, err
	}
	conwayGenesis, err := conway.NewConwayGenesisFromFile(
		filepath.Join(cardanoDir, "conway-genesis.json"),
	)
	if err != nil {
		return trial, err
	}
	utxos, err := genesis.GenesisUtxos()
	if err != nil {
		return trial, err
	}
	wantDReps := uint64(0)
	wantUTxOKeys := uint64(1)
	if p.IOProfile != nil {
		wantDReps = p.IOProfile.Genesis.DReps
		wantUTxOKeys = p.IOProfile.Genesis.UTxOKeys
	}
	if err = verifyLiveGenesisPopulations(
		genesis,
		conwayGenesis,
		uint64(len(utxos)),
		producer.Pools,
		stakeDelegators,
		p.StuffedUTxO,
		wantUTxOKeys,
		wantDReps,
	); err != nil {
		return trial, err
	}
	if p.IOProfile != nil {
		if err = verifyLiveGenesisEconomics(
			genesis,
			p.IOProfile.Genesis,
		); err != nil {
			return trial, err
		}
	}
	var scriptPath string
	var generatorMode string
	var valueEvidence *experiment.ValueWorkloadEvidence
	var plutusEvidence *experiment.PlutusWorkloadEvidence
	if !idleProfile {
		address, readErr := os.ReadFile(
			filepath.Join(p.Directory, "faucet.addr"),
		)
		if readErr != nil {
			return trial, readErr
		}
		var input string
		var amount string
		for _, u := range utxos {
			if u.Output.Address().String() == strings.TrimSpace(string(address)) {
				input = fmt.Sprintf("%s#%d", u.Id.Id().String(), u.Id.Index())
				amount = u.Output.Amount().String()
			}
		}
		if input == "" {
			return trial, errors.New("generated benchmark faucet is not funded")
		}
		scriptPath = filepath.Join(p.Directory, "generator.json")
		generatorMode = "json"
		if p.IOProfile == nil || p.IOProfile.Plutus == nil {
			var lovelace json.Number = json.Number(amount)
			valueWorkload.FundingInput = input
			valueWorkload.FundingLovelace = amount
			valueWorkload.FundingWallet = "funds"
			valueWorkload.BenchmarkWallet = "benchmark-inputs"
			valueWorkload.DestinationWallet = "done"
			script, scriptErr := liveGeneratorScript(
				target,
				destinations,
				artifact,
				cardanoDir,
				input,
				lovelace,
				valueWorkload,
			)
			if scriptErr != nil {
				return trial, scriptErr
			}
			if err = writeJSON(scriptPath, script); err != nil {
				return trial, err
			}
			valueEvidence = &valueWorkload
		} else {
			generatorInput := p.IOProfile.Inputs["generator"]
			if generatorInput.Disposition != "artifact" {
				return trial, errors.New(
					"IO Plutus profile lacks a checksummed generator artifact",
				)
			}
			sourceScriptPath := generatorInput.Path
			scriptPath = filepath.Join(p.Directory, "generator-live.json")
			generatorMode = "json_highlevel"
			redeemerPath, redeemerErr := livePlutusRedeemerInput(p.IOProfile)
			if redeemerErr != nil {
				return trial, redeemerErr
			}
			setupSteps, setupErr := experiment.PlutusWorkloadSetupSteps(
				p.IOProfile.Plutus.TransactionCount,
				p.IOProfile.Plutus.InputsPerTx,
			)
			if setupErr != nil {
				return trial, setupErr
			}
			budget, budgetErr := experiment.ResolveIOProfilePlutusBudget(
				*p.IOProfile,
			)
			if budgetErr != nil {
				return trial, budgetErr
			}
			nodeConfig := filepath.Join(
				cardanoDir,
				target.Implementation+"-config.json",
			)
			if traceForwarding && target.Implementation == "reference" {
				nodeConfig = filepath.Join(
					cardanoDir,
					target.Name+"-reference-config.json",
				)
			}
			plutusEvidence = &experiment.PlutusWorkloadEvidence{
				SourceRevision:        p.IOProfile.SourceRevision,
				ProfileName:           p.IOProfile.Name,
				SourceGeneratorPath:   sourceScriptPath,
				SourceGeneratorSHA256: generatorInput.SHA256,
				Workload:              *p.IOProfile.Plutus,
				MinimumUTxOLovelace:   p.IOProfile.Generator.MinimumUTxOLovelace,
				AddTxSize:             p.IOProfile.Generator.AddTxSize,
				InitCooldownSeconds:   *p.InitCooldownSeconds,
				LocalNodeSocketPath: filepath.Join(
					artifact,
					target.Name+".socket",
				),
				NodeConfigFile: nodeConfig,
				SigningKey: filepath.Join(
					cardanoDir,
					"utxo-keys",
					"utxo1",
					"utxo.skey",
				),
				RedeemerPath: redeemerPath,
				ShelleyGenesisPath: filepath.Join(
					cardanoDir,
					"shelley-genesis.json",
				),
				AlonzoGenesisPath: filepath.Join(
					cardanoDir,
					"alonzo-genesis.json",
				),
				SetupSteps: setupSteps,
				Budget:     budget,
			}
			sourceRaw, readErr := os.ReadFile(sourceScriptPath)
			if readErr != nil {
				return trial, readErr
			}
			derived, renderErr := experiment.RenderPlutusWorkloadConfig(
				sourceRaw,
				*plutusEvidence,
				func() []experiment.GeneratorDestination {
					result := make(
						[]experiment.GeneratorDestination,
						len(destinations),
					)
					for i, destination := range destinations {
						result[i] = experiment.GeneratorDestination{
							Target: destination.Name,
							Endpoint: "127.0.0.1:" + strconv.Itoa(
								destination.Port,
							),
							ProfileName: destination.ProfileName,
						}
					}
					return result
				}(),
			)
			if renderErr != nil {
				return trial, renderErr
			}
			if err = os.WriteFile(scriptPath, derived, 0o600); err != nil {
				return trial, err
			}
			plutusEvidence.GeneratorScriptSHA256 = fmt.Sprintf(
				"%x",
				sha256.Sum256(derived),
			)
		}
	}
	inputs := make(map[string]string)
	if err = filepath.WalkDir(p.Directory, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		digest, err := experiment.FileSHA256(path)
		if err != nil {
			return err
		}
		inputs[path] = digest
		return nil
	}); err != nil {
		return trial, err
	}
	if err = mergeLiveInputDigests(inputs, externalInputs); err != nil {
		return trial, err
	}
	if !idleProfile {
		scriptRaw, readErr := os.ReadFile(scriptPath)
		if readErr != nil {
			return trial, readErr
		}
		if valueEvidence != nil {
			valueEvidence.GeneratorScriptSHA256 = inputs[scriptPath]
			if err = experiment.VerifyValueWorkloadScript(
				scriptRaw,
				*valueEvidence,
			); err != nil {
				return trial, err
			}
		}
		if plutusEvidence != nil {
			plutusEvidence.ShelleyGenesisSHA256 =
				inputs[plutusEvidence.ShelleyGenesisPath]
			plutusEvidence.AlonzoGenesisSHA256 =
				inputs[plutusEvidence.AlonzoGenesisPath]
		}
	}
	process := func(name string, binary liveBenchmarkBinary, args []string, state string) experiment.ProcessSpec {
		return experiment.ProcessSpec{
			Name:       name,
			Generation: 1,
			Executable: binary.Path,
			SHA256:     binary.SHA256,
			Arguments:  args,
			Directory:  p.Directory,
			Environment: []string{
				"PATH=/usr/local/bin:/bin",
				"HOME=" + p.Directory,
				"GOMAXPROCS=" + strconv.Itoa(p.Workers),
			},
			StateDirectory: state,
			InputFiles:     inputs,
		}
	}
	var generator *experiment.GeneratorPlan
	if !idleProfile {
		generatorProcess := process(
			"tx-generator",
			p.Generator,
			[]string{generatorMode, scriptPath},
			cardanoDir,
		)
		if traceForwarding {
			generatorProcess.Arguments = append(
				generatorProcess.Arguments,
				"--cardano-tracer",
				tracerSocket,
			)
		}
		generator = &experiment.GeneratorPlan{
			Process:  generatorProcess,
			Target:   target.Name,
			Endpoint: "127.0.0.1:" + strconv.Itoa(target.Port),
			Destinations: func() []experiment.GeneratorDestination {
				result := make(
					[]experiment.GeneratorDestination,
					len(destinations),
				)
				for i, destination := range destinations {
					result[i] = experiment.GeneratorDestination{
						Target: destination.Name,
						Endpoint: "127.0.0.1:" + strconv.Itoa(
							destination.Port,
						),
						ProfileName: destination.ProfileName,
					}
				}
				return result
			}(),
			DeclaredOffers: p.TransactionCount,
			MinimumPulls:   p.TransactionCount,
			ValueWorkload:  valueEvidence,
			PlutusWorkload: plutusEvidence,
			TracerSocket:   tracerSocket,
		}
	}
	workload := "reference"
	if idleProfile {
		workload = "idle"
	}
	trial = devnet.NetworkExperiment{
		Version:                   1,
		ID:                        "live-devnet",
		ArtifactDirectory:         artifact,
		NetworkMagic:              42,
		MeasurementNS:             p.MeasurementNS,
		ReadinessNS:               p.ReadinessNS,
		DrainNS:                   p.DrainNS,
		HostCachePolicy:           "uncontrolled",
		RequireUTC:                p.RequireUTC,
		ClockUncertaintyNS:        p.ClockUncertaintyNS,
		StabilityBlocks:           p.StabilityBlocks,
		BodyQueueCapacity:         4096,
		MinimumNewBlocks:          1,
		MinimumEpochTransitions:   p.MinimumEpochTransitions,
		Actions:                   p.Actions,
		Termination:               p.Termination,
		MinimumInitialUTxOEntries: uint64(len(utxos)),
		GeneratedStakeDelegators:  stakeDelegators,
		Workload:                  workload,
		IOProfile:                 p.IOProfile,
		IOAnalysis:                p.IOAnalysis,
		ReferenceTracer:           tracerPlan,
		Generator:                 generator,
	}
	if p.PrelaunchGenerator {
		trial.GeneratorPrelaunch = &devnet.GeneratorPrelaunch{
			SystemStart: start,
		}
		genesisPath := filepath.Join(cardanoDir, "shelley-genesis.json")
		trial.GeneratedGenesisBaseline = &devnet.GeneratedGenesisBaseline{
			Path:        genesisPath,
			SHA256:      inputs[genesisPath],
			UTxOEntries: uint64(len(utxos)),
		}
	}
	for _, node := range nodes {
		state := filepath.Join(artifact, node.Name+"-state")
		var nodeProcess experiment.ProcessSpec
		if node.Implementation == "dingo" {
			nodeProcess = process(
				node.Name,
				p.Dingo,
				[]string{
					"--config",
					filepath.Join(p.Directory, node.Name+".yaml"),
				},
				state,
			)
		} else {
			eventLog := filepath.Join(artifact, node.Name+".rts.eventlog")
			referenceConfig := filepath.Join(cardanoDir, "reference-config.json")
			if traceForwarding {
				referenceConfig = filepath.Join(
					cardanoDir,
					node.Name+"-reference-config.json",
				)
			}
			args := []string{
				"run", "--config", referenceConfig,
				"--topology", filepath.Join(p.Directory, node.Name+"-topology.json"),
				"--database-path", state,
				"--socket-path", filepath.Join(artifact, node.Name+".socket"),
				"--host-addr", "127.0.0.1", "--port", strconv.Itoa(node.Port),
				"+RTS", "-N" + strconv.Itoa(p.Workers), "-T", "-lg", "-ol" + eventLog, "-RTS",
			}
			if len(node.Pools) != 0 {
				pool := node.Pools[0]
				args = append(args,
					"--shelley-kes-key", filepath.Join(cardanoDir, "pools-keys", pool, "kes.skey"),
					"--shelley-vrf-key", filepath.Join(cardanoDir, "pools-keys", pool, "vrf.skey"),
					"--shelley-operational-certificate", filepath.Join(cardanoDir, "pools-keys", pool, "opcert.cert"),
				)
			}
			if traceForwarding {
				args = append(
					args,
					"--tracer-socket-path-connect",
					tracerSocket,
				)
				tracerPlan.ExpectedLogDirectories = append(
					tracerPlan.ExpectedLogDirectories,
					node.Name,
				)
			}
			nodeProcess = process(node.Name, p.Reference, args, state)
			nodeProcess.Environment = append(nodeProcess.Environment, "GHCRTS=")
			if traceForwarding {
				nodeProcess.Environment = append(
					nodeProcess.Environment,
					"TRACE_DISPATCHER_LOGGING_HOSTNAME="+node.Name,
				)
			}
		}
		experimentNode := devnet.ExperimentNode{
			Process:     nodeProcess,
			ProfileName: node.ProfileName,
			Mode:        "managed",
			Endpoint: devnet.NodeEndpoint{
				Name: node.Name, Address: "127.0.0.1:" + strconv.Itoa(node.Port),
				Role: node.Role, IsDingo: node.Implementation == "dingo",
				IsReference: node.Implementation == "reference",
			},
			NtC: filepath.Join(
				artifact,
				node.Name+".socket",
			), Eligible: node.Eligible,
			RequireNative: node.Eligible && node.Implementation == "dingo" &&
				nativeObservation,
			StatePolicy: "fresh",
		}
		if node.Eligible {
			experimentNode.MempoolSampling = p.MempoolSampling
		}
		if node.Implementation == "reference" {
			path := filepath.Join(cardanoDir, "reference-config.json")
			if traceForwarding {
				path = filepath.Join(
					cardanoDir,
					node.Name+"-reference-config.json",
				)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return trial, err
			}
			experimentNode.ReferenceEventLog = &experiment.ReferenceEventLog{
				Path: filepath.Join(artifact, node.Name+".rts.eventlog"),
			}
			experimentNode.ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{
				Path:            path,
				JSON:            raw,
				TraceForwarding: traceForwarding,
			}
		}
		if node.Implementation == "dingo" {
			experimentNode.GoRuntimeSampling = p.GoRuntimeSampling
		}
		if node.Eligible {
			outcome := expectedOutcomes[node.Name]
			experimentNode.Outcomes = &outcome
		}
		trial.Nodes = append(trial.Nodes, experimentNode)
	}
	if traceForwarding {
		if generator != nil {
			tracerPlan.ExpectedLogDirectories = append(
				tracerPlan.ExpectedLogDirectories,
				"TxGenerator",
			)
		}
		if err = devnet.BindManagedReferenceTracerPortLease(
			&trial,
			tracerPortLease,
		); err != nil {
			return trial, err
		}
	}
	if err = trial.Validate(); err != nil {
		return trial, err
	}
	if err = writeJSON(filepath.Join(p.Directory, "experiment.json"), trial); err != nil {
		return trial, err
	}
	return trial, nil
}

func writeLiveTracerConfiguration(
	path string,
	metricsHelp string,
	tracer experiment.IOProfileTracer,
	ekgPort uint16,
	prometheusPort uint16,
	timeseriesPort uint16,
) error {
	if ekgPort == 0 || prometheusPort == 0 || ekgPort == prometheusPort ||
		tracer.Timeseries != (timeseriesPort != 0) ||
		(timeseriesPort != 0 &&
			(timeseriesPort == ekgPort || timeseriesPort == prometheusPort)) {
		return errors.New("invalid live tracer endpoint declaration")
	}
	resourceFrequency := any(nil)
	if tracer.WithResources {
		resourceFrequency = 1000
	}
	configuration := map[string]any{
		"networkMagic": 42,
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
		"metricsHelp": metricsHelp, "resourceFreq": resourceFrequency,
	}
	if tracer.Timeseries {
		configuration["hasTimeseries"] = map[string]any{
			"epHost": "127.0.0.1", "epPort": timeseriesPort,
		}
	}
	raw, err := json.MarshalIndent(configuration, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o600)
}

func liveNodeConfiguration(
	configRaw []byte,
	implementation string,
	producer string,
	referenceSnapshots map[string]any,
	enableP2P bool,
	traceForwarding bool,
) (map[string]any, error) {
	var result map[string]any
	if err := json.Unmarshal(configRaw, &result); err != nil {
		return nil, err
	}
	mode := "PraosMode"
	if implementation == "dingo" && producer == "reference" {
		mode = "GenesisMode"
	}
	result["ConsensusMode"] = mode
	if implementation == "reference" {
		result["TxSubmissionInitDelay"] = 0
		result["TxSubmissionLogicVersion"] = "TxSubmissionLogicV1"
	}
	result["EnableP2P"] = enableP2P
	result["PeerSharing"] = false
	result["UseTraceDispatcher"] = true
	backends := []string{"Stdout MachineFormat"}
	if implementation == "reference" && traceForwarding {
		backends = append(backends, "EKGBackend", "Forwarder")
		result["TraceOptionResourceFrequency"] = 1000
		result["TraceOptionForwarder"] = map[string]any{"queueSize": 192}
	}
	result["TraceOptions"] = map[string]any{
		"": map[string]any{
			"backends": backends,
			"detail":   "DDetailed",
			"severity": "Info",
		},
	}
	traceOptions := result["TraceOptions"].(map[string]any)
	for _, namespace := range []string{
		"Forge.Loop.BlockContext", "Forge.Loop.LedgerState", "Forge.Loop.LedgerView",
		"Forge.Loop.ForgeTickedLedgerState", "Forge.Loop.ForgingMempoolSnapshot",
		"TxSubmission.TxInbound", "ChainSync.ServerHeader.Update",
	} {
		traceOptions[namespace] = map[string]any{"severity": "Debug"}
	}
	result["LedgerDB"] = map[string]any{"Backend": "V2InMemory"}
	if implementation == "reference" && referenceSnapshots != nil {
		result["LedgerDB"].(map[string]any)["Snapshots"] = referenceSnapshots
	}
	configured, ok := result["EnableP2P"].(bool)
	if !ok || configured != enableP2P {
		return nil, errors.New(
			"generated node configuration differs on EnableP2P",
		)
	}
	return result, nil
}

func TestLiveNodeConfigurationsBindEnableP2P(t *testing.T) {
	t.Parallel()
	configRaw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/config.json")
	require.NoError(t, err)
	for _, implementation := range []string{"dingo", "reference"} {
		for _, enableP2P := range []bool{true, false} {
			t.Run(
				fmt.Sprintf("%s/%t", implementation, enableP2P),
				func(t *testing.T) {
					t.Parallel()
					config, configErr := liveNodeConfiguration(
						configRaw,
						implementation,
						"dingo",
						nil,
						enableP2P,
						false,
					)
					require.NoError(t, configErr)
					require.Equal(t, enableP2P, config["EnableP2P"])
				},
			)
		}
	}
}

func TestLiveReferenceNodeConfigurationBindsForwarding(t *testing.T) {
	t.Parallel()
	configRaw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/config.json")
	require.NoError(t, err)
	config, err := liveNodeConfiguration(
		configRaw,
		"reference",
		"reference",
		nil,
		true,
		true,
	)
	require.NoError(t, err)
	root := config["TraceOptions"].(map[string]any)[""].(map[string]any)
	require.Equal(
		t,
		[]string{"Stdout MachineFormat", "EKGBackend", "Forwarder"},
		root["backends"],
	)
	require.Equal(t, 1000, config["TraceOptionResourceFrequency"])
	require.Equal(
		t,
		map[string]any{"queueSize": 192},
		config["TraceOptionForwarder"],
	)
}

func TestLiveTracerConfigurationBindsResolvedToggles(t *testing.T) {
	t.Parallel()
	for name, tracer := range map[string]experiment.IOProfileTracer{
		"plain":      {},
		"resources":  {WithResources: true},
		"timeseries": {Timeseries: true},
		"all":        {EKG: true, WithResources: true, Timeseries: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "tracer-config.json")
			timeseriesPort := uint16(0)
			if tracer.Timeseries {
				timeseriesPort = 4300
			}
			require.NoError(t, writeLiveTracerConfiguration(
				path,
				"/inputs/metrics-help.json",
				tracer,
				4100,
				4200,
				timeseriesPort,
			))
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var config map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &config))
			_, hasTimeseries := config["hasTimeseries"]
			require.Equal(t, tracer.Timeseries, hasTimeseries)
			require.JSONEq(
				t,
				`{"epHost":"127.0.0.1","epPort":4100}`,
				string(config["hasEKG"]),
			)
			require.JSONEq(
				t,
				`{"epHost":"127.0.0.1","epPort":4200}`,
				string(config["hasPrometheus"]),
			)
			if tracer.Timeseries {
				require.JSONEq(
					t,
					`{"epHost":"127.0.0.1","epPort":4300}`,
					string(config["hasTimeseries"]),
				)
			}
			if tracer.WithResources {
				require.JSONEq(t, "1000", string(config["resourceFreq"]))
			} else {
				require.JSONEq(t, "null", string(config["resourceFreq"]))
			}
		})
	}
}

func liveGeneratorScript(
	target liveBenchmarkNode,
	destinations []liveBenchmarkNode,
	artifact string,
	cardanoDir string,
	input string,
	lovelace json.Number,
	workload experiment.ValueWorkloadEvidence,
) ([]any, error) {
	if len(destinations) == 0 {
		return nil, errors.New("live generator lacks producer destinations")
	}
	benchmarkDestinations := make([]map[string]any, len(destinations))
	names := make(map[string]bool, len(destinations))
	ports := make(map[int]bool, len(destinations))
	for i, destination := range destinations {
		if destination.Name == "" || !destination.Eligible ||
			destination.Port <= 0 || names[destination.Name] || ports[destination.Port] {
			return nil, errors.New(
				"live generator destinations are missing, duplicate, or ambiguous",
			)
		}
		names[destination.Name] = true
		ports[destination.Port] = true
		benchmarkDestinations[i] = map[string]any{
			"addr": "127.0.0.1", "port": destination.Port,
		}
	}
	minimumInput, err := experiment.ValueWorkloadMinimumInput(
		workload.InputsPerTx,
		workload.OutputsPerTx,
		workload.MinimumUTxOLovelace,
		workload.FeeLovelace,
	)
	if err != nil {
		return nil, err
	}
	splitSteps, _, err := experiment.CompileValueWorkloadSplits(
		workload.RequiredFundingOutputs,
		minimumInput,
		workload.FeeLovelace,
	)
	if err != nil {
		return nil, err
	}
	funding, err := strconv.ParseUint(lovelace.String(), 10, 64)
	if err != nil {
		return nil, errors.New("invalid value workload funding amount")
	}
	seed := splitSteps[0]
	if seed.OutputLovelace >
		(^uint64(0)-workload.FeeLovelace)/seed.OutputsPerTx ||
		seed.OutputLovelace*seed.OutputsPerTx+workload.FeeLovelace > funding {
		return nil, errors.New(
			"value workload funding amount cannot cover its split plan",
		)
	}
	script := []any{
		map[string]any{"SetNetworkId": map[string]uint32{"Testnet": 42}},
		map[string]any{
			"SetSocketPath": filepath.Join(
				artifact,
				target.Name+".socket",
			),
		},
		map[string]any{
			"StartProtocol": []any{
				filepath.Join(cardanoDir, target.Implementation+"-config.json"),
				nil,
			},
		},
		map[string]any{
			"SetProtocolParameters": map[string]any{"QueryLocalNode": []any{}},
		},
		map[string]any{
			"ReadSigningKey": []any{
				"faucet",
				filepath.Join(cardanoDir, "utxo-keys", "utxo1", "utxo.skey"),
			},
		},
		map[string]any{"InitWallet": workload.FundingWallet},
		map[string]any{
			"AddFund": []any{
				"Conway", workload.FundingWallet, input, lovelace, "faucet",
			},
		},
	}
	source := workload.FundingWallet
	for index, step := range splitSteps {
		destination := workload.BenchmarkWallet
		if index != len(splitSteps)-1 {
			destination = fmt.Sprintf("split-%d", index+1)
		}
		script = append(script, map[string]any{"InitWallet": destination})
		var generator map[string]any
		if step.OutputLovelace != 0 {
			values := make([]uint64, step.OutputsPerTx)
			for valueIndex := range values {
				values[valueIndex] = step.OutputLovelace
			}
			generator = map[string]any{"Split": []any{
				source,
				map[string]any{"PayToAddr": []string{"faucet", destination}},
				map[string]any{"PayToAddr": []string{"faucet", source}},
				values,
			}}
		} else {
			generator = map[string]any{"Take": []any{
				step.Transactions,
				map[string]any{"Cycle": map[string]any{"SplitN": []any{
					source,
					map[string]any{"PayToAddr": []string{"faucet", destination}},
					step.OutputsPerTx,
				}}},
			}}
		}
		script = append(script, map[string]any{
			"Submit": []any{
				"Conway",
				"LocalSocket",
				map[string]any{
					"txParamFee":       workload.FeeLovelace,
					"txParamAddTxSize": workload.AddTxSize,
					"txParamTTL":       workload.TTL,
				},
				generator,
			},
		})
		if workload.InitCooldownSeconds > 0 {
			script = append(script, map[string]any{
				"Delay": workload.InitCooldownSeconds,
			})
		}
		source = destination
	}
	script = append(script, map[string]any{
		"LogMsg": experiment.ValueWorkloadSetupCompleteMessage,
	})
	script = append(script, map[string]any{
		"InitWallet": workload.DestinationWallet,
	})
	script = append(script,
		map[string]any{
			"Submit": []any{
				"Conway",
				map[string]any{
					"Benchmark": []any{
						benchmarkDestinations,
						workload.TransactionsPerSecond,
						workload.TransactionCount,
					},
				},
				map[string]any{
					"txParamFee":       workload.FeeLovelace,
					"txParamAddTxSize": workload.AddTxSize,
					"txParamTTL":       workload.TTL,
				},
				liveValueGenerator(workload),
			},
		},
		map[string]any{"WaitBenchmark": []any{}},
	)
	return script, nil
}

func livePlutusRedeemerInput(
	profile *experiment.IOProfileResolution,
) (string, error) {
	if profile == nil || profile.Plutus == nil {
		return "", errors.New("live Plutus workload lacks a resolved profile")
	}
	input, ok := profile.Inputs["plutus-redeemer"]
	if !ok || input.Disposition != "artifact" {
		return "", errors.New(
			"IO Plutus profile lacks its checksummed redeemer input",
		)
	}
	raw, err := os.ReadFile(input.Path)
	if err != nil {
		return "", err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err = decoder.Decode(&value); err != nil {
		return "", errors.New("IO Plutus redeemer input is invalid")
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return "", errors.New("IO Plutus redeemer input has trailing data")
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, profile.Plutus.Redeemer) {
		return "", errors.New(
			"IO Plutus redeemer input differs from the resolved profile",
		)
	}
	return input.Path, nil
}

func (p liveDevnetBenchmark) valueWorkloadParameters(
	names []string,
) (experiment.ValueWorkloadEvidence, map[string]devnet.OutcomeExpectation, error) {
	workload := experiment.ValueWorkloadEvidence{
		TransactionsPerSecond: p.TransactionsPerSecond,
		TransactionCount:      p.TransactionCount,
		InputsPerTx:           1,
		OutputsPerTx:          1,
		FeeLovelace:           2000000,
		MinimumUTxOLovelace:   p.MinimumUTxOLovelace,
		TTL:                   1000000,
	}
	if p.TransactionFeeLovelace != nil {
		workload.FeeLovelace = *p.TransactionFeeLovelace
	}
	if p.InputsPerTx != nil {
		workload.InputsPerTx = *p.InputsPerTx
	}
	if p.OutputsPerTx != nil {
		workload.OutputsPerTx = *p.OutputsPerTx
	}
	if p.AddTxSize != nil {
		workload.AddTxSize = *p.AddTxSize
	}
	if p.TransactionTTL != nil {
		workload.TTL = *p.TransactionTTL
	}
	if p.InitCooldownSeconds != nil {
		workload.InitCooldownSeconds = *p.InitCooldownSeconds
	}
	if workload.TransactionCount == 0 ||
		workload.TransactionCount > math.MaxInt ||
		workload.InputsPerTx == 0 || workload.InputsPerTx > math.MaxInt ||
		workload.OutputsPerTx == 0 || workload.OutputsPerTx > math.MaxInt ||
		workload.MinimumUTxOLovelace == 0 ||
		workload.AddTxSize > math.MaxInt ||
		math.IsNaN(workload.InitCooldownSeconds) ||
		math.IsInf(workload.InitCooldownSeconds, 0) ||
		workload.InitCooldownSeconds < 0 {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload requires positive bounded transaction/input/output counts, a positive minimum UTxO value, bounded padding and a non-negative finite startup delay",
		)
	}
	if workload.TransactionCount > ^uint64(0)/workload.InputsPerTx {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload funding population overflows",
		)
	}
	workload.RequiredFundingOutputs = workload.TransactionCount *
		workload.InputsPerTx
	minimumInput, err := experiment.ValueWorkloadMinimumInput(
		workload.InputsPerTx,
		workload.OutputsPerTx,
		workload.MinimumUTxOLovelace,
		workload.FeeLovelace,
	)
	if err != nil {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload minimum input: " + err.Error(),
		)
	}
	_, actualFunding, err := experiment.CompileValueWorkloadSplits(
		workload.RequiredFundingOutputs,
		minimumInput,
		workload.FeeLovelace,
	)
	if err != nil {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload funding split plan: " + err.Error(),
		)
	}
	workload.InitialFundingOutputs = actualFunding
	actualGeneratorOutcomes := p.Termination != nil &&
		p.Termination.BlockSynced != nil
	outcomes := p.ExpectedOutcomes
	if actualGeneratorOutcomes && outcomes != nil {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"block-target IO workload cannot declare static outcome counts",
		)
	}
	if outcomes == nil {
		outcomes = make(map[string]devnet.OutcomeExpectation, len(names))
		for _, name := range names {
			if actualGeneratorOutcomes {
				outcomes[name] = devnet.OutcomeExpectation{
					Population: devnet.OutcomePopulationActualGeneratorOffers,
				}
			} else {
				outcomes[name] = devnet.OutcomeExpectation{
					Confirmed:      p.TransactionCount,
					ConfirmedValid: p.TransactionCount,
				}
			}
		}
	}
	if len(outcomes) != len(names) {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload requires outcomes for every measured node",
		)
	}
	for _, name := range names {
		outcome, ok := outcomes[name]
		if !ok || outcome.ConfirmedValid > outcome.Confirmed {
			return experiment.ValueWorkloadEvidence{}, nil, errors.New(
				"live workload has missing or inconsistent node outcomes",
			)
		}
		if actualGeneratorOutcomes {
			if outcome.Population !=
				devnet.OutcomePopulationActualGeneratorOffers ||
				outcome.Confirmed != 0 || outcome.ConfirmedValid != 0 ||
				outcome.Rejected != 0 || outcome.Outstanding != 0 {
				return experiment.ValueWorkloadEvidence{}, nil, errors.New(
					"block-target IO workload outcomes must use the actual generator cohort",
				)
			}
			continue
		}
		if outcome.Population != "" {
			return experiment.ValueWorkloadEvidence{}, nil, errors.New(
				"fixed-window IO workload cannot use a runtime outcome population",
			)
		}
		remaining := p.TransactionCount
		for _, count := range []uint64{outcome.Confirmed, outcome.Rejected, outcome.Outstanding} {
			if count > remaining {
				return experiment.ValueWorkloadEvidence{}, nil, errors.New(
					"live workload outcomes exceed its distinct transaction cohort",
				)
			}
			remaining -= count
		}
		if remaining != 0 {
			return experiment.ValueWorkloadEvidence{}, nil, errors.New(
				"live workload outcomes do not partition its transaction cohort",
			)
		}
	}
	return workload, outcomes, nil
}

func configureLiveActions(
	actions []devnet.NetworkAction,
	node string,
	artifact string,
	config map[string]any,
) error {
	var endpoint string
	for _, action := range actions {
		if action.Node != node {
			continue
		}
		u, err := url.Parse(action.BarkURL)
		if err != nil {
			return err
		}
		ip := net.ParseIP(u.Hostname())
		port, portErr := strconv.ParseUint(u.Port(), 10, 16)
		if u.Scheme != "http" || u.User != nil ||
			ip == nil || !ip.IsLoopback() || portErr != nil || port == 0 ||
			(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" ||
			(endpoint != "" && endpoint != u.Host) {
			return errors.New(
				"live actions require one explicit owned Dingo loopback Bark endpoint",
			)
		}
		endpoint = u.Host
		config["barkHost"], config["barkPort"] = u.Hostname(), port
		switch action.Kind {
		case "snapshot":
			directory := filepath.Join(artifact, "snapshots")
			if action.SnapshotDirectory != directory {
				return errors.New(
					"live snapshots require their trial's snapshot directory",
				)
			}
			config["databaseLifecycle"] = map[string]any{
				"snapshotDir": directory,
			}
		case "restart":
			config["barkLifecycleEnabled"] = true
		case "restore":
		default:
			return errors.New("unsupported live lifecycle action")
		}
	}
	return nil
}

func livePeerTopology(ports ...int) map[string]any {
	accessPoints := make([]map[string]any, 0, len(ports))
	for _, port := range ports {
		accessPoints = append(accessPoints, map[string]any{
			"address": "127.0.0.1", "port": port,
		})
	}
	return map[string]any{
		"localRoots": []map[string]any{{
			"accessPoints": accessPoints,
			"advertise":    false,
			"trustable":    true,
			"valency":      len(ports),
		}},
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
}

func liveIOPeerTopology(ports ...int) map[string]any {
	roots := make([]map[string]any, 0, len(ports))
	for _, port := range ports {
		roots = append(roots, map[string]any{
			"accessPoints": []map[string]any{{
				"address": "127.0.0.1", "port": port,
			}},
			"advertise": false,
			"trustable": true,
			"valency":   1,
		})
	}
	return map[string]any{
		"localRoots":         roots,
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
}

func liveValueGenerator(
	workload experiment.ValueWorkloadEvidence,
) map[string]any {
	var padding any
	if workload.AddTxSize > 0 {
		padding = workload.AddTxSize
	}
	return map[string]any{
		"Take": []any{workload.TransactionCount, map[string]any{
			"Cycle": map[string]any{"NtoM": []any{
				workload.BenchmarkWallet,
				map[string]any{
					"PayToAddr": []string{"faucet", workload.DestinationWallet},
				},
				workload.InputsPerTx, workload.OutputsPerTx, padding, nil,
			}},
		}},
	}
}

func generateReferenceDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
	producer liveProducerProfile,
	start time.Time,
	stakeDelegators uint64,
	plutusProtocol *experiment.PlutusProtocolConfiguration,
) (resultErr error) {
	specification, err := liveShelleyGenesisSpecification(
		p.ActiveSlotsCoefficient,
		p.IOProfile,
		plutusProtocol,
	)
	if err != nil {
		return err
	}
	specPath := filepath.Join(p.Directory, "shelley-spec.json")
	if err = os.WriteFile(specPath, specification, 0o600); err != nil {
		return err
	}
	digest, err := experiment.FileSHA256(specPath)
	if err != nil {
		return err
	}
	directory := filepath.Join(p.Directory, "preparation")
	if err = os.Mkdir(directory, 0o700); err != nil {
		return err
	}
	journal, file, err := experiment.OpenJournal(
		filepath.Join(directory, "execution.jsonl"),
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, journal.Finish(resultErr), file.Sync(), file.Close()) }()
	command := func(name string, args []string, inputs map[string]string) (resultErr error) {
		spec := experiment.ProcessSpec{
			Name:           name,
			Generation:     1,
			Executable:     p.CLI.Path,
			SHA256:         p.CLI.SHA256,
			Arguments:      args,
			Directory:      p.Directory,
			StateDirectory: p.Directory,
			Environment: []string{
				"PATH=/usr/local/bin:/bin",
				"HOME=" + p.Directory,
			},
			InputFiles: inputs,
		}
		commandCtx, cancelCommand := context.WithTimeout(
			ctx,
			time.Duration(p.ReadinessNS),
		)
		defer cancelCommand()
		child, err := experiment.StartCommand(
			commandCtx,
			spec,
			directory,
			journal,
			nil,
		)
		if err != nil {
			return err
		}
		defer func() {
			stop, cancel := context.WithTimeout(
				context.WithoutCancel(ctx),
				10*time.Second,
			)
			defer cancel()
			resultErr = errors.Join(resultErr, child.Stop(stop))
		}()
		return child.Wait(commandCtx)
	}
	args := referenceGenesisArguments(
		p,
		producer,
		start,
		specPath,
		stakeDelegators,
	)
	if err = command(
		"network-genesis",
		args,
		map[string]string{specPath: digest},
	); err != nil {
		return err
	}
	if plutusProtocol != nil {
		cardanoDir := filepath.Join(p.Directory, "cardano")
		if err = experiment.ApplyPlutusProtocolGenesis(
			filepath.Join(cardanoDir, "shelley-genesis.json"),
			filepath.Join(cardanoDir, "alonzo-genesis.json"),
			*plutusProtocol,
		); err != nil {
			return err
		}
	}
	key := filepath.Join(
		p.Directory,
		"cardano",
		"utxo-keys",
		"utxo1",
		"utxo.vkey",
	)
	keyDigest, err := experiment.FileSHA256(key)
	if err != nil {
		return err
	}
	return command(
		"faucet-address",
		[]string{
			"address",
			"build",
			"--payment-verification-key-file",
			key,
			"--testnet-magic",
			"42",
			"--out-file",
			filepath.Join(p.Directory, "faucet.addr"),
		},
		map[string]string{key: keyDigest},
	)
}

func (p liveDevnetBenchmark) resolvedStakeDelegators(
	producer liveProducerProfile,
) (uint64, error) {
	if producer.Pools <= 0 {
		return 0, errors.New("stake delegators require a positive pool count")
	}
	if p.StakeDelegators == nil {
		return uint64(producer.Pools), nil
	}
	if *p.StakeDelegators == 0 || *p.StakeDelegators > math.MaxInt64 {
		return 0, errors.New(
			"stake_delegators must be positive and fit the reference CLI integer input",
		)
	}
	return *p.StakeDelegators, nil
}

func referenceGenesisArguments(
	p liveDevnetBenchmark,
	producer liveProducerProfile,
	start time.Time,
	specPath string,
	stakeDelegators uint64,
) []string {
	stakeDelegatorsFlag := "--stake-delegators"
	genesisKeys := uint64(1)
	utxoKeys := uint64(1)
	totalSupply := uint64(45_000_000_000_000_000)
	delegatedSupply := uint64(22_500_000_000_000_000)
	if p.IOProfile != nil {
		stakeDelegatorsFlag = "--transient-stake-delegators"
		genesisKeys = p.IOProfile.Genesis.GenesisKeys
		utxoKeys = p.IOProfile.Genesis.UTxOKeys
		totalSupply = p.IOProfile.Genesis.TotalSupply
		delegatedSupply = p.IOProfile.Genesis.DelegatedSupply
	}
	args := []string{
		"latest", "genesis", "create-testnet-data",
		"--spec-shelley", specPath,
		"--genesis-keys", strconv.FormatUint(genesisKeys, 10),
		"--pools", strconv.Itoa(producer.Pools),
		stakeDelegatorsFlag, strconv.FormatUint(stakeDelegators, 10),
		"--stuffed-utxo", strconv.FormatUint(p.StuffedUTxO, 10),
		"--utxo-keys", strconv.FormatUint(utxoKeys, 10),
		"--total-supply", strconv.FormatUint(totalSupply, 10),
		"--delegated-supply", strconv.FormatUint(delegatedSupply, 10),
		"--testnet-magic", "42",
		"--start-time", start.Format(time.RFC3339Nano),
		"--out-dir", filepath.Join(p.Directory, "cardano"),
	}
	if p.IOProfile != nil {
		args = append(
			args,
			"--transient-drep-keys",
			strconv.FormatUint(p.IOProfile.Genesis.DReps, 10),
		)
	}
	return args
}

func verifyLiveGenesisPopulations(
	genesis shelley.ShelleyGenesis,
	conwayGenesis conway.ConwayGenesis,
	gotUTxOs uint64,
	wantPools int,
	wantStakeDelegators uint64,
	wantStuffedUTxOs uint64,
	wantUTxOKeys uint64,
	wantDReps uint64,
) error {
	if wantStuffedUTxOs > math.MaxUint64-wantStakeDelegators ||
		wantUTxOKeys > math.MaxUint64-wantStuffedUTxOs-wantStakeDelegators {
		return errors.New("declared genesis UTxO population overflows")
	}
	wantUTxOs := wantStuffedUTxOs + wantStakeDelegators + wantUTxOKeys
	if gotUTxOs != wantUTxOs {
		return fmt.Errorf(
			"generated genesis materialized %d UTxOs, want %d",
			gotUTxOs,
			wantUTxOs,
		)
	}
	pools, delegated, err := genesis.InitialPools()
	if err != nil {
		return fmt.Errorf("materializing generated genesis stake: %w", err)
	}
	if len(pools) != wantPools {
		return fmt.Errorf(
			"generated genesis materialized %d pools, want %d",
			len(pools),
			wantPools,
		)
	}
	var gotStakeDelegators uint64
	for pool, credentials := range delegated {
		if _, ok := pools[pool]; !ok {
			return fmt.Errorf(
				"generated genesis delegates stake to unknown pool %s",
				pool,
			)
		}
		if uint64(len(credentials)) > math.MaxUint64-gotStakeDelegators {
			return errors.New("generated genesis stake population overflows")
		}
		gotStakeDelegators += uint64(len(credentials))
	}
	if gotStakeDelegators != wantStakeDelegators {
		return fmt.Errorf(
			"generated genesis materialized %d stake delegators, want %d",
			gotStakeDelegators,
			wantStakeDelegators,
		)
	}
	if uint64(len(conwayGenesis.InitialDReps)) != wantDReps {
		return fmt.Errorf(
			"generated genesis materialized %d DReps, want %d",
			len(conwayGenesis.InitialDReps),
			wantDReps,
		)
	}
	wantVoteDelegations := uint64(0)
	if wantDReps != 0 {
		wantVoteDelegations = wantStakeDelegators
	}
	if uint64(len(conwayGenesis.Delegs)) != wantVoteDelegations {
		return fmt.Errorf(
			"generated genesis materialized %d DRep delegations, want %d",
			len(conwayGenesis.Delegs),
			wantVoteDelegations,
		)
	}
	dreps := make(map[string]struct{}, len(conwayGenesis.InitialDReps))
	for credential := range conwayGenesis.InitialDReps {
		if credential == nil ||
			credential.CredType != common.CredentialTypeAddrKeyHash {
			return errors.New(
				"generated genesis contains a non-key DRep credential",
			)
		}
		key := hex.EncodeToString(credential.Credential[:])
		if _, exists := dreps[key]; exists {
			return errors.New(
				"generated genesis contains a duplicate DRep credential",
			)
		}
		dreps[key] = struct{}{}
	}
	delegators := make(map[string]struct{}, len(conwayGenesis.Delegs))
	for credential, delegatee := range conwayGenesis.Delegs {
		if credential == nil ||
			credential.CredType != common.CredentialTypeAddrKeyHash {
			return errors.New(
				"generated genesis contains a non-key DRep delegator",
			)
		}
		delegator := hex.EncodeToString(credential.Credential[:])
		if _, ok := genesis.Staking.Stake[delegator]; !ok {
			return fmt.Errorf(
				"generated genesis gives unknown stake credential %s a DRep delegation",
				delegator,
			)
		}
		if _, exists := delegators[delegator]; exists {
			return errors.New(
				"generated genesis contains a duplicate DRep delegator",
			)
		}
		delegators[delegator] = struct{}{}
		if delegatee.Type != conway.ConwayGenesisDelegateeTypeVote ||
			delegatee.DRep.Type != common.DrepTypeAddrKeyHash {
			return errors.New(
				"generated genesis contains a non-key or non-vote DRep delegation",
			)
		}
		if _, ok := dreps[hex.EncodeToString(delegatee.DRep.Credential)]; !ok {
			return fmt.Errorf(
				"generated genesis delegates stake credential %s to an unknown DRep",
				delegator,
			)
		}
	}
	if wantDReps != 0 {
		for credential := range genesis.Staking.Stake {
			if _, ok := delegators[credential]; !ok {
				return fmt.Errorf(
					"generated stake credential %s lacks a DRep delegation",
					credential,
				)
			}
		}
	}
	return nil
}

func verifyLiveGenesisEconomics(
	genesis shelley.ShelleyGenesis,
	want experiment.IOProfileGenesis,
) error {
	if genesis.MaxLovelaceSupply != want.TotalSupply {
		return fmt.Errorf(
			"generated genesis total supply is %d, want %d",
			genesis.MaxLovelaceSupply,
			want.TotalSupply,
		)
	}
	if uint64(len(genesis.GenDelegs)) != want.GenesisKeys {
		return fmt.Errorf(
			"generated genesis materialized %d genesis keys, want %d",
			len(genesis.GenDelegs),
			want.GenesisKeys,
		)
	}
	poolBalances := make(map[string]uint64, len(genesis.Staking.Pools))
	var total, delegated, funds uint64
	for encoded, amount := range genesis.InitialFunds {
		if amount > math.MaxUint64-total {
			return errors.New("generated genesis initial funds overflow")
		}
		total += amount
		raw, err := hex.DecodeString(encoded)
		if err != nil {
			return fmt.Errorf("decoding generated genesis address: %w", err)
		}
		address, err := common.NewAddressFromBytes(raw)
		if err != nil {
			return fmt.Errorf("decoding generated genesis address: %w", err)
		}
		credential, ok := address.StakeCredential()
		if !ok {
			if amount > math.MaxUint64-funds {
				return errors.New("generated genesis funds balance overflows")
			}
			funds += amount
			continue
		}
		if credential.CredType != common.CredentialTypeAddrKeyHash {
			return errors.New(
				"generated genesis contains a non-key stake credential",
			)
		}
		stake := hex.EncodeToString(credential.Credential[:])
		pool, ok := genesis.Staking.Stake[stake]
		if !ok {
			return fmt.Errorf(
				"generated genesis funds unknown stake credential %s",
				stake,
			)
		}
		if amount > math.MaxUint64-delegated ||
			amount > math.MaxUint64-poolBalances[pool] {
			return errors.New("generated genesis delegated balance overflows")
		}
		delegated += amount
		poolBalances[pool] += amount
	}
	if total != want.TotalSupply || delegated != want.DelegatedSupply ||
		funds != want.FundsBalance {
		return fmt.Errorf(
			"generated genesis balances are total=%d delegated=%d funds=%d, want total=%d delegated=%d funds=%d",
			total,
			delegated,
			funds,
			want.TotalSupply,
			want.DelegatedSupply,
			want.FundsBalance,
		)
	}
	if len(poolBalances) != len(genesis.Staking.Pools) {
		return errors.New("generated genesis lacks a funded initial pool")
	}
	for pool := range genesis.Staking.Pools {
		if poolBalances[pool] != want.PerPoolBalance {
			return fmt.Errorf(
				"generated genesis pool %s has balance %d, want %d",
				pool,
				poolBalances[pool],
				want.PerPoolBalance,
			)
		}
	}
	return nil
}

func liveShelleyGenesisSpecification(
	coefficient *float64,
	profile *experiment.IOProfileResolution,
	plutusProtocol *experiment.PlutusProtocolConfiguration,
) ([]byte, error) {
	specification, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
	)
	if err != nil {
		return nil, err
	}
	if coefficient == nil && profile == nil && plutusProtocol == nil {
		return specification, nil
	}
	if coefficient == nil || math.IsNaN(*coefficient) ||
		math.IsInf(*coefficient, 0) || *coefficient <= 0 ||
		*coefficient > 1 {
		return nil, errors.New(
			"active slot coefficient must be finite and within (0,1]",
		)
	}
	// Preserve integer tokens in the rest of the genesis specification.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(specification, &fields); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(*coefficient)
	if err != nil {
		return nil, err
	}
	fields["activeSlotsCoeff"] = raw
	if profile != nil {
		geometry := profile.Genesis
		fields["slotLength"] = json.RawMessage(
			formatExactSeconds(geometry.SlotDurationNS),
		)
		fields["epochLength"] = json.RawMessage(
			strconv.FormatUint(geometry.EpochLength, 10),
		)
		fields["securityParam"] = json.RawMessage(
			strconv.FormatUint(geometry.SecurityParameter, 10),
		)
	}
	if plutusProtocol != nil {
		var protocolParams map[string]json.RawMessage
		if err := json.Unmarshal(fields["protocolParams"], &protocolParams); err != nil {
			return nil, err
		}
		version, err := json.Marshal(map[string]uint64{
			"major": plutusProtocol.Expectation.ProtocolVersionMajor,
			"minor": plutusProtocol.Expectation.ProtocolVersionMinor,
		})
		if err != nil {
			return nil, err
		}
		protocolParams["protocolVersion"] = version
		fields["protocolParams"], err = json.Marshal(protocolParams)
		if err != nil {
			return nil, err
		}
	}
	return json.MarshalIndent(fields, "", "  ")
}

func (p liveDevnetBenchmark) applyIOProfile() (liveDevnetBenchmark, error) {
	if p.IOProfile == nil {
		return p, nil
	}
	profile := p.IOProfile
	if len(profile.Workloads) != 0 {
		return p, errors.New(
			"IO profile auxiliary workloads require a managed workload process",
		)
	}
	if err := profile.ReferenceNode.ValidateDingoComparison(); err != nil {
		return p, err
	}
	if profile.Plutus != nil {
		if !slices.Contains([]string{
			"LimitSaturationLoop",
			"LimitTxPerBlock_8",
			"LimitTxPerBlock_4",
		}, profile.Plutus.Type) || profile.Plutus.Script == "" ||
			len(profile.Plutus.Redeemer) == 0 ||
			profile.Plutus.InputsPerTx != 1 {
			return p, errors.New(
				"IO Plutus profile has an unsupported high-level generator shape",
			)
		}
	}
	usesGenerator := profile.Scenario != "idle"
	if profile.Scenario != "" && profile.Scenario != "fixed-loaded" &&
		profile.Scenario != "idle" {
		return p, errors.New(
			"IO profile scenario is unsupported by the live preparer",
		)
	}
	if !usesGenerator {
		if profile.Generator != (experiment.IOProfileGenerator{}) ||
			p.GeneratorTarget != "" || p.TransactionCount != 0 ||
			p.TransactionsPerSecond != 0 || p.TransactionFeeLovelace != nil ||
			p.MinimumUTxOLovelace != 0 || p.InputsPerTx != nil ||
			p.OutputsPerTx != nil || p.AddTxSize != nil ||
			p.TransactionTTL != nil || p.InitCooldownSeconds != nil ||
			p.ExpectedOutcomes != nil || p.PrelaunchGenerator {
			return p, errors.New(
				"idle IO profile cannot declare a generator workload",
			)
		}
	}
	generator := profile.Generator
	if usesGenerator && (generator.TransactionCount == 0 ||
		generator.TransactionCount > math.MaxInt ||
		generator.InputsPerTx == 0 ||
		generator.InputsPerTx > math.MaxInt ||
		generator.OutputsPerTx == 0 ||
		generator.OutputsPerTx > math.MaxInt ||
		generator.FeeLovelace == 0 ||
		generator.MinimumUTxOLovelace == 0 ||
		generator.AddTxSize > math.MaxInt ||
		generator.TTL == 0) {
		return p, errors.New(
			"IO profile generator workload cannot be executed by the managed generator",
		)
	}
	if usesGenerator {
		rate, ok := new(big.Rat).SetString(generator.TransactionsPerSecond)
		if !ok || rate.Sign() <= 0 {
			return p, errors.New("IO profile generator rate is invalid")
		}
		rateValue, _ := rate.Float64()
		rateText := strconv.FormatFloat(rateValue, 'g', -1, 64)
		rateRoundTrip, ok := new(big.Rat).SetString(rateText)
		if !ok || rateRoundTrip.Cmp(rate) != 0 {
			return p, errors.New(
				"IO profile generator rate cannot be represented by the live value generator",
			)
		}
		if p.TransactionsPerSecond != 0 {
			declared, valid := new(big.Rat).SetString(strconv.FormatFloat(
				p.TransactionsPerSecond,
				'g',
				-1,
				64,
			))
			if !valid || declared.Cmp(rate) != 0 {
				return p, errors.New(
					"live generator rate differs from the IO profile",
				)
			}
		}
		if p.TransactionCount != 0 &&
			p.TransactionCount != generator.TransactionCount {
			return p, errors.New(
				"live generator transaction count differs from the IO profile",
			)
		}
		if p.TransactionFeeLovelace != nil &&
			*p.TransactionFeeLovelace != generator.FeeLovelace {
			return p, errors.New(
				"live generator transaction fee differs from the IO profile",
			)
		}
		if p.MinimumUTxOLovelace != 0 &&
			p.MinimumUTxOLovelace != generator.MinimumUTxOLovelace {
			return p, errors.New(
				"live generator minimum UTxO differs from the IO profile",
			)
		}
		if p.InputsPerTx != nil && *p.InputsPerTx != generator.InputsPerTx {
			return p, errors.New(
				"live generator input count differs from the IO profile",
			)
		}
		if p.OutputsPerTx != nil && *p.OutputsPerTx != generator.OutputsPerTx {
			return p, errors.New(
				"live generator output count differs from the IO profile",
			)
		}
		if p.AddTxSize != nil && *p.AddTxSize != generator.AddTxSize {
			return p, errors.New(
				"live generator transaction padding differs from the IO profile",
			)
		}
		if p.TransactionTTL != nil && *p.TransactionTTL != generator.TTL {
			return p, errors.New(
				"live generator transaction TTL differs from the IO profile",
			)
		}
		p.TransactionsPerSecond = rateValue
		p.TransactionCount = generator.TransactionCount
		p.TransactionFeeLovelace = &generator.FeeLovelace
		p.MinimumUTxOLovelace = generator.MinimumUTxOLovelace
		p.InputsPerTx = &generator.InputsPerTx
		p.OutputsPerTx = &generator.OutputsPerTx
		p.AddTxSize = &generator.AddTxSize
		p.TransactionTTL = &generator.TTL
	}
	if profile.Genesis.SlotDurationNS <= 0 ||
		profile.Genesis.EpochLength == 0 ||
		profile.Genesis.SecurityParameter == 0 ||
		profile.Genesis.FutureOffsetNS < 0 ||
		profile.Genesis.StakeDelegators == 0 ||
		profile.Genesis.StakeDelegators > math.MaxInt64 ||
		profile.Genesis.DReps > math.MaxInt64 ||
		(usesGenerator && (profile.Lifecycle.GeneratorEpochs == 0 ||
			profile.Lifecycle.GeneratorDurationNS <= 0)) ||
		profile.Lifecycle.InitCooldownNS < 0 {
		return p, errors.New(
			"IO profile geometry or lifecycle cannot be executed by the live preparer",
		)
	}
	termination, err := profile.ChainTermination()
	if err != nil {
		return p, err
	}
	if termination != nil && termination.BlockSynced != nil {
		if profile.Genesis.FutureOffsetNS <= 0 {
			return p, errors.New(
				"IO profile block shutdown requires a positive generator prelaunch interval",
			)
		}
		p.PrelaunchGenerator = true
	}
	if termination != nil && termination.SlotSynced != nil &&
		profile.Lifecycle.ShutdownTimeNS != nil &&
		*profile.Lifecycle.ShutdownTimeNS == profile.Lifecycle.GeneratorDurationNS {
		if profile.Genesis.FutureOffsetNS <= 0 {
			return p, errors.New(
				"IO profile equal slot shutdown requires a positive generator prelaunch interval",
			)
		}
		p.PrelaunchGenerator = true
	}
	p.Termination = termination
	if len(profile.NodeSettings) != 0 {
		snapshotPolicy, err := profile.SnapshotPolicy()
		if err != nil {
			return p, err
		}
		switch snapshotPolicy.Mode {
		case experiment.IOProfileSnapshotsScheduled:
			resolved := liveReferenceSnapshotPolicy{
				IntervalSlots: snapshotPolicy.IntervalSlots,
				OffsetSlots:   snapshotPolicy.OffsetSlots,
				Keep:          snapshotPolicy.Retention,
			}
			if p.ReferenceSnapshots != nil &&
				*p.ReferenceSnapshots != resolved {
				return p, errors.New(
					"live reference snapshot policy differs from the IO profile",
				)
			}
			p.ReferenceSnapshots = &resolved
		case experiment.IOProfileSnapshotsDisabled:
			if p.ReferenceSnapshots != nil {
				return p, errors.New(
					"disabled IO snapshot policy cannot configure reference writes",
				)
			}
		default:
			return p, errors.New("unsupported IO snapshot policy")
		}
	}
	coefficient, ok := new(big.Rat).SetString(
		profile.Genesis.ActiveSlotsCoefficient,
	)
	if !ok || coefficient.Sign() <= 0 ||
		coefficient.Cmp(big.NewRat(1, 1)) > 0 {
		return p, errors.New(
			"IO profile has an invalid active slot coefficient",
		)
	}
	coefficientValue, _ := coefficient.Float64()
	coefficientText := strconv.FormatFloat(
		coefficientValue,
		'g',
		-1,
		64,
	)
	converted, ok := new(big.Rat).SetString(coefficientText)
	if !ok || converted.Cmp(coefficient) != 0 {
		return p, errors.New(
			"IO profile active slot coefficient cannot be represented by the live preparer",
		)
	}
	if p.ActiveSlotsCoefficient != nil {
		declared, valid := new(big.Rat).SetString(strconv.FormatFloat(
			*p.ActiveSlotsCoefficient,
			'g',
			-1,
			64,
		))
		if !valid || declared.Cmp(coefficient) != 0 {
			return p, errors.New(
				"live active slot coefficient differs from the IO profile",
			)
		}
	}
	p.ActiveSlotsCoefficient = &coefficientValue
	measurementNS := profile.MeasurementNS
	if measurementNS == 0 && profile.Scenario == "" {
		measurementNS = profile.Lifecycle.GeneratorDurationNS
	}
	if measurementNS <= 0 || p.MeasurementNS != 0 &&
		p.MeasurementNS != measurementNS {
		return p, errors.New(
			"live measurement duration differs from the IO profile",
		)
	}
	p.MeasurementNS = measurementNS
	if p.StuffedUTxO != 0 && p.StuffedUTxO != profile.Genesis.UTxO {
		return p, errors.New("live UTxO population differs from the IO profile")
	}
	p.StuffedUTxO = profile.Genesis.UTxO
	if p.StakeDelegators != nil &&
		*p.StakeDelegators != profile.Genesis.StakeDelegators {
		return p, errors.New(
			"live stake-delegator population differs from the IO profile",
		)
	}
	p.StakeDelegators = &profile.Genesis.StakeDelegators
	if !usesGenerator {
		return p, nil
	}
	cooldown := float64(profile.Lifecycle.InitCooldownNS) / float64(time.Second)
	if math.IsNaN(cooldown) || math.IsInf(cooldown, 0) ||
		int64(math.Round(cooldown*float64(time.Second))) !=
			profile.Lifecycle.InitCooldownNS {
		return p, errors.New(
			"IO profile cooldown cannot be represented by the live generator",
		)
	}
	if p.InitCooldownSeconds != nil {
		if math.IsNaN(*p.InitCooldownSeconds) ||
			math.IsInf(*p.InitCooldownSeconds, 0) ||
			*p.InitCooldownSeconds < 0 {
			return p, errors.New("live generator cooldown is invalid")
		}
		declaredNS := int64(math.Round(
			*p.InitCooldownSeconds * float64(time.Second),
		))
		if declaredNS != profile.Lifecycle.InitCooldownNS {
			return p, errors.New(
				"live generator cooldown differs from the IO profile",
			)
		}
	}
	p.InitCooldownSeconds = &cooldown
	return p, nil
}

func (p liveDevnetBenchmark) genesisStart(now time.Time) time.Time {
	offset := devnetGenesisLeadTime
	if p.IOProfile != nil {
		offset = time.Duration(p.IOProfile.Genesis.FutureOffsetNS)
	}
	return now.UTC().Truncate(time.Second).Add(offset)
}

func formatExactSeconds(nanoseconds int64) string {
	whole := nanoseconds / int64(time.Second)
	fraction := nanoseconds % int64(time.Second)
	if fraction == 0 {
		return strconv.FormatInt(whole, 10)
	}
	return strings.TrimRight(
		fmt.Sprintf("%d.%09d", whole, fraction),
		"0",
	)
}

type liveProducerProfile struct {
	Pools         int
	DingoPool     string
	ReferencePool string
}

func liveProducerConfiguration(selection string) (liveProducerProfile, error) {
	switch selection {
	case "dingo":
		return liveProducerProfile{Pools: 1, DingoPool: "pool1"}, nil
	case "reference":
		return liveProducerProfile{Pools: 1, ReferencePool: "pool1"}, nil
	case "both":
		return liveProducerProfile{
			Pools:         2,
			DingoPool:     "pool1",
			ReferencePool: "pool2",
		}, nil
	default:
		return liveProducerProfile{}, errors.New(
			"live trial requires an explicit dingo, reference or both producer selection",
		)
	}
}
