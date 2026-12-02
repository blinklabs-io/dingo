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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/benchci"
	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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
}

type liveMeasuredCluster struct {
	Implementation string `json:"implementation"`
	Nodes          int    `json:"nodes"`
}

type liveBenchmarkNode struct {
	Name           string
	Implementation string
	Role           string
	Pool           string
	Port           int
	Eligible       bool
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

func resolveLiveBenchmarkNodes(
	cluster *liveMeasuredCluster,
	producer liveProducerProfile,
) (liveBenchmarkNodes, error) {
	if cluster == nil {
		return []liveBenchmarkNode{
			{
				Name: "dingo", Implementation: "dingo", Role: liveRole(producer.DingoPool),
				Pool: producer.DingoPool, Port: 5101, Eligible: true,
			},
			{
				Name: "reference", Implementation: "reference", Role: liveRole(producer.ReferencePool),
				Pool: producer.ReferencePool, Port: 5102, Eligible: true,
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
		nodePool := ""
		if i == 0 {
			nodePool = pool
		}
		nodes = append(nodes, liveBenchmarkNode{
			Name: name, Implementation: cluster.Implementation,
			Role: liveRole(nodePool), Pool: nodePool,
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
) error {
	if profile == nil {
		return nil
	}
	topology := profile.Topology
	if err := topology.Validate(); err != nil {
		return err
	}
	if len(topology.Locations) != 1 || topology.Locations[0] != "loopback" ||
		topology.Kind != "uni-circle" || topology.Hosts != 1 ||
		topology.BFTHosts != 0 || topology.PoolHosts != 1 ||
		topology.SingularHosts != 1 || topology.DenseHosts != 0 ||
		topology.DensePoolDensity != 1 || topology.Pools != 1 ||
		topology.SingularPools != 1 || topology.DensePools != 0 ||
		topology.WithProxy || topology.WithExplorer ||
		topology.WithChainDBServer {
		return errors.New(
			"live preparer cannot reproduce the resolved IO profile topology",
		)
	}
	measured := make(liveBenchmarkNodes, 0, len(nodes))
	for _, node := range nodes {
		if node.Eligible {
			measured = append(measured, node)
		}
	}
	if len(measured) != 1 || measured[0].Role != "producer" ||
		measured[0].Pool == "" || producer.Pools != 1 ||
		len(nodes.peerPorts(measured[0].Name)) != 0 {
		return errors.New(
			"live measured cluster differs from the resolved IO profile topology",
		)
	}
	return nil
}

func liveRole(pool string) string {
	if pool != "" {
		return "producer"
	}
	return "relay"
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

func prepareLiveDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
) (devnet.NetworkExperiment, error) {
	var trial devnet.NetworkExperiment
	var err error
	p, err = p.applyIOProfile()
	if err != nil {
		return trial, err
	}
	producer, err := liveProducerConfiguration(p.Producer)
	if err != nil {
		return trial, err
	}
	stakeDelegators, err := p.resolvedStakeDelegators(producer)
	if err != nil {
		return trial, err
	}
	nodes, err := resolveLiveBenchmarkNodes(p.MeasuredCluster, producer)
	if err != nil {
		return trial, err
	}
	if err = validateLiveIOProfileTopology(p.IOProfile, nodes, producer); err != nil {
		return trial, err
	}
	target, err := nodes.generatorTarget(p.GeneratorTarget)
	if err != nil {
		return trial, err
	}
	valueWorkload, expectedOutcomes, err := p.valueWorkloadParameters(
		nodes.eligibleNames(),
	)
	if err != nil {
		return trial, err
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
	if p.Workers <= 0 || p.TransactionCount == 0 ||
		p.TransactionCount > math.MaxInt64 ||
		math.IsNaN(
			p.TransactionsPerSecond,
		) ||
		math.IsInf(p.TransactionsPerSecond, 0) ||
		p.TransactionsPerSecond <= 0 {
		return trial, errors.New(
			"live trial requires explicit matched workers, workload count, positive rate and target",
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
	binaries := []liveBenchmarkBinary{p.Reference, p.Generator, p.CLI}
	if nodes.countImplementation("dingo") != 0 {
		binaries = append(binaries, p.Dingo)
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
		start,
		stakeDelegators,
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
	for _, implementation := range []string{"dingo", "reference"} {
		if nodes.countImplementation(implementation) == 0 {
			continue
		}
		var base map[string]any
		if err = json.Unmarshal(configRaw, &base); err != nil {
			return trial, err
		}
		mode := "PraosMode"
		if implementation == "dingo" && p.Producer == "reference" {
			mode = "GenesisMode"
		}
		base["ConsensusMode"] = mode
		if implementation == "reference" {
			base["TxSubmissionInitDelay"] = 0
			base["TxSubmissionLogicVersion"] = "TxSubmissionLogicV1"
		}
		base["EnableP2P"] = true
		base["PeerSharing"] = false
		base["UseTraceDispatcher"] = true
		base["TraceOptions"] = map[string]any{
			"": map[string]any{
				"backends": []string{"Stdout MachineFormat"},
				"detail":   "DDetailed",
				"severity": "Info",
			},
		}
		traceOptions := base["TraceOptions"].(map[string]any)
		for _, namespace := range []string{
			"Forge.Loop.BlockContext", "Forge.Loop.LedgerState", "Forge.Loop.LedgerView",
			"Forge.Loop.ForgeTickedLedgerState", "Forge.Loop.ForgingMempoolSnapshot",
			"TxSubmission.TxInbound", "ChainSync.ServerHeader.Update",
		} {
			traceOptions[namespace] = map[string]any{"severity": "Debug"}
		}
		base["LedgerDB"] = map[string]any{"Backend": "V2InMemory"}
		if implementation == "reference" && referenceSnapshots != nil {
			base["LedgerDB"].(map[string]any)["Snapshots"] = referenceSnapshots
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
	for _, node := range nodes {
		if err = writeJSON(
			filepath.Join(p.Directory, node.Name+"-topology.json"),
			livePeerTopology(nodes.peerPorts(node.Name)...),
		); err != nil {
			return trial, err
		}
	}
	artifact := filepath.Join(p.Directory, "run")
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
		if node.Pool != "" {
			config["blockProducer"] = true
			config["shelleyVrfKey"] = filepath.Join(
				cardanoDir,
				"pools-keys",
				node.Pool,
				"vrf.skey",
			)
			config["shelleyKesKey"] = filepath.Join(
				cardanoDir,
				"pools-keys",
				node.Pool,
				"kes.skey",
			)
			config["shelleyOperationalCertificate"] = filepath.Join(
				cardanoDir,
				"pools-keys",
				node.Pool,
				"opcert.cert",
			)
		}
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
	if err = verifyLiveGenesisPopulations(
		genesis,
		producer.Pools,
		stakeDelegators,
	); err != nil {
		return trial, err
	}
	utxos, err := genesis.GenesisUtxos()
	if err != nil {
		return trial, err
	}
	if p.StuffedUTxO == ^uint64(0) || uint64(len(utxos)) < p.StuffedUTxO+1 {
		return trial, errors.New(
			"reference genesis did not produce the declared initial state",
		)
	}
	address, err := os.ReadFile(filepath.Join(p.Directory, "faucet.addr"))
	if err != nil {
		return trial, err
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
	var lovelace json.Number = json.Number(amount)
	valueWorkload.FundingInput = input
	valueWorkload.FundingLovelace = amount
	valueWorkload.FundingWallet = "funds"
	valueWorkload.BenchmarkWallet = "benchmark-inputs"
	valueWorkload.DestinationWallet = "done"
	script, err := liveGeneratorScript(
		target,
		artifact,
		cardanoDir,
		input,
		lovelace,
		valueWorkload,
	)
	if err != nil {
		return trial, err
	}
	scriptPath := filepath.Join(p.Directory, "generator.json")
	if err = writeJSON(scriptPath, script); err != nil {
		return trial, err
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
	valueWorkload.GeneratorScriptSHA256 = inputs[scriptPath]
	scriptRaw, err := os.ReadFile(scriptPath)
	if err != nil {
		return trial, err
	}
	if err = experiment.VerifyValueWorkloadScript(
		scriptRaw,
		valueWorkload,
	); err != nil {
		return trial, err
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
	generator := process(
		"tx-generator",
		p.Generator,
		[]string{"json", scriptPath},
		cardanoDir,
	)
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
		Workload:                  "reference",
		IOProfile:                 p.IOProfile,
		IOAnalysis:                p.IOAnalysis,
		Generator: &experiment.GeneratorPlan{
			Process:        generator,
			Target:         target.Name,
			Endpoint:       "127.0.0.1:" + strconv.Itoa(target.Port),
			DeclaredOffers: p.TransactionCount,
			MinimumPulls:   p.TransactionCount,
			ValueWorkload:  &valueWorkload,
		},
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
			args := []string{
				"run", "--config", filepath.Join(cardanoDir, "reference-config.json"),
				"--topology", filepath.Join(p.Directory, node.Name+"-topology.json"),
				"--database-path", state,
				"--socket-path", filepath.Join(artifact, node.Name+".socket"),
				"--host-addr", "127.0.0.1", "--port", strconv.Itoa(node.Port),
				"+RTS", "-N" + strconv.Itoa(p.Workers), "-T", "-lg", "-ol" + eventLog, "-RTS",
			}
			if node.Pool != "" {
				args = append(args,
					"--shelley-kes-key", filepath.Join(cardanoDir, "pools-keys", node.Pool, "kes.skey"),
					"--shelley-vrf-key", filepath.Join(cardanoDir, "pools-keys", node.Pool, "vrf.skey"),
					"--shelley-operational-certificate", filepath.Join(cardanoDir, "pools-keys", node.Pool, "opcert.cert"),
				)
			}
			nodeProcess = process(node.Name, p.Reference, args, state)
			nodeProcess.Environment = append(nodeProcess.Environment, "GHCRTS=")
		}
		experimentNode := devnet.ExperimentNode{
			Process: nodeProcess,
			Mode:    "managed",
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
			raw, err := os.ReadFile(path)
			if err != nil {
				return trial, err
			}
			experimentNode.ReferenceEventLog = &experiment.ReferenceEventLog{
				Path: filepath.Join(artifact, node.Name+".rts.eventlog"),
			}
			experimentNode.ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{
				Path: path,
				JSON: raw,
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
	if err = trial.Validate(); err != nil {
		return trial, err
	}
	if err = writeJSON(filepath.Join(p.Directory, "experiment.json"), trial); err != nil {
		return trial, err
	}
	return trial, nil
}

func liveGeneratorScript(
	target liveBenchmarkNode,
	artifact string,
	cardanoDir string,
	input string,
	lovelace json.Number,
	workload experiment.ValueWorkloadEvidence,
) ([]any, error) {
	splitSteps, _, err := experiment.CompileValueWorkloadSplits(
		workload.RequiredFundingOutputs,
		workload.MinimumUTxOLovelace,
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
		"InitWallet": workload.DestinationWallet,
	})
	script = append(script,
		map[string]any{
			"Submit": []any{
				"Conway",
				map[string]any{
					"Benchmark": []any{
						[]map[string]any{
							{
								"addr": "127.0.0.1",
								"port": target.Port,
							},
						},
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
	_, actualFunding, err := experiment.CompileValueWorkloadSplits(
		workload.RequiredFundingOutputs,
		workload.MinimumUTxOLovelace,
		workload.FeeLovelace,
	)
	if err != nil {
		return experiment.ValueWorkloadEvidence{}, nil, errors.New(
			"live workload funding split plan: " + err.Error(),
		)
	}
	workload.InitialFundingOutputs = actualFunding
	outcomes := p.ExpectedOutcomes
	if outcomes == nil {
		outcomes = make(map[string]devnet.OutcomeExpectation, len(names))
		for _, name := range names {
			outcomes[name] = devnet.OutcomeExpectation{
				Confirmed:      p.TransactionCount,
				ConfirmedValid: p.TransactionCount,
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

func liveValueGenerator(
	workload experiment.ValueWorkloadEvidence,
) map[string]any {
	var padding any
	if workload.AddTxSize > 0 {
		padding = workload.AddTxSize
	}
	return map[string]any{"Take": []any{workload.TransactionCount, map[string]any{
		"Cycle": map[string]any{"NtoM": []any{
			workload.BenchmarkWallet,
			map[string]any{
				"PayToAddr": []string{"faucet", workload.DestinationWallet},
			},
			workload.InputsPerTx, workload.OutputsPerTx, padding, nil,
		}},
	}}}
}

func generateReferenceDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
	start time.Time,
	stakeDelegators uint64,
) (resultErr error) {
	producer, err := liveProducerConfiguration(p.Producer)
	if err != nil {
		return err
	}
	specification, err := liveShelleyGenesisSpecification(
		p.ActiveSlotsCoefficient,
		p.IOProfile,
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
	if p.IOProfile != nil {
		stakeDelegatorsFlag = "--transient-stake-delegators"
	}
	args := []string{
		"latest", "genesis", "create-testnet-data",
		"--spec-shelley", specPath,
		"--genesis-keys", "1",
		"--pools", strconv.Itoa(producer.Pools),
		stakeDelegatorsFlag, strconv.FormatUint(stakeDelegators, 10),
		"--stuffed-utxo", strconv.FormatUint(p.StuffedUTxO, 10),
		"--utxo-keys", "1",
		"--total-supply", "45000000000000000",
		"--delegated-supply", "22500000000000000",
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
	wantPools int,
	wantStakeDelegators uint64,
) error {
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
	return nil
}

func liveShelleyGenesisSpecification(
	coefficient *float64,
	profile *experiment.IOProfileResolution,
) ([]byte, error) {
	specification, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
	)
	if err != nil {
		return nil, err
	}
	if coefficient == nil && profile == nil {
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
	return json.MarshalIndent(fields, "", "  ")
}

func (p liveDevnetBenchmark) applyIOProfile() (liveDevnetBenchmark, error) {
	if p.IOProfile == nil {
		return p, nil
	}
	profile := p.IOProfile
	if profile.Genesis.SlotDurationNS <= 0 ||
		profile.Genesis.EpochLength == 0 ||
		profile.Genesis.SecurityParameter == 0 ||
		profile.Genesis.FutureOffsetNS < 0 ||
		profile.Genesis.StakeDelegators == 0 ||
		profile.Genesis.StakeDelegators > math.MaxInt64 ||
		profile.Genesis.DReps > math.MaxInt64 ||
		profile.Lifecycle.GeneratorEpochs == 0 ||
		profile.Lifecycle.GeneratorDurationNS <= 0 ||
		profile.Lifecycle.InitCooldownNS < 0 {
		return p, errors.New(
			"IO profile geometry or lifecycle cannot be executed by the live preparer",
		)
	}
	termination, err := profile.ChainTermination()
	if err != nil {
		return p, err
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
			if p.ReferenceSnapshots != nil && *p.ReferenceSnapshots != resolved {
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
	if p.MeasurementNS != 0 &&
		p.MeasurementNS != profile.Lifecycle.GeneratorDurationNS {
		return p, errors.New(
			"live measurement duration differs from the IO profile",
		)
	}
	p.MeasurementNS = profile.Lifecycle.GeneratorDurationNS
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
