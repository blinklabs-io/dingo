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
	ExpectedOutcomes        map[string]devnet.OutcomeExpectation `json:"expected_outcomes,omitempty"`
	ActiveSlotsCoefficient  *float64                             `json:"active_slots_coefficient,omitempty"`
	ReferenceSnapshots      *liveReferenceSnapshotPolicy         `json:"reference_snapshots,omitempty"`
	Actions                 []devnet.NetworkAction               `json:"actions,omitempty"`
	Workers                 int                                  `json:"workers"`
	GeneratorTarget         string                               `json:"generator_target"`
	TransactionCount        uint64                               `json:"transaction_count"`
	TransactionsPerSecond   float64                              `json:"transactions_per_second"`
	StuffedUTxO             uint64                               `json:"stuffed_utxo"`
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

// BenchmarkLiveDevnet runs the existing local-devnet network configuration with
// an explicitly selected producer, an independent implementation as relay and
// the actual Haskell generator. The reference CLI creates a new network from the declared
// Shelley timing specification; generated network files stay immutable.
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
	if err = benchci.WriteResourceRecording(network.ArtifactDirectory); err != nil {
		b.Fatal(err)
	}
}

func (p liveDevnetBenchmark) dingoNativeObservation(
	outcomes map[string]devnet.OutcomeExpectation,
) (bool, error) {
	enabled := p.DingoNativeObservation == nil || *p.DingoNativeObservation
	if enabled {
		return true, nil
	}
	if len(p.Actions) != 0 {
		return false, errors.New(
			"native-observation baseline requires an uninterrupted workload",
		)
	}
	for _, name := range []string{"dingo", "reference"} {
		outcome, ok := outcomes[name]
		if !ok || outcome.Confirmed != p.TransactionCount ||
			outcome.ConfirmedValid != p.TransactionCount || outcome.Rejected != 0 ||
			outcome.Outstanding != 0 {
			return false, errors.New(
				"native-observation baseline requires every transaction confirmed valid at both nodes",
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
	fee, expectedOutcomes, err := p.valueWorkloadParameters()
	if err != nil {
		return trial, err
	}
	nativeObservation, err := p.dingoNativeObservation(expectedOutcomes)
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
	producer, err := liveProducerConfiguration(p.Producer)
	if err != nil {
		return trial, err
	}
	if p.Workers <= 0 || p.TransactionCount == 0 ||
		p.TransactionCount > math.MaxInt64 ||
		math.IsNaN(
			p.TransactionsPerSecond,
		) ||
		math.IsInf(p.TransactionsPerSecond, 0) ||
		p.TransactionsPerSecond <= 0 ||
		(p.GeneratorTarget != "dingo" && p.GeneratorTarget != "reference") {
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
	}
	if !filepath.IsAbs(p.Directory) || p.MeasurementNS <= 0 ||
		p.ReadinessNS <= 0 ||
		p.DrainNS <= 0 ||
		p.StabilityBlocks == 0 {
		return trial, errors.New("incomplete live trial")
	}
	for _, binary := range []liveBenchmarkBinary{p.Dingo, p.Reference, p.Generator, p.CLI} {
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
	start := time.Now().UTC().Add(devnetGenesisLeadTime).Truncate(time.Second)
	generationCtx, cancelGeneration := context.WithTimeout(
		ctx,
		time.Duration(p.ReadinessNS),
	)
	generationErr := generateReferenceDevnet(generationCtx, p, start)
	cancelGeneration()
	if err := generationErr; err != nil {
		return trial, err
	}
	cardanoDir := filepath.Join(p.Directory, "cardano")
	configRaw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/config.json")
	if err != nil {
		return trial, err
	}
	var base map[string]any
	if err = json.Unmarshal(configRaw, &base); err != nil {
		return trial, err
	}
	writeJSON := func(path string, v any) error {
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(path, append(raw, '\n'), 0o600)
	}
	for _, node := range []string{"dingo", "reference"} {
		mode := "PraosMode"
		if node == "dingo" && p.Producer == "reference" {
			mode = "GenesisMode"
		}
		base["ConsensusMode"] = mode
		if node == "reference" {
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
		if node == "reference" && referenceSnapshots != nil {
			base["LedgerDB"].(map[string]any)["Snapshots"] = referenceSnapshots
		}
		if err = writeJSON(filepath.Join(cardanoDir, node+"-config.json"), base); err != nil {
			return trial, err
		}
		if _, err = cardano.NewCardanoNodeConfigFromFile(filepath.Join(cardanoDir, node+"-config.json")); err != nil {
			return trial, fmt.Errorf(
				"validating generated %s genesis: %w",
				node,
				err,
			)
		}
	}
	dingoTopology := livePeerTopology(5102)
	referenceTopology := livePeerTopology(5101)
	if err = writeJSON(filepath.Join(p.Directory, "dingo-topology.json"), dingoTopology); err != nil {
		return trial, err
	}
	if err = writeJSON(filepath.Join(p.Directory, "reference-topology.json"), referenceTopology); err != nil {
		return trial, err
	}
	artifact := filepath.Join(p.Directory, "run")
	config := map[string]any{
		"runMode":            "serve",
		"network":            "devnet",
		"networkMagic":       42,
		"bindAddr":           "127.0.0.1",
		"relayPort":          5101,
		"privatePort":        0,
		"socketPath":         filepath.Join(artifact, "dingo.socket"),
		"databasePath":       filepath.Join(artifact, "dingo-state"),
		"cardanoConfig":      filepath.Join(cardanoDir, "dingo-config.json"),
		"topology":           filepath.Join(p.Directory, "dingo-topology.json"),
		"blockProducer":      false,
		"validateHistorical": true,
		"tracing":            nativeObservation,
		"tracingComplete":    nativeObservation,
		"tracingStdout":      nativeObservation,
		"metricsPort":        0,
		"healthPort":         0,
		"barkPort":           0,
	}
	if p.GoRuntimeSampling != nil {
		host, port, err := net.SplitHostPort(p.GoRuntimeSampling.Address)
		if err != nil {
			return trial, err
		}
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return trial, err
		}
		config["metricsBindAddr"], config["metricsPort"] = host, number
	}
	if err = configureLiveActions(p.Actions, artifact, config); err != nil {
		return trial, err
	}
	if producer.DingoPool != "" {
		config["blockProducer"] = true
		config["shelleyVrfKey"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			producer.DingoPool,
			"vrf.skey",
		)
		config["shelleyKesKey"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			producer.DingoPool,
			"kes.skey",
		)
		config["shelleyOperationalCertificate"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			producer.DingoPool,
			"opcert.cert",
		)
	}
	configBytes, err := yaml.Marshal(config)
	if err != nil {
		return trial, err
	}
	if err = os.WriteFile(filepath.Join(p.Directory, "dingo.yaml"), configBytes, 0o600); err != nil {
		return trial, err
	}
	genesis, err := shelley.NewShelleyGenesisFromFile(
		filepath.Join(cardanoDir, "shelley-genesis.json"),
	)
	if err != nil {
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
	script := []any{
		map[string]any{"SetNetworkId": map[string]uint32{"Testnet": 42}},
		map[string]any{
			"SetSocketPath": filepath.Join(
				artifact,
				p.GeneratorTarget+".socket",
			),
		},
		map[string]any{
			"StartProtocol": []any{
				filepath.Join(cardanoDir, p.GeneratorTarget+"-config.json"),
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
		map[string]any{"InitWallet": "funds"},
		map[string]any{
			"AddFund": []any{"Conway", "funds", input, lovelace, "faucet"},
		},
		map[string]any{
			"Submit": []any{
				"Conway",
				map[string]any{
					"Benchmark": []any{
						[]map[string]any{
							{
								"addr": "127.0.0.1",
								"port": liveTargetPort(p.GeneratorTarget),
							},
						},
						p.TransactionsPerSecond,
						p.TransactionCount,
					},
				},
				map[string]any{
					"txParamFee":       fee,
					"txParamAddTxSize": 0,
					"txParamTTL":       1000000,
				},
				liveValueGenerator(p.TransactionCount),
			},
		},
		map[string]any{"WaitBenchmark": []any{}},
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
	dingo := process(
		"dingo",
		p.Dingo,
		[]string{"--config", filepath.Join(p.Directory, "dingo.yaml")},
		filepath.Join(artifact, "dingo-state"),
	)
	reference := process(
		"reference",
		p.Reference,
		[]string{
			"run",
			"--config",
			filepath.Join(cardanoDir, "reference-config.json"),
			"--topology",
			filepath.Join(p.Directory, "reference-topology.json"),
			"--database-path",
			filepath.Join(artifact, "reference-state"),
			"--socket-path",
			filepath.Join(artifact, "reference.socket"),
			"--host-addr",
			"127.0.0.1",
			"--port",
			"5102",
			"+RTS",
			"-N" + strconv.Itoa(p.Workers),
			"-T",
			"-lg",
			"-ol" + filepath.Join(artifact, "reference.rts.eventlog"),
			"-RTS",
		},
		filepath.Join(artifact, "reference-state"),
	)
	reference.Environment = append(reference.Environment, "GHCRTS=")
	if producer.ReferencePool != "" {
		reference.Arguments = append(
			reference.Arguments,
			"--shelley-kes-key",
			filepath.Join(
				cardanoDir,
				"pools-keys",
				producer.ReferencePool,
				"kes.skey",
			),
			"--shelley-vrf-key",
			filepath.Join(
				cardanoDir,
				"pools-keys",
				producer.ReferencePool,
				"vrf.skey",
			),
			"--shelley-operational-certificate",
			filepath.Join(
				cardanoDir,
				"pools-keys",
				producer.ReferencePool,
				"opcert.cert",
			),
		)
	}
	generator := process(
		"tx-generator",
		p.Generator,
		[]string{"json", scriptPath},
		cardanoDir,
	)
	dingoRole, referenceRole := "relay", "relay"
	if producer.DingoPool != "" {
		dingoRole = "producer"
	}
	if producer.ReferencePool != "" {
		referenceRole = "producer"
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
		MinimumInitialUTxOEntries: uint64(len(utxos)),
		Workload:                  "reference",
		Generator: &experiment.GeneratorPlan{
			Process: generator,
			Target:  p.GeneratorTarget,
			Endpoint: "127.0.0.1:" + strconv.Itoa(
				liveTargetPort(p.GeneratorTarget),
			),
			DeclaredOffers: p.TransactionCount,
			MinimumPulls:   p.TransactionCount,
		},
		Nodes: []devnet.ExperimentNode{
			{
				Process: dingo,
				Mode:    "managed",
				Endpoint: devnet.NodeEndpoint{
					Name:    "dingo",
					Address: "127.0.0.1:5101",
					Role:    dingoRole,
					IsDingo: true,
				},
				NtC:           filepath.Join(artifact, "dingo.socket"),
				Eligible:      true,
				RequireNative: nativeObservation,
				StatePolicy:   "fresh",
			},
			{
				Process: reference,
				Mode:    "managed",
				Endpoint: devnet.NodeEndpoint{
					Name:        "reference",
					Address:     "127.0.0.1:5102",
					Role:        referenceRole,
					IsReference: true,
				},
				NtC:         filepath.Join(artifact, "reference.socket"),
				Eligible:    true,
				StatePolicy: "fresh",
			},
		},
	}
	for i := range trial.Nodes {
		if trial.Nodes[i].Endpoint.IsReference {
			path := filepath.Join(cardanoDir, "reference-config.json")
			raw, err := os.ReadFile(path)
			if err != nil {
				return trial, err
			}
			trial.Nodes[i].ReferenceEventLog = &experiment.ReferenceEventLog{
				Path: filepath.Join(artifact, "reference.rts.eventlog"),
			}
			trial.Nodes[i].ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{
				Path: path,
				JSON: raw,
			}
		}
		trial.Nodes[i].MempoolSampling = p.MempoolSampling
		if trial.Nodes[i].Endpoint.IsDingo {
			trial.Nodes[i].GoRuntimeSampling = p.GoRuntimeSampling
		}
		outcome := expectedOutcomes[trial.Nodes[i].Process.Name]
		trial.Nodes[i].Outcomes = &outcome
	}
	if err = trial.Validate(); err != nil {
		return trial, err
	}
	if err = writeJSON(filepath.Join(p.Directory, "experiment.json"), trial); err != nil {
		return trial, err
	}
	return trial, nil
}

func (p liveDevnetBenchmark) valueWorkloadParameters() (uint64, map[string]devnet.OutcomeExpectation, error) {
	fee := uint64(2000000)
	if p.TransactionFeeLovelace != nil {
		fee = *p.TransactionFeeLovelace
	}
	outcomes := p.ExpectedOutcomes
	if outcomes == nil {
		outcomes = map[string]devnet.OutcomeExpectation{
			"dingo": {
				Confirmed:      p.TransactionCount,
				ConfirmedValid: p.TransactionCount,
			},
			"reference": {
				Confirmed:      p.TransactionCount,
				ConfirmedValid: p.TransactionCount,
			},
		}
	}
	if len(outcomes) != 2 {
		return 0, nil, errors.New(
			"live workload requires outcomes for both declared nodes",
		)
	}
	for _, name := range []string{"dingo", "reference"} {
		outcome, ok := outcomes[name]
		if !ok || outcome.ConfirmedValid > outcome.Confirmed {
			return 0, nil, errors.New(
				"live workload has missing or inconsistent node outcomes",
			)
		}
		remaining := p.TransactionCount
		for _, count := range []uint64{outcome.Confirmed, outcome.Rejected, outcome.Outstanding} {
			if count > remaining {
				return 0, nil, errors.New(
					"live workload outcomes exceed its distinct transaction cohort",
				)
			}
			remaining -= count
		}
		if remaining != 0 {
			return 0, nil, errors.New(
				"live workload outcomes do not partition its transaction cohort",
			)
		}
	}
	return fee, outcomes, nil
}

func configureLiveActions(
	actions []devnet.NetworkAction,
	artifact string,
	config map[string]any,
) error {
	var endpoint string
	for _, action := range actions {
		u, err := url.Parse(action.BarkURL)
		if err != nil {
			return err
		}
		ip := net.ParseIP(u.Hostname())
		port, portErr := strconv.ParseUint(u.Port(), 10, 16)
		if action.Node != "dingo" || u.Scheme != "http" || u.User != nil ||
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

func livePeerTopology(port int) map[string]any {
	return map[string]any{
		"localRoots": []map[string]any{{
			"accessPoints": []map[string]any{
				{"address": "127.0.0.1", "port": port},
			},
			"advertise": false,
			"trustable": true,
			"valency":   1,
		}},
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
}

func liveTargetPort(target string) int {
	if target == "dingo" {
		return 5101
	}
	return 5102
}

func liveValueGenerator(count uint64) map[string]any {
	return map[string]any{"Take": []any{count, map[string]any{
		"Cycle": map[string]any{"NtoM": []any{
			"funds",
			map[string]any{"PayToAddr": []string{"faucet", "funds"}},
			1, 1, nil, nil,
		}},
	}}}
}

func generateReferenceDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
	start time.Time,
) (resultErr error) {
	producer, err := liveProducerConfiguration(p.Producer)
	if err != nil {
		return err
	}
	specification, err := liveShelleyGenesisSpecification(
		p.ActiveSlotsCoefficient,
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
	if err = command("network-genesis", []string{"latest", "genesis", "create-testnet-data", "--spec-shelley", specPath, "--genesis-keys", "1", "--pools", strconv.Itoa(producer.Pools), "--stake-delegators", strconv.Itoa(producer.Pools), "--stuffed-utxo", strconv.FormatUint(p.StuffedUTxO, 10), "--utxo-keys", "1", "--total-supply", "45000000000000000", "--delegated-supply", "22500000000000000", "--testnet-magic", "42", "--start-time", start.Format(time.RFC3339), "--out-dir", filepath.Join(p.Directory, "cardano")}, map[string]string{specPath: digest}); err != nil {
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

func liveShelleyGenesisSpecification(coefficient *float64) ([]byte, error) {
	specification, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
	)
	if err != nil {
		return nil, err
	}
	if coefficient == nil {
		return specification, nil
	}
	if math.IsNaN(*coefficient) || math.IsInf(*coefficient, 0) ||
		*coefficient <= 0 ||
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
	return json.MarshalIndent(fields, "", "  ")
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
