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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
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
	StuffedUTxO             uint64              `json:"stuffed_utxo"`
	Producer                string              `json:"producer"`
	Directory               string              `json:"directory"`
	Dingo                   liveBenchmarkBinary `json:"dingo"`
	Reference               liveBenchmarkBinary `json:"reference"`
	Generator               liveBenchmarkBinary `json:"generator"`
	CLI                     liveBenchmarkBinary `json:"cli"`
	MeasurementNS           int64               `json:"measurement_ns"`
	ReadinessNS             int64               `json:"readiness_ns"`
	DrainNS                 int64               `json:"drain_ns"`
	StabilityBlocks         uint64              `json:"stability_blocks"`
	RequireUTC              bool                `json:"require_utc"`
	MinimumEpochTransitions uint64              `json:"minimum_epoch_transitions,omitempty"`
	ClockUncertaintyNS      int64               `json:"clock_uncertainty_ns"`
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
}

func prepareLiveDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
) (devnet.NetworkExperiment, error) {
	var trial devnet.NetworkExperiment
	if p.Producer != "dingo" && p.Producer != "reference" {
		return trial, errors.New(
			"live trial must explicitly select its producer",
		)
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
		base["LedgerDB"] = map[string]any{"Backend": "V2InMemory"}
		if err = writeJSON(filepath.Join(cardanoDir, node+"-config.json"), base); err != nil {
			return trial, err
		}
	}
	access := []map[string]any{{"address": "127.0.0.1", "port": 5102}}
	topology := map[string]any{
		"localRoots": []map[string]any{
			{
				"accessPoints": access,
				"advertise":    false,
				"trustable":    true,
				"valency":      1,
			},
		},
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
	dingoTopology := topology
	referenceTopology := map[string]any{
		"localRoots":         []any{},
		"publicRoots":        []any{},
		"useLedgerAfterSlot": -1,
	}
	if p.Producer == "dingo" {
		dingoTopology = referenceTopology
		referenceTopology = map[string]any{
			"localRoots": []map[string]any{
				{
					"accessPoints": []map[string]any{
						{"address": "127.0.0.1", "port": 5101},
					},
					"advertise": false,
					"trustable": true,
					"valency":   1,
				},
			},
			"publicRoots":        []any{},
			"useLedgerAfterSlot": -1,
		}
	}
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
		"tracing":            true,
		"tracingComplete":    true,
		"tracingStdout":      true,
		"metricsPort":        0,
		"healthPort":         0,
		"barkPort":           0,
	}
	if p.Producer == "dingo" {
		config["blockProducer"] = true
		config["shelleyVrfKey"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			"pool1",
			"vrf.skey",
		)
		config["shelleyKesKey"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			"pool1",
			"kes.skey",
		)
		config["shelleyOperationalCertificate"] = filepath.Join(
			cardanoDir,
			"pools-keys",
			"pool1",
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
			"SetSocketPath": filepath.Join(artifact, "dingo.socket"),
		},
		map[string]any{
			"StartProtocol": []any{
				filepath.Join(cardanoDir, "dingo-config.json"),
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
		map[string]any{"InitWallet": "done"},
		map[string]any{
			"AddFund": []any{"Conway", "funds", input, lovelace, "faucet"},
		},
		map[string]any{
			"Submit": []any{
				"Conway",
				map[string]any{
					"Benchmark": []any{
						[]map[string]any{{"addr": "127.0.0.1", "port": 5101}},
						1,
						1,
					},
				},
				map[string]any{
					"txParamFee":       2000000,
					"txParamAddTxSize": 0,
					"txParamTTL":       1000000,
				},
				map[string]any{
					"Take": []any{
						1,
						map[string]any{
							"NtoM": []any{
								"funds",
								map[string]any{
									"PayToAddr": []string{"faucet", "done"},
								},
								1,
								1,
								nil,
								nil,
							},
						},
					},
				},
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
			"-N2",
			"-RTS",
		},
		filepath.Join(artifact, "reference-state"),
	)
	if p.Producer == "reference" {
		reference.Arguments = append(
			reference.Arguments,
			"--shelley-kes-key",
			filepath.Join(cardanoDir, "pools-keys", "pool1", "kes.skey"),
			"--shelley-vrf-key",
			filepath.Join(cardanoDir, "pools-keys", "pool1", "vrf.skey"),
			"--shelley-operational-certificate",
			filepath.Join(cardanoDir, "pools-keys", "pool1", "opcert.cert"),
		)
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
		MinimumInitialUTxOEntries: uint64(len(utxos)),
		Workload:                  "reference",
		Generator: &experiment.GeneratorPlan{
			Process:        generator,
			Target:         "dingo",
			Endpoint:       "127.0.0.1:5101",
			DeclaredOffers: 1,
			MinimumPulls:   1,
		},
		Nodes: []devnet.ExperimentNode{
			{
				Process: dingo,
				Mode:    "managed",
				Endpoint: devnet.NodeEndpoint{
					Name:    "dingo",
					Address: "127.0.0.1:5101",
					Role:    "relay",
					IsDingo: true,
				},
				NtC:           filepath.Join(artifact, "dingo.socket"),
				Eligible:      true,
				RequireNative: true,
				StatePolicy:   "fresh",
			},
			{
				Process: reference,
				Mode:    "managed",
				Endpoint: devnet.NodeEndpoint{
					Name:        "reference",
					Address:     "127.0.0.1:5102",
					Role:        "producer",
					IsReference: true,
				},
				NtC:         filepath.Join(artifact, "reference.socket"),
				Eligible:    true,
				StatePolicy: "fresh",
			},
		},
	}
	for i := range trial.Nodes {
		trial.Nodes[i].Outcomes = &devnet.OutcomeExpectation{
			Confirmed:      1,
			ConfirmedValid: 1,
		}
	}
	if p.Producer == "dingo" {
		trial.Nodes[0].Endpoint.Role = "producer"
		trial.Nodes[1].Endpoint.Role = "relay"
	}
	if err = trial.Validate(); err != nil {
		return trial, err
	}
	if err = writeJSON(filepath.Join(p.Directory, "experiment.json"), trial); err != nil {
		return trial, err
	}
	return trial, nil
}

func generateReferenceDevnet(
	ctx context.Context,
	p liveDevnetBenchmark,
	start time.Time,
) (resultErr error) {
	specification, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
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
	if err = command("network-genesis", []string{"latest", "genesis", "create-testnet-data", "--spec-shelley", specPath, "--genesis-keys", "1", "--pools", "1", "--stake-delegators", "1", "--stuffed-utxo", strconv.FormatUint(p.StuffedUTxO, 10), "--utxo-keys", "1", "--total-supply", "45000000000000000", "--delegated-supply", "22500000000000000", "--testnet-magic", "42", "--start-time", start.Format(time.RFC3339), "--out-dir", filepath.Join(p.Directory, "cardano")}, map[string]string{specPath: digest}); err != nil {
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
