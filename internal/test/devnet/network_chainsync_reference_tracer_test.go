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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

const referenceTracerFixturePrefix = "reference-tracer-fixture"

func TestMain(m *testing.M) {
	if strings.HasPrefix(filepath.Base(os.Args[0]), referenceTracerFixturePrefix) {
		os.Exit(runReferenceTracerFixture(os.Args[1:]))
	}
	if strings.HasPrefix(filepath.Base(os.Args[0]), referenceNodeFixturePrefix) ||
		(filepath.Base(os.Args[0]) == "cardano-node" && len(os.Args) > 1 && os.Args[1] == "run") {
		code := runReferenceNodeFixture(os.Args[1:])
		if code != 0 {
			_, _ = fmt.Fprintf(os.Stderr, "reference node fixture exit %d\n", code)
		}
		os.Exit(code)
	}
	os.Exit(m.Run())
}

func TestManagedReferenceTracerPortLeaseBindsDistinctEndpoints(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	first, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })
	second, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })

	ports := map[uint16]bool{}
	for _, lease := range []*ManagedReferenceTracerPortLease{first, second} {
		for _, port := range []uint16{
			lease.EKGPort,
			lease.PrometheusPort,
			lease.TimeseriesPort,
		} {
			require.NotZero(t, port)
			require.False(t, ports[port], "duplicate leased port %d", port)
			ports[port] = true
		}
	}
	require.Len(t, ports, 6)

	plan := ManagedReferenceTracerPlan{
		Tracer:         experiment.IOProfileTracer{Timeseries: true},
		EKGPort:        first.EKGPort,
		PrometheusPort: first.PrometheusPort,
		TimeseriesPort: first.TimeseriesPort,
	}
	trial := NetworkExperiment{
		ArtifactDirectory: root,
		ReferenceTracer:   &plan,
	}
	require.NoError(t, BindManagedReferenceTracerPortLease(&trial, first))
	bound, err := trial.referenceTracerPortLeaseForRun()
	require.NoError(t, err)
	require.Same(t, first, bound)
}

func TestDeserializedManagedReferenceTracerReacquiresRecordedFallbackGroup(
	t *testing.T,
) {
	// Not t.Parallel: the test releases and reacquires one process-global port
	// lease group to reproduce the serialized-plan boundary.
	root := t.TempDir()
	preferred, err := acquireReferenceNodeResourceLease(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, preferred.Close()) })
	fallback, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fallback.Close()) })
	require.NotEqual(
		t,
		preferred.TracerEKGPort,
		fallback.EKGPort,
		"the serialized plan must use a fallback resource group",
	)

	declared := NetworkExperiment{
		ArtifactDirectory: root,
		ReferenceTracer: &ManagedReferenceTracerPlan{
			Tracer:  experiment.IOProfileTracer{Timeseries: true},
			EKGPort: fallback.EKGPort, PrometheusPort: fallback.PrometheusPort,
			TimeseriesPort: fallback.TimeseriesPort,
		},
	}
	raw, err := json.Marshal(declared)
	require.NoError(t, err)
	var loaded NetworkExperiment
	require.NoError(t, json.Unmarshal(raw, &loaded))
	_, err = loaded.referenceTracerPortLeaseForRun()
	require.ErrorContains(t, err, "resource group is unavailable")

	require.NoError(t, fallback.Close())
	require.NoError(t, preferred.Close())
	reacquired, err := loaded.referenceTracerPortLeaseForRun()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reacquired.Close()) })
	require.Equal(t, fallback.EKGPort, reacquired.EKGPort)
	require.Equal(t, fallback.PrometheusPort, reacquired.PrometheusPort)
	require.Equal(t, fallback.TimeseriesPort, reacquired.TimeseriesPort)
}

func TestDeserializedManagedReferenceTracerRejectsMismatchedPortGroups(
	t *testing.T,
) {
	t.Parallel()
	base := ManagedReferenceTracerPlan{
		Tracer:         experiment.IOProfileTracer{Timeseries: true},
		TimeseriesPort: referenceNodePortBase,
		EKGPort:        referenceNodePortBase + 2,
		PrometheusPort: referenceNodePortBase + 3,
	}
	tests := map[string]func(*ManagedReferenceTracerPlan){
		"EKG offset": func(plan *ManagedReferenceTracerPlan) {
			plan.EKGPort = referenceNodePortBase + 1
		},
		"Prometheus group": func(plan *ManagedReferenceTracerPlan) {
			plan.PrometheusPort += referenceNodePortsPerGroup
		},
		"timeseries group": func(plan *ManagedReferenceTracerPlan) {
			plan.TimeseriesPort += referenceNodePortsPerGroup
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := base
			mutate(&plan)
			trial := NetworkExperiment{
				ArtifactDirectory: t.TempDir(),
				ReferenceTracer:   &plan,
			}
			_, err := trial.referenceTracerPortLeaseForRun()
			require.ErrorContains(
				t,
				err,
				"ports do not encode one resource group",
			)
		})
	}
}

func TestRunNetworkExperimentReleasesTracerPortLeaseOnValidationFailure(
	t *testing.T,
) {
	t.Parallel()
	root := t.TempDir()
	lease, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	want := []uint16{
		lease.EKGPort,
		lease.PrometheusPort,
		lease.TimeseriesPort,
	}
	plan := ManagedReferenceTracerPlan{
		Tracer:         experiment.IOProfileTracer{Timeseries: true},
		EKGPort:        lease.EKGPort,
		PrometheusPort: lease.PrometheusPort,
		TimeseriesPort: lease.TimeseriesPort,
	}
	trial := NetworkExperiment{
		ArtifactDirectory: root,
		ReferenceTracer:   &plan,
	}
	require.NoError(t, BindManagedReferenceTracerPortLease(&trial, lease))
	require.Error(t, RunNetworkExperiment(t, context.Background(), trial))

	reacquired, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reacquired.Close()) })
	require.Equal(t, want, []uint16{
		reacquired.EKGPort,
		reacquired.PrometheusPort,
		reacquired.TimeseriesPort,
	})
}

func TestRunNetworkExperimentReleasesTracerPortLeaseOnBindingDrift(
	t *testing.T,
) {
	t.Parallel()
	root := t.TempDir()
	lease, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	want := []uint16{
		lease.EKGPort,
		lease.PrometheusPort,
		lease.TimeseriesPort,
	}
	plan := ManagedReferenceTracerPlan{
		Tracer:         experiment.IOProfileTracer{Timeseries: true},
		EKGPort:        lease.EKGPort,
		PrometheusPort: lease.PrometheusPort,
		TimeseriesPort: lease.TimeseriesPort,
	}
	trial := NetworkExperiment{
		ArtifactDirectory: root,
		ReferenceTracer:   &plan,
	}
	require.NoError(t, BindManagedReferenceTracerPortLease(&trial, lease))
	trial.ReferenceTracer.EKGPort++
	require.ErrorContains(
		t,
		RunNetworkExperiment(t, context.Background(), trial),
		"ports differ from the live lease",
	)

	reacquired, err := AcquireManagedReferenceTracerPortLease(root, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reacquired.Close()) })
	require.Equal(t, want, []uint16{
		reacquired.EKGPort,
		reacquired.PrometheusPort,
		reacquired.TimeseriesPort,
	})
}

func runReferenceTracerFixture(arguments []string) int {
	withResources := len(arguments) == 5 &&
		slices.Equal(arguments[2:], []string{
			"+RTS", "-scardano-tracer.gcstats", "-RTS",
		})
	if (len(arguments) != 2 && !withResources) || arguments[0] != "--config" {
		return 2
	}
	data, err := os.ReadFile(arguments[1])
	if err != nil {
		return 3
	}
	var config referenceTracerConfig
	if err = json.Unmarshal(data, &config); err != nil {
		return 4
	}
	if strings.HasSuffix(filepath.Base(os.Args[0]), "-no-socket") {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
		defer signal.Stop(stop)
		<-stop
		return 0
	}
	if string(config.ResourceFreq) != "null" {
		if err = os.WriteFile(
			"cardano-tracer.gcstats",
			[]byte("fixture gcstats\n"),
			0o600,
		); err != nil {
			return 9
		}
	}
	for _, name := range []string{"server", "explorer"} {
		directory := filepath.Join(config.Logging[0].Root, name)
		if err = os.Mkdir(directory, 0o700); err != nil {
			return 5
		}
		for index, filename := range []string{
			"node-2026-12-04T11-59-30.json",
			"node-2026-12-04T11-59-45.json",
			"node-2026-12-04T12-00-00.json",
		} {
			payload := []byte(
				"\n{\"at\":\"2026-12-04T11:59:30Z\"," +
					"\"ns\":\"Resources\",\"sev\":\"Info\"," +
					"\"thread\":\"1\",\"host\":\"" + name + "\"," +
					"\"data\":{\"kind\":\"fixture\"}}\n",
			)
			if index == 2 {
				payload = nil
			}
			if err = os.WriteFile(filepath.Join(directory, filename), payload, 0o600); err != nil {
				return 6
			}
		}
		logPath := filepath.Join(directory, "node-2026-12-04T12-00-00.json")
		absolute, absoluteErr := filepath.Abs(logPath)
		if absoluteErr != nil || os.Symlink(
			absolute, filepath.Join(directory, "node.json"),
		) != nil {
			return 7
		}
	}
	listener, err := net.Listen("unix", config.Network.Contents)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 8
	}
	listener.(*net.UnixListener).SetUnlinkOnClose(false)
	defer listener.Close() //nolint:errcheck
	exit := make(chan struct{})
	go func() {
		defer close(exit)
		for {
			connection, acceptErr := listener.Accept()
			if acceptErr != nil {
				_, _ = fmt.Fprintln(os.Stderr, acceptErr)
				return
			}
			payload, _ := io.ReadAll(connection)
			_ = connection.Close()
			if string(payload) == referenceNodeServerName+"\n" {
				serverDirectory := filepath.Join(config.Logging[0].Root, "server")
				nodeDirectory := filepath.Join(
					config.Logging[0].Root, referenceNodeServerName,
				)
				if err := os.Rename(serverDirectory, nodeDirectory); err != nil {
					_, _ = fmt.Fprintln(os.Stderr, err)
					return
				}
				for _, filename := range []string{
					"node-2026-12-04T11-59-30.json",
					"node-2026-12-04T11-59-45.json",
				} {
					path := filepath.Join(nodeDirectory, filename)
					raw, readErr := os.ReadFile(path)
					if readErr != nil {
						_, _ = fmt.Fprintln(os.Stderr, readErr)
						return
					}
					raw = bytes.ReplaceAll(
						raw,
						[]byte(`"host":"server"`),
						[]byte(`"host":"node-0"`),
					)
					if writeErr := os.WriteFile(path, raw, 0o600); writeErr != nil {
						_, _ = fmt.Fprintln(os.Stderr, writeErr)
						return
					}
				}
				current := filepath.Join(nodeDirectory, "node.json")
				if err := os.Remove(current); err != nil {
					_, _ = fmt.Fprintln(os.Stderr, err)
					return
				}
				target, err := filepath.Abs(filepath.Join(
					nodeDirectory, "node-2026-12-04T12-00-00.json",
				))
				if err != nil {
					_, _ = fmt.Fprintln(os.Stderr, err)
					return
				}
				if err = os.Symlink(target, current); err != nil {
					_, _ = fmt.Fprintln(os.Stderr, err)
					return
				}
			}
			if string(payload) == "exit\n" {
				return
			}
		}
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	select {
	case <-signals:
		return 0
	case <-exit:
		return 0
	}
}

func writeReferenceTracerInput(
	t *testing.T,
	directory string,
	name string,
	data []byte,
) referenceChainDBFile {
	t.Helper()
	path := filepath.Join(directory, name)
	require.NoError(t, os.WriteFile(path, data, 0o700))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return referenceChainDBFile{Path: path, SHA256: digest}
}

func referenceTracerTestPlan(t *testing.T) referenceChainSyncTracerPlan {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "dingo-reference-tracer-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(root)) })
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)
	artifacts := filepath.Join(root, "artifacts")
	require.NoError(t, os.Mkdir(artifacts, 0o700))
	return referenceTracerTestPlanAt(t, artifacts)
}

func referenceTracerTestPlanAt(
	t *testing.T,
	artifacts string,
) referenceChainSyncTracerPlan {
	t.Helper()
	working := filepath.Join(artifacts, "tracer")
	inputs := filepath.Join(artifacts, "tracer-inputs")
	for _, directory := range []string{working, inputs} {
		require.NoError(t, os.Mkdir(directory, 0o700))
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	fixture := filepath.Join(inputs, referenceTracerFixturePrefix)
	require.NoError(t, os.Link(executable, fixture))
	executableDigest, err := experiment.FileSHA256(fixture)
	require.NoError(t, err)
	metrics := writeReferenceTracerInput(
		t, inputs, "metrics_help.json", []byte(`{"Mem.resident":"resident"}`),
	)
	configData, err := json.Marshal(map[string]any{
		"networkMagic": referenceTracerNetworkMagic,
		"network": map[string]any{
			"tag": "AcceptAt", "contents": "tracer.socket",
		},
		"ekgRequestFreq": 1,
		"hasEKG":         map[string]any{"epHost": "127.0.0.1", "epPort": 3100},
		"hasPrometheus":  map[string]any{"epHost": "127.0.0.1", "epPort": 3200},
		"logging": []map[string]any{{
			"logRoot": ".", "logMode": "FileMode", "logFormat": "ForMachine",
		}},
		"rotation": map[string]any{
			"rpFrequencySecs": 15, "rpKeepFilesNum": 10,
			"rpLogLimitBytes": 1_000_000_000, "rpMaxAgeHours": 24,
		},
		"metricsHelp":  metrics.Path,
		"resourceFreq": nil,
	})
	require.NoError(t, err)
	configuration := writeReferenceTracerInput(
		t, inputs, "config.json", configData,
	)
	return referenceChainSyncTracerPlan{
		Profile: "chainsync-early-byron", ArtifactDirectory: artifacts,
		WorkingDirectory: working,
		Executable: referenceChainDBFile{
			Path: fixture, SHA256: executableDigest,
		},
		Configuration: configuration, MetricsHelp: metrics,
		Generation: 1, TraceForwarding: true,
		EKGPort: 3100, PrometheusPort: 3200,
		ExpectedLogDirectories: []string{"server", "explorer"},
	}
}

func rewriteReferenceTracerConfig(
	t *testing.T,
	plan *referenceChainSyncTracerPlan,
	mutate func(map[string]any),
) {
	t.Helper()
	data, err := os.ReadFile(plan.Configuration.Path)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(data, &document))
	mutate(document)
	data, err = json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(plan.Configuration.Path, data, 0o600))
	plan.Configuration.SHA256, err = experiment.FileSHA256(plan.Configuration.Path)
	require.NoError(t, err)
}

func TestReferenceTracerPlanPinsInputsAndConfiguration(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	connection, err := validateReferenceChainSyncTracerPlan(plan)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(plan.WorkingDirectory, "tracer.socket"), connection.SocketPath)
	require.Equal(t, []string{
		"--tracer-socket-path-connect", connection.SocketPath,
	}, connection.NodeArguments)
	require.Equal(t, referenceTracerEKGAddress, connection.EKGAddress)
	require.Equal(t, referenceTracerPromAddress, connection.PrometheusAddress)

	tests := map[string]func(*referenceChainSyncTracerPlan){
		"executable digest": func(plan *referenceChainSyncTracerPlan) {
			plan.Executable.SHA256 = strings.Repeat("0", 64)
		},
		"configuration digest": func(plan *referenceChainSyncTracerPlan) {
			plan.Configuration.SHA256 = strings.Repeat("0", 64)
		},
		"metrics digest": func(plan *referenceChainSyncTracerPlan) {
			plan.MetricsHelp.SHA256 = strings.Repeat("0", 64)
		},
		"non tracer profile": func(plan *referenceChainSyncTracerPlan) {
			plan.Profile = "chainsync-early-byron-notracer"
		},
		"forwarding disabled": func(plan *referenceChainSyncTracerPlan) {
			plan.TraceForwarding = false
		},
		"resources enabled": func(plan *referenceChainSyncTracerPlan) {
			plan.Tracer.WithResources = true
		},
		"timeseries enabled": func(plan *referenceChainSyncTracerPlan) {
			plan.Tracer.Timeseries = true
		},
		"incomplete log roles": func(plan *referenceChainSyncTracerPlan) {
			plan.ExpectedLogDirectories = []string{"server"}
		},
		"shared artifact and working directory": func(plan *referenceChainSyncTracerPlan) {
			plan.ArtifactDirectory = plan.WorkingDirectory
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := referenceTracerTestPlan(t)
			mutate(&plan)
			_, err := validateReferenceChainSyncTracerPlan(plan)
			require.Error(t, err)
		})
	}
}

func TestReferenceTracerPlanRejectsConfigurationDrift(t *testing.T) {
	t.Parallel()
	tests := map[string]func(map[string]any){
		"network magic": func(config map[string]any) { config["networkMagic"] = 42 },
		"socket mode": func(config map[string]any) {
			config["network"].(map[string]any)["tag"] = "ConnectTo"
		},
		"socket path": func(config map[string]any) {
			config["network"].(map[string]any)["contents"] = "/tmp/other.socket"
		},
		"ekg": func(config map[string]any) {
			config["hasEKG"].(map[string]any)["epPort"] = float64(3101)
		},
		"prometheus": func(config map[string]any) {
			config["hasPrometheus"].(map[string]any)["epHost"] = "0.0.0.0"
		},
		"logging root": func(config map[string]any) {
			config["logging"].([]any)[0].(map[string]any)["logRoot"] = "logs"
		},
		"rotation": func(config map[string]any) {
			config["rotation"].(map[string]any)["rpKeepFilesNum"] = float64(9)
		},
		"resource sampling": func(config map[string]any) { config["resourceFreq"] = 1000 },
		"timeseries": func(config map[string]any) {
			config["hasTimeseries"] = map[string]any{"epHost": "127.0.0.1", "epPort": 3400}
		},
		"extra field": func(config map[string]any) { config["verbosity"] = "Maximum" },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := referenceTracerTestPlan(t)
			rewriteReferenceTracerConfig(t, &plan, mutate)
			_, err := validateReferenceChainSyncTracerPlan(plan)
			require.ErrorContains(t, err, "configuration")
		})
	}
}

func TestReferenceTracerLifecycleOrdersNodesAndSealsArtifacts(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	wantSpec := referenceChainSyncTracerProcessSpec(plan)
	tracked := false
	plan.TrackProcess = func(process *experiment.Process) error {
		if process == nil || !reflect.DeepEqual(process.Spec, wantSpec) {
			return errors.New("reference tracer tracked the wrong generation")
		}
		if err := process.Alive(); err != nil {
			return err
		}
		tracked = true
		return nil
	}
	var recording bytes.Buffer
	journal := experiment.NewJournal(&recording)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncTracer(
		ctx, plan, journal,
		func(ctx context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !slices.Equal([]string{
				"--tracer-socket-path-connect", connection.SocketPath,
			}, connection.NodeArguments) {
				return nil, fmt.Errorf("unexpected node arguments: %v", connection.NodeArguments)
			}
			return nil, nil
		},
	)
	require.NoError(t, err)
	require.True(t, artifact.Complete)
	require.True(t, tracked)
	require.True(t, artifact.OwnerTerminated)
	require.True(t, artifact.Stdout.Complete)
	require.True(t, artifact.Stderr.Complete)
	require.Len(t, artifact.Logs, 2)
	for _, directory := range artifact.Logs {
		require.Len(t, directory.Files, 3)
		require.Equal(t, "node-2026-12-04T12-00-00.json", directory.CurrentTarget)
		require.Zero(t, directory.Files[2].Bytes)
	}
	require.NoFileExists(t, filepath.Join(plan.WorkingDirectory, "tracer.socket"))

	var kinds []string
	scanner := bufio.NewScanner(bytes.NewReader(recording.Bytes()))
	for scanner.Scan() {
		var row experiment.Record
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &row))
		kinds = append(kinds, row.Kind)
	}
	require.NoError(t, scanner.Err())
	index := func(kind string) int { return slices.Index(kinds, kind) }
	require.Less(t, index("process.start"), index("reference.tracer.nodes.start"))
	require.Less(t, index("reference.tracer.nodes.start"), index("reference.tracer.nodes.stop"))
	require.Less(t, index("reference.tracer.nodes.stop"), index("process.stop"))
	require.Less(t, index("process.stop"), index("reference.tracer.final"))
}

func TestManagedReferenceTracerReusesHardenedLifecycle(t *testing.T) {
	t.Parallel()
	service := referenceTracerTestPlan(t)
	rewriteReferenceTracerConfig(t, &service, func(config map[string]any) {
		config["networkMagic"] = float64(42)
		config["resourceFreq"] = float64(1000)
	})
	service.Tracer.WithResources = true
	process := referenceChainSyncTracerProcessSpec(service)
	plan := ManagedReferenceTracerPlan{
		Profile: "live-forwarding", Process: process,
		Configuration: ReferenceTracerInput{
			Path: service.Configuration.Path, SHA256: service.Configuration.SHA256,
		},
		MetricsHelp: ReferenceTracerInput{
			Path: service.MetricsHelp.Path, SHA256: service.MetricsHelp.SHA256,
		},
		NetworkMagic: 42, TraceForwarding: true,
		Tracer: experiment.IOProfileTracer{
			WithResources: true,
		},
		EKGPort: 3100, PrometheusPort: 3200,
		ExpectedLogDirectories: []string{"server", "explorer"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	runtime, err := startManagedReferenceTracer(
		ctx,
		plan,
		service.ArtifactDirectory,
		experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	require.Equal(t, process, runtime.process.Spec)
	bindings := []referenceTracerNodeBinding{
		{Name: "server", Identity: runtime.process.Identity, Generation: 1},
		{Name: "explorer", Identity: runtime.process.Identity, Generation: 1},
	}
	artifact, err := runtime.finish(ctx, bindings)
	require.NoError(t, err)
	require.True(t, artifact.Complete)
	require.True(t, artifact.OwnerTerminated)
	require.Len(t, artifact.Logs, 2)
	require.Len(t, artifact.RuntimeFiles, 1)
	require.Equal(
		t,
		filepath.Join(service.WorkingDirectory, "cardano-tracer.gcstats"),
		artifact.RuntimeFiles[0].Path,
	)
	for _, log := range artifact.Logs {
		require.Equal(t, runtime.process.Identity, log.Node)
		require.Equal(t, uint64(1), log.Generation)
	}
}

func TestManagedReferenceTracerReadinessBoundsMissingSocket(t *testing.T) {
	t.Parallel()
	service := referenceTracerTestPlan(t)
	noSocketExecutable := service.Executable.Path + "-no-socket"
	require.NoError(t, os.Rename(service.Executable.Path, noSocketExecutable))
	service.Executable.Path = noSocketExecutable
	process := referenceChainSyncTracerProcessSpec(service)
	plan := ManagedReferenceTracerPlan{
		Profile: "live-forwarding", Process: process,
		Configuration: ReferenceTracerInput{
			Path: service.Configuration.Path, SHA256: service.Configuration.SHA256,
		},
		MetricsHelp: ReferenceTracerInput{
			Path: service.MetricsHelp.Path, SHA256: service.MetricsHelp.SHA256,
		},
		NetworkMagic: referenceTracerNetworkMagic, TraceForwarding: true,
		EKGPort: service.EKGPort, PrometheusPort: service.PrometheusPort,
		ExpectedLogDirectories: slices.Clone(service.ExpectedLogDirectories),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	runtime, err := startManagedReferenceTracer(
		ctx,
		plan,
		service.ArtifactDirectory,
		experiment.NewJournal(io.Discard),
	)
	require.Nil(t, runtime)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestReferenceTracerLifecycleOwnsCleanupBeforeTracking(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	var tracked *experiment.Process
	plan.TrackProcess = func(process *experiment.Process) error {
		tracked = process
		return errors.New("track failed")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncTracer(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		func(context.Context, referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			return nil, errors.New("node callback ran after tracking failed")
		},
	)
	require.ErrorContains(t, err, "track failed")
	require.NotNil(t, tracked)
	require.True(t, artifact.OwnerTerminated)
	require.True(t, tracked.OwnerStopInitiated())
	require.Error(t, tracked.Alive())
}

func TestReferenceTracerLifecycleFailsWhenTracerExitsBeforeNodes(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	callbackCanceled := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncTracer(
		ctx, plan, experiment.NewJournal(io.Discard),
		func(ctx context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			client, dialErr := net.Dial("unix", connection.SocketPath)
			if dialErr != nil {
				return nil, dialErr
			}
			_, writeErr := io.WriteString(client, "exit\n")
			closeErr := client.Close()
			if err := errors.Join(writeErr, closeErr); err != nil {
				return nil, err
			}
			<-ctx.Done()
			cause := context.Cause(ctx)
			callbackCanceled <- cause
			return nil, cause
		},
	)
	require.ErrorContains(t, err, "reference tracer exited while reference nodes were running")
	require.ErrorContains(t, err, "reference tracer was not terminated by its owner")
	require.False(t, artifact.OwnerTerminated)
	require.NoError(t, ctx.Err(), "tracer exit must fail before the outer deadline")
	select {
	case callbackErr := <-callbackCanceled:
		require.ErrorContains(t, callbackErr, "reference tracer exited")
	case <-t.Context().Done():
		t.Fatal("reference tracer exit did not cancel the node callback")
	}
	require.NoFileExists(t, filepath.Join(plan.WorkingDirectory, "tracer.socket"))
}

func TestReferenceTracerLifecycleRejectsCleanExitAfterNodeCallback(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncTracer(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		func(ctx context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			client, dialErr := net.Dial("unix", connection.SocketPath)
			if dialErr != nil {
				return nil, dialErr
			}
			unixClient, ok := client.(*net.UnixConn)
			if !ok {
				return nil, errors.Join(errors.New("tracer fixture is not a Unix connection"), client.Close())
			}
			raw, rawErr := unixClient.SyscallConn()
			var peer *syscall.Ucred
			if rawErr == nil {
				rawErr = raw.Control(func(fd uintptr) {
					peer, rawErr = syscall.GetsockoptUcred(
						int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED,
					)
				})
			}
			if rawErr != nil || peer == nil {
				return nil, errors.Join(rawErr, client.Close())
			}
			_, writeErr := io.WriteString(client, "exit\n")
			if closeErr := client.Close(); writeErr != nil || closeErr != nil {
				return nil, errors.Join(writeErr, closeErr)
			}
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				_, statErr := os.Stat(filepath.Join("/proc", fmt.Sprint(peer.Pid)))
				if errors.Is(statErr, os.ErrNotExist) {
					return nil, nil
				}
				if statErr != nil {
					return nil, statErr
				}
				select {
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				case <-ticker.C:
				}
			}
		},
	)
	require.ErrorContains(t, err, "reference tracer was not terminated by its owner")
	require.False(t, artifact.OwnerTerminated)
	require.False(t, artifact.Complete)
}

func TestReferenceTracerLifecycleBoundsUncooperativeNodeDrain(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	callbackEntered := make(chan struct{})
	callbackDone := make(chan struct{})
	outer, stopOuter := context.WithTimeout(t.Context(), 20*time.Second)
	defer stopOuter()
	ctx, cancel := context.WithCancelCause(outer)
	defer cancel(nil)
	type lifecycleResult struct {
		artifact referenceTracerArtifact
		err      error
	}
	result := make(chan lifecycleResult, 1)
	go func() {
		artifact, err := runReferenceChainSyncTracer(
			ctx,
			plan,
			experiment.NewJournal(io.Discard),
			func(ctx context.Context, _ referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
				close(callbackEntered)
				defer close(callbackDone)
				<-ctx.Done()
				<-time.After(referenceTracerNodeDrain + 100*time.Millisecond)
				return nil, context.Cause(ctx)
			},
		)
		result <- lifecycleResult{artifact: artifact, err: err}
	}()
	select {
	case <-callbackEntered:
	case <-t.Context().Done():
		t.Fatal("reference tracer node callback did not start")
	}
	cancel(context.DeadlineExceeded)
	var got lifecycleResult
	select {
	case got = <-result:
	case <-t.Context().Done():
		t.Fatal("reference tracer lifecycle did not honor the bounded drain")
	}
	select {
	case <-callbackDone:
		// The lifecycle cannot seal tracer artifacts until the callback joins.
	default:
		t.Fatal("reference tracer returned before the node callback joined")
	}
	artifact, err := got.artifact, got.err
	require.ErrorContains(t, err, "bounded drain interval")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, artifact.Complete)
	require.NoFileExists(t, filepath.Join(plan.WorkingDirectory, "tracer.socket"))
	_, statErr := os.Stat(filepath.Join("/proc", fmt.Sprint(artifact.Identity.PID)))
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestReferenceTracerLifecycleRejectsSocketReplacement(t *testing.T) {
	t.Parallel()
	plan := referenceTracerTestPlan(t)
	var replacement *net.UnixListener
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncTracer(
		ctx,
		plan,
		experiment.NewJournal(io.Discard),
		func(_ context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			if err := os.Remove(connection.SocketPath); err != nil {
				return nil, err
			}
			listener, listenErr := net.ListenUnix(
				"unix",
				&net.UnixAddr{Name: connection.SocketPath, Net: "unix"},
			)
			if listenErr != nil {
				return nil, listenErr
			}
			listener.SetUnlinkOnClose(false)
			replacement = listener
			return nil, nil
		},
	)
	require.ErrorContains(t, err, "substituted reference tracer socket")
	require.NotNil(t, replacement)
	info, statErr := os.Lstat(filepath.Join(plan.WorkingDirectory, "tracer.socket"))
	require.NoError(t, statErr)
	require.NotZero(t, info.Mode()&os.ModeSocket)
	require.NoError(t, replacement.Close())
	require.NoError(t, os.Remove(filepath.Join(plan.WorkingDirectory, "tracer.socket")))
	_, statErr = os.Stat(filepath.Join("/proc", fmt.Sprint(artifact.Identity.PID)))
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func createReferenceTracerLogTree(
	t *testing.T,
	root string,
	directories []string,
) *os.File {
	t.Helper()
	for _, name := range directories {
		directory := filepath.Join(root, name)
		require.NoError(t, os.Mkdir(directory, 0o700))
		for index, filename := range []string{
			"node-2026-12-04T11-59-30.json",
			"node-2026-12-04T11-59-45.json",
			"node-2026-12-04T12-00-00.json",
		} {
			payload := fmt.Appendf(
				nil,
				"\n{\"at\":\"2026-12-04T11:59:30Z\","+
					"\"ns\":\"Resources\",\"sev\":\"Info\","+
					"\"thread\":\"1\",\"host\":%q,"+
					"\"data\":{\"kind\":\"fixture\"}}\n",
				name,
			)
			if index == 2 {
				payload = nil
			}
			require.NoError(t, os.WriteFile(
				filepath.Join(directory, filename),
				payload,
				0o600,
			))
		}
		logPath := filepath.Join(directory, "node-2026-12-04T12-00-00.json")
		require.NoError(t, os.Symlink(logPath, filepath.Join(directory, "node.json")))
	}
	rootHandle, err := openReferenceTracerRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rootHandle.Close()) })
	return rootHandle
}

func TestReferenceTracerLogCaptureRejectsFilesystemDrift(t *testing.T) {
	t.Parallel()
	directories := []string{"server", "explorer"}
	tests := map[string]func(*testing.T, string, *os.File){
		"extra root entry": func(t *testing.T, root string, _ *os.File) {
			require.NoError(t, os.WriteFile(filepath.Join(root, "extra"), nil, 0o600))
		},
		"extra log file": func(t *testing.T, root string, _ *os.File) {
			require.NoError(t, os.WriteFile(
				filepath.Join(root, "server", "unexpected.json"),
				[]byte("{\"extra\":true}\n"),
				0o600,
			))
		},
		"missing directory": func(t *testing.T, root string, _ *os.File) {
			require.NoError(t, os.RemoveAll(filepath.Join(root, "explorer")))
		},
		"missing log file": func(t *testing.T, root string, _ *os.File) {
			require.NoError(t, os.Remove(
				filepath.Join(root, "server", "node-2026-12-04T12-00-00.json"),
			))
		},
		"substituted log": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node-2026-12-04T11-59-30.json")
			require.NoError(t, os.Remove(path))
			require.NoError(t, os.Symlink("node.json", path))
		},
		"escaping current link": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node.json")
			require.NoError(t, os.Remove(path))
			require.NoError(t, os.Symlink("/tmp/elsewhere.json", path))
		},
		"truncated prior record": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node-2026-12-04T11-59-30.json")
			require.NoError(t, os.WriteFile(path, []byte(`{"torn":`), 0o600))
		},
		"truncated current record": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node-2026-12-04T12-00-00.json")
			require.NoError(t, os.WriteFile(path, []byte(`{"torn":`), 0o600))
		},
		"whitespace-only current file": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node-2026-12-04T12-00-00.json")
			require.NoError(t, os.WriteFile(path, []byte("\n \t\n"), 0o600))
		},
		"empty non-current file": func(t *testing.T, root string, _ *os.File) {
			path := filepath.Join(root, "server", "node-2026-12-04T11-59-30.json")
			require.NoError(t, os.WriteFile(path, nil, 0o600))
		},
		"all files empty": func(t *testing.T, root string, _ *os.File) {
			for _, filename := range []string{
				"node-2026-12-04T11-59-30.json",
				"node-2026-12-04T11-59-45.json",
			} {
				require.NoError(t, os.WriteFile(
					filepath.Join(root, "server", filename), nil, 0o600,
				))
			}
		},
		"multiply linked file": func(t *testing.T, root string, _ *os.File) {
			require.NoError(t, os.Link(
				filepath.Join(root, "server", "node-2026-12-04T11-59-30.json"),
				filepath.Join(root, "server", "node-2026-12-04T11-59-15.json"),
			))
		},
		"multiply linked outside tree": func(t *testing.T, root string, _ *os.File) {
			hardlink := root + "-hardlink"
			require.NoError(t, os.Link(
				filepath.Join(root, "server", "node-2026-12-04T11-59-30.json"),
				hardlink,
			))
			t.Cleanup(func() { require.NoError(t, os.Remove(hardlink)) })
		},
		"duplicate identity across roles": func(t *testing.T, root string, _ *os.File) {
			target := filepath.Join(root, "explorer", "node-2026-12-04T11-59-30.json")
			require.NoError(t, os.Remove(target))
			require.NoError(t, os.Link(
				filepath.Join(root, "server", "node-2026-12-04T11-59-30.json"),
				target,
			))
		},
		"substituted root": func(t *testing.T, root string, _ *os.File) {
			moved := root + "-moved"
			require.NoError(t, os.Rename(root, moved))
			require.NoError(t, os.Mkdir(root, 0o700))
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			rootHandle := createReferenceTracerLogTree(t, root, directories)
			mutate(t, root, rootHandle)
			_, err := captureReferenceTracerLogTree(root, rootHandle, directories)
			require.Error(t, err)
		})
	}
}

func TestReferenceTracerLogCaptureAcceptsRotatedEmptyCurrent(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	directories := []string{"server", "explorer"}
	rootHandle := createReferenceTracerLogTree(t, root, directories)
	artifacts, err := captureReferenceTracerLogTree(root, rootHandle, directories)
	require.NoError(t, err)
	require.Len(t, artifacts, 2)
	for _, directory := range artifacts {
		require.Len(t, directory.Files, 3)
		require.Equal(t, "node-2026-12-04T12-00-00.json", directory.CurrentTarget)
		require.Zero(t, directory.Files[2].Bytes)
	}
}

func TestReferenceTracerRootHandleRejectsPathReplacement(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	root := filepath.Join(parent, "tracer")
	require.NoError(t, os.Mkdir(root, 0o700))
	rootHandle, err := openReferenceTracerRoot(root)
	require.NoError(t, err)
	defer func() { require.NoError(t, rootHandle.Close()) }()
	require.NoError(t, os.Rename(root, root+"-moved"))
	require.NoError(t, os.Mkdir(root, 0o700))
	require.ErrorContains(
		t,
		verifyReferenceTracerRootPath(root, rootHandle),
		"root pathname was substituted",
	)
}

func TestReferenceTracerSocketCleanupRejectsSocketReplacement(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	rootHandle, err := openReferenceTracerRoot(root)
	require.NoError(t, err)
	defer func() { require.NoError(t, rootHandle.Close()) }()
	socket := filepath.Join(root, "tracer.socket")
	first, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	require.NoError(t, err)
	first.SetUnlinkOnClose(false)
	stat, err := referenceTracerStatAt(rootHandle, "tracer.socket", 0)
	require.NoError(t, err)
	want := referenceTracerIdentity(stat)
	require.NoError(t, first.Close())
	require.NoError(t, os.Remove(socket))
	second, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	require.NoError(t, err)
	second.SetUnlinkOnClose(false)
	require.ErrorContains(
		t,
		cleanupReferenceTracerSocket(root, rootHandle, "tracer.socket", want),
		"substituted",
	)
	info, err := os.Lstat(socket)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSocket)
	require.NoError(t, second.Close())
	require.NoError(t, os.Remove(socket))
}

func TestReferenceTracerSocketCleanupRejectsRootReplacement(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	root := filepath.Join(parent, "tracer")
	require.NoError(t, os.Mkdir(root, 0o700))
	rootHandle, err := openReferenceTracerRoot(root)
	require.NoError(t, err)
	defer func() { require.NoError(t, rootHandle.Close()) }()
	socket := filepath.Join(root, "tracer.socket")
	listener, err := net.ListenUnix(
		"unix",
		&net.UnixAddr{Name: socket, Net: "unix"},
	)
	require.NoError(t, err)
	listener.SetUnlinkOnClose(false)
	stat, err := referenceTracerStatAt(rootHandle, "tracer.socket", 0)
	require.NoError(t, err)
	want := referenceTracerIdentity(stat)
	moved := root + "-moved"
	require.NoError(t, os.Rename(root, moved))
	require.NoError(t, os.Mkdir(root, 0o700))
	require.ErrorContains(
		t,
		cleanupReferenceTracerSocket(root, rootHandle, "tracer.socket", want),
		"root substitution",
	)
	require.NoError(t, listener.Close())
	require.NoError(t, os.Remove(filepath.Join(moved, "tracer.socket")))
}
