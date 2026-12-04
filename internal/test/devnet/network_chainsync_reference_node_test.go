//go:build linux && devnet

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package devnet

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	mithrilidentity "github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

const referenceNodeFixturePrefix = "reference-node-fixture"

type referenceNodeFixtureConfig struct {
	ByronGenesisFile    string `json:"ByronGenesisFile"`
	ShelleyGenesisFile  string `json:"ShelleyGenesisFile"`
	AlonzoGenesisFile   string `json:"AlonzoGenesisFile"`
	ConwayGenesisFile   string `json:"ConwayGenesisFile"`
	DijkstraGenesisFile string `json:"DijkstraGenesisFile"`
	FixtureMode         string `json:"FixtureMode"`
}

func runReferenceNodeFixture(arguments []string) int {
	values := make(map[string]string)
	if len(arguments) < 3 || arguments[0] != "run" {
		return 2
	}
	for index := 1; index < len(arguments); index++ {
		if arguments[index] == "+RTS" {
			index += 2
			continue
		}
		if !strings.HasPrefix(arguments[index], "--") || index+1 >= len(arguments) {
			return 3
		}
		values[arguments[index]] = arguments[index+1]
		index++
	}
	role := os.Getenv("TRACE_DISPATCHER_LOGGING_HOSTNAME")
	for _, name := range []string{
		"--config", "--database-path", "--topology", "--host-addr", "--port",
		"--socket-path", "--tracer-socket-path-connect",
	} {
		if values[name] == "" {
			return 4
		}
	}
	if role == referenceNodeExplorerName &&
		values["--shutdown-on-slot-synced"] == "" {
		return 4
	}
	data, err := os.ReadFile(values["--config"])
	if err != nil {
		return 5
	}
	var config referenceNodeFixtureConfig
	if err = json.Unmarshal(data, &config); err != nil {
		return 6
	}
	for _, path := range []string{
		config.ByronGenesisFile, config.ShelleyGenesisFile,
		config.AlonzoGenesisFile, config.ConwayGenesisFile,
		config.DijkstraGenesisFile, values["--topology"],
		filepath.Join(values["--database-path"], "clean"),
	} {
		file, openErr := os.Open(path)
		if openErr != nil {
			return 7
		}
		defer file.Close() //nolint:errcheck
	}
	tcpListener, err := net.Listen(
		"tcp", net.JoinHostPort(values["--host-addr"], values["--port"]),
	)
	if err != nil {
		return 8
	}
	defer tcpListener.Close() //nolint:errcheck
	unixListener, err := net.Listen("unix", values["--socket-path"])
	if err != nil {
		return 9
	}
	unixListener.(*net.UnixListener).SetUnlinkOnClose(false)
	defer unixListener.Close() //nolint:errcheck
	tracer, err := net.Dial("unix", values["--tracer-socket-path-connect"])
	if err != nil {
		return 10
	}
	if _, err = io.WriteString(tracer, os.Getenv("TRACE_DISPATCHER_LOGGING_HOSTNAME")+"\n"); err != nil {
		_ = tracer.Close()
		return 11
	}
	if err = tracer.Close(); err != nil {
		return 12
	}
	if role == referenceNodeServerName &&
		values["--shutdown-on-slot-synced"] != "" {
		return 25
	}
	go acceptReferenceNodeFixture(tcpListener)
	targetObserved := make(chan struct{})
	var targetOnce sync.Once
	endpointAccepted := make(chan struct{})
	var endpointOnce sync.Once
	go acceptReferenceNodeTargetFixture(
		unixListener, values["--shutdown-on-slot-synced"], config.FixtureMode,
		targetObserved, &targetOnce, endpointAccepted, &endpointOnce,
	)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	if config.FixtureMode == "early-exit" {
		select {
		case <-endpointAccepted:
			return 23
		case <-signals:
			return 0
		}
	}
	if role == referenceNodeExplorerName {
		select {
		case <-targetObserved:
			if err = writeReferenceNodeFixtureOutputs(
				values["--database-path"], values["--shutdown-on-slot-synced"],
				config.FixtureMode,
			); err != nil {
				return 13
			}
			if config.FixtureMode == "exit-error-after-evidence" {
				return 24
			}
			return 0
		case <-signals:
			return 0
		}
	}
	<-signals
	if err = os.WriteFile("cardano-node.gcstats", []byte("server\n"), 0o600); err != nil {
		return 14
	}
	return 0
}

func acceptReferenceNodeFixture(listener net.Listener) {
	for {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		_ = connection.Close()
	}
}

func acceptReferenceNodeTargetFixture(
	listener net.Listener,
	shutdownSlot string,
	mode string,
	targetObserved chan struct{},
	once *sync.Once,
	endpointAccepted chan struct{},
	endpointOnce *sync.Once,
) {
	for {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		endpointOnce.Do(func() { close(endpointAccepted) })
		payload, _ := io.ReadAll(connection)
		if string(payload) == "observe\n" {
			if mode != "exit-zero" {
				target, targetErr := referenceNodeFixtureTarget(shutdownSlot)
				if targetErr == nil {
					if err := json.NewEncoder(connection).Encode(target); err != nil {
						_ = connection.Close()
						continue
					}
				}
			}
			once.Do(func() { close(targetObserved) })
		}
		_ = connection.Close()
	}
}

func referenceNodeFixtureTarget(slotText string) (mithrilidentity.Point, error) {
	slot, err := strconv.ParseUint(slotText, 10, 64)
	if err != nil {
		return mithrilidentity.Point{}, err
	}
	for _, profile := range experiment.IOProfileCatalog() {
		if profile.ChainSyncReference != nil &&
			profile.ChainSyncReference.ShutdownOnSlotSynced == slot {
			return profile.ChainSyncReference.ChainDBServer.CertifiedPrefix.Tip, nil
		}
	}
	return mithrilidentity.Point{}, errors.New("unknown fixture target")
}

func writeReferenceNodeFixtureOutputs(database, shutdownSlot, mode string) error {
	if err := os.WriteFile("cardano-node.gcstats", []byte("explorer\n"), 0o600); err != nil {
		return err
	}
	target, err := referenceNodeFixtureTarget(shutdownSlot)
	if err != nil {
		return err
	}
	if mode == "tamper-prepared" {
		entries, readErr := os.ReadDir(filepath.Join(database, "ledger"))
		if readErr != nil || len(entries) == 0 {
			return errors.Join(errors.New("missing prepared snapshot"), readErr)
		}
		return os.WriteFile(
			filepath.Join(database, "ledger", entries[0].Name()), []byte("changed"), 0o600,
		)
	}
	if mode == "no-runtime" {
		return nil
	}
	return os.WriteFile(
		filepath.Join(database, "ledger", strconv.FormatUint(target.Slot+1, 10)),
		[]byte(target.Hash+"\n"), 0o600,
	)
}

func referenceNodeTestPlan(
	t *testing.T,
	serverMode string,
) (referenceChainSyncNodePlan, referenceChainSyncTracerConnection) {
	return referenceNodeTestPlanWithTracer(t, serverMode, true)
}

func referenceNodeTestPlanWithTracer(
	t *testing.T,
	serverMode string,
	startTracer bool,
) (referenceChainSyncNodePlan, referenceChainSyncTracerConnection) {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "dingo-rn-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(root)) })
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)
	artifacts := filepath.Join(root, "artifacts")
	genesis := filepath.Join(artifacts, "genesis")
	inputs := filepath.Join(artifacts, "inputs")
	preparation := filepath.Join(artifacts, "preparation")
	for _, directory := range []string{artifacts, genesis, inputs, preparation} {
		require.NoError(t, os.Mkdir(directory, 0o700))
	}
	genesisFiles := referenceChainDBGenesis{
		Byron:   writeReferenceChainDBInput(t, genesis, "genesis.byron.json", []byte(`{"era":"byron"}`)),
		Shelley: writeReferenceChainDBInput(t, genesis, "genesis.shelley.json", []byte(`{"era":"shelley"}`)),
		Alonzo:  writeReferenceChainDBInput(t, genesis, "genesis.alonzo.json", []byte(`{"era":"alonzo"}`)),
		Conway:  writeReferenceChainDBInput(t, genesis, "genesis.conway.json", []byte(`{"era":"conway"}`)),
	}
	dijkstra := writeReferenceChainDBInput(
		t, genesis, "genesis.dijkstra.json", []byte(`{"era":"dijkstra"}`),
	)
	executable, err := os.Executable()
	require.NoError(t, err)
	fixture := filepath.Join(inputs, "cardano-node")
	require.NoError(t, os.Link(executable, fixture))
	executableDigest, err := experiment.FileSHA256(fixture)
	require.NoError(t, err)
	executableFile := referenceChainDBFile{Path: fixture, SHA256: executableDigest}
	resources, err := acquireReferenceNodeResourceLease(artifacts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, resources.Close()) })
	serverPort, explorerPort := resources.ChainDBServerPort, resources.ExplorerPort
	makeRole := func(roleName string, mode string) referenceChainSyncNodeRolePlan {
		role := referenceChainDBRole(t, "chainsync-early-byron", roleName)
		name := referenceNodeExplorerName
		if roleName == experiment.IOProfileChainSyncRoleChainDBServer {
			name = referenceNodeServerName
		}
		working := filepath.Join(artifacts, name)
		require.NoError(t, os.Mkdir(working, 0o700))
		analyzerDirectory := filepath.Join(preparation, name)
		require.NoError(t, os.Mkdir(analyzerDirectory, 0o700))
		databasePlan := referenceChainDBPlan{
			Role: role, Destination: filepath.Join(working, "db"),
			ArtifactDirectory: artifacts, WorkingDirectory: analyzerDirectory,
			Executable: writeReferenceChainDBAnalyzer(
				t, analyzerDirectory, role.LedgerSnapshotSlot,
				role.CertifiedPrefix.Tip.Slot, nil, "success",
			),
			Generation: 1, Genesis: genesisFiles,
		}
		prefix := referenceChainDBPrefix(role)
		result, prepareErr := runReferenceChainDBPreparation(t, databasePlan, prefix)
		require.NoError(t, prepareErr)
		configData, marshalErr := json.Marshal(
			referenceNodeTestConfig(name, mode, genesisFiles, dijkstra),
		)
		require.NoError(t, marshalErr)
		topology := map[string]any{
			"bootstrapPeers": nil, "localRoots": []any{},
			"publicRoots": []any{}, "useLedgerAfterSlot": -1,
		}
		if roleName == experiment.IOProfileChainSyncRoleExplorer {
			topology["localRoots"] = []any{map[string]any{
				"accessPoints": []any{map[string]any{
					"address": referenceNodeHost, "port": serverPort,
				}},
				"advertise": false, "trustable": true, "valency": 1,
			}}
		}
		topologyData, marshalErr := json.Marshal(topology)
		require.NoError(t, marshalErr)
		return referenceChainSyncNodeRolePlan{
			WorkingDirectory: working, Executable: executableFile,
			Configuration:   writeReferenceChainDBInput(t, working, "config.json", configData),
			Topology:        writeReferenceChainDBInput(t, working, "topology.json", topologyData),
			DijkstraGenesis: dijkstra, DatabasePlan: databasePlan,
			DatabasePrefix: prefix, DatabaseResult: result, Generation: 1,
		}
	}
	tracerDirectory := filepath.Join(artifacts, "tracer")
	tracerSocket := filepath.Join(tracerDirectory, "tracer.socket")
	if startTracer {
		require.NoError(t, os.Mkdir(tracerDirectory, 0o700))
		listener, listenErr := net.Listen("unix", tracerSocket)
		require.NoError(t, listenErr)
		listener.(*net.UnixListener).SetUnlinkOnClose(true)
		t.Cleanup(func() {
			closeErr := listener.Close()
			if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
				require.NoError(t, closeErr)
			}
		})
		go acceptReferenceNodeFixture(listener)
	}
	plan := referenceChainSyncNodePlan{
		Profile: "chainsync-early-byron", ArtifactDirectory: artifacts,
		ReadinessTimeout: 5 * time.Second, DrainTimeout: 5 * time.Second,
		ChainDBServerPort: serverPort, ExplorerPort: explorerPort,
		Resources:           resources,
		StartTargetObserver: startReferenceNodeFixtureTargetObserver,
		ChainDBServer:       makeRole(experiment.IOProfileChainSyncRoleChainDBServer, serverMode),
		Explorer:            makeRole(experiment.IOProfileChainSyncRoleExplorer, "success"),
	}
	return plan, referenceChainSyncTracerConnection{
		SocketPath:    tracerSocket,
		NodeArguments: []string{"--tracer-socket-path-connect", tracerSocket},
	}
}

func referenceNodeTestConfig(
	name string,
	mode string,
	genesis referenceChainDBGenesis,
	dijkstra referenceChainDBFile,
) map[string]any {
	return map[string]any{
		"ByronGenesisFile": genesis.Byron.Path, "ShelleyGenesisFile": genesis.Shelley.Path,
		"AlonzoGenesisFile": genesis.Alonzo.Path, "ConwayGenesisFile": genesis.Conway.Path,
		"DijkstraGenesisFile": dijkstra.Path,
		"ByronGenesisHash":    "5f20df933584822601f9e3f8c024eb5eb252fe8cefb24d1317dc3d432e940ebb",
		"ShelleyGenesisHash":  referenceChainDBShelleyGenesisHash,
		"AlonzoGenesisHash":   "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
		"Protocol":            "Cardano", "RequiresNetworkMagic": "RequiresNoMagic",
		"ChainSyncIdleTimeout": 0, "PeerSharing": false, "SnapshotInterval": 4230,
		"ExperimentalHardForksEnabled":       true,
		"ExperimentalProtocolsEnabled":       true,
		"EnableP2P":                          true,
		"SyncTargetNumberOfActivePeers":      15,
		"SyncTargetNumberOfEstablishedPeers": 40,
		"TargetNumberOfActivePeers":          15,
		"TargetNumberOfEstablishedPeers":     40,
		"LastKnownBlockVersion-Major":        3,
		"TraceOptionNodeName":                name, "TraceOptionResourceFrequency": 1000,
		"TraceOptionForwarder": map[string]any{"queueSize": 192},
		"TraceOptions":         referenceNodeCanonicalTraceOptions(),
		"LedgerDB": map[string]any{"Snapshots": map[string]any{
			"SnapshotInterval": 4230, "SlotOffset": 1000, "RateLimit": 0,
			"MinDelay": 0, "MaxDelay": 0,
		}},
		"FixtureMode": mode,
	}
}

type referenceNodeFixtureTargetObserver struct {
	ctx        context.Context
	cancel     context.CancelFunc
	socket     string
	target     mithrilidentity.Point
	started    time.Time
	controller experiment.ProcessIdentity
	journal    *experiment.Journal
	process    chan *experiment.Process
	release    chan func(referenceNodeTargetEvidence) error
	result     chan referenceNodeTargetResult
	stopOnce   sync.Once
}

type referenceNodeFixtureEvidence struct {
	mu         sync.Mutex
	events     []string
	processes  map[string]*experiment.Process
	endErr     error
	endStarted chan struct{}
	releaseEnd chan struct{}
	endOnce    sync.Once
}

func (e *referenceNodeFixtureEvidence) Track(process *experiment.Process) error {
	if process == nil || process.Spec.Generation != 1 {
		return errors.New("fixture evidence received the wrong process generation")
	}
	if err := process.Alive(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.processes == nil {
		e.processes = make(map[string]*experiment.Process, 2)
	}
	if e.processes[process.Spec.Name] != nil {
		return errors.New("fixture evidence tracked a process twice")
	}
	e.processes[process.Spec.Name] = process
	e.events = append(e.events, "track-"+process.Spec.Name)
	return nil
}

func (e *referenceNodeFixtureEvidence) Ready(
	mithrilidentity.Prefix,
	mithrilidentity.Prefix,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.processes) != 2 {
		return errors.New("fixture evidence readiness lacks both nodes")
	}
	e.events = append(e.events, "ready")
	return nil
}

func (e *referenceNodeFixtureEvidence) Start() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, "start")
	return nil
}

func (e *referenceNodeFixtureEvidence) End(
	referenceNodeTargetEvidence,
) error {
	if e.endStarted != nil {
		e.endOnce.Do(func() { close(e.endStarted) })
	}
	if e.releaseEnd != nil {
		<-e.releaseEnd
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, process := range e.processes {
		var err error
		if process.Spec.WaitBeforeReap {
			wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = process.AwaitTerminal(wait)
			cancel()
		} else {
			err = process.Alive()
		}
		if err != nil {
			return fmt.Errorf(
				"fixture evidence process %s lacks its final boundary: %w",
				process.Spec.Name,
				err,
			)
		}
	}
	e.events = append(e.events, "end")
	return e.endErr
}

func (e *referenceNodeFixtureEvidence) Events() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

func (e *referenceNodeFixtureEvidence) Process(
	name string,
) *experiment.Process {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.processes[name]
}

func startReferenceNodeFixtureTargetObserver(
	ctx context.Context,
	socket string,
	target mithrilidentity.Point,
	journal *experiment.Journal,
) (referenceNodeTargetObserver, error) {
	controller, err := experiment.InspectProcess(os.Getpid())
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx) //nolint:gosec // cancellation ownership is transferred to the observer
	observer := &referenceNodeFixtureTargetObserver{
		ctx: runCtx, cancel: cancel, socket: socket, target: target,
		started: time.Now(), controller: controller, journal: journal,
		process: make(chan *experiment.Process, 1),
		release: make(chan func(referenceNodeTargetEvidence) error, 1),
		result:  make(chan referenceNodeTargetResult, 1),
	}
	go observer.run()
	return observer, nil
}

func (o *referenceNodeFixtureTargetObserver) run() {
	var connection net.Conn
	for connection == nil {
		candidate, err := (&net.Dialer{}).DialContext(o.ctx, "unix", o.socket)
		if err == nil {
			connection = candidate
			break
		}
		select {
		case <-o.ctx.Done():
			o.result <- referenceNodeTargetResult{Err: context.Cause(o.ctx)}
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
	stop := context.AfterFunc(o.ctx, func() { _ = connection.Close() })
	defer stop()
	var process *experiment.Process
	select {
	case process = <-o.process:
	case <-o.ctx.Done():
		o.result <- referenceNodeTargetResult{Err: context.Cause(o.ctx)}
		return
	}
	if _, err := io.WriteString(connection, "observe\n"); err != nil {
		o.result <- referenceNodeTargetResult{Err: errors.Join(err, connection.Close())}
		return
	}
	if unix, ok := connection.(*net.UnixConn); ok {
		if err := unix.CloseWrite(); err != nil {
			o.result <- referenceNodeTargetResult{Err: errors.Join(err, connection.Close())}
			return
		}
	}
	var point mithrilidentity.Point
	err := errors.Join(json.NewDecoder(connection).Decode(&point), connection.Close())
	if err != nil {
		o.result <- referenceNodeTargetResult{Err: err}
		return
	}
	if point != o.target {
		o.result <- referenceNodeTargetResult{Err: fmt.Errorf("unexpected target: %+v", point)}
		return
	}
	observed := time.Now()
	hash, err := hex.DecodeString(o.target.Hash)
	if err != nil {
		o.result <- referenceNodeTargetResult{Err: err}
		return
	}
	if err = o.journal.Append(
		referenceNodeExplorerName+".selected_chain",
		1,
		"chain.roll_forward",
		observed,
		referenceArtifactSelectedChainData{
			Header:    ObservedHeader{Slot: o.target.Slot, Hash: hash},
			BlockType: 1,
			BlockCBOR: []byte{1},
			Endpoint:  o.socket,
			Peer: &ChainPeerIdentity{
				Credentials: experiment.UnixPeerCredentials{
					PID: process.Identity.PID,
				},
				Process: process.Identity,
			},
		},
	); err != nil {
		o.result <- referenceNodeTargetResult{Err: err}
		return
	}
	evidence := referenceNodeTargetEvidence{
		Source: "node-to-client", Endpoint: o.socket, Session: 1,
		Occurrence: 1, Point: o.target, ObservedAt: observed.UTC(),
		ObservedMonotonicNS: observed.Sub(o.started).Nanoseconds(),
		Controller:          o.controller,
		PeerCredentials: experiment.UnixPeerCredentials{
			PID: process.Identity.PID,
		},
		Process:           process.Identity,
		ProcessGeneration: process.Spec.Generation,
		HostClock:         experiment.ReadHostClockPair(),
		Clock: experiment.ClockQuality{
			At: time.Now().UTC(), Synchronized: true,
		},
		observerStarted: o.started,
	}
	var release func(referenceNodeTargetEvidence) error
	select {
	case release = <-o.release:
	case <-o.ctx.Done():
		o.result <- referenceNodeTargetResult{Err: context.Cause(o.ctx)}
		return
	}
	if err = release(evidence); err != nil {
		o.result <- referenceNodeTargetResult{Err: err}
		return
	}
	o.result <- referenceNodeTargetResult{Evidence: evidence}
}

func (o *referenceNodeFixtureTargetObserver) Bind(process *experiment.Process) error {
	if process == nil {
		return errors.New("fixture target observer lacks process")
	}
	select {
	case o.process <- process:
		return nil
	default:
		return errors.New("fixture target observer process changed")
	}
}

func (o *referenceNodeFixtureTargetObserver) Release(
	onTarget func(referenceNodeTargetEvidence) error,
) error {
	if onTarget == nil {
		return errors.New("fixture target observer release callback is nil")
	}
	select {
	case o.release <- onTarget:
		return nil
	default:
		return errors.New("fixture target observer was released more than once")
	}
}

func (o *referenceNodeFixtureTargetObserver) Wait(
	ctx context.Context,
) (referenceNodeTargetEvidence, error) {
	select {
	case result := <-o.result:
		return result.Evidence, result.Err
	case <-ctx.Done():
		select {
		case result := <-o.result:
			return result.Evidence, result.Err
		default:
			return referenceNodeTargetEvidence{}, context.Cause(ctx)
		}
	}
}

func (o *referenceNodeFixtureTargetObserver) Stop() {
	o.stopOnce.Do(o.cancel)
}

type mutatingReferenceNodeTargetObserver struct {
	referenceNodeTargetObserver
	mutate func(referenceNodeTargetEvidence) referenceNodeTargetEvidence
}

type exitFirstReferenceNodeTargetObserver struct {
	referenceNodeTargetObserver
	process *experiment.Process
}

func (o *exitFirstReferenceNodeTargetObserver) Bind(
	process *experiment.Process,
) error {
	if err := o.referenceNodeTargetObserver.Bind(process); err != nil {
		return err
	}
	o.process = process
	return nil
}

func (o *exitFirstReferenceNodeTargetObserver) Wait(
	ctx context.Context,
) (referenceNodeTargetEvidence, error) {
	evidence, err := o.referenceNodeTargetObserver.Wait(ctx)
	if err != nil {
		return evidence, err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, completed := o.process.CompletionTime(); completed {
			return evidence, nil
		}
		select {
		case <-ctx.Done():
			return referenceNodeTargetEvidence{}, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func (o mutatingReferenceNodeTargetObserver) Wait(
	ctx context.Context,
) (referenceNodeTargetEvidence, error) {
	evidence, err := o.referenceNodeTargetObserver.Wait(ctx)
	if err == nil {
		evidence = o.mutate(evidence)
	}
	return evidence, err
}

func mutateReferenceNodeTargetObserver(
	start referenceNodeTargetObserverFactory,
	mutate func(referenceNodeTargetEvidence) referenceNodeTargetEvidence,
) referenceNodeTargetObserverFactory {
	return func(
		ctx context.Context,
		socket string,
		target mithrilidentity.Point,
		journal *experiment.Journal,
	) (referenceNodeTargetObserver, error) {
		observer, err := start(ctx, socket, target, journal)
		if err != nil {
			return nil, err
		}
		return mutatingReferenceNodeTargetObserver{
			referenceNodeTargetObserver: observer,
			mutate:                      mutate,
		}, nil
	}
}

func rewriteReferenceNodeConfig(
	t *testing.T,
	role *referenceChainSyncNodeRolePlan,
	mutate func(map[string]any),
) {
	t.Helper()
	data, err := os.ReadFile(role.Configuration.Path)
	require.NoError(t, err)
	var config map[string]any
	require.NoError(t, json.Unmarshal(data, &config))
	mutate(config)
	data, err = json.Marshal(config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(role.Configuration.Path, data, 0o600))
	role.Configuration.SHA256, err = experiment.FileSHA256(role.Configuration.Path)
	require.NoError(t, err)
}

func rewriteReferenceNodeFixtureMode(
	t *testing.T,
	role *referenceChainSyncNodeRolePlan,
	mode string,
) {
	rewriteReferenceNodeConfig(t, role, func(config map[string]any) {
		config["FixtureMode"] = mode
	})
}

func rewriteReferenceNodeTopology(
	t *testing.T,
	role *referenceChainSyncNodeRolePlan,
	mutate func(map[string]any),
) {
	t.Helper()
	data, err := os.ReadFile(role.Topology.Path)
	require.NoError(t, err)
	var topology map[string]any
	require.NoError(t, json.Unmarshal(data, &topology))
	mutate(topology)
	data, err = json.Marshal(topology)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(role.Topology.Path, data, 0o600))
	role.Topology.SHA256, err = experiment.FileSHA256(role.Topology.Path)
	require.NoError(t, err)
}

func TestReferenceNodePlanPinsWorkbenchProcessesAndPreparedDatabases(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	require.Len(t, referenceNodeCanonicalTraceOptions(), 66)
	server, explorer, err := validateReferenceChainSyncNodePlan(plan, tracer)
	require.NoError(t, err)
	require.Equal(t, []string{
		"run", "--config", plan.ChainDBServer.Configuration.Path,
		"--database-path", plan.ChainDBServer.DatabaseResult.Destination,
		"--topology", plan.ChainDBServer.Topology.Path,
		"--host-addr", referenceNodeHost,
		"--port", strconv.FormatUint(uint64(plan.ChainDBServerPort), 10),
		"--socket-path", filepath.Join(plan.ChainDBServer.WorkingDirectory, "node.socket"),
		"--tracer-socket-path-connect", tracer.SocketPath,
		"+RTS", "-scardano-node.gcstats", "-RTS",
	}, server.spec.Arguments)
	require.Equal(t, fmt.Sprintf("127.0.0.1:%d", plan.ExplorerPort), explorer.address)
	require.Equal(t, []string{"--shutdown-on-slot-synced", "237599"}, explorer.spec.Arguments[len(explorer.spec.Arguments)-2:])
	require.False(t, server.spec.WaitBeforeReap)
	require.True(t, explorer.spec.WaitBeforeReap)
	require.Equal(t, []string{"TRACE_DISPATCHER_LOGGING_HOSTNAME=node-0"}, server.spec.Environment)
	require.Len(t, server.spec.InputFiles, 7)
	plan.ChainDBServer.Configuration.SHA256 = strings.Repeat("0", 64)
	_, _, err = validateReferenceChainSyncNodePlan(plan, tracer)
	require.ErrorContains(t, err, "input digest mismatch")
	plan.ChainDBServer.Configuration.SHA256, err = experiment.FileSHA256(plan.ChainDBServer.Configuration.Path)
	require.NoError(t, err)
	plan.Explorer.DatabaseResult.SnapshotInfoData = []byte("changed")
	_, _, err = validateReferenceChainSyncNodePlan(plan, tracer)
	require.ErrorContains(t, err, "prepared ChainDB")
}

func TestReferenceNodePlanRequiresLiveResourceLease(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	require.NoError(t, plan.Resources.Close())
	_, _, err := validateReferenceChainSyncNodePlan(plan, tracer)
	require.ErrorContains(t, err, "resource lease differs")
}

func TestReferenceNodeLifecycleClosesResourcesWithoutDeadline(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	serverPort, explorerPort := plan.ChainDBServerPort, plan.ExplorerPort
	_, err := runReferenceChainSyncNodes(
		context.Background(),
		plan,
		tracer,
		experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "requires a declared deadline")
	require.Error(t, plan.Resources.Validate(
		plan.ArtifactDirectory,
		serverPort,
		explorerPort,
	))
}

func TestReferenceNodeLifecycleClosesResourcesForInvalidPlan(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	serverPort, explorerPort := plan.ChainDBServerPort, plan.ExplorerPort
	plan.ExplorerPort = plan.ChainDBServerPort
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := runReferenceChainSyncNodes(
		ctx,
		plan,
		tracer,
		experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "incomplete reference node lifecycle declaration")
	require.Error(t, plan.Resources.Validate(
		plan.ArtifactDirectory,
		serverPort,
		explorerPort,
	))
}

func TestReferenceNodeLifecycleRetainsEarlyResourceCleanupError(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	require.NoError(t, plan.Resources.file.Close())
	_, err := runReferenceChainSyncNodes(
		context.Background(),
		plan,
		tracer,
		experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "requires a declared deadline")
	require.ErrorContains(t, err, "bad file descriptor")
}

func TestReferenceNodePlanRejectsRehashedSemanticDrift(t *testing.T) {
	tests := map[string]func(map[string]any){
		"node name":          func(c map[string]any) { c["TraceOptionNodeName"] = "other" },
		"resource frequency": func(c map[string]any) { c["TraceOptionResourceFrequency"] = 42 },
		"forwarder queue":    func(c map[string]any) { c["TraceOptionForwarder"].(map[string]any)["queueSize"] = 1 },
		"trace sinks": func(c map[string]any) {
			c["TraceOptions"].(map[string]any)[""].(map[string]any)["backends"] = []any{"Forwarder"}
		},
		"trace namespace": func(c map[string]any) {
			delete(c["TraceOptions"].(map[string]any), "BlockFetch.Client")
		},
		"trace detail": func(c map[string]any) {
			c["TraceOptions"].(map[string]any)["Net.PeerSelection.Counters"].(map[string]any)["detail"] = "DDetailed"
		},
		"trace option extension": func(c map[string]any) {
			c["TraceOptions"].(map[string]any)["BlockFetch.Client"].(map[string]any)["unexpected"] = true
		},
		"hard forks": func(c map[string]any) { c["ExperimentalHardForksEnabled"] = false },
		"protocols":  func(c map[string]any) { c["ExperimentalProtocolsEnabled"] = false },
		"p2p":        func(c map[string]any) { c["EnableP2P"] = false },
		"sync active peers": func(c map[string]any) {
			c["SyncTargetNumberOfActivePeers"] = 14
		},
		"sync established peers": func(c map[string]any) {
			c["SyncTargetNumberOfEstablishedPeers"] = 39
		},
		"active peers": func(c map[string]any) { c["TargetNumberOfActivePeers"] = 14 },
		"established peers": func(c map[string]any) {
			c["TargetNumberOfEstablishedPeers"] = 39
		},
		"block version":   func(c map[string]any) { c["LastKnownBlockVersion-Major"] = 2 },
		"idle timeout":    func(c map[string]any) { c["ChainSyncIdleTimeout"] = 1 },
		"peer sharing":    func(c map[string]any) { c["PeerSharing"] = true },
		"snapshot offset": func(c map[string]any) { c["LedgerDB"].(map[string]any)["Snapshots"].(map[string]any)["SlotOffset"] = 2 },
		"snapshot retention": func(c map[string]any) {
			c["LedgerDB"].(map[string]any)["Snapshots"].(map[string]any)["NumOfDiskSnapshots"] = 3
		},
		"missing minimum delay": func(c map[string]any) {
			delete(c["LedgerDB"].(map[string]any)["Snapshots"].(map[string]any), "MinDelay")
		},
		"genesis hash": func(c map[string]any) { c["ByronGenesisHash"] = strings.Repeat("0", 64) },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			plan, tracer := referenceNodeTestPlan(t, "success")
			rewriteReferenceNodeConfig(t, &plan.ChainDBServer, mutate)
			_, _, err := validateReferenceChainSyncNodePlan(plan, tracer)
			require.ErrorContains(t, err, "Workbench semantics")
		})
	}
}

func TestReferenceNodePlanRejectsPortTopologyAndLayoutDrift(t *testing.T) {
	tests := map[string]func(*referenceChainSyncNodePlan, *referenceChainSyncTracerConnection){
		"duplicate ports": func(p *referenceChainSyncNodePlan, _ *referenceChainSyncTracerConnection) {
			p.ExplorerPort = p.ChainDBServerPort
		},
		"tracer outside root": func(p *referenceChainSyncNodePlan, c *referenceChainSyncTracerConnection) {
			c.SocketPath = filepath.Join(filepath.Dir(p.ArtifactDirectory), "tracer.socket")
			c.NodeArguments[1] = c.SocketPath
		},
		"role workdir overlap": func(p *referenceChainSyncNodePlan, _ *referenceChainSyncTracerConnection) {
			p.Explorer.WorkingDirectory = p.ChainDBServer.WorkingDirectory
		},
		"role database overlap": func(p *referenceChainSyncNodePlan, _ *referenceChainSyncTracerConnection) {
			p.Explorer.DatabaseResult.Destination = p.ChainDBServer.DatabaseResult.Destination
		},
		"role input overlap": func(p *referenceChainSyncNodePlan, _ *referenceChainSyncTracerConnection) {
			p.Explorer.Configuration = p.ChainDBServer.Configuration
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			plan, tracer := referenceNodeTestPlan(t, "success")
			mutate(&plan, &tracer)
			_, _, err := validateReferenceChainSyncNodePlan(plan, tracer)
			require.Error(t, err)
		})
	}
	plan, tracer := referenceNodeTestPlan(t, "success")
	data, err := os.ReadFile(plan.Explorer.Topology.Path)
	require.NoError(t, err)
	var topology map[string]any
	require.NoError(t, json.Unmarshal(data, &topology))
	topology["localRoots"].([]any)[0].(map[string]any)["accessPoints"].([]any)[0].(map[string]any)["port"] = plan.ExplorerPort
	data, err = json.Marshal(topology)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(plan.Explorer.Topology.Path, data, 0o600))
	plan.Explorer.Topology.SHA256, err = experiment.FileSHA256(plan.Explorer.Topology.Path)
	require.NoError(t, err)
	_, _, err = validateReferenceChainSyncNodePlan(plan, tracer)
	require.ErrorContains(t, err, "exact ChainDB server")

	plan, tracer = referenceNodeTestPlan(t, "success")
	data, err = os.ReadFile(plan.Explorer.Topology.Path)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &topology))
	delete(topology["localRoots"].([]any)[0].(map[string]any), "advertise")
	data, err = json.Marshal(topology)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(plan.Explorer.Topology.Path, data, 0o600))
	plan.Explorer.Topology.SHA256, err = experiment.FileSHA256(plan.Explorer.Topology.Path)
	require.NoError(t, err)
	_, _, err = validateReferenceChainSyncNodePlan(plan, tracer)
	require.ErrorContains(t, err, "exact ChainDB server")
}

func TestReferenceNodePlanRequiresNullBootstrapPeers(t *testing.T) {
	tests := map[string]func(map[string]any){
		"missing": func(topology map[string]any) {
			delete(topology, "bootstrapPeers")
		},
		"empty list": func(topology map[string]any) {
			topology["bootstrapPeers"] = []any{}
		},
		"peer": func(topology map[string]any) {
			topology["bootstrapPeers"] = []any{map[string]any{
				"address": "127.0.0.1", "port": 1,
			}}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			plan, tracer := referenceNodeTestPlan(t, "success")
			rewriteReferenceNodeTopology(t, &plan.Explorer, mutate)
			_, _, err := validateReferenceChainSyncNodePlan(plan, tracer)
			require.ErrorContains(t, err, "bootstrapPeers null")
		})
	}
}

func TestReferenceNodeLifecycleOwnsReadinessCompletionAndEvidence(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	journalData := &strings.Builder{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(ctx, plan, tracer, experiment.NewJournal(journalData))
	require.NoError(t, err)
	require.True(t, artifact.Complete)
	require.True(t, artifact.ChainDBServer.OwnerTerminated)
	require.True(t, artifact.Explorer.NaturalTargetTermination)
	require.False(t, artifact.Explorer.OwnerTerminated)
	require.Equal(t, "node-to-client", artifact.Explorer.Target.Source)
	require.Equal(t, referenceChainSyncProfile(plan.Profile).ChainDBServer.CertifiedPrefix.Tip, artifact.Explorer.Target.Point)
	require.Positive(t, artifact.Explorer.Target.Session)
	require.Positive(t, artifact.Explorer.Target.Occurrence)
	require.Equal(t, plan.Explorer.Generation, artifact.Explorer.Target.ProcessGeneration)
	require.Equal(t, artifact.Explorer.Process, artifact.Explorer.Target.Process)
	require.Equal(t, artifact.Explorer.Process.PID, artifact.Explorer.Target.PeerCredentials.PID)
	require.Equal(t, artifact.Explorer.Target.Controller.BootID, artifact.Explorer.Target.Process.BootID)
	require.Equal(t, artifact.Explorer.Target.Controller.NetworkNamespace, artifact.Explorer.Target.Process.NetworkNamespace)
	require.Equal(t, artifact.Explorer.Target.Controller.TimeNamespace, artifact.Explorer.Target.Process.TimeNamespace)
	require.Empty(t, artifact.Explorer.Target.HostClock.Error)
	require.NotZero(t, artifact.Explorer.Target.Clock.At)
	require.False(t, artifact.Explorer.ExitedAt.IsZero())
	require.False(t, artifact.Explorer.Target.ObservedAt.After(artifact.Explorer.ExitedAt))
	require.LessOrEqual(t, artifact.Explorer.Target.ObservedMonotonicNS, artifact.Explorer.ExitedMonotonicNS)
	require.NotEmpty(t, artifact.ChainDBServer.PreparedLedgerSnapshots)
	require.NotEmpty(t, artifact.ChainDBServer.SnapshotInfoSHA256)
	require.NotEmpty(t, artifact.ChainDBServer.GCStats.SHA256)
	require.Len(t, artifact.Explorer.RuntimeLedger, 1)
	require.NotEmpty(t, artifact.Explorer.RuntimeLedger[0].SHA256)
	require.Contains(t, journalData.String(), `"kind":"reference.nodes.final"`)
}

func TestReferenceNodeLifecycleKeepsPreparedServerAliveThroughTargetExit(
	t *testing.T,
) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	evidence := &referenceNodeFixtureEvidence{}
	plan.Evidence = evidence
	journalData := &strings.Builder{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx,
		plan,
		tracer,
		experiment.NewJournal(journalData),
	)
	require.NoError(t, err)
	require.True(t, artifact.Explorer.NaturalTargetTermination)
	require.Equal(t, []string{
		"track-node-0",
		"track-explorer",
		"ready",
		"start",
		"end",
	}, evidence.Events())
	require.Contains(t, journalData.String(), `"kind":"reference.target.final"`)
}

func TestReferenceNodeLifecycleRetainsTerminalExitUntilEvidenceEnds(
	t *testing.T,
) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	evidence := &referenceNodeFixtureEvidence{
		endStarted: make(chan struct{}),
		releaseEnd: make(chan struct{}),
	}
	released := false
	defer func() {
		if !released {
			close(evidence.releaseEnd)
		}
	}()
	plan.Evidence = evidence
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	type result struct {
		artifact referenceNodeLifecycleArtifact
		err      error
	}
	done := make(chan result, 1)
	go func() {
		artifact, err := runReferenceChainSyncNodes(
			ctx,
			plan,
			tracer,
			experiment.NewJournal(io.Discard),
		)
		done <- result{artifact: artifact, err: err}
	}()
	select {
	case <-evidence.endStarted:
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
	explorer := evidence.Process(referenceNodeExplorerName)
	require.NotNil(t, explorer)
	require.NoError(t, explorer.AwaitTerminal(ctx))
	require.Never(t, func() bool {
		_, completed := explorer.CompletionTime()
		return completed
	}, 250*time.Millisecond, 10*time.Millisecond)
	close(evidence.releaseEnd)
	released = true
	outcome := <-done
	require.NoError(t, outcome.err)
	require.True(t, outcome.artifact.Explorer.NaturalTargetTermination)
}

func TestReferenceNodeLifecycleCleansUpWhenEvidenceEndFails(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	serverPort, explorerPort := plan.ChainDBServerPort, plan.ExplorerPort
	evidence := &referenceNodeFixtureEvidence{
		endErr: errors.New("final counter failed"),
	}
	plan.Evidence = evidence
	journalData := &strings.Builder{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx,
		plan,
		tracer,
		experiment.NewJournal(journalData),
	)
	require.ErrorContains(t, err, "final counter failed")
	require.False(t, artifact.Explorer.NaturalTargetTermination)
	require.True(t, artifact.ChainDBServer.OwnerTerminated)
	require.False(t, artifact.Explorer.OwnerTerminated)
	explorer := evidence.Process(referenceNodeExplorerName)
	require.NotNil(t, explorer)
	_, completed := explorer.CompletionTime()
	require.True(t, completed)
	require.Error(t, explorer.Alive())
	require.NotContains(t, journalData.String(), `"kind":"reference.target.final"`)
	require.Error(t, plan.Resources.Validate(
		plan.ArtifactDirectory,
		serverPort,
		explorerPort,
	))
}

func TestReferenceNodeLifecycleStartsObserverBeforeExplorer(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	start := plan.StartTargetObserver
	started := false
	plan.StartTargetObserver = func(
		ctx context.Context,
		socket string,
		target mithrilidentity.Point,
		journal *experiment.Journal,
	) (referenceNodeTargetObserver, error) {
		_, err := os.Lstat(socket)
		if !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(
				errors.New("target observer started after explorer endpoint"),
				err,
			)
		}
		started = true
		return start(ctx, socket, target, journal)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx,
		plan,
		tracer,
		experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	require.True(t, started)
	require.True(t, artifact.Complete)
}

func TestReferenceNodeLifecycleAcceptsImmediateExitAfterEvidence(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	start := plan.StartTargetObserver
	plan.StartTargetObserver = func(
		ctx context.Context,
		socket string,
		target mithrilidentity.Point,
		journal *experiment.Journal,
	) (referenceNodeTargetObserver, error) {
		observer, err := start(ctx, socket, target, journal)
		if err != nil {
			return nil, err
		}
		return &exitFirstReferenceNodeTargetObserver{
			referenceNodeTargetObserver: observer,
		}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx, plan, tracer, experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	require.True(t, artifact.Complete)
	require.True(t, artifact.Explorer.NaturalTargetTermination)
}

func TestReferenceNodeLifecycleRejectsExitWithoutTargetEvidence(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	rewriteReferenceNodeFixtureMode(t, &plan.Explorer, "exit-zero")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(ctx, plan, tracer, experiment.NewJournal(io.Discard))
	require.ErrorContains(t, err, "observing reference explorer target")
	require.False(t, artifact.Explorer.NaturalTargetTermination)
	require.False(t, artifact.Complete)
}

func TestReferenceNodeLifecycleRejectsUnsuccessfulTargetExit(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	rewriteReferenceNodeFixtureMode(t, &plan.Explorer, "exit-error-after-evidence")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx, plan, tracer, experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "reference explorer exited unsuccessfully")
	require.False(t, artifact.Explorer.NaturalTargetTermination)
	require.False(t, artifact.Complete)
}

func TestReferenceNodeLifecycleRejectsInexactTargetEvidence(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	plan.StartTargetObserver = mutateReferenceNodeTargetObserver(
		plan.StartTargetObserver,
		func(evidence referenceNodeTargetEvidence) referenceNodeTargetEvidence {
			evidence.Point = mithrilidentity.Point{
				Slot: 1, Hash: strings.Repeat("0", 64),
			}
			return evidence
		},
	)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(ctx, plan, tracer, experiment.NewJournal(io.Discard))
	require.ErrorContains(t, err, "independent exact target evidence")
	require.False(t, artifact.Complete)
}

func TestReferenceNodeLifecycleRejectsEvidenceAfterExit(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "success")
	plan.StartTargetObserver = mutateReferenceNodeTargetObserver(
		plan.StartTargetObserver,
		func(evidence referenceNodeTargetEvidence) referenceNodeTargetEvidence {
			evidence.ObservedMonotonicNS = int64(time.Hour)
			return evidence
		},
	)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(
		ctx, plan, tracer, experiment.NewJournal(io.Discard),
	)
	require.ErrorContains(t, err, "evidence follows owned process exit")
	require.False(t, artifact.Complete)
}

func TestReferenceNodeLifecycleRejectsUnqualifiedClock(t *testing.T) {
	tests := map[string]func(*experiment.ClockQuality){
		"read error": func(clock *experiment.ClockQuality) {
			clock.Error = "clock read failed"
		},
		"unsynchronized": func(clock *experiment.ClockQuality) {
			clock.Synchronized = false
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			plan, tracer := referenceNodeTestPlan(t, "success")
			plan.StartTargetObserver = mutateReferenceNodeTargetObserver(
				plan.StartTargetObserver,
				func(evidence referenceNodeTargetEvidence) referenceNodeTargetEvidence {
					mutate(&evidence.Clock)
					return evidence
				},
			)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			artifact, err := runReferenceChainSyncNodes(
				ctx,
				plan,
				tracer,
				experiment.NewJournal(io.Discard),
			)
			require.ErrorContains(t, err, "lacks clock qualification")
			require.False(t, artifact.Complete)
		})
	}
}

func TestReferenceNodeCompletionRequiresDeadlineMembership(t *testing.T) {
	target := mithrilidentity.Point{Slot: 10, Hash: strings.Repeat("a", 64)}
	started := time.Now()
	observedAt := started.Add(time.Second)
	exitedAt := observedAt.Add(time.Second)
	identity, err := experiment.InspectProcess(os.Getpid())
	require.NoError(t, err)
	process := &experiment.Process{
		Spec: experiment.ProcessSpec{Generation: 1}, Identity: identity,
	}
	_, err = validateReferenceNodeTargetCompletion(
		referenceNodeTargetEvidence{
			Source: "node-to-client", Endpoint: "/tmp/reference.socket",
			Session: 1, Occurrence: 1, Point: target,
			ObservedAt: observedAt.UTC(), ObservedMonotonicNS: int64(time.Second),
			Controller: identity, Process: identity, ProcessGeneration: 1,
			PeerCredentials: experiment.UnixPeerCredentials{
				PID: identity.PID,
			},
			HostClock: experiment.ReadHostClockPair(),
			Clock: experiment.ClockQuality{
				At: time.Now().UTC(), Synchronized: true,
			},
			observerStarted: started,
		},
		target,
		"/tmp/reference.socket",
		process,
		exitedAt,
		exitedAt.Add(-time.Nanosecond),
	)
	require.ErrorContains(t, err, "outside the declared deadline")
}

func TestReferenceNodeLifecycleSealsRuntimeOutputs(t *testing.T) {
	for _, mode := range []string{"tamper-prepared", "no-runtime"} {
		t.Run(mode, func(t *testing.T) {
			plan, tracer := referenceNodeTestPlan(t, "success")
			rewriteReferenceNodeFixtureMode(t, &plan.Explorer, mode)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			artifact, err := runReferenceChainSyncNodes(ctx, plan, tracer, experiment.NewJournal(io.Discard))
			require.Error(t, err)
			require.False(t, artifact.Complete)
		})
	}
}

func TestReferenceNodeLifecycleFailsWhenServerExitsDuringRoleReadiness(t *testing.T) {
	plan, tracer := referenceNodeTestPlan(t, "early-exit")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	artifact, err := runReferenceChainSyncNodes(ctx, plan, tracer, experiment.NewJournal(io.Discard))
	require.ErrorContains(t, err, "exit status 23")
	require.False(t, artifact.Complete)
}

func TestReferenceNodeCompositionRequiresCommonArtifactRoot(t *testing.T) {
	plan, _ := referenceNodeTestPlan(t, "success")
	tracerPlan := referenceTracerTestPlan(t)
	tracerPlan.ExpectedLogDirectories = []string{referenceNodeServerName, referenceNodeExplorerName}
	tracerPlan.RequireNodeBindings = true
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, _, err := runReferenceChainSyncTracerNodes(ctx, tracerPlan, plan, experiment.NewJournal(io.Discard))
	require.ErrorContains(t, err, "same exact profile roles")
}

func TestReferenceNodeCompositionBindsTracerLogsToProcesses(t *testing.T) {
	plan, _ := referenceNodeTestPlanWithTracer(t, "success", false)
	tracerPlan := referenceTracerTestPlanAt(t, plan.ArtifactDirectory)
	tracerPlan.ExpectedLogDirectories = []string{referenceNodeServerName, referenceNodeExplorerName}
	tracerPlan.RequireNodeBindings = true
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tracer, nodes, err := runReferenceChainSyncTracerNodes(ctx, tracerPlan, plan, experiment.NewJournal(io.Discard))
	require.NoError(t, err)
	require.True(t, tracer.Complete)
	require.True(t, tracer.OwnerTerminated)
	require.True(t, nodes.Complete)
	owners := map[string]experiment.ProcessIdentity{
		referenceNodeServerName:   nodes.ChainDBServer.Process,
		referenceNodeExplorerName: nodes.Explorer.Process,
	}
	for _, log := range tracer.Logs {
		require.Equal(t, owners[log.Name], log.Node)
		require.Equal(t, uint64(1), log.Generation)
	}
}

func TestReferenceNodeSocketCleanupRejectsReplacement(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dingo-rn-socket-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(root)) })
	path := filepath.Join(root, "node.socket")
	first, err := net.Listen("unix", path)
	require.NoError(t, err)
	first.(*net.UnixListener).SetUnlinkOnClose(false)
	identity, err := os.Lstat(path)
	require.NoError(t, err)
	require.NoError(t, os.Rename(path, filepath.Join(root, "old.socket")))
	replacement, err := net.Listen("unix", path)
	require.NoError(t, err)
	replacement.(*net.UnixListener).SetUnlinkOnClose(false)
	require.ErrorContains(t, cleanupReferenceNodeSocket(path, identity), "substituted reference node socket")
	require.NoError(t, replacement.Close())
	require.NoError(t, first.Close())
}
