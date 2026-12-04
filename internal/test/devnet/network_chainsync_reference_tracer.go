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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"golang.org/x/sys/unix"
)

const (
	referenceTracerNetworkMagic = uint64(764824073)
	referenceTracerEKGAddress   = "127.0.0.1:3100"
	referenceTracerPromAddress  = "127.0.0.1:3200"
	referenceTracerNodeDrain    = time.Second
)

var referenceTracerLogName = regexp.MustCompile(
	`^node-[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}-[0-9]{2}-[0-9]{2}\.json$`,
)

type referenceChainSyncTracerPlan struct {
	Profile                string
	ArtifactDirectory      string
	WorkingDirectory       string
	Executable             referenceChainDBFile
	Configuration          referenceChainDBFile
	MetricsHelp            referenceChainDBFile
	Generation             uint64
	TraceForwarding        bool
	Tracer                 experiment.IOProfileTracer
	EKGPort                uint16
	PrometheusPort         uint16
	ExpectedLogDirectories []string
	RequireNodeBindings    bool
	TrackProcess           func(*experiment.Process) error
	NetworkMagic           uint64
	TimeseriesPort         uint16
}

type referenceChainSyncTracerConnection struct {
	SocketPath        string
	NodeArguments     []string
	Configuration     referenceChainDBFile
	EKGAddress        string
	PrometheusAddress string
}

type referenceTracerFileArtifact struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type referenceTracerLogFileArtifact struct {
	Path    string `json:"path"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
	Records uint64 `json:"records"`
}

type referenceTracerLogDirectoryArtifact struct {
	Name          string                           `json:"name"`
	Node          experiment.ProcessIdentity       `json:"node"`
	Generation    uint64                           `json:"generation"`
	CurrentTarget string                           `json:"current_target"`
	Files         []referenceTracerLogFileArtifact `json:"files"`
}

type referenceTracerArtifact struct {
	Profile         string                                `json:"profile"`
	Identity        experiment.ProcessIdentity            `json:"identity"`
	Stdout          experiment.RawArtifact                `json:"stdout"`
	Stderr          experiment.RawArtifact                `json:"stderr"`
	Logs            []referenceTracerLogDirectoryArtifact `json:"logs"`
	RuntimeFiles    []referenceTracerFileArtifact         `json:"runtime_files,omitempty"`
	OwnerTerminated bool                                  `json:"owner_terminated"`
	Complete        bool                                  `json:"complete"`
	Error           string                                `json:"error,omitempty"`
}

type referenceTracerNodeBinding struct {
	Name       string
	Identity   experiment.ProcessIdentity
	Generation uint64
}

type referenceTracerNodeResult struct {
	Bindings []referenceTracerNodeBinding
	Err      error
}

type referenceTracerFilesystemIdentity struct {
	Device           uint64
	Inode            uint64
	Mode             uint32
	Links            uint64
	ChangeSeconds    int64
	ChangeNanosecond int64
}

type referenceTracerConfig struct {
	NetworkMagic uint64 `json:"networkMagic"`
	Network      struct {
		Tag      string `json:"tag"`
		Contents string `json:"contents"`
	} `json:"network"`
	EKGRequestFreq json.Number `json:"ekgRequestFreq"`
	HasEKG         struct {
		Host string `json:"epHost"`
		Port uint16 `json:"epPort"`
	} `json:"hasEKG"`
	HasPrometheus struct {
		Host string `json:"epHost"`
		Port uint16 `json:"epPort"`
	} `json:"hasPrometheus"`
	HasTimeseries *struct {
		Host string `json:"epHost"`
		Port uint16 `json:"epPort"`
	} `json:"hasTimeseries,omitempty"`
	Logging []struct {
		Root   string `json:"logRoot"`
		Mode   string `json:"logMode"`
		Format string `json:"logFormat"`
	} `json:"logging"`
	Rotation struct {
		FrequencySecs uint32 `json:"rpFrequencySecs"`
		KeepFiles     uint32 `json:"rpKeepFilesNum"`
		LimitBytes    uint64 `json:"rpLogLimitBytes"`
		MaxAgeHours   uint64 `json:"rpMaxAgeHours"`
	} `json:"rotation"`
	MetricsHelp  string          `json:"metricsHelp"`
	ResourceFreq json.RawMessage `json:"resourceFreq"`
}

func validateReferenceChainSyncTracerPlan(
	plan referenceChainSyncTracerPlan,
) (referenceChainSyncTracerConnection, error) {
	if plan.Profile != "chainsync-early-byron" &&
		plan.Profile != "chainsync-early-alonzo" {
		return referenceChainSyncTracerConnection{}, errors.New(
			"reference tracer requires a pinned tracer-backed ChainSync profile",
		)
	}
	if !plan.TraceForwarding || plan.Tracer.EKG ||
		plan.Tracer.WithResources || plan.Tracer.Timeseries {
		return referenceChainSyncTracerConnection{}, errors.New(
			"reference tracer settings differ from the pinned ChainSync profile",
		)
	}
	if len(plan.ExpectedLogDirectories) != 2 {
		return referenceChainSyncTracerConnection{}, errors.New(
			"reference tracer requires both reference node log directories",
		)
	}
	if plan.NetworkMagic == 0 {
		plan.NetworkMagic = referenceTracerNetworkMagic
	}
	return validateReferenceTracerServicePlan(plan)
}

func validateReferenceTracerServicePlan(
	plan referenceChainSyncTracerPlan,
) (referenceChainSyncTracerConnection, error) {
	connection := referenceChainSyncTracerConnection{
		SocketPath: filepath.Join(
			plan.WorkingDirectory,
			"tracer.socket",
		),
		Configuration:     plan.Configuration,
		EKGAddress:        fmt.Sprintf("127.0.0.1:%d", plan.EKGPort),
		PrometheusAddress: fmt.Sprintf("127.0.0.1:%d", plan.PrometheusPort),
	}
	connection.NodeArguments = []string{
		"--tracer-socket-path-connect", connection.SocketPath,
	}
	if plan.Profile == "" || !plan.TraceForwarding || plan.NetworkMagic == 0 {
		return connection, errors.New("incomplete reference tracer declaration")
	}
	if !filepath.IsAbs(plan.ArtifactDirectory) ||
		!filepath.IsAbs(plan.WorkingDirectory) || plan.Generation == 0 ||
		plan.EKGPort == 0 || plan.PrometheusPort == 0 ||
		plan.EKGPort == plan.PrometheusPort {
		return connection, errors.New("incomplete reference tracer declaration")
	}
	if filepath.Clean(plan.ArtifactDirectory) ==
		filepath.Clean(plan.WorkingDirectory) {
		return connection, errors.New(
			"reference tracer artifact and working directories must be distinct",
		)
	}
	for _, directory := range []string{
		plan.ArtifactDirectory,
		plan.WorkingDirectory,
	} {
		info, err := os.Lstat(directory)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return connection, errors.Join(
				errors.New("reference tracer directory is unavailable"), err,
			)
		}
	}
	entries, err := os.ReadDir(plan.WorkingDirectory)
	if err != nil {
		return connection, err
	}
	if len(entries) != 0 {
		return connection, errors.New(
			"reference tracer working directory is not empty",
		)
	}
	if len(plan.ExpectedLogDirectories) == 0 {
		return connection, errors.New(
			"reference tracer requires forwarded log owners",
		)
	}
	if plan.Tracer.Timeseries != (plan.TimeseriesPort != 0) {
		return connection, errors.New(
			"reference tracer timeseries endpoint differs from the resolved profile",
		)
	}
	expected := make(map[string]bool, len(plan.ExpectedLogDirectories))
	for _, name := range plan.ExpectedLogDirectories {
		if name == "" || name != filepath.Base(name) || name == "." ||
			name == ".." || strings.ContainsRune(name, '\x00') || expected[name] {
			return connection, errors.New(
				"reference tracer log directory names must be distinct basenames",
			)
		}
		expected[name] = true
	}
	inputs := map[string]referenceChainDBFile{
		"executable":    plan.Executable,
		"configuration": plan.Configuration,
		"metrics help":  plan.MetricsHelp,
	}
	paths := make(map[string]bool, len(inputs))
	for name, input := range inputs {
		if !filepath.IsAbs(input.Path) ||
			!validReferenceTracerDigest(input.SHA256) {
			return connection, fmt.Errorf(
				"incomplete reference tracer %s identity",
				name,
			)
		}
		clean := filepath.Clean(input.Path)
		if paths[clean] {
			return connection, errors.New(
				"reference tracer inputs must have distinct paths",
			)
		}
		paths[clean] = true
		info, statErr := os.Lstat(input.Path)
		if statErr != nil || info.Mode()&os.ModeSymlink != 0 ||
			!info.Mode().IsRegular() {
			return connection, errors.Join(
				fmt.Errorf("reference tracer %s is not a regular file", name),
				statErr,
			)
		}
		digest, hashErr := experiment.FileSHA256(input.Path)
		if hashErr != nil {
			return connection, fmt.Errorf(
				"hashing reference tracer %s: %w",
				name,
				hashErr,
			)
		}
		if digest != input.SHA256 {
			return connection, fmt.Errorf(
				"reference tracer %s digest mismatch",
				name,
			)
		}
	}
	if err = validateReferenceTracerMetricsHelp(plan.MetricsHelp.Path); err != nil {
		return connection, err
	}
	if err = validateReferenceTracerConfiguration(plan); err != nil {
		return connection, err
	}
	return connection, nil
}

func validReferenceTracerDigest(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func validateReferenceTracerMetricsHelp(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var help map[string]string
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	if err = decoder.Decode(&help); err != nil || help == nil {
		return errors.Join(errors.New("invalid reference tracer metrics help"), err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("reference tracer metrics help has trailing data")
	}
	return nil
}

func validateReferenceTracerConfiguration(
	plan referenceChainSyncTracerPlan,
) error {
	data, err := os.ReadFile(plan.Configuration.Path)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(data, &fields); err != nil {
		return fmt.Errorf("decoding reference tracer configuration: %w", err)
	}
	expectedFields := []string{
		"networkMagic", "network", "ekgRequestFreq", "hasEKG",
		"hasPrometheus", "logging", "rotation", "metricsHelp",
		"resourceFreq",
	}
	if plan.Tracer.Timeseries {
		expectedFields = append(expectedFields, "hasTimeseries")
	}
	if len(fields) != len(expectedFields) ||
		slices.ContainsFunc(expectedFields, func(name string) bool {
			_, ok := fields[name]
			return !ok
		}) {
		return errors.New(
			"reference tracer configuration fields differ from the pinned service",
		)
	}
	var config referenceTracerConfig
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err = decoder.Decode(&config); err != nil {
		return fmt.Errorf("decoding reference tracer configuration: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("reference tracer configuration has trailing data")
	}
	wantResourceFreq := "null"
	if plan.Tracer.WithResources {
		wantResourceFreq = "1000"
	}
	if config.NetworkMagic != plan.NetworkMagic ||
		config.Network.Tag != "AcceptAt" ||
		config.Network.Contents != "tracer.socket" ||
		config.EKGRequestFreq.String() != "1" ||
		config.HasEKG.Host != "127.0.0.1" ||
		config.HasEKG.Port != plan.EKGPort ||
		config.HasPrometheus.Host != "127.0.0.1" ||
		config.HasPrometheus.Port != plan.PrometheusPort ||
		len(config.Logging) != 1 || config.Logging[0].Root != "." ||
		config.Logging[0].Mode != "FileMode" ||
		config.Logging[0].Format != "ForMachine" ||
		config.Rotation.FrequencySecs != 15 ||
		config.Rotation.KeepFiles != 10 ||
		config.Rotation.LimitBytes != 1_000_000_000 ||
		config.Rotation.MaxAgeHours != 24 ||
		config.MetricsHelp != plan.MetricsHelp.Path ||
		string(config.ResourceFreq) != wantResourceFreq ||
		(plan.Tracer.Timeseries &&
			(config.HasTimeseries == nil ||
				config.HasTimeseries.Host != "127.0.0.1" ||
				config.HasTimeseries.Port != plan.TimeseriesPort)) ||
		(!plan.Tracer.Timeseries && config.HasTimeseries != nil) {
		return errors.New(
			"reference tracer configuration differs from the pinned service",
		)
	}
	return nil
}

func runReferenceChainSyncTracer(
	ctx context.Context,
	plan referenceChainSyncTracerPlan,
	journal *experiment.Journal,
	runNodes func(
		context.Context,
		referenceChainSyncTracerConnection,
	) ([]referenceTracerNodeBinding, error),
) (artifact referenceTracerArtifact, resultErr error) {
	if ctx == nil || journal == nil || runNodes == nil {
		return artifact, errors.New("incomplete reference tracer lifecycle")
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return artifact, errors.New(
			"reference tracer lifecycle requires a declared deadline",
		)
	}
	connection, err := validateReferenceChainSyncTracerPlan(plan)
	if err != nil {
		return artifact, err
	}
	root, err := openReferenceTracerRoot(plan.WorkingDirectory)
	if err != nil {
		return artifact, err
	}
	defer func() {
		if root != nil {
			resultErr = errors.Join(resultErr, root.Close())
		}
	}()
	spec := referenceChainSyncTracerProcessSpec(plan)
	process, err := experiment.StartProcess(
		ctx, spec, plan.ArtifactDirectory, journal, nil, nil,
	)
	if err != nil {
		return artifact, err
	}
	artifact.Profile, artifact.Identity = plan.Profile, process.Identity
	nodesCtx, cancelNodes := context.WithCancelCause(ctx)
	defer cancelNodes(nil)
	nodesDone := make(chan referenceTracerNodeResult, 1)
	processDone := make(chan error, 1)
	var socketIdentity referenceTracerFilesystemIdentity
	var nodeBindings []referenceTracerNodeBinding
	defer func() {
		cancelNodes(resultErr)
		stopCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx), 10*time.Second,
		)
		defer cancel()
		resultErr = errors.Join(resultErr, process.Stop(stopCtx))
		artifact.OwnerTerminated = process.OwnerStopInitiated()
		if !artifact.OwnerTerminated {
			resultErr = errors.Join(
				resultErr,
				errors.New("reference tracer was not terminated by its owner"),
			)
		}
		resultErr = errors.Join(
			resultErr,
			cleanupReferenceTracerSocket(
				plan.WorkingDirectory,
				root,
				filepath.Base(connection.SocketPath),
				socketIdentity,
			),
		)
		artifact.Stdout, err = process.FinalizedStreamArtifact("stdout")
		resultErr = errors.Join(resultErr, err)
		artifact.Stderr, err = process.FinalizedStreamArtifact("stderr")
		resultErr = errors.Join(resultErr, err)
		artifact.Logs, err = captureReferenceTracerLogTree(
			plan.WorkingDirectory, root, plan.ExpectedLogDirectories,
		)
		resultErr = errors.Join(resultErr, err)
		if plan.RequireNodeBindings {
			resultErr = errors.Join(
				resultErr,
				bindReferenceTracerLogOwners(artifact.Logs, nodeBindings),
			)
		}
		resultErr = errors.Join(resultErr, root.Close())
		root = nil
		artifact.Complete = resultErr == nil
		artifact.Error = referenceTracerErrorText(resultErr)
		resultErr = errors.Join(resultErr, journal.Append(
			"reference-tracer", plan.Generation,
			"reference.tracer.final", time.Time{}, artifact,
		))
	}()
	if plan.TrackProcess != nil {
		if err = plan.TrackProcess(process); err != nil {
			return artifact, fmt.Errorf(
				"tracking reference tracer evidence: %w",
				err,
			)
		}
	}
	socketIdentity, err = awaitReferenceTracerSocket(
		ctx,
		process,
		plan.WorkingDirectory,
		root,
		connection.SocketPath,
	)
	if err != nil {
		return artifact, err
	}
	if err = journal.Append(
		"reference-tracer", plan.Generation,
		"reference.tracer.nodes.start", time.Time{}, connection,
	); err != nil {
		return artifact, err
	}
	go func() { processDone <- process.Wait(context.WithoutCancel(ctx)) }()
	go func() {
		bindings, nodeErr := runNodes(nodesCtx, connection)
		nodesDone <- referenceTracerNodeResult{
			Bindings: bindings,
			Err:      nodeErr,
		}
	}()
	select {
	case nodesResult := <-nodesDone:
		nodeBindings = nodesResult.Bindings
		err = nodesResult.Err
		if aliveErr := process.Alive(); aliveErr != nil {
			err = errors.Join(
				errors.New("reference tracer exited while reference nodes were running"),
				aliveErr,
			)
		}
	case waitErr := <-processDone:
		cancelNodes(errors.New("reference tracer exited"))
		err = errors.Join(
			errors.New("reference tracer exited while reference nodes were running"),
			waitErr,
		)
		drained, drainErr := drainReferenceTracerNodes(ctx, nodesDone)
		nodeBindings = drained.Bindings
		err = errors.Join(err, drainErr, drained.Err)
	case <-ctx.Done():
		cancelNodes(context.Cause(ctx))
		err = context.Cause(ctx)
		drained, drainErr := drainReferenceTracerNodes(ctx, nodesDone)
		nodeBindings = drained.Bindings
		err = errors.Join(err, drainErr, drained.Err)
	}
	resultErr = errors.Join(resultErr, err)
	resultErr = errors.Join(resultErr, journal.Append(
		"reference-tracer", plan.Generation,
		"reference.tracer.nodes.stop", time.Time{},
		map[string]string{"error": referenceTracerErrorText(err)},
	))
	return artifact, resultErr
}

func referenceChainSyncTracerProcessSpec(
	plan referenceChainSyncTracerPlan,
) experiment.ProcessSpec {
	arguments := []string{"--config", plan.Configuration.Path}
	if plan.Tracer.WithResources {
		arguments = append(
			arguments,
			"+RTS",
			"-scardano-tracer.gcstats",
			"-RTS",
		)
	}
	return experiment.ProcessSpec{
		Name: "reference-tracer", Executable: plan.Executable.Path,
		SHA256: plan.Executable.SHA256, Arguments: arguments,
		Directory: plan.WorkingDirectory, StateDirectory: plan.WorkingDirectory,
		InputFiles: map[string]string{
			plan.Configuration.Path: plan.Configuration.SHA256,
			plan.MetricsHelp.Path:   plan.MetricsHelp.SHA256,
		},
		Generation: plan.Generation,
	}
}

func drainReferenceTracerNodes(
	ctx context.Context,
	nodesDone <-chan referenceTracerNodeResult,
) (referenceTracerNodeResult, error) {
	drainCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), referenceTracerNodeDrain,
	)
	defer cancel()
	select {
	case result := <-nodesDone:
		return result, nil
	case <-drainCtx.Done():
		result := <-nodesDone
		return result, errors.New(
			"reference nodes did not stop within the bounded drain interval",
		)
	}
}

func bindReferenceTracerLogOwners(
	logs []referenceTracerLogDirectoryArtifact,
	bindings []referenceTracerNodeBinding,
) error {
	if len(logs) != len(bindings) {
		return errors.New("reference tracer logs lack exact node bindings")
	}
	byName := make(map[string]referenceTracerNodeBinding, len(bindings))
	for _, binding := range bindings {
		if binding.Name == "" || binding.Generation == 0 ||
			binding.Identity.PID <= 0 || byName[binding.Name].Name != "" {
			return errors.New("reference tracer node binding is incomplete or duplicate")
		}
		byName[binding.Name] = binding
	}
	for index := range logs {
		binding, ok := byName[logs[index].Name]
		if !ok {
			return errors.New("reference tracer log directory has no exact node owner")
		}
		logs[index].Node = binding.Identity
		logs[index].Generation = binding.Generation
	}
	return nil
}

func awaitReferenceTracerSocket(
	ctx context.Context,
	process *experiment.Process,
	rootPath string,
	root *os.File,
	socketPath string,
) (referenceTracerFilesystemIdentity, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		identity, ready, err := verifyReferenceTracerSocket(
			ctx,
			process,
			rootPath,
			root,
			filepath.Base(socketPath),
			socketPath,
		)
		if err != nil {
			return referenceTracerFilesystemIdentity{}, err
		}
		if ready {
			return identity, process.Alive()
		}
		if err := process.Alive(); err != nil {
			return referenceTracerFilesystemIdentity{}, errors.Join(
				errors.New("reference tracer exited before readiness"), err,
			)
		}
		select {
		case <-ctx.Done():
			return referenceTracerFilesystemIdentity{}, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func openReferenceTracerRoot(path string) (*os.File, error) {
	fd, err := unix.Open(
		path,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return nil, err
	}
	root := os.NewFile(uintptr(fd), path)
	if err = verifyReferenceTracerRootPath(path, root); err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return root, nil
}

func verifyReferenceTracerRootPath(path string, root *os.File) error {
	pathInfo, err := os.Lstat(path)
	if err != nil || pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.IsDir() {
		return errors.Join(
			errors.New("reference tracer root pathname was substituted"), err,
		)
	}
	rootInfo, err := root.Stat()
	if err != nil || !rootInfo.IsDir() || !os.SameFile(pathInfo, rootInfo) {
		return errors.Join(
			errors.New("reference tracer root pathname was substituted"), err,
		)
	}
	return nil
}

func verifyReferenceTracerSocket(
	ctx context.Context,
	process *experiment.Process,
	rootPath string,
	root *os.File,
	name string,
	path string,
) (referenceTracerFilesystemIdentity, bool, error) {
	if err := verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return referenceTracerFilesystemIdentity{}, false, err
	}
	before, err := referenceTracerStatAt(root, name, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return referenceTracerFilesystemIdentity{}, false, nil
	}
	if err != nil {
		return referenceTracerFilesystemIdentity{}, false, err
	}
	identity := referenceTracerIdentity(before)
	if identity.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return referenceTracerFilesystemIdentity{}, false, errors.New(
			"reference tracer endpoint is not an exact Unix socket",
		)
	}
	if err = process.VerifyEndpoint(ctx, path); err != nil {
		return referenceTracerFilesystemIdentity{}, false, err
	}
	after, err := referenceTracerStatAt(root, name, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil || identity != referenceTracerIdentity(after) {
		return referenceTracerFilesystemIdentity{}, false, errors.Join(
			errors.New("reference tracer socket changed during ownership verification"),
			err,
		)
	}
	if err = verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return referenceTracerFilesystemIdentity{}, false, err
	}
	return identity, true, nil
}

func cleanupReferenceTracerSocket(
	rootPath string,
	root *os.File,
	name string,
	want referenceTracerFilesystemIdentity,
) error {
	if err := verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return errors.Join(
			errors.New("refusing reference tracer cleanup after root substitution"),
			err,
		)
	}
	current, err := referenceTracerStatAt(root, name, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	if want == (referenceTracerFilesystemIdentity{}) {
		return errors.New("refusing to remove an unverified reference tracer socket")
	}
	if referenceTracerIdentity(current) != want {
		return errors.New("refusing to remove a substituted reference tracer socket")
	}
	quarantine := ".tracer.socket.cleanup"
	if _, err = referenceTracerStatAt(root, quarantine, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
		return errors.Join(
			errors.New("reference tracer socket cleanup quarantine is occupied"), err,
		)
	}
	if err = unix.Renameat2(
		int(root.Fd()),
		name,
		int(root.Fd()),
		quarantine,
		unix.RENAME_NOREPLACE,
	); err != nil {
		return err
	}
	moved, statErr := referenceTracerStatAt(
		root,
		quarantine,
		unix.AT_SYMLINK_NOFOLLOW,
	)
	if statErr != nil || !sameReferenceTracerObject(moved, current) {
		restoreErr := unix.Renameat2(
			int(root.Fd()),
			quarantine,
			int(root.Fd()),
			name,
			unix.RENAME_NOREPLACE,
		)
		return errors.Join(
			errors.New("refusing to remove a substituted reference tracer socket"),
			statErr,
			restoreErr,
		)
	}
	if err = unix.Unlinkat(int(root.Fd()), quarantine, 0); err != nil {
		return err
	}
	if err = verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return errors.Join(
			errors.New("reference tracer root changed during socket cleanup"), err,
		)
	}
	return nil
}

func referenceTracerStatAt(
	directory *os.File,
	name string,
	flags int,
) (unix.Stat_t, error) {
	if name == "" || name != filepath.Base(name) || name == "." || name == ".." {
		return unix.Stat_t{}, errors.New("invalid reference tracer relative path")
	}
	var result unix.Stat_t
	err := unix.Fstatat(int(directory.Fd()), name, &result, flags)
	return result, err
}

func referenceTracerIdentity(stat unix.Stat_t) referenceTracerFilesystemIdentity {
	return referenceTracerFilesystemIdentity{
		Device: uint64(stat.Dev), Inode: stat.Ino, Mode: stat.Mode,
		Links: uint64(stat.Nlink), ChangeSeconds: stat.Ctim.Sec,
		ChangeNanosecond: stat.Ctim.Nsec,
	}
}

func sameReferenceTracerObject(left, right unix.Stat_t) bool {
	return left.Dev == right.Dev && left.Ino == right.Ino &&
		left.Mode == right.Mode && left.Nlink == right.Nlink
}

func captureReferenceTracerLogTree(
	rootPath string,
	root *os.File,
	expectedDirectories []string,
) ([]referenceTracerLogDirectoryArtifact, error) {
	logs, _, err := captureReferenceTracerOutputTree(
		rootPath,
		root,
		expectedDirectories,
		nil,
	)
	return logs, err
}

func captureReferenceTracerOutputTree(
	rootPath string,
	root *os.File,
	expectedDirectories []string,
	expectedFiles []string,
) (
	[]referenceTracerLogDirectoryArtifact,
	[]referenceTracerFileArtifact,
	error,
) {
	if err := verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return nil, nil, errors.Join(
			errors.New("reference tracer log root was substituted"),
			err,
		)
	}
	entries, err := root.ReadDir(-1)
	if err != nil {
		return nil, nil, err
	}
	if len(entries) != len(expectedDirectories)+len(expectedFiles) {
		names := make([]string, len(entries))
		for index, entry := range entries {
			names[index] = entry.Name()
		}
		slices.Sort(names)
		return nil, nil, fmt.Errorf(
			"reference tracer log root has extra or missing entries: %v",
			names,
		)
	}
	expected := make(map[string]bool, len(expectedDirectories))
	for _, name := range expectedDirectories {
		expected[name] = true
	}
	files := make(map[string]bool, len(expectedFiles))
	for _, name := range expectedFiles {
		if name == "" || name != filepath.Base(name) || files[name] ||
			expected[name] {
			return nil, nil, errors.New(
				"reference tracer root file declaration is invalid",
			)
		}
		files[name] = true
	}
	seen := make(map[[2]uint64]string)
	result := make([]referenceTracerLogDirectoryArtifact, 0, len(entries))
	fileArtifacts := make([]referenceTracerFileArtifact, 0, len(expectedFiles))
	for _, entry := range entries {
		if files[entry.Name()] {
			artifact, captureErr := captureReferenceNodeOutputFile(
				filepath.Join(rootPath, entry.Name()),
			)
			if captureErr != nil {
				return nil, nil, captureErr
			}
			fileArtifacts = append(fileArtifacts, artifact)
			continue
		}
		if !expected[entry.Name()] {
			return nil, nil, errors.New(
				"reference tracer log root contains an unexpected entry",
			)
		}
		directoryHandle, directoryIdentity, openErr := openReferenceTracerDirectoryAt(
			root,
			entry.Name(),
		)
		if openErr != nil {
			return nil, nil, openErr
		}
		key := [2]uint64{directoryIdentity.Device, directoryIdentity.Inode}
		if previous := seen[key]; previous != "" {
			_ = directoryHandle.Close()
			return nil, nil, fmt.Errorf(
				"reference tracer filesystem identity is duplicated by %s and %s",
				previous,
				entry.Name(),
			)
		}
		seen[key] = entry.Name()
		directoryArtifact, captureErr := captureReferenceTracerLogDirectory(
			rootPath,
			root,
			directoryHandle,
			directoryIdentity,
			entry.Name(),
			seen,
		)
		captureErr = errors.Join(captureErr, directoryHandle.Close())
		if captureErr != nil {
			return nil, nil, captureErr
		}
		result = append(result, directoryArtifact)
	}
	slices.SortFunc(result, func(a, b referenceTracerLogDirectoryArtifact) int {
		return strings.Compare(a.Name, b.Name)
	})
	if err = verifyReferenceTracerRootPath(rootPath, root); err != nil {
		return nil, nil, errors.Join(
			errors.New("reference tracer log root changed during capture"), err,
		)
	}
	slices.SortFunc(fileArtifacts, func(a, b referenceTracerFileArtifact) int {
		return strings.Compare(a.Path, b.Path)
	})
	return result, fileArtifacts, nil
}

func openReferenceTracerDirectoryAt(
	parent *os.File,
	name string,
) (*os.File, referenceTracerFilesystemIdentity, error) {
	declared, err := referenceTracerStatAt(parent, name, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		return nil, referenceTracerFilesystemIdentity{}, err
	}
	fd, err := unix.Openat(
		int(parent.Fd()),
		name,
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return nil, referenceTracerFilesystemIdentity{}, err
	}
	directory := os.NewFile(uintptr(fd), name)
	var opened unix.Stat_t
	if err = unix.Fstat(fd, &opened); err != nil ||
		referenceTracerIdentity(declared) != referenceTracerIdentity(opened) ||
		opened.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil, referenceTracerFilesystemIdentity{}, errors.Join(
			errors.New("reference tracer log directory was substituted"),
			err,
			directory.Close(),
		)
	}
	return directory, referenceTracerIdentity(opened), nil
}

func captureReferenceTracerLogDirectory(
	rootPath string,
	root *os.File,
	directory *os.File,
	directoryIdentity referenceTracerFilesystemIdentity,
	name string,
	seen map[[2]uint64]string,
) (referenceTracerLogDirectoryArtifact, error) {
	result := referenceTracerLogDirectoryArtifact{Name: name}
	entries, err := directory.ReadDir(-1)
	if err != nil {
		return result, err
	}
	if len(entries) < 2 {
		return result, errors.New("reference tracer log directory is incomplete")
	}
	regular := make(map[string]unix.Stat_t)
	for _, entry := range entries {
		stat, statErr := referenceTracerStatAt(
			directory,
			entry.Name(),
			unix.AT_SYMLINK_NOFOLLOW,
		)
		if statErr != nil {
			return result, statErr
		}
		if entry.Name() == "node.json" {
			if stat.Mode&unix.S_IFMT != unix.S_IFLNK || stat.Nlink != 1 ||
				result.CurrentTarget != "" {
				return result, errors.New("reference tracer current log link is invalid")
			}
			target, readErr := readReferenceTracerLinkAt(directory, entry.Name())
			if readErr != nil {
				return result, readErr
			}
			if !filepath.IsAbs(target) ||
				filepath.Dir(filepath.Clean(target)) != filepath.Join(rootPath, name) ||
				!referenceTracerLogName.MatchString(filepath.Base(target)) {
				return result, errors.New(
					"reference tracer current log link escapes its directory",
				)
			}
			result.CurrentTarget = filepath.Base(target)
			continue
		}
		if stat.Mode&unix.S_IFMT != unix.S_IFREG ||
			!referenceTracerLogName.MatchString(entry.Name()) {
			return result, errors.New(
				"reference tracer log directory contains an unexpected entry",
			)
		}
		if stat.Nlink != 1 {
			return result, errors.New(
				"reference tracer log file is multiply linked or duplicated",
			)
		}
		identity := referenceTracerIdentity(stat)
		key := [2]uint64{identity.Device, identity.Inode}
		entryPath := filepath.Join(name, entry.Name())
		if previous := seen[key]; previous != "" {
			return result, fmt.Errorf(
				"reference tracer filesystem identity is duplicated by %s and %s",
				previous,
				entryPath,
			)
		}
		seen[key] = entryPath
		regular[entry.Name()] = stat
	}
	current, ok := regular[result.CurrentTarget]
	if result.CurrentTarget == "" || !ok {
		return result, errors.New("reference tracer current log target is missing")
	}
	linked, err := referenceTracerStatAt(directory, "node.json", 0)
	if err != nil || referenceTracerIdentity(linked) != referenceTracerIdentity(current) {
		return result, errors.Join(
			errors.New("reference tracer current log link target changed"), err,
		)
	}
	names := make([]string, 0, len(regular))
	for entryName := range regular {
		names = append(names, entryName)
	}
	slices.Sort(names)
	totalRecords := 0
	for _, entryName := range names {
		artifact, records, captureErr := captureReferenceTracerLogFile(
			directory,
			result.Name,
			entryName,
			regular[entryName],
			entryName == result.CurrentTarget,
		)
		if captureErr != nil {
			return result, captureErr
		}
		totalRecords += records
		result.Files = append(result.Files, artifact)
	}
	if totalRecords == 0 {
		return result, errors.New(
			"reference tracer log directory contains no complete records",
		)
	}
	after, err := referenceTracerStatAt(root, name, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil || referenceTracerIdentity(after) != directoryIdentity {
		return result, errors.Join(
			errors.New("reference tracer log directory changed during capture"), err,
		)
	}
	slices.SortFunc(result.Files, func(a, b referenceTracerLogFileArtifact) int {
		return strings.Compare(a.Path, b.Path)
	})
	return result, nil
}

func captureReferenceTracerLogFile(
	directory *os.File,
	source string,
	name string,
	declared unix.Stat_t,
	allowEmpty bool,
) (referenceTracerLogFileArtifact, int, error) {
	result := referenceTracerLogFileArtifact{Path: name}
	if declared.Nlink != 1 {
		return result, 0, errors.New("reference tracer log file is multiply linked")
	}
	fd, err := unix.Openat(
		int(directory.Fd()),
		name,
		unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return result, 0, err
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close() //nolint:errcheck
	var opened unix.Stat_t
	if err = unix.Fstat(fd, &opened); err != nil ||
		referenceTracerIdentity(declared) != referenceTracerIdentity(opened) ||
		opened.Mode&unix.S_IFMT != unix.S_IFREG || opened.Nlink != 1 {
		return result, 0, errors.Join(
			errors.New("reference tracer log changed before capture"), err,
		)
	}
	hash := sha256.New()
	tee := io.TeeReader(file, hash)
	scanner := bufio.NewScanner(tee)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	records := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if _, decodeErr := decodeReferenceArtifactLogRecord(
			[]byte(line),
			source,
		); decodeErr != nil {
			return result, 0, decodeErr
		}
		records++
	}
	if err = scanner.Err(); err != nil {
		return result, 0, err
	}
	var after unix.Stat_t
	err = unix.Fstat(fd, &after)
	current, currentErr := referenceTracerStatAt(
		directory,
		name,
		unix.AT_SYMLINK_NOFOLLOW,
	)
	if err != nil || currentErr != nil ||
		!sameReferenceTracerSnapshot(opened, after) ||
		!sameReferenceTracerSnapshot(after, current) {
		return result, 0, errors.Join(
			errors.New("reference tracer log changed during capture"),
			err, currentErr,
		)
	}
	if records == 0 {
		if !allowEmpty {
			return result, 0, errors.New(
				"reference tracer non-current log contains no complete records",
			)
		}
		if opened.Size != 0 || after.Size != 0 {
			return result, 0, errors.New(
				"reference tracer current log is not a stable zero-byte rotation file",
			)
		}
	}
	result.Bytes = after.Size
	result.SHA256 = hex.EncodeToString(hash.Sum(nil))
	result.Records = uint64(records)
	return result, records, file.Sync()
}

func readReferenceTracerLinkAt(directory *os.File, name string) (string, error) {
	buffer := make([]byte, 256)
	for {
		length, err := unix.Readlinkat(int(directory.Fd()), name, buffer)
		if err != nil {
			return "", err
		}
		if length < len(buffer) {
			return string(buffer[:length]), nil
		}
		buffer = make([]byte, len(buffer)*2)
	}
}

func sameReferenceTracerSnapshot(left, right unix.Stat_t) bool {
	return referenceTracerIdentity(left) == referenceTracerIdentity(right) &&
		left.Size == right.Size && left.Mtim == right.Mtim && left.Ctim == right.Ctim
}

func referenceTracerErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
