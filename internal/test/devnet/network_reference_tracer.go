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
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReferenceTracerInput binds one tracer input to the bytes used by a trial.
type ReferenceTracerInput struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// ManagedReferenceTracerPortLease holds the cooperative endpoint reservation
// for an ordinary live profile until every process using the tracer stops.
type ManagedReferenceTracerPortLease struct {
	EKGPort        uint16
	PrometheusPort uint16
	TimeseriesPort uint16

	resources *referenceNodeResourceLease
}

// AcquireManagedReferenceTracerPortLease reserves unique tracer endpoints for
// one artifact directory. The timeseries endpoint is zero when it is disabled.
func AcquireManagedReferenceTracerPortLease(
	artifactDirectory string,
	timeseries bool,
) (*ManagedReferenceTracerPortLease, error) {
	resources, err := acquireReferenceNodeResourceLease(artifactDirectory)
	if err != nil {
		return nil, err
	}
	return managedReferenceTracerPortLease(resources, timeseries), nil
}

func acquireManagedReferenceTracerPortLeaseForPlan(
	artifactDirectory string,
	plan ManagedReferenceTracerPlan,
) (*ManagedReferenceTracerPortLease, error) {
	group, err := managedReferenceTracerPortGroup(plan)
	if err != nil {
		return nil, err
	}
	canonical, err := canonicalReferenceArtifactDirectory(artifactDirectory)
	if err != nil {
		return nil, err
	}
	resources, err := acquireReferenceNodeResourceLeaseExactGroup(
		canonical,
		group,
	)
	if err != nil {
		return nil, err
	}
	return managedReferenceTracerPortLease(
		resources,
		plan.Tracer.Timeseries,
	), nil
}

func managedReferenceTracerPortGroup(
	plan ManagedReferenceTracerPlan,
) (int, error) {
	ekgOffset := int(plan.EKGPort) - referenceNodePortBase
	if ekgOffset < 0 ||
		ekgOffset%referenceNodePortsPerGroup != 2 {
		return 0, errors.New(
			"managed reference tracer ports do not encode one resource group",
		)
	}
	group := ekgOffset / referenceNodePortsPerGroup
	if group >= referenceNodeResourceGroups {
		return 0, errors.New(
			"managed reference tracer ports do not encode one resource group",
		)
	}
	server := uint16(
		referenceNodePortBase + group*referenceNodePortsPerGroup,
	)
	wantTimeseries := uint16(0)
	if plan.Tracer.Timeseries {
		wantTimeseries = server
	}
	if plan.PrometheusPort != server+3 ||
		plan.TimeseriesPort != wantTimeseries {
		return 0, errors.New(
			"managed reference tracer ports do not encode one resource group",
		)
	}
	return group, nil
}

func managedReferenceTracerPortLease(
	resources *referenceNodeResourceLease,
	timeseries bool,
) *ManagedReferenceTracerPortLease {
	lease := &ManagedReferenceTracerPortLease{
		EKGPort:        resources.TracerEKGPort,
		PrometheusPort: resources.TracerPromPort,
		resources:      resources,
	}
	if timeseries {
		lease.TimeseriesPort = resources.ChainDBServerPort
	}
	return lease
}

func (l *ManagedReferenceTracerPortLease) validate(
	artifactDirectory string,
	plan ManagedReferenceTracerPlan,
) error {
	if l == nil || l.resources == nil {
		return errors.New("managed reference tracer lacks a port lease")
	}
	if err := l.resources.Validate(
		artifactDirectory,
		l.resources.ChainDBServerPort,
		l.resources.ExplorerPort,
	); err != nil {
		return err
	}
	wantTimeseries := uint16(0)
	if plan.Tracer.Timeseries {
		wantTimeseries = l.resources.ChainDBServerPort
	}
	if l.EKGPort != l.resources.TracerEKGPort ||
		l.PrometheusPort != l.resources.TracerPromPort ||
		l.TimeseriesPort != wantTimeseries ||
		plan.EKGPort != l.EKGPort ||
		plan.PrometheusPort != l.PrometheusPort ||
		plan.TimeseriesPort != l.TimeseriesPort {
		return errors.New(
			"managed reference tracer ports differ from the live lease",
		)
	}
	return nil
}

// Close releases the cooperative endpoint reservation.
func (l *ManagedReferenceTracerPortLease) Close() error {
	if l == nil || l.resources == nil {
		return nil
	}
	return l.resources.Close()
}

// ManagedReferenceTracerPlan declares the standalone cardano-tracer process
// used by an ordinary live profile. It is separate from the eligible node
// population and owns only logs from the exact forwarded processes.
type ManagedReferenceTracerPlan struct {
	Profile                string                     `json:"profile"`
	Process                experiment.ProcessSpec     `json:"process"`
	Configuration          ReferenceTracerInput       `json:"configuration"`
	MetricsHelp            ReferenceTracerInput       `json:"metrics_help"`
	NetworkMagic           uint64                     `json:"network_magic"`
	TraceForwarding        bool                       `json:"trace_forwarding"`
	Tracer                 experiment.IOProfileTracer `json:"tracer"`
	EKGPort                uint16                     `json:"ekg_port"`
	PrometheusPort         uint16                     `json:"prometheus_port"`
	TimeseriesPort         uint16                     `json:"timeseries_port,omitempty"`
	ExpectedLogDirectories []string                   `json:"expected_log_directories"`
	ProfileInputs          map[string]string          `json:"profile_inputs,omitempty"`
}

func (p ManagedReferenceTracerPlan) validateDeclaration() error {
	if p.Profile == "" || p.NetworkMagic == 0 || !p.TraceForwarding ||
		p.EKGPort == 0 || p.PrometheusPort == 0 ||
		p.EKGPort == p.PrometheusPort ||
		(p.TimeseriesPort != 0 &&
			(p.TimeseriesPort == p.EKGPort ||
				p.TimeseriesPort == p.PrometheusPort)) ||
		p.Tracer.Timeseries != (p.TimeseriesPort != 0) ||
		len(p.ExpectedLogDirectories) == 0 {
		return errors.New("incomplete managed reference tracer declaration")
	}
	if err := p.Process.ValidateDeclaration(); err != nil {
		return err
	}
	if p.Process.Directory != p.Process.StateDirectory ||
		!filepath.IsAbs(p.Configuration.Path) ||
		!filepath.IsAbs(p.MetricsHelp.Path) ||
		p.Process.InputFiles[p.Configuration.Path] != p.Configuration.SHA256 ||
		p.Process.InputFiles[p.MetricsHelp.Path] != p.MetricsHelp.SHA256 {
		return errors.New(
			"managed reference tracer inputs are not process-bound",
		)
	}
	wantArgs := []string{"--config", p.Configuration.Path}
	if p.Tracer.WithResources {
		wantArgs = append(wantArgs, "+RTS", "-scardano-tracer.gcstats", "-RTS")
	}
	wantInputs := maps.Clone(p.ProfileInputs)
	if wantInputs == nil {
		wantInputs = make(map[string]string)
	}
	for path, digest := range map[string]string{
		p.Configuration.Path: p.Configuration.SHA256,
		p.MetricsHelp.Path:   p.MetricsHelp.SHA256,
	} {
		if _, exists := wantInputs[path]; exists {
			return errors.New(
				"managed reference tracer inputs contain a profile collision",
			)
		}
		wantInputs[path] = digest
	}
	if p.Process.Name != "reference-tracer" ||
		!slices.Equal(p.Process.Arguments, wantArgs) ||
		len(p.Process.Environment) != 0 || p.Process.StartGate ||
		p.Process.WaitBeforeReap ||
		!maps.Equal(p.Process.InputFiles, wantInputs) {
		return errors.New(
			"managed reference tracer process differs from the resolved profile",
		)
	}
	return nil
}

func (p ManagedReferenceTracerPlan) servicePlan(
	artifactDirectory string,
) (referenceChainSyncTracerPlan, error) {
	if err := p.validateDeclaration(); err != nil {
		return referenceChainSyncTracerPlan{}, err
	}
	return referenceChainSyncTracerPlan{
		Profile: p.Profile, ArtifactDirectory: artifactDirectory,
		WorkingDirectory: p.Process.Directory,
		Executable: referenceChainDBFile{
			Path: p.Process.Executable, SHA256: p.Process.SHA256,
		},
		Configuration: referenceChainDBFile{
			Path: p.Configuration.Path, SHA256: p.Configuration.SHA256,
		},
		MetricsHelp: referenceChainDBFile{
			Path: p.MetricsHelp.Path, SHA256: p.MetricsHelp.SHA256,
		},
		Generation: p.Process.Generation, TraceForwarding: p.TraceForwarding,
		Tracer: p.Tracer, EKGPort: p.EKGPort,
		PrometheusPort: p.PrometheusPort, TimeseriesPort: p.TimeseriesPort,
		ExpectedLogDirectories: slices.Clone(p.ExpectedLogDirectories),
		RequireNodeBindings:    true, NetworkMagic: p.NetworkMagic,
	}, nil
}

type managedReferenceTracer struct {
	plan           referenceChainSyncTracerPlan
	connection     referenceChainSyncTracerConnection
	process        *experiment.Process
	root           *os.File
	socketIdentity referenceTracerFilesystemIdentity
	journal        *experiment.Journal
	finished       bool
}

func startManagedReferenceTracer(
	ctx context.Context,
	plan ManagedReferenceTracerPlan,
	artifactDirectory string,
	journal *experiment.Journal,
) (*managedReferenceTracer, error) {
	if ctx == nil || journal == nil {
		return nil, errors.New("incomplete managed reference tracer lifecycle")
	}
	service, err := plan.servicePlan(artifactDirectory)
	if err != nil {
		return nil, err
	}
	connection, err := validateReferenceTracerServicePlan(service)
	if err != nil {
		return nil, err
	}
	root, err := openReferenceTracerRoot(service.WorkingDirectory)
	if err != nil {
		return nil, err
	}
	runtime := &managedReferenceTracer{
		plan: service, connection: connection, journal: journal, root: root,
	}
	process, err := experiment.StartProcess(
		ctx,
		plan.Process,
		service.ArtifactDirectory,
		journal,
		nil,
		nil,
	)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	runtime.process = process
	runtime.socketIdentity, err = awaitReferenceTracerSocket(
		ctx,
		process,
		service.WorkingDirectory,
		root,
		connection.SocketPath,
	)
	if err == nil {
		err = journal.Append(
			"reference-tracer", service.Generation,
			"reference.tracer.nodes.start", time.Time{}, connection,
		)
	}
	if err != nil {
		stopCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx), 10*time.Second,
		)
		defer cancel()
		_, stopErr := runtime.finish(stopCtx, nil)
		return nil, errors.Join(err, stopErr)
	}
	return runtime, nil
}

func (r *managedReferenceTracer) finish(
	ctx context.Context,
	bindings []referenceTracerNodeBinding,
) (artifact referenceTracerArtifact, resultErr error) {
	if r == nil || r.process == nil || r.root == nil || r.finished {
		return artifact, errors.New("managed reference tracer cannot be sealed")
	}
	r.finished = true
	artifact.Profile, artifact.Identity = r.plan.Profile, r.process.Identity
	resultErr = errors.Join(resultErr, r.journal.Append(
		"reference-tracer", r.plan.Generation,
		"reference.tracer.nodes.stop", time.Time{}, nil,
	))
	resultErr = errors.Join(resultErr, r.process.Stop(ctx))
	artifact.OwnerTerminated = r.process.OwnerStopInitiated()
	if !artifact.OwnerTerminated {
		resultErr = errors.Join(
			resultErr,
			errors.New("reference tracer was not terminated by its owner"),
		)
	}
	resultErr = errors.Join(
		resultErr,
		cleanupReferenceTracerSocket(
			r.plan.WorkingDirectory,
			r.root,
			filepath.Base(r.connection.SocketPath),
			r.socketIdentity,
		),
	)
	var err error
	artifact.Stdout, err = r.process.FinalizedStreamArtifact("stdout")
	resultErr = errors.Join(resultErr, err)
	artifact.Stderr, err = r.process.FinalizedStreamArtifact("stderr")
	resultErr = errors.Join(resultErr, err)
	expectedFiles := []string(nil)
	if r.plan.Tracer.WithResources {
		expectedFiles = []string{"cardano-tracer.gcstats"}
	}
	artifact.Logs, artifact.RuntimeFiles, err = captureReferenceTracerOutputTree(
		r.plan.WorkingDirectory,
		r.root,
		r.plan.ExpectedLogDirectories,
		expectedFiles,
	)
	resultErr = errors.Join(resultErr, err)
	if r.plan.RequireNodeBindings {
		resultErr = errors.Join(
			resultErr,
			bindReferenceTracerLogOwners(artifact.Logs, bindings),
		)
	}
	resultErr = errors.Join(resultErr, r.root.Close())
	r.root = nil
	artifact.Complete = resultErr == nil
	artifact.Error = referenceTracerErrorText(resultErr)
	resultErr = errors.Join(resultErr, r.journal.Append(
		"reference-tracer", r.plan.Generation,
		"reference.tracer.final", time.Time{}, artifact,
	))
	return artifact, resultErr
}

func (r *managedReferenceTracer) monitor(
	ctx context.Context,
	fail func(error),
) context.CancelFunc {
	watch, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-watch.Done():
				return
			case <-ticker.C:
				if err := r.process.Alive(); err != nil {
					fail(errors.Join(
						errors.New(
							"reference tracer exited while the live profile was running",
						),
						err,
					))
					return
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func managedReferenceTracerStopError(profile string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf(
		"sealing managed reference tracer for %s: %w",
		profile,
		err,
	)
}
