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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

type referenceChainSyncEvidence struct {
	ctx     context.Context
	fail    context.CancelCauseFunc
	trial   NetworkExperiment
	plan    experiment.ChainSyncReferencePlan
	journal *experiment.Journal

	mu             sync.Mutex
	preparing      bool
	prepared       bool
	ready          bool
	measurementAt  time.Time
	measurementEnd time.Time
	collector      *experiment.Process
	tracked        map[string]bool
	sampling       context.Context
	cancelSampling context.CancelFunc
	samplers       []referenceChainSyncSampler
	finishOnce     sync.Once
	finishErr      error
}

type referenceChainSyncSampler struct {
	name      string
	result    <-chan error
	finalizer *experiment.ResourceSamplerFinalizer
}

func newReferenceChainSyncEvidence(
	ctx context.Context,
	fail context.CancelCauseFunc,
	trial NetworkExperiment,
	tracer experiment.ProcessSpec,
	server experiment.ProcessSpec,
	explorer experiment.ProcessSpec,
	journal *experiment.Journal,
) (*referenceChainSyncEvidence, error) {
	plan := experiment.ChainSyncReferencePlan{
		Tracer:        tracer,
		ChainDBServer: server.Name,
		Explorer:      explorer.Name,
	}
	if err := validateReferenceChainSyncEvidenceDeclaration(
		ctx,
		fail,
		trial,
		plan,
		server,
		explorer,
		journal,
	); err != nil {
		return nil, err
	}
	sampling, cancelSampling := context.WithCancel(context.WithoutCancel(ctx))
	return &referenceChainSyncEvidence{
		ctx:            ctx,
		fail:           fail,
		trial:          trial,
		plan:           plan,
		journal:        journal,
		tracked:        make(map[string]bool, 3),
		sampling:       sampling,
		cancelSampling: cancelSampling,
	}, nil
}

func validateReferenceChainSyncEvidenceDeclaration(
	ctx context.Context,
	fail context.CancelCauseFunc,
	trial NetworkExperiment,
	plan experiment.ChainSyncReferencePlan,
	server experiment.ProcessSpec,
	explorer experiment.ProcessSpec,
	journal *experiment.Journal,
) error {
	if ctx == nil || fail == nil || journal == nil {
		return errors.New("reference ChainSync evidence lifecycle is incomplete")
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return errors.New("reference ChainSync evidence requires a declared deadline")
	}
	profile := trial.IOProfile
	if trial.Version != 1 || trial.ID == "" ||
		uint64(trial.NetworkMagic) != referenceTracerNetworkMagic ||
		trial.MeasurementNS < int64(time.Second) || trial.ReadinessNS <= 0 ||
		trial.DrainNS <= 0 || trial.HostCachePolicy != "uncontrolled" ||
		trial.Workload != "chainsync" || profile == nil ||
		profile.Scenario != "chainsync" || profile.ChainSync == nil ||
		trial.ChainSyncPrepared != nil || trial.Peer != nil ||
		trial.Generator != nil || trial.GeneratorPrelaunch != nil ||
		trial.GeneratedGenesisBaseline != nil || trial.Termination != nil ||
		trial.IOAnalysis != nil || len(trial.Actions) != 0 ||
		len(trial.Plutus) != 0 || len(trial.BodyArchive) != 0 ||
		trial.StabilityBlocks != 0 || trial.BodyQueueCapacity != 0 ||
		trial.MinimumInitialUTxOEntries != 0 ||
		trial.GeneratedStakeDelegators != 0 || trial.MinimumNewBlocks != 0 ||
		trial.MinimumEpochTransitions != 0 {
		return errors.New("reference ChainSync evidence declaration is incomplete or mixed with another lifecycle")
	}
	if profile.Name != "chainsync-early-byron" &&
		profile.Name != "chainsync-early-alonzo" {
		return errors.New("reference ChainSync evidence requires a pinned tracer-backed profile")
	}
	if profile.MeasurementNS != trial.MeasurementNS ||
		profile.Lifecycle.ShutdownTimeNS == nil ||
		*profile.Lifecycle.ShutdownTimeNS != trial.MeasurementNS ||
		profile.Tracer == nil || profile.Tracer.EKG ||
		profile.Tracer.WithResources || profile.Tracer.Timeseries ||
		!profile.ReferenceNode.TraceForwarding ||
		profile.ReferenceNode.TracingBackend != "trace-dispatcher" {
		return errors.New("reference ChainSync evidence differs from the tracer-backed profile")
	}
	if trial.RequireUTC && trial.ClockUncertaintyNS <= 0 {
		return errors.New("reference ChainSync UTC evidence lacks a positive clock bound")
	}
	if plan.Tracer.Name != "reference-tracer" ||
		plan.ChainDBServer != referenceNodeServerName ||
		plan.Explorer != referenceNodeExplorerName ||
		server.Name != plan.ChainDBServer || explorer.Name != plan.Explorer ||
		plan.Tracer.WaitBeforeReap || server.WaitBeforeReap ||
		!explorer.WaitBeforeReap {
		return errors.New("reference ChainSync evidence has incomplete role bindings")
	}
	for _, process := range []experiment.ProcessSpec{plan.Tracer, server, explorer} {
		if err := process.ValidateDeclaration(); err != nil {
			return fmt.Errorf("reference ChainSync process %q: %w", process.Name, err)
		}
	}
	if len(trial.Nodes) != 2 {
		return errors.New("reference ChainSync evidence requires two declared node roles")
	}
	expected := map[string]experiment.ProcessSpec{
		server.Name:   server,
		explorer.Name: explorer,
	}
	seen := make(map[string]bool, 2)
	for _, node := range trial.Nodes {
		want, ok := expected[node.Process.Name]
		if !ok || seen[node.Process.Name] || !reflect.DeepEqual(node.Process, want) ||
			node.Mode != "managed" || node.PID != 0 ||
			node.StatePolicy != "fresh" || node.Endpoint.Name != node.Process.Name ||
			node.Endpoint.Address == "" || !node.Endpoint.IsReference ||
			node.Endpoint.IsDingo || node.Endpoint.Container != "" || node.NtC == "" ||
			node.Eligible != (node.Process.Name == explorer.Name) ||
			node.RequireNative || node.RequiredPoint != nil || node.Outcomes != nil ||
			node.MempoolSampling != nil || node.GoRuntimeSampling != nil ||
			node.ReferenceEventLog != nil ||
			node.ReferenceTxConfiguration != nil {
			return errors.New("reference ChainSync node differs from its measured role")
		}
		seen[node.Process.Name] = true
	}
	return nil
}

func (e *referenceChainSyncEvidence) Prepare() (resultErr error) {
	e.mu.Lock()
	if e.preparing || e.prepared {
		e.mu.Unlock()
		return errors.New("reference ChainSync evidence was prepared more than once")
	}
	e.preparing = true
	e.mu.Unlock()
	defer func() {
		if resultErr != nil && e.collector != nil {
			resultErr = errors.Join(resultErr, e.Finish())
		}
		e.mu.Lock()
		e.preparing = false
		e.prepared = resultErr == nil
		e.mu.Unlock()
	}()
	declaration, err := json.Marshal(struct {
		NetworkExperiment
		ChainSyncReference experiment.ChainSyncReferencePlan `json:"chainsync_reference"`
	}{
		NetworkExperiment:  e.trial,
		ChainSyncReference: e.plan,
	})
	if err != nil {
		return err
	}
	if err = e.journal.Append(
		"controller",
		0,
		"trial.preparation",
		time.Now(),
		json.RawMessage(declaration),
	); err != nil {
		return err
	}
	identity, err := experiment.InspectProcess(os.Getpid())
	if err != nil {
		return err
	}
	spec := experiment.ProcessSpec{
		Name:           "benchmark-collector",
		Generation:     1,
		Executable:     identity.Executable,
		SHA256:         identity.SHA256,
		Arguments:      identity.Arguments[1:],
		Directory:      identity.WorkingDirectory,
		StateDirectory: e.trial.ArtifactDirectory,
	}
	if err = e.journal.Append(
		"controller",
		0,
		"collector.declaration",
		time.Now(),
		map[string]any{"process": spec, "pid": identity.PID},
	); err != nil {
		return err
	}
	e.collector, err = experiment.AttachProcess(
		spec,
		identity.PID,
		e.journal,
	)
	if err != nil {
		return err
	}
	if err = e.collector.RecordHostClock("start", e.journal); err != nil {
		return err
	}
	if err = e.startSampler(e.collector); err != nil {
		return err
	}
	return nil
}

func (e *referenceChainSyncEvidence) Track(process *experiment.Process) error {
	if process == nil {
		return errors.New("reference ChainSync evidence cannot track a nil process")
	}
	e.mu.Lock()
	if !e.prepared || e.ready || e.tracked[process.Spec.Name] {
		e.mu.Unlock()
		return errors.New("reference ChainSync process evidence is missing or reordered")
	}
	want := e.plan.Tracer
	for _, node := range e.trial.Nodes {
		if node.Process.Name == process.Spec.Name {
			want = node.Process
			break
		}
	}
	if !reflect.DeepEqual(process.Spec, want) {
		e.mu.Unlock()
		return errors.New("reference ChainSync process differs from its declared generation")
	}
	e.tracked[process.Spec.Name] = true
	e.mu.Unlock()
	return e.startSampler(process)
}

func (e *referenceChainSyncEvidence) startSampler(
	process *experiment.Process,
) error {
	result := make(chan error, 1)
	baseline := make(chan time.Time, 1)
	finalizer := experiment.NewResourceSamplerFinalizer()
	e.mu.Lock()
	e.samplers = append(e.samplers, referenceChainSyncSampler{
		name: process.Spec.Name, result: result, finalizer: finalizer,
	})
	e.mu.Unlock()
	go func() {
		err := experiment.SampleResourcesWithFinalCounter(
			e.sampling,
			process,
			e.journal,
			e.trial.RequireUTC,
			time.Duration(e.trial.ClockUncertaintyNS),
			baseline,
			finalizer,
		)
		if err != nil {
			e.fail(err)
		}
		result <- err
		close(result)
	}()
	wait, cancel := context.WithTimeout(
		e.ctx,
		time.Duration(e.trial.ReadinessNS),
	)
	defer cancel()
	select {
	case <-baseline:
		return nil
	case err := <-result:
		if err == nil {
			return errors.New("reference ChainSync resource sampler stopped before its baseline")
		}
		return err
	case <-wait.Done():
		return context.Cause(wait)
	}
}

func (e *referenceChainSyncEvidence) Ready(
	server mithrilidentity.Prefix,
	explorer mithrilidentity.Prefix,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.prepared || e.ready || len(e.tracked) != 3 ||
		e.trial.IOProfile == nil || e.trial.IOProfile.ChainSync == nil ||
		server != e.trial.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix ||
		explorer != e.trial.IOProfile.ChainSync.Explorer.CertifiedPrefix {
		return errors.New("reference ChainSync readiness lacks exact process and prefix evidence")
	}
	readiness := experiment.ChainSyncReferenceReadiness{
		ChainDBServer: server,
		Explorer:      explorer,
	}
	if err := e.journal.Append(
		"controller",
		0,
		"trial.reference.ready",
		time.Now(),
		readiness,
	); err != nil {
		return err
	}
	e.ready = true
	return nil
}

func (e *referenceChainSyncEvidence) Start() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.ready || !e.measurementAt.IsZero() {
		return errors.New("reference ChainSync measurement start is missing or reordered")
	}
	at := time.Now()
	if err := e.journal.MeasureBoundary(
		"start",
		at,
		time.Duration(e.trial.MeasurementNS),
	); err != nil {
		return err
	}
	e.measurementAt = at
	return nil
}

// End is the runner's terminal-counter barrier. The selected-chain observer
// calls it with the exact target while collector, tracer and server remain
// alive. The explorer may already have exited internally, but its opted-in
// pidfd WNOWAIT boundary retains that exact zombie generation until End captures
// its terminal cumulative counters. End durably appends every sampler final
// before recording the target measurement and end boundary; only then may the
// runner permit cmd.Wait to reap the explorer.
func (e *referenceChainSyncEvidence) End(
	target referenceNodeTargetEvidence,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.measurementAt.IsZero() || !e.measurementEnd.IsZero() ||
		target.observerStarted.IsZero() || target.ObservedMonotonicNS < 0 ||
		e.trial.IOProfile == nil || e.trial.IOProfile.ChainSync == nil {
		return errors.New("reference ChainSync measurement completion is missing or reordered")
	}
	at := target.observerStarted.Add(time.Duration(target.ObservedMonotonicNS))
	duration := at.Sub(e.measurementAt)
	want := e.trial.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
	if !at.Equal(target.ObservedAt) || target.Point != want || duration <= 0 ||
		duration > time.Duration(e.trial.MeasurementNS) {
		return errors.New("reference ChainSync measurement differs from its exact bounded target")
	}
	finals := make(chan error, len(e.samplers))
	for _, sampler := range e.samplers {
		go func(sampler referenceChainSyncSampler) {
			err := sampler.finalizer.Finalize(e.ctx)
			if err != nil {
				err = fmt.Errorf(
					"capturing reference ChainSync %s final counter: %w",
					sampler.name,
					err,
				)
			}
			finals <- err
		}(sampler)
	}
	var finalErr error
	for range e.samplers {
		finalErr = errors.Join(finalErr, <-finals)
	}
	if finalErr != nil {
		return finalErr
	}
	measurement := experiment.ChainSyncReferenceMeasurement{
		Target:     target.Point,
		ObservedAt: target.ObservedAt,
		DurationNS: int64(duration),
	}
	if err := e.journal.Append(
		"controller",
		0,
		"trial.measurement.chainsync_reference",
		at,
		measurement,
	); err != nil {
		return err
	}
	if err := e.journal.MeasureBoundary(
		"end",
		at,
		time.Duration(e.trial.MeasurementNS),
	); err != nil {
		return err
	}
	e.measurementEnd = at
	return nil
}

// Finish joins the already sealed samplers and rejects every partial lifecycle.
// The runner calls it after the explorer target boundary has been recorded but
// before journal receipt publication.
func (e *referenceChainSyncEvidence) Finish() error {
	e.finishOnce.Do(func() {
		e.cancelSampling()
		e.mu.Lock()
		samplers := append([]referenceChainSyncSampler(nil), e.samplers...)
		prepared := e.prepared
		ready := e.ready
		tracked := len(e.tracked) == 3 &&
			e.tracked[e.plan.Tracer.Name] &&
			e.tracked[e.plan.ChainDBServer] &&
			e.tracked[e.plan.Explorer]
		started := !e.measurementAt.IsZero()
		ended := !e.measurementEnd.IsZero()
		e.mu.Unlock()
		for _, sampler := range samplers {
			e.finishErr = errors.Join(e.finishErr, <-sampler.result)
		}
		if e.collector != nil {
			e.finishErr = errors.Join(
				e.finishErr,
				e.collector.RecordHostClock("final", e.journal),
			)
		}
		if !prepared || !tracked || !ready || !started || !ended ||
			len(samplers) != 4 {
			e.finishErr = errors.Join(
				e.finishErr,
				errors.New("reference ChainSync evidence lifecycle is incomplete"),
			)
		}
	})
	if e.finishErr != nil {
		return fmt.Errorf("finalizing reference ChainSync evidence: %w", e.finishErr)
	}
	return nil
}
