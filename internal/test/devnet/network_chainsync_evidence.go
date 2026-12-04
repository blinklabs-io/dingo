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
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

type preparedChainSyncEvidence struct {
	ctx       context.Context
	fail      context.CancelCauseFunc
	plan      NetworkExperiment
	journal   *experiment.Journal
	collector *experiment.Process

	sampling       context.Context
	cancelSampling context.CancelFunc
	samplers       []<-chan error
	finishOnce     sync.Once
	finishErr      error
}

func newPreparedChainSyncEvidence(
	ctx context.Context,
	fail context.CancelCauseFunc,
	plan NetworkExperiment,
	journal *experiment.Journal,
) *preparedChainSyncEvidence {
	sampling, cancelSampling := context.WithCancel(context.WithoutCancel(ctx))
	return &preparedChainSyncEvidence{
		ctx:            ctx,
		fail:           fail,
		plan:           plan,
		journal:        journal,
		sampling:       sampling,
		cancelSampling: cancelSampling,
	}
}

func (e *preparedChainSyncEvidence) Prepare() error {
	declaration, err := preparedChainSyncTrialDeclaration(e.plan)
	if err != nil {
		return err
	}
	if err := e.journal.Append(
		"controller",
		0,
		"trial.preparation",
		time.Now(),
		declaration,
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
		StateDirectory: e.plan.ArtifactDirectory,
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
	e.collector, err = experiment.AttachProcess(spec, identity.PID, e.journal)
	if err != nil {
		return err
	}
	if err = e.collector.RecordHostClock("start", e.journal); err != nil {
		return err
	}
	return e.startSampler(e.collector)
}

func preparedChainSyncTrialDeclaration(
	plan NetworkExperiment,
) (json.RawMessage, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	var declaration map[string]json.RawMessage
	if err = json.Unmarshal(raw, &declaration); err != nil {
		return nil, err
	}
	var profile map[string]json.RawMessage
	if err = json.Unmarshal(declaration["io_profile"], &profile); err != nil {
		return nil, err
	}
	// The prepared lifecycle excludes a reference process. Omit its semantic
	// zero value so the strict profile decoder does not reinterpret a
	// marshaled nil slice as an explicitly supplied null declaration.
	delete(profile, "reference_node")
	declaration["io_profile"], err = json.Marshal(profile)
	if err != nil {
		return nil, err
	}
	return json.Marshal(declaration)
}

func (e *preparedChainSyncEvidence) Track(
	node ExperimentNode,
	process chainSyncProcess,
) error {
	tracked, ok := process.(*experiment.Process)
	if !ok || tracked.Spec.Name != node.Process.Name ||
		tracked.Spec.Generation != node.Process.Generation {
		return errors.New(
			"prepared ChainSync sampler lacks its declared process generation",
		)
	}
	return e.startSampler(tracked)
}

func (e *preparedChainSyncEvidence) startSampler(
	process *experiment.Process,
) error {
	result := make(chan error, 1)
	baseline := make(chan time.Time, 1)
	e.samplers = append(e.samplers, result)
	go func() {
		err := experiment.SampleResourcesWithBaseline(
			e.sampling,
			process,
			e.journal,
			e.plan.RequireUTC,
			time.Duration(e.plan.ClockUncertaintyNS),
			baseline,
		)
		if err != nil {
			e.fail(err)
		}
		result <- err
		close(result)
	}()
	wait, cancel := context.WithTimeout(
		e.ctx,
		time.Duration(e.plan.ReadinessNS),
	)
	defer cancel()
	select {
	case <-baseline:
		return nil
	case err := <-result:
		if err == nil {
			return errors.New(
				"resource sampler stopped before its initial baseline",
			)
		}
		return err
	case <-wait.Done():
		return context.Cause(wait)
	}
}

func (e *preparedChainSyncEvidence) Ready(
	server mithrilidentity.Prefix,
	explorer mithrilidentity.Prefix,
) error {
	return e.journal.Append(
		"controller",
		0,
		"trial.ready",
		time.Now(),
		map[string]any{
			"chaindb_server": server,
			"explorer":       explorer,
		},
	)
}

func (e *preparedChainSyncEvidence) Start(
	at time.Time,
	duration time.Duration,
) error {
	return e.journal.MeasureBoundary("start", at, duration)
}

func (e *preparedChainSyncEvidence) End(
	start time.Time,
	end time.Time,
	watchdog time.Duration,
	target mithrilidentity.Point,
	observed chainSyncPointObservation,
) error {
	duration := end.Sub(start)
	if duration <= 0 || duration > watchdog {
		return errors.New(
			"prepared ChainSync duration is outside its positive watchdog",
		)
	}
	if observed.NtN != target || observed.NtC != target {
		return errors.New(
			"prepared ChainSync observations differ from its terminal point",
		)
	}
	if err := e.journal.Append(
		"controller",
		0,
		"trial.measurement.chainsync_prepared",
		end,
		map[string]any{
			"target":       target,
			"ntn_observed": observed.NtN,
			"ntc_observed": observed.NtC,
			"duration_ns":  int64(duration),
		},
	); err != nil {
		return err
	}
	return e.journal.MeasureBoundary("end", end, watchdog)
}

func (e *preparedChainSyncEvidence) Finish() error {
	e.finishOnce.Do(func() {
		e.cancelSampling()
		for _, sampler := range e.samplers {
			e.finishErr = errors.Join(e.finishErr, <-sampler)
		}
		if e.collector != nil {
			e.finishErr = errors.Join(
				e.finishErr,
				e.collector.RecordHostClock("final", e.journal),
			)
		}
	})
	if e.finishErr != nil {
		return fmt.Errorf(
			"finalizing prepared ChainSync evidence: %w",
			e.finishErr,
		)
	}
	return nil
}
