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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	mithrilidentity "github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

type referenceNodeTargetObserver interface {
	Bind(*experiment.Process) error
	Release(func(referenceNodeTargetEvidence) error) error
	Wait(context.Context) (referenceNodeTargetEvidence, error)
	Stop()
}

type referenceNodeTargetObserverFactory func(
	context.Context,
	string,
	mithrilidentity.Point,
	*experiment.Journal,
) (referenceNodeTargetObserver, error)

type referenceNodeTargetResult struct {
	Evidence referenceNodeTargetEvidence
	Err      error
}

type referenceNodeTargetOccurrence struct {
	observation ChainObservation
	occurrence  uint64
	hostClock   experiment.HostClockPair
	clock       experiment.ClockQuality
	credentials experiment.UnixPeerCredentials
	peer        experiment.ProcessIdentity
}

type selectedChainReferenceNodeObserver struct {
	ctx        context.Context
	endpoint   string
	target     mithrilidentity.Point
	targetHash []byte
	started    time.Time
	controller experiment.ProcessIdentity

	cancel    context.CancelFunc
	observers *ChainObservers
	matched   chan referenceNodeTargetEvidence
	release   chan func(referenceNodeTargetEvidence) error
	sequence  atomic.Uint64
	stopOnce  sync.Once

	mu      sync.Mutex
	process *experiment.Process
}

func startReferenceNodeTargetObserver(
	ctx context.Context,
	endpoint string,
	target mithrilidentity.Point,
	journal *experiment.Journal,
) (referenceNodeTargetObserver, error) {
	if ctx == nil || endpoint == "" || journal == nil {
		return nil, errors.New("incomplete reference node target observer")
	}
	targetHash, err := hex.DecodeString(target.Hash)
	if err != nil || len(targetHash) != sha256.Size {
		return nil, errors.Join(
			errors.New("invalid reference node target hash"),
			err,
		)
	}
	controller, err := experiment.InspectProcess(os.Getpid())
	if err != nil {
		return nil, fmt.Errorf("inspecting target observer controller: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	observer := &selectedChainReferenceNodeObserver{
		ctx: runCtx, endpoint: endpoint, target: target, targetHash: targetHash,
		started: time.Now(), controller: controller, cancel: cancel,
		matched: make(chan referenceNodeTargetEvidence, 1),
		release: make(chan func(referenceNodeTargetEvidence) error, 1),
	}
	observer.observers = StartObservers(
		runCtx,
		[]NodeEndpoint{{
			Name: referenceNodeExplorerName, Address: endpoint,
			Role: "producer", IsReference: true,
		}},
		mainnetNetworkMagic,
		nil,
		WithSelectedChainProtocol(),
		WithUnixPeerIdentity(),
		WithObservationJournal(journal),
		WithChainEvidenceSink(observer.observe),
	)
	return observer, nil
}

func (o *selectedChainReferenceNodeObserver) observe(
	observation ChainObservation,
) error {
	occurrence := o.sequence.Add(1)
	if observation.Kind != "roll_forward" || observation.Header == nil ||
		observation.Header.Slot != o.target.Slot ||
		!bytes.Equal(observation.Header.Hash, o.targetHash) {
		return nil
	}
	if observation.Peer == nil {
		return errors.New("reference node target lacks Unix peer credentials")
	}
	record := referenceNodeTargetOccurrence{
		observation: observation,
		occurrence:  occurrence,
		hostClock:   experiment.ReadHostClockPair(),
		clock:       experiment.ReadClockQuality(),
		credentials: observation.Peer.Credentials,
		peer:        observation.Peer.Process,
	}
	var release func(referenceNodeTargetEvidence) error
	select {
	case release = <-o.release:
	case <-o.ctx.Done():
		return context.Cause(o.ctx)
	}
	evidence, err := o.targetEvidence(record)
	if err != nil {
		return err
	}
	if err = release(evidence); err != nil {
		return err
	}
	select {
	case o.matched <- evidence:
		o.cancel()
		return nil
	default:
		return errors.New("reference node target evidence overflow")
	}
}

func (o *selectedChainReferenceNodeObserver) targetEvidence(
	occurrence referenceNodeTargetOccurrence,
) (referenceNodeTargetEvidence, error) {
	o.mu.Lock()
	process := o.process
	o.mu.Unlock()
	if process == nil {
		return referenceNodeTargetEvidence{}, errors.New(
			"reference node target observer is not bound",
		)
	}
	if occurrence.observation.Session == 0 ||
		occurrence.observation.At.Before(o.started) ||
		occurrence.hostClock.Error != "" ||
		!reflect.DeepEqual(occurrence.peer, process.Identity) {
		return referenceNodeTargetEvidence{}, errors.New(
			"invalid reference node target occurrence",
		)
	}
	return referenceNodeTargetEvidence{
		Source: "node-to-client", Endpoint: o.endpoint,
		Session:    occurrence.observation.Session,
		Occurrence: occurrence.occurrence,
		Point:      o.target, ObservedAt: occurrence.observation.At.UTC(),
		ObservedMonotonicNS: occurrence.observation.At.Sub(o.started).Nanoseconds(),
		Controller:          o.controller,
		PeerCredentials:     occurrence.credentials,
		Process:             occurrence.peer,
		ProcessGeneration:   process.Spec.Generation,
		HostClock:           occurrence.hostClock,
		Clock:               occurrence.clock,
		observerStarted:     o.started,
	}, nil
}

func (o *selectedChainReferenceNodeObserver) Bind(
	process *experiment.Process,
) error {
	if process == nil {
		return errors.New("reference node target observer lacks a process")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.process != nil {
		return errors.New("reference node target observer process changed")
	}
	o.process = process
	return nil
}

func (o *selectedChainReferenceNodeObserver) Release(
	onTarget func(referenceNodeTargetEvidence) error,
) error {
	if onTarget == nil {
		return errors.New("reference node target release callback is nil")
	}
	select {
	case o.release <- onTarget:
		return nil
	default:
		return errors.New("reference node target was released more than once")
	}
}

func (o *selectedChainReferenceNodeObserver) Wait(
	ctx context.Context,
) (referenceNodeTargetEvidence, error) {
	receive := func() (referenceNodeTargetEvidence, bool) {
		select {
		case occurrence := <-o.matched:
			return occurrence, true
		default:
			return referenceNodeTargetEvidence{}, false
		}
	}
	var evidence referenceNodeTargetEvidence
	matched := false
	var terminalErr error
	select {
	case evidence = <-o.matched:
		matched = true
	case <-ctx.Done():
		terminalErr = context.Cause(ctx)
	case <-o.observers.Joined():
		terminalErr = context.Canceled
	}
	o.Stop()
	if !matched {
		evidence, matched = receive()
	}
	if !matched {
		if err := o.observers.Err(); err != nil {
			return referenceNodeTargetEvidence{}, err
		}
		return referenceNodeTargetEvidence{}, terminalErr
	}
	return evidence, nil
}

func (o *selectedChainReferenceNodeObserver) Stop() {
	o.stopOnce.Do(func() {
		o.cancel()
		o.observers.Stop()
	})
}
