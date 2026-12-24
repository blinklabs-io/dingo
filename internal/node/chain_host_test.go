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

package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type chainHostEventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *chainHostEventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *chainHostEventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

type fakeChainRuntime struct {
	name     string
	events   *chainHostEventLog
	startErr error
	stopErr  error

	mu      sync.Mutex
	ctx     context.Context
	started chan struct{}
	fatal   chan error
}

func newFakeChainRuntime(
	name string,
	events *chainHostEventLog,
) *fakeChainRuntime {
	return &fakeChainRuntime{
		name:    name,
		events:  events,
		started: make(chan struct{}),
		fatal:   make(chan error, 1),
	}
}

func (r *fakeChainRuntime) Start(ctx context.Context) error {
	r.events.add("start:" + r.name)
	r.mu.Lock()
	r.ctx = ctx
	r.mu.Unlock()
	close(r.started)
	return r.startErr
}

func (r *fakeChainRuntime) Wait() error {
	r.mu.Lock()
	ctx := r.ctx
	r.mu.Unlock()
	select {
	case err := <-r.fatal:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *fakeChainRuntime) Stop() error {
	r.events.add("stop:" + r.name)
	return r.stopErr
}

type fakeChainRuntimeFactory struct {
	events   *chainHostEventLog
	runtimes map[string]*fakeChainRuntime
	failName string
	failErr  error
}

func (f *fakeChainRuntimeFactory) New(
	_ context.Context,
	name string,
) (chainRuntime, error) {
	f.events.add("new:" + name)
	if name == f.failName {
		return nil, f.failErr
	}
	return f.runtimes[name], nil
}

func TestNewChainHostValidatesNames(t *testing.T) {
	t.Parallel()
	factory := &fakeChainRuntimeFactory{}
	for _, test := range []struct {
		name  string
		names []string
	}{
		{name: "empty", names: []string{""}},
		{name: "whitespace", names: []string{" \t"}},
		{name: "duplicate", names: []string{"cardano", "cardano"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := newChainHost(test.names, factory)
			require.Error(t, err)
		})
	}
	_, err := newChainHost([]string{"cardano"}, nil)
	require.Error(t, err)
}

func TestChainHostStartsInOrderAndStopsInReverse(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtimes := map[string]*fakeChainRuntime{
		"alpha": newFakeChainRuntime("alpha", events),
		"beta":  newFakeChainRuntime("beta", events),
		"gamma": newFakeChainRuntime("gamma", events),
	}
	host, err := newChainHost(
		[]string{"alpha", "beta", "gamma"},
		&fakeChainRuntimeFactory{events: events, runtimes: runtimes},
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{"alpha", "beta", "gamma"},
		host.orderedNames,
	)

	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(ctx) }()
	<-runtimes["gamma"].started
	host.mu.Lock()
	runtime, ok := host.runtimes["beta"]
	host.mu.Unlock()
	require.True(t, ok)
	require.Same(t, runtimes["beta"], runtime)

	cancel()
	require.ErrorIs(t, <-runErr, context.Canceled)
	require.NoError(t, host.Stop())
	require.NoError(t, host.Stop())
	require.Equal(t, []string{
		"new:alpha", "start:alpha",
		"new:beta", "start:beta",
		"new:gamma", "start:gamma",
		"stop:gamma", "stop:beta", "stop:alpha",
	}, events.snapshot())
}

func TestChainHostCancellationPreservesPeerShutdownError(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	wantErr := errors.New("peer shutdown failed")
	runtimes := map[string]*fakeChainRuntime{
		"owner": newFakeChainRuntime("owner", events),
		"peer":  newFakeChainRuntime("peer", events),
	}
	runtimes["peer"].stopErr = wantErr
	host, err := newChainHost(
		[]string{"owner", "peer"},
		&fakeChainRuntimeFactory{events: events, runtimes: runtimes},
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(ctx) }()
	<-runtimes["peer"].started
	cancel()
	err = <-runErr
	require.ErrorIs(t, err, wantErr)
	require.NotErrorIs(t, err, context.Canceled)
}

func TestChainHostNormalizesRuntimeCancellationAfterParentCancel(
	t *testing.T,
) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	host := &chainHost{}
	err := host.finishRuntime(ctx, chainRuntimeResult{
		err: fmt.Errorf("runtime stopped: %w", context.Canceled),
	})
	require.Equal(t, context.Canceled, err)
}

func TestChainHostRollsBackFactoryFailure(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtimes := map[string]*fakeChainRuntime{
		"alpha": newFakeChainRuntime("alpha", events),
		"beta":  newFakeChainRuntime("beta", events),
	}
	wantErr := errors.New("factory failed")
	host, err := newChainHost(
		[]string{"alpha", "beta", "gamma"},
		&fakeChainRuntimeFactory{
			events:   events,
			runtimes: runtimes,
			failName: "gamma",
			failErr:  wantErr,
		},
	)
	require.NoError(t, err)
	err = host.Run(t.Context())
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, []string{
		"new:alpha", "start:alpha",
		"new:beta", "start:beta",
		"new:gamma",
		"stop:beta", "stop:alpha",
	}, events.snapshot())
}

func TestChainHostRollsBackStartFailure(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtimes := map[string]*fakeChainRuntime{
		"alpha": newFakeChainRuntime("alpha", events),
		"beta":  newFakeChainRuntime("beta", events),
		"gamma": newFakeChainRuntime("gamma", events),
	}
	wantErr := errors.New("start failed")
	runtimes["gamma"].startErr = wantErr
	host, err := newChainHost(
		[]string{"alpha", "beta", "gamma"},
		&fakeChainRuntimeFactory{events: events, runtimes: runtimes},
	)
	require.NoError(t, err)
	err = host.Run(t.Context())
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, []string{
		"new:alpha", "start:alpha",
		"new:beta", "start:beta",
		"new:gamma", "start:gamma",
		"stop:gamma", "stop:beta", "stop:alpha",
	}, events.snapshot())
}

func TestChainHostStopsAllOnFatalRuntimeError(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtimes := map[string]*fakeChainRuntime{
		"alpha": newFakeChainRuntime("alpha", events),
		"beta":  newFakeChainRuntime("beta", events),
		"gamma": newFakeChainRuntime("gamma", events),
	}
	host, err := newChainHost(
		[]string{"alpha", "beta", "gamma"},
		&fakeChainRuntimeFactory{events: events, runtimes: runtimes},
	)
	require.NoError(t, err)
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(t.Context()) }()
	<-runtimes["gamma"].started
	wantErr := errors.New("ledger failed")
	runtimes["beta"].fatal <- wantErr
	require.ErrorIs(t, <-runErr, wantErr)
	require.Equal(t, []string{
		"new:alpha", "start:alpha",
		"new:beta", "start:beta",
		"new:gamma", "start:gamma",
		"stop:gamma", "stop:beta", "stop:alpha",
	}, events.snapshot())
}

func TestChainHostCleanRuntimeExitStopsAll(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtimes := map[string]*fakeChainRuntime{
		"alpha": newFakeChainRuntime("alpha", events),
		"beta":  newFakeChainRuntime("beta", events),
	}
	host, err := newChainHost(
		[]string{"alpha", "beta"},
		&fakeChainRuntimeFactory{events: events, runtimes: runtimes},
	)
	require.NoError(t, err)
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(t.Context()) }()
	<-runtimes["beta"].started
	runtimes["alpha"].fatal <- nil
	require.NoError(t, <-runErr)
	require.Equal(t, []string{
		"new:alpha", "start:alpha",
		"new:beta", "start:beta",
		"stop:beta", "stop:alpha",
	}, events.snapshot())
}

func TestChainHostJoinsStopErrors(t *testing.T) {
	t.Parallel()
	events := &chainHostEventLog{}
	runtime := newFakeChainRuntime("cardano", events)
	wantErr := errors.New("stop failed")
	runtime.stopErr = wantErr
	host, err := newChainHost(
		[]string{"cardano"},
		&fakeChainRuntimeFactory{
			events: events,
			runtimes: map[string]*fakeChainRuntime{
				"cardano": runtime,
			},
		},
	)
	require.NoError(t, err)
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(t.Context()) }()
	<-runtime.started
	runtime.fatal <- fmt.Errorf("fatal")
	require.ErrorIs(t, <-runErr, wantErr)
	require.ErrorIs(t, host.Stop(), wantErr)
	require.Equal(t, []string{
		"new:cardano", "start:cardano", "stop:cardano",
	}, events.snapshot())
}
