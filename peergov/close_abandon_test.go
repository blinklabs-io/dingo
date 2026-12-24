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

package peergov

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// gatedCloser is a connection whose Close waits for release, as a real one
// waits for its running protocol callbacks.
type gatedCloser struct {
	release <-chan struct{}
	closed  chan struct{}
}

func (c *gatedCloser) Close() error {
	<-c.release
	close(c.closed)
	return nil
}

// A governor pass waits for the connections it closes while the governor
// runs, but stops waiting once the governor stops, so a close stuck on a
// protocol callback cannot hold up Stop. The stuck close is left to finish on
// its own, and the connections after it are still closed.
func TestClosePassStopsWaitingWhenGovernorStops(t *testing.T) {
	t.Parallel()

	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus: newMockEventBus(),
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pg.ctx = ctx

	released := make(chan struct{})
	open := make(chan struct{})
	stuck := &gatedCloser{release: open, closed: make(chan struct{})}
	next := &gatedCloser{release: released, closed: make(chan struct{})}
	close(released)

	passDone := make(chan struct{})
	go func() {
		defer close(passDone)
		pg.closeDeferred([]deferredClose{{conn: stuck}, {conn: next}})
	}()

	testutil.RequireNoReceive(t, passDone, 100*time.Millisecond,
		"the pass must wait for a close while the governor runs")

	cancel()
	testutil.RequireReceive(t, passDone, 5*time.Second,
		"the pass must stop waiting once the governor stops")
	testutil.RequireReceive(t, next.closed, 5*time.Second,
		"the connection after the stuck one must still be closed")
	testutil.RequireNoReceive(t, stuck.closed, 50*time.Millisecond,
		"the stuck close has not been released")

	close(open)
	testutil.RequireReceive(t, stuck.closed, 5*time.Second,
		"the abandoned close must still finish")
}
