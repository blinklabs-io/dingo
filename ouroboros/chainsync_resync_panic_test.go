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

package ouroboros

import (
	"context"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// requireResyncScheduleUsable fails when an earlier panic left
// futureHeaderResyncMu held.
func requireResyncScheduleUsable(
	t *testing.T,
	o *Ouroboros,
	connId ouroboros.ConnectionId,
) {
	t.Helper()
	pending := make(chan bool, 1)
	go func() { pending <- o.futureHeaderResyncPending(connId) }()
	require.False(t, testutil.RequireReceive(
		t, pending, testutil.AsyncWait,
		"schedule lock still held after a recovered panic",
	), "a panicking schedule left its marker behind")
	done := make(chan bool, 1)
	go func() {
		o.cancelFutureHeaderResync(connId)
		o.chainsyncScheduleAt = func(time.Time, func()) func() {
			return func() {}
		}
		done <- o.scheduleHeaderResync(connId, time.Now(), "after")
	}()
	require.True(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait,
		"header resync schedule blocked after a recovered panic",
	), "header resync was not armed after a recovered panic")
}

func TestHeaderResyncScheduleSurvivesRecoveredPanic(t *testing.T) {
	// Not t.Parallel: goleak inspects every goroutine in the process.
	boom := func() { panic("boom") }
	// due arms a timer that has already fired, so its goroutine is waiting
	// for the schedule to be armed when the panic unwinds.
	due := func(_ time.Time, fn func()) func() {
		fn()
		return func() {}
	}
	onset := time.Now()
	cases := map[string]func(*Ouroboros, ouroboros.ConnectionId){
		"scheduler": func(o *Ouroboros, connId ouroboros.ConnectionId) {
			o.chainsyncScheduleAt = func(_ time.Time, fn func()) func() {
				fn()
				panic("boom")
			}
			o.scheduleHeaderResync(connId, onset, "reason")
		},
		"chooseReason": func(o *Ouroboros, connId ouroboros.ConnectionId) {
			o.chainsyncScheduleAt = due
			o.scheduleHeaderResyncChoosing(connId, onset, func() string {
				panic("boom")
			})
		},
		"earlier timer cancel": func(o *Ouroboros, connId ouroboros.ConnectionId) {
			o.chainsyncScheduleAt = func(time.Time, func()) func() { return boom }
			o.scheduleHeaderResync(connId, onset, "reason")
			o.scheduleHeaderResync(connId, onset.Add(-time.Second), "reason")
		},
		"cancel": func(o *Ouroboros, connId ouroboros.ConnectionId) {
			o.chainsyncScheduleAt = func(time.Time, func()) func() { return boom }
			o.scheduleHeaderResync(connId, onset, "reason")
			o.cancelFutureHeaderResync(connId)
		},
		"stop": func(o *Ouroboros, connId ouroboros.ConnectionId) {
			o.chainsyncScheduleAt = func(time.Time, func()) func() { return boom }
			o.scheduleHeaderResync(connId, onset, "reason")
			defer func() {
				// stopFutureHeaderResyncs closes the schedule for good;
				// reopen it so the lock can be probed by scheduling.
				done := make(chan struct{})
				go func() {
					o.futureHeaderResyncMu.Lock()
					defer o.futureHeaderResyncMu.Unlock()
					o.futureHeaderResyncClosed = false
					close(done)
				}()
				testutil.RequireReceive(
					t, done, testutil.AsyncWait,
					"schedule lock still held after a recovered panic",
				)
			}()
			o.stopFutureHeaderResyncs()
		},
	}
	for name, panicking := range cases {
		t.Run(name, func(t *testing.T) {
			ignore := goleak.IgnoreCurrent()
			bus := event.NewEventBus(nil, nil)
			o := newOuroboros(OuroborosConfig{EventBus: bus})
			o.futureHeaderResyncCtx = context.Background()
			connId := newTestConnId("127.0.0.1:6000", "10.0.0.9:3001")

			require.PanicsWithValue(t, "boom", func() { panicking(o, connId) })
			requireResyncScheduleUsable(t, o, connId)

			bus.Close()
			goleak.VerifyNone(t, ignore)
		})
	}
}
