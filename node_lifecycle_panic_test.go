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

package dingo

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/bark"
	dblifecycle "github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// panicWhilePausedHandler panics on the first record logged while bark's
// database is paused.
type panicWhilePausedHandler struct {
	slog.Handler
	bark     *bark.Bark
	panicked *atomic.Bool
}

func (h panicWhilePausedHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h panicWhilePausedHandler) Handle(context.Context, slog.Record) error {
	_, release, err := h.bark.Acquire()
	if err == nil {
		release()
		return nil
	}
	if h.panicked.CompareAndSwap(false, true) {
		panic("boom")
	}
	return nil
}

func TestLiveLifecyclePanicDoesNotLeaveBarkPaused(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*testing.T, *Node, uint64){
		"truncate": func(t *testing.T, n *Node, slot uint64) {
			_, _ = n.Truncate(t.Context(), dblifecycle.TruncateTarget{Slot: &slot})
		},
		"restore": func(t *testing.T, n *Node, _ uint64) {
			dir := t.TempDir() + "/snapshot"
			_, err := n.Snapshot(t.Context(), dir, "snapshot", "")
			require.NoError(t, err)
			armPanic(t, n)
			_, _ = n.Restore(t.Context(), dir)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n, points := newLiveLifecycleTestNode(t, 4)
			b, err := bark.NewBark(bark.BarkConfig{DB: n.db, Port: 1})
			require.NoError(t, err)
			n.bark = b
			if name == "truncate" {
				armPanic(t, n)
			}

			require.PanicsWithValue(t, "boom", func() {
				run(t, n, points[1].Slot)
			})

			require.ErrorIs(t, n.ctx.Err(), context.Canceled,
				"node was not shut down after the panic")
			_, _, err = b.Acquire()
			require.ErrorIs(t, err, bark.ErrDBUnavailable)
			paused := make(chan struct{})
			go func() {
				b.PauseDB()
				close(paused)
			}()
			testutil.RequireReceive(t, paused, testutil.AsyncWait,
				"the next PauseDB blocked after a recovered panic")
		})
	}
}

func armPanic(t *testing.T, n *Node) {
	t.Helper()
	n.config.logger = slog.New(panicWhilePausedHandler{
		Handler:  n.config.logger.Handler(),
		bark:     n.bark,
		panicked: new(atomic.Bool),
	})
}
