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

package connmanager

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
)

// Two nodes that dial from their listening ports give a reconnect the same
// ConnectionId as the connection that just closed. The replacement arrives
// while the closed connection's teardown is still running; it must not be
// registered, and so cannot start protocols or acquire ConnectionId-keyed
// state, until that teardown has finished.
func TestReplacementWaitsForCloseTeardown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan ConnectionClosedEvent, 1)
		release := make(chan struct{})
		var cm *ConnectionManager
		cm = NewConnectionManager(ConnectionManagerConfig{
			ConnTeardownFunc: func(e ConnectionClosedEvent) {
				if cm.GetConnectionById(e.ConnectionId) != nil {
					t.Error("a connection was registered under the id being torn down")
				}
				entered <- e
				<-release
			},
		})
		closed := newUnstartedConnection(t)
		replacement := newUnstartedConnection(t)
		id := closed.Id()
		require.Equal(t, id, replacement.Id())
		require.True(t, cm.AddConnection(closed, false, "127.0.0.1:3001"))

		closeErr := errors.New("closed")
		closed.ErrorChan() <- closeErr
		synctest.Wait()
		torn := <-entered
		require.Same(t, closed, torn.Connection)
		require.Equal(t, id, torn.ConnectionId)
		require.ErrorIs(t, torn.Error, closeErr)

		added := make(chan bool, 1)
		go func() {
			added <- cm.AddConnection(replacement, true, "127.0.0.1:3001")
		}()
		synctest.Wait()
		select {
		case <-added:
			t.Fatal("replacement registered while the closed connection's teardown was running")
		default:
		}
		require.Nil(t, cm.GetConnectionById(id))

		close(release)
		synctest.Wait()
		require.True(t, <-added)
		require.Same(t, replacement, cm.GetConnectionById(id))

		replacement.ErrorChan() <- errors.New("test done")
		synctest.Wait()
		require.Len(t, entered, 1)
	})
}

// A replacement registered while the old connection is still live evicts it,
// and the evicted connection's own watcher then finds the replacement and
// does nothing. The eviction must tear the old connection down itself, before
// the replacement is registered, or its ConnectionId-keyed state (counters,
// chainsync client, chain selection peer) passes to the replacement.
func TestEvictedConnectionIsTornDownBeforeReplacement(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			cm        *ConnectionManager
			torn      []ConnectionClosedEvent
			wasActive []bool
		)
		cm = NewConnectionManager(ConnectionManagerConfig{
			ConnTeardownFunc: func(e ConnectionClosedEvent) {
				torn = append(torn, e)
				wasActive = append(
					wasActive,
					cm.GetConnectionById(e.ConnectionId) != nil,
				)
			},
		})
		evicted := newUnstartedConnection(t)
		replacement := newUnstartedConnection(t)
		require.Equal(t, evicted.Id(), replacement.Id())
		require.True(t, cm.AddConnection(evicted, false, "127.0.0.1:3001"))
		require.True(t, cm.AddConnection(replacement, false, "127.0.0.1:3001"))

		require.Len(t, torn, 1)
		require.Same(t, evicted, torn[0].Connection)
		require.ErrorIs(t, torn[0].Error, errConnectionReplaced)
		require.False(t, wasActive[0], "replacement registered before the evicted connection was torn down")
		require.Same(t, replacement, cm.GetConnectionById(replacement.Id()))

		for _, conn := range []*ouroboros.Connection{evicted, replacement} {
			conn.ErrorChan() <- errors.New("test done")
		}
		synctest.Wait()
		require.Len(t, torn, 2, "only the replacement's own close adds a teardown")
		require.Same(t, replacement, torn[1].Connection)
	})
}

// Stop snapshots the connection map while an eviction is still tearing down
// the old connection with the manager mutex released. The replacement that
// registers afterwards would be missing from that snapshot, so it must be
// refused rather than left open for the rest of the process.
func TestReplacementRegisteredDuringStopIsRejected(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		cm := NewConnectionManager(ConnectionManagerConfig{
			ConnTeardownFunc: func(ConnectionClosedEvent) {
				select {
				case entered <- struct{}{}:
					<-release
				default:
				}
			},
		})
		existing := newUnstartedConnection(t)
		replacement := newUnstartedConnection(t)
		require.Equal(t, existing.Id(), replacement.Id())
		require.True(t, cm.AddConnection(existing, false, "127.0.0.1:3001"))

		added := make(chan bool, 1)
		go func() {
			added <- cm.AddConnection(replacement, false, "127.0.0.1:3001")
		}()
		synctest.Wait()
		<-entered

		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		stopped := make(chan error, 1)
		go func() { stopped <- cm.Stop(ctx) }()
		synctest.Wait()

		close(release)
		synctest.Wait()
		require.False(t, <-added, "connection registered after Stop began")
		require.Nil(t, cm.GetConnectionById(replacement.Id()))
		// The evicted connection's watcher still holds Stop's wait group.
		existing.ErrorChan() <- errors.New("test done")
		synctest.Wait()
		require.NoError(t, <-stopped)
	})
}
