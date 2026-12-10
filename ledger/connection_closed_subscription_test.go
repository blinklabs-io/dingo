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

package ledger

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestConnectionClosedSubscriptionSurvivesDeliveryStall stalls the
// production connection-closed handler past the event bus delivery bound,
// then checks that a later connection close is still cleaned up.
//
// The handler takes chainsyncMutex, which a fork switch holds while it
// waits, so a stall of one delivery bound is reachable on a live node. If
// the subscription is detached by that stall, every later close is ignored
// and the closed connection stays selected for blockfetch.
func TestConnectionClosedSubscriptionSurvivesDeliveryStall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ls, _, _ := startupReplayFixture(t, 3, 0)
		nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
			"devnet/config.json",
			"devnet",
			cardano.EmbeddedConfigFS,
		)
		require.NoError(t, err)

		// The handler calls GetActiveConnectionFunc last, under
		// chainsyncMutex. Once armed, it parks there on a channel, so the
		// stall is durable inside the bubble and fake time can advance.
		var (
			armed       atomic.Bool
			stalledOnce sync.Once
			releaseOnce sync.Once
		)
		stalled := make(chan struct{})
		releaseCh := make(chan struct{})
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		defer release()

		ls.config.ManualBlockProcessing = true
		ls.config.PromRegistry = prometheus.NewRegistry()
		ls.config.CardanoNodeConfig = nodeCfg
		ls.config.GetActiveConnectionFunc = func() *ouroboros.ConnectionId {
			if armed.Load() {
				stalledOnce.Do(func() { close(stalled) })
				<-releaseCh
			}
			return nil
		}
		t.Cleanup(ls.publishCancel)

		require.NoError(t, ls.Start(t.Context()))
		t.Cleanup(func() { _ = ls.Close() })

		bus := ls.config.EventBus
		stalledConn := testConnectionId(6000, 3001)
		closeEvt := func(connId ouroboros.ConnectionId) event.Event {
			return event.NewEvent(
				ConnectionClosedEventType,
				ConnectionClosedEvent{ConnectionId: connId},
			)
		}

		armed.Store(true)
		bus.Publish(ConnectionClosedEventType, closeEvt(stalledConn))
		<-stalled

		// With the handler parked, DefaultSubscriberBuffer events fill the
		// subscriber's buffer and one more waits on the delivery bound.
		published := make(chan struct{})
		go func() {
			defer close(published)
			for range event.DefaultSubscriberBuffer + 1 {
				bus.Publish(
					ConnectionClosedEventType,
					closeEvt(stalledConn),
				)
			}
		}()

		// Let fake time run past the delivery bound whichever way the
		// publisher resolves, then let the handler drain what it holds.
		bound := time.NewTimer(event.RemoteDeliverTimeout + time.Second)
		select {
		case <-published:
		case <-bound.C:
		}
		bound.Stop()
		release()
		<-published
		synctest.Wait()

		// A connection selected for blockfetch closes after the stall. The
		// handler clears the selection, so that the scheduler does not keep
		// targeting a dead peer.
		closedConn := testConnectionId(6001, 3002)
		ls.chainsyncMutex.Lock()
		ls.setSelectedBlockfetchConnId(closedConn)
		ls.chainsyncMutex.Unlock()

		bus.Publish(ConnectionClosedEventType, closeEvt(closedConn))
		synctest.Wait()

		ls.chainsyncMutex.Lock()
		selected := ls.selectedBlockfetchConnId
		ls.chainsyncMutex.Unlock()
		require.Equal(
			t,
			ouroboros.ConnectionId{},
			selected,
			"connection close after a delivery stall was not handled",
		)
	})
}
