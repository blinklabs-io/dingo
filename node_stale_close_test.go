// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dingo

import (
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestChainSelectorIgnoresCloseOfReplacedConnection(t *testing.T) {
	t.Parallel()

	bus := event.NewEventBus(nil, nil)
	t.Cleanup(func() { bus.Stop() })
	cs := chainselection.NewChainSelector(chainselection.ChainSelectorConfig{
		EvaluationInterval: time.Hour,
		SecurityParam:      1,
	})
	n := newChainSelectorSubscriptionTestNode(t, bus, cs)

	closed, err := ouroboros.NewConnection()
	require.NoError(t, err)
	replacement, err := ouroboros.NewConnection()
	require.NoError(t, err)
	require.Equal(t, closed.Id(), replacement.Id())
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(replacement, false, "127.0.0.1:3001"))
	t.Cleanup(func() { replacement.ErrorChan() <- errors.New("test done") })
	n.setConnManager(cm)
	n.subscribeChainSelectorEvents()

	id := replacement.Id()
	cs.UpdatePeerTip(id, ochainsync.Tip{
		Point:       ocommon.NewPoint(10, []byte("replacement")),
		BlockNumber: 1,
	}, nil)
	require.NotNil(t, cs.GetPeerTip(id))

	publishClose := func(conn *ouroboros.Connection) {
		bus.Publish(
			connmanager.ConnectionClosedEventType,
			event.NewEvent(
				connmanager.ConnectionClosedEventType,
				connmanager.ConnectionClosedEvent{
					ConnectionId: id,
					Connection:   conn,
				},
			),
		)
	}
	publishClose(closed)
	// The live close below is handled after the stale one, so the peer
	// still being present until then shows the stale one was ignored.
	require.Never(t, func() bool {
		return cs.GetPeerTip(id) == nil
	}, 100*time.Millisecond, 5*time.Millisecond,
		"close of a replaced connection removed the replacement's peer")

	publishClose(replacement)
	require.Eventually(t, func() bool {
		return cs.GetPeerTip(id) == nil
	}, time.Second, 5*time.Millisecond,
		"close of the current connection must remove its peer")
}
