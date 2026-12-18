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
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A reconnect between nodes that dial from their listening ports reuses the
// closed connection's ConnectionId. The closed connection's chain selection
// peer must be gone by the time the replacement is registered.
func TestConnTeardownRemovesPeerBeforeReplacementRegisters(t *testing.T) {
	t.Parallel()

	bus := event.NewEventBus(nil, nil)
	t.Cleanup(func() { bus.Stop() })
	cs := chainselection.NewChainSelector(chainselection.ChainSelectorConfig{
		EvaluationInterval: time.Hour,
		SecurityParam:      1,
	})
	n := newChainSelectorSubscriptionTestNode(t, bus, cs)
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		EventBus:         bus,
		ConnTeardownFunc: n.handleConnManagerTeardown,
	})

	closed, err := ouroboros.NewConnection()
	require.NoError(t, err)
	replacement, err := ouroboros.NewConnection()
	require.NoError(t, err)
	id := closed.Id()
	require.Equal(t, id, replacement.Id())
	require.True(t, cm.AddConnection(closed, false, "127.0.0.1:3001"))
	tip := func(hash string) ochainsync.Tip {
		return ochainsync.Tip{
			Point:       ocommon.NewPoint(10, []byte(hash)),
			BlockNumber: 1,
		}
	}
	cs.UpdatePeerTip(id, tip("closed"), nil)
	require.NotNil(t, cs.GetPeerTip(id))

	closed.ErrorChan() <- errors.New("closed")
	// Whether the close is processed first or the replacement evicts the
	// closed connection, its teardown completes before this returns.
	require.True(t, cm.AddConnection(replacement, false, "127.0.0.1:3001"))
	require.Nil(t, cs.GetPeerTip(id),
		"closed connection's peer outlived its teardown")

	cs.UpdatePeerTip(id, tip("replacement"), nil)
	replacement.ErrorChan() <- errors.New("test done")
	testutil.WaitForCondition(t, func() bool {
		return cs.GetPeerTip(id) == nil
	}, testutil.AsyncWait,
		"close of the current connection must remove its peer")
}
