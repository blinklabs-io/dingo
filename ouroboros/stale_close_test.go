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

package ouroboros

import (
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/stretchr/testify/require"
)

func TestHandleConnClosedEventIgnoresClosedPredecessorOfLiveConnection(
	t *testing.T,
) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()

	closed := newChainsyncResyncTestConnection(t, "127.0.0.2:3001")
	replacement := newChainsyncResyncTestConnection(t, "127.0.0.2:3001")
	defer replacement.Close(t.Context())
	require.Equal(t, closed.Id(), replacement.Id())
	require.NotSame(t, closed, replacement)

	manager := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{Logger: logger},
	)
	require.True(t, manager.AddConnection(
		replacement, true, replacement.Id().RemoteAddr.String(),
	))

	o := newOuroboros(OuroborosConfig{Logger: logger})
	defer func() { require.NoError(t, o.Close()) }()
	o.connManager = manager
	o.chainsyncState = chainsync.NewStateWithConfig(
		bus, nil, chainsync.DefaultConfig(),
	)
	id := replacement.Id()
	require.True(t, o.chainsyncState.AddClientConnId(id))

	staleClose := connmanager.ConnectionClosedEvent{
		ConnectionId: id,
		Connection:   closed,
	}
	o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType, staleClose,
	))
	require.True(
		t,
		o.chainsyncState.HasClientConnId(id),
		"close of a replaced connection removed the replacement's chainsync client",
	)

	liveClose := connmanager.ConnectionClosedEvent{
		ConnectionId: id,
		Connection:   replacement,
	}
	o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType, liveClose,
	))
	require.False(
		t,
		o.chainsyncState.HasClientConnId(id),
		"close of the current connection must remove its chainsync client",
	)
}
