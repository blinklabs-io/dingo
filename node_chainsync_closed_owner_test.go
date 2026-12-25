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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/stretchr/testify/require"
)

// TestHandleConnManagerClosedOwnerRefusesLateRegistration drives the node's
// cleanup from a managed connection whose peer goes away: the client state is
// removed, and a server callback that is still running registers no new one.
func TestHandleConnManagerClosedOwnerRefusesLateRegistration(t *testing.T) {
	t.Parallel()

	n := newHandleConnManagerClosedTestNode(t)
	cleaned := make(chan struct{})
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		ConnClosedOwnerFunc: func(conn *ouroboros.Connection, isNtC bool, err error) {
			n.handleConnManagerClosedOwner(conn, isNtC, err)
			close(cleaned)
		},
	})
	t.Cleanup(func() { require.NoError(t, cm.Stop(context.Background())) })
	cfg := ochainsync.NewConfig()
	h, err := csmock.New(csmock.Config{Mode: csmock.ModeNtC, ChainSync: cfg})
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close() })
	conn := h.ServerConnection()
	connId := conn.Id()
	server := h.Server()
	require.True(t, cm.AddConnection(conn, false, connId.RemoteAddr.String()))
	_, err = n.chainsyncState.AddClient(connId, ocommon.Point{}, server)
	require.NoError(t, err)

	require.NoError(t, h.Disconnect())
	testutil.RequireReceive(t, cleaned, 10*time.Second, "node cleanup runs")
	_, found := n.chainsyncState.LookupClient(connId)
	require.False(t, found, "cleanup removes the client state")

	_, err = n.chainsyncState.AddClient(connId, ocommon.Point{}, server)
	require.Error(t, err)
	_, found = n.chainsyncState.LookupClient(connId)
	require.False(t, found, "a late callback registers nothing")
}
