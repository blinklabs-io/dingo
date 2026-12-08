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
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
)

type addressedPipe struct {
	net.Conn
	local, remote net.Addr
}

func (p addressedPipe) LocalAddr() net.Addr  { return p.local }
func (p addressedPipe) RemoteAddr() net.Addr { return p.remote }

// newGovernorTestConnectionPair negotiates a full-duplex connection on each
// end of an in-memory transport. It uses TCP identities for governor policy
// and can run under synctest without involving the network poller.
func newGovernorTestConnectionPair(
	t *testing.T,
	serverID ouroboros.ConnectionId,
	serverOptions ...ouroboros.ConnectionOptionFunc,
) (server, client *ouroboros.Connection) {
	t.Helper()
	serverWire, clientWire := net.Pipe()
	t.Cleanup(func() {
		_ = serverWire.Close()
		_ = clientWire.Close()
	})
	connect := func(
		wire net.Conn,
		isServer bool,
		options ...ouroboros.ConnectionOptionFunc,
	) (*ouroboros.Connection, error) {
		return ouroboros.NewConnection(append(
			[]ouroboros.ConnectionOptionFunc{
				ouroboros.WithConnection(wire),
				ouroboros.WithServer(isServer),
				ouroboros.WithNetworkMagic(withholdTestNetworkMagic),
				ouroboros.WithNodeToNode(true),
				ouroboros.WithFullDuplex(true),
			}, options...,
		)...)
	}
	type result struct {
		conn *ouroboros.Connection
		err  error
	}
	serverResult := make(chan result, 1)
	go func() {
		conn, err := connect(addressedPipe{
			Conn: serverWire, local: serverID.LocalAddr, remote: serverID.RemoteAddr,
		}, true, serverOptions...)
		serverResult <- result{conn: conn, err: err}
	}()
	client, err := connect(addressedPipe{
		Conn: clientWire, local: serverID.RemoteAddr, remote: serverID.LocalAddr,
	}, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connmanager.CloseOuroborosConn(context.Background(), client) })

	accepted := testutil.RequireReceive(t, serverResult, 5*time.Second,
		"the server must complete the handshake")
	require.NoError(t, accepted.err)
	t.Cleanup(func() {
		_ = connmanager.CloseOuroborosConn(context.Background(), accepted.conn)
	})
	return accepted.conn, client
}
