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
	"net"
	"testing"
	"time"

	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/stretchr/testify/require"
)

// WithOutboundSourcePort must reach the dialer: the node's connection
// manager dials from the given port, so a peer can recognise the connection
// as coming from this node's listening address and reuse it as full duplex
// instead of dialing back. The node passes the port on to the connection
// manager in newConnectionManager.
func TestNewConnectionManagerDialsFromOutboundSourcePort(t *testing.T) {
	t.Parallel()

	// Reserve a free port for the source port.
	reserve, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	sourcePort := reserve.Addr().(*net.TCPAddr).Port
	// Hold the reservation until the target listener exists so the OS
	// cannot hand the source port to the target.
	reserveClosed := false
	t.Cleanup(func() {
		if !reserveClosed {
			_ = reserve.Close()
		}
	})

	target, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = target.Close() })
	require.NotEqual(t, sourcePort, target.Addr().(*net.TCPAddr).Port)
	accepted := make(chan *net.TCPAddr, 1)
	go func() {
		conn, err := target.Accept()
		if err != nil {
			return
		}
		accepted <- conn.RemoteAddr().(*net.TCPAddr)
		// Fail the handshake; only the dial's source address matters.
		_ = conn.Close()
	}()

	n := &Node{
		config: NewConfig(WithOutboundSourcePort(uint(sourcePort))),
		ctx:    t.Context(),
	}
	n.ouroborosRef.Store(&ouroborosPkg.Ouroboros{})
	cm := n.newConnectionManager()
	t.Cleanup(func() { _ = cm.Stop(context.Background()) })

	require.NoError(t, reserve.Close())
	reserveClosed = true

	conn, err := cm.CreateOutboundConn(t.Context(), target.Addr().String())
	if conn != nil {
		_ = conn.Close(context.Background())
	}
	select {
	case remote := <-accepted:
		require.Equal(t, sourcePort, remote.Port,
			"the outbound connection must use the configured source port")
	case <-time.After(10 * time.Second):
		t.Fatalf("no outbound connection arrived (dial error: %v)", err)
	}
}
