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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPeerConnectionsListsNodeToNodeConnectionsOnly(t *testing.T) {
	t.Parallel()

	cm := NewConnectionManager(ConnectionManagerConfig{})
	cm.connections[connectionIDForMetricsTest(1)] = &connectionInfo{
		peerAddr:  "Relay.Example.com:3001",
		isInbound: true,
	}
	cm.connections[connectionIDForMetricsTest(2)] = &connectionInfo{
		peerAddr:  "198.51.100.11:4001",
		isInbound: false,
	}
	cm.connections[connectionIDForMetricsTest(3)] = &connectionInfo{
		peerAddr: "unix",
		isNtC:    true,
	}

	got := cm.PeerConnections()

	byAddr := make(map[string]PeerConnectionInfo, len(got))
	for _, c := range got {
		byAddr[c.PeerAddr] = c
	}
	require.Len(t, got, 2, "node-to-client connections are not peers")
	require.True(t, byAddr["relay.example.com:3001"].Inbound)
	require.False(t, byAddr["198.51.100.11:4001"].Inbound)
	require.Equal(t, connectionIDForMetricsTest(1), byAddr["relay.example.com:3001"].Id)
}

func TestPeerConnectionsNilManager(t *testing.T) {
	t.Parallel()

	var cm *ConnectionManager
	require.Empty(t, cm.PeerConnections())
}
