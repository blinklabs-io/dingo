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
	ouroboros "github.com/blinklabs-io/gouroboros"
)

// PeerConnectionInfo describes one tracked node-to-node connection.
type PeerConnectionInfo struct {
	// Id is the key the connection is tracked under.
	Id ouroboros.ConnectionId
	// PeerAddr is the remote address the connection was registered with,
	// normalized as by NormalizePeerAddr.
	PeerAddr string
	// Inbound is true when the peer dialed this node.
	Inbound bool
	// FullDuplex is true when the handshake negotiated
	// InitiatorAndResponder mode, whichever side dialed.
	FullDuplex bool
}

// PeerConnections returns a snapshot of every tracked node-to-node
// connection. Node-to-client connections are not included. The snapshot is
// taken under the connection lock and is safe to inspect afterwards.
func (c *ConnectionManager) PeerConnections() []PeerConnectionInfo {
	if c == nil {
		return nil
	}
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	ret := make([]PeerConnectionInfo, 0, len(c.connections))
	for id, info := range c.connections {
		if info == nil || info.isNtC {
			continue
		}
		ret = append(ret, PeerConnectionInfo{
			Id:         id,
			PeerAddr:   NormalizePeerAddr(info.peerAddr),
			Inbound:    info.isInbound,
			FullDuplex: connectionIsDuplex(info.conn),
		})
	}
	return ret
}
