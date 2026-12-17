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

import "time"

const (
	// mutualDialGrace is how long a node leaves the redial of a topology
	// peer to that peer, when the peer dials it from its own listening
	// address. It bounds the delay when the peer never redials.
	mutualDialGrace = 5 * time.Second
	// mutualDialPoll is how often the wait looks for the peer's connection.
	mutualDialPoll = 250 * time.Millisecond
)

// yieldsDialToPeerLocked reports whether this node leaves the redial of peer
// to the peer. Two nodes that list each other as topology peers both redial
// when their shared connection closes, and the two connections cross: the
// node that receives the peer's dial from the peer's exact address closes
// its own outbound, so one connection is closed on arrival.
//
// Both ends of one connection agree on which of them dialed it, whatever
// addresses or ports either side sees. When the connection that closed was
// dialed by the peer, the peer redials it and this node yields; when this
// node dialed it, this node redials at once.
// Callers must hold p.mu.
func (p *PeerGovernor) yieldsDialToPeerLocked(peer *Peer) bool {
	return peer != nil && p.isTopologyPeer(peer.Source) &&
		peer.lastClosedInbound
}
