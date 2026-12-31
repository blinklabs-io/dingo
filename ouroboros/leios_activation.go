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

package ouroboros

import (
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// leiosMinNodeToNodeVersion is the lowest negotiated node-to-node version on
// which a chain-following node sends Leios requests. A peer that does not run
// the mini-protocols resets the connection on the first request. cardano-node
// offers them from version 16 and 11.3.0 also offers 17, while 11.2.0 stops at
// a version 16 without them. Requests start only once the ledger is in a Leios
// era, so an 11.2.0 peer on a network still before Dijkstra is never sent one.
// 11.2.0 is not compatible with Dijkstra chains such as Preview, so from then
// on a version 16 peer is treated as speaking Leios.
const leiosMinNodeToNodeVersion = 16

// leiosPeerSpeaks reports whether Leios requests may be sent to conn.
func (o *Ouroboros) leiosPeerSpeaks(conn *ouroboros.Connection) bool {
	if !o.config.LeiosFollowsChain {
		return true
	}
	version, _ := conn.ProtocolVersion()
	return version >= leiosMinNodeToNodeVersion
}

// leiosLedgerActive reports whether the applied ledger is in an era with
// Linear Leios, which is every era from Dijkstra.
func (o *Ouroboros) leiosLedgerActive() bool {
	if isNilInterface(o.ledgerState) {
		return false
	}
	_, ok := o.ledgerState.GetCurrentPParams().(*gdijkstra.DijkstraProtocolParameters)
	return ok
}

// subscribeLeiosActivation starts leios-notify on open connections when the
// applied ledger forks into Dijkstra.
func (o *Ouroboros) subscribeLeiosActivation() {
	if !o.config.EnableLeios || !o.config.LeiosFollowsChain {
		return
	}
	o.subscribeTracked(event.HardForkEventType, o.startLeiosOnHardFork)
}

// startLeiosOnHardFork starts leios-notify on every connection running client
// protocols once the applied ledger enters an era with Linear Leios. It covers
// connections opened before the fork whose peers deliver no Dijkstra header.
func (o *Ouroboros) startLeiosOnHardFork(evt event.Event) {
	hf, ok := evt.Data.(event.HardForkEvent)
	if !ok || hf.ToEra < gdijkstra.EraIdDijkstra || o.connManager == nil {
		return
	}
	for _, peer := range o.connManager.PeerConnections() {
		// An inbound connection that is not full duplex runs no clients.
		if peer.Inbound && !peer.FullDuplex {
			continue
		}
		o.startLeiosForDijkstraPeer(peer.Id)
	}
}

// startLeiosForDijkstraPeer starts leios-notify on a connection once the chain
// reached Dijkstra, by a header from that peer or the applied ledger. It
// covers connections opened before the chain forked, and a ledger still
// behind the fork.
func (o *Ouroboros) startLeiosForDijkstraPeer(connId ouroboros.ConnectionId) {
	if !o.config.EnableLeios || !o.config.LeiosFollowsChain ||
		o.connManager == nil {
		return
	}
	if err := o.startLeiosnotify(connId); err != nil {
		o.clientStartFailureLog(
			o.config.Logger.Warn, connId, err,
		)(
			"failed to start leiosnotify client",
			"error", err,
			"connection_id", connId.String(),
		)
	}
}
