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
	ouroboros "github.com/blinklabs-io/gouroboros"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// leiosMinNodeToNodeVersion is the lowest negotiated node-to-node version on
// which a chain-following node sends Leios requests. A peer that does not run
// the mini-protocols resets the connection on the first request. cardano-node
// offers them from version 16 and 11.3.0 also offers 17, while 11.2.0 stops at
// a version 16 without them.
const leiosMinNodeToNodeVersion = 17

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

// startLeiosForDijkstraPeer starts leios-notify on a connection that has
// delivered a Dijkstra header. It covers connections opened before the chain
// forked, and a ledger still behind the fork.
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
