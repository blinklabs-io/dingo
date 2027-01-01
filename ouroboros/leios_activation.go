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
	"errors"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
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

const (
	// leiosResetWindow is how long after leios-notify starts on a connection
	// a peer closing it counts as the peer rejecting the Leios request.
	leiosResetWindow = 30 * time.Second
	// leiosUnsupportedTTL is how long a version 16 peer that rejected a Leios
	// request is sent none. It bounds the cost of a close that was not a
	// rejection, and lets a peer that was upgraded be tried again.
	leiosUnsupportedTTL = 10 * time.Minute
)

// leiosV16Peers remembers which version 16 peers rejected a Leios request. A
// negotiated version 16 does not show that a peer runs the mini-protocols:
// cardano-node 12.0.1 does, while 11.2.0 stops at version 16 without them and
// resets the connection on the first request.
type leiosV16Peers struct {
	mu          sync.Mutex
	startedAt   map[ouroboros.ConnectionId]time.Time
	unsupported map[string]time.Time
}

// noteStart records when leios-notify started on connId.
func (p *leiosV16Peers) noteStart(connId ouroboros.ConnectionId, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.startedAt == nil {
		p.startedAt = make(map[ouroboros.ConnectionId]time.Time)
	}
	p.startedAt[connId] = now
}

// forget drops the start time of connId.
func (p *leiosV16Peers) forget(connId ouroboros.ConnectionId) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.startedAt, connId)
}

// noteClose reports whether the close of connId, which ran leios-notify,
// shows that its peer rejected the Leios request, and remembers the peer if so.
func (p *leiosV16Peers) noteClose(
	connId ouroboros.ConnectionId,
	remote string,
	version uint16,
	closeErr error,
	now time.Time,
) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	started, ok := p.startedAt[connId]
	delete(p.startedAt, connId)
	if !ok || version != leiosMinNodeToNodeVersion || remote == "" ||
		!leiosPeerRejection(closeErr) ||
		now.Sub(started) > leiosResetWindow {
		return false
	}
	if p.unsupported == nil {
		p.unsupported = make(map[string]time.Time)
	}
	p.unsupported[remote] = now
	// A peer that never returns would otherwise stay for the life of the
	// process, so drop every expired entry whenever one is added.
	for addr, marked := range p.unsupported {
		if now.Sub(marked) > leiosUnsupportedTTL {
			delete(p.unsupported, addr)
		}
	}
	return true
}

// rejected reports whether remote rejected a Leios request within the TTL.
func (p *leiosV16Peers) rejected(remote string, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	marked, ok := p.unsupported[remote]
	if ok && now.Sub(marked) > leiosUnsupportedTTL {
		delete(p.unsupported, remote)
		return false
	}
	return ok
}

// leiosPeerRejection reports whether err is the peer resetting the
// connection, which is how a peer without the Leios mini-protocols answers
// the first request. An orderly close (EOF) is not a rejection: a healthy peer
// may hang up, and it stays eligible.
func leiosPeerRejection(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ECONNRESET) ||
		strings.Contains(err.Error(), "connection reset by peer")
}

// leiosPeerSpeaks reports whether Leios requests may be sent to conn.
func (o *Ouroboros) leiosPeerSpeaks(conn *ouroboros.Connection) bool {
	if !o.config.LeiosFollowsChain {
		return true
	}
	version, _ := conn.ProtocolVersion()
	if version < leiosMinNodeToNodeVersion {
		return false
	}
	if version == leiosMinNodeToNodeVersion {
		if remote := leiosRemoteAddr(conn.Id()); remote != "" &&
			o.leiosV16Peers.rejected(remote, time.Now()) {
			return false
		}
	}
	return true
}

func leiosRemoteAddr(connId ouroboros.ConnectionId) string {
	if connId.RemoteAddr == nil {
		return ""
	}
	return connId.RemoteAddr.String()
}

// noteLeiosConnClosed remembers a version 16 peer that closed the connection
// soon after leios-notify started on it, so the next connection to it runs no
// Leios protocol and the peer keeps serving chain-sync.
func (o *Ouroboros) noteLeiosConnClosed(e connmanager.ConnectionClosedEvent) {
	// A close that arrives after a replacement took the same ConnectionId
	// describes the old connection and must not touch the replacement's record.
	if o.connManager.IsStaleClose(e) {
		return
	}
	if e.Connection == nil || e.LocalCloseReason != "" {
		o.leiosV16Peers.forget(e.ConnectionId)
		return
	}
	version, _ := e.Connection.ProtocolVersion()
	remote := leiosRemoteAddr(e.ConnectionId)
	if !o.leiosV16Peers.noteClose(
		e.ConnectionId, remote, version, e.Error, time.Now(),
	) {
		return
	}
	o.config.Logger.Warn(
		"peer on node-to-node version 16 closed the connection after a Leios request; sending it no more for a while",
		"component", "ouroboros",
		"remote_address", remote,
		"error", e.Error,
		"retry_after", leiosUnsupportedTTL.String(),
	)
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
