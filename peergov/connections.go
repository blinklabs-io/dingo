// Copyright 2025 Blink Labs Software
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
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/handshake"
)

// errOutboundClosedBeforeAttach is the dial failure recorded for a connection
// that closed before the worker could record it on its peer.
var errOutboundClosedBeforeAttach = errors.New(
	"outbound connection closed before it was recorded",
)

var networkMagicFieldPattern = regexp.MustCompile(
	`\bunNetworkMagic\s*=\s*([0-9]+)\b`,
)

// isPermanentNetworkMagicMismatch reports whether err is a typed handshake
// refusal whose Haskell version-data rendering proves the two peers use
// different network magic values. Other version-data mismatches remain
// transient because diffusion mode, peer sharing, and query mode can be
// negotiated without changing networks.
func isPermanentNetworkMagicMismatch(err error) bool {
	var refusedErr *handshake.RefusedError
	if !errors.As(err, &refusedErr) ||
		!strings.Contains(
			strings.ToLower(refusedErr.Message),
			"version data mismatch",
		) {
		return false
	}
	matches := networkMagicFieldPattern.FindAllStringSubmatch(
		refusedErr.Message,
		-1,
	)
	if len(matches) != 2 {
		return false
	}
	left, err := strconv.ParseUint(matches[0][1], 10, 32)
	if err != nil {
		return false
	}
	right, err := strconv.ParseUint(matches[1][1], 10, 32)
	if err != nil {
		return false
	}
	return left != right
}

func isConnectionCancellationError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, net.ErrClosed) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "operation was canceled") ||
		strings.Contains(msg, "context canceled") ||
		strings.Contains(msg, "use of closed network connection")
}

func isExpectedNetworkDialError(err error) bool {
	if err == nil {
		return false
	}
	// ENETUNREACH and EAFNOSUPPORT are siblings of the cases below: on a
	// host with no IPv6 route, every AAAA relay record the ledger publishes
	// produces one. They are facts about local reachability, not node
	// faults, and logging them at ERROR buries the genuine ones. Matched by
	// errno first, like isAddrInUseError, so a wrapped *os.SyscallError is
	// classified without depending on the message text. The errno and
	// message forms below both target Unix-like platforms, matching the
	// existing classifiers in this file; Windows reports these as WSA codes
	// with different message text and is not covered.
	if errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EAFNOSUPPORT) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "network is unreachable") ||
		strings.Contains(
			msg,
			"address family not supported by protocol family",
		) ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "server misbehaving") ||
		strings.Contains(msg, "connect: connection refused") ||
		strings.Contains(msg, "no route to host") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "cannot assign requested address") ||
		strings.Contains(msg, "version data mismatch") ||
		strings.Contains(msg, "timeout waiting on transition") ||
		// gouroboros reports a crossing duplicate connection pruned during
		// the handshake (duplex connection-manager dedup) as an EOF-wrapped
		// "connection shutdown initiated". This happens routinely when a peer
		// dials us while we dial it; the surviving duplex connection carries
		// diffusion both ways, so it is expected rather than a dial failure.
		(errors.Is(err, io.EOF) &&
			strings.Contains(msg, "connection shutdown initiated"))
}

// shortLivedReconnectDelay returns the exponential backoff rung for the
// given count of consecutive short-lived outbound sessions, capped at
// maxReconnectDelay.
func shortLivedReconnectDelay(count uint32) time.Duration {
	delay := initialReconnectDelay
	for i := uint32(1); i < count; i++ {
		delay *= reconnectBackoffFactor
		if delay >= maxReconnectDelay {
			return maxReconnectDelay
		}
	}
	return delay
}

// countHotPeersLocked returns the number of peers currently in the hot state.
// Callers must hold p.mu.
func (p *PeerGovernor) countHotPeersLocked() int {
	n := 0
	for _, peer := range p.peers {
		if peer != nil && peer.State == PeerStateHot {
			n++
		}
	}
	return n
}

// isAddrInUseError returns true if the error is a "cannot assign
// requested address" or EADDRINUSE, indicating a TCP 4-tuple collision.
func isAddrInUseError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.EADDRNOTAVAIL) ||
		errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "cannot assign requested address")
}

// isChainsyncStallError reports whether err is the ChainSync protocol timeout
// raised when a peer holds agency in MustReply and never answers.
func isChainsyncStallError(err error) bool {
	return err != nil &&
		strings.Contains(
			strings.ToLower(err.Error()),
			"chain-sync: timeout waiting on transition from protocol state mustreply",
		)
}

func isExpectedConnectionCloseError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "timeout waiting on transition") ||
		msg == "eof"
}

func (p *PeerGovernor) startOutboundConnections() {
	// Skip outbound connections if disabled
	if p.config.DisableOutbound {
		p.config.Logger.Info(
			"outbound connections disabled, skipping outbound connections",
			"role", "client",
		)
		return
	}

	p.config.Logger.Debug(
		"starting connections",
		"role", "client",
	)

	// Take a snapshot of peers under lock to avoid racing with AddPeer
	// or inbound events
	p.mu.Lock()
	peers := append([]*Peer(nil), p.peers...)
	p.mu.Unlock()

	for _, tmpPeer := range peers {
		if tmpPeer != nil {
			p.mu.Lock()
			p.spawnBelowEstablishedTargetLocked(tmpPeer)
			p.mu.Unlock()
		}
	}
}

// establishedOrDialingCountLocked returns the number of outbound peers that
// are connected or have a dial in flight. Inbound peers have their own
// bounds and do not count. Callers must hold p.mu.
func (p *PeerGovernor) establishedOrDialingCountLocked() int {
	n := 0
	for _, peer := range p.peers {
		if peer == nil || peer.Source == PeerSourceInboundConn {
			continue
		}
		if peer.State != PeerStateCold ||
			(peer.Reconnecting && peer.Connection == nil) {
			n++
		}
	}
	return n
}

// spawnBelowEstablishedTargetLocked dials a peer found by discovery or held
// at start. A topology peer is always dialled. Any other peer is dialled
// only while established peers and dials in flight are below
// TargetNumberOfEstablishedPeers (0 means unlimited); otherwise it stays
// known and cold until reconcile finds the established count below the
// target (fillEstablishedDeficitLocked).
// Must be called with p.mu held.
func (p *PeerGovernor) spawnBelowEstablishedTargetLocked(peer *Peer) {
	if peer == nil {
		return
	}
	target := p.config.TargetNumberOfEstablishedPeers
	if !p.isTopologyPeer(peer.Source) && target > 0 &&
		p.establishedOrDialingCountLocked() >= target {
		return
	}
	p.spawnOutboundConnectionLocked(peer)
}

func (p *PeerGovernor) spawnOutboundConnectionLocked(peer *Peer) {
	if peer == nil || p.stopCh == nil {
		return
	}
	idx := p.peerIndexByAddress(peer.NormalizedAddress)
	if idx == -1 || p.peers[idx] == nil || p.peers[idx].Reconnecting {
		return
	}
	// Reserve the reconnect slot while still holding p.mu. Connection-close
	// events can arrive more quickly than the new goroutine is scheduled; if
	// the goroutine sets Reconnecting itself, every queued duplicate event can
	// launch another dial before the first one runs.
	reconnectPeer := p.peers[idx]
	if p.isBootstrapPeer(reconnectPeer) && !p.canPromoteBootstrapPeer() {
		return
	}
	reconnectPeer.Reconnecting = true
	p.wg.Go(func() {
		p.createOutboundConnection(reconnectPeer, true)
	})
}

func (p *PeerGovernor) createOutboundConnection(
	peer *Peer,
	reserved bool,
) {
	if peer == nil {
		return
	}
	// Guard against multiple goroutines reconnecting to the same peer.
	// This can happen when an inbound connection to a topology peer
	// closes while an outbound retry loop is already running.
	p.mu.Lock()
	idx := p.peerIndexByAddress(peer.NormalizedAddress)
	if idx == -1 {
		p.mu.Unlock()
		return
	}
	currentPeer := p.peers[idx]
	if reserved && currentPeer != peer {
		p.mu.Unlock()
		return
	}
	if p.isPeerDeniedLocked(currentPeer) {
		if reserved {
			currentPeer.Reconnecting = false
		}
		p.mu.Unlock()
		p.config.Logger.Debug(
			"outbound: peer denied, skipping connection attempts",
			"address", peer.Address,
		)
		return
	}
	if currentPeer.Reconnecting && !reserved {
		p.mu.Unlock()
		p.config.Logger.Debug(
			"outbound: reconnect goroutine already active, skipping",
			"address", peer.Address,
		)
		return
	}
	// Capture the stop channel while holding the lock. Stop() nils
	// p.stopCh after closing it, so reading the field again without
	// the lock races with shutdown; the captured copy still receives
	// the close signal.
	stopCh := p.stopCh
	if stopCh == nil {
		if reserved {
			currentPeer.Reconnecting = false
		}
		p.mu.Unlock()
		p.config.Logger.Debug(
			"outbound: peer governor stopped, skipping connection attempts",
			"address", peer.Address,
		)
		return
	}
	// Read any pre-existing reconnect delay set by
	// handleConnectionClosedEvent for short-lived connections.
	preDelay := currentPeer.ReconnectDelay
	// Zero the stored delay after consuming it so the retry
	// loop's backoff starts cleanly from the intended rung
	// and does not double-apply the pre-delay.
	currentPeer.ReconnectDelay = 0
	currentPeer.Reconnecting = true
	reconnectPeer := currentPeer
	p.mu.Unlock()
	// released records, under p.mu, that this worker already gave up its
	// reservation; a successor may hold Reconnecting by the time it exits.
	released := false
	// Ensure Reconnecting is cleared when this goroutine exits
	defer func() {
		p.mu.Lock()
		idx := p.peerIndexByAddress(reconnectPeer.NormalizedAddress)
		if !released && idx != -1 && p.peers[idx] == reconnectPeer {
			p.peers[idx].Reconnecting = false
		}
		p.mu.Unlock()
	}()
	if preDelay > 0 {
		p.config.Logger.Info(
			fmt.Sprintf(
				"outbound: delaying %s before reconnecting to %s (connection instability backoff)",
				preDelay,
				peer.Address,
			),
		)
		select {
		case <-stopCh:
			return
		case <-time.After(preDelay):
		}
	}
	// yieldUntil ends the wait for the peer's redial. It is set from the
	// close the worker last saw, seenCloses, and set again when another
	// close of the peer is handled while the worker runs: the close handler
	// starts no worker while this one holds Reconnecting.
	var yieldUntil time.Time
	var seenCloses uint64
	closesSeen := false
	for {
		// Check if PeerGovernor is stopping
		select {
		case <-stopCh:
			p.config.Logger.Debug(
				"outbound: stopping connection attempts due to shutdown",
				"address", peer.Address,
			)
			return
		default:
		}

		// Check if peer still exists and is not denied
		p.mu.Lock()
		peerIdx := p.peerIndexByAddress(peer.NormalizedAddress)
		if peerIdx == -1 {
			p.mu.Unlock()
			p.config.Logger.Debug(
				"outbound: peer removed, stopping connection attempts",
				"address", peer.Address,
			)
			return
		}
		currentPeer = p.peers[peerIdx]
		// The entry was removed and the address added again. This worker
		// belongs to the removed entry; the new one is dialled by its own
		// worker or by reconcile, and two workers would dial it at once.
		if currentPeer != reconnectPeer {
			p.mu.Unlock()
			p.config.Logger.Debug(
				"outbound: peer entry replaced, stopping connection attempts",
				"address", peer.Address,
			)
			return
		}
		if p.isPeerDeniedLocked(currentPeer) {
			p.mu.Unlock()
			p.config.Logger.Debug(
				"outbound: peer denied, stopping connection attempts",
				"address", peer.Address,
			)
			return
		}
		if p.inboundSatisfiesTopologyValencyLocked(currentPeer) {
			p.mu.Unlock()
			p.config.Logger.Info(
				"outbound: inbound reusable topology connections already satisfy valency, suppressing outbound attempts",
				"address",
				peer.Address,
				"group",
				currentPeer.GroupID,
				"valency",
				currentPeer.Valency,
			)
			return
		}
		// Only a client-capable connection can replace the outbound dial.
		// This matches ouroboros-network's duplex-connection reuse: an
		// existing inbound responder-only connection is not enough to
		// satisfy the local initiator side.
		if currentPeer := p.peers[peerIdx]; currentPeer.hasClientConnection() {
			p.mu.Unlock()
			p.config.Logger.Info(
				"outbound: peer already connected via reusable duplex connection, stopping outbound attempts",
				"address",
				peer.Address,
			)
			return
		}
		if !closesSeen || currentPeer.clientCloses != seenCloses {
			closesSeen = true
			seenCloses = currentPeer.clientCloses
			yieldUntil = time.Time{}
			if p.yieldsDialToPeerLocked(currentPeer) {
				yieldUntil = time.Now().Add(mutualDialGrace)
			}
		}
		currentPeerConnKnown := p.peers[peerIdx].Connection != nil
		// A worker already waiting when the peer was demoted must not dial
		// before the demotion ends.
		demotedFor := time.Until(currentPeer.ChainsyncDemotedUntil)
		p.mu.Unlock()
		if demotedFor > 0 {
			select {
			case <-stopCh:
				return
			case <-time.After(demotedFor):
			}
			continue
		}

		// Leave the redial to a peer that dials this node from its own
		// listening address. The loop's checks above end the wait when the
		// peer's connection arrives; once the grace period is over the
		// node dials itself.
		if remaining := time.Until(yieldUntil); remaining > 0 {
			select {
			case <-stopCh:
				return
			case <-time.After(min(remaining, mutualDialPoll)):
			}
			continue
		}

		// Skip outbound if there is already an inbound connection from the
		// same exact remote peer address. Matching on the full remote
		// address avoids suppressing valid outbound dials to peers that
		// happen to share a host but use a different source port.
		//
		// We only wait here while the peer connection state is not yet known.
		// Once the inbound side has finished negotiating, only a client-capable
		// duplex connection should suppress the outbound dial.
		if !currentPeerConnKnown && p.config.ConnManager != nil &&
			p.config.ConnManager.HasInboundPeerAddress(peer.NormalizedAddress) {
			p.config.Logger.Info(
				"outbound: inbound from same peer address exists before negotiation completes, waiting",
				"address",
				peer.Address,
			)
			select {
			case <-stopCh:
				return
			case <-time.After(inboundCheckDelay):
			}
			continue
		}

		// Determine the dial target for this attempt. Ledger-discovered
		// pool relays are resolved once and locked to that IP (see
		// resolveLedgerDialTarget): their hostname is attacker-supplied via
		// on-chain stake pool registration, so re-resolving it at dial time
		// would let a malicious DNS server pass the routability check with
		// one IP and dial an internal one with another (DNS rebind). Every
		// other source re-resolves on each attempt and rotates the dial
		// target across all resolved records so load spreads across
		// load-balancer backends and a stuck/unhealthy backend is escaped
		// without a process restart; those hostnames are operator- or
		// protocol-controlled, not attacker-supplied. IP-literal peers are
		// returned unchanged either way. Peer identity/dedup is keyed on
		// peer.Address / NormalizedAddress and is unaffected.
		var dialTarget string
		var err error
		if peer.Source == PeerSourceP2PLedger {
			dialTarget, err = p.resolveLedgerDialTarget(p.ctx, peer)
		} else {
			dialTarget = p.resolveDialAddress(p.ctx, peer.Address)
		}
		var conn *ouroboros.Connection
		if err == nil {
			conn, err = p.config.ConnManager.CreateOutboundConn(
				p.ctx,
				dialTarget,
			)
		}
		if err == nil {
			connId := conn.Id()
			p.mu.Lock()
			// Re-check that peer is still valid after connection was created
			// to eliminate TOCTOU race window
			peerIdx := p.peerIndexByAddress(peer.NormalizedAddress)
			if peerIdx == -1 {
				p.mu.Unlock()
				// Peer was removed while connecting, close connection
				p.closeUnlessStopping(
					stopCh,
					connmanager.OuroborosCloser{Conn: conn},
					"outbound: error closing connection for removed peer",
					"address", peer.Address,
				)
				p.config.Logger.Debug(
					"outbound: peer removed during connection, closing",
					"address", peer.Address,
				)
				return
			}
			currentPeer := p.peers[peerIdx]
			// Recording conn over a replacement entry's connection, or
			// over one an inbound duplex arrival recorded during the dial,
			// would leave the overwritten connection open with no peer
			// holding it.
			if currentPeer != reconnectPeer ||
				currentPeer.hasClientConnection() {
				// Release the reservation with the decision: the close
				// below can wait, and a close of the connection holding
				// the entry handled meanwhile starts no worker while
				// Reconnecting is set.
				if currentPeer == reconnectPeer {
					currentPeer.Reconnecting = false
					released = true
				}
				p.mu.Unlock()
				p.closeUnlessStopping(
					stopCh,
					connmanager.OuroborosCloser{Conn: conn},
					"outbound: error closing superseded connection",
					"address", peer.Address,
				)
				p.config.Logger.Debug(
					"outbound: peer entry replaced or already connected during connection, closing",
					"address", peer.Address,
				)
				return
			}
			if p.isPeerDeniedLocked(currentPeer) {
				p.mu.Unlock()
				p.closeUnlessStopping(
					stopCh,
					connmanager.OuroborosCloser{Conn: conn},
					"outbound: error closing connection for denied peer",
					"address", peer.Address,
				)
				p.config.Logger.Debug(
					"outbound: peer denied during connection, closing",
					"address", peer.Address,
				)
				return
			}
			// The connection manager removes a closed connection before
			// it publishes the close, so a connection still registered here
			// has its close event handled after this attach. One already
			// removed had its close event handled while no peer held it;
			// recording it would leave the peer on a dead connection that
			// nothing clears.
			if p.config.ConnManager.GetConnectionById(connId) == conn {
				oldSource := currentPeer.Source
				oldConn := clonePeerConnection(currentPeer.Connection)
				p.attachOutboundConnLocked(currentPeer, conn, time.Now())
				// The close of conn may be handled before this worker
				// exits; it must find no reservation, or it starts no
				// worker.
				currentPeer.Reconnecting = false
				released = true
				selectionEvents := p.appendAttachSelectionEventsLocked(
					nil,
					p.bootstrapExited,
					oldSource,
					oldConn,
					currentPeer,
				)
				p.updatePeerMetrics()
				p.mu.Unlock()
				p.publishPendingEvents(selectionEvents)
				// Generate event
				p.publishEvent(
					OutboundConnectionEventType,
					OutboundConnectionEvent{ConnectionId: connId},
				)
				return
			}
			p.mu.Unlock()
			err = errOutboundClosedBeforeAttach
		}
		if isConnectionCancellationError(err) {
			select {
			case <-stopCh:
				p.config.Logger.Debug(
					"outbound: connection attempt canceled during shutdown",
					"address", peer.Address,
				)
				return
			default:
			}
			if p.ctx.Err() != nil {
				p.config.Logger.Debug(
					"outbound: connection attempt canceled, governor context done",
					"address",
					peer.Address,
				)
				return
			}
			p.mu.Lock()
			peerIdx = p.peerIndexByAddress(peer.NormalizedAddress)
			if peerIdx == -1 || p.peers[peerIdx] != reconnectPeer {
				p.mu.Unlock()
				p.config.Logger.Debug(
					"outbound: peer removed during canceled connection attempt",
					"address", peer.Address,
				)
				return
			}
			currentPeer := p.peers[peerIdx]
			if currentPeer.ReconnectDelay == 0 {
				currentPeer.ReconnectDelay = initialReconnectDelay
			} else if currentPeer.ReconnectDelay < maxReconnectDelay {
				currentPeer.ReconnectDelay *= reconnectBackoffFactor
				if currentPeer.ReconnectDelay > maxReconnectDelay {
					currentPeer.ReconnectDelay = maxReconnectDelay
				}
			}
			reconnectDelay := currentPeer.ReconnectDelay
			p.mu.Unlock()
			p.config.Logger.Debug(
				"outbound: connection attempt canceled, retrying with backoff",
				"address", peer.Address,
				"error", err,
				"delay", reconnectDelay,
			)
			select {
			case <-stopCh:
				return
			case <-time.After(reconnectDelay):
			}
			continue
		}
		if p.denyNetworkMagicMismatch(peer, dialTarget, err) {
			return
		}
		failMsg := fmt.Sprintf(
			"outbound: failed to establish connection to %s: %s",
			peer.Address,
			err,
		)
		if isExpectedNetworkDialError(err) {
			p.config.Logger.Info(failMsg)
		} else {
			p.config.Logger.Error(failMsg)
		}
		// When the dial fails because an inbound connection already
		// occupies the TCP 4-tuple, don't count it as a peer failure.
		// Loop back to the exact inbound peer-address check instead.
		if isAddrInUseError(err) {
			p.mu.Lock()
			peerIdx := p.peerIndexByAddress(peer.NormalizedAddress)
			currentPeerConnKnown := false
			if peerIdx != -1 {
				currentPeerConnKnown = p.peers[peerIdx].Connection != nil
			}
			p.mu.Unlock()
			if !currentPeerConnKnown &&
				p.config.ConnManager != nil &&
				p.config.ConnManager.HasInboundPeerAddress(
					peer.NormalizedAddress,
				) {
				p.config.Logger.Info(
					"outbound: dial failed while exact inbound peer address is still negotiating, waiting",
					"address",
					peer.Address,
				)
				continue
			}
			// The check above uses the address resolved at load. A topology
			// name may have moved since, so also check the one just dialed.
			handled, attached := p.attributeInboundAtDialTarget(
				reconnectPeer, dialTarget,
			)
			if attached {
				released = true
				return
			}
			if handled {
				p.config.Logger.Info(
					"outbound: dial failed while exact inbound peer address is still negotiating, waiting",
					"address",
					peer.Address,
				)
				select {
				case <-stopCh:
					return
				case <-time.After(inboundCheckDelay):
				}
				continue
			}
		}
		p.mu.Lock()
		// Re-lookup peer to avoid stale pointer if slice was rebuilt
		peerIdx = p.peerIndexByAddress(peer.NormalizedAddress)
		// A replacement entry is not charged for this worker's failure:
		// it would back off, or deny and remove, an address whose own
		// worker may already be connected.
		if peerIdx == -1 || p.peers[peerIdx] != reconnectPeer {
			p.mu.Unlock()
			p.config.Logger.Debug(
				"outbound: peer removed during connection attempt, stopping",
				"address", peer.Address,
			)
			return
		}
		currentPeer := p.peers[peerIdx]
		if currentPeer.ReconnectDelay == 0 {
			currentPeer.ReconnectDelay = initialReconnectDelay
		} else if currentPeer.ReconnectDelay < maxReconnectDelay {
			currentPeer.ReconnectDelay *= reconnectBackoffFactor
			if currentPeer.ReconnectDelay > maxReconnectDelay {
				currentPeer.ReconnectDelay = maxReconnectDelay
			}
		}
		currentPeer.ReconnectCount++
		// Copy values while holding lock for use after unlock
		reconnectDelay := currentPeer.ReconnectDelay
		reconnectCount := currentPeer.ReconnectCount
		peerSource := currentPeer.Source
		peerAddress := currentPeer.Address
		peerNormalizedAddress := currentPeer.NormalizedAddress
		// Discovered (peer-share gossip, ledger) and public-root peers that
		// have never successfully connected are dropped after a failed dial
		// rather than retried indefinitely: a peer we cannot reach even once
		// is almost certainly unreachable, and redialing it forever wastes
		// dial capacity. Exceptions that keep their existing retry behavior:
		//   - local-root and bootstrap peers (operator-configured, trusted);
		//   - any peer that connected at least once (a transient loss is
		//     worth recovering);
		//   - when the node has no eligible upstream left, these peers are the
		//     only leads back onto the network, so they are kept and
		//     emergency-redialed rather than dropped (avoids self-stranding,
		//     matching redialCandidatesLocked's emergency budget).
		if p.shouldDropNeverConnectedPeerAfterDialFailureLocked(currentPeer) {
			// Another record already reaching this address over a live
			// connection makes the dial fail on that connection, which says
			// nothing about the address. Denying it would also withhold the
			// live connection from chain selection.
			if !p.liveConnectionReachesLocked(peerIdx, currentPeer) {
				p.denyList[peerNormalizedAddress] = time.Now().Add(
					p.config.DenyDuration,
				)
			}
			p.peers = append(p.peers[:peerIdx], p.peers[peerIdx+1:]...)
			p.updatePeerMetrics()
			p.mu.Unlock()
			p.config.Logger.Info(
				"outbound: dropping never-connected discovered/public-root peer after failed connection",
				"address",
				peerAddress,
				"source",
				peerSource.String(),
				"deny_duration",
				p.config.DenyDuration,
			)
			p.publishEvent(
				PeerRemovedEventType,
				PeerStateChangeEvent{
					Address: peerAddress,
					Reason:  "never-connected discovered or public-root peer",
				},
			)
			return
		}
		if !p.isTopologyPeer(peerSource) &&
			reconnectCount > p.config.MaxReconnectFailureThreshold &&
			p.countEligibleUpstreamsLocked() > 0 {
			// Fail fast for non-topology peers. Waiting for the long
			// reconcile interval causes large reconnect storms. With no
			// eligible upstream the peer is kept and retried with backoff:
			// a removed peer is never restored when its deny entry expires,
			// so deleting the last leads strands the node.
			if !p.liveConnectionReachesLocked(peerIdx, currentPeer) {
				p.denyList[peerNormalizedAddress] = time.Now().Add(
					p.config.DenyDuration,
				)
			}
			p.peers = append(p.peers[:peerIdx], p.peers[peerIdx+1:]...)
			p.updatePeerMetrics()
			p.mu.Unlock()
			p.config.Logger.Info(
				"outbound: removing peer after repeated connection failures",
				"address", peerAddress,
				"source", peerSource.String(),
				"retry_count", reconnectCount,
				"deny_duration", p.config.DenyDuration,
			)
			p.publishEvent(
				PeerRemovedEventType,
				PeerStateChangeEvent{
					Address: peerAddress,
					Reason:  "excessive outbound connection failures",
				},
			)
			return
		}
		p.mu.Unlock()
		select {
		case <-stopCh:
			p.config.Logger.Debug(
				"outbound: stopping connection attempts due to shutdown",
				"address", peer.Address,
			)
			return
		default:
		}
		p.config.Logger.Info(
			fmt.Sprintf(
				"outbound: delaying %s (retry %d) before reconnecting to %s",
				reconnectDelay,
				reconnectCount,
				peer.Address,
			),
		)
		// Use select with stopCh for interruptible sleep
		select {
		case <-stopCh:
			p.config.Logger.Debug(
				"outbound: stopping connection attempts due to shutdown",
				"address", peer.Address,
			)
			return
		case <-time.After(reconnectDelay):
		}
	}
}

// attributeInboundAtDialTarget handles a topology peer's dial that collided
// with an inbound connection from exactly the dialed IP and port. A topology
// name can resolve to a new address after that connection arrived, or before
// its arrival was handled, so the connection is the peer's even though it did
// not match then. A connection held by an inbound-only record moves to peer and
// the record is removed.
//
// handled reports that the failed dial must not be charged to peer. attached
// reports that peer holds a client-capable connection; the caller's
// reservation is then already released and its worker must exit.
func (p *PeerGovernor) attributeInboundAtDialTarget(
	peer *Peer,
	dialTarget string,
) (handled, attached bool) {
	target := connmanager.NormalizePeerAddr(dialTarget)
	p.mu.Lock()
	if p.config.ConnManager == nil ||
		!slices.Contains(p.peers, peer) ||
		!p.isTopologyPeer(peer.Source) ||
		!p.config.ConnManager.HasInboundPeerAddress(target) {
		p.mu.Unlock()
		return false, false
	}
	// The arrival was matched to peer while the dial was in progress.
	if peer.hasClientConnection() {
		peer.Reconnecting = false
		p.mu.Unlock()
		return true, true
	}
	holderIdx := slices.IndexFunc(p.peers, func(other *Peer) bool {
		return other != nil && other.Connection != nil &&
			other.Connection.Inbound &&
			other.Connection.Id.RemoteAddr != nil &&
			connmanager.NormalizePeerAddr(
				other.Connection.Id.RemoteAddr.String(),
			) == target &&
			p.config.ConnManager.GetConnectionById(other.Connection.Id) != nil
	})
	if holderIdx == -1 {
		// The arrival has not been handled yet.
		p.mu.Unlock()
		return true, false
	}
	holder := p.peers[holderIdx]
	if holder.Source != PeerSourceInboundConn {
		p.mu.Unlock()
		return false, false
	}
	conn := p.config.ConnManager.GetConnectionById(holder.Connection.Id)
	if conn == nil {
		p.mu.Unlock()
		return true, false
	}
	oldConn := clonePeerConnection(peer.Connection)
	p.attachInboundConnLocked(peer, conn)
	peer.InboundDuplex = peer.hasClientConnection()
	peer.InboundConnectedAt = holder.InboundConnectedAt
	if peer.InboundTopologyMatch == "" {
		peer.InboundTopologyMatch = peer.GroupID
	}
	if peer.hasClientConnection() {
		peer.EverConnected = true
		peer.Reconnecting = false
		attached = true
	}
	resetOutboundBackoff(peer, time.Now())
	p.peers = slices.Delete(p.peers, holderIdx, holderIdx+1)
	events := p.appendAttachSelectionEventsLocked(
		[]pendingEvent{{
			PeerRemovedEventType,
			PeerStateChangeEvent{
				Address: holder.Address,
				Reason:  "inbound connection attributed to topology peer",
			},
		}},
		p.bootstrapExited,
		peer.Source,
		oldConn,
		peer,
	)
	p.updatePeerMetrics()
	p.mu.Unlock()
	p.config.Logger.Info(
		"outbound: inbound connection from the dialed address belongs to topology peer",
		"address",
		peer.Address,
		"remote_address",
		target,
	)
	p.publishPendingEvents(events)
	return true, attached
}

// attachInboundConnLocked records an inbound connection on peer. Must be
// called with p.mu held.
func (p *PeerGovernor) attachInboundConnLocked(
	peer *Peer,
	conn *ouroboros.Connection,
) {
	peer.setConnection(conn, false)
	p.withholdDeniedUpstreamLocked(peer)
	if peer.Connection != nil {
		p.recordPeerStateChange(peer.State, PeerStateWarm)
		peer.State = PeerStateWarm
	}
}

// resetOutboundBackoff clears peer's dial backoff after an inbound connection
// from it, which proves it reachable. A chainsync demotion is not about
// reachability, so it keeps its delay.
func resetOutboundBackoff(peer *Peer, now time.Time) {
	if chainsyncDemoted(peer, now) {
		return
	}
	peer.ReconnectDelay = 0
	peer.ReconnectCount = 0
	peer.OutboundShortLivedCount = 0
}

// shouldDropNeverConnectedPeerAfterDialFailureLocked reports whether a failed
// outbound dial should retire the peer instead of retrying. Must be called with
// p.mu held.
func (p *PeerGovernor) shouldDropNeverConnectedPeerAfterDialFailureLocked(
	peer *Peer,
) bool {
	if peer == nil ||
		peer.EverConnected ||
		peer.hasClientConnection() ||
		!dropIfNeverConnected(peer.Source) {
		return false
	}
	return p.countEligibleUpstreamsLocked() > 0
}

// liveConnectionReachesLocked reports whether a peer record other than the one
// at peerIdx holds a live connection to peer's address. A connection the
// connection manager no longer has registered is not live: the governor clears
// the record's reference only when it handles the close event. Must be called
// with p.mu held.
func (p *PeerGovernor) liveConnectionReachesLocked(
	peerIdx int,
	peer *Peer,
) bool {
	addresses := []string{
		peer.NormalizedAddress,
		p.normalizeAddress(peer.Address),
	}
	for i, other := range p.peers {
		if i == peerIdx ||
			!p.connectionRemoteMatchesLocked(other, addresses...) {
			continue
		}
		if p.config.ConnManager != nil &&
			p.config.ConnManager.GetConnectionById(
				other.Connection.Id,
			) != nil {
			return true
		}
	}
	return false
}

// closeRejectedInbound closes the registered connection of an inbound peer
// the governor refuses to track. A refused peer has no record for pruning to
// retire, so the connection would otherwise hold its inbound slots
// indefinitely. Call without p.mu held.
func (p *PeerGovernor) closeRejectedInbound(
	connManager *connmanager.ConnectionManager,
	connId ouroboros.ConnectionId,
	address string,
	reason string,
) {
	if connManager == nil {
		return
	}
	conn := connManager.GetConnectionById(connId)
	if conn == nil {
		return
	}
	p.config.Logger.Info(
		"closing rejected inbound peer",
		"address", address,
		"connection_id", connId.String(),
		"reason", reason,
	)
	closeConnAndLog(
		p.config.Logger,
		connmanager.OuroborosCloser{Conn: conn},
		"error closing rejected inbound peer connection",
		"address", address,
		"connection_id", connId.String(),
	)
}

func (p *PeerGovernor) handleInboundConnectionEvent(evt event.Event) {
	e, ok := evt.Data.(connmanager.InboundConnectionEvent)
	if !ok {
		p.config.Logger.Warn(
			"handleInboundConnectionEvent: unexpected event data type",
			"type", fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	// Skip node-to-client connections — they are local clients
	// (wallets, tools), not network peers.
	if e.IsNtC {
		return
	}
	address := e.RemoteAddr.String()
	// Key on the connmanager's canonical transport identity so inbound
	// peer entries share a key space with HasInboundPeerAddress and
	// inboundPeerAddrs. Never DNS-resolve the inbound remote: the
	// 4-tuple is an IP:port and calling resolveAddress would diverge
	// from the connmanager's non-DNS normalization. When an event is
	// synthesized in tests without a populated NormalizedRemoteAddr,
	// fall back to NormalizePeerAddr to preserve the same contract.
	normalized := e.NormalizedRemoteAddr
	if normalized == "" {
		normalized = connmanager.NormalizePeerAddr(address)
	}
	now := time.Now()

	// Topology names are resolved only at load, so a name that now resolves
	// to the connecting address is matched here, before taking the lock.
	reresolved := p.topologyNamesResolvingTo(address, normalized)

	var selectionEvents []pendingEvent
	var closes []deferredClose
	p.mu.Lock()
	peerIdx, topologyGroupID := p.resolveInboundIdentityRebound(
		address, normalized, reresolved,
	)
	history, hasHistory := p.inboundFlapHistory[normalized]
	if hasHistory && !now.Before(history.expiresAt) {
		delete(p.inboundFlapHistory, normalized)
		hasHistory = false
	}
	hostKey := inboundFlapHostKey(normalized)
	p.cleanupInboundHostChurnLocked(now)
	hostHistory, hasHostHistory := p.inboundHostChurn[hostKey]
	hostChurnCapacityFull := !hasHostHistory &&
		len(p.inboundHostChurn) >= p.maxPeerListSize()
	isTopologyMatch := peerIdx >= 0 && p.peers[peerIdx] != nil &&
		p.isTopologyPeer(p.peers[peerIdx].Source)
	if p.isAddressDeniedLocked(normalized, isTopologyMatch) ||
		(!isTopologyMatch &&
			((hasHistory && now.Before(history.cooldownUntil)) ||
				hostChurnCapacityFull ||
				(hasHostHistory &&
					int(hostHistory.shortLivedCount) >= p.inboundHostChurnLimit() &&
					now.Before(hostHistory.cooldownUntil)))) {
		p.recordInboundLifecycle("denied")
		p.config.Logger.Info(
			"denied inbound peer during cooldown",
			"address", address,
		)
		connManager := p.config.ConnManager
		connId := e.ConnectionId
		p.mu.Unlock()
		p.closeRejectedInbound(connManager, connId, address, "denied")
		return
	}
	var tmpPeer *Peer
	if peerIdx == -1 {
		// Enforce hard cap on peer list size for inbound peers
		if p.isAtPeerCapLocked() {
			p.recordInboundLifecycle("rejected")
			p.config.Logger.Debug(
				"rejecting inbound peer: peer list at capacity",
				"address", address,
				"cap", p.maxPeerListSize(),
				"current", len(p.peers),
			)
			connManager := p.config.ConnManager
			connId := e.ConnectionId
			p.mu.Unlock()
			p.closeRejectedInbound(connManager, connId, address, "peer list at capacity")
			return
		}
		tmpPeer = &Peer{
			Address:           address,
			NormalizedAddress: normalized,
			Source:            PeerSourceInboundConn,
			State:             PeerStateCold,
			EMAAlpha:          p.config.EMAAlpha,
			FirstSeen:         now,
		}
		// Add inbound peer
		p.peers = append(
			p.peers,
			tmpPeer,
		)
		p.recordInboundLifecycle("accepted")
	} else {
		tmpPeer = p.peers[peerIdx]
		if tmpPeer == nil {
			p.mu.Unlock()
			return
		}
		p.recordInboundLifecycle("accepted")
		if tmpPeer.Source == PeerSourceInboundConn {
			tmpPeer.Address = address
			tmpPeer.NormalizedAddress = normalized
		}
		// Record an exact topology identity once and keep it across
		// subsequent reconnects. A non-topology exact match must not
		// clear a prior match.
		if topologyGroupID != "" && tmpPeer.InboundTopologyMatch == "" {
			tmpPeer.InboundTopologyMatch = topologyGroupID
		}
	}
	if tmpPeer.Source == PeerSourceInboundConn && hasHistory &&
		!now.Before(history.cooldownUntil) {
		if tmpPeer.InboundShortLivedCount < history.shortLivedCount {
			tmpPeer.InboundShortLivedCount = history.shortLivedCount
			tmpPeer.inboundFlapHistoryCarried = true
		}
		delete(p.inboundFlapHistory, normalized)
	}
	oldSource := tmpPeer.Source
	oldConn := clonePeerConnection(tmpPeer.Connection)
	hadClientConnection := tmpPeer.hasClientConnection()
	// A record under this ConnectionId describes a connection that has
	// already left the connection manager, which does not register another
	// under the id until its teardown is done. It is not an authoritative
	// client connection to protect from a responder-only arrival.
	if oldConn != nil && sameConnectionId(oldConn.Id, e.ConnectionId) {
		hadClientConnection = false
	}
	// Accept an event-embedded duplex=true hint as a provisional upgrade;
	// do not clear a previously known true value on best-effort false.
	// The connmanager lookup below is authoritative when present.
	if e.IsDuplex {
		tmpPeer.InboundDuplex = true
	}
	tmpPeer.InboundConnectedAt = now
	if p.config.ConnManager != nil {
		conn := p.config.ConnManager.GetConnectionById(e.ConnectionId)
		if conn != nil {
			inboundPeerConn := &Peer{}
			inboundPeerConn.setConnection(conn, false)
			inboundIsClient := inboundPeerConn.hasClientConnection()
			if !hadClientConnection || inboundIsClient {
				// Preserve duplex-reuse semantics: a responder-only inbound
				// must not replace an authoritative client-capable connection.
				//
				// A client-capable connection replaced here, such as an
				// outbound dial to the same address, would stay open with
				// its client protocols running and no peer holding it.
				// Close it once p.mu is released, as the outbound attach
				// does for the connection it supersedes.
				if hadClientConnection && oldConn != nil &&
					!sameConnectionId(oldConn.Id, e.ConnectionId) {
					closes = p.deferCloseLocked(
						closes,
						oldConn.Id,
						"inbound: error closing superseded connection",
						address,
					)
				}
				p.attachInboundConnLocked(tmpPeer, conn)
				if tmpPeer.Connection != nil {
					p.recordInboundLifecycle("warmed")
				}
			}
			// setConnection derives IsClient from live handshake data; when
			// available, treat it as authoritative for inbound duplex metadata.
			tmpPeer.InboundDuplex = inboundIsClient
		}
	}
	if tmpPeer.hasClientConnection() || tmpPeer.InboundDuplex {
		tmpPeer.EverConnected = true
	}
	// Reset outbound backoff when an inbound connection from a topology
	// peer succeeds, so if it drops later, the outbound retries at once
	// rather than waiting on accumulated backoff.
	if tmpPeer.Source != PeerSourceInboundConn {
		resetOutboundBackoff(tmpPeer, now)
	}
	selectionEvents = p.appendAttachSelectionEventsLocked(
		selectionEvents,
		p.bootstrapExited,
		oldSource,
		oldConn,
		tmpPeer,
	)
	if p.metrics != nil {
		p.metrics.inboundArrivalsTotal.Inc()
	}
	p.updatePeerMetrics()
	p.mu.Unlock()

	p.publishPendingEvents(selectionEvents)
	p.closeDeferred(closes)
}

// attachOutboundConnLocked records a newly established outbound connection
// on peer. Must be called with p.mu held.
func (p *PeerGovernor) attachOutboundConnLocked(
	peer *Peer,
	conn *ouroboros.Connection,
	now time.Time,
) {
	peer.recordOutboundConnected(conn, now)
	// A dial already in flight can complete during a demotion.
	p.withholdDeniedUpstreamLocked(peer)
	p.recordPeerStateChange(peer.State, PeerStateWarm)
	peer.State = PeerStateWarm
}

func isLocalChainsyncRestart(e connmanager.ConnectionClosedEvent) bool {
	return e.Error == nil &&
		event.IsLocalChainsyncResyncReason(e.LocalCloseReason)
}

func (p *PeerGovernor) handleConnectionClosedEvent(evt event.Event) {
	e, ok := evt.Data.(connmanager.ConnectionClosedEvent)
	if !ok {
		p.config.Logger.Warn(
			"handleConnectionClosedEvent: unexpected event data type",
			"type", fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	var selectionEvents []pendingEvent
	p.mu.Lock()
	// A close for a connection already replaced under the same
	// ConnectionId must not clear the replacement's peer state. Checked
	// under p.mu: a replacement is registered with the connection manager
	// before it is attached to a peer under p.mu, so an attach that already
	// happened is always seen here, and one that happens later overwrites
	// what this handler clears. If the replacement has itself closed since,
	// the check fails and this clears that dead connection's peer state,
	// which its own close would clear as well. The skipped close leaves the
	// predecessor's record in place; the replacement's attach overwrites it
	// and restates its chain selection state, which the node's teardown
	// already removed.
	if p.config.ConnManager.IsStaleClose(e) {
		p.mu.Unlock()
		return
	}
	if e.Error != nil {
		closeMsg := fmt.Sprintf(
			"unexpected connection failure: %s",
			e.Error,
		)
		if isExpectedConnectionCloseError(e.Error) {
			p.config.Logger.Info(
				closeMsg,
				"connection_id", e.ConnectionId.String(),
			)
		} else {
			p.config.Logger.Error(
				closeMsg,
				"connection_id", e.ConnectionId.String(),
			)
		}
	} else {
		p.config.Logger.Info("connection closed",
			"connection_id", e.ConnectionId.String(),
		)
	}
	peerIdx := p.peerIndexByConnId(e.ConnectionId)
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		peer := p.peers[peerIdx]
		oldSource := peer.Source
		oldConn := clonePeerConnection(peer.Connection)
		connClosedAt := time.Now()
		denied := p.isPeerDeniedLocked(peer)
		stalled := isChainsyncStallError(e.Error)
		// The reason is recorded before teardown, so a transport error that
		// races the close does not cancel the demotion.
		demoted := IsChainsyncDemotionReason(e.LocalCloseReason)
		if peer.Source == PeerSourceInboundConn {
			connDur := time.Duration(0)
			if !peer.InboundConnectedAt.IsZero() {
				connDur = connClosedAt.Sub(peer.InboundConnectedAt)
			}
			peer.LastInboundSessionDuration = connDur
			// Reset burst when reconnects are no longer clustered inside the
			// inbound cooldown window.
			if !peer.inboundFlapHistoryCarried &&
				!peer.LastInboundDisconnect.IsZero() &&
				connClosedAt.Sub(
					peer.LastInboundDisconnect,
				) >= p.config.InboundCooldown {
				peer.InboundShortLivedCount = 0
			}
			if !isLocalChainsyncRestart(e) &&
				!peer.InboundConnectedAt.IsZero() &&
				connDur < minStableConnectionDuration {
				// A close with no error is not proof that this node asked
				// for it: the connection layer reports a remote close as
				// clean when every protocol is still idle, which is how a
				// peer that handshakes and disconnects looks.
				peer.InboundShortLivedCount++
				p.rememberInboundHostChurnLocked(peer, connClosedAt)
			} else if !isLocalChainsyncRestart(e) &&
				!peer.InboundConnectedAt.IsZero() {
				peer.InboundShortLivedCount = 0
			}
			peer.LastInboundDisconnect = connClosedAt
			peer.InboundConnectedAt = time.Time{}
			peer.inboundFlapHistoryCarried = false
		}
		if peer.Connection != nil && peer.Connection.IsClient {
			peer.lastClosedInbound = peer.Connection.Inbound
			peer.clientCloses++
		}
		peer.Connection = nil
		p.recordPeerStateChange(peer.State, PeerStateCold)
		peer.State = PeerStateCold
		selectionEvents = p.appendChainSelectionEventsLocked(
			selectionEvents,
			p.bootstrapExited,
			oldSource,
			oldConn,
			peer,
		)
		p.updatePeerMetrics()
		// Only reconnect for outbound peers that are not on the deny list
		shouldReconnect := peer.Source != PeerSourceInboundConn && !denied
		if peer.Source != PeerSourceInboundConn {
			// Apply backoff for short-lived connections to prevent
			// rapid reconnection cycles that exhaust ephemeral ports.
			// Only reset backoff when connection proved stable.
			if shouldReconnect {
				connDur := connClosedAt.Sub(peer.ConnectedAt)
				if connDur < 0 {
					p.config.Logger.Warn(
						"connection close timestamp predates connection start, clamping duration",
						"address",
						peer.Address,
						"connected_at",
						peer.ConnectedAt,
						"closed_at",
						connClosedAt,
						"raw_duration",
						connDur,
					)
					connDur = 0
				}
				if stalled || demoted {
					peer.LastChainsyncStall = connClosedAt
				}
				// A stall ends a long session without the peer having been
				// useful, so it backs the peer off like a short one.
				if isLocalChainsyncRestart(e) {
					// Local cursor recovery is not evidence of instability.
					// Keep retry pacing and existing failure history, so a
					// later genuine failure resumes its previous backoff rung.
					peer.ReconnectDelay = initialReconnectDelay
				} else if !stalled && !demoted &&
					!peer.ConnectedAt.IsZero() &&
					connDur >= minStableConnectionDuration {
					// Connection was stable, reset backoff
					peer.ReconnectCount = 0
					peer.ReconnectDelay = 0
					peer.OutboundShortLivedCount = 0
				} else if !peer.ConnectedAt.IsZero() {
					// Short-lived or stalled connection: apply exponential
					// backoff.
					// The stored delay is usually zero here because the
					// reconnect goroutine consumes and zeroes it before
					// dialing, so derive the rung from the consecutive
					// short-lived session count instead.
					peer.OutboundShortLivedCount++
					if peer.ReconnectDelay == 0 {
						peer.ReconnectDelay = shortLivedReconnectDelay(
							peer.OutboundShortLivedCount,
						)
					} else if peer.ReconnectDelay < maxReconnectDelay {
						peer.ReconnectDelay *= reconnectBackoffFactor
						if peer.ReconnectDelay > maxReconnectDelay {
							peer.ReconnectDelay = maxReconnectDelay
						}
					}
					// When the hot pool is critically low, cap the backoff so we
					// keep reconnecting to known peers instead of locking them
					// out for minutes and collapsing to a single stalled
					// upstream. On a network of few flaky relays every session
					// is short-lived, so the escalating backoff would otherwise
					// erode the pool to one. See criticalHotPeerThreshold.
					if peer.ReconnectDelay > emergencyReconnectDelay &&
						p.countHotPeersLocked() <= criticalHotPeerThreshold {
						peer.ReconnectDelay = emergencyReconnectDelay
						p.config.Logger.Warn(
							"hot peer pool critically low; capping reconnect backoff to replenish faster",
							"address", peer.Address,
							"capped_delay", peer.ReconnectDelay,
						)
					} else {
						p.config.Logger.Warn(
							"short-lived connection detected, applying backoff",
							"address", peer.Address,
							"connection_duration", connDur,
							"next_delay", peer.ReconnectDelay,
						)
					}
				}
				if demoted {
					floor := chainsyncDemotionReconnectDelay -
						chainsyncDemotionJitter +
						rand.N( //nolint:gosec // redial spread, not security-sensitive
							2*chainsyncDemotionJitter,
						)
					peer.ReconnectDelay = max(peer.ReconnectDelay, floor)
					peer.ChainsyncDemotedUntil = connClosedAt.Add(
						peer.ReconnectDelay,
					)
					p.scheduleDemotionReleaseLocked(
						peer,
						peer.ReconnectDelay,
					)
				}
			}
			peer.ConnectedAt = time.Time{} // Reset for next connection
		}
		if shouldReconnect {
			// Only spawn a new reconnect goroutine if one is not
			// already running. The active goroutine's defer
			// cleanup in createOutboundConnection will clear
			// Reconnecting when it exits.
			// Do NOT set Reconnecting here — createOutboundConnection
			// sets it itself after acquiring the lock. Setting it
			// here would cause the goroutine to see it as already
			// active and immediately return.
			if !peer.Reconnecting {
				p.spawnOutboundConnectionLocked(peer)
			}
			if stalled || demoted {
				// The peer is now backing off. Dial alternates
				// immediately: the next reconcile is minutes away, and
				// until then the node would only redial the peer that
				// just failed.
				p.redialDisconnectedPeersLocked()
			}
		}
	}
	p.mu.Unlock()

	p.publishPendingEvents(selectionEvents)
}

// DenyPeer adds a peer to the deny list for the specified duration.
// If duration is 0, the configured default duration is used.
// This method is thread-safe.
func (p *PeerGovernor) DenyPeer(address string, duration time.Duration) {
	if duration == 0 {
		duration = p.config.DenyDuration
	}
	// Resolve address before acquiring lock to avoid blocking DNS
	normalized := p.resolveAddress(address)
	hostnameNormalized := p.normalizeAddress(address)
	p.mu.Lock()
	expiry := time.Now().Add(duration)
	if idx := p.peerIndexByAddress(address); idx != -1 && p.peers[idx] != nil {
		p.addPeerDenyKeysLocked(
			p.peers[idx],
			expiry,
			normalized,
			hostnameNormalized,
		)
	} else if idx := p.peerIndexByConnectionRemoteAddressLocked(
		normalized,
		hostnameNormalized,
	); idx != -1 && p.peers[idx] != nil {
		p.addPeerDenyKeysLocked(p.peers[idx], expiry, normalized, hostnameNormalized)
	} else {
		// A deferred verdict may still match an existing exact transport
		// identity. Never widen a stale transport address to another peer on
		// the same host.
		idx, _ := p.resolveInboundIdentity(address, hostnameNormalized)
		if idx != -1 && p.peers[idx] != nil &&
			p.isTopologyPeer(p.peers[idx].Source) {
			p.addPeerDenyKeysLocked(
				p.peers[idx], expiry, normalized, hostnameNormalized,
			)
		} else {
			p.denyList[normalized] = expiry
			p.denyList[hostnameNormalized] = expiry
		}
	}
	selectionEvents := p.syncUpstreamWithholdLocked(nil)
	p.mu.Unlock()
	p.publishPendingEvents(selectionEvents)
	p.config.Logger.Debug(
		"peer added to deny list",
		"address", address,
		"duration", duration,
	)
}

// IsDenied checks if a peer is currently on the deny list.
// Returns true if the peer is denied and the denial has not expired.
// This method is thread-safe.
func (p *PeerGovernor) IsDenied(address string) bool {
	// Resolve address before acquiring lock to avoid blocking DNS
	normalized := p.resolveAddress(address)
	hostnameNormalized := p.normalizeAddress(address)
	p.mu.Lock()
	defer p.mu.Unlock()
	idx := p.peerIndexByAddress(address)
	topology := idx != -1 && p.peers[idx] != nil &&
		p.isTopologyPeer(p.peers[idx].Source)
	if p.isAddressDeniedLocked(normalized, topology) ||
		p.isAddressDeniedLocked(hostnameNormalized, topology) {
		return true
	}
	if idx != -1 && p.peers[idx] != nil {
		return p.isAddressDeniedLocked(
			p.peers[idx].NormalizedAddress,
			topology,
		) || p.isAddressDeniedLocked(
			p.normalizeAddress(p.peers[idx].Address),
			topology,
		)
	}
	return false
}

// isDeniedLocked checks if a peer is on the deny list.
// This method assumes the mutex is already held by the caller.
func (p *PeerGovernor) isDeniedLocked(address string) bool {
	return p.isAddressDeniedLocked(address, false)
}

// isAddressDeniedLocked checks if address is on a deny list. A topology
// peer (topology true) is exempt from different-chain denials, which are
// keyed on endpoints that an operator's peer can share with a denied one.
// This method assumes the mutex is already held by the caller.
func (p *PeerGovernor) isAddressDeniedLocked(
	address string,
	topology bool,
) bool {
	if !topology {
		if expiry, exists := p.differentChainDenyList[address]; exists {
			if time.Now().After(expiry) {
				delete(p.differentChainDenyList, address)
			} else {
				return true
			}
		}
	}
	if expiry, exists := p.networkMismatchDenyList[address]; exists {
		if time.Now().After(expiry) {
			// Expired, remove from the network-mismatch deny list.
			delete(p.networkMismatchDenyList, address)
		} else {
			return true
		}
	}
	expiry, exists := p.denyList[address]
	if !exists {
		return false
	}
	if time.Now().After(expiry) {
		// Expired, remove from deny list
		delete(p.denyList, address)
		return false
	}
	return true
}

// denyNetworkMagicMismatch records an address-scoped denial for a peer that
// proved it belongs to another Cardano network. The denial is bounded by
// NetworkMismatchDenyDuration (much longer than the ordinary DenyDuration,
// since this signal is far stronger than a generic dial failure) rather than
// held indefinitely, and is held only in PeerGovernor memory, so it also
// clears early on a node restart.
func (p *PeerGovernor) denyNetworkMagicMismatch(
	peer *Peer,
	dialTarget string,
	err error,
) bool {
	if !isPermanentNetworkMagicMismatch(err) {
		return false
	}

	p.mu.Lock()
	if p.networkMismatchDenyList == nil {
		p.networkMismatchDenyList = make(map[string]time.Time)
	}
	expiry := time.Now().Add(p.config.NetworkMismatchDenyDuration)
	// The peer can be removed or replaced while its dial and handshake run.
	// Record the immutable attempt identity first so that a stale completion
	// still suppresses rediscovery of the proven wrong-network address.
	p.addNetworkMismatchDenyKeysLocked(
		peer,
		expiry,
		connmanager.NormalizePeerAddr(dialTarget),
		p.normalizeAddress(dialTarget),
	)
	peerAddress := dialTarget
	peerSource := PeerSource(PeerSourceUnknown)
	if peer != nil {
		peerAddress = peer.Address
		peerSource = peer.Source
	}
	peerIdx := -1
	if peer != nil {
		peerIdx = p.peerIndexByAddress(peer.NormalizedAddress)
	}
	removed := false
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		currentPeer := p.peers[peerIdx]
		p.addNetworkMismatchDenyKeysLocked(currentPeer, expiry)
		peerAddress = currentPeer.Address
		peerSource = currentPeer.Source
		removed = dropIfNeverConnected(peerSource)
		if removed {
			p.peers = append(p.peers[:peerIdx], p.peers[peerIdx+1:]...)
			p.updatePeerMetrics()
		}
	}
	p.mu.Unlock()

	p.config.Logger.Info(
		"outbound: denying peer on a different Cardano network",
		"address", peerAddress,
		"source", peerSource.String(),
		"error", err,
		"deny_duration", p.config.NetworkMismatchDenyDuration,
	)
	if removed {
		p.publishEvent(
			PeerRemovedEventType,
			PeerStateChangeEvent{
				Address: peerAddress,
				Reason:  "network magic mismatch",
			},
		)
	}
	return true
}

// DenyDifferentChainPeer holds the peer behind connId out of dialing and
// discovery for NetworkMismatchDenyDuration, because it proved to be on a
// different chain than ours (a Byron genesis other than the configured one).
// It reports whether a denial was recorded. Peers that came from the topology
// (local root, public root, bootstrap) are the operator's choice and are never
// denied this way, and a connection that maps to no known peer is left alone.
// If the connection already closed, the peer at its remote address that holds
// no connection is denied, so a redial already pending stops.
// The denial is kept in its own list, which topology peers are exempt from
// even when they share an endpoint with the denied peer.
//
// The peer stays in the known set, cold, so the close of its connection
// follows the denied path and is not redialed. Callers must invoke this before
// requesting the connection's recycle: the close handler reads the denial once.
func (p *PeerGovernor) DenyDifferentChainPeer(
	connId ouroboros.ConnectionId,
) bool {
	p.mu.Lock()
	idx := p.peerIndexByConnId(connId)
	if idx == -1 {
		// The transport may have closed first, and the close handler
		// cleared the peer's connection; its pending redial still checks
		// the denial.
		idx = p.peerIndexByClosedConnLocked(connId)
	}
	if idx == -1 || p.peers[idx] == nil ||
		p.isTopologyPeer(p.peers[idx].Source) {
		p.mu.Unlock()
		return false
	}
	peer := p.peers[idx]
	if p.differentChainDenyList == nil {
		p.differentChainDenyList = make(map[string]time.Time)
	}
	expiry := time.Now().Add(p.config.NetworkMismatchDenyDuration)
	keys := []string{peer.NormalizedAddress, p.normalizeAddress(peer.Address)}
	// A ledger relay is also known by its on-chain hostname; without that key
	// discovery re-adds it once the hostname resolves to a new address.
	relayAddress := p.ledgerKnownAddrs[p.normalizeAddress(peer.Address)]
	if relayAddress != "" {
		keys = append(keys, relayAddress)
	}
	if peer.Connection != nil && peer.Connection.Id.RemoteAddr != nil {
		remoteAddress := peer.Connection.Id.RemoteAddr.String()
		keys = append(
			keys,
			connmanager.NormalizePeerAddr(remoteAddress),
			p.normalizeAddress(remoteAddress),
		)
	}
	for _, key := range keys {
		if key != "" {
			p.differentChainDenyList[key] = expiry
		}
	}
	address := peer.Address
	source := peer.Source
	p.mu.Unlock()

	p.config.Logger.Info(
		"denying peer on a different chain",
		"address", address,
		"source", source.String(),
		"deny_duration", p.config.NetworkMismatchDenyDuration,
	)
	return true
}

// peerIndexByClosedConnLocked finds the peer that held connId after the
// close handler cleared its connection: a peer at the connection's remote
// address that holds no connection. A peer that has already reconnected holds
// a newer connection and is not matched. It returns -1 when there is none.
// This method assumes the mutex is already held by the caller.
func (p *PeerGovernor) peerIndexByClosedConnLocked(
	connId ouroboros.ConnectionId,
) int {
	if connId.RemoteAddr == nil {
		return -1
	}
	remoteAddress := connId.RemoteAddr.String()
	remoteNormalized := connmanager.NormalizePeerAddr(remoteAddress)
	remoteHostnameNormalized := p.normalizeAddress(remoteAddress)
	for i, peer := range p.peers {
		if peer == nil || peer.Connection != nil {
			continue
		}
		if peer.NormalizedAddress == remoteNormalized ||
			peer.NormalizedAddress == remoteHostnameNormalized ||
			p.normalizeAddress(peer.Address) == remoteHostnameNormalized {
			return i
		}
	}
	return -1
}

func (p *PeerGovernor) addNetworkMismatchDenyKeysLocked(
	peer *Peer,
	expiry time.Time,
	addresses ...string,
) {
	for _, address := range addresses {
		if address != "" {
			p.networkMismatchDenyList[address] = expiry
		}
	}
	if peer == nil {
		return
	}
	if peer.NormalizedAddress != "" {
		p.networkMismatchDenyList[peer.NormalizedAddress] = expiry
	}
	if peer.Address != "" {
		p.networkMismatchDenyList[p.normalizeAddress(peer.Address)] = expiry
	}
}

func (p *PeerGovernor) peerIndexByConnectionRemoteAddressLocked(
	addresses ...string,
) int {
	for i, peer := range p.peers {
		if p.connectionRemoteMatchesLocked(peer, addresses...) {
			return i
		}
	}
	return -1
}

// connectionRemoteMatchesLocked reports whether peer's recorded connection has
// a remote address equal to any of addresses.
func (p *PeerGovernor) connectionRemoteMatchesLocked(
	peer *Peer,
	addresses ...string,
) bool {
	if peer == nil ||
		peer.Connection == nil ||
		peer.Connection.Id.RemoteAddr == nil {
		return false
	}
	remoteAddress := peer.Connection.Id.RemoteAddr.String()
	remoteNormalized := connmanager.NormalizePeerAddr(remoteAddress)
	remoteHostnameNormalized := p.normalizeAddress(remoteAddress)
	for _, address := range addresses {
		if address == "" {
			continue
		}
		if address == remoteNormalized ||
			address == remoteHostnameNormalized {
			return true
		}
	}
	return false
}

func (p *PeerGovernor) addPeerDenyKeysLocked(
	peer *Peer,
	expiry time.Time,
	addresses ...string,
) {
	for _, address := range addresses {
		if address != "" {
			p.denyList[address] = expiry
		}
	}
	if peer == nil {
		return
	}
	if peer.NormalizedAddress != "" {
		p.denyList[peer.NormalizedAddress] = expiry
	}
	if peer.Address != "" {
		p.denyList[p.normalizeAddress(peer.Address)] = expiry
	}
	if peer.Connection != nil && peer.Connection.Id.RemoteAddr != nil {
		remoteAddress := peer.Connection.Id.RemoteAddr.String()
		p.denyList[connmanager.NormalizePeerAddr(remoteAddress)] = expiry
		p.denyList[p.normalizeAddress(remoteAddress)] = expiry
	}
}

func (p *PeerGovernor) isPeerDeniedLocked(peer *Peer) bool {
	if peer == nil {
		return false
	}
	topology := p.isTopologyPeer(peer.Source)
	if p.isAddressDeniedLocked(peer.NormalizedAddress, topology) ||
		p.isAddressDeniedLocked(p.normalizeAddress(peer.Address), topology) {
		return true
	}
	relayAddress := p.ledgerKnownAddrs[p.normalizeAddress(peer.Address)]
	if relayAddress != "" && p.isAddressDeniedLocked(relayAddress, topology) {
		return true
	}
	if peer.Connection != nil && peer.Connection.Id.RemoteAddr != nil {
		remoteAddress := peer.Connection.Id.RemoteAddr.String()
		return p.isAddressDeniedLocked(
			connmanager.NormalizePeerAddr(remoteAddress),
			topology,
		) || p.isAddressDeniedLocked(
			p.normalizeAddress(remoteAddress),
			topology,
		)
	}
	return false
}

// cleanupDenyList removes expired entries from the deny list.
// This method assumes the mutex is already held by the caller.
func (p *PeerGovernor) cleanupDenyList() {
	now := time.Now()
	for address, expiry := range p.denyList {
		if now.After(expiry) {
			delete(p.denyList, address)
		}
	}
}

// cleanupNetworkMismatchDenyList removes expired entries from the
// network-mismatch and different-chain deny lists, which share the
// NetworkMismatchDenyDuration bound. Kept separate from cleanupDenyList so the
// two lifecycles (ordinary dial-failure denials vs. proven wrong-network or
// wrong-chain denials, bounded by two different, independently configured
// durations) stay independently readable and testable.
// This method assumes the mutex is already held by the caller.
func (p *PeerGovernor) cleanupNetworkMismatchDenyList() {
	now := time.Now()
	for address, expiry := range p.networkMismatchDenyList {
		if now.After(expiry) {
			delete(p.networkMismatchDenyList, address)
		}
	}
	for address, expiry := range p.differentChainDenyList {
		if now.After(expiry) {
			delete(p.differentChainDenyList, address)
		}
	}
}

// TestPeer tests a peer's suitability by attempting a connection and verifying
// the Ouroboros protocol handshake succeeds. Returns true if the peer is
// suitable, false otherwise. Results are cached to avoid excessive testing.
// This method is thread-safe.
func (p *PeerGovernor) TestPeer(address string) (bool, error) {
	// Resolve address before acquiring lock to avoid blocking DNS
	normalized := p.resolveAddress(address)
	p.mu.Lock()

	// Find or create peer entry
	var peer *Peer
	if idx := p.peerIndexByAddress(normalized); idx == -1 {
		// Enforce hard cap on peer list size
		if p.isAtPeerCapLocked() {
			p.mu.Unlock()
			return false, ErrPeerListFull
		}
		// Peer not known yet, create temporary entry to track test result
		peer = &Peer{
			Address:           address,
			NormalizedAddress: normalized,
			Source:            PeerSourceUnknown,
			State:             PeerStateCold,
			EMAAlpha:          p.config.EMAAlpha,
			FirstSeen:         time.Now(),
		}
		p.peers = append(p.peers, peer)
		p.updatePeerMetrics()
	} else {
		peer = p.peers[idx]
	}

	// Check if recently tested (within cooldown)
	if !peer.LastTestTime.IsZero() &&
		time.Since(peer.LastTestTime) < p.config.TestCooldown {
		result := peer.LastTestResult == TestResultPass
		p.mu.Unlock()
		if result {
			return true, nil
		}
		return false, errors.New("peer failed previous test")
	}

	p.mu.Unlock()

	// Perform the test (outside lock to avoid blocking)
	var testErr error
	if p.config.PeerTestFunc != nil {
		// Use custom test function if provided
		testErr = p.config.PeerTestFunc(address)
	} else if p.config.ConnManager != nil {
		// Default: attempt connection via ConnManager
		conn, err := p.config.ConnManager.CreateOutboundConn(p.ctx, address)
		if err != nil {
			testErr = err
		} else {
			// Connection succeeded, close it since this is just a test.
			// Reachability is already established by the successful dial,
			// so a close error here carries no diagnostic value.
			_ = connmanager.CloseOuroborosConn(p.ctx, conn)
		}
	} else {
		testErr = errors.New("no test function or connection manager configured")
	}

	// Update test result
	p.mu.Lock()
	defer p.mu.Unlock()

	// Re-find peer in case slice changed, but only accept it if it is the
	// exact entry (same pointer) this call started with, not merely the
	// same address. reconcile's isStaleTestOnlyPeerLocked can prune a
	// stale-but-not-yet-recooled TestPeer-only entry concurrently with a
	// slow, outside-lock re-test still running against it (started before
	// the entry aged past TestCooldown), and a real peer can be admitted at
	// the same address in the interim — that is the whole point of pruning
	// it. Matching by address alone would let this call's result and
	// deny-list side effects land on that unrelated, newly admitted peer
	// instead of the probe entry it actually tested.
	idx := p.peerIndexByAddress(normalized)
	if idx == -1 || p.peers[idx] != peer {
		// Peer was removed, or replaced by a different peer, during the test.
		if testErr != nil {
			return false, testErr
		}
		return true, nil
	}

	peer.LastTestTime = time.Now()
	if testErr != nil {
		peer.LastTestResult = TestResultFail
		// Add to deny list (we already hold the lock)
		// Use pre-resolved normalized address for consistent deny list lookups
		p.denyList[normalized] = time.Now().Add(p.config.DenyDuration)
		p.config.Logger.Debug(
			"peer suitability test failed, added to deny list",
			"address", address,
			"error", testErr,
			"deny_duration", p.config.DenyDuration,
		)
		return false, testErr
	}

	peer.LastTestResult = TestResultPass
	p.config.Logger.Debug(
		"peer suitability test passed",
		"address", address,
	)
	return true, nil
}
