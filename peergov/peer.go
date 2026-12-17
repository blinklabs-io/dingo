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
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	oprotocol "github.com/blinklabs-io/gouroboros/protocol"
)

type PeerSource uint16

const (
	PeerSourceUnknown               = 0
	PeerSourceTopologyLocalRoot     = 1
	PeerSourceTopologyPublicRoot    = 2
	PeerSourceTopologyBootstrapPeer = 3
	PeerSourceP2PLedger             = 4
	PeerSourceP2PGossip             = 5
	PeerSourceInboundConn           = 6
)

// String returns a human-readable name for the peer source.
func (s PeerSource) String() string {
	switch s {
	case PeerSourceTopologyLocalRoot:
		return "topology-local-root"
	case PeerSourceTopologyPublicRoot:
		return "topology-public-root"
	case PeerSourceTopologyBootstrapPeer:
		return "topology-bootstrap"
	case PeerSourceP2PLedger:
		return "ledger"
	case PeerSourceP2PGossip:
		return "gossip"
	case PeerSourceInboundConn:
		return "inbound"
	default:
		return "unknown"
	}
}

type PeerState uint16

const (
	PeerStateCold PeerState = iota
	PeerStateWarm
	PeerStateHot
)

// String returns a human-readable name for the peer state.
func (s PeerState) String() string {
	switch s {
	case PeerStateCold:
		return "cold"
	case PeerStateWarm:
		return "warm"
	case PeerStateHot:
		return "hot"
	default:
		return "unknown"
	}
}

type TestResult uint8

const (
	TestResultUnknown TestResult = iota
	TestResultPass
	TestResultFail
)

type Peer struct {
	LastActivity time.Time
	// LastServedActivity is when this peer last consumed from this node
	// (chainsync/blockfetch server requests, keepalive pings). Kept apart
	// from LastActivity, which drives outbound hot/churn decisions.
	LastServedActivity time.Time
	LastTestTime       time.Time // When peer was last tested for suitability
	LastBlockFetchTime time.Time // Timestamp of last observed block fetch
	FirstSeen          time.Time // When peer was first seen (used for tenure calculation)
	Connection         *PeerConnection
	Address            string
	NormalizedAddress  string // Cached normalized form of Address for deduplication
	// Performance metrics (used by the peer scoring system)
	BlockFetchLatencyMs   float64 // Average block fetch latency in ms (EMA)
	BlockFetchSuccessRate float64 // Average block fetch success rate 0..1 (EMA)
	ConnectionStability   float64 // Connection stability score 0..1
	ReconnectDelay        time.Duration
	ConnectedAt           time.Time // When current outbound connection was established
	InboundConnectedAt    time.Time // When current inbound connection was established
	PerformanceScore      float64   // Composite score from the above metrics
	ReconnectCount        int
	// OutboundShortLivedCount counts consecutive short-lived outbound
	// sessions (duration < minStableConnectionDuration). The reconnect
	// goroutine consumes and zeroes ReconnectDelay before each redial,
	// so this counter is what carries the backoff rung across sessions.
	OutboundShortLivedCount uint32
	Reconnecting            bool // Whether a reconnect goroutine is active for this peer
	// LastChainsyncStall is when a connection to this peer last closed on a
	// ChainSync stall timeout. Redial ranking puts recently stalled peers
	// behind every alternate.
	LastChainsyncStall time.Time
	// ChainsyncDemotedUntil is when a chainsync demotion of this peer ends.
	// Until then the peer is not redialed, and a connection it opens is
	// withheld from chain selection.
	ChainsyncDemotedUntil time.Time
	// EverConnected records whether this peer has ever established a
	// client-capable connection. Discovered (peer-share/ledger) and
	// public-root peers that have never connected are dropped after a failed
	// dial instead of being retried indefinitely.
	EverConnected           bool
	State                   PeerState
	Source                  PeerSource
	Sharable                bool
	BlockFetchLatencyInit   bool       // Whether latency has been initialized
	BlockFetchSuccessInit   bool       // Whether success rate has been initialized
	ConnectionStabilityInit bool       // Whether stability has been initialized
	LastTestResult          TestResult // Result of last suitability test

	// ChainSync performance metrics
	HeaderArrivalRate     float64   // Headers received per second during sync (EMA)
	TipSlotDelta          int64     // TipSlotDelta = ourTip - peerTip (negative = peer ahead, positive = we are ahead)
	ChainSyncLastUpdate   time.Time // Last chainsync observation timestamp
	HeaderArrivalRateInit bool      // Whether header rate has been initialized
	TipSlotDeltaInit      bool      // Whether tip delta has been initialized

	// EMA configuration (0 means use default)
	EMAAlpha float64
	// ScoreLastUpdate records when scoring metrics were last observed. It is
	// used to decay stale EMA values toward neutral values.
	ScoreLastUpdate time.Time

	// Topology valency configuration (only used for topology-sourced peers)
	// Valency is the target number of hot connections from this peer's group
	// WarmValency is the target number of warm connections from this peer's group
	Valency     uint
	WarmValency uint
	// GroupID identifies the topology group this peer belongs to (for valency tracking)
	GroupID string
	// localRootAccessPoints lists every configured local root (group, access
	// point) pair that the last topology load merged into this peer. Access
	// points that resolve to one endpoint share a peer, whose Address and
	// GroupID keep only the last of them.
	localRootAccessPoints []localRootAccessPoint

	// StakeLovelace is the delegated stake, in lovelace, of the pool this
	// peer was discovered from. StakeKnown distinguishes a known zero from
	// unavailable ledger data.
	StakeLovelace uint64
	// StakeKnown is true when ledger discovery supplied stake, including zero.
	StakeKnown bool
	// CorroborationIdentity is a control identity backed by trusted peer
	// discovery metadata. Empty means this peer cannot establish an
	// independent Genesis corroboration witness.
	CorroborationIdentity string
	// A tracked bearer may lose configured trust, but cannot be renamed to an
	// independent operator while its previously delivered frontier is retained.
	configuredControlIdentity string
	configuredControlConflict bool

	// Inbound admission metadata (phase 2). These fields are only
	// populated on inbound arrivals, but they live on every Peer so that
	// a configured topology peer that an inbound matched to can record
	// duplex/arrival information without losing its topology identity.

	// InboundDuplex reports whether the most recent inbound connection
	// for this peer negotiated InitiatorAndResponder. It is distinct
	// from Connection.IsClient because it is retained across brief
	// reconnects within the provisional window.
	InboundDuplex bool
	// InboundShortLivedCount counts consecutive short-lived inbound
	// sessions (duration < minStableConnectionDuration). This drives
	// flapping cooldown decisions.
	InboundShortLivedCount uint32
	// inboundFlapHistoryCarried delays the next reset until the newly
	// admitted session has proved whether it is stable.
	inboundFlapHistoryCarried bool
	// LastInboundDisconnect is when the most recent inbound connection
	// for this peer closed.
	LastInboundDisconnect time.Time
	// LastInboundSessionDuration is the duration of the most recently
	// closed inbound session.
	LastInboundSessionDuration time.Duration
	// InboundTopologyMatch records the GroupID of the configured topology
	// peer whose exact transport identity matched an inbound arrival. Empty
	// when no topology match was made. Set once on arrival and not cleared
	// on subsequent reconnects.
	InboundTopologyMatch string
	// lastClosedInbound records whether the most recent client-capable
	// connection of this peer that closed was dialed by the peer. It is
	// overwritten on every such close.
	lastClosedInbound bool
	// clientCloses counts the closes that set lastClosedInbound, so a
	// redial worker already running sees a close it did not start from.
	clientCloses uint64
}

func (p *Peer) setConnection(conn *ouroboros.Connection, outbound bool) {
	connId := conn.Id()
	protoVersion, versionData := conn.ProtocolVersion()
	p.Connection = &PeerConnection{
		Id:              connId,
		ProtocolVersion: uint(protoVersion),
		VersionData:     versionData,
		Inbound:         !outbound,
	}
	// Determine whether connection can be used as a client.
	// This should be true for any outbound connections and any inbound
	// connections in full-duplex mode.
	if outbound || (versionData != nil &&
		versionData.DiffusionMode() == oprotocol.DiffusionModeInitiatorAndResponder) {
		p.Connection.IsClient = true
	}
}

// recordOutboundConnected records a completed outbound handshake. A gossip or
// ledger peer becomes sharable only here: a successful dial is what proves
// the address is a listening one, matching the reference governor, which
// answers a share request only with peers it has connected to. The remote's
// own handshake PeerSharing flag does not gate this, as it does not there.
// Inbound arrivals never set Sharable: their remote address is a listening
// address only if the dialer reused its listening port, and the handshake
// does not prove that, since Dingo itself negotiates duplex mode without it.
func (p *Peer) recordOutboundConnected(conn *ouroboros.Connection, now time.Time) {
	p.ConnectedAt = now
	p.EverConnected = true
	p.setConnection(conn, true)
	if p.Source == PeerSourceP2PGossip || p.Source == PeerSourceP2PLedger {
		p.Sharable = true
	}
}

func (p *Peer) hasClientConnection() bool {
	return p != nil && p.Connection != nil && p.Connection.IsClient
}

type PeerConnection struct {
	Id              ouroboros.ConnectionId
	VersionData     oprotocol.VersionData
	ProtocolVersion uint
	IsClient        bool
	// Inbound is true when the remote peer dialed this connection.
	Inbound bool
	// UpstreamWithheld marks a connection from a peer under a denial or a
	// chainsync demotion. The connection stays open so the peer can still use
	// this node as a downstream, but it is never a chain selection source.
	UpstreamWithheld bool
}
