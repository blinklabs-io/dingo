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
	"slices"

	"github.com/blinklabs-io/dingo/connmanager"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/prometheus/client_golang/prometheus"
)

// RemoteSessionProvider reports which protocol sessions the remote end of a
// connection runs against this node.
type RemoteSessionProvider interface {
	// RemoteFollowsChain reports whether the remote runs an active chain-sync
	// server session against this node on connId: this node has answered the
	// remote's first request for the next chain update, and the remote has
	// neither ended the session nor closed the connection.
	RemoteFollowsChain(connId ouroboros.ConnectionId) bool
	// RemoteSendsTxs reports whether the remote runs an active tx-submission
	// session toward this node on connId: the remote initialised the protocol
	// and this node's pull loop for the connection is still running.
	RemoteSendsTxs(connId ouroboros.ConnectionId) bool
}

// Label values of the connection usage metrics.
const (
	connDirectionOutbound = "outbound" // this node dialed the peer
	connDirectionInbound  = "inbound"  // the peer dialed this node
	connModeFullDuplex    = "full_duplex"
	connModeInitiatorOnly = "initiator_only"
)

// peerSourceLabels are the values of the source label, as in
// dingo_metrics_peerSelection_peers_by_source.
var peerSourceLabels = []string{
	"topology-local-root", "topology-public-root", "topology-bootstrap",
	"ledger", "gossip", "inbound", "unknown",
}

// connectionUsageCollector exports how the connections to peers are used.
// Every value is computed at scrape time: whether a remote follows this
// node's chain changes without any governor event, so values refreshed only
// when peer state changes would go stale. The governor lock is held only to
// copy peer identities; the connection manager and the protocol session state
// are read after it is released.
//
// Metrics, all gauges:
//
//   - dingo_metrics_peerSelection_connections_by_source{source,direction,mode}
//     counts connections by peer source, by who dialed (direction) and by the
//     negotiated diffusion mode.
//   - dingo_metrics_peerSelection_connections_following_chain_by_source{source}
//     counts connections on which the remote follows this node's chain.
//   - dingo_metrics_peerSelection_connections_sending_txs_by_source{source}
//     counts connections on which the remote runs tx-submission toward this
//     node.
//   - dingo_metrics_peerSelection_local_root_connected,
//     ..._local_root_following_chain and ..._local_root_sending_txs, labeled
//     {group,access_point}, are 1 or 0 for each configured local root access
//     point. Their series count is bounded by the topology.
//
// A connection is attributed to the peer that holds it, or else to the peer
// whose address equals the connection's remote address, so an extra
// connection a peer opened toward this node counts for that peer. A
// connection that matches no peer counts under source "unknown".
type connectionUsageCollector struct {
	p              *PeerGovernor
	connections    *prometheus.Desc
	followingChain *prometheus.Desc
	sendingTxs     *prometheus.Desc
	rootConnected  *prometheus.Desc
	rootFollowing  *prometheus.Desc
	rootSendingTxs *prometheus.Desc
}

func newConnectionUsageCollector(p *PeerGovernor) *connectionUsageCollector {
	rootLabels := []string{"group", "access_point"}
	return &connectionUsageCollector{
		p: p,
		connections: prometheus.NewDesc(
			"dingo_metrics_peerSelection_connections_by_source",
			"number of peer connections by peer source, direction "+
				"(outbound: this node dialed, inbound: the peer dialed) "+
				"and mode (full_duplex or initiator_only)",
			[]string{"source", "direction", "mode"}, nil,
		),
		followingChain: prometheus.NewDesc(
			"dingo_metrics_peerSelection_connections_following_chain_by_source",
			"number of connections on which the remote runs an active "+
				"chain-sync server session against this node, by peer source",
			[]string{"source"}, nil,
		),
		sendingTxs: prometheus.NewDesc(
			"dingo_metrics_peerSelection_connections_sending_txs_by_source",
			"number of connections on which the remote runs an active "+
				"tx-submission session toward this node, by peer source",
			[]string{"source"}, nil,
		),
		rootConnected: prometheus.NewDesc(
			"dingo_metrics_peerSelection_local_root_connected",
			"1 when a connection to the local root access point is open",
			rootLabels, nil,
		),
		rootFollowing: prometheus.NewDesc(
			"dingo_metrics_peerSelection_local_root_following_chain",
			"1 when the local root access point runs an active chain-sync "+
				"server session against this node",
			rootLabels, nil,
		),
		rootSendingTxs: prometheus.NewDesc(
			"dingo_metrics_peerSelection_local_root_sending_txs",
			"1 when the local root access point runs an active "+
				"tx-submission session toward this node",
			rootLabels, nil,
		),
	}
}

func (c *connectionUsageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.connections
	ch <- c.followingChain
	ch <- c.sendingTxs
	ch <- c.rootConnected
	ch <- c.rootFollowing
	ch <- c.rootSendingTxs
}

func (c *connectionUsageCollector) Collect(ch chan<- prometheus.Metric) {
	u := c.p.connectionUsage()
	for _, src := range peerSourceLabels {
		for _, dir := range []string{connDirectionOutbound, connDirectionInbound} {
			for _, mode := range []string{connModeFullDuplex, connModeInitiatorOnly} {
				ch <- prometheus.MustNewConstMetric(
					c.connections, prometheus.GaugeValue,
					float64(u.connections[connectionCountKey{src, dir, mode}]),
					src, dir, mode,
				)
			}
		}
		ch <- prometheus.MustNewConstMetric(
			c.followingChain, prometheus.GaugeValue,
			float64(u.following[src]), src,
		)
		ch <- prometheus.MustNewConstMetric(
			c.sendingTxs, prometheus.GaugeValue,
			float64(u.sending[src]), src,
		)
	}
	for _, root := range u.localRoots {
		ch <- prometheus.MustNewConstMetric(
			c.rootConnected, prometheus.GaugeValue,
			boolGauge(root.connected), root.group, root.accessPoint,
		)
		ch <- prometheus.MustNewConstMetric(
			c.rootFollowing, prometheus.GaugeValue,
			boolGauge(root.following), root.group, root.accessPoint,
		)
		ch <- prometheus.MustNewConstMetric(
			c.rootSendingTxs, prometheus.GaugeValue,
			boolGauge(root.sending), root.group, root.accessPoint,
		)
	}
}

func boolGauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

type connectionCountKey struct {
	source, direction, mode string
}

// localRootAccessPoint is one configured local root access point: the group
// it is listed in and its address as configured.
type localRootAccessPoint struct {
	group   string
	address string
}

type localRootUsage struct {
	group       string
	accessPoint string
	connected   bool
	following   bool
	sending     bool
}

type connectionUsage struct {
	connections map[connectionCountKey]int
	following   map[string]int
	sending     map[string]int
	localRoots  []localRootUsage
}

// usagePeer is the part of a Peer that attribution needs, copied so it can be
// used without the governor lock.
type usagePeer struct {
	connId      ouroboros.ConnectionId
	hasConn     bool
	address     string
	normalized  string
	source      string
	group       string
	isLocalRoot bool
	// localRoots are the configured local root pairs merged into the peer.
	localRoots []localRootAccessPoint
}

// connectionUsage computes the connection usage metrics. It must be called
// without p.mu held.
func (p *PeerGovernor) connectionUsage() connectionUsage {
	p.mu.Lock()
	peers := make([]usagePeer, 0, len(p.peers))
	for _, peer := range p.peers {
		if peer == nil {
			continue
		}
		up := usagePeer{
			address:     peer.Address,
			normalized:  peer.NormalizedAddress,
			source:      peer.Source.String(),
			group:       peer.GroupID,
			isLocalRoot: peer.Source == PeerSourceTopologyLocalRoot,
			localRoots:  slices.Clone(peer.localRootAccessPoints),
		}
		if peer.Connection != nil {
			up.connId = peer.Connection.Id
			up.hasConn = true
		}
		peers = append(peers, up)
	}
	connManager := p.config.ConnManager
	sessions := p.config.RemoteSessions
	p.mu.Unlock()

	var conns []connmanager.PeerConnectionInfo
	if connManager != nil {
		conns = connManager.PeerConnections()
	}

	byConn := make(map[string]int, len(peers))
	byAddr := make(map[string]int, len(peers)*2)
	for i, up := range peers {
		if up.hasConn {
			byConn[connectionKey(up.connId)] = i
		}
		for _, addr := range []string{
			up.address,
			up.normalized,
			connmanager.NormalizePeerAddr(up.address),
		} {
			if addr == "" {
				continue
			}
			if _, ok := byAddr[addr]; !ok {
				byAddr[addr] = i
			}
		}
	}

	u := connectionUsage{
		connections: make(map[connectionCountKey]int),
		following:   make(map[string]int),
		sending:     make(map[string]int),
	}
	// One state per (group, access point): a duplicate label pair would make
	// the whole scrape fail, and a re-resolved address can briefly leave two
	// peers carrying the same configured access point. A peer reports every
	// configured pair merged into it, or else its own group and address.
	rootByKey := make(map[localRootAccessPoint]*localRootUsage)
	var rootOrder []*localRootUsage
	rootState := make(map[int][]*localRootUsage)
	for i, up := range peers {
		if !up.isLocalRoot {
			continue
		}
		keys := up.localRoots
		if len(keys) == 0 {
			keys = []localRootAccessPoint{{group: up.group, address: up.address}}
		}
		for _, key := range keys {
			root, ok := rootByKey[key]
			if !ok {
				root = &localRootUsage{group: key.group, accessPoint: key.address}
				rootByKey[key] = root
				rootOrder = append(rootOrder, root)
			}
			rootState[i] = append(rootState[i], root)
		}
	}
	for _, ci := range conns {
		idx, ok := byConn[connectionKey(ci.Id)]
		if !ok {
			idx, ok = byAddr[ci.PeerAddr]
		}
		source := "unknown"
		if ok {
			source = peers[idx].source
		}
		direction := connDirectionOutbound
		if ci.Inbound {
			direction = connDirectionInbound
		}
		mode := connModeInitiatorOnly
		if ci.FullDuplex {
			mode = connModeFullDuplex
		}
		u.connections[connectionCountKey{source, direction, mode}]++
		follows, sends := false, false
		if sessions != nil {
			follows = sessions.RemoteFollowsChain(ci.Id)
			sends = sessions.RemoteSendsTxs(ci.Id)
		}
		if follows {
			u.following[source]++
		}
		if sends {
			u.sending[source]++
		}
		if !ok {
			continue
		}
		for _, root := range rootState[idx] {
			root.connected = true
			root.following = root.following || follows
			root.sending = root.sending || sends
		}
	}
	for _, root := range rootOrder {
		u.localRoots = append(u.localRoots, *root)
	}
	return u
}

// connectionKey is a map key for a connection id. ConnectionId.String panics
// when an address is nil, so the addresses are formatted individually.
func connectionKey(id ouroboros.ConnectionId) string {
	var local, remote string
	if id.LocalAddr != nil {
		local = id.LocalAddr.String()
	}
	if id.RemoteAddr != nil {
		remote = id.RemoteAddr.String()
	}
	return local + "<->" + remote
}
