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

// Package peergov implements Dingo's peer governance: it decides who
// the node connects to, how many peers to maintain in each tier, and
// when to churn inactive peers out of the active set.
//
// PeerGovernor is the top-level type. It draws peer candidates from
// three sources in priority order:
//
//  1. Topology file (operator-configured peers)
//  2. Gossip via peer-sharing
//  3. Ledger peers (stake pool relays discovered from on-chain
//     registration data, enabled by UseLedgerAfterSlot)
//
// Peers progress through known → established → active tiers. Target
// counts and per-source quotas for the active tier are configurable
// (TargetNumberOfActivePeers, ActivePeersTopologyQuota,
// ActivePeersGossipQuota, ActivePeersLedgerQuota). Inbound peers are
// modeled as their own governed source with explicit budget controls
// (InboundWarmTarget, InboundHotQuota) and validation policy knobs.
//
// # Peer candidate address policy
//
// Network-learned peer candidates must resolve to publicly routable unicast
// addresses. Private, loopback, link-local, multicast, unspecified,
// benchmarking, reserved, and documentation-only ranges (including RFC 5737
// TEST-NET and RFC 3849 2001:db8::/32) are rejected by IsRoutableIP. The
// candidate admission check also rejects an IPv6 literal carrying a zone
// (fe80::1%eth0) whatever its address, because the zone names an interface on
// this host; IsRoutableIP takes a net.IP, which has no zone. Topology
// entries are operator-configured and may use private addresses; an already
// established inbound peer is not reclassified by this admission check.
//
// # Ledger peer discovery
//
// Ledger discovery re-offers the full on-chain relay set on every round, so
// the per-candidate path is deliberately cheap: the deny list and the known-
// peer set are consulted before any DNS lookup, and a relay hostname that
// fails to resolve is negatively cached (negativeDNSCacheTTL) so it is not
// re-resolved every round. A pool publishing a dead relay hostname is a fact
// about the chain rather than an operator-actionable fault, so the failure is
// logged at debug level.
//
// Discovery normally runs at LedgerPeerRefreshInterval. While the node has
// fewer eligible upstreams than MinHotPeers it switches to the emergency
// cadence (EmergencyLedgerPeerRefreshInterval) so a collapsed peer pool
// recovers in seconds. That cadence doubles for each consecutive round the
// node stays short of upstreams, capped at LedgerPeerRefreshInterval, and
// resets on recovery: a transient collapse is still served immediately, while
// a persistently unusable relay set (dead hostnames, wrong-network relays)
// stops re-walking the whole set every emergency interval indefinitely.
//
// # Churn
//
// A reconcile loop periodically compares the current active set to
// targets and opens new outbound connections or closes inactive ones
// to converge. Activity is tracked via TouchPeerByConnId, called
// from chainselection and the ouroboros handlers whenever a peer
// does useful work. Peers that go InactivityTimeout without touching
// are eligible for churn.
//
// # Chainsync ingress eligibility
//
// Not every connected peer should feed chainsync. PeerGovernor
// publishes PeerEligibilityChangedEvent to tell the node which
// connections are allowed to provide header/block data, preventing
// low-quality peers from backpressuring the primary chainsync
// stream.
//
// # Connection usage metrics
//
// A connection can be open and full duplex while the remote never uses it.
// A forged block leaves this node only when the remote runs chain-sync
// against it, and a transaction arrives only when the remote runs
// tx-submission toward it. The governor therefore exports, at scrape time:
//
//   - dingo_metrics_peerSelection_connections_by_source{source,direction,mode}:
//     connections by peer source (the source values of
//     dingo_metrics_peerSelection_peers_by_source), by who dialed (direction
//     "outbound": this node, "inbound": the peer) and by negotiated mode
//     ("full_duplex" or "initiator_only").
//   - dingo_metrics_peerSelection_connections_following_chain_by_source{source}:
//     connections whose remote runs an active chain-sync server session
//     against this node, meaning this node has answered the remote's first
//     MsgRequestNext and the remote has neither sent MsgDone nor closed the
//     connection. A remote that stops following sends MsgDone and keeps the
//     connection, so it stops counting here while still counting as connected.
//   - dingo_metrics_peerSelection_connections_sending_txs_by_source{source}:
//     connections whose remote has initialised tx-submission toward this node
//     while this node's pull loop for it is still running.
//   - dingo_metrics_peerSelection_local_root_connected,
//     dingo_metrics_peerSelection_local_root_following_chain and
//     dingo_metrics_peerSelection_local_root_sending_txs, each labeled
//     {group,access_point} and set to 1 or 0 for every configured local root
//     access point, so the series count is bounded by the topology.
//
// A connection is credited to the peer that holds it or, failing that, to the
// peer with the same remote address, so a connection a peer opened toward this
// node counts for that peer when the address matches. That match needs the
// remote to dial from its listening port, as this node does when it dials. A
// remote that dials from an ephemeral port is attributed to the "inbound"
// source, not to the configured peer, so a configured local root that follows
// this node only over such a connection reports as not following.
//
// # Inbound vs outbound governance
//
// Outbound governance is proactive: the governor selects candidates from
// topology/gossip/ledger and opens connections to satisfy active-tier targets.
//
// Inbound governance is reactive: peers arrive unsolicited and must earn
// promotion through stricter policy gates. Inbound peers have a separate warm
// target and hot quota (InboundWarmTarget/InboundHotQuota), can be denied by
// cooldown policy, and are pruned when idle/unhelpful past InboundPruneAfter.
// This keeps unsolicited traffic from displacing curated outbound sources while
// still allowing high-quality inbound duplex peers to be promoted.
//
// # Operator tuning guidance
//
// Public relays usually run with larger inbound budgets and stricter promotion
// gates so they can absorb more unsolicited traffic without over-promoting:
// increase InboundWarmTarget/InboundHotQuota and raise
// InboundHotScoreThreshold/InboundMinTenure.
//
// More private or producer-adjacent deployments typically prefer tighter
// admission and faster shedding of low-value inbound traffic:
// reduce InboundWarmTarget/InboundHotQuota, lower InboundPruneAfter, and keep
// InboundCooldown non-zero to suppress reconnect flapping.
package peergov
