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
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
)

func (p *PeerGovernor) reconcile(ctx context.Context) {
	// Progress providers must never run under p.mu, so decide under a brief
	// lock whether they are needed, read them unlocked, and let
	// shouldExitBootstrapLocked re-check eligibility under the main lock.
	var bootstrapProgress bootstrapExitProgress
	p.mu.Lock()
	wantProgress := p.bootstrapExitProgressWantedLocked()
	p.mu.Unlock()
	if wantProgress {
		bootstrapProgress = p.bootstrapExitProgress()
	}
	p.mu.Lock()
	now := time.Now()
	// Age stale scores before any ranking decision reads them.
	p.agePeerScoresLocked(now)
	debugEnabled := p.config.Logger.Enabled(
		ctx,
		slog.LevelDebug,
	)

	p.config.Logger.Debug("starting peer reconcile")

	// Collect events to publish after releasing the lock (avoid deadlock)
	var events []pendingEvent
	var closes []deferredClose

	// Cleanup expired deny list entries
	p.cleanupDenyList()
	p.cleanupInboundFlapHistoryLocked(now)
	p.cleanupNetworkMismatchDenyList()
	events = p.syncUpstreamWithholdLocked(events)

	// Reconcile ledger-derived address bookkeeping against currently
	// retained peers so addresses from peers that left the peer list (deny,
	// capacity, inactivity, reconnect-failure eviction) do not linger in
	// memory forever.
	p.pruneLedgerKnownAddrsLocked()

	// Check if we should exit bootstrap mode
	if shouldExit, reason := p.shouldExitBootstrapLocked(bootstrapProgress); shouldExit {
		events = append(events, p.exitBootstrapLocked(reason)...)
	}

	// Check if we need to recover bootstrap peers
	events = append(events, p.checkBootstrapRecoveryLocked()...)

	// Track changes for metrics
	var coldPromotions, warmPromotions, warmDemotions, knownRemoved int

	// Demotion/Promotion Logic
	for i, peer := range slices.Backward(p.peers) {
		if peer == nil {
			continue
		}
		switch peer.State {
		case PeerStateHot:
			// Demote on transport loss for all peers. For connected local roots,
			// do not age them out just because they are quiet: they are
			// explicitly configured peers and should only leave hot when the
			// connection is actually bad or gone.
			demoteForInactivity := !peer.hasClientConnection() ||
				(peer.Source != PeerSourceTopologyLocalRoot &&
					now.Sub(peer.LastActivity) > p.config.InactivityTimeout)
			if demoteForInactivity {
				p.recordPeerStateChange(peer.State, PeerStateWarm)
				peer.State = PeerStateWarm
				warmDemotions++
				p.config.Logger.Debug(
					"demoted peer to warm due to inactivity",
					"address",
					peer.Address,
				)
				events = append(events, pendingEvent{
					PeerDemotedEventType,
					PeerStateChangeEvent{
						Address: peer.Address,
						Reason:  "inactive",
					},
				})
			}
		case PeerStateWarm:
			// Do not promote warm peers here; collect them and perform
			// score-based promotion later. This avoids unconditional
			// promotion and lets the scoring policy decide which warm
			// peers to promote when ensuring the promotion target.
			// Note: warm peers remain warm unless promoted in scoring block below.
		case PeerStateCold:
			// Promote to warm if connection exists
			// Skip bootstrap peers if bootstrap has been exited
			if peer.Connection != nil {
				oldSource := peer.Source
				oldConn := clonePeerConnection(peer.Connection)
				if p.isBootstrapPeer(peer) && !p.canPromoteBootstrapPeer() {
					// Bootstrap peer with connection but bootstrap exited
					// Close the connection and keep peer cold
					closes = p.deferCloseLocked(
						closes,
						peer.Connection.Id,
						"error closing connection for bootstrap peer after exit",
						peer.Address,
					)
					peer.Connection = nil
					p.config.Logger.Debug(
						"prevented bootstrap peer promotion after exit",
						"address", peer.Address,
					)
					events = p.appendChainSelectionEventsLocked(
						events,
						p.bootstrapExited,
						oldSource,
						oldConn,
						peer,
					)
				} else {
					p.recordPeerStateChange(peer.State, PeerStateWarm)
					peer.State = PeerStateWarm
					if peer.Source == PeerSourceInboundConn {
						p.recordInboundLifecycle("warmed")
					}
					coldPromotions++
					p.config.Logger.Debug(
						"promoted peer to warm",
						"address",
						peer.Address,
					)
					events = append(events, pendingEvent{
						PeerPromotedEventType,
						PeerStateChangeEvent{Address: peer.Address, Reason: "connection established"},
					})
				}
			} else if peer.ReconnectCount >
				p.config.MaxReconnectFailureThreshold {
				if p.isTopologyPeer(peer.Source) {
					continue
				}
				// With no eligible upstream this peer is one of the node's
				// last leads back onto the network. A removed peer is not
				// restored when its deny entry expires, so keep it for the
				// emergency redial path.
				if p.countEligibleUpstreamsLocked() == 0 {
					continue
				}
				if !p.liveConnectionReachesLocked(i, peer) {
					p.denyList[peer.NormalizedAddress] = now.
						Add(p.config.DenyDuration)
				}
				knownRemoved++
				p.config.Logger.Debug(
					"removing failed peer",
					"address",
					peer.Address,
					"failures",
					peer.ReconnectCount,
				)
				events = append(events, pendingEvent{
					PeerRemovedEventType,
					PeerStateChangeEvent{Address: peer.Address, Reason: "excessive failures"},
				})
				// Remove from slice (safe while iterating backwards)
				p.peers = slices.Delete(p.peers, i, i+1)
			} else if p.isStaleTestOnlyPeerLocked(peer, now) {
				// TestPeer creates this entry solely to cache a suitability
				// result; it never dials through the normal reconnect path,
				// so ReconnectCount never rises and the branch above never
				// fires. Without this, an untested address that nothing else
				// ever discovers again stays PeerSourceUnknown/cold forever,
				// occupies a peer-cap slot, and blocks AddPeer from ever
				// admitting that address under its real source (AddPeer
				// treats any existing entry as a dedupe match regardless of
				// source). Once its cooldown lapses, the cached result is no
				// longer even consulted by TestPeer, so nothing depends on
				// keeping it.
				knownRemoved++
				p.config.Logger.Debug(
					"removing stale test-only peer entry",
					"address", peer.Address,
				)
				events = append(events, pendingEvent{
					PeerRemovedEventType,
					PeerStateChangeEvent{
						Address: peer.Address,
						Reason:  "test entry expired",
					},
				})
				p.peers = slices.Delete(p.peers, i, i+1)
			}
		}
	}

	// Ensure minimum hot peers (simple: promote more warm if needed)
	// Inbound hot peers have their own budget (InboundHotQuota) and do not
	// occupy outbound refill slots.
	hotCount := 0
	for _, peer := range p.peers {
		if peer != nil && peer.State == PeerStateHot &&
			peer.Source != PeerSourceInboundConn {
			hotCount++
		}
	}
	// Trigger promotion when hot peers drop below the low-water mark
	// (MinHotPeers), then refill up to TargetNumberOfActivePeers.
	// When TargetNumberOfActivePeers is 0 (unlimited), fall back to
	// MinHotPeers as the refill goal.
	if hotCount < p.config.MinHotPeers {
		refillTarget := p.config.TargetNumberOfActivePeers
		if refillTarget <= 0 {
			refillTarget = p.config.MinHotPeers
		}
		type promotionCandidate struct {
			peer           *Peer
			underValency   bool
			historical     bool
			diversityGroup string
		}
		candidates := make([]promotionCandidate, 0, len(p.peers))
		for _, peer := range p.peers {
			if peer != nil && peer.State == PeerStateWarm &&
				p.usableClientLocked(peer) {
				// Skip bootstrap peers if bootstrap has been exited
				if p.isBootstrapPeer(peer) && !p.canPromoteBootstrapPeer() {
					continue
				}
				peer.UpdatePeerScore()
				candidates = append(candidates, promotionCandidate{
					peer:           peer,
					historical:     p.isBootstrapPromotionHistoricalPeer(peer),
					diversityGroup: p.peerDiversityGroup(peer),
				})
			}
		}

		// Get group counts for valency-aware sorting
		groups := p.countPeersByGroup()
		for i := range candidates {
			candidates[i].underValency = p.isGroupUnderHotValency(
				candidates[i].peer,
				groups,
			)
		}

		bootstrapPromotion := !p.bootstrapExited &&
			p.bootstrapPromotionEnabled()
		selectedGroups := make(map[string]struct{})
		if bootstrapPromotion {
			for _, peer := range p.peers {
				if peer == nil || peer.State != PeerStateHot {
					continue
				}
				if diversityGroup := p.peerDiversityGroup(peer); diversityGroup != "" {
					selectedGroups[diversityGroup] = struct{}{}
				}
			}
		}

		rankCandidates := func(a, b promotionCandidate) int {
			if bootstrapPromotion {
				if a.historical != b.historical {
					if a.historical {
						return -1
					}
					return 1
				}
				if len(
					selectedGroups,
				) < p.bootstrapPromotionMinDiversityGroups() {
					_, aSeen := selectedGroups[a.diversityGroup]
					_, bSeen := selectedGroups[b.diversityGroup]
					aNew := a.diversityGroup != "" && !aSeen
					bNew := b.diversityGroup != "" && !bSeen
					if aNew != bNew {
						if aNew {
							return -1
						}
						return 1
					}
				}
			}
			if a.underValency != b.underValency {
				if a.underValency {
					return -1
				}
				return 1
			}
			// Prefer higher-priority sources when priorities differ; when two
			// sources share the same priority (e.g. two topology kinds), fall
			// through to score tie-breaking instead of returning 0 early.
			if c := cmp.Compare(
				p.peerSourcePriority(b.peer.Source),
				p.peerSourcePriority(a.peer.Source),
			); c != 0 {
				return c
			}
			if a.peer.PerformanceScore != b.peer.PerformanceScore {
				return cmp.Compare(
					b.peer.PerformanceScore,
					a.peer.PerformanceScore,
				)
			}
			return cmp.Compare(a.peer.Address, b.peer.Address)
		}

		// Initial sort
		slices.SortFunc(candidates, rankCandidates)

		needed := refillTarget - hotCount
		promoted := 0
		// Count actual hot inbound peers (not censusInboundCounts.Hot, which
		// excludes peers inside InboundProvisionalWindow) so quota cannot be
		// exceeded when tenure is shorter than that window.
		inboundHotHeld := 0
		for _, existing := range p.peers {
			if existing != nil &&
				existing.Source == PeerSourceInboundConn &&
				existing.State == PeerStateHot {
				inboundHotHeld++
			}
		}
		for i := 0; i < len(candidates) && promoted < needed; i++ {
			peer := candidates[i].peer
			satisfiesTopologySlot := false
			if peer.InboundTopologyMatch != "" {
				if gc, ok := groups[peer.InboundTopologyMatch]; ok &&
					gc.Valency > 0 && uint(gc.Hot) < gc.Valency { //nolint:gosec // Hot counts are always >= 0
					satisfiesTopologySlot = true
				}
			}
			if peer.Source == PeerSourceInboundConn &&
				inboundHotHeld >= p.config.InboundHotQuota {
				continue
			}
			// Check inbound peer eligibility (score threshold and tenure)
			if !p.isInboundEligibleForHot(peer) {
				p.config.Logger.Debug(
					"skipping inbound peer for hot promotion (requirements not met)",
					"address",
					peer.Address,
					"score",
					peer.PerformanceScore,
					"first_seen",
					peer.FirstSeen,
					"tenure_required",
					p.config.InboundMinTenure,
					"score_threshold",
					p.config.InboundHotScoreThreshold,
				)
				continue
			}
			p.recordPeerStateChange(peer.State, PeerStateHot)
			peer.State = PeerStateHot
			peer.LastActivity = now
			warmPromotions++
			// Inbound promotions have their own budget and must not use up
			// the outbound refill slots counted by promoted and hotCount.
			if peer.Source == PeerSourceInboundConn {
				inboundHotHeld++
				p.recordInboundLifecycle("promoted")
			} else {
				promoted++
			}
			if bootstrapPromotion && candidates[i].diversityGroup != "" {
				selectedGroups[candidates[i].diversityGroup] = struct{}{}
			}
			// Update group counts after promotion
			if gc, exists := groups[peer.GroupID]; exists {
				gc.Hot++
				gc.Warm--
			}
			// Recompute valency priority only for the affected group, then
			// resort the remaining candidates for the next pick.
			if i+1 < len(candidates) {
				for j := i + 1; j < len(candidates); j++ {
					if candidates[j].peer.GroupID == peer.GroupID {
						candidates[j].underValency = p.isGroupUnderHotValency(
							candidates[j].peer,
							groups,
						)
					}
				}
				slices.SortFunc(candidates[i+1:], rankCandidates)
			}
			logMsg := "promoted peer to hot (score-based)"
			logArgs := []any{
				"address", peer.Address,
				"score", peer.PerformanceScore,
				"group", peer.GroupID,
			}
			if peer.Source == PeerSourceInboundConn {
				logMsg = "promoted inbound peer"
				tenure := time.Duration(0)
				if !peer.FirstSeen.IsZero() {
					tenure = now.Sub(peer.FirstSeen)
				}
				logArgs = append(
					logArgs,
					"tenure",
					tenure,
					"min_tenure",
					p.config.InboundMinTenure,
					"score_threshold",
					p.config.InboundHotScoreThreshold,
					"full_duplex",
					peer.hasClientConnection() || peer.InboundDuplex,
					"topology_slot",
					peer.InboundTopologyMatch,
					"satisfies_topology_slot",
					satisfiesTopologySlot,
				)
			}
			p.config.Logger.Info(logMsg, logArgs...)
			events = append(events, pendingEvent{
				PeerPromotedEventType,
				PeerStateChangeEvent{
					Address: peer.Address,
					Reason:  "target active peers (score)",
				},
			})
			if peer.Source != PeerSourceInboundConn {
				hotCount++
			}
		}
	}

	// Enforce per-source quotas for hot peers
	// This ensures no single source dominates the hot peer slots
	events = append(events, p.enforcePerSourceQuotas()...)

	// Prune idle/unhelpful inbound warm peers and apply cooldown for
	// flapping identities before generic state-limit pruning.
	events = append(
		events,
		p.pruneInboundWarmPeersLocked(now, &knownRemoved)...)

	// Log valency status for topology groups
	if debugEnabled {
		p.logValencyStatus()
	}

	// Enforce overall peer targets by removing excess peers
	// Priority order (highest to lowest): Topology > Gossip > Ledger > Inbound > Unknown
	events = append(events, p.enforcePeerLimits(&knownRemoved, &closes)...)

	// Collect QuotaStatusEvent with current hot peer distribution.
	// This runs after enforcePeerLimits so InboundPruned and held counts
	// reflect the final post-prune state for this reconcile cycle.
	hotByCategory := p.getHotPeersByCategory()
	// censusInboundCounts applies the provisional-window filter so the
	// event agrees with the Prometheus gauges.
	census := p.censusInboundCounts()
	// hotByCategory["other"] still includes inbound hot peers, so
	// subtract the filtered inbound hot count rather than the raw one
	// to keep TotalHot self-consistent with the event fields.
	otherHot := max(0, hotByCategory["other"]-census.Hot)
	totalHot := hotByCategory["topology"] + hotByCategory["gossip"] +
		hotByCategory["ledger"] + census.Hot + otherHot
	events = append(events, pendingEvent{
		QuotaStatusEventType,
		QuotaStatusEvent{
			InboundWarmTarget:      p.config.InboundWarmTarget,
			InboundHotQuota:        p.config.InboundHotQuota,
			InboundWarm:            census.Warm,
			InboundHot:             census.Hot,
			InboundPruned:          p.inboundPruned,
			InboundTopologyMatched: census.TopologyMatched,
			InboundDuplex:          census.Duplex,
			TopologyHot:            hotByCategory["topology"],
			GossipHot:              hotByCategory["gossip"],
			LedgerHot:              hotByCategory["ledger"],
			OtherHot:               otherHot,
			TotalHot:               totalHot,
		},
	})
	// Log quota status for debugging
	p.config.Logger.Debug(
		"quota status",
		"inbound_warm", census.Warm,
		"inbound_hot", census.Hot,
		"inbound_warm_target", p.config.InboundWarmTarget,
		"inbound_hot_quota", p.config.InboundHotQuota,
		"inbound_pruned", p.inboundPruned,
		"inbound_topology_matched", census.TopologyMatched,
		"inbound_duplex", census.Duplex,
		"topology_hot", hotByCategory["topology"],
		"gossip_hot", hotByCategory["gossip"],
		"ledger_hot", hotByCategory["ledger"],
		"other_hot", otherHot,
		"total_hot", totalHot,
		"topology_quota", p.config.ActivePeersTopologyQuota,
		"gossip_quota", p.config.ActivePeersGossipQuota,
		"ledger_quota", p.config.ActivePeersLedgerQuota,
	)

	// Redial known peers that lost their connection. The close-event
	// reconnect is one-shot; this is the level-triggered fallback that
	// keeps the node converging back to connected.
	p.redialDisconnectedPeersLocked()

	// Collect eligible peers for peer sharing
	// Copy peer data while holding lock to avoid race conditions.
	// While bootstrap peers are in use the node is in a sensitive state and
	// does not learn peers by peer sharing, as in the reference node.
	var eligiblePeersCopy []Peer
	if p.config.PeerRequestFunc != nil &&
		(p.bootstrapExited || !p.hasBootstrapPeersLocked()) {
		for _, peer := range p.peers {
			if peer != nil && peer.State == PeerStateHot &&
				peer.Connection != nil {
				eligiblePeersCopy = append(eligiblePeersCopy, *peer)
			}
		}
	}

	// Update metrics
	p.updatePeerMetrics()
	if p.metrics != nil {
		// The transition counters are updated by recordPeerStateChange.
		p.metrics.decreasedKnownPeers.Add(float64(knownRemoved))
	}

	p.config.Logger.Debug(
		"peer reconcile completed",
		"changes",
		coldPromotions+warmPromotions+warmDemotions+knownRemoved,
	)

	// Peer Discovery (outside lock)
	p.mu.Unlock()

	p.closeDeferred(closes)

	// Publish all collected events after releasing the lock (avoid deadlock)
	p.publishPendingEvents(events)

	// Discover peers from ledger (stake pool relays) before peer sharing,
	// which can block on unresponsive peers.
	p.discoverLedgerPeersContext(ctx)

	for i := range eligiblePeersCopy {
		addrs := p.config.PeerRequestFunc(&eligiblePeersCopy[i])
		for _, addr := range addrs {
			// Ignore error: reaching the peer list cap during gossip
			// discovery is expected and not actionable here.
			_ = p.AddPeer(addr, PeerSourceP2PGossip) //nolint:contextcheck // address normalization bounds its own DNS lookup
		}
	}
}

// enforcePeerLimits removes excess peers when targets are exceeded.
// It prioritizes keeping topology peers and removes lower-priority peers first.
// Returns events that should be published after releasing the lock.
// Connections of removed peers are appended to closes; the caller closes
// them after releasing p.mu. Must be called with p.mu held.
func (p *PeerGovernor) enforcePeerLimits(
	removedCount *int,
	closes *[]deferredClose,
) []pendingEvent {
	var events []pendingEvent

	// Enforce active (hot) peer target
	if p.config.TargetNumberOfActivePeers > 0 {
		events = append(events, p.enforceStateLimit(
			PeerStateHot,
			p.config.TargetNumberOfActivePeers,
			false,
			removedCount,
			closes,
		)...)
	}

	// Enforce the established (warm and hot) outbound peer target
	if p.config.TargetNumberOfEstablishedPeers > 0 {
		events = append(events, p.demoteExcessWarmPeersLocked(
			p.config.TargetNumberOfEstablishedPeers,
			closes,
		)...)
	}

	// Enforce the warm inbound bound. Inbound peers sit outside the
	// outbound targets above, so they need their own limit; hot inbound
	// peers are already capped by InboundHotQuota when promoted.
	if p.config.InboundWarmTarget > 0 {
		events = append(events, p.enforceStateLimit(
			PeerStateWarm,
			p.config.InboundWarmTarget,
			true,
			removedCount,
			closes,
		)...)
	}

	// The known-peer target covers cold, warm, and hot peers combined. Only
	// cold peers can be forgotten, so established peers consume the budget
	// before the cold-peer limit is enforced.
	if p.config.TargetNumberOfKnownPeers > 0 {
		coldPeerLimit := p.config.TargetNumberOfKnownPeers
		for _, peer := range p.peers {
			if peer != nil && peer.State != PeerStateCold {
				coldPeerLimit--
			}
		}
		events = append(events, p.enforceStateLimit(
			PeerStateCold,
			max(coldPeerLimit, 0),
			false,
			removedCount,
			closes,
		)...)
	}

	return events
}

// demoteExcessWarmPeersLocked makes outbound warm peers cold, lowest source
// priority and score first, while hot and warm outbound peers together exceed
// limit, and closes their connections. That is the set the dial gate counts
// (establishedOrDialingCountLocked), less dials in flight: a dial that has
// not connected yet must not displace a connected peer. A demoted peer stays
// known: removing it would let the next peer-sharing or ledger round add and
// dial it again. Topology peers count toward limit but are never demoted, hot
// peers are not demoted here, and inbound peers neither count nor are
// demoted.
// Returns events that should be published after releasing the lock; the
// demoted connections are appended to closes for the caller to close after
// releasing it. Must be called with p.mu held.
func (p *PeerGovernor) demoteExcessWarmPeersLocked(
	limit int,
	closes *[]deferredClose,
) []pendingEvent {
	established := 0
	candidates := make([]*Peer, 0, len(p.peers))
	for _, peer := range p.peers {
		if peer == nil || peer.State == PeerStateCold ||
			peer.Source == PeerSourceInboundConn {
			continue
		}
		established++
		if peer.State == PeerStateWarm && !p.isTopologyPeer(peer.Source) {
			candidates = append(candidates, peer)
		}
	}
	demoteCount := min(established-limit, len(candidates))
	if demoteCount <= 0 {
		return nil
	}
	slices.SortFunc(candidates, func(a, b *Peer) int {
		if c := cmp.Compare(
			p.peerSourcePriority(a.Source),
			p.peerSourcePriority(b.Source),
		); c != 0 {
			return c
		}
		return cmp.Compare(a.PerformanceScore, b.PerformanceScore)
	})
	var events []pendingEvent
	for _, peer := range candidates[:demoteCount] {
		oldSource := peer.Source
		oldConn := clonePeerConnection(peer.Connection)
		p.config.Logger.Debug(
			"demoting peer due to established limit exceeded",
			"address", peer.Address,
			"source", peer.Source,
			"limit", limit,
		)
		if peer.Connection != nil {
			*closes = p.deferCloseLocked(
				*closes,
				peer.Connection.Id,
				"error closing connection for peer demoted due to limit exceeded",
				peer.Address,
			)
		}
		peer.Connection = nil
		p.recordPeerStateChange(peer.State, PeerStateCold)
		peer.State = PeerStateCold
		events = p.appendChainSelectionEventsLocked(
			events,
			p.bootstrapExited,
			oldSource,
			oldConn,
			peer,
		)
		events = append(events, pendingEvent{
			PeerDemotedEventType,
			PeerStateChangeEvent{
				Address: peer.Address,
				Reason:  "limit exceeded",
			},
		})
	}
	return events
}

// enforceStateLimit removes excess peers in a given state. With inbound set it
// counts and removes only inbound peers in that state, least recently served
// first; otherwise inbound peers in a non-cold state are left out entirely.
// Returns events that should be published after releasing the lock, and
// appends the removed peers' connections to closes for the caller to close
// after releasing it. Must be called with p.mu held.
func (p *PeerGovernor) enforceStateLimit(
	state PeerState,
	limit int,
	inbound bool,
	removedCount *int,
	closes *[]deferredClose,
) []pendingEvent {
	var events []pendingEvent

	type removalCandidate struct {
		idx      int
		peer     *Peer
		priority int
	}

	stateCount := 0
	candidates := make([]removalCandidate, 0, len(p.peers))
	for idx, peer := range p.peers {
		if peer == nil || peer.State != state {
			continue
		}
		// Inbound peers chose to sync from this node; they do not count
		// toward, and are never removed for, the outbound hot/warm
		// selection targets. The inbound pass bounds them by
		// InboundWarmTarget instead; idle/flap pruning and InboundHotQuota
		// also apply.
		isInbound := peer.Source == PeerSourceInboundConn
		if inbound != isInbound && (inbound || state != PeerStateCold) {
			continue
		}
		stateCount++
		if p.isTopologyPeer(peer.Source) {
			continue
		}
		candidates = append(candidates, removalCandidate{
			idx:      idx,
			peer:     peer,
			priority: p.peerSourcePriority(peer.Source),
		})
	}

	// Check if we're over the limit
	excess := stateCount - limit
	if excess <= 0 {
		return events
	}

	removeCount := min(excess, len(candidates))
	if removeCount <= 0 {
		return events
	}

	// Sort removable peers by removal priority (lowest priority first)
	// Priority order (highest to lowest):
	// - Topology peers (LocalRoot, PublicRoot, Bootstrap) - never remove
	// - Gossip peers
	// - Ledger peers
	// - Inbound peers
	// - Unknown peers
	slices.SortFunc(candidates, func(a, b removalCandidate) int {
		// First compare by source priority (lower priority = remove first)
		if a.priority != b.priority {
			return cmp.Compare(a.priority, b.priority)
		}
		// Inbound peers: the one that consumed from us longest ago goes
		// first.
		if inbound {
			if c := a.peer.LastServedActivity.Compare(
				b.peer.LastServedActivity,
			); c != 0 {
				return c
			}
		}
		// Same priority: lower score = remove first
		return cmp.Compare(
			a.peer.PerformanceScore,
			b.peer.PerformanceScore,
		)
	})

	removeIdx := make([]bool, len(p.peers))
	removed := 0
	for i := range removeCount {
		candidate := candidates[i]
		peer := candidate.peer
		p.config.Logger.Debug(
			"removing peer due to limit exceeded",
			"address", peer.Address,
			"state", state,
			"source", peer.Source,
			"limit", limit,
		)
		if peer.Connection != nil {
			*closes = p.deferCloseLocked(
				*closes,
				peer.Connection.Id,
				"error closing connection for peer removed due to limit exceeded",
				peer.Address,
			)
		}
		events = append(events, pendingEvent{
			PeerRemovedEventType,
			PeerStateChangeEvent{
				Address: peer.Address,
				Reason:  "limit exceeded",
			},
		})
		removeIdx[candidate.idx] = true
		removed++
		*removedCount++
		if peer.Source == PeerSourceInboundConn {
			p.recordInboundLifecycle("pruned")
			p.inboundPruned++
			if p.metrics != nil {
				p.metrics.inboundPruned.Inc()
				// A cold entry is a peer that already disconnected.
				reason := "limit_exceeded"
				if state == PeerStateCold {
					reason = "cold_limit_exceeded"
				}
				p.metrics.inboundPrunedByReason.WithLabelValues(reason).Inc()
			}
		}
	}

	if removed > 0 {
		originalPeers := p.peers
		kept := originalPeers[:0]
		for idx, peer := range originalPeers {
			if removeIdx[idx] {
				continue
			}
			kept = append(kept, peer)
		}
		for idx := len(kept); idx < len(originalPeers); idx++ {
			originalPeers[idx] = nil
		}
		p.peers = kept
	}

	if removed > 0 {
		p.config.Logger.Debug(
			"enforced peer limit",
			"state", state,
			"limit", limit,
			"removed", removed,
		)
	}

	return events
}

func (p *PeerGovernor) pruneInboundWarmPeersLocked(
	now time.Time,
	removedCount *int,
) []pendingEvent {
	var events []pendingEvent
	for i, peer := range slices.Backward(p.peers) {
		if peer == nil || peer.Source != PeerSourceInboundConn ||
			peer.State != PeerStateWarm {
			continue
		}
		shouldPrune, reason, reasonLabel, cooldownDuration, applyCooldown := p.inboundPruneDecisionLocked(
			peer,
			now,
		)
		if !shouldPrune {
			continue
		}
		oldSource := peer.Source
		oldConn := clonePeerConnection(peer.Connection)
		if peer.Connection != nil {
			events = p.appendChainSelectionEventsLocked(
				events,
				p.bootstrapExited,
				oldSource,
				oldConn,
				nil,
			)
			events = append(events, pendingEvent{
				eventType: connmanager.ConnectionRecycleRequestedEventType,
				data: connmanager.ConnectionRecycleRequestedEvent{
					ConnectionId: peer.Connection.Id,
					ConnKey:      peer.NormalizedAddress,
					Reason:       reason,
				},
			})
		}
		if applyCooldown {
			p.denyList[peer.NormalizedAddress] = now.Add(cooldownDuration)
			p.rememberInboundFlapLocked(peer, now, cooldownDuration)
			p.recordInboundLifecycle("cooled-down")
		}
		p.config.Logger.Info(
			"pruned inbound warm peer",
			"address", peer.Address,
			"reason", reason,
			"inbound_short_lived_count", peer.InboundShortLivedCount,
			"last_inbound_disconnect", peer.LastInboundDisconnect,
			"last_inbound_session_duration", peer.LastInboundSessionDuration,
			"prune_after", p.config.InboundPruneAfter,
			"score", peer.PerformanceScore,
			"tenure", now.Sub(peer.FirstSeen),
			"topology_slot", peer.InboundTopologyMatch,
			"full_duplex", peer.hasClientConnection() || peer.InboundDuplex,
			"cooldown_applied", applyCooldown,
			"cooldown_duration", cooldownDuration,
		)
		events = append(events, pendingEvent{
			eventType: PeerRemovedEventType,
			data: PeerStateChangeEvent{
				Address: peer.Address,
				Reason:  reason,
			},
		})
		p.peers = slices.Delete(p.peers, i, i+1)
		p.recordInboundLifecycle("pruned")
		p.inboundPruned++
		*removedCount++
		if p.metrics != nil {
			p.metrics.inboundPruned.Inc()
			p.metrics.inboundPrunedByReason.WithLabelValues(reasonLabel).Inc()
		}
	}
	return events
}

func (p *PeerGovernor) inboundPruneDecisionLocked(
	peer *Peer,
	now time.Time,
) (
	shouldPrune bool,
	reason, reasonLabel string,
	cooldownDuration time.Duration,
	applyCooldown bool,
) {
	reason = "inbound idle or unhelpful past prune threshold"
	reasonLabel = "idle_unhelpful"
	if peer == nil || peer.Source != PeerSourceInboundConn ||
		peer.State != PeerStateWarm {
		return false, "", "", 0, false
	}
	if flapping, multiplier := p.inboundFlappingStateLocked(peer, now); flapping {
		cooldownDuration = max(
			// Keep cooldown at least as long as the normal deny duration.
			p.config.InboundCooldown*time.Duration(
				multiplier,
			),
			p.config.DenyDuration,
		)
		reason = "inbound flapping cooldown"
		reasonLabel = "flapping_cooldown"
		applyCooldown = true
		return true, reason, reasonLabel, cooldownDuration, applyCooldown
	}
	lastSignal := peer.FirstSeen
	if peer.LastActivity.After(lastSignal) {
		lastSignal = peer.LastActivity
	}
	if peer.ChainSyncLastUpdate.After(lastSignal) {
		lastSignal = peer.ChainSyncLastUpdate
	}
	if peer.LastBlockFetchTime.After(lastSignal) {
		lastSignal = peer.LastBlockFetchTime
	}
	// A peer consuming our chain is useful even when it never answers our
	// client-side protocols; idle means idle in both directions.
	if peer.LastServedActivity.After(lastSignal) {
		lastSignal = peer.LastServedActivity
	}
	if peer.LastInboundDisconnect.After(lastSignal) {
		lastSignal = peer.LastInboundDisconnect
	}
	if peer.ConnectedAt.After(lastSignal) {
		lastSignal = peer.ConnectedAt
	}
	if lastSignal.IsZero() || now.Sub(lastSignal) < p.config.InboundPruneAfter {
		return false, reason, reasonLabel, cooldownDuration, applyCooldown
	}
	if p.isInboundEligibleForHot(peer) {
		return false, reason, reasonLabel, cooldownDuration, applyCooldown
	}
	return true, reason, reasonLabel, cooldownDuration, applyCooldown
}

// isStaleTestOnlyPeerLocked reports whether peer is a TestPeer-only probe
// entry (PeerSourceUnknown, never actually connected) whose cached result has
// outlived the cooldown that makes it useful. Past that point a fresh
// TestPeer call would retest rather than trust the cache, so nothing reads
// this entry any longer. Must be called with p.mu held.
func (p *PeerGovernor) isStaleTestOnlyPeerLocked(
	peer *Peer,
	now time.Time,
) bool {
	if peer == nil ||
		peer.Source != PeerSourceUnknown ||
		peer.EverConnected ||
		peer.LastTestTime.IsZero() {
		return false
	}
	return now.Sub(peer.LastTestTime) >= p.config.TestCooldown
}

// pruneLedgerKnownAddrsLocked removes ledgerKnownAddrs entries that no longer
// correspond to a retained peer. An address is recorded here only while a
// live peer holds it (either as a newly admitted PeerSourceP2PLedger peer, or
// as an existing peer from another source that a ledger candidate matched),
// so once no peer in p.peers carries the address any longer, the entry only
// serves to grow this map forever across ledger-discovery rounds as relays
// rotate in and out of the on-chain registration set. Must be called with
// p.mu held.
func (p *PeerGovernor) pruneLedgerKnownAddrsLocked() {
	if len(p.ledgerKnownAddrs) == 0 {
		return
	}
	live := make(map[string]struct{}, len(p.peers))
	for _, peer := range p.peers {
		if peer == nil {
			continue
		}
		// ledgerKnownAddrs is keyed on normalizeAddress(peer.Address) (see
		// addLedgerPeerContext), not peer.NormalizedAddress.
		live[p.normalizeAddress(peer.Address)] = struct{}{}
	}
	for addr := range p.ledgerKnownAddrs {
		if _, ok := live[addr]; !ok {
			delete(p.ledgerKnownAddrs, addr)
		}
	}
}
