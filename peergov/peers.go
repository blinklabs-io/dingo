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
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
)

// defaultMinPeerListCap is the minimum hard cap for the peer list size,
// used when 2 * TargetNumberOfKnownPeers is smaller.
const defaultMinPeerListCap = 200

// ErrPeerListFull is returned when a non-topology peer is rejected because
// the peer list has reached its hard capacity limit.
var ErrPeerListFull = errors.New("peer list at capacity")

// lookupIPAddr resolves a hostname to its IP records while honoring the
// provided context, so a hung or slow resolver cannot block the caller past
// the context deadline or a governor shutdown.
func lookupIPAddr(ctx context.Context, host string) ([]net.IP, error) {
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	ips := make([]net.IP, len(addrs))
	for i := range addrs {
		ips[i] = addrs[i].IP
	}
	return ips, nil
}

// lookupSRV resolves the SRV records published at exactly the given name.
func lookupSRV(ctx context.Context, name string) ([]*net.SRV, error) {
	// An empty service and protocol query the name verbatim; the caller
	// supplies any _service._proto labels.
	_, records, err := net.DefaultResolver.LookupSRV(ctx, "", "", name)
	return records, err
}

// cardanoSRVPrefix is prepended to a MultiHostName relay's ledger domain to
// form its SRV query name, per CIP-0155. The ledger carries the bare domain.
const cardanoSRVPrefix = "_cardano._tcp."

// maxSRVTargets bounds how many SRV targets are resolved for one relay, so a
// record set padded by its operator cannot multiply discovery-time lookups.
const maxSRVTargets = 3

// resolveMultiHost resolves a MultiHostName relay: SRV first, taking the
// target and port from the first record whose target resolves, then A/AAAA
// with the default port. When nothing resolves it returns the lowercased
// hostname with the default port and resolved=false. When filter is true,
// only routable addresses in the dialable families are considered.
// It must NOT be called while holding p.mu.
func (p *PeerGovernor) resolveMultiHost(
	ctx context.Context,
	host string,
	filter bool,
) (string, bool) {
	pickIP := func(ips []net.IP) net.IP {
		if !filter {
			if len(ips) > 0 {
				return ips[0]
			}
			return nil
		}
		hasV4, hasV6 := p.supportedDialFamilies()
		for _, ip := range ips {
			if !IsRoutableIP(ip) {
				continue
			}
			if hasV4 || hasV6 {
				isV4 := ip.To4() != nil
				if (isV4 && !hasV4) || (!isV4 && !hasV6) {
					continue
				}
			}
			return ip
		}
		return nil
	}
	records, err := lookupSRV(ctx, cardanoSRVPrefix+host)
	if err == nil {
		for i, record := range records {
			if i >= maxSRVTargets {
				break
			}
			if record == nil || record.Port == 0 {
				continue
			}
			target := record.Target
			if target == "" || target == "." {
				continue
			}
			ips, err := lookupIPAddr(ctx, target)
			if err != nil || len(ips) == 0 {
				continue
			}
			ip := pickIP(ips)
			if ip == nil {
				continue
			}
			return net.JoinHostPort(
				ip.String(),
				strconv.FormatUint(uint64(record.Port), 10),
			), true
		}
	}
	ips, err := lookupIPAddr(ctx, host)
	if err != nil || len(ips) == 0 {
		return net.JoinHostPort(
			strings.ToLower(host),
			defaultCardanoPort,
		), false
	}
	ip := pickIP(ips)
	if ip == nil {
		return net.JoinHostPort(
			strings.ToLower(host),
			defaultCardanoPort,
		), false
	}
	return net.JoinHostPort(
		ip.String(),
		defaultCardanoPort,
	), true
}

// maxPeerListSize returns the hard cap for the total number of peers.
// This prevents unbounded growth between reconciliation cycles.
// The cap is max(2 * TargetNumberOfKnownPeers, defaultMinPeerListCap).
func (p *PeerGovernor) maxPeerListSize() int {
	return max(2*p.config.TargetNumberOfKnownPeers, defaultMinPeerListCap)
}

// isAtPeerCapLocked returns true if the peer list has reached the hard cap.
// Must be called with p.mu held.
func (p *PeerGovernor) isAtPeerCapLocked() bool {
	return len(p.peers) >= p.maxPeerListSize()
}

func (p *PeerGovernor) GetPeers() []Peer {
	p.mu.Lock()
	defer p.mu.Unlock()
	ret := make([]Peer, 0, len(p.peers))
	for _, peer := range p.peers {
		if peer != nil {
			ret = append(ret, *peer)
		}
	}
	return ret
}

// ErrUnroutableAddress is returned when a peer address resolves to a
// non-routable or reserved/documentation-only IP (private, loopback,
// link-local, multicast, or unspecified).
var ErrUnroutableAddress = errors.New("unroutable peer address")

// isRoutableAddr checks whether the host portion of an address is a
// publicly-routable unicast IP. It returns false for private (RFC 1918 /
// RFC 4193), loopback, link-local, multicast, unspecified, and
// documentation-only addresses.
// An IPv6 literal carrying a zone (fe80::1%eth0) is never routable: the zone
// names an interface on this host, which no publicly routable peer needs, and
// accepting one would let zone variants of one address occupy separate peer
// entries.
// If the host is not a valid IP (e.g. unresolved hostname), it is
// considered routable so that DNS-based topology peers still work.
func isRoutableAddr(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		// Bare host or malformed — treat as routable to be safe
		host = address
	}
	ip, zone, ok := parseIPLiteral(host)
	if !ok {
		// Not an IP literal (hostname) — allow it
		return true
	}
	if zone != "" {
		return false
	}
	return IsRoutableIP(ip)
}

// parseIPLiteral parses host as an IP literal, returning any IPv6 zone
// separately. net.ParseIP rejects a scoped literal such as fe80::1%eth0, so a
// caller using it alone treats the literal as a hostname, and resolving that
// "hostname" returns the address with its zone discarded.
func parseIPLiteral(host string) (net.IP, string, bool) {
	if ip := net.ParseIP(host); ip != nil {
		return ip, "", true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || addr.Zone() == "" {
		return nil, "", false
	}
	return net.IP(addr.AsSlice()), addr.Zone(), true
}

// formatIPLiteral returns the canonical text of an address returned by
// parseIPLiteral. A zoned address keeps the netip form, because net.IP prints
// an IPv4-mapped address as dotted IPv4, which cannot carry a zone.
func formatIPLiteral(ip net.IP, zone string) string {
	if zone == "" {
		return ip.String()
	}
	addr, _ := netip.AddrFromSlice(ip)
	return addr.WithZone(zone).String()
}

// unreachablePrefixes are ranges that net.IP's own class predicates report as
// global unicast but that cannot be a peer we meant to dial. net.IP.IsPrivate
// covers only RFC 1918 and RFC 4193, so each of these otherwise reads as
// routable. Every entry is marked "Globally Reachable: False" in the IANA
// special-purpose address registries.
//
// Note that IsUnspecified matches only 0.0.0.0 itself, so the rest of
// 0.0.0.0/8 needs the prefix.
//
// Neighbouring ranges that IANA marks globally reachable are deliberately
// absent and pinned as accepted in TestIsRoutableIP: AS112 (192.31.196.0/24,
// 2001:4:112::/48), AMT (192.52.193.0/24, 2001:3::/32), and NAT64
// (64:ff9b::/96). This list has grown twice under review, which is the
// argument for expressing the policy as an allowlist of globally
// routable space instead of a denylist of reserved ranges.
//
// RFC 6598 shared address space is the one that matters: a carrier routes it
// internally, so dialing an advertised 100.64.0.0/10 address can reach another
// subscriber's host rather than failing.
//
// The others are rejected as whole blocks. That is deliberate rather than an
// assumption that every address in them is dark: IANA marks two /32s inside
// 192.0.0.0/24 as globally reachable — 192.0.0.9 (Port Control Protocol
// anycast, RFC 7723) and 192.0.0.10 (TURN anycast, RFC 8155). Neither is a
// Cardano relay, so a peer offering one is misconfigured or probing, and the
// block is rejected whole rather than carved up for two anycast services we
// would never dial.
//
// RFC 5737 (TEST-NET) and RFC 3849 (2001:db8::/32) are documentation-only,
// so they are not valid network peer candidates even though they are useful
// in tests and documentation. They are rejected here rather than consuming a
// peer-list slot and causing a failed dial.
var unreachablePrefixes = []netip.Prefix{
	netip.MustParsePrefix("192.0.2.0/24"),    // RFC 5737 TEST-NET-1
	netip.MustParsePrefix("198.51.100.0/24"), // RFC 5737 TEST-NET-2
	netip.MustParsePrefix("203.0.113.0/24"),  // RFC 5737 TEST-NET-3
	netip.MustParsePrefix("0.0.0.0/8"),       // RFC 1122 "this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // RFC 6598 shared address space
	netip.MustParsePrefix(
		"192.0.0.0/24",
	), // RFC 6890 IETF protocol assignments
	netip.MustParsePrefix(
		"192.88.99.0/24",
	), // RFC 7526 deprecated 6to4 anycast
	netip.MustParsePrefix("198.18.0.0/15"), // RFC 2544 benchmarking
	netip.MustParsePrefix(
		"240.0.0.0/4",
	), // RFC 1112 reserved, incl. broadcast
	netip.MustParsePrefix("64:ff9b:1::/48"), // RFC 8215 local-use translation
	netip.MustParsePrefix("100::/64"),       // RFC 6666 discard-only
	netip.MustParsePrefix("2001:2::/48"),    // RFC 5180 benchmarking
	// The two ORCHID blocks abut and are excluded for different reasons, so
	// neither prefix may be widened to cover the other. 2001:10::/28 is the
	// deprecated ORCHID allocation, terminated 2014-03. 2001:20::/28 is listed
	// Globally Reachable in the IANA IPv6 Special-Purpose Address Registry, but
	// RFC 7343 states an ORCHID "should not appear in actual IPv6 headers" and
	// is routable only at an overlay level, so it is an endpoint identifier
	// rather than a locator and can never be dialled as a peer.
	netip.MustParsePrefix("2001:10::/28"),  // RFC 4843 ORCHID, deprecated
	netip.MustParsePrefix("2001:20::/28"),  // RFC 7343 ORCHIDv2
	netip.MustParsePrefix("2001:db8::/32"), // RFC 3849 documentation
}

// IsRoutableIP reports whether an IP address is usable as a peer candidate
// learned from the network. It is the single definition of the routability
// policy applied to gossip, ledger, and peer-sharing candidates, so callers
// that already hold a net.IP do not restate the address classes.
//
// An IP that is neither 4 nor 16 bytes is rejected: the net.IP class
// predicates all report false for another length, so an unchecked value would
// otherwise be treated as routable.
func IsRoutableIP(ip net.IP) bool {
	if ip == nil || ip.To16() == nil {
		return false
	}
	if ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() ||
		ip.IsUnspecified() {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	// Unmap so an IPv4-mapped IPv6 address is matched against the IPv4
	// prefixes rather than silently missing every one of them.
	addr = addr.Unmap()
	for _, prefix := range unreachablePrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

func (p *PeerGovernor) AddPeer(
	address string,
	source PeerSource,
) error {
	// Resolve address before acquiring lock to avoid blocking DNS
	normalized := p.resolveAddress(address)
	hostnameNormalized := p.normalizeAddress(address)

	// Reject non-routable IPs early — topology peers bypass this check
	// so operators can use private addresses for local relays. Inbound
	// connections are also exempt since they are already established.
	if !p.isTopologyPeer(source) &&
		source != PeerSourceInboundConn &&
		!isRoutableAddr(normalized) {
		p.config.Logger.Debug(
			"rejecting non-routable peer address",
			"address", address,
			"resolved", normalized,
			"source", source,
		)
		return ErrUnroutableAddress
	}
	var evt *pendingEvent

	p.mu.Lock()
	// Check deny list before adding. A topology source is exempt from
	// different-chain denials (see isAddressDeniedLocked).
	topology := p.isTopologyPeer(source)
	if p.isAddressDeniedLocked(normalized, topology) ||
		p.isAddressDeniedLocked(hostnameNormalized, topology) {
		p.config.Logger.Debug(
			"not adding denied peer",
			"address", address,
		)
		p.mu.Unlock()
		return nil
	}
	// Check if already exists (use normalized address for deduplication)
	for _, peer := range p.peers {
		if peer == nil {
			continue
		}
		if peer.NormalizedAddress == normalized ||
			peer.NormalizedAddress == hostnameNormalized ||
			p.normalizeAddress(peer.Address) == hostnameNormalized {
			p.mu.Unlock()
			return nil
		}
	}
	// Enforce hard cap on peer list size to prevent unbounded growth
	// between reconciliation cycles. Topology peers (operator-configured)
	// are always accepted regardless of the cap.
	if p.isAtPeerCapLocked() && !p.isTopologyPeer(source) {
		p.config.Logger.Debug(
			"rejecting peer: peer list at capacity",
			"address", address,
			"source", source,
			"cap", p.maxPeerListSize(),
			"current", len(p.peers),
		)
		p.mu.Unlock()
		return ErrPeerListFull
	}
	newPeer := &Peer{
		Address:           address,
		NormalizedAddress: normalized,
		Source:            source,
		State:             PeerStateCold,
		EMAAlpha:          p.config.EMAAlpha,
		FirstSeen:         time.Now(),
	}
	p.peers = append(p.peers, newPeer)
	p.updatePeerMetrics()
	if source == PeerSourceP2PGossip && p.metrics != nil {
		p.metrics.increasedKnownPeers.Inc()
	}
	reason := "manual"
	switch source {
	case PeerSourceP2PGossip:
		reason = "peer sharing"
	case PeerSourceTopologyBootstrapPeer,
		PeerSourceTopologyLocalRoot,
		PeerSourceTopologyPublicRoot:
		reason = "topology"
	case PeerSourceInboundConn:
		reason = "inbound connection"
	}
	// Check if the governor is running and outbound connections
	// are enabled before spawning. Topology peers added before
	// Start() are covered by startOutboundConnections(); this
	// handles peers added at runtime (e.g., gossip).
	//
	// The spawn itself must happen inside this same critical section,
	// not after unlocking: Stop() closes and nils p.stopCh while
	// holding p.mu, then unlocks and calls p.wg.Wait() with the lock
	// released. Reading p.stopCh here and only
	// spawning the dial (which does p.wg.Go, registering this
	// dial with that same WaitGroup) after unlocking would leave a
	// window where Stop's Wait() observes the WaitGroup counter back
	// at zero and returns before this goroutine is ever registered --
	// letting Stop return while a dial it should have drained is still
	// about to start. Spawning while still holding p.mu forces Stop's
	// stopCh-clearing critical section (and therefore its Wait) to
	// happen strictly after this dial is already counted.
	shouldConnect := p.stopCh != nil && !p.config.DisableOutbound &&
		source != PeerSourceInboundConn
	if shouldConnect {
		p.spawnBelowEstablishedTargetLocked(newPeer)
	}
	evt = &pendingEvent{
		PeerAddedEventType,
		PeerStateChangeEvent{Address: address, Reason: reason},
	}
	p.mu.Unlock()

	// Publish event outside of lock to avoid deadlock
	p.publishEvent(evt.eventType, evt.data)
	return nil
}

// normalizeAddress normalizes an address for deduplication without blocking DNS.
// For IP addresses, it normalizes the format (e.g., IPv6 normalization).
// For hostnames, it lowercases the hostname without DNS resolution.
// This function is safe to call while holding locks.
func (p *PeerGovernor) normalizeAddress(address string) string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return strings.ToLower(address)
	}

	// Try to parse as IP first
	if ip, zone, ok := parseIPLiteral(host); ok {
		// Normalize IPv6 addresses (e.g., ::1 vs 0:0:0:0:0:0:0:1)
		return net.JoinHostPort(formatIPLiteral(ip, zone), port)
	}

	// It's a hostname - just lowercase it (no DNS lookup)
	return net.JoinHostPort(strings.ToLower(host), port)
}

// resolveAddress resolves a hostname in an address to its IP and returns
// the normalized address. DNS lookups are bounded and this function must NOT
// be called while holding locks.
// If the address is already an IP, it returns the normalized IP address.
// If DNS resolution fails, it returns the lowercased hostname address.
func (p *PeerGovernor) resolveAddress(address string) string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return strings.ToLower(address)
	}

	// Try to parse as IP first
	if ip, zone, ok := parseIPLiteral(host); ok {
		// Already an IP, normalize it
		return net.JoinHostPort(formatIPLiteral(ip, zone), port)
	}

	// Port 0 marks a MultiHostName relay, whose port lives in an SRV record.
	if port == multiHostPort {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			dialDNSResolveTimeout,
		)
		defer cancel()
		resolved, ok := p.resolveMultiHost(
			ctx,
			host,
			false,
		)
		if !ok {
			p.config.Logger.Warn(
				"failed to resolve peer hostname",
				"address", address,
				"host", host,
			)
		}
		return resolved
	}

	// It's a hostname - try to resolve it
	lookupCtx, cancel := context.WithTimeout(
		context.Background(),
		dialDNSResolveTimeout,
	)
	defer cancel()
	ips, err := lookupIPAddr(lookupCtx, host)
	if err != nil || len(ips) == 0 {
		p.config.Logger.Warn(
			"failed to resolve peer hostname",
			"address", address,
			"host", host,
			"error", err,
		)
		// Can't resolve, just lowercase the hostname
		return net.JoinHostPort(strings.ToLower(host), port)
	}

	// Use first resolved IP for normalization
	return net.JoinHostPort(ips[0].String(), port)
}

// resolveLedgerDiscoveryAddress resolves a ledger relay hostname at initial
// discovery time, filtering the resolved records to the locally-supported
// address families before picking one. The lookup is bounded and honors ctx;
// this function must NOT be called while holding locks.
//
// It is ledger-specific rather than a change to resolveAddress (shared by
// every peer source — topology, gossip, inbound, TestPeer/DenyPeer lookups)
// because the record chosen here matters far more than it does for those
// other sources: resolveLedgerDialTarget's fast path reuses whatever ends up
// in NormalizedAddress unchanged and dials it for the rest of the peer's
// lifetime, whereas every other source re-resolves (and re-filters via
// resolveDialAddress) on every dial attempt. Without this, a v4-only host
// could pin a ledger peer to an unreachable AAAA record forever, since
// there is no later attempt to self-correct the family.
//
// Behavior otherwise matches resolveAddress: an IP literal is normalized
// unchanged, and a resolution failure or empty result falls back to the
// lowercased hostname so the peer is still added (with routability decided
// downstream) rather than dropped.
func (p *PeerGovernor) resolveLedgerDiscoveryAddress(
	ctx context.Context,
	address string,
) string {
	return p.resolveLedgerDiscoveryAddresses(ctx, address)[0]
}

func (p *PeerGovernor) resolveLedgerDiscoveryAddresses(
	ctx context.Context,
	address string,
) []string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return []string{strings.ToLower(address)}
	}

	ip := net.ParseIP(host)
	if ip != nil {
		return []string{net.JoinHostPort(ip.String(), port)}
	}

	lowerHost := strings.ToLower(host)
	// A MultiHostName relay carries port 0 until SRV resolution picks one;
	// every fallback below must dial the default port, never port 0.
	multiHost := port == multiHostPort
	if multiHost {
		port = defaultCardanoPort
	}
	// A hostname that just failed to resolve is not retried until its
	// negative-cache entry expires. Discovery re-offers the whole relay set
	// every round, so without this a dead hostname costs a lookup (and, for
	// a timing-out resolver, dialDNSResolveTimeout of the discovery loop) on
	// every round for as long as the pool keeps publishing it.
	if p.negativeDNSCached(lowerHost) {
		return []string{net.JoinHostPort(lowerHost, port)}
	}

	lookupCtx, cancel := context.WithTimeout(ctx, dialDNSResolveTimeout)
	defer cancel()
	if multiHost {
		resolved, ok := p.resolveMultiHost(
			lookupCtx,
			host,
			true,
		)
		if !ok && ctx.Err() == nil {
			p.recordNegativeDNS(lowerHost)
		}
		return []string{resolved}
	}
	ips, err := lookupIPAddr(lookupCtx, host)
	if err != nil || len(ips) == 0 {
		// Debug, not Warn: a pool publishing a dead relay hostname is a fact
		// about the chain, not a fault in this node, and there is no
		// operator action it implies.
		p.config.Logger.Debug(
			"failed to resolve ledger relay hostname",
			"address", address,
			"host", host,
			"error", err,
		)
		// A cancellation from the caller's context says nothing about the
		// hostname, only about this node's shutdown, so it must not poison
		// the cache. A lookup that hit dialDNSResolveTimeout is a real
		// resolution failure and is cached like any other.
		if ctx.Err() == nil {
			p.recordNegativeDNS(lowerHost)
		}
		return []string{net.JoinHostPort(lowerHost, port)}
	}

	hasV4, hasV6 := p.supportedDialFamilies()
	ips = filterDialFamilies(ips, hasV4, hasV6)
	addresses := make([]string, 0, len(ips))
	for _, ip := range ips {
		addresses = append(addresses, net.JoinHostPort(ip.String(), port))
	}
	return addresses
}

// negativeDNSCached reports whether host has an unexpired negative-cache
// entry, deleting the entry when it has expired. Deleting on read is what
// lets a hostname that starts resolving again recover: the next lookup runs
// for real, and a success simply writes nothing back.
func (p *PeerGovernor) negativeDNSCached(host string) bool {
	p.negativeDNSMu.Lock()
	defer p.negativeDNSMu.Unlock()
	return negativeDNSCachedLocked(p.negativeDNS, host)
}

// recordNegativeDNS caches a resolution failure for host. The cache is
// bounded: expired entries are swept first, and if that does not free a slot
// the entry closest to expiry is evicted, so untrusted on-chain relay
// hostnames cannot grow the map without limit.
func (p *PeerGovernor) recordNegativeDNS(host string) {
	p.negativeDNSMu.Lock()
	defer p.negativeDNSMu.Unlock()
	recordNegativeDNSLocked(p.negativeDNS, host)
}

// topologyNegativeDNSCached is negativeDNSCached for the inbound topology
// re-resolution cache.
func (p *PeerGovernor) topologyNegativeDNSCached(host string) bool {
	p.negativeDNSMu.Lock()
	defer p.negativeDNSMu.Unlock()
	return negativeDNSCachedLocked(p.topologyNegativeDNS, host)
}

// recordTopologyNegativeDNS is recordNegativeDNS for the inbound topology
// re-resolution cache.
func (p *PeerGovernor) recordTopologyNegativeDNS(host string) {
	p.negativeDNSMu.Lock()
	defer p.negativeDNSMu.Unlock()
	recordNegativeDNSLocked(p.topologyNegativeDNS, host)
}

func negativeDNSCachedLocked(cache map[string]time.Time, host string) bool {
	expiry, ok := cache[host]
	if !ok {
		return false
	}
	if time.Now().Before(expiry) {
		return true
	}
	delete(cache, host)
	return false
}

func recordNegativeDNSLocked(cache map[string]time.Time, host string) {
	now := time.Now()
	if _, ok := cache[host]; !ok &&
		len(cache) >= negativeDNSCacheMaxEntries {
		for cached, expiry := range cache {
			if !now.Before(expiry) {
				delete(cache, cached)
			}
		}
		if len(cache) >= negativeDNSCacheMaxEntries {
			var oldestHost string
			var oldestExpiry time.Time
			for cached, expiry := range cache {
				if oldestHost == "" || expiry.Before(oldestExpiry) {
					oldestHost, oldestExpiry = cached, expiry
				}
			}
			delete(cache, oldestHost)
		}
	}
	cache[host] = now.Add(negativeDNSCacheTTL)
}

// resolveDialAddress returns the concrete transport target to dial for an
// outbound connection attempt against the given peer address.
//
// For IP-literal addresses it returns the address unchanged: there is
// nothing to resolve and behavior is identical to callers that dial the
// address directly.
//
// For hostname-based addresses it performs a FRESH DNS resolution on every
// call and returns a single, randomly-selected resolved IP:port. This
// spreads repeated (re)connect attempts across every record the hostname
// currently resolves to — e.g. all backends behind a load-balancer
// hostname — instead of pinning to whichever address the dialer happens to
// try first. A stuck or unhealthy backend is therefore escaped on the next
// attempt without a process restart.
//
// Peer identity and deduplication are intentionally unaffected: callers
// keep using the stable peer.Address / peer.NormalizedAddress for all
// bookkeeping (dedup, deny lists, reconnect lookup, peer sharing). Only the
// transport dial target rotates per attempt.
//
// On resolution failure (or a malformed address) it falls back to the
// original address so the dialer can resolve the hostname itself,
// preserving prior behavior.
//
// The DNS lookup is bounded by dialDNSResolveTimeout and tied to the passed
// context, so a hung or slow resolver cannot block the outbound-dial loop and
// a governor shutdown cancels an in-flight resolution promptly. It performs a
// blocking DNS lookup for hostnames and must NOT be called while holding p.mu.
func (p *PeerGovernor) resolveDialAddress(
	ctx context.Context,
	address string,
) string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	// IP literals dial exactly as before: no re-resolution, no rotation.
	if _, _, ok := parseIPLiteral(host); ok {
		return address
	}
	if port == multiHostPort {
		resolveCtx, cancel := context.WithTimeout(ctx, dialDNSResolveTimeout)
		defer cancel()
		target, _ := p.resolveMultiHost(resolveCtx, host, false)
		return target
	}
	// Bound the fresh resolution so a hung or slow resolver cannot wedge the
	// dial loop, and cancel it if the governor is shutting down.
	lookupCtx, cancel := context.WithTimeout(ctx, dialDNSResolveTimeout)
	defer cancel()
	ips, err := lookupIPAddr(lookupCtx, host)
	if err != nil || len(ips) == 0 {
		// Can't resolve (or timed out); let the dialer resolve the hostname
		// itself so behavior matches the pre-spread code path.
		return address
	}
	// Filter the resolved records to the address families the local host can
	// actually route to, so a single-stack host never wastes a dial (and a
	// backoff cycle) on an unreachable family — e.g. an IPv6 record on a
	// v4-only host. The primary goal remains spreading across load-balancer
	// backends; this just keeps that spread inside the reachable families.
	hasV4, hasV6 := p.supportedDialFamilies()
	ips = filterDialFamilies(ips, hasV4, hasV6)
	// Spread the dial across all currently-returned (reachable) records.
	// Random selection is stateless and, unlike a shared round-robin counter,
	// does not synchronize the fleet onto a single backend; a congested or
	// half-dead backend is escaped on the next attempt.
	ip := ips[rand.IntN(len(ips))] //nolint:gosec // load-balancing spread, not security-sensitive
	return net.JoinHostPort(ip.String(), port)
}

// resolveLedgerDialTarget returns the concrete IP:port to dial for a
// ledger-discovered pool relay peer, locking that choice onto the peer so
// every subsequent dial attempt reuses the same resolved IP instead of
// asking DNS again.
//
// Ledger relay hostnames are supplied by pool operators via on-chain stake
// pool registration — input outside the node's control. If the routability
// check performed when the relay was discovered (isRoutableAddr, via
// address resolution during ledger discovery) and the actual dial each
// triggered their own DNS lookup, an authoritative DNS server could
// answer the discovery-time lookup with a public IP (passing the check) and
// a later lookup with an internal address (the one actually dialed) — a DNS
// rebind that would cause the node to TCP-probe internal addresses.
// Resolving exactly once and always dialing that resolved IP closes the
// gap.
//
// peer.NormalizedAddress already holds the IP resolved at discovery time in
// the common case, so this returns it unchanged. If that earlier resolution
// failed and NormalizedAddress is still a hostname, a single fresh
// resolution is performed here, filtered to the locally-supported address
// families (so the record locked in for the rest of this peer's lifetime is
// actually dialable, not an arbitrary first record), checked for
// routability, and — on success — written back to peer.NormalizedAddress
// under p.mu so it is locked in for this and every future reconnect
// attempt. It must NOT be called while holding p.mu.
func (p *PeerGovernor) resolveLedgerDialTarget(
	ctx context.Context,
	peer *Peer,
) (string, error) {
	host, port, err := net.SplitHostPort(peer.NormalizedAddress)
	if err != nil {
		return "", err
	}
	if net.ParseIP(host) != nil {
		// Resolved and locked in at discovery time.
		return peer.NormalizedAddress, nil
	}

	// Discovery-time resolution didn't produce an IP (e.g. it failed and
	// fell back to the lowercased hostname). Resolve once now, bounded so a
	// hung or slow resolver cannot wedge the dial loop.
	lookupCtx, cancel := context.WithTimeout(ctx, dialDNSResolveTimeout)
	defer cancel()
	var resolved string
	originalHost, originalPort, originalErr := net.SplitHostPort(peer.Address)
	if originalErr == nil && originalPort == multiHostPort {
		var ok bool
		resolved, ok = p.resolveMultiHost(
			lookupCtx,
			originalHost,
			true,
		)
		if !ok {
			return "", errors.New(
				"no usable addresses returned for MultiHost ledger relay",
			)
		}
	} else {
		ips, err := lookupIPAddr(lookupCtx, host)
		if err != nil {
			return "", err
		}
		if len(ips) == 0 {
			return "", errors.New("no addresses returned for ledger relay hostname")
		}
		// Filter to the address families this host can actually dial before
		// picking the one record that gets locked in forever; an unfiltered
		// pick could permanently pin the peer to an unreachable family (e.g. an
		// AAAA record on a v4-only host), which resolveDialAddress's per-attempt
		// re-resolution would otherwise self-correct on the next try.
		hasV4, hasV6 := p.supportedDialFamilies()
		ips = filterDialFamilies(ips, hasV4, hasV6)
		resolved = net.JoinHostPort(ips[0].String(), port)
		if !isRoutableAddr(resolved) {
			return "", ErrUnroutableAddress
		}
	}

	p.mu.Lock()
	idx := p.peerIndexByAddress(peer.NormalizedAddress)
	if idx != -1 && p.peers[idx] != nil {
		// Guard against colliding with a distinct peer entry that already
		// owns this resolved address (e.g. a gossip/topology peer for the
		// same relay, or another ledger hostname that happens to resolve
		// here). Two peers sharing NormalizedAddress breaks
		// peerIndexByAddress's assumption that it uniquely identifies a
		// peer, which can misdirect this peer's connection bookkeeping onto
		// the other entry. Skip the lock-in in that case; this peer simply
		// re-resolves (still routability-checked before every dial) on its
		// next attempt instead of corrupting peer identity.
		if collidingIdx := p.peerIndexByAddress(resolved); collidingIdx == -1 ||
			collidingIdx == idx {
			p.peers[idx].NormalizedAddress = resolved
		}
	}
	p.mu.Unlock()

	return resolved, nil
}

// detectLocalAddrFamilies reports whether the local host has at least one
// non-loopback, non-link-local global-unicast IPv4 and/or IPv6 address, i.e.
// which families it can plausibly originate traffic on. On any error it
// reports (false, false), which the callers treat as "inconclusive" and fall
// back to the full record set rather than filtering.
func detectLocalAddrFamilies() (hasV4, hasV6 bool) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false, false
	}
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		default:
			continue
		}
		// Skip loopback/link-local and anything that is not a usable global
		// unicast address; those do not indicate real routability. (Private
		// RFC1918 / RFC4193 addresses are global-unicast and count, since a
		// host on such a network can route that family.)
		if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
			!ip.IsGlobalUnicast() {
			continue
		}
		if ip.To4() != nil {
			hasV4 = true
		} else {
			hasV6 = true
		}
	}
	return hasV4, hasV6
}

// supportedDialFamilies returns the local host's routable IP families,
// cached briefly to avoid a per-dial interface-scan syscall storm while still
// picking up later interface or routing changes.
func (p *PeerGovernor) supportedDialFamilies() (hasV4, hasV6 bool) {
	now := time.Now()
	p.dialFamilyMu.RLock()
	if !p.dialFamilyCheckedAt.IsZero() &&
		now.Sub(p.dialFamilyCheckedAt) < dialFamilyCacheTTL {
		hasV4, hasV6 = p.dialFamilyHasV4, p.dialFamilyHasV6
		p.dialFamilyMu.RUnlock()
		return hasV4, hasV6
	}
	p.dialFamilyMu.RUnlock()

	p.dialFamilyMu.Lock()
	defer p.dialFamilyMu.Unlock()
	now = time.Now()
	if !p.dialFamilyCheckedAt.IsZero() &&
		now.Sub(p.dialFamilyCheckedAt) < dialFamilyCacheTTL {
		return p.dialFamilyHasV4, p.dialFamilyHasV6
	}
	p.dialFamilyHasV4, p.dialFamilyHasV6 = detectLocalAddrFamilies()
	p.dialFamilyCheckedAt = now
	return p.dialFamilyHasV4, p.dialFamilyHasV6
}

// filterDialFamilies returns the subset of ips whose address family the host
// supports. SAFETY FALLBACK: if detection was inconclusive (neither family
// supported) or nothing matches a supported family, it returns the original
// ips unchanged so a peer is never stranded by over-filtering.
func filterDialFamilies(ips []net.IP, hasV4, hasV6 bool) []net.IP {
	if !hasV4 && !hasV6 {
		// Detection inconclusive — do not filter.
		return ips
	}
	filtered := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		if (ip.To4() != nil && hasV4) || (ip.To4() == nil && hasV6) {
			filtered = append(filtered, ip)
		}
	}
	if len(filtered) == 0 {
		// No record matches a supported family; never strand the peer.
		return ips
	}
	return filtered
}

func (p *PeerGovernor) publishEvent(eventType event.EventType, data any) {
	if p.config.EventBus == nil {
		return
	}
	p.config.EventBus.Publish(eventType, event.NewEvent(eventType, data))
}

func (p *PeerGovernor) publishPendingEvents(events []pendingEvent) {
	for _, evt := range events {
		p.publishEvent(evt.eventType, evt.data)
	}
}

func (p *PeerGovernor) filterPeers(predicate func(*Peer) bool) []*Peer {
	result := make([]*Peer, 0, len(p.peers))
	for _, peer := range p.peers {
		if peer != nil && predicate(peer) {
			result = append(result, peer)
		}
	}
	return result
}

func (p *PeerGovernor) peerIndexByAddress(address string) int {
	normalized := p.normalizeAddress(address)
	for i, peer := range p.peers {
		if peer == nil {
			continue
		}
		// Check both DNS-resolved normalized address and non-resolved normalized
		// original address to handle the case where storage used DNS resolution
		// but lookup uses the original hostname.
		if peer.NormalizedAddress == normalized ||
			p.normalizeAddress(peer.Address) == normalized {
			return i
		}
	}
	return -1
}

// addressHost returns the host portion of a host:port string with IPv6
// addresses normalized to canonical form. Empty on parse failure.
func addressHost(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.String()
	}
	return strings.ToLower(host)
}

// resolveInboundIdentity selects an existing peer entry to attribute an
// inbound arrival to. It must be called with p.mu held.
//
// Only an exact address or normalized-address match reuses an identity.
// A source host alone cannot identify a configured peer because unrelated
// nodes can share a NAT gateway or proxy. An unmatched arrival therefore
// receives a fresh PeerSourceInboundConn entry from the caller.
//
// The second return value is the GroupID when the matched peer is a topology
// peer. Empty when the matched peer is not topology-sourced.
func (p *PeerGovernor) resolveInboundIdentity(
	remoteAddr, normalizedRemoteAddr string,
) (idx int, topologyGroupID string) {
	return p.resolveInboundIdentityRebound(
		remoteAddr, normalizedRemoteAddr, nil,
	)
}

// resolveInboundIdentityRebound is resolveInboundIdentity that also matches a
// topology peer whose configured Address appears in rebound, the names
// topologyNamesResolvingTo found to resolve to the remote address now. It
// must be called with p.mu held.
//
// Precedence, each pass over the whole peer list: an exact match on a
// topology peer, then a rebound topology peer, then an exact match on any
// other peer. A name that converges on another topology peer's address
// cannot take its arrivals, and an inbound-only record left at the address
// before the name moved there cannot keep the topology peer's.
func (p *PeerGovernor) resolveInboundIdentityRebound(
	remoteAddr, normalizedRemoteAddr string,
	rebound map[string]struct{},
) (idx int, topologyGroupID string) {
	fallback := -1
	for i, peer := range p.peers {
		if peer == nil || (peer.Address != remoteAddr &&
			peer.NormalizedAddress != normalizedRemoteAddr) {
			continue
		}
		if p.isTopologyPeer(peer.Source) {
			return i, peer.GroupID
		}
		if fallback == -1 {
			fallback = i
		}
	}
	for i, peer := range p.peers {
		if peer == nil || !p.isTopologyPeer(peer.Source) {
			continue
		}
		if _, ok := rebound[peer.Address]; ok {
			return i, peer.GroupID
		}
	}
	return fallback, ""
}

// topologyNamesResolvingTo returns the Address of each topology peer that is
// configured by DNS name on the remote port and whose name now resolves to the
// remote IP, though its load-time resolution did not match. The match is as
// exact as a static one: same IP and same port. Lookups run concurrently
// under one dialDNSResolveTimeout and never under p.mu. This runs on the
// serial inbound event handler, so it looks nothing up when the remote
// already matches a topology peer exactly, a name whose lookup hung to the
// deadline is skipped until its topologyNegativeDNS entry expires, and a
// governor shutdown ends the lookups.
func (p *PeerGovernor) topologyNamesResolvingTo(
	remoteAddr, normalizedRemoteAddr string,
) map[string]struct{} {
	_, remotePort, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return nil
	}
	type candidate struct{ address, host string }
	var candidates []candidate
	seen := make(map[string]struct{})
	p.mu.Lock()
	for _, peer := range p.peers {
		if peer == nil || !p.isTopologyPeer(peer.Source) {
			continue
		}
		if peer.Address == remoteAddr ||
			peer.NormalizedAddress == normalizedRemoteAddr {
			// An exact topology match takes precedence over any rebound
			// one, so no lookup can change the identity.
			p.mu.Unlock()
			return nil
		}
		host, port, err := net.SplitHostPort(peer.Address)
		if err != nil || port != remotePort {
			continue
		}
		if _, _, isIP := parseIPLiteral(host); isIP {
			continue
		}
		if _, dup := seen[peer.Address]; dup {
			continue
		}
		seen[peer.Address] = struct{}{}
		candidates = append(
			candidates,
			candidate{peer.Address, strings.ToLower(host)},
		)
	}
	parent := p.ctx
	p.mu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	candidates = slices.DeleteFunc(candidates, func(c candidate) bool {
		return p.topologyNegativeDNSCached(c.host)
	})
	if len(candidates) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(parent, dialDNSResolveTimeout)
	defer cancel()
	matches := make([]bool, len(candidates))
	var wg sync.WaitGroup
	for i, c := range candidates {
		wg.Go(func() {
			ips, err := lookupIPAddr(ctx, c.host)
			if err != nil || len(ips) == 0 {
				// Only a lookup that hung to its own deadline is cached: a
				// fast failure costs the handler nothing and may be a record
				// mid-update, and a shutdown says nothing about the name.
				if ctx.Err() != nil && parent.Err() == nil {
					p.recordTopologyNegativeDNS(c.host)
				}
				return
			}
			for _, ip := range ips {
				if connmanager.NormalizePeerAddr(
					net.JoinHostPort(ip.String(), remotePort),
				) == normalizedRemoteAddr {
					matches[i] = true
					return
				}
			}
		})
	}
	wg.Wait()
	var rebound map[string]struct{}
	for i, c := range candidates {
		if matches[i] {
			if rebound == nil {
				rebound = make(map[string]struct{})
			}
			rebound[c.address] = struct{}{}
		}
	}
	return rebound
}

func (p *PeerGovernor) peerIndexByConnId(connId ouroboros.ConnectionId) int {
	for i, peer := range p.peers {
		if peer != nil && peer.Connection != nil &&
			sameConnectionId(peer.Connection.Id, connId) {
			return i
		}
	}
	return -1
}

// sameNetAddr compares addresses by string form, treating nil as equal
// only to nil. ConnectionId.String() panics when either net.Addr field
// is nil, so the addresses are compared individually instead.
func sameNetAddr(a, b net.Addr) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.String() == b.String()
}

func sameConnectionId(a, b ouroboros.ConnectionId) bool {
	return sameNetAddr(a.LocalAddr, b.LocalAddr) &&
		sameNetAddr(a.RemoteAddr, b.RemoteAddr)
}

// SetPeerHotByConnId marks the peer holding connId hot when the governor's
// hot budgets allow it. Starting a chainsync client does not by itself entitle
// a peer to a hot slot: the peer stays in its current state (warm) when
// promotion would exceed TargetNumberOfActivePeers, the peer's per-source
// active quota, or InboundHotQuota (plus the inbound hot eligibility rules).
// Local roots are never held back. The chainsync client keeps running on a
// warm peer; the reconcile loop owns later promotion.
func (p *PeerGovernor) SetPeerHotByConnId(connId ouroboros.ConnectionId) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx == -1 || p.peers[peerIdx] == nil ||
		p.upstreamWithheldLocked(p.peers[peerIdx]) {
		return
	}
	peer := p.peers[peerIdx]
	if peer.State != PeerStateHot && !p.hotBudgetAllowsLocked(peer) {
		peer.LastActivity = time.Now()
		return
	}
	p.recordPeerStateChange(peer.State, PeerStateHot)
	peer.State = PeerStateHot
	peer.LastActivity = time.Now()
	p.updatePeerMetrics()
}

// hotBudgetAllowsLocked reports whether promoting peer to hot keeps the hot
// counts within TargetNumberOfActivePeers, the peer's per-source quota, and
// the inbound hot budget. Inbound peers are budgeted separately from outbound
// selection: they neither consume nor are limited by the outbound active
// target. Must be called with p.mu held.
func (p *PeerGovernor) hotBudgetAllowsLocked(peer *Peer) bool {
	if peer.Source == PeerSourceTopologyLocalRoot {
		return true
	}
	if peer.Source == PeerSourceInboundConn {
		if !p.isInboundEligibleForHot(peer) {
			return false
		}
		inboundHot := 0
		for _, other := range p.peers {
			if other != nil && other.Source == PeerSourceInboundConn &&
				other.State == PeerStateHot {
				inboundHot++
			}
		}
		return inboundHot < p.config.InboundHotQuota
	}
	outboundHot := 0
	categoryHot := 0
	category := p.getSourceCategory(peer.Source)
	for _, other := range p.peers {
		if other == nil || other.State != PeerStateHot ||
			other.Source == PeerSourceInboundConn {
			continue
		}
		outboundHot++
		if p.getSourceCategory(other.Source) == category {
			categoryHot++
		}
	}
	if p.config.TargetNumberOfActivePeers > 0 &&
		outboundHot >= p.config.TargetNumberOfActivePeers {
		return false
	}
	quota := 0
	switch category {
	case "gossip":
		quota = p.config.ActivePeersGossipQuota
	case "ledger":
		quota = p.config.ActivePeersLedgerQuota
	case "topology":
		quota = p.config.ActivePeersTopologyQuota
	}
	return quota <= 0 || categoryHot < quota
}

// RecordServedActivityByConnId records that the peer holding connId is
// consuming from this node (chainsync or blockfetch server requests, keepalive
// pings). It refreshes only LastServedActivity, which the inbound idle-prune
// decision reads; LastActivity, which drives outbound hot and churn decisions,
// is untouched. Callers on a per-message path should throttle: this takes the
// governor lock and scans the peer list.
func (p *PeerGovernor) RecordServedActivityByConnId(
	connId ouroboros.ConnectionId,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if idx := p.peerIndexByConnId(connId); idx != -1 &&
		p.peers[idx] != nil {
		p.peers[idx].LastServedActivity = time.Now()
	}
}

func (p *PeerGovernor) TouchPeerByConnId(connId ouroboros.ConnectionId) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		p.peers[peerIdx].LastActivity = time.Now()
	}
}

// peerSharingCorroborationIdentity is the single independence group shared by
// all peers learned through peer sharing.
const peerSharingCorroborationIdentity = "peer-sharing"

// CorroborationIdentityByConnId returns the independence group of the peer
// holding connId for Genesis corroboration, or "" when no tracked peer holds
// it.
//
// With configured control groups only their trusted endpoints are witnesses.
// Otherwise a peer discovered through the ledger or a peer snapshot uses its
// control identity. An outbound peer from the operator's own topology, or a
// ledger or snapshot relay whose control identity is missing or ambiguous
// because several pools list the same endpoint, falls back to the address group (/24, /64 or hostname) of the address its connection uses. A
// node syncing from genesis has few or no usable control identities, so
// refusing those peers would leave it unable to corroborate anything and
// chain selection would never start. All peer-sharing peers form one group.
// Unmatched inbound connections stay unidentified. The address group is a lower bound on independence, never the
// topology GroupID: a valency group can list several operators' relays.
func (p *PeerGovernor) CorroborationIdentityByConnId(
	connId ouroboros.ConnectionId,
) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx == -1 {
		return ""
	}
	peer := p.peers[peerIdx]
	if len(p.config.ControlGroups) > 0 {
		return p.configuredCorroborationIdentityLocked(peer)
	}
	if peer.CorroborationIdentity != "" {
		return peer.CorroborationIdentity
	}
	switch peer.Source {
	case PeerSourceP2PGossip:
		// Remote parties choose the addresses they share, so every
		// peer-sharing peer counts as one group: they can corroborate an
		// identified peer but never each other.
		return peerSharingCorroborationIdentity
	case PeerSourceP2PLedger,
		PeerSourceTopologyLocalRoot,
		PeerSourceTopologyPublicRoot,
		PeerSourceTopologyBootstrapPeer:
	default:
		return ""
	}
	if connId.RemoteAddr != nil {
		return addressGroup(connId.RemoteAddr.String())
	}
	return peerAddressGroup(peer)
}

func (p *PeerGovernor) IsChainSelectionEligible(
	connId ouroboros.ConnectionId,
) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx == -1 || p.peers[peerIdx] == nil {
		return false
	}
	return chainSelectionState(
		p.bootstrapExited,
		p.peers[peerIdx].Source,
		p.selectionConnLocked(p.peers[peerIdx]),
	).eligible
}

// IsConfiguredRootConnection reports whether connId is a live client
// connection to an operator-configured local or public root. Roots are the
// operator's known honest network, so chainsync client slots favor them over
// discovered peers.
func (p *PeerGovernor) IsConfiguredRootConnection(
	connId ouroboros.ConnectionId,
) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx == -1 || p.peers[peerIdx] == nil {
		return false
	}
	peer := p.peers[peerIdx]
	return (peer.Source == PeerSourceTopologyLocalRoot ||
		peer.Source == PeerSourceTopologyPublicRoot) &&
		chainSelectionEligible(peer.Source, p.selectionConnLocked(peer))
}

// IsLocalRootConnection reports whether connId belongs to a peer configured
// as a local root in the topology.
func (p *PeerGovernor) IsLocalRootConnection(
	connId ouroboros.ConnectionId,
) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx == -1 || p.peers[peerIdx] == nil {
		return false
	}
	return p.peers[peerIdx].Source == PeerSourceTopologyLocalRoot
}

// IsLocalRootAddr reports whether addr's IP is one of the addresses the
// configured local roots resolve to. The port is ignored because an inbound
// connection arrives from an ephemeral source port. Only the exact IP
// matches, so other hosts in the same IPv6 /64 are not local roots. It reads
// the set kept by refreshLocalRootAddrs and never performs a lookup or takes
// p.mu, so it is safe on the accept path.
func (p *PeerGovernor) IsLocalRootAddr(addr net.Addr) bool {
	var ip net.IP
	switch a := addr.(type) {
	case *net.TCPAddr:
		ip = a.IP
	case *net.UDPAddr:
		ip = a.IP
	default:
		return false
	}
	key, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	set := p.localRootAddrs.Load()
	if set == nil {
		return false
	}
	_, found := (*set)[key.Unmap()]
	return found
}

// localRootAddrKey converts an IP literal to the set key, dropping any zone.
func localRootAddrKey(host string) (netip.Addr, bool) {
	ip, _, ok := parseIPLiteral(host)
	if !ok {
		return netip.Addr{}, false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

// refreshLocalRootAddrs rebuilds the set of addresses that local roots
// resolve to. Every record of a hostname is kept, not only the first. A host
// whose lookup fails keeps its previously resolved addresses, and a host that
// is no longer configured is dropped. Lookups run outside p.mu.
func (p *PeerGovernor) refreshLocalRootAddrs(ctx context.Context) {
	hosts := make(map[string]struct{})
	p.mu.Lock()
	for _, peer := range p.peers {
		if peer == nil || peer.Source != PeerSourceTopologyLocalRoot {
			continue
		}
		for _, ap := range peer.localRootAccessPoints {
			if host, port, err := net.SplitHostPort(ap.address); err == nil &&
				port != multiHostPort {
				hosts[host] = struct{}{}
			}
		}
		if host, _, err := net.SplitHostPort(peer.NormalizedAddress); err == nil {
			hosts[host] = struct{}{}
		}
	}
	p.mu.Unlock()

	p.localRootRefreshMu.Lock()
	defer p.localRootRefreshMu.Unlock()
	next := make(map[string][]netip.Addr, len(hosts))
	set := make(map[netip.Addr]struct{})
	for host := range hosts {
		var addrs []netip.Addr
		if key, ok := localRootAddrKey(host); ok {
			addrs = []netip.Addr{key}
		} else {
			lookupCtx, cancel := context.WithTimeout(ctx, dialDNSResolveTimeout)
			ips, err := lookupIPAddr(lookupCtx, host)
			cancel()
			if err != nil || len(ips) == 0 {
				addrs = p.localRootHostAddrs[host]
			} else {
				for _, ip := range ips {
					if key, ok := netip.AddrFromSlice(ip); ok {
						addrs = append(addrs, key.Unmap())
					}
				}
			}
		}
		next[host] = addrs
		for _, key := range addrs {
			set[key] = struct{}{}
		}
	}
	p.localRootHostAddrs = next
	p.localRootAddrs.Store(&set)
}

// withholdDeniedUpstreamLocked keeps the peer's new inbound connection open
// but out of chain selection while the peer is denied or demoted. A denial on
// a stable identity (a diverged topology peer reconnecting from a new source
// port) is a verdict on the peer as an upstream; closing the connection would
// also cut off a full-duplex peer that only consumes from this node. Must be
// called with p.mu held.
func (p *PeerGovernor) withholdDeniedUpstreamLocked(peer *Peer) {
	if peer == nil || peer.Connection == nil ||
		peer.Source == PeerSourceInboundConn {
		return
	}
	peer.Connection.UpstreamWithheld = p.upstreamWithheldLocked(peer)
}

// upstreamWithheldLocked reports whether peer's open connection is denied
// for upstream use right now, by a denial or a chainsync demotion. Eligibility
// follows the live state even before syncUpstreamWithholdLocked updates the
// stored transition flag. Must be called with p.mu held.
func (p *PeerGovernor) upstreamWithheldLocked(peer *Peer) bool {
	return peer != nil && peer.Connection != nil &&
		(p.isPeerDeniedLocked(peer) || chainsyncDemoted(peer, time.Now()))
}

func chainsyncDemoted(peer *Peer, now time.Time) bool {
	return now.Before(peer.ChainsyncDemotedUntil)
}

// demotionRelease is a pending end of one peer's chainsync demotion.
type demotionRelease struct {
	timer *time.Timer
}

// scheduleDemotionReleaseLocked releases peer's withheld connection once its
// demotion ends, d from now; the periodic reconcile would do it minutes
// later. It replaces any release already pending for peer. Must be called
// with p.mu held so the callback cannot run before the timer is set.
func (p *PeerGovernor) scheduleDemotionReleaseLocked(
	peer *Peer,
	d time.Duration,
) {
	if pending := p.demotionReleases[peer]; pending != nil {
		pending.timer.Stop()
	}
	if p.demotionReleases == nil {
		p.demotionReleases = make(map[*Peer]*demotionRelease)
	}
	release := &demotionRelease{}
	p.demotionReleases[peer] = release
	release.timer = time.AfterFunc(d, func() {
		p.endChainsyncDemotion(peer, release)
	})
}

// endChainsyncDemotion re-syncs upstream withholds when release is still the
// peer's pending release. Stop drops every pending release, so a callback
// that fires after Stop, or races it, changes nothing.
func (p *PeerGovernor) endChainsyncDemotion(
	peer *Peer,
	release *demotionRelease,
) {
	p.mu.Lock()
	if p.demotionReleases[peer] != release {
		p.mu.Unlock()
		return
	}
	delete(p.demotionReleases, peer)
	events := p.syncUpstreamWithholdLocked(nil)
	p.mu.Unlock()
	p.publishPendingEvents(events)
}

// stopDemotionReleasesLocked cancels every pending demotion release. Must be
// called with p.mu held.
func (p *PeerGovernor) stopDemotionReleasesLocked() {
	for _, release := range p.demotionReleases {
		release.timer.Stop()
	}
	p.demotionReleases = nil
}

// scheduleActiveDemotionReleasesLocked schedules the release of every
// demotion that outlived a Stop. Must be called with p.mu held.
func (p *PeerGovernor) scheduleActiveDemotionReleasesLocked() {
	now := time.Now()
	for _, peer := range p.peers {
		if peer != nil && chainsyncDemoted(peer, now) {
			p.scheduleDemotionReleaseLocked(
				peer,
				peer.ChainsyncDemotedUntil.Sub(now),
			)
		}
	}
}

// usableClientLocked reports whether peer has a client-capable connection
// that may serve as an upstream. Must be called with p.mu held.
func (p *PeerGovernor) usableClientLocked(peer *Peer) bool {
	return peer.hasClientConnection() && !p.upstreamWithheldLocked(peer)
}

// selectionConnLocked returns peer's connection with the withhold resolved
// against the current denial state, for chain selection decisions. Must be
// called with p.mu held.
func (p *PeerGovernor) selectionConnLocked(peer *Peer) *PeerConnection {
	if peer == nil || peer.Connection == nil {
		return nil
	}
	conn := *peer.Connection
	conn.UpstreamWithheld = p.upstreamWithheldLocked(peer)
	return &conn
}

// syncUpstreamWithholdLocked aligns each open connection's withhold with the
// current denial and demotion state and appends the resulting chain selection
// events. A denial or demotion that starts or ends while a connection is open
// changes whether that connection may feed chainsync. Must be called with p.mu
// held.
func (p *PeerGovernor) syncUpstreamWithholdLocked(
	events []pendingEvent,
) []pendingEvent {
	for _, peer := range p.peers {
		if peer == nil || peer.Connection == nil ||
			peer.Source == PeerSourceInboundConn {
			continue
		}
		withheld := p.upstreamWithheldLocked(peer)
		if withheld == peer.Connection.UpstreamWithheld {
			continue
		}
		oldConn := clonePeerConnection(peer.Connection)
		peer.Connection.UpstreamWithheld = withheld
		events = p.appendChainSelectionEventsLocked(
			events,
			p.bootstrapExited,
			peer.Source,
			oldConn,
			peer,
		)
	}
	return events
}

func clonePeerConnection(conn *PeerConnection) *PeerConnection {
	if conn == nil {
		return nil
	}
	connCopy := *conn
	return &connCopy
}

func chainSelectionEligible(source PeerSource, conn *PeerConnection) bool {
	if conn == nil || !conn.IsClient || conn.UpstreamWithheld {
		return false
	}
	// A peer whose only record comes from an unsolicited inbound
	// connection is not a trusted source of chain truth. Topology and
	// P2P-discovered peers keep their source even when they happen to
	// dial us first, so they stay eligible on full-duplex inbound.
	return source != PeerSourceInboundConn
}

func chainSelectionPriority(source PeerSource) int {
	switch source {
	case PeerSourceTopologyLocalRoot:
		return 50
	case PeerSourceTopologyBootstrapPeer:
		return 40
	case PeerSourceTopologyPublicRoot:
		return 30
	case PeerSourceP2PGossip:
		return 20
	case PeerSourceP2PLedger:
		return 10
	default:
		return 0
	}
}

type chainSelectionPeerState struct {
	connId   ouroboros.ConnectionId
	eligible bool
	priority int
	ok       bool
}

func chainSelectionState(
	bootstrapExited bool,
	source PeerSource,
	conn *PeerConnection,
) chainSelectionPeerState {
	if conn == nil {
		return chainSelectionPeerState{}
	}
	eligible := chainSelectionEligible(source, conn)
	priority := chainSelectionPriority(source)
	if source == PeerSourceTopologyBootstrapPeer && bootstrapExited {
		// Bootstrap peers remain eligible as a fallback ingress source after
		// bootstrap exit. Lowering priority lets ledger/gossip/topology peers
		// win same-tip transport selection without stranding ChainSync when no
		// replacement peer is actually usable yet.
		priority = 0
	}
	return chainSelectionPeerState{
		connId:   conn.Id,
		eligible: eligible,
		priority: priority,
		ok:       true,
	}
}

// appendAttachSelectionEventsLocked is appendChainSelectionEventsLocked for a
// connection just attached to peer. When oldConn is a record under the same
// ConnectionId, the connection it describes has already left the connection
// manager, and the node removed its chain selector state before the new
// connection could register under that id. The selector holds nothing to
// diff against, so the full state is restated.
func (p *PeerGovernor) appendAttachSelectionEventsLocked(
	events []pendingEvent,
	oldBootstrapExited bool,
	oldSource PeerSource,
	oldConn *PeerConnection,
	peer *Peer,
) []pendingEvent {
	if oldConn != nil && peer != nil && peer.Connection != nil &&
		sameConnectionId(oldConn.Id, peer.Connection.Id) {
		oldConn = nil
	}
	return p.appendChainSelectionEventsLocked(
		events, oldBootstrapExited, oldSource, oldConn, peer,
	)
}

func (p *PeerGovernor) appendChainSelectionEventsLocked(
	events []pendingEvent,
	oldBootstrapExited bool,
	oldSource PeerSource,
	oldConn *PeerConnection,
	peer *Peer,
) []pendingEvent {
	oldState := chainSelectionState(oldBootstrapExited, oldSource, oldConn)
	newState := chainSelectionPeerState{}
	if peer != nil {
		newState = chainSelectionState(
			p.bootstrapExited,
			peer.Source,
			peer.Connection,
		)
	}
	if oldState.ok && newState.ok &&
		sameConnectionId(oldState.connId, newState.connId) {
		if oldState.eligible != newState.eligible {
			events = append(events, pendingEvent{
				PeerEligibilityChangedEventType,
				PeerEligibilityChangedEvent{
					ConnectionId: newState.connId,
					Eligible:     newState.eligible,
				},
			})
		}
		if oldState.priority != newState.priority {
			events = append(events, pendingEvent{
				PeerPriorityChangedEventType,
				PeerPriorityChangedEvent{
					ConnectionId: newState.connId,
					Priority:     newState.priority,
				},
			})
		}
		return events
	}
	if oldState.ok {
		if oldState.eligible {
			events = append(events, pendingEvent{
				PeerEligibilityChangedEventType,
				PeerEligibilityChangedEvent{
					ConnectionId: oldState.connId,
					Eligible:     false,
				},
			})
		}
		if oldState.priority != 0 {
			events = append(events, pendingEvent{
				PeerPriorityChangedEventType,
				PeerPriorityChangedEvent{
					ConnectionId: oldState.connId,
					Priority:     0,
				},
			})
		}
	}
	if newState.ok {
		if !sameConnectionId(oldState.connId, newState.connId) ||
			oldState.eligible != newState.eligible {
			events = append(events, pendingEvent{
				PeerEligibilityChangedEventType,
				PeerEligibilityChangedEvent{
					ConnectionId: newState.connId,
					Eligible:     newState.eligible,
				},
			})
		}
		if newState.priority != 0 &&
			(!sameConnectionId(oldState.connId, newState.connId) ||
				oldState.priority != newState.priority) {
			events = append(events, pendingEvent{
				PeerPriorityChangedEventType,
				PeerPriorityChangedEvent{
					ConnectionId: newState.connId,
					Priority:     newState.priority,
				},
			})
		}
	}
	return events
}

func (p *PeerGovernor) UpdatePeerBlockFetchObservation(
	connId ouroboros.ConnectionId,
	latencyMs float64,
	success bool,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		p.peers[peerIdx].UpdateBlockFetchObservation(latencyMs, success)
	}
}

func (p *PeerGovernor) UpdatePeerConnectionStability(
	connId ouroboros.ConnectionId,
	stability float64,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		p.peers[peerIdx].UpdateConnectionStability(stability)
	}
}

func (p *PeerGovernor) UpdatePeerChainSyncObservation(
	connId ouroboros.ConnectionId,
	headerRate float64,
	tipDelta int64,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	peerIdx := p.peerIndexByConnId(connId)
	if peerIdx != -1 && p.peers[peerIdx] != nil {
		p.peers[peerIdx].UpdateChainSyncObservation(headerRate, tipDelta)
	}
}
