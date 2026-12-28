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
	"log/slog"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/topology"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	defaultReconcileInterval            = 5 * time.Minute
	defaultMaxReconnectFailureThreshold = 3
	defaultMinHotPeers                  = 10
	defaultInactivityTimeout            = 10 * time.Minute
	defaultTestCooldown                 = 5 * time.Minute
	defaultDenyDuration                 = 30 * time.Minute
	// defaultNetworkMismatchDenyDuration bounds how long a peer proven to be
	// on a different Cardano network stays denied. Deliberately much longer
	// than defaultDenyDuration, since a network-magic mismatch is a much
	// stronger signal than an ordinary dial failure, but still bounded rather
	// than held for the rest of the process's life: an operator who fixes a
	// misconfigured relay, or an address later reassigned to a
	// correct-network operator, should eventually become reachable again
	// without requiring a restart, and a long-lived node should not retain
	// this map forever.
	defaultNetworkMismatchDenyDuration = 24 * time.Hour
	defaultLedgerPeerRefreshInterval   = 1 * time.Hour
	defaultLedgerPeerTarget            = 20

	// When the node is critically short of connected upstreams, ledger-peer
	// discovery ignores the normal (hourly) refresh interval and replenishes
	// on this much shorter emergency cadence, and a dedicated ticker checks
	// for that condition far more often than the 5-minute reconcile. Together
	// they ensure a collapsed peer pool recovers in seconds rather than
	// wedging the node while the ledger still lists plenty of relays.
	defaultEmergencyLedgerPeerRefreshInterval = 30 * time.Second
	defaultEmergencyDiscoveryCheckInterval    = 30 * time.Second

	// emergencyLedgerRefreshBackoffFactor escalates the emergency refresh
	// interval once starvation stops being transient. The emergency cadence
	// exists to recover a collapsed peer pool in seconds; a node that is
	// still short of upstreams after many rounds is not going to be rescued
	// by a faster cadence, and re-running discovery every base interval for
	// hours re-walks the whole relay set each time. The escalated interval
	// is capped at LedgerPeerRefreshInterval, so an urgent node never
	// discovers less often than a healthy one.
	emergencyLedgerRefreshBackoffFactor = 2

	// Default peer targets match cardano-node config.json defaults.
	defaultTargetNumberOfKnownPeers       = 150
	defaultTargetNumberOfEstablishedPeers = 50
	defaultTargetNumberOfActivePeers      = 20
	defaultTargetNumberOfRootPeers        = 60

	// Default per-source quotas for active peers.
	// Each quota is a ceiling, not a reservation. Set equal to
	// TargetNumberOfActivePeers so no single source is artificially
	// constrained — the global target still caps the total.
	defaultActivePeersTopologyQuota = 20
	defaultActivePeersGossipQuota   = 20
	defaultActivePeersLedgerQuota   = 20

	// Default churn configuration
	defaultGossipChurnInterval     = 5 * time.Minute
	defaultGossipChurnPercent      = 0.20 // 20%
	defaultPublicRootChurnInterval = 30 * time.Minute
	defaultPublicRootChurnPercent  = 0.20 // 20%
	defaultMinScoreThreshold       = 0.3

	// Default inbound peer validation configuration
	defaultInboundHotScoreThreshold = 0.6 // Higher threshold for inbound peers
	defaultInboundMinTenure         = 10 * time.Minute
	// cardano-node has no separate inbound warm or hot target: inbound peers
	// are bounded by its accepted-connections soft limit
	// (defaultAcceptedConnectionsLimit), which both defaults use. The
	// connection manager's MaxInboundConns still applies.
	defaultInboundWarmTarget       = 384
	defaultInboundHotQuota         = 384
	defaultInboundPruneAfter       = 15 * time.Minute
	defaultInboundDuplexOnlyForHot = false
	defaultInboundCooldown         = 5 * time.Minute
	// defaultInboundProvisionalWindow is the grace period during which a
	// freshly-arrived inbound peer is not counted toward the inbound
	// warm/hot budgets. It filters half-opens and scanner traffic
	// without hiding real peers. Chosen to sit above typical TCP RTT
	// noise but well below the Prometheus scrape cadence, so short-lived
	// connections do not cause visible metric oscillation.
	defaultInboundProvisionalWindow = 3 * time.Second

	// Default bootstrap exit configuration
	defaultMinLedgerPeersForExit                = 5
	defaultSyncProgressForExit                  = 0.95 // 95%
	defaultBootstrapRecoveryCooldown            = 2 * time.Minute
	defaultBootstrapPromotionMinDiversityGroups = 2
)

const (
	initialReconnectDelay       = 1 * time.Second
	maxReconnectDelay           = 128 * time.Second
	reconnectBackoffFactor      = 2
	inboundCheckDelay           = 30 * time.Second
	minStableConnectionDuration = 30 * time.Second
	// criticalHotPeerThreshold is the hot-peer low-water mark below which the
	// short-lived-connection reconnect backoff is capped at
	// emergencyReconnectDelay instead of escalating toward maxReconnectDelay.
	// The escalating backoff exists to avoid ephemeral-port exhaustion from
	// rapid reconnect cycles to an unstable peer, but when the hot pool is this
	// small the greater risk is losing the last upstreams entirely: on a network
	// of few, flaky relays (e.g. the Leios prototype) every connection is
	// short-lived, so escalating backoff locks every known peer out for minutes
	// and the pool collapses to one stalled upstream. Below this threshold we
	// prioritize replenishment over port conservation.
	criticalHotPeerThreshold = 2
	// emergencyReconnectDelay is the capped reconnect delay used when hot peers
	// are at or below criticalHotPeerThreshold: frequent enough to replenish the
	// pool within seconds, slow enough (a handful of reconnects per minute per
	// peer) to avoid port exhaustion.
	emergencyReconnectDelay = 5 * time.Second
	// chainsyncDemotionReconnectDelay, jittered by up to
	// chainsyncDemotionJitter either way, is how long a peer closed for a
	// chainsync demotion (IsChainsyncDemotionReason) stays demoted: it
	// is not redialed, and a connection it opens is withheld from chain
	// selection. The reference re-promotes a peer after a ChainSync error no
	// sooner (repromoteErrorDelay in ouroboros-network's Diffusion/Policies.hs,
	// jittered by two seconds in its governor). A reconnected peer starts with
	// a full patience bucket and nothing remembered by chain selection, so
	// without the delay one fork header pins the Limit on Eagerness again. It
	// holds even when hot peers are critically low: alternates are dialed
	// immediately instead.
	chainsyncDemotionReconnectDelay = 10 * time.Second
	chainsyncDemotionJitter         = 2 * time.Second
	// dialDNSResolveTimeout bounds peer hostname resolution. It is intentionally
	// shorter than connmanager's 10s dial timeout so a hung or slow resolver
	// cannot wedge peer admission or the outbound-dial loop; dial attempts fall
	// back to the unresolved address on timeout.
	dialDNSResolveTimeout = 5 * time.Second
	// dialFamilyCacheTTL limits how long local address-family detection can
	// remain stale after interface or routing changes while avoiding a
	// per-dial interface scan.
	dialFamilyCacheTTL = 1 * time.Minute
	// negativeDNSCacheTTL bounds how long a failed ledger-relay resolution
	// suppresses further lookups for the same hostname. Ledger discovery
	// re-offers the full relay set every round, and a pool that published a
	// dead hostname usually keeps publishing it, so without this every dead
	// entry is re-resolved on every round forever. The TTL keeps a hostname
	// that starts resolving from being pinned as dead. The inbound topology
	// re-resolution cache uses the same TTL for a lookup that hit its
	// deadline.
	negativeDNSCacheTTL = 15 * time.Minute
	// negativeDNSCacheMaxEntries bounds the negative cache. Relay hostnames
	// come from on-chain pool registrations and are untrusted input, so the
	// cache must not be able to grow without limit.
	negativeDNSCacheMaxEntries = 1024
)

// Peer source priority values for removal decisions.
// Higher values = higher priority (less likely to be removed).
const (
	peerPriorityTopology = 100 // Topology peers - highest priority, never removed
	peerPriorityGossip   = 50  // Gossip peers - medium-high priority
	peerPriorityLedger   = 30  // Ledger peers - medium priority
	peerPriorityInbound  = 20  // Inbound peers - lower priority
	peerPriorityUnknown  = 10  // Unknown - lowest priority
)

type PeerGovernor struct {
	// localRootAddrs is the set of IPs the configured local roots resolve
	// to, read lock-free by IsLocalRootAddr.
	localRootAddrs atomic.Pointer[map[netip.Addr]struct{}]
	// localRootRefreshMu serializes refreshLocalRootAddrs and guards
	// localRootHostAddrs, the last resolved addresses per host.
	localRootRefreshMu sync.Mutex
	localRootHostAddrs map[string][]netip.Addr
	// demotionReleases holds each peer's pending demotion release.
	demotionReleases        map[*Peer]*demotionRelease
	metrics                 *peerGovernorMetrics
	reconcileTicker         *time.Ticker
	gossipChurnTicker       *time.Ticker
	publicRootChurnTicker   *time.Ticker
	stopCh                  chan struct{}
	ctx                     context.Context      // Context for cancellation
	cancel                  context.CancelFunc   // Cancels the context owned by Start
	denyList                map[string]time.Time // address -> expiry time
	inboundFlapHistory      map[string]inboundFlapRecord
	inboundHostChurn        map[string]inboundHostChurnRecord
	networkMismatchDenyList map[string]time.Time // address -> expiry time (network-magic mismatch)
	peers                   []*Peer
	config                  PeerGovernorConfig
	lastLedgerPeerRefresh   atomic.Int64 // UnixNano timestamp of last ledger peer discovery
	// differentChainDenyList holds endpoints of peers proven to be on a
	// chain with a different Byron genesis (address -> expiry time). It is
	// separate from networkMismatchDenyList because topology peers are exempt
	// from it, but not from a network-magic denial.
	differentChainDenyList map[string]time.Time
	// ledgerKnownAddrs maps a retained peer's own normalizeAddress(peer.Address)
	// key to the normalized, pre-DNS form of the ledger-relay candidate
	// (lowercased hostname or normalized IP, not the verbatim candidate
	// string) it was most recently matched against. Keyed by the peer's own
	// identity so counting
	// (countLedgerPeersLocked) and peer-retention pruning
	// (pruneLedgerKnownAddrsLocked) are self-consistent regardless of whether
	// a peer's Address happens to be a hostname or an IP literal; the value
	// is what lets reconcileLedgerKnownAddrs compare against a fresh on-chain
	// candidate list without re-resolving every peer.
	ledgerKnownAddrs map[string]string
	// peerSnapshotRelays holds the relays of the last loaded peer snapshot.
	// Below UseLedgerAfterSlot the ledger provider cannot answer, so urgent
	// discovery refills from these instead. Guarded by mu.
	peerSnapshotRelays []PoolRelay
	// snapshotRefreshPending is set when a completed discovery round
	// refilled from the peer snapshot. The first round above
	// UseLedgerAfterSlot clears it along with the refresh timestamp and the
	// emergency backoff, so snapshot rounds never delay the first query
	// against the live ledger.
	snapshotRefreshPending atomic.Bool
	// emergencyRefreshRounds counts consecutive emergency ledger-discovery
	// rounds since the node last had enough upstreams. It drives the
	// escalating emergency refresh interval and resets on recovery.
	emergencyRefreshRounds atomic.Uint32
	// ledgerDiscoveryInFlight holds the generation of the discovery currently
	// querying or processing ledger relays. Zero means idle. A generation keeps
	// deferred release ownership explicit across cancellation and panic paths.
	ledgerDiscoveryInFlight   atomic.Uint64
	ledgerDiscoveryGeneration atomic.Uint64
	// negativeDNS caches ledger relay hostnames that failed to resolve,
	// keyed by lowercased hostname, valued by cache expiry. Guarded by
	// negativeDNSMu rather than mu: resolution happens outside the peer
	// lock, and must stay that way.
	negativeDNSMu sync.Mutex
	negativeDNS   map[string]time.Time
	// topologyNegativeDNS caches topology peer hostnames whose inbound
	// re-resolution hit its deadline, keyed and guarded like negativeDNS.
	// It is separate so that a failure on either path does not suppress
	// lookups on the other.
	topologyNegativeDNS map[string]time.Time
	bootstrapExited     bool      // Whether bootstrap peers have been exited
	lastBootstrapExit   time.Time // Timestamp of most recent bootstrap exit
	inboundPruned       int       // cumulative inbound prunes since start
	// lastEligibleUpstreamSkipLogged edge-triggers the gossip-churn log
	// that fires when the node is down to its last eligible upstream. The
	// condition persists across churn intervals, so the INFO line is
	// emitted only on entry (rising edge) to avoid indefinite log spam.
	// Guarded by mu.
	lastEligibleUpstreamSkipLogged bool
	// Local address-family capability, detected periodically and consulted by
	// resolveDialAddress to avoid dialing an unreachable family (e.g. an IPv6
	// record on a v4-only host).
	dialFamilyMu        sync.RWMutex
	dialFamilyHasV4     bool
	dialFamilyHasV6     bool
	dialFamilyCheckedAt time.Time
	inboundConnSubId    event.EventSubscriberId
	connClosedSubId     event.EventSubscriberId
	mu                  sync.Mutex

	// wg tracks every background goroutine Start spawns, so Stop can
	// actually wait for all of them to exit before returning instead of
	// merely signaling them to stop. This matters beyond a clean process
	// shutdown (where a leaked goroutine is harmless, since the process
	// exits moments later): the live database restore/truncate path
	// quiesces and then closes/reopens the node's *database.Database and
	// *ledger.LedgerState while the process keeps running, and these
	// goroutines read SyncProgressProvider/LedgerPeerProvider, both
	// backed by that same soon-to-be-closed state. Without waiting here,
	// a goroutine still in flight when Stop returns can dereference the
	// old, closed state after reinitialization has already replaced it.
	wg sync.WaitGroup
}

type PeerGovernorConfig struct {
	// ControlGroups contains trusted relay operator declarations, separate from
	// topology valencies and ledger stake. Nil supplies no additional identities.
	ControlGroups []topology.PeerControlGroup

	PromRegistry prometheus.Registerer
	Logger       *slog.Logger
	EventBus     *event.EventBus
	ConnManager  *connmanager.ConnectionManager
	// RemoteSessions reports which protocol sessions remotes run against this
	// node. Nil reports none, so the connection usage metrics count no
	// follower and no transaction source.
	RemoteSessions               RemoteSessionProvider
	PeerRequestFunc              func(peer *Peer) []string
	PeerTestFunc                 func(address string) error // Custom peer test function
	ReconcileInterval            time.Duration
	MaxReconnectFailureThreshold int
	MinHotPeers                  int
	InactivityTimeout            time.Duration
	TestCooldown                 time.Duration // Min time between suitability tests
	DenyDuration                 time.Duration // How long to deny failed peers
	// NetworkMismatchDenyDuration bounds how long a peer proven to be on a
	// different Cardano network, or on a chain with a different Byron
	// genesis, stays denied (0 = default 24h). Deliberately
	// much longer than DenyDuration but still bounded, rather than held for
	// the rest of the process's life.
	NetworkMismatchDenyDuration time.Duration
	DisableOutbound             bool

	// Ledger peer discovery configuration
	LedgerPeerProvider        LedgerPeerProvider // Provider for ledger peer information
	UseLedgerAfterSlot        int64              // Slot after which to enable ledger peers (-1 = disabled)
	LedgerPeerRefreshInterval time.Duration      // How often to refresh ledger peers
	LedgerPeerTarget          int                // Negative disables ledger discovery, 0 uses defaultLedgerPeerTarget, positive uses that target
	// Emergency ledger-peer discovery configuration
	EmergencyLedgerPeerRefreshInterval time.Duration // Urgent ledger refresh cadence (0 = default 30s)
	EmergencyDiscoveryCheckInterval    time.Duration // Urgent condition check cadence (0 = default 30s)

	// Peer targets (0 = use default, -1 = unlimited)
	// These are goals the system works toward, not hard limits.
	TargetNumberOfKnownPeers       int // Target count of known (cold, warm, and hot) peers
	TargetNumberOfEstablishedPeers int // Target count of established (warm and hot) outbound peers; topology peers count, inbound peers do not
	TargetNumberOfActivePeers      int // Target count of active (hot) peers
	TargetNumberOfRootPeers        int // Target count of root peers from topology

	// Per-source quotas within TargetNumberOfActivePeers
	// These specify how active peer slots are distributed by source.
	// Sum should not exceed TargetNumberOfActivePeers.
	ActivePeersTopologyQuota int // Active peer slots for topology sources (local + public roots)
	ActivePeersGossipQuota   int // Active peer slots for gossip sources
	ActivePeersLedgerQuota   int // Active peer slots for ledger sources

	// Scoring configuration
	EMAAlpha float64 // EMA smoothing factor for scoring metrics (0 = use default 0.2)

	// Churn configuration
	// Gossip churn is aggressive - demotes to cold (closes connection)
	GossipChurnInterval time.Duration // How often to churn gossip peers (0 = default 5min)
	GossipChurnPercent  float64       // Fraction of hot gossip peers to churn (0 = default 0.20)

	// Public root churn is conservative - demotes to warm (keeps connection)
	PublicRootChurnInterval time.Duration // How often to churn public roots (0 = default 30min)
	PublicRootChurnPercent  float64       // Fraction of hot public roots to churn (0 = default 0.20)

	// Score threshold below which peers are always churned
	MinScoreThreshold float64 // Minimum acceptable score (0 = default 0.3)

	// Inbound peer validation configuration
	// Inbound peers require higher scores and minimum tenure before hot promotion
	// Inbound budget interaction policy (phase 1):
	// - InboundWarmTarget/InboundHotQuota are explicit operator-configured
	//   budget signals surfaced in status/metrics.
	// - They do not spill over into topology/gossip/ledger quotas.
	// - Active enforcement tied to these budgets is deferred to later
	//   phases; this phase focuses on configuration and
	//   observability surfaces only.
	InboundWarmTarget        int           // Warm inbound budget (0 = default 384)
	InboundHotQuota          int           // Hot inbound budget (0 = default 384)
	InboundHotScoreThreshold float64       // Min score for inbound hot (0 = default 0.6)
	InboundMinTenure         time.Duration // Min time as warm before hot (0 = default 10min)
	InboundPruneAfter        time.Duration // Future prune grace (0 = default 15min)
	InboundDuplexOnlyForHot  bool          // Future duplex policy (default false)
	InboundCooldown          time.Duration // Future cooldown between churn actions (0 = default 5min)
	// InboundProvisionalWindow is the grace duration a fresh inbound
	// peer is excluded from InboundWarm/InboundHot budget counts, so a
	// burst of half-open connects cannot inflate observed usage.
	// 0 selects defaultInboundProvisionalWindow; set to a negative
	// value to disable the filter entirely.
	InboundProvisionalWindow time.Duration

	// Bootstrap peer exit configuration
	// Bootstrap peers are used during initial sync but should be exited once
	// the node has established sufficient ledger peers or reached sync progress.
	MinLedgerPeersForExit     int                  // Min ledger peers to exit bootstrap (0 = default 5)
	SyncProgressForExit       float64              // Sync progress threshold to exit (0 = default 0.95)
	AutoBootstrapRecovery     *bool                // Re-enable bootstrap if hot peers drop too low (nil = default true)
	BootstrapRecoveryCooldown time.Duration        // Minimum time to wait after bootstrap exit before recovery
	SyncProgressProvider      SyncProgressProvider // Provider for current sync progress

	// Bootstrap promotion configuration
	// While bootstrap is active, prefer historical topology peers and
	// diversify hot promotion across multiple peer groups.
	BootstrapPromotionEnabled            *bool // nil = default true
	BootstrapPromotionMinDiversityGroups int   // 0 = default 2
}

// pendingEvent holds an event to publish after releasing locks.
type pendingEvent struct {
	eventType event.EventType
	data      any
}

func NewPeerGovernor(cfg PeerGovernorConfig) *PeerGovernor {
	cfg.ControlGroups = topology.ClonePeerControlGroups(cfg.ControlGroups)
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultReconcileInterval
	}
	if cfg.MaxReconnectFailureThreshold <= 0 {
		cfg.MaxReconnectFailureThreshold = defaultMaxReconnectFailureThreshold
	}
	if cfg.MinHotPeers <= 0 {
		cfg.MinHotPeers = defaultMinHotPeers
	}
	if cfg.InactivityTimeout <= 0 {
		cfg.InactivityTimeout = defaultInactivityTimeout
	}
	if cfg.TestCooldown == 0 {
		cfg.TestCooldown = defaultTestCooldown
	}
	if cfg.DenyDuration == 0 {
		cfg.DenyDuration = defaultDenyDuration
	}
	if cfg.NetworkMismatchDenyDuration <= 0 {
		cfg.NetworkMismatchDenyDuration = defaultNetworkMismatchDenyDuration
	}
	if cfg.LedgerPeerRefreshInterval == 0 {
		cfg.LedgerPeerRefreshInterval = defaultLedgerPeerRefreshInterval
	}
	if cfg.EmergencyLedgerPeerRefreshInterval <= 0 {
		cfg.EmergencyLedgerPeerRefreshInterval = defaultEmergencyLedgerPeerRefreshInterval
	}
	if cfg.EmergencyDiscoveryCheckInterval <= 0 {
		cfg.EmergencyDiscoveryCheckInterval = defaultEmergencyDiscoveryCheckInterval
	}
	// Ledger peer target mapping: negative disables discovery, 0 uses
	// defaultLedgerPeerTarget, positive uses the explicit target.
	if cfg.LedgerPeerTarget == 0 {
		cfg.LedgerPeerTarget = defaultLedgerPeerTarget
	}
	// Peer targets: 0 means use default, -1 means unlimited
	if cfg.TargetNumberOfKnownPeers == 0 {
		cfg.TargetNumberOfKnownPeers = defaultTargetNumberOfKnownPeers
	} else if cfg.TargetNumberOfKnownPeers < 0 {
		cfg.TargetNumberOfKnownPeers = 0 // 0 internally means unlimited
	}
	if cfg.TargetNumberOfEstablishedPeers == 0 {
		cfg.TargetNumberOfEstablishedPeers = defaultTargetNumberOfEstablishedPeers
	} else if cfg.TargetNumberOfEstablishedPeers < 0 {
		cfg.TargetNumberOfEstablishedPeers = 0
	}
	if cfg.TargetNumberOfActivePeers == 0 {
		cfg.TargetNumberOfActivePeers = defaultTargetNumberOfActivePeers
	} else if cfg.TargetNumberOfActivePeers < 0 {
		cfg.TargetNumberOfActivePeers = 0
	}
	if cfg.TargetNumberOfRootPeers == 0 {
		cfg.TargetNumberOfRootPeers = defaultTargetNumberOfRootPeers
	} else if cfg.TargetNumberOfRootPeers < 0 {
		cfg.TargetNumberOfRootPeers = 0
	}
	// Clamp MinHotPeers so it never exceeds the active target.
	// Otherwise bootstrap recovery would keep re-triggering on nodes
	// configured with a small active-peer target.
	if cfg.TargetNumberOfActivePeers > 0 &&
		cfg.MinHotPeers > cfg.TargetNumberOfActivePeers {
		cfg.MinHotPeers = cfg.TargetNumberOfActivePeers
	}
	// Per-source quotas: 0 means use default
	if cfg.ActivePeersTopologyQuota == 0 {
		cfg.ActivePeersTopologyQuota = defaultActivePeersTopologyQuota
	}
	if cfg.ActivePeersGossipQuota == 0 {
		cfg.ActivePeersGossipQuota = defaultActivePeersGossipQuota
	}
	if cfg.ActivePeersLedgerQuota == 0 {
		cfg.ActivePeersLedgerQuota = defaultActivePeersLedgerQuota
	}
	// Churn configuration: 0 means use default
	if cfg.GossipChurnInterval == 0 {
		cfg.GossipChurnInterval = defaultGossipChurnInterval
	}
	if cfg.GossipChurnPercent == 0 {
		cfg.GossipChurnPercent = defaultGossipChurnPercent
	}
	if cfg.PublicRootChurnInterval == 0 {
		cfg.PublicRootChurnInterval = defaultPublicRootChurnInterval
	}
	if cfg.PublicRootChurnPercent == 0 {
		cfg.PublicRootChurnPercent = defaultPublicRootChurnPercent
	}
	if cfg.MinScoreThreshold == 0 {
		cfg.MinScoreThreshold = defaultMinScoreThreshold
	}
	// Inbound peer validation defaults
	if cfg.InboundWarmTarget <= 0 {
		cfg.InboundWarmTarget = defaultInboundWarmTarget
	}
	if cfg.InboundHotQuota <= 0 {
		cfg.InboundHotQuota = defaultInboundHotQuota
	}
	if cfg.InboundHotScoreThreshold <= 0 {
		cfg.InboundHotScoreThreshold = defaultInboundHotScoreThreshold
	}
	if cfg.InboundMinTenure <= 0 {
		cfg.InboundMinTenure = defaultInboundMinTenure
	}
	if cfg.InboundPruneAfter <= 0 {
		cfg.InboundPruneAfter = defaultInboundPruneAfter
	}
	if cfg.InboundCooldown <= 0 {
		cfg.InboundCooldown = defaultInboundCooldown
	}
	// InboundProvisionalWindow: 0 means use default; negative means
	// disabled (no grace period applied to budget counting).
	if cfg.InboundProvisionalWindow == 0 {
		cfg.InboundProvisionalWindow = defaultInboundProvisionalWindow
	}
	// Bootstrap exit configuration defaults
	if cfg.MinLedgerPeersForExit == 0 {
		cfg.MinLedgerPeersForExit = defaultMinLedgerPeersForExit
	}
	if cfg.SyncProgressForExit == 0 {
		cfg.SyncProgressForExit = defaultSyncProgressForExit
	}
	// AutoBootstrapRecovery: nil means use default (true), explicit false disables
	if cfg.BootstrapRecoveryCooldown <= 0 {
		cfg.BootstrapRecoveryCooldown = defaultBootstrapRecoveryCooldown
	}
	if cfg.BootstrapPromotionEnabled == nil {
		b := true
		cfg.BootstrapPromotionEnabled = &b
	}
	if cfg.BootstrapPromotionMinDiversityGroups <= 0 {
		cfg.BootstrapPromotionMinDiversityGroups = defaultBootstrapPromotionMinDiversityGroups
	}
	cfg.Logger = cfg.Logger.With("component", "peergov")
	p := &PeerGovernor{
		config:                  cfg,
		peers:                   []*Peer{},
		denyList:                make(map[string]time.Time),
		inboundFlapHistory:      make(map[string]inboundFlapRecord),
		inboundHostChurn:        make(map[string]inboundHostChurnRecord),
		networkMismatchDenyList: make(map[string]time.Time),
		differentChainDenyList:  make(map[string]time.Time),
		ledgerKnownAddrs:        make(map[string]string),
		negativeDNS:             make(map[string]time.Time),
		topologyNegativeDNS:     make(map[string]time.Time),
	}
	if cfg.PromRegistry != nil {
		p.initMetrics()
	}
	return p
}

func (p *PeerGovernor) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)

	// Setup connmanager event listeners
	if p.config.EventBus != nil {
		// Both streams are one-shot transitions with no replay: a
		// detached subscriber would never learn of a later close, and its
		// peer would stay hot on a dead connection. They block instead of
		// detaching when a governor pass holds p.mu through a burst.
		inboundConnSubId := p.config.EventBus.SubscribeFuncWithBufferPolicy(
			connmanager.InboundConnectionEventType,
			event.DefaultSubscriberBuffer,
			event.SubscriberBackpressureBlock,
			p.handleInboundConnectionEvent,
		)
		connClosedSubId := p.config.EventBus.SubscribeFuncWithBufferPolicy(
			connmanager.ConnectionClosedEventType,
			event.DefaultSubscriberBuffer,
			event.SubscriberBackpressureBlock,
			p.handleConnectionClosedEvent,
		)
		p.mu.Lock()
		p.inboundConnSubId = inboundConnSubId
		p.connClosedSubId = connClosedSubId
		p.mu.Unlock()
	}
	// Start reconcile loop
	ticker := time.NewTicker(p.config.ReconcileInterval)
	stopCh := make(chan struct{})

	// Start churn tickers
	gossipChurnTicker := time.NewTicker(p.config.GossipChurnInterval)
	publicRootChurnTicker := time.NewTicker(p.config.PublicRootChurnInterval)

	p.mu.Lock()
	p.ctx = runCtx
	p.cancel = cancel
	p.reconcileTicker = ticker
	p.gossipChurnTicker = gossipChurnTicker
	p.publicRootChurnTicker = publicRootChurnTicker
	p.stopCh = stopCh
	p.scheduleActiveDemotionReleasesLocked()
	p.mu.Unlock()

	// Reconcile loop
	p.wg.Add(1)
	go func(t *time.Ticker, stop <-chan struct{}) {
		defer p.wg.Done()
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.reconcile(runCtx)
			case <-stop:
				return
			case <-runCtx.Done():
				return
			}
		}
	}(ticker, stopCh)

	// Local root address refresh loop. It runs apart from reconcile so
	// slow lookups never delay peer selection.
	p.wg.Add(1)
	go func(stop <-chan struct{}) {
		defer p.wg.Done()
		t := time.NewTicker(p.config.ReconcileInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.refreshLocalRootAddrs(runCtx)
			case <-stop:
				return
			case <-runCtx.Done():
				return
			}
		}
	}(stopCh)

	// Gossip churn loop
	p.wg.Add(1)
	go func(t *time.Ticker, stop <-chan struct{}) {
		defer p.wg.Done()
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.gossipChurn()
			case <-stop:
				return
			case <-runCtx.Done():
				return
			}
		}
	}(gossipChurnTicker, stopCh)

	// Public root churn loop
	p.wg.Add(1)
	go func(t *time.Ticker, stop <-chan struct{}) {
		defer p.wg.Done()
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.publicRootChurn()
			case <-stop:
				return
			case <-runCtx.Done():
				return
			}
		}
	}(publicRootChurnTicker, stopCh)

	// Emergency ledger-peer discovery loop. When the node is critically short
	// of connected upstreams, ledger discovery replenishes on the emergency
	// cadence (see ledgerPeersUrgent). This ticker checks far more often than
	// the 5-minute reconcile so a collapsed peer pool recovers in seconds. It
	// is a no-op while the node has enough upstreams.
	emergencyDiscoveryTicker := time.NewTicker(
		p.config.EmergencyDiscoveryCheckInterval,
	)
	p.wg.Add(1)
	go func(t *time.Ticker, stop <-chan struct{}) {
		defer p.wg.Done()
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if p.ledgerPeersUrgent() {
					p.discoverLedgerPeersContext(runCtx)
				}
			case <-stop:
				return
			case <-runCtx.Done():
				return
			}
		}
	}(emergencyDiscoveryTicker, stopCh)

	// Start outbound connections
	p.startOutboundConnections()

	// Run initial reconcile shortly after startup so gossip and
	// ledger peer discovery happen promptly rather than waiting
	// for the first full reconcile interval.
	p.wg.Add(1)
	go func(stop <-chan struct{}) {
		defer p.wg.Done()
		select {
		case <-time.After(initialReconnectDelay):
			p.reconcile(runCtx)
		case <-stop:
			return
		case <-runCtx.Done():
			return
		}
	}(stopCh)

	return nil
}

// Stop gracefully shuts down the peer governor, waiting for its background
// workers until ctx is canceled or reaches its deadline.
func (p *PeerGovernor) Stop(ctx context.Context) error {
	p.mu.Lock()

	// Stop all tickers
	if p.reconcileTicker != nil {
		p.reconcileTicker.Stop()
		p.reconcileTicker = nil
	}
	if p.gossipChurnTicker != nil {
		p.gossipChurnTicker.Stop()
		p.gossipChurnTicker = nil
	}
	if p.publicRootChurnTicker != nil {
		p.publicRootChurnTicker.Stop()
		p.publicRootChurnTicker = nil
	}
	p.stopDemotionReleasesLocked()
	// Close stop channel to signal goroutines
	if p.stopCh != nil {
		close(p.stopCh)
		p.stopCh = nil
	}
	inboundConnSubId := p.inboundConnSubId
	connClosedSubId := p.connClosedSubId
	cancel := p.cancel
	p.cancel = nil
	p.inboundConnSubId = 0
	p.connClosedSubId = 0
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	// PeerGovernor instances are replaced during a live database
	// restore/truncate while the EventBus remains running. Remove the
	// old instance's handlers before its replacement starts so a delayed
	// connection event cannot mutate stale peer state and publish a
	// conflicting chain-selection update after reconnection.
	//
	// Bounded by ctx: the unsubscribe itself always happens, but a handler
	// already in flight is waited for only until ctx is done, so one stuck
	// connection-event handler cannot overrun the shutdown deadline here
	// before the worker wait below even starts.
	var unsubErr error
	if p.config.EventBus != nil {
		if inboundConnSubId != 0 {
			unsubErr = errors.Join(
				unsubErr,
				p.config.EventBus.UnsubscribeAndWaitContext(
					ctx,
					connmanager.InboundConnectionEventType,
					inboundConnSubId,
				),
			)
		}
		if connClosedSubId != 0 {
			unsubErr = errors.Join(
				unsubErr,
				p.config.EventBus.UnsubscribeAndWaitContext(
					ctx,
					connmanager.ConnectionClosedEventType,
					connClosedSubId,
				),
			)
		}
	}

	// Must run with p.mu released: the goroutines being waited for here
	// take p.mu themselves, so waiting while still holding it would
	// deadlock. See the wg field's doc comment for why this wait matters
	// beyond a clean process shutdown.
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return unsubErr
	case <-ctx.Done():
		// Unprefixed: every caller already wraps this with its own
		// "peer governor shutdown: %w", matching how the other
		// components' Stop errors are reported.
		return errors.Join(
			unsubErr,
			fmt.Errorf("waiting for background workers: %w", ctx.Err()),
		)
	}
}
