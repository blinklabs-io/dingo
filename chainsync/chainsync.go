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

package chainsync

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/connection"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// DefaultMaxClients is the default maximum number of concurrent
// chainsync clients.
const DefaultMaxClients = 3

// DefaultStallTimeout is the default duration after which a
// client with no activity is considered stalled. This value
// must stay in sync with config.DefaultChainsyncConfig() and
// the fallback in internal/node/node.go.
const DefaultStallTimeout = 2 * time.Minute

// defaultSeenHeadersRetention is the fallback retention window, in slots,
// for the header deduplication cache when no stability window is available
// (e.g. before ledger state is wired). It mirrors the ledger's default
// stability window (2500 * 20).
const defaultSeenHeadersRetention = 2500 * 20

// seenHeadersPruneInterval bounds how often the header deduplication cache
// is scanned for pruning. A prune runs at most once per this many slots of
// forward progress, keeping the per-header cost negligible while capping
// the retained cache at roughly retentionWindow + seenHeadersPruneInterval
// slots of observed headers.
const seenHeadersPruneInterval = 1000

// maxSeenHeadersPerSlot bounds deduplication records and fork notifications
// within a retained slot. It is a cache limit, not a consensus validity rule.
const maxSeenHeadersPerSlot = 32

// ClientStatus represents the sync status of a chainsync client.
type ClientStatus int

const (
	// ClientStatusSyncing indicates the client is actively
	// receiving headers.
	ClientStatusSyncing ClientStatus = iota
	// ClientStatusSynced indicates the client has reached the
	// upstream chain tip.
	ClientStatusSynced
	// ClientStatusStalled indicates the client has not received
	// activity within the stall timeout.
	ClientStatusStalled
	// ClientStatusFailed indicates the client encountered an
	// error.
	ClientStatusFailed
)

// String returns a human-readable name for the ClientStatus.
func (s ClientStatus) String() string {
	switch s {
	case ClientStatusSyncing:
		return "syncing"
	case ClientStatusSynced:
		return "synced"
	case ClientStatusStalled:
		return "stalled"
	case ClientStatusFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// ChainsyncClientState holds per-connection state for a
// chainsync server-side client (node-to-client connections).
type ChainsyncClientState struct {
	ChainIter            *chain.ChainIterator
	Cursor               ocommon.Point
	NeedsInitialRollback bool
	// mu guards NeedsInitialRollback so chainsyncServerRequestNext's
	// read-send-clear sequence and LookupClient's snapshot read never
	// observe a torn value. It is scoped to this one client rather than
	// State's map-wide lock so a slow send to one peer cannot stall
	// AddClient/LookupClient/RemoveClient for every other connection.
	mu sync.Mutex
}

// LockRollbackState and UnlockRollbackState serialize access to
// NeedsInitialRollback for this client. Callers outside this package (the
// chainsync server's request-next handler) use these instead of reaching
// into an unexported field.
func (cs *ChainsyncClientState) LockRollbackState() {
	cs.mu.Lock()
}

func (cs *ChainsyncClientState) UnlockRollbackState() {
	cs.mu.Unlock()
}

// ChainsyncClientStateSnapshot is an immutable, point-in-time copy of a
// registered server-side chainsync client's mutable state. It intentionally
// omits ChainIter: callers only need Cursor and NeedsInitialRollback, and
// exposing the shared iterator would let a caller cancel or advance the
// live client's iterator through what looks like a read-only value.
type ChainsyncClientStateSnapshot struct {
	Cursor               ocommon.Point
	NeedsInitialRollback bool
}

// TrackedClient holds per-connection state for a tracked
// chainsync client (outbound node-to-node connections).
type TrackedClient struct {
	ConnId ouroboros.ConnectionId
	Cursor ocommon.Point
	Tip    ochainsync.Tip
	Status ClientStatus
	// ObservabilityOnly marks connections that should keep
	// tip/activity metrics but must not consume the eligible
	// client pool or become active for ledger ingress.
	ObservabilityOnly bool
	// StartedAsOutbound records whether the connection was
	// initiated by us (outbound). This is stamped at
	// registration time and can be refreshed only when the
	// same ConnectionId is explicitly re-registered after a
	// connmanager collision replacement.
	StartedAsOutbound bool
	LastActivity      time.Time
	HeadersRecv       uint64
	deliveryWatermark ocommon.Point
	deliverySeen      bool
	// observerHeaderGap survives role changes until a safe intersection or
	// replacement session can replay headers skipped by this observer.
	observerHeaderGap bool
	// protocolPoint is the point of the client's latest roll-forward or
	// rollback, whether or not the header was admitted. An observer's
	// headers never move Cursor, so this is the point its MsgAwaitReply
	// refers to.
	protocolPoint    ocommon.Point
	protocolPointSet bool
	// protocolHeaders is the session's delivered header chain as its
	// roll-forwards and rollbacks leave it, newest last and bounded by the
	// caller. The last entry is the parent the next roll-forward header must
	// follow in slot order. A rollback to a point outside it leaves a single
	// entry of unknown era and kind, and a rollback to the origin leaves none.
	protocolHeaders []protocolHeader
	// verifiedPoint is the newest point of the session's delivered chain that
	// the caller found on the local chain. It outlives the point's eviction
	// from protocolHeaders and is dropped when the session leaves it, or moves
	// to a point protocolHeaders does not show to descend from it.
	verifiedPoint    ocommon.Point
	verifiedPointSet bool
	// advertisedTip is the tip in the client's latest chainsync message,
	// observers included. Whether it is stale changes as the wall clock
	// advances, so it is judged each time a decision is made.
	advertisedTip      ochainsync.Tip
	advertisedTipKnown bool
	// advertisedTipSeq counts recorded tips. A tip is judged outside the
	// State lock, so a decision compares this under the lock and abandons a
	// verdict about a tip that has since been replaced.
	advertisedTipSeq uint64
	// TODO: BytesRecv needs to be wired to the underlying
	// connection's byte counter. Currently unused.
	BytesRecv uint64
	// BlockfetchLatencyEWMA is an exponential moving average
	// (alpha=0.2) of the time from RequestRange to first block
	// response. Zero means no samples recorded yet.
	BlockfetchLatencyEWMA time.Duration
	blockfetchSampleCount uint64
	// blockfetchSecondsPerByte is an exponential moving average (alpha=0.2)
	// of the delivery time per byte over completed batches; zero until
	// blockfetchThroughputSamples is non-zero.
	blockfetchSecondsPerByte    float64
	blockfetchThroughputSamples uint64
	// Patience is the client's Genesis Limit on Patience bucket.
	Patience PatienceState
	// ingestHeld marks a client that existed while network ingest was
	// held. Its cursor ran ahead of the chain with its headers dropped, so
	// it stays held until the connection closes.
	ingestHeld bool
}

// Config holds configuration for the chainsync State.
type Config struct {
	MaxClients   int
	StallTimeout time.Duration
	// HeaderSyncStrategy selects how headers from multiple eligible peers
	// drive ledger ingress. The zero value is HeaderSyncStrategyPrimary,
	// which preserves single-active behavior.
	HeaderSyncStrategy HeaderSyncStrategy
	// SeenHeadersRetention overrides the retention window, in slots, for
	// the header deduplication cache. When zero, the retention window is
	// derived from the ledger's current stability window (falling back to
	// defaultSeenHeadersRetention when no ledger state is available).
	SeenHeadersRetention uint64
	// ObservedHeaderLimitFunc returns the per-connection ancestry limit used
	// by fork resolution. A non-positive result uses the bounded default.
	// Genesis composition raises this to the candidate-fragment bound (k plus
	// the forecast range, in headers) so a fully fetched candidate remains
	// reconstructable from its intersection. Retained history is also bounded
	// in bytes per connection and in total, whatever this limit returns.
	ObservedHeaderLimitFunc func() int
	// PromRegistry, when non-nil, is used to register chainsync metrics
	// such as the current header deduplication cache size.
	PromRegistry prometheus.Registerer
	// Patience configures the Genesis Limit on Patience.
	Patience PatienceConfig
	// PatienceActiveFunc reports whether Genesis selection is syncing, the
	// only state in which the Limit on Patience applies. When nil the Limit
	// on Patience never applies.
	PatienceActiveFunc func() bool
	// Now is the clock for activity, stall, and patience tracking. When nil
	// it is time.Now.
	Now func() time.Time
	// IsRoot reports whether a connection belongs to a configured root peer.
	// Roots take eligible-client slots ahead of other peers: a root can
	// displace a non-root client when every slot is taken, and a freed slot
	// goes to a connected root first. When nil no connection is a root.
	IsRoot func(ouroboros.ConnectionId) bool
	// CorroborationIdentity returns the Genesis corroboration identity of a
	// connection, or "" when corroboration is not in effect or the peer has
	// none. A peer with an identity can displace a client that has none, or a
	// client whose identity another ingress client already represents, when
	// every eligible slot is taken, provided no other ingress client carries its
	// identity. It must not take locks that are held while calling into State.
	// When nil no connection is preferred on this basis.
	CorroborationIdentity func(ouroboros.ConnectionId) string
	// AdvertisedTipStale reports whether chain selection will never select a
	// peer advertising tip, so its connection must not hold an eligible slot.
	// The answer can change between calls as the wall clock or the local tip
	// advances. It is called with no State lock held, so it may take locks
	// that are held while calling into State. When nil no tip is stale.
	AdvertisedTipStale func(ochainsync.Tip) bool
}

// DefaultConfig returns the default chainsync configuration.
func DefaultConfig() Config {
	return Config{
		MaxClients:   DefaultMaxClients,
		StallTimeout: DefaultStallTimeout,
		Patience:     DefaultPatienceConfig(),
	}
}

// ChainProvider is the minimal interface chainsync requires from the ledger
// layer: local chain iteration for N2C server clients and the stability-window
// value used to bound the seen-header deduplication cache.
type ChainProvider interface {
	GetChainFromPoint(
		point ocommon.Point,
		inclusive bool,
	) (*chain.ChainIterator, error)
	StabilityWindow() uint64
}

// ObservedHeader is a chainsync-owned record of a header received from a peer
// before cross-peer deduplication may suppress it. It carries enough context
// for fork resolution to reconstruct a peer's candidate fragment later.
type ObservedHeader struct {
	ConnectionId                       ouroboros.ConnectionId
	BlockHeader                        gledger.BlockHeader
	HeaderCryptoVerificationGeneration uint64
	ArrivalTime                        time.Time
	Point                              ocommon.Point
	Tip                                ochainsync.Tip
	BlockNumber                        uint64
	Type                               uint
	Rollback                           bool
}

// errClientOwnerClosed refuses a registration by a server whose connection has
// already been cleaned up.
var errClientOwnerClosed = errors.New("chainsync client owner is closed")

// State manages chainsync client connections and header
// tracking for both server-side (N2C) and outbound (N2N)
// connections.
type State struct {
	eventBus      *event.EventBus
	chainProvider ChainProvider
	config        Config

	// Server-side clients (node-to-client connections)
	clients      map[ouroboros.ConnectionId]*ChainsyncClientState
	clientOwners map[ouroboros.ConnectionId]*ochainsync.Server
	// closedOwners records the servers RemoveClientOwner was called for, so a
	// callback still running for one registers nothing. The keys are weak, so
	// the record keeps no server alive. Guarded by State's lock.
	closedOwners map[weak.Pointer[ochainsync.Server]]struct{}

	// Tracked outbound clients (node-to-node connections)
	trackedClients     map[ouroboros.ConnectionId]*TrackedClient
	activeClientConnId *ouroboros.ConnectionId
	// pendingClientConnId is the latest chain-selection decision that named a
	// tracked client with no header yet. It becomes active on that client's
	// first header, since the selector does not repeat an unchanged
	// selection. Guarded by clientConnIdMutex.
	pendingClientConnId *ouroboros.ConnectionId
	clientConnIdMutex   sync.RWMutex
	promotionWaits      promotionWaits
	// roundRobinIndex is the rotation cursor for the round-robin header-sync
	// strategy. Guarded by clientConnIdMutex.
	roundRobinIndex uint64
	// ingestHeld marks every client tracked while network ingest is held.
	// Guarded by clientConnIdMutex. ingestHeldClients counts the marked
	// clients so the unheld hot path reads one atomic and takes no lock.
	ingestHeld        bool
	ingestHeldClients atomic.Int64

	// Header deduplication: maps slot -> list of distinct
	// block hashes seen at that slot
	seenHeaders      map[uint64][]headerRecord
	seenHeadersMutex sync.Mutex
	// seenHeadersMaxSlot is the highest slot recorded in seenHeaders. It
	// is the frontier against which the retention window is applied when
	// pruning old observations.
	seenHeadersMaxSlot uint64
	// seenHeadersLastPruneCheck records the frontier slot at the last
	// prune attempt, rate-limiting prune scans to once per
	// seenHeadersPruneInterval slots of progress.
	seenHeadersLastPruneCheck uint64
	// seenHeadersGauge tracks the current number of slots retained in the
	// deduplication cache. Never nil; unregistered when PromRegistry is nil.
	seenHeadersGauge prometheus.Gauge
	// blockfetchLatencyGauge exposes the per-connection blockfetch latency
	// EWMA (seconds), labelled by remote peer address and full connection
	// ID. Never nil; unregistered when PromRegistry is nil. Series are
	// deleted on disconnect in RemoveClientConnId so cardinality stays
	// bounded by live connections.
	blockfetchLatencyGauge *prometheus.GaugeVec
	// patienceExhaustedCounter counts clients that exhausted their Genesis
	// Limit on Patience. Never nil; unregistered when PromRegistry is nil.
	patienceExhaustedCounter prometheus.Counter
	// blockfetchSelectionsCounter counts SelectBlockfetchPeer decisions by
	// kind and blockfetchHandoffsCounter counts selections that moved to a
	// different peer than the previous one. Never nil; unregistered when
	// PromRegistry is nil.
	blockfetchSelectionsCounter *prometheus.CounterVec
	blockfetchHandoffsCounter   prometheus.Counter
	// blockfetchSalt breaks ties between near-equal peers differently on
	// each node, so independent nodes do not converge on the same relay.
	blockfetchSalt uint64
	// blockfetchSelection guards the last peer chosen.
	blockfetchSelection blockfetchSelectionState

	observedHeaders      map[ouroboros.ConnectionId]*observedHeaderChain
	observedHeadersMutex sync.RWMutex
	// observedHeaderBytes is the charged size of every retained observed
	// header across all connections. Guarded by observedHeadersMutex.
	observedHeaderBytes int

	sync.Mutex
}

// headerRecord tracks a block hash and the connection that
// first reported it for a given slot.
type headerRecord struct {
	hash   []byte
	connId ouroboros.ConnectionId
}

type observedHeaderRecord struct {
	header             ObservedHeader
	prevHash           []byte
	bytes              int
	deliveryGeneration uint64
}

type observedHeaderChain struct {
	order             []string
	byHash            map[string]observedHeaderRecord
	retainedBytes     int
	authenticatedHead string
}

const (
	maxObservedHeadersPerConn = 256

	// The header count limit follows the Genesis candidate-fragment bound,
	// which is one header per window slot and so is attacker-controlled in
	// memory: a dense peer can fill it with ~130k decoded headers on mainnet.
	// These byte budgets bound what that count may retain. Each record is
	// charged its header CBOR plus observedHeaderRecordOverhead for the
	// decoded form and record bookkeeping; a decoded Conway header holding its
	// 859-byte CBOR occupies about 2.4 KB of heap. The per-connection and total
	// budgets hold about twice the bytes of the ledger's 24 MiB unapplied
	// per-connection and 64 MiB total peer header budgets, so this decoded
	// history keeps roughly as many headers as the ledger's CBOR history and
	// is not the tighter bound on a fork-path walk. Oldest headers are
	// evicted first, so a candidate whose fragment outgrows the budget loses
	// its oldest ancestry and recovers through a fresh intersection.
	observedHeaderRecordOverhead  = 2048
	maxObservedHeaderBytesPerConn = 48 << 20
	maxObservedHeaderBytesTotal   = 128 << 20
)

// NewStateWithConfig creates a new chainsync State with the
// given event bus, chain provider, and configuration.
func NewStateWithConfig(
	eventBus *event.EventBus,
	chainProvider ChainProvider,
	cfg Config,
) *State {
	if cfg.MaxClients <= 0 {
		cfg.MaxClients = DefaultMaxClients
	}
	if cfg.StallTimeout <= 0 {
		cfg.StallTimeout = DefaultStallTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.Patience = cfg.Patience.withDefaults()
	s := &State{
		eventBus:      eventBus,
		chainProvider: chainProvider,
		config:        cfg,
		clients:       make(map[ouroboros.ConnectionId]*ChainsyncClientState),
		clientOwners:  make(map[ouroboros.ConnectionId]*ochainsync.Server),
		closedOwners: make(
			map[weak.Pointer[ochainsync.Server]]struct{},
		),
		trackedClients: make(map[ouroboros.ConnectionId]*TrackedClient),
		seenHeaders:    make(map[uint64][]headerRecord),
		observedHeaders: make(
			map[ouroboros.ConnectionId]*observedHeaderChain,
		),
	}
	// promauto.With(nil) returns a factory that creates the gauge without
	// registering it, so this is safe when PromRegistry is unset.
	s.seenHeadersGauge = promauto.With(cfg.PromRegistry).NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_chainsync_seen_headers",
			Help: "current number of slots retained in the chainsync header deduplication cache",
		},
	)
	s.blockfetchLatencyGauge = promauto.With(cfg.PromRegistry).NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "dingo_chainsync_blockfetch_latency_seconds",
			Help: "exponential moving average (alpha=0.2) of blockfetch delivery latency and timeout penalties in seconds, by peer connection",
		},
		[]string{"peer", "connection_id"},
	)
	s.patienceExhaustedCounter = promauto.With(cfg.PromRegistry).NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_chainsync_patience_exhausted_total",
			Help: "chainsync clients disconnected for exhausting the Genesis Limit on Patience",
		},
	)
	s.blockfetchSelectionsCounter = promauto.With(cfg.PromRegistry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_blockfetch_peer_selections_total",
			Help: "blockfetch peer selection decisions, by decision; one per selection-policy invocation for a blockfetch window, made before that window's request is issued, so it also counts windows whose request then fails to start; it does not move while a batch drains and is not a count of requests (see dingo_blockfetch_requests_issued_total)",
		},
		[]string{"decision"},
	)
	for _, decision := range []string{
		"only_holder",
		"explore",
		"model",
		"unmeasured",
	} {
		s.blockfetchSelectionsCounter.WithLabelValues(decision)
	}
	s.blockfetchHandoffsCounter = promauto.With(cfg.PromRegistry).NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_blockfetch_peer_handoffs_total",
			Help: "blockfetch peer selections that moved to a different peer than the previous selection",
		},
	)
	s.blockfetchSalt = rand.Uint64() //nolint:gosec // tie-break salt, not a secret
	return s
}

func (s *State) now() time.Time {
	return s.config.Now()
}

// AddClient registers a server-side (N2C) chainsync client.
func (s *State) AddClient(
	connId connection.ConnectionId,
	intersectPoint ocommon.Point,
	owners ...*ochainsync.Server,
) (*ChainsyncClientState, error) {
	s.Lock()
	defer s.Unlock()
	var owner *ochainsync.Server
	if len(owners) > 0 {
		owner = owners[0]
	}
	if _, closed := s.closedOwners[weak.Make(owner)]; closed {
		return nil, errClientOwnerClosed
	}
	// Return existing client state if already registered
	if existing, ok := s.clients[connId]; ok {
		if owner != nil {
			s.clientOwners[connId] = owner
		}
		return existing, nil
	}
	// Create initial chainsync state for connection
	if s.chainProvider == nil {
		return nil, errors.New("no chain provider available")
	}
	chainIter, err := s.chainProvider.GetChainFromPoint(
		intersectPoint,
		false,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"GetChainFromPoint failed: %w", err,
		)
	}
	s.clients[connId] = &ChainsyncClientState{
		Cursor:               intersectPoint,
		ChainIter:            chainIter,
		NeedsInitialRollback: true,
	}
	if owner != nil {
		s.clientOwners[connId] = owner
	}
	return s.clients[connId], nil
}

// ResetClient registers a server-side (N2C) chainsync client at
// intersectPoint, replacing any client already registered for the
// connection. The client's next update is a rollback to intersectPoint, as
// the ChainSync protocol requires after IntersectFound, whatever the
// connection had been served before.
//
// The replaced entry's iterator is cancelled, and the entry itself is
// swapped rather than modified, so a goroutine still holding the old entry
// never races with the new iterator.
func (s *State) ResetClient(
	connId connection.ConnectionId,
	intersectPoint ocommon.Point,
	owners ...*ochainsync.Server,
) (*ChainsyncClientState, error) {
	s.Lock()
	defer s.Unlock()
	var owner *ochainsync.Server
	if len(owners) > 0 {
		owner = owners[0]
	}
	// Refuse before the existing entry's iterator is cancelled: it may belong
	// to another server.
	if _, closed := s.closedOwners[weak.Make(owner)]; closed {
		return nil, errClientOwnerClosed
	}
	if s.chainProvider == nil {
		return nil, errors.New("no chain provider available")
	}
	chainIter, err := s.chainProvider.GetChainFromPoint(
		intersectPoint,
		false,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"GetChainFromPoint failed: %w", err,
		)
	}
	if existing, ok := s.clients[connId]; ok &&
		existing != nil && existing.ChainIter != nil {
		existing.ChainIter.Cancel()
	}
	s.clients[connId] = &ChainsyncClientState{
		Cursor:               intersectPoint,
		ChainIter:            chainIter,
		NeedsInitialRollback: true,
	}
	if owner != nil {
		s.clientOwners[connId] = owner
	}
	return s.clients[connId], nil
}

// LookupClient returns a snapshot of the registered server-side (N2C)
// chainsync client state for a connection, or false if no client is
// registered for it.
//
// Unlike AddClient, this is a pure read: it never registers a client as a
// side effect of being asked about one. Callers that need to assert whether
// a connection was registered (rather than ensure it is) must use this, so
// the question cannot create its own answer.
func (s *State) LookupClient(
	connId connection.ConnectionId,
) (*ChainsyncClientStateSnapshot, bool) {
	s.Lock()
	clientState, ok := s.clients[connId]
	s.Unlock()
	if !ok || clientState == nil {
		return nil, false
	}
	// clientState's mutable fields are guarded by its own lock, not
	// State's, so this only serializes against chainsyncServerRequestNext
	// for this one connection instead of blocking every other connection's
	// AddClient/LookupClient/RemoveClient.
	clientState.LockRollbackState()
	defer clientState.UnlockRollbackState()
	cursor := clientState.Cursor
	cursor.Hash = cloneBytes(clientState.Cursor.Hash)
	return &ChainsyncClientStateSnapshot{
		Cursor:               cursor,
		NeedsInitialRollback: clientState.NeedsInitialRollback,
	}, true
}

// RemoveClient unregisters a server-side (N2C) chainsync
// client.
func (s *State) RemoveClient(connId connection.ConnectionId) {
	s.Lock()
	defer s.Unlock()
	// Cancel any pending iterator operations
	if clientState, exists := s.clients[connId]; exists &&
		clientState.ChainIter != nil {
		clientState.ChainIter.Cancel()
	}
	// Remove client state entry
	delete(s.clients, connId)
	delete(s.clientOwners, connId)
}

// RemoveClientOwner removes a client only when the close belongs to its
// currently registered server instance. An entry created without an owner is
// still removable, closing the AddClient-to-owner registration race for legacy
// and test callers.
//
// The owner is closed from this call on, whether or not it held the entry: it
// can no longer register a client through AddClient or ResetClient.
func (s *State) RemoveClientOwner(
	connId connection.ConnectionId,
	owner *ochainsync.Server,
) {
	s.Lock()
	defer s.Unlock()
	// A collected server can make no further call, so drop its record.
	maps.DeleteFunc(
		s.closedOwners,
		func(closed weak.Pointer[ochainsync.Server], _ struct{}) bool {
			return closed.Value() == nil
		},
	)
	if owner != nil {
		s.closedOwners[weak.Make(owner)] = struct{}{}
	}
	if current, ok := s.clientOwners[connId]; ok && current != owner {
		return
	}
	if clientState := s.clients[connId]; clientState != nil &&
		clientState.ChainIter != nil {
		clientState.ChainIter.Cancel()
	}
	delete(s.clients, connId)
	delete(s.clientOwners, connId)
}

// GetClientConnId returns the active chainsync client
// connection ID. This is the connection that should be used
// for block fetching.
func (s *State) GetClientConnId() *ouroboros.ConnectionId {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	return s.activeClientConnId
}

// SetClientConnId sets the active chainsync client connection
// ID. This is used when chain selection determines a new best
// peer. A stale selection for an unavailable client is ignored.
func (s *State) SetClientConnId(connId ouroboros.ConnectionId) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	s.pendingClientConnId = nil
	s.activeClientConnId = &connId
}

// TrySetClientConnId sets the active chainsync client after a chain-selection
// decision and reports whether the client was still tracked and eligible. A
// tracked client that has not delivered a header is refused, and the decision
// is held until its first header arrives. Each call supersedes any held
// decision.
func (s *State) TrySetClientConnId(connId ouroboros.ConnectionId) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	s.pendingClientConnId = nil
	tc, exists := s.trackedClients[connId]
	if !exists || tc == nil || tc.ObservabilityOnly {
		return false
	}
	if tc.HeadersRecv == 0 {
		s.pendingClientConnId = &connId
		return false
	}
	s.activeClientConnId = &connId
	return true
}

// activatePendingClientLocked makes tc the active client when a held
// chain-selection decision names it. The held decision is the latest one, so
// it replaces any earlier active client. The caller holds clientConnIdMutex.
func (s *State) activatePendingClientLocked(tc *TrackedClient) {
	if s.pendingClientConnId == nil ||
		*s.pendingClientConnId != tc.ConnId ||
		tc.ObservabilityOnly {
		return
	}
	s.pendingClientConnId = nil
	connId := tc.ConnId
	s.activeClientConnId = &connId
}

// ClearPendingClientConnId drops any held chain-selection decision, whichever
// client it names.
func (s *State) ClearPendingClientConnId() {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	s.pendingClientConnId = nil
}

// ClearClientConnId clears connId as the active chainsync client. The
// compare-and-clear behavior prevents a stale selected-to-none event from
// clearing a newer chain-selection decision.
func (s *State) ClearClientConnId(connId ouroboros.ConnectionId) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	if s.pendingClientConnId != nil && *s.pendingClientConnId == connId {
		s.pendingClientConnId = nil
	}
	if s.activeClientConnId != nil && *s.activeClientConnId == connId {
		s.activeClientConnId = nil
	}
}

// RemoveClientConnId removes a connection from tracking. If this was the
// active client, the active selection is cleared. Selecting a replacement is
// deliberately left to ChainSelector, which has the authoritative tracked-tip,
// liveness, eligibility, and corroboration state.
func (s *State) RemoveClientConnId(
	connId ouroboros.ConnectionId,
) {
	s.removeClient(connId, false)
}

// removeClient implements RemoveClientConnId. With keepActive it leaves the
// active client tracked and selected.
func (s *State) removeClient(connId ouroboros.ConnectionId, keepActive bool) {
	removedEvent, wasEligible := s.removeClientConnId(connId, keepActive)
	if wasEligible {
		s.promoteObservedRoot(connId)
	}
	if removedEvent == nil {
		return
	}
	// Removal can run inside an EventBus callback. PublishAsync waits for queue
	// capacity, so waiting here can occupy that callback while all async workers
	// are parked trying to deliver into its full subscriber channel. Keep the
	// state mutation independent from bus backpressure; shutdown releases a
	// deferred publish through the bus stop channel.
	s.publishAsyncDetached(
		ClientRemovedEventType,
		event.NewEvent(ClientRemovedEventType, *removedEvent),
	)
}

func (s *State) publishAsyncDetached(eventType event.EventType, evt event.Event) {
	if s.eventBus == nil {
		return
	}
	go s.eventBus.PublishAsync(eventType, evt)
}

// promoteObservedRoot hands a free eligible slot to a connected root other
// than freed that is only observing, so a root does not wait for its own next
// message to be admitted after a slot frees. freed is the connection whose
// removal or demotion freed the slot; promoting it would undo the demotion.
func (s *State) promoteObservedRoot(freed ouroboros.ConnectionId) {
	if s.config.IsRoot == nil {
		return
	}
	s.clientConnIdMutex.RLock()
	var roots []ouroboros.ConnectionId
	for id, tc := range s.trackedClients {
		if id != freed && tc.ObservabilityOnly && s.config.IsRoot(id) {
			roots = append(roots, id)
		}
	}
	s.clientConnIdMutex.RUnlock()
	// A root advertising a stale tip refuses the promotion; the slot must
	// reach the next root rather than stay free.
	for _, root := range roots {
		if s.SetClientObservabilityOnly(root, false) {
			return
		}
	}
}

func (s *State) removeClientConnId(
	connId ouroboros.ConnectionId,
	keepActive bool,
) (*ClientRemovedEvent, bool) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	wasPrimary := s.activeClientConnId != nil &&
		*s.activeClientConnId == connId
	if wasPrimary && keepActive {
		return nil, false
	}
	wasEligible := exists && tc != nil && !tc.ObservabilityOnly
	if exists && tc != nil && tc.ingestHeld {
		s.ingestHeldClients.Add(-1)
	}
	delete(s.trackedClients, connId)
	if s.pendingClientConnId != nil && *s.pendingClientConnId == connId {
		s.pendingClientConnId = nil
	}
	peer, connectionID := blockfetchLatencyMetricLabels(connId)
	s.blockfetchLatencyGauge.DeleteLabelValues(peer, connectionID)
	s.clearObservedHeaderHistory(connId)
	if wasPrimary {
		s.activeClientConnId = nil
	}
	var removedEvent *ClientRemovedEvent
	if wasEligible && s.eventBus != nil {
		removedEvent = &ClientRemovedEvent{
			ConnId:       connId,
			TotalClients: s.eligibleClientCountLocked(),
			WasPrimary:   wasPrimary,
		}
	}
	return removedEvent, wasEligible
}

func pointAheadOf(a, b ocommon.Point) bool {
	if a.Slot != b.Slot {
		return a.Slot > b.Slot
	}
	return !bytes.Equal(a.Hash, b.Hash)
}

func setDeliveryWatermark(tc *TrackedClient, point ocommon.Point) {
	tc.deliveryWatermark = ocommon.Point{
		Slot: point.Slot,
		Hash: cloneBytes(point.Hash),
	}
	tc.deliverySeen = true
}

// HandleClientRemoveRequestedEvent removes a tracked client when
// a component publishes a client removal request event. Chain selection can
// make the client active between the publisher's decision and this delivery;
// the client then stays.
func (s *State) HandleClientRemoveRequestedEvent(evt event.Event) {
	e, ok := evt.Data.(ClientRemoveRequestedEvent)
	if !ok {
		return
	}
	s.removeClient(e.ConnId, true)
}

// addTrackedClientLocked registers a new tracked client and returns its
// notification. Registration alone does not make the client active: it has
// not delivered a tip for ChainSelector to validate yet.
// Caller must hold clientConnIdMutex.
func (s *State) addTrackedClientLocked(
	connId ouroboros.ConnectionId,
	observabilityOnly bool,
	startedAsOutbound bool,
) *ClientAddedEvent {
	if old := s.trackedClients[connId]; old != nil && old.ingestHeld {
		s.ingestHeldClients.Add(-1)
	}
	if s.ingestHeld {
		s.ingestHeldClients.Add(1)
	}
	s.trackedClients[connId] = &TrackedClient{
		ingestHeld:        s.ingestHeld,
		ConnId:            connId,
		Status:            ClientStatusSyncing,
		ObservabilityOnly: observabilityOnly,
		StartedAsOutbound: startedAsOutbound,
		LastActivity:      s.now(),
		Patience: newPatienceState(
			s.config.Patience.Capacity,
			s.now(),
		),
	}
	if !observabilityOnly && s.eventBus != nil {
		return &ClientAddedEvent{
			ConnId:       connId,
			TotalClients: s.eligibleClientCountLocked(),
		}
	}
	return nil
}

// AddClientConnId adds a connection ID to the set of tracked
// chainsync clients, enforcing the configured MaxClients limit.
// Returns true if the client was added, false if rejected
// (already tracked or at capacity). ChainSelector sets the active client after
// observing and validating a tip from the connection.
// The client is recorded as outbound (StartedAsOutbound=true).
func (s *State) AddClientConnId(
	connId ouroboros.ConnectionId,
) bool {
	return s.TryAddClientConnIdWithDirection(
		connId,
		s.config.MaxClients,
		true,
	)
}

// TryAddObservedClientConnId adds a connection to observability-only tracking.
// Observability-only clients do not consume the eligible client limit and are
// never promoted as the active chainsync source.
func (s *State) TryAddObservedClientConnId(
	connId ouroboros.ConnectionId,
) bool {
	return s.TryAddObservedClientConnIdWithDirection(connId, false)
}

// TryAddObservedClientConnIdWithDirection adds a connection to
// observability-only tracking and records whether it was started
// as outbound.
func (s *State) TryAddObservedClientConnIdWithDirection(
	connId ouroboros.ConnectionId,
	startedAsOutbound bool,
) bool {
	added, ok := func() (*ClientAddedEvent, bool) {
		s.clientConnIdMutex.Lock()
		defer s.clientConnIdMutex.Unlock()
		if _, exists := s.trackedClients[connId]; exists {
			return nil, false
		}
		return s.addTrackedClientLocked(connId, true, startedAsOutbound), true
	}()
	s.publishClientAdded(added)
	return ok
}

func (s *State) publishClientAdded(added *ClientAddedEvent) {
	if added == nil {
		return
	}
	s.publishAsyncDetached(
		ClientAddedEventType,
		event.NewEvent(ClientAddedEventType, *added),
	)
}

// HasClientConnId returns true if the connection ID is being
// tracked.
func (s *State) HasClientConnId(
	connId ouroboros.ConnectionId,
) bool {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	_, exists := s.trackedClients[connId]
	return exists
}

// GetClientConnIds returns all tracked chainsync client
// connection IDs.
func (s *State) GetClientConnIds() []ouroboros.ConnectionId {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	connIds := make(
		[]ouroboros.ConnectionId,
		0,
		len(s.trackedClients),
	)
	for connId := range s.trackedClients {
		connIds = append(connIds, connId)
	}
	return connIds
}

// ClientConnCount returns the number of tracked chainsync
// clients.
func (s *State) ClientConnCount() int {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	return s.eligibleClientCountLocked()
}

// TryAddClientConnId atomically checks if a connection can be
// added (not already tracked and under maxClients limit) and
// adds it if allowed. Returns true if the connection was added,
// false otherwise.
func (s *State) TryAddClientConnId(
	connId ouroboros.ConnectionId,
	maxClients int,
) bool {
	return s.tryAddClientConnIdWithDirection(connId, maxClients, false)
}

func (s *State) tryAddClientConnIdWithDirection(
	connId ouroboros.ConnectionId,
	maxClients int,
	startedAsOutbound bool,
) bool {
	var removed *ClientRemovedEvent
	added, ok := func() (*ClientAddedEvent, bool) {
		s.clientConnIdMutex.Lock()
		defer s.clientConnIdMutex.Unlock()
		if _, exists := s.trackedClients[connId]; exists {
			return nil, false
		}
		if s.eligibleClientCountLocked() >= maxClients {
			var preempted bool
			if removed, preempted = s.preemptForRootLocked(connId); !preempted {
				return nil, false
			}
		}
		return s.addTrackedClientLocked(connId, false, startedAsOutbound), true
	}()
	s.publishClientRemoved(removed)
	s.publishClientAdded(added)
	return ok
}

// TryAddClientConnIdWithDirection is like TryAddClientConnId but
// additionally records whether the connection was started as
// outbound. This is used to stamp each tracked client with its
// connection direction at registration time, providing a reliable
// flag that survives ConnectionId collisions.
func (s *State) TryAddClientConnIdWithDirection(
	connId ouroboros.ConnectionId,
	maxClients int,
	startedAsOutbound bool,
) bool {
	return s.tryAddClientConnIdWithDirection(connId, maxClients, startedAsOutbound)
}

// ClientSessionToken identifies one tracked registration without exposing its
// mutable state. A callback from a replaced bearer cannot mark the new session.
type ClientSessionToken struct {
	client *TrackedClient
}

// ClientSession returns a token for the current tracked registration.
func (s *State) ClientSession(connId ouroboros.ConnectionId) ClientSessionToken {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	return ClientSessionToken{client: s.trackedClients[connId]}
}

// RecordClientObserverHeaderGap records an actual observer drop in session,
// even if an eligibility event promoted it after the callback's admission
// decision. It reports whether that session is already admitted.
func (s *State) RecordClientObserverHeaderGap(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client {
		return false
	}
	tc.observerHeaderGap = true
	return !tc.ObservabilityOnly
}

// RecordClientProtocolPoint records point as the latest roll-forward or
// rollback point of session.
func (s *State) RecordClientProtocolPoint(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
	point ocommon.Point,
) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client {
		return
	}
	tc.protocolPoint = ocommon.Point{
		Slot: point.Slot,
		Hash: cloneBytes(point.Hash),
	}
	tc.protocolPointSet = true
	// Judged against the history as it was before the rollback truncates it.
	if tc.verifiedPointSet && !tc.keepsVerifiedPoint(point) {
		tc.verifiedPoint = ocommon.Point{}
		tc.verifiedPointSet = false
	}
	tc.rollBackProtocolHeaders(tc.protocolPoint)
}

// keepsVerifiedPoint reports whether the verified point is still on the
// session's chain once the session moves to point: point is the verified point
// itself, or a retained header above it. Every retained header above the
// verified point descends from it, since a move to a point outside the history
// replaces both.
func (tc *TrackedClient) keepsVerifiedPoint(point ocommon.Point) bool {
	if point.Slot == tc.verifiedPoint.Slot {
		return bytes.Equal(point.Hash, tc.verifiedPoint.Hash)
	}
	return point.Slot > tc.verifiedPoint.Slot && tc.retainsHeader(point)
}

// retainsHeader reports whether point is in the retained delivered chain.
func (tc *TrackedClient) retainsHeader(point ocommon.Point) bool {
	return slices.ContainsFunc(tc.protocolHeaders, func(h protocolHeader) bool {
		return h.parent.Slot == point.Slot && bytes.Equal(h.hash, point.Hash)
	})
}

// RecordClientVerifiedPoint records that point, which session has delivered or
// rolled back to, is on the local chain. An older point than the one already
// recorded is ignored. The local chain can still withdraw the point, so a
// reader has to check it there again.
func (s *State) RecordClientVerifiedPoint(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
	point ocommon.Point,
) {
	if len(point.Hash) == 0 {
		return
	}
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client {
		return
	}
	if tc.verifiedPointSet && point.Slot < tc.verifiedPoint.Slot {
		return
	}
	tc.verifiedPoint = ocommon.NewPoint(point.Slot, cloneBytes(point.Hash))
	tc.verifiedPointSet = true
}

// ClientVerifiedPoint returns the newest point on the chain delivered by
// connId that was found on the local chain, and false when there is none.
func (s *State) ClientVerifiedPoint(
	connId ouroboros.ConnectionId,
) (ocommon.Point, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	if tc == nil || !tc.verifiedPointSet {
		return ocommon.Point{}, false
	}
	return ocommon.NewPoint(
		tc.verifiedPoint.Slot,
		cloneBytes(tc.verifiedPoint.Hash),
	), true
}

// protocolHeader is one header of a session's delivered header chain, as
// SlotFollowsParent needs it.
type protocolHeader struct {
	hash   []byte
	parent chain.SlotParent
}

// rollBackProtocolHeaders truncates the delivered header chain at point. A
// point the chain no longer holds keeps only its slot: a peer chooses the
// point it rolls back to, but the next header must still follow that slot.
func (tc *TrackedClient) rollBackProtocolHeaders(point ocommon.Point) {
	if point.Slot == 0 && len(point.Hash) == 0 {
		tc.protocolHeaders = nil
		return
	}
	for i, h := range slices.Backward(tc.protocolHeaders) {
		if h.parent.Slot == point.Slot && bytes.Equal(h.hash, point.Hash) {
			tc.protocolHeaders = tc.protocolHeaders[:i+1]
			return
		}
	}
	tc.protocolHeaders = append(tc.protocolHeaders[:0], protocolHeader{
		hash:   point.Hash,
		parent: chain.SlotParent{Slot: point.Slot},
	})
}

// RecordClientRollForward records the point of a roll-forward header as the
// latest protocol point of session and appends the header, with its era and
// whether it is a Byron epoch boundary block, to the session's delivered
// header chain, keeping at most limit headers.
func (s *State) RecordClientRollForward(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
	point ocommon.Point,
	eraId uint8,
	boundary bool,
	limit int,
) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client {
		return
	}
	hash := cloneBytes(point.Hash)
	tc.protocolPoint = ocommon.Point{Slot: point.Slot, Hash: hash}
	tc.protocolPointSet = true
	tc.protocolHeaders = append(tc.protocolHeaders, protocolHeader{
		hash: hash,
		parent: chain.SlotParent{
			Slot:     point.Slot,
			EraId:    eraId,
			Boundary: boundary,
			Known:    true,
		},
	})
	limit = max(limit, 1)
	if excess := len(tc.protocolHeaders) - limit; excess > 0 {
		tc.protocolHeaders = tc.protocolHeaders[excess:]
	}
}

// ClientRollForwardParent returns the hash of the header or rollback point
// session's next roll-forward header extends, and that parent as
// SlotFollowsParent needs it. ok is false before the first roll-forward or
// rollback and after a rollback to the origin.
func (s *State) ClientRollForwardParent(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
) (hash []byte, parent chain.SlotParent, ok bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client || len(tc.protocolHeaders) == 0 {
		return nil, chain.SlotParent{}, false
	}
	last := tc.protocolHeaders[len(tc.protocolHeaders)-1]
	return cloneBytes(last.hash), last.parent, true
}

// ClientProtocolPoint returns the latest roll-forward or rollback point of a
// tracked client, and false before the client has sent either.
func (s *State) ClientProtocolPoint(
	connId ouroboros.ConnectionId,
) (ocommon.Point, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	if tc == nil || !tc.protocolPointSet {
		return ocommon.Point{}, false
	}
	return ocommon.Point{
		Slot: tc.protocolPoint.Slot,
		Hash: cloneBytes(tc.protocolPoint.Hash),
	}, true
}

// ClientProtocolChainContains reports whether point remains on the ordered
// protocol cursor delivered by connId. A rollback replaces any history that
// does not lead to its point, so a match proves that subsequent roll-forwards
// continue from point even when ledger admission has not caught up yet.
func (s *State) ClientProtocolChainContains(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	if tc == nil {
		return false
	}
	for _, h := range tc.protocolHeaders {
		if h.parent.Slot == point.Slot && bytes.Equal(h.hash, point.Hash) {
			return true
		}
	}
	return false
}

// ClientProtocolChainFrom returns the first point at or after slot on the
// ordered protocol cursor delivered by connId, and false when it holds none.
// The history is bounded and starts at the last intersection or rollback it
// does not hold, so the peer may have earlier blocks at or after slot that are
// no longer retained. The point is the peer's claim alone: whether another
// block is its ancestor has to be read from a chain that holds both.
func (s *State) ClientProtocolChainFrom(
	connId ouroboros.ConnectionId,
	slot uint64,
) (ocommon.Point, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	if tc == nil {
		return ocommon.Point{}, false
	}
	i := slices.IndexFunc(tc.protocolHeaders, func(h protocolHeader) bool {
		return h.parent.Slot >= slot
	})
	if i < 0 {
		return ocommon.Point{}, false
	}
	h := tc.protocolHeaders[i]
	return ocommon.NewPoint(h.parent.Slot, cloneBytes(h.hash)), true
}

// ClientObserverHeaderGap reports whether this session skipped observer headers.
func (s *State) ClientObserverHeaderGap(connId ouroboros.ConnectionId) bool {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc := s.trackedClients[connId]
	return tc != nil && tc.observerHeaderGap
}

// ClearClientObserverHeaderGap clears session's gap after its protocol cursor
// returns to a known applied intersection. Role changes alone cannot clear it.
func (s *State) ClearClientObserverHeaderGap(
	connId ouroboros.ConnectionId,
	session ClientSessionToken,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc := s.trackedClients[connId]
	if tc == nil || tc != session.client || !tc.observerHeaderGap {
		return false
	}
	tc.observerHeaderGap = false
	return true
}

// ClientObservabilityOnly reports whether a tracked client is currently
// observability-only. The second return value reports whether the client exists.
func (s *State) ClientObservabilityOnly(
	connId ouroboros.ConnectionId,
) (bool, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false, false
	}
	return tc.ObservabilityOnly, true
}

// ClientStartedAsOutbound reports whether a tracked client was
// registered as an outbound connection. The second return value
// reports whether the client exists.
func (s *State) ClientStartedAsOutbound(
	connId ouroboros.ConnectionId,
) (bool, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false, false
	}
	return tc.StartedAsOutbound, true
}

// SetClientStartedAsOutbound updates the recorded connection
// direction for an existing tracked client. This is used when a
// ConnectionId collision causes a new physical connection to replace
// an older tracked connection under the same ID.
func (s *State) SetClientStartedAsOutbound(
	connId ouroboros.ConnectionId,
	startedAsOutbound bool,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false
	}
	tc.StartedAsOutbound = startedAsOutbound
	return true
}

// RecordClientAdvertisedTip stores the tip in a client's latest chainsync
// message and reports whether that tip is stale now.
func (s *State) RecordClientAdvertisedTip(
	connId ouroboros.ConnectionId,
	tip ochainsync.Tip,
) bool {
	s.clientConnIdMutex.Lock()
	if tc, exists := s.trackedClients[connId]; exists {
		tc.advertisedTip = tip
		tc.advertisedTipKnown = true
		tc.advertisedTipSeq++
	}
	s.clientConnIdMutex.Unlock()
	return s.advertisedTipStale(tip)
}

func (s *State) advertisedTipStale(tip ochainsync.Tip) bool {
	return s.config.AdvertisedTipStale != nil &&
		s.config.AdvertisedTipStale(tip)
}

// clientAdvertisedTipStale judges a client's latest advertised tip now and
// returns the sequence number of the tip it judged. A client that has
// advertised nothing yet is not stale.
func (s *State) clientAdvertisedTipStale(
	connId ouroboros.ConnectionId,
) (bool, uint64) {
	var tip ochainsync.Tip
	var seq uint64
	known := false
	s.clientConnIdMutex.RLock()
	if tc, exists := s.trackedClients[connId]; exists && tc != nil {
		tip, known = tc.advertisedTip, tc.advertisedTipKnown
		seq = tc.advertisedTipSeq
	}
	s.clientConnIdMutex.RUnlock()
	return known && s.advertisedTipStale(tip), seq
}

// DemoteStaleAdvertisingClients moves every eligible client whose latest
// advertised tip is stale to observation, and returns those clients. A peer
// idle at its own tip sends no message when the wall clock carries that tip
// past the threshold, so without this sweep it would keep its slot. A client
// that advertises a new tip while the sweep is judging its old one is left for
// the handler of that message to decide.
func (s *State) DemoteStaleAdvertisingClients() []ouroboros.ConnectionId {
	if s.config.AdvertisedTipStale == nil {
		return nil
	}
	type candidate struct {
		connId ouroboros.ConnectionId
		tip    ochainsync.Tip
		seq    uint64
	}
	s.clientConnIdMutex.RLock()
	candidates := make([]candidate, 0, len(s.trackedClients))
	for id, tc := range s.trackedClients {
		if !tc.ObservabilityOnly && tc.advertisedTipKnown {
			candidates = append(
				candidates,
				candidate{id, tc.advertisedTip, tc.advertisedTipSeq},
			)
		}
	}
	s.clientConnIdMutex.RUnlock()
	var demoted []ouroboros.ConnectionId
	for _, c := range candidates {
		if s.advertisedTipStale(c.tip) &&
			s.setClientObservabilityOnly(c.connId, true, &c.seq, true) {
			demoted = append(demoted, c.connId)
		}
	}
	return demoted
}

// SetClientObservabilityOnly toggles whether a tracked client participates in
// the eligible chainsync pool. Promoting an observability-only client back into
// the eligible pool respects MaxClients: when the pool is full a configured
// root displaces a non-root client, and any other client remains
// observability-only and this method returns false. A client whose latest
// advertised tip is stale also remains observability-only and returns false.
// Demoting an eligible client hands the freed slot to another connected root
// that is observing.
func (s *State) SetClientObservabilityOnly(
	connId ouroboros.ConnectionId,
	observabilityOnly bool,
) bool {
	var judgedTipSeq *uint64
	if !observabilityOnly && s.config.AdvertisedTipStale != nil {
		stale, seq := s.clientAdvertisedTipStale(connId)
		if stale {
			return false
		}
		judgedTipSeq = &seq
	}
	return s.setClientObservabilityOnly(
		connId,
		observabilityOnly,
		judgedTipSeq,
		true,
	)
}

// YieldClientSlot demotes an eligible client to observability-only and leaves
// the freed slot for the caller's own claimant. Unlike
// SetClientObservabilityOnly it does not hand the slot to an observing root: a
// caller yielding a slot for a specific peer would otherwise see the slot go
// to another root, which can itself be one the caller must yield. It reports
// whether the client is tracked and now observability-only.
func (s *State) YieldClientSlot(connId ouroboros.ConnectionId) bool {
	return s.setClientObservabilityOnly(connId, true, nil, false)
}

// setClientObservabilityOnly applies a role change. A non-nil judgedTipSeq
// names the advertised tip the change was decided on, and the change is refused
// if the client has since advertised another: the staleness judgement runs
// outside clientConnIdMutex, so the tip can be replaced after the verdict. A
// demotion hands its freed slot to an observing root only when promoteRoot is
// set.
func (s *State) setClientObservabilityOnly(
	connId ouroboros.ConnectionId,
	observabilityOnly bool,
	judgedTipSeq *uint64,
	promoteRoot bool,
) bool {
	var notifyType event.EventType
	var notify *event.Event
	var preempted *ClientRemovedEvent
	var freedSlot, promoted bool
	ok := func() bool {
		s.clientConnIdMutex.Lock()
		defer s.clientConnIdMutex.Unlock()

		tc, exists := s.trackedClients[connId]
		if !exists {
			return false
		}
		if !observabilityOnly && tc.Status == ClientStatusFailed {
			return false
		}
		if tc.ObservabilityOnly == observabilityOnly {
			return true
		}
		if judgedTipSeq != nil && tc.advertisedTipSeq != *judgedTipSeq {
			return false
		}
		if !observabilityOnly &&
			s.config.MaxClients > 0 &&
			s.eligibleClientCountLocked() >= s.config.MaxClients {
			var ok bool
			if preempted, ok = s.preemptForRootLocked(connId); !ok {
				return false
			}
		}

		wasPrimary := s.activeClientConnId != nil &&
			*s.activeClientConnId == connId
		wasEligible := !tc.ObservabilityOnly
		tc.ObservabilityOnly = observabilityOnly
		freedSlot = wasEligible && observabilityOnly
		promoted = !wasEligible && !observabilityOnly
		if wasPrimary && observabilityOnly {
			s.activeClientConnId = nil
		}
		if observabilityOnly && s.pendingClientConnId != nil &&
			*s.pendingClientConnId == connId {
			s.pendingClientConnId = nil
		}

		if s.eventBus != nil && wasEligible && observabilityOnly {
			notifyType = ClientRemovedEventType
			evt := event.NewEvent(ClientRemovedEventType, ClientRemovedEvent{
				ConnId:       connId,
				TotalClients: s.eligibleClientCountLocked(),
				WasPrimary:   wasPrimary,
			})
			notify = &evt
		}
		if s.eventBus != nil && !wasEligible && !observabilityOnly {
			notifyType = ClientAddedEventType
			evt := event.NewEvent(ClientAddedEventType, ClientAddedEvent{
				ConnId:       connId,
				TotalClients: s.eligibleClientCountLocked(),
			})
			notify = &evt
		}
		return true
	}()
	s.publishClientRemoved(preempted)
	if notify != nil {
		s.publishAsyncDetached(notifyType, *notify)
	}
	if promoted {
		s.promotionWaits.wake(connId)
	}
	if freedSlot && promoteRoot {
		s.promoteObservedRoot(connId)
	}
	return ok
}

// preemptForRootLocked frees one eligible slot for connId when it is a
// configured root or, while corroboration is in effect, a corroboration
// witness candidate. A candidate is a peer with a corroboration identity that
// no other ingress client already carries: Genesis selection counts an
// identity once, so a second connection of the same identity adds no witness.
// The longest-idle client that is neither a root nor the active one becomes
// observability-only and stays connected. A candidate displaces only a client
// that has no identity or shares its identity with another ingress client, so
// every client it displaces lacks an identity or is a duplicate, and a
// duplicate cannot reclaim a slot while its identity is represented, so
// displacement cannot cycle. A root may also displace the only ingress client
// of an identity, so root capacity does not depend on corroboration state.
// Identity-less victims are taken before duplicates, and duplicates before
// distinct identities. It reports false when connId has no claim or no client
// can be displaced.
// Caller must hold clientConnIdMutex.
func (s *State) preemptForRootLocked(
	connId ouroboros.ConnectionId,
) (*ClientRemovedEvent, bool) {
	ingressIdentities := s.ingressIdentityCountsLocked()
	root := s.isRoot(connId)
	if !root {
		identity := s.corroborationIdentity(connId)
		if identity == "" || ingressIdentities[identity] > 0 {
			return nil, false
		}
	}
	// Victim rank: identity-less, then duplicate identity, then the sole
	// ingress client of an identity, which only a root may displace.
	const (
		rankIdentityLess = iota
		rankDuplicate
		rankDistinct
	)
	var victim *TrackedClient
	victimRank := 0
	for id, tc := range s.trackedClients {
		if tc.ObservabilityOnly ||
			(s.activeClientConnId != nil && *s.activeClientConnId == id) ||
			s.isRoot(id) {
			continue
		}
		rank := rankIdentityLess
		if identity := s.corroborationIdentity(id); identity != "" {
			rank = rankDuplicate
			if ingressIdentities[identity] < 2 {
				if !root {
					continue
				}
				rank = rankDistinct
			}
		}
		if victim == nil ||
			rank < victimRank ||
			(rank == victimRank &&
				tc.LastActivity.Before(victim.LastActivity)) {
			victim = tc
			victimRank = rank
		}
	}
	if victim == nil {
		return nil, false
	}
	victim.ObservabilityOnly = true
	if s.eventBus == nil {
		return nil, true
	}
	return &ClientRemovedEvent{
		ConnId:       victim.ConnId,
		TotalClients: s.eligibleClientCountLocked(),
	}, true
}

// ingressIdentityCountsLocked counts the corroboration identities carried by
// clients that currently hold an ingress slot. Caller must hold
// clientConnIdMutex.
func (s *State) ingressIdentityCountsLocked() map[string]int {
	counts := make(map[string]int)
	for id, tc := range s.trackedClients {
		if tc.ObservabilityOnly {
			continue
		}
		if identity := s.corroborationIdentity(id); identity != "" {
			counts[identity]++
		}
	}
	return counts
}

func (s *State) isRoot(connId ouroboros.ConnectionId) bool {
	return s.config.IsRoot != nil && s.config.IsRoot(connId)
}

func (s *State) corroborationIdentity(connId ouroboros.ConnectionId) string {
	if s.config.CorroborationIdentity == nil {
		return ""
	}
	return s.config.CorroborationIdentity(connId)
}

func (s *State) publishClientRemoved(removed *ClientRemovedEvent) {
	if removed == nil {
		return
	}
	s.publishAsyncDetached(
		ClientRemovedEventType,
		event.NewEvent(ClientRemovedEventType, *removed),
	)
}

// UpdateClientTip updates the cursor, tip, and activity
// tracking for a tracked client, and performs header
// deduplication. Returns true if the header at this point is
// new (not a duplicate).
func (s *State) UpdateClientTip(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) bool {
	if !s.updateTrackedClientTip(connId, point, tip) {
		return true
	}
	return s.RecordHeaderForDedup(connId, point)
}

// UpdateClientTipWithoutDedup updates the cursor, tip, and activity tracking
// for a tracked client without recording the header in the shared dedup cache.
// The Ouroboros ingress path calls it after ledger admission so selection
// handoffs only observe a cursor backed by an accepted header. It reports
// whether the client was still tracked and updated.
func (s *State) UpdateClientTipWithoutDedup(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) bool {
	return s.updateTrackedClientTip(connId, point, tip)
}

// AdmitClientTip records an admitted cursor and tip after RecordClientDelivery
// has already accounted for the header's delivery.
func (s *State) AdmitClientTip(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false
	}
	point.Hash = cloneBytes(point.Hash)
	tip.Point.Hash = cloneBytes(tip.Point.Hash)
	tc.Cursor = point
	tc.Tip = tip
	return true
}

// RecordHeldClientTip records the tip a tracked client reported while network
// ingest is held. It moves neither the admitted cursor nor the delivery
// watermark, since the header itself was dropped, but it refreshes the stall
// clock: the peer is delivering. It reports whether the client is tracked.
func (s *State) RecordHeldClientTip(
	connId ouroboros.ConnectionId,
	tip ochainsync.Tip,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false
	}
	tip.Point.Hash = cloneBytes(tip.Point.Hash)
	tc.Tip = tip
	tc.LastActivity = s.now()
	if tc.Status == ClientStatusStalled {
		tc.Status = ClientStatusSyncing
	}
	return true
}

// SetNetworkIngestHeld records that network ingest is now held or released.
// Holding marks every tracked client, and every client tracked until the
// release; a release stops marking new clients but leaves the marks, which
// last until each client is removed.
func (s *State) SetNetworkIngestHeld(held bool) {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	s.ingestHeld = held
	if !held {
		return
	}
	for _, tc := range s.trackedClients {
		if !tc.ingestHeld {
			tc.ingestHeld = true
			s.ingestHeldClients.Add(1)
		}
	}
}

// ConnectionIngestHeld reports whether connId is a tracked client marked by
// SetNetworkIngestHeld.
func (s *State) ConnectionIngestHeld(connId ouroboros.ConnectionId) bool {
	if s.ingestHeldClients.Load() == 0 {
		return false
	}
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc, exists := s.trackedClients[connId]
	return exists && tc != nil && tc.ingestHeld
}

// PeerTipSlot returns the highest tip slot any tracked, ingress-eligible
// client has reported, and false when none has reported a tip. An
// observability-only client is excluded, so a random inbound peer cannot
// inflate it.
func (s *State) PeerTipSlot() (uint64, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	var (
		best  uint64
		found bool
	)
	for _, tc := range s.trackedClients {
		if tc.ObservabilityOnly || len(tc.Tip.Point.Hash) == 0 {
			continue
		}
		if !found || tc.Tip.Point.Slot > best {
			best = tc.Tip.Point.Slot
			found = true
		}
	}
	return best, found
}

// RecordClientDelivery counts a header delivered by a tracked client without
// moving its admitted cursor or tip. A delivery refreshes the
// stall clock only when it advances the client's delivery watermark, so replay
// of one valid header cannot keep an otherwise stalled client eligible.
func (s *State) RecordClientDelivery(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false
	}
	s.recordClientDeliveryLocked(tc, point)
	return true
}

func (s *State) recordClientDeliveryLocked(
	tc *TrackedClient,
	point ocommon.Point,
) {
	tc.HeadersRecv++
	s.activatePendingClientLocked(tc)
	if tc.deliverySeen && point.Slot <= tc.deliveryWatermark.Slot {
		return
	}
	setDeliveryWatermark(tc, point)
	tc.LastActivity = s.now()
	if tc.Status == ClientStatusStalled {
		tc.Status = ClientStatusSyncing
	}
}

// AdmitDeferredClientTip admits a header whose admission was deferred and
// that the node has since applied, as the client's cursor and tip. When
// recordDelivery is set it first accounts for the delivery as
// RecordClientDelivery does; callers clear it when RecordClientDelivery
// already counted the header. It changes nothing when the client's cursor is
// already at or past point's slot, so a stale deferral cannot move back a
// cursor that a later header advanced. It reports whether the cursor moved.
func (s *State) AdmitDeferredClientTip(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
	recordDelivery bool,
) bool {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists || tc.Cursor.Slot >= point.Slot {
		return false
	}
	if recordDelivery {
		s.recordClientDeliveryLocked(tc, point)
	}
	point.Hash = cloneBytes(point.Hash)
	tip.Point.Hash = cloneBytes(tip.Point.Hash)
	tc.Cursor = point
	tc.Tip = tip
	return true
}

// UpdateClientRollback updates an existing client's cursor, advertised tip,
// activity, and syncing status atomically. Rollbacks do not count as delivered
// headers or enter the header deduplication cache.
func (s *State) UpdateClientRollback(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) bool {
	active := s.patienceActive()
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return false
	}
	// A rollback to the cursor the peer already sits at moves nothing, so it
	// must not refresh the stall clock or clear a stalled status; otherwise a
	// peer can repeat it indefinitely and look alive.
	noOp := tc.Cursor.Slot == point.Slot &&
		bytes.Equal(tc.Cursor.Hash, point.Hash)
	point.Hash = cloneBytes(point.Hash)
	tip.Point.Hash = cloneBytes(tip.Point.Hash)
	tc.Cursor = point
	tc.Tip = tip
	setDeliveryWatermark(tc, point)
	if !noOp {
		tc.LastActivity = s.now()
		if tc.Status != ClientStatusFailed {
			tc.Status = ClientStatusSyncing
		}
	}
	s.resumePatienceAfterRollbackLocked(tc, point, tip, active)
	return true
}

// RecordHeaderForDedup records a tracked header in the shared cross-peer
// deduplication and fork-detection cache. Callers that update the tracked tip
// before a synchronous selection decision use this after the apply gate, so a
// withheld Genesis header cannot suppress a later eligible delivery.
func (s *State) RecordHeaderForDedup(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	isNew := s.processHeader(connId, point)
	// Prune stale observations on the normal progress path so the dedup cache
	// stays bounded over long-running nodes.
	s.maybePruneSeenHeaders()
	return isNew
}

// RecordHeader records a header in the cross-peer deduplication cache after
// the caller has completed any synchronous eligibility checks.
func (s *State) RecordHeader(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	isNew := s.processHeader(connId, point)
	s.maybePruneSeenHeaders()
	return isNew
}

// RewindTrackedClientsTo rewinds tracked client cursors that sit ahead of the
// provided local ledger point. This keeps chainsync client state aligned with
// local rollback/recovery so peers do not strand us in AwaitReply on a stale
// higher cursor.
func (s *State) RewindTrackedClientsTo(
	point ocommon.Point,
) []ouroboros.ConnectionId {
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	var ret []ouroboros.ConnectionId
	for connId, tc := range s.trackedClients {
		if tc.deliverySeen && pointAheadOf(tc.deliveryWatermark, point) {
			setDeliveryWatermark(tc, point)
		}
		if !pointAheadOf(tc.Cursor, point) {
			continue
		}
		tc.Cursor = ocommon.Point{
			Slot: point.Slot,
			Hash: cloneBytes(point.Hash),
		}
		if tc.Status != ClientStatusFailed {
			tc.Status = ClientStatusSyncing
		}
		tc.LastActivity = s.now()
		ret = append(ret, connId)
	}
	return ret
}

// RecordObservedHeader stores raw per-connection header ancestry before
// cross-peer dedup can suppress delivery into the ledger queue. A zero
// verification generation marks raw ancestry, including observer deliveries;
// ledger fork resolution can use it only as candidate-path input and must
// validate the complete linked path before caching a verdict.
func (s *State) RecordObservedHeader(h ObservedHeader) {
	s.recordObservedHeader(h, nil, 0)
}

// RecordObservedHeaderForSession stores ancestry only while session still owns
// the tracked connection. Delayed validation cannot populate a replacement
// bearer that reuses the same connection ID.
func (s *State) RecordObservedHeaderForSession(
	session ClientSessionToken,
	h ObservedHeader,
) {
	s.recordObservedHeader(h, &session, 0)
}

// RecordAuthenticatedDeliveryForSession remembers an authenticated delivery
// inside the existing bounded history without authorizing its raw ancestry.
func (s *State) RecordAuthenticatedDeliveryForSession(
	session ClientSessionToken,
	h ObservedHeader,
) {
	generation := h.HeaderCryptoVerificationGeneration
	if generation == 0 {
		return
	}
	h.HeaderCryptoVerificationGeneration = 0
	s.recordObservedHeader(h, &session, generation)
}

func (s *State) recordObservedHeader(
	h ObservedHeader,
	session *ClientSessionToken,
	deliveryGeneration uint64,
) {
	if h.BlockHeader == nil || len(h.Point.Hash) == 0 {
		return
	}
	prevHash := h.BlockHeader.PrevHash().Bytes()
	if len(prevHash) == 0 {
		return
	}

	// A raw header callback can still be in flight when the connection is
	// removed. RemoveClientConnId deletes the tracked client and clears this
	// history under clientConnIdMutex, so the tracked check is held across
	// the observed-header write in the same order: a late callback for a
	// connection that is gone would otherwise recreate an entry that nothing
	// removes again, leaking one per disconnect.
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	client := s.trackedClients[h.ConnectionId]
	if client == nil || (session != nil && client != session.client) {
		return
	}

	s.observedHeadersMutex.Lock()
	defer s.observedHeadersMutex.Unlock()

	chainHistory := s.observedHeaders[h.ConnectionId]
	if chainHistory == nil {
		chainHistory = &observedHeaderChain{
			order: make([]string, 0, maxObservedHeadersPerConn),
			byHash: make(map[string]observedHeaderRecord,
				maxObservedHeadersPerConn),
		}
		s.observedHeaders[h.ConnectionId] = chainHistory
	}

	hashKey := hex.EncodeToString(h.Point.Hash)
	if existing, exists := chainHistory.byHash[hashKey]; exists {
		if h.HeaderCryptoVerificationGeneration != 0 {
			existing.header.HeaderCryptoVerificationGeneration = h.HeaderCryptoVerificationGeneration
		}
		if deliveryGeneration != 0 {
			existing.deliveryGeneration = deliveryGeneration
			chainHistory.authenticatedHead = hashKey
		}
		chainHistory.byHash[hashKey] = existing
		return
	}
	recordBytes := observedHeaderRecordOverhead + len(h.BlockHeader.Cbor())
	if recordBytes > maxObservedHeaderBytesPerConn {
		if len(chainHistory.order) == 0 {
			delete(s.observedHeaders, h.ConnectionId)
		}
		return
	}
	h.Point.Hash = cloneBytes(h.Point.Hash)
	h.Tip.Point.Hash = cloneBytes(h.Tip.Point.Hash)
	chainHistory.order = append(chainHistory.order, hashKey)
	chainHistory.byHash[hashKey] = observedHeaderRecord{
		header:             h,
		prevHash:           append([]byte(nil), prevHash...),
		bytes:              recordBytes,
		deliveryGeneration: deliveryGeneration,
	}
	if deliveryGeneration != 0 {
		chainHistory.authenticatedHead = hashKey
	}
	chainHistory.retainedBytes += recordBytes
	s.observedHeaderBytes += recordBytes
	limit := s.observedHeaderLimit()
	for len(chainHistory.order) > limit ||
		chainHistory.retainedBytes > maxObservedHeaderBytesPerConn {
		s.evictOldestObservedHeaderLocked(chainHistory)
	}
	for s.observedHeaderBytes > maxObservedHeaderBytesTotal {
		largest := s.largestObservedHeaderChainLocked()
		if largest == nil {
			break
		}
		s.evictOldestObservedHeaderLocked(largest)
	}
}

// evictOldestObservedHeaderLocked drops the oldest retained header of
// chainHistory. Caller must hold observedHeadersMutex for writing.
func (s *State) evictOldestObservedHeaderLocked(
	chainHistory *observedHeaderChain,
) {
	evictKey := chainHistory.order[0]
	chainHistory.order = chainHistory.order[1:]
	if record, ok := chainHistory.byHash[evictKey]; ok {
		chainHistory.retainedBytes -= record.bytes
		s.observedHeaderBytes -= record.bytes
		delete(chainHistory.byHash, evictKey)
	}
}

// largestObservedHeaderChainLocked returns the connection history retaining
// the most bytes. Trimming the largest history first under total pressure
// leaves every connection an equal share rather than letting one dense peer
// evict the others' ancestry. It returns nil when no history retains a
// header, so a caller looping on the total budget cannot spin on an empty
// map. Caller must hold observedHeadersMutex.
func (s *State) largestObservedHeaderChainLocked() *observedHeaderChain {
	var largest *observedHeaderChain
	for _, chainHistory := range s.observedHeaders {
		if len(chainHistory.order) == 0 {
			continue
		}
		if largest == nil ||
			chainHistory.retainedBytes > largest.retainedBytes {
			largest = chainHistory
		}
	}
	return largest
}

func (s *State) observedHeaderLimit() int {
	if s.config.ObservedHeaderLimitFunc != nil {
		if limit := s.config.ObservedHeaderLimitFunc(); limit > 0 {
			return limit
		}
	}
	return maxObservedHeadersPerConn
}

// LookupObservedHeader returns a previously observed header for the given
// connection/hash pair, along with its prev-hash ancestry.
func (s *State) LookupObservedHeader(
	connId ouroboros.ConnectionId,
	hash []byte,
) (ObservedHeader, []byte, bool) {
	s.observedHeadersMutex.RLock()
	defer s.observedHeadersMutex.RUnlock()

	chainHistory := s.observedHeaders[connId]
	if chainHistory == nil {
		return ObservedHeader{}, nil, false
	}
	record, ok := chainHistory.byHash[hex.EncodeToString(hash)]
	if !ok {
		return ObservedHeader{}, nil, false
	}
	record.header.Point.Hash = cloneBytes(record.header.Point.Hash)
	record.header.Tip.Point.Hash = cloneBytes(record.header.Tip.Point.Hash)
	return record.header, append([]byte(nil), record.prevHash...), true
}

// LatestAuthenticatedDeliveryForSession returns the last authenticated
// delivery only while its original bearer and bounded history still retain
// it. Its generation records past authentication, not a current verdict.
func (s *State) LatestAuthenticatedDeliveryForSession(
	session ClientSessionToken,
	connId ouroboros.ConnectionId,
) (ObservedHeader, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	client := s.trackedClients[connId]
	if client == nil || client != session.client {
		return ObservedHeader{}, false
	}
	s.observedHeadersMutex.RLock()
	defer s.observedHeadersMutex.RUnlock()
	history := s.observedHeaders[connId]
	if history == nil {
		return ObservedHeader{}, false
	}
	record, ok := history.byHash[history.authenticatedHead]
	if !ok || record.deliveryGeneration == 0 {
		return ObservedHeader{}, false
	}
	h := record.header
	h.Point.Hash = cloneBytes(h.Point.Hash)
	h.Tip.Point.Hash = cloneBytes(h.Tip.Point.Hash)
	h.HeaderCryptoVerificationGeneration = record.deliveryGeneration
	return h, true
}

func (s *State) clearObservedHeaderHistory(
	connId ouroboros.ConnectionId,
) {
	s.observedHeadersMutex.Lock()
	defer s.observedHeadersMutex.Unlock()
	if chainHistory := s.observedHeaders[connId]; chainHistory != nil {
		s.observedHeaderBytes -= chainHistory.retainedBytes
	}
	delete(s.observedHeaders, connId)
}

func (s *State) ClearObservedHeaderHistory(
	connId ouroboros.ConnectionId,
) {
	s.clearObservedHeaderHistory(connId)
}

// ClearObservedHeaderHistoryFrom removes a rejected header and every header
// observed after it while retaining the earlier candidate prefix. Entries
// with no current verdict remain untrusted and are revalidated when used. When
// the rejected hash is not retained, removal starts at the first retained
// header at or beyond the point's slot; if none exists, the history is kept.
func (s *State) ClearObservedHeaderHistoryFrom(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) {
	s.observedHeadersMutex.Lock()
	defer s.observedHeadersMutex.Unlock()

	chainHistory := s.observedHeaders[connId]
	if chainHistory == nil {
		return
	}
	index := slices.Index(chainHistory.order, hex.EncodeToString(point.Hash))
	if index < 0 {
		index = slices.IndexFunc(chainHistory.order, func(hashKey string) bool {
			record, ok := chainHistory.byHash[hashKey]
			return ok && record.header.Point.Slot >= point.Slot
		})
		if index < 0 {
			return
		}
	}
	s.trimObservedHeaderHistoryLocked(connId, chainHistory, index)
}

// trimObservedHeaderHistoryLocked removes the retained headers of connId from
// order index onward. Caller must hold observedHeadersMutex for writing.
func (s *State) trimObservedHeaderHistoryLocked(
	connId ouroboros.ConnectionId,
	chainHistory *observedHeaderChain,
	index int,
) {
	for _, hashKey := range chainHistory.order[index:] {
		if record, ok := chainHistory.byHash[hashKey]; ok {
			chainHistory.retainedBytes -= record.bytes
			s.observedHeaderBytes -= record.bytes
			delete(chainHistory.byHash, hashKey)
		}
	}
	if index == 0 {
		delete(s.observedHeaders, connId)
		return
	}
	chainHistory.order = append([]string(nil), chainHistory.order[:index]...)
	if _, retained := chainHistory.byHash[chainHistory.authenticatedHead]; !retained {
		chainHistory.authenticatedHead = ""
		for _, key := range slices.Backward(chainHistory.order) {
			if chainHistory.byHash[key].deliveryGeneration != 0 {
				chainHistory.authenticatedHead = key
				break
			}
		}
	}
}

// ClearObservedHeaderHistoryAfter removes every header observed after point
// while retaining point itself and its ancestry, as a peer that re-intersects
// at point rolls back to it. When point's hash is not retained, removal starts
// at the first retained header above its slot. Retained headers keep their
// verification generations: they are unchanged ancestry, not new evidence.
func (s *State) ClearObservedHeaderHistoryAfter(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) {
	s.observedHeadersMutex.Lock()
	defer s.observedHeadersMutex.Unlock()

	chainHistory := s.observedHeaders[connId]
	if chainHistory == nil {
		return
	}
	index := slices.Index(chainHistory.order, hex.EncodeToString(point.Hash))
	if index >= 0 {
		index++
	} else {
		index = slices.IndexFunc(chainHistory.order, func(hashKey string) bool {
			record, ok := chainHistory.byHash[hashKey]
			return ok && record.header.Point.Slot > point.Slot
		})
	}
	if index < 0 || index >= len(chainHistory.order) {
		return
	}
	s.trimObservedHeaderHistoryLocked(connId, chainHistory, index)
}

func (s *State) updateTrackedClientTip(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) bool {
	s.clientConnIdMutex.Lock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		s.clientConnIdMutex.Unlock()
		return false
	}
	tc.Cursor = point
	tc.Tip = tip
	setDeliveryWatermark(tc, point)
	tc.LastActivity = s.now()
	tc.HeadersRecv++
	s.activatePendingClientLocked(tc)
	if tc.Status == ClientStatusStalled {
		tc.Status = ClientStatusSyncing
	}
	s.clientConnIdMutex.Unlock()
	return true
}

// processHeader checks whether the header at the given point
// has already been seen. If another client reported a different
// hash at the same slot, a fork detection event is emitted.
// Returns true if the header is absent from the bounded deduplication cache.
// Saturated slots retain the first alternatives and the latest header, and
// suppress further fork notifications until the slot is pruned or cleared.
func (s *State) processHeader(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	s.seenHeadersMutex.Lock()
	records := s.seenHeaders[point.Slot]
	// Check if any existing record matches this hash
	for _, rec := range records {
		if bytes.Equal(rec.hash, point.Hash) {
			// Duplicate header, same hash
			s.seenHeadersMutex.Unlock()
			return false
		}
	}
	// New hash at this slot; record it.
	// Clone the hash to avoid aliasing the caller's buffer.
	hashClone := cloneBytes(point.Hash)
	newRec := headerRecord{
		hash:   hashClone,
		connId: connId,
	}
	if len(records) >= maxSeenHeadersPerSlot {
		// Keep the first observations stable, but deduplicate consecutive
		// deliveries of an overflow header too. An unseen header must remain
		// eligible for ledger validation: cache saturation is not invalidity.
		records[len(records)-1] = newRec
		s.seenHeadersMutex.Unlock()
		return true
	}
	s.seenHeaders[point.Slot] = append(records, newRec)
	if point.Slot > s.seenHeadersMaxSlot {
		s.seenHeadersMaxSlot = point.Slot
	}
	s.updateSeenHeadersGaugeLocked()
	// If there was already a different hash at this slot,
	// emit a fork detection event against the first record.
	// Clone the Point.Hash to avoid aliasing the caller's
	// buffer in the event payload.
	var forkEvent *ForkDetectedEvent
	if len(records) > 0 && s.eventBus != nil {
		clonedPoint := ocommon.NewPoint(point.Slot, cloneBytes(point.Hash))
		forkEvent = &ForkDetectedEvent{
			Slot:    point.Slot,
			HashA:   records[0].hash,
			HashB:   hashClone,
			ConnIdA: records[0].connId,
			ConnIdB: connId,
			Point:   clonedPoint,
		}
	}
	s.seenHeadersMutex.Unlock()
	if forkEvent != nil {
		s.publishAsyncDetached(
			ForkDetectedEventType,
			event.NewEvent(ForkDetectedEventType, *forkEvent),
		)
	}
	return true
}

// HeaderPreviouslySeenFromOtherConn reports whether the exact header point was
// already recorded by a different connection. This lets the selected ingress
// peer replay a header first observed elsewhere without also replaying
// same-connection duplicates back into the ledger queue.
func (s *State) HeaderPreviouslySeenFromOtherConn(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	for _, rec := range s.seenHeaders[point.Slot] {
		if !bytes.Equal(rec.hash, point.Hash) {
			continue
		}
		return !trackedConnIdsEqual(rec.connId, connId)
	}
	return false
}

func trackedConnIdsEqual(
	a,
	b ouroboros.ConnectionId,
) bool {
	// Compare each address individually rather than via ConnectionId.String():
	// that method dereferences LocalAddr/RemoteAddr unconditionally and panics
	// when either is nil (e.g. a partial-nil tracked connection id).
	return sameTrackedNetAddr(a.LocalAddr, b.LocalAddr) &&
		sameTrackedNetAddr(a.RemoteAddr, b.RemoteAddr)
}

// sameTrackedNetAddr compares two addresses by string form, treating nil as
// equal only to nil.
func sameTrackedNetAddr(a, b net.Addr) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.String() == b.String()
}

// MarkClientFailed excludes a tracked client until its connection is removed.
func (s *State) MarkClientFailed(connId ouroboros.ConnectionId) bool {
	s.clientConnIdMutex.Lock()
	tc, exists := s.trackedClients[connId]
	if exists {
		tc.Status = ClientStatusFailed
	}
	s.clientConnIdMutex.Unlock()
	if !exists {
		return false
	}
	return s.SetClientObservabilityOnly(connId, true)
}

// MarkClientSynced marks a tracked client as synced (at chain
// tip).
func (s *State) MarkClientSynced(
	connId ouroboros.ConnectionId,
) {
	s.clientConnIdMutex.Lock()
	tc, exists := s.trackedClients[connId]
	var changed bool
	if exists && tc.Status != ClientStatusSynced &&
		tc.Status != ClientStatusFailed {
		tc.Status = ClientStatusSynced
		tc.LastActivity = s.now()
		changed = true
	}
	var slot uint64
	if exists {
		slot = tc.Tip.Point.Slot
	}
	s.clientConnIdMutex.Unlock()
	if changed && s.eventBus != nil {
		s.publishAsyncDetached(
			ClientSyncedEventType,
			event.NewEvent(
				ClientSyncedEventType,
				ClientSyncedEvent{
					ConnId: connId,
					Slot:   slot,
				},
			),
		)
	}
}

// CheckStalledClients scans all tracked clients and marks any that have
// exceeded the stall timeout. It does not change the active connection;
// ChainSelector owns selection, and the recycler closes stalled connections so
// selection can move using the same liveness and eligibility contract.
// Returns the list of connection IDs that were newly marked as stalled.
func (s *State) CheckStalledClients() []ouroboros.ConnectionId {
	s.clientConnIdMutex.Lock()
	now := s.now()
	var stalled []ouroboros.ConnectionId
	var notifications []ClientStalledEvent
	for id, tc := range s.trackedClients {
		if tc.ObservabilityOnly ||
			tc.Status == ClientStatusStalled ||
			tc.Status == ClientStatusFailed {
			continue
		}
		if now.Sub(tc.LastActivity) > s.config.StallTimeout {
			tc.Status = ClientStatusStalled
			stalled = append(stalled, id)
			if s.eventBus != nil {
				notifications = append(notifications, ClientStalledEvent{
					ConnId: id,
					Slot:   tc.Tip.Point.Slot,
				})
			}
		}
	}
	s.clientConnIdMutex.Unlock()
	for _, notification := range notifications {
		s.publishAsyncDetached(
			ClientStalledEventType,
			event.NewEvent(ClientStalledEventType, notification),
		)
	}

	return stalled
}

// GetTrackedClient returns a deep copy of the TrackedClient
// for the given connection ID, or nil if not found. Byte
// slices inside Point.Hash are cloned so the caller cannot
// race with concurrent UpdateClientTip calls.
func (s *State) GetTrackedClient(
	connId ouroboros.ConnectionId,
) *TrackedClient {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc, exists := s.trackedClients[connId]
	if !exists {
		return nil
	}
	// Return a deep copy to avoid races on byte slices
	result := *tc
	result.Cursor.Hash = cloneBytes(tc.Cursor.Hash)
	result.Tip.Point.Hash = cloneBytes(tc.Tip.Point.Hash)
	result.deliveryWatermark.Hash = cloneBytes(tc.deliveryWatermark.Hash)
	result.protocolPoint.Hash = cloneBytes(tc.protocolPoint.Hash)
	result.verifiedPoint.Hash = cloneBytes(tc.verifiedPoint.Hash)
	result.protocolHeaders = nil
	return &result
}

// GetTrackedClients returns deep copies of all tracked
// clients.
func (s *State) GetTrackedClients() []TrackedClient {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	result := make([]TrackedClient, 0, len(s.trackedClients))
	for _, tc := range s.trackedClients {
		cpy := *tc
		cpy.Cursor.Hash = cloneBytes(tc.Cursor.Hash)
		cpy.Tip.Point.Hash = cloneBytes(tc.Tip.Point.Hash)
		cpy.deliveryWatermark.Hash = cloneBytes(tc.deliveryWatermark.Hash)
		cpy.protocolPoint.Hash = cloneBytes(tc.protocolPoint.Hash)
		cpy.verifiedPoint.Hash = cloneBytes(tc.verifiedPoint.Hash)
		cpy.protocolHeaders = nil
		result = append(result, cpy)
	}
	return result
}

// MaxClients returns the configured maximum number of chainsync
// clients.
func (s *State) MaxClients() int {
	return s.config.MaxClients
}

// ClearSeenHeaders removes all entries from the header
// deduplication cache. This should be called on rollback to
// avoid stale entries.
func (s *State) ClearSeenHeaders() {
	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	s.seenHeaders = make(map[uint64][]headerRecord)
	s.seenHeadersMaxSlot = 0
	s.seenHeadersLastPruneCheck = 0
	s.updateSeenHeadersGaugeLocked()
}

// ClearSeenHeadersFrom removes entries from the header deduplication cache
// above the specified slot. This allows a restarted chainsync client
// to replay headers beyond a known-good intersect point after an active-peer
// switch without discarding older fork-detection history.
func (s *State) ClearSeenHeadersFrom(fromSlot uint64) {
	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	for slot := range s.seenHeaders {
		if slot > fromSlot {
			delete(s.seenHeaders, slot)
		}
	}
	// The frontier and prune-check marker must not sit above the highest
	// remaining slot, or the retention window would be measured from a
	// slot that no longer has an observation.
	if s.seenHeadersMaxSlot > fromSlot {
		s.seenHeadersMaxSlot = fromSlot
	}
	if s.seenHeadersLastPruneCheck > s.seenHeadersMaxSlot {
		s.seenHeadersLastPruneCheck = s.seenHeadersMaxSlot
	}
	s.updateSeenHeadersGaugeLocked()
}

// cloneBytes returns a copy of the byte slice, or nil if the
// input is nil.
func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// PruneSeenHeaders removes entries from the header
// deduplication cache for slots older than the given slot.
func (s *State) PruneSeenHeaders(beforeSlot uint64) {
	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	for slot := range s.seenHeaders {
		if slot < beforeSlot {
			delete(s.seenHeaders, slot)
		}
	}
	s.updateSeenHeadersGaugeLocked()
}

// seenHeadersRetention returns the retention window, in slots, for the
// header deduplication cache. A configured override wins; otherwise the
// ledger's current stability window is used, falling back to
// defaultSeenHeadersRetention when no ledger state is available.
func (s *State) seenHeadersRetention() uint64 {
	if s.config.SeenHeadersRetention > 0 {
		return s.config.SeenHeadersRetention
	}
	if s.chainProvider != nil {
		if w := s.chainProvider.StabilityWindow(); w > 0 {
			return w
		}
	}
	return defaultSeenHeadersRetention
}

// maybePruneSeenHeaders drops header deduplication entries for slots that
// have fallen behind the retention window (the Ouroboros stability window
// by default) relative to the highest slot observed. It is invoked on the
// normal header-progress path so a long-running node does not accumulate
// seenHeaders entries without bound. Slots within the retention window are
// always kept so recent duplicate and fork detection are unaffected.
//
// Pruning is rate-limited by seenHeadersPruneInterval: the cache is only
// rescanned after the frontier advances by at least that many slots, which
// keeps the amortized per-header cost negligible and bounds the retained
// cache at roughly retention + seenHeadersPruneInterval slots.
func (s *State) maybePruneSeenHeaders() {
	s.seenHeadersMutex.Lock()
	frontier := s.seenHeadersMaxSlot
	// Rate-limit rescans. The first comparison also guards the unsigned
	// subtraction against a frontier that moved backwards after a clear.
	if frontier >= s.seenHeadersLastPruneCheck &&
		frontier-s.seenHeadersLastPruneCheck < seenHeadersPruneInterval {
		s.seenHeadersMutex.Unlock()
		return
	}
	s.seenHeadersLastPruneCheck = frontier
	s.seenHeadersMutex.Unlock()

	// Resolve the retention window outside seenHeadersMutex: it may take
	// the ledger read lock, and we must not nest locks in that order.
	retention := s.seenHeadersRetention()
	if retention == 0 || frontier <= retention {
		return
	}
	cutoff := frontier - retention

	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	for slot := range s.seenHeaders {
		if slot < cutoff {
			delete(s.seenHeaders, slot)
		}
	}
	s.updateSeenHeadersGaugeLocked()
}

// SeenHeadersLen returns the number of slots currently retained in the
// header deduplication cache. Primarily useful for metrics and tests.
func (s *State) SeenHeadersLen() int {
	s.seenHeadersMutex.Lock()
	defer s.seenHeadersMutex.Unlock()
	return len(s.seenHeaders)
}

// updateSeenHeadersGaugeLocked refreshes the dedup cache size gauge.
// Caller must hold seenHeadersMutex.
func (s *State) updateSeenHeadersGaugeLocked() {
	s.seenHeadersGauge.Set(float64(len(s.seenHeaders)))
}

func (s *State) eligibleClientCountLocked() int {
	count := 0
	for _, tc := range s.trackedClients {
		if !tc.ObservabilityOnly {
			count++
		}
	}
	return count
}

// blockfetchLatencyAlpha is the smoothing factor for the blockfetch
// latency EWMA. A value of 0.2 weights recent samples moderately.
const blockfetchLatencyAlpha = 0.2

// PeersWithBlock returns all tracked connection IDs — excluding
// origin — that have a recorded observed header at the given point.
// Callers use this to identify shadow peers for parallel blockfetch.
func (s *State) PeersWithBlock(
	origin ouroboros.ConnectionId,
	point ocommon.Point,
) []ouroboros.ConnectionId {
	if len(point.Hash) == 0 {
		return nil
	}
	hashKey := hex.EncodeToString(point.Hash)
	s.observedHeadersMutex.RLock()
	defer s.observedHeadersMutex.RUnlock()
	var result []ouroboros.ConnectionId
	for connId, chain := range s.observedHeaders {
		if connId == origin {
			continue
		}
		if _, ok := chain.byHash[hashKey]; ok {
			result = append(result, connId)
		}
	}
	return result
}

// RecordBlockfetchLatency updates the EWMA blockfetch delivery estimate for
// the given connection. The ledger records first-block latency on success and
// the watchdog duration when a request times out before delivering a block.
func (s *State) RecordBlockfetchLatency(
	connId ouroboros.ConnectionId,
	latency time.Duration,
) {
	if latency <= 0 {
		return
	}
	s.clientConnIdMutex.Lock()
	defer s.clientConnIdMutex.Unlock()
	tc, ok := s.trackedClients[connId]
	if !ok {
		return
	}
	tc.blockfetchSampleCount++
	if tc.blockfetchSampleCount == 1 {
		tc.BlockfetchLatencyEWMA = latency
	} else {
		tc.BlockfetchLatencyEWMA = time.Duration(
			float64(latency)*blockfetchLatencyAlpha +
				float64(tc.BlockfetchLatencyEWMA)*(1-blockfetchLatencyAlpha),
		)
	}
	peer, connectionID := blockfetchLatencyMetricLabels(connId)
	s.blockfetchLatencyGauge.WithLabelValues(peer, connectionID).
		Set(tc.BlockfetchLatencyEWMA.Seconds())
}

func blockfetchLatencyMetricLabels(
	connId ouroboros.ConnectionId,
) (string, string) {
	return netAddrLabel(connId.RemoteAddr),
		fmt.Sprintf(
			"%s<->%s",
			netAddrLabel(connId.LocalAddr),
			netAddrLabel(connId.RemoteAddr),
		)
}

func netAddrLabel(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

// BlockfetchLatency returns the blockfetch EWMA for the given
// connection and whether any samples have been recorded.
func (s *State) BlockfetchLatency(
	connId ouroboros.ConnectionId,
) (time.Duration, bool) {
	s.clientConnIdMutex.RLock()
	defer s.clientConnIdMutex.RUnlock()
	tc, ok := s.trackedClients[connId]
	if !ok || tc.blockfetchSampleCount == 0 {
		return 0, false
	}
	return tc.BlockfetchLatencyEWMA, true
}

// BlockfetchLatencyMedian returns the median EWMA latency across all
// tracked peers that have at least one sample, plus the sample count.
// Used to adapt thresholds (e.g. shadow blockfetch gating) to the
// observed peer population rather than a fixed cutoff.
func (s *State) BlockfetchLatencyMedian() (time.Duration, int) {
	s.clientConnIdMutex.RLock()
	samples := make([]time.Duration, 0, len(s.trackedClients))
	for _, tc := range s.trackedClients {
		if tc.blockfetchSampleCount > 0 && tc.BlockfetchLatencyEWMA > 0 {
			samples = append(samples, tc.BlockfetchLatencyEWMA)
		}
	}
	s.clientConnIdMutex.RUnlock()
	if len(samples) == 0 {
		return 0, 0
	}
	slices.Sort(samples)
	n := len(samples)
	if n%2 == 1 {
		return samples[n/2], n
	}
	return (samples[n/2-1] + samples[n/2]) / 2, n
}
