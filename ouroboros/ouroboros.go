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
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/ratewindow"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/peergov"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/muxer"
	oprotocol "github.com/blinklabs-io/gouroboros/protocol"
	oblockfetch "github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	okeepalive "github.com/blinklabs-io/gouroboros/protocol/keepalive"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	oleiosvotes "github.com/blinklabs-io/gouroboros/protocol/leiosvotes"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	olocaltxmonitor "github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
	otxsubmission "github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// defaultMaxChainsyncClients is the fallback maximum number of
// concurrent chainsync clients when the ChainsyncState is not
// available. Uses the same value as chainsync.DefaultMaxClients
// to keep defaults consistent.
const defaultMaxChainsyncClients = chainsync.DefaultMaxClients

// defaultCatchUpBandWaitTimeout bounds a catch-up band wait and a Limit on
// Eagerness wait. A parked roll-forward callback stops its protocol's receive
// loop. The protocol state timers that can run meanwhile are the chainsync Idle timeout (3673s), the
// CanAwait timeout (ChainsyncBlockTimeout, at least 911s), the MustReply
// timeout (601-911s), and dingo's own stall timeout (2m by default, measured
// from the last delivered header). The bound stays under all of them.
const defaultCatchUpBandWaitTimeout = 60 * time.Second

// catchUpBandWaitTimeoutFor bounds a catch-up band wait by half of stall, the
// operator's chainsync stall timeout as the node passes it in
// OuroborosConfig.ChainsyncBlockTimeout before it is raised to the protocol
// minimum, so a parked connection is never recycled as stalled. A zero stall
// selects the default.
func catchUpBandWaitTimeoutFor(stall time.Duration) time.Duration {
	if stall <= 0 {
		return defaultCatchUpBandWaitTimeout
	}
	return min(defaultCatchUpBandWaitTimeout, stall/2)
}

// defaultCorroborationHoldTimeout bounds a Genesis corroboration hold. A held
// roll-forward callback stops its protocol's receive loop, and gouroboros
// fails a pipelined client that consumes no reply within its CanAwait timeout
// (ChainsyncBlockTimeout, at least 911s) or MustReply timeout (601-911s), so
// the bound stays well under them.
const defaultCorroborationHoldTimeout = 5 * time.Second

// defaultDynamoCorroborationHoldBudget bounds the repeated corroboration holds
// of one ChainSync Jumping dynamo header. Withholding a dynamo header moves the
// dynamo's cursor past a header no other peer streams, so every later dynamo
// header lacks a parent on the local chain; the dynamo instead keeps holding,
// under the same protocol reply timers as a single hold.
const defaultDynamoCorroborationHoldBudget = 60 * time.Second

// defaultChainsyncHeaderHistoryLimit is chainsyncHeaderHistoryLimit when the
// security parameter is unknown: mainnet's, plus one.
const defaultChainsyncHeaderHistoryLimit = 2161

// Mempool is the protocol-facing subset of the backend-neutral mempool. Keeping
// this interface local prevents networking from depending on FIFO internals.
type Mempool interface {
	AddTransaction(ctx context.Context, txType uint, txBytes []byte) error
	Transactions() []mempool.MempoolTransaction
	CapacityBytes() int64
	AddConsumer(connId ouroboros.ConnectionId) mempool.RelayConsumer
	RemoveConsumer(connId ouroboros.ConnectionId)
	Consumer(connId ouroboros.ConnectionId) mempool.RelayConsumer
}

func blockfetchConfig(
	opts ...oblockfetch.BlockFetchOptionFunc,
) oblockfetch.Config {
	cfg, err := oblockfetch.NewConfig(opts...)
	if err != nil {
		panic(fmt.Sprintf("invalid blockfetch config: %v", err))
	}
	return cfg
}

type Ouroboros struct {
	// Dependencies are supplied to NewOuroboros, validated there, and never
	// reassigned. They are unexported and exposed read-only by the accessors
	// in wiring.go, so an Ouroboros cannot be observed partially wired.
	//
	// ledger, connmanager and peergov each consume callbacks from this type,
	// which looks like it forces post-construction assignment. It does not:
	// the node passes closures that resolve n.ouroboros when the callback
	// fires, and gives connmanager lazy listener providers, so all three can
	// be built before the Ouroboros they refer to.
	connManager *connmanager.ConnectionManager
	peerGov     *peergov.PeerGovernor
	// peerShareSalt orders the peers offered to a ShareRequest. Its zero
	// value is ready for use; tests replace its clock and salt source.
	peerShareSalt  peerShareSalter
	chainsyncState *chainsync.State
	eventBus       *event.EventBus
	mempool        mempool.Service
	ledgerState    ProtocolLedger
	chainLedger    sdkchain.Ledger
	chainMempool   sdkchain.Mempool
	// lastOriginOnlyIntersectWarn throttles warnOriginOnlyIntersectRescued.
	// Unix nanoseconds; 0 means "never warned".
	lastOriginOnlyIntersectWarn atomic.Int64
	chainsyncAdmissionSequence  atomic.Uint64
	// servedActivityLast throttles recordServedActivity per connection
	// (servedActivityKey -> *atomic.Int64 nanoseconds since
	// servedActivityClockBase of the last report).
	servedActivityLast sync.Map
	// servedActivityHook, when non-nil, replaces the peer governor as the
	// sink for throttled served-activity reports. Test-only seam: the
	// governor exposes no way to attach a connection to a peer from outside
	// its package.
	servedActivityHook func(ouroboros.ConnectionId)
	// servedActivityInterval overrides servedActivityReportInterval when
	// non-zero (tests).
	servedActivityInterval time.Duration
	// leiosAnnouncementLedger is the narrow synchronous ledger view used by
	// LeiosNotify. It returns validation facts only; this package owns peer,
	// publication, and relay semantics.
	leiosAnnouncementLedger LeiosAnnouncementLedger
	leiosVotes              LeiosVoteHandler
	leiosPipeline           LeiosPipelineHandler
	leiosValidationCtx      context.Context
	leiosValidationCancel   context.CancelFunc
	leiosValidationSlots    chan struct{}
	// localTxSubmissionConnDoneFunc replaces the connection manager lookup of
	// a connection's teardown signal. Test-only seam: the manager can only
	// register a live connection.
	localTxSubmissionConnDoneFunc func(ouroboros.ConnectionId) <-chan struct{}
	leiosValidationWG             sync.WaitGroup
	leiosValidationMu             sync.Mutex
	leiosValidationClosed         bool
	// leiosValidationDeferred holds the keys of endorser blocks that found
	// no free validation slot. Guarded by leiosValidationMu; a finishing
	// attempt schedules them.
	leiosValidationDeferred map[string]struct{}
	// leiosValidationDeferredHeader holds the exact header for the selected
	// applied tip's request. Guarded by leiosValidationMu.
	leiosValidationDeferredHeader []byte
	// leiosValidationRetryGen counts retry requests. A validation attempt
	// records it when scheduled; a request arriving while the attempt runs
	// skips that block, so the attempt re-runs the retry when it finishes
	// and the counter has moved.
	leiosValidationRetryGen atomic.Uint64
	config                  OuroborosConfig
	// csj is the ChainSync Jumping role table, nil when CSJ is off.
	csj *chainsyncJumping
	// outboundChainsyncLocks and outboundChainsyncLifecycle serialize and
	// fence the ChainSync Jumping driver (chainsync_outbound.go).
	outboundChainsyncLocks     outboundChainsyncLocks
	outboundChainsyncLifecycle outboundChainsyncLifecycle
	// demotionTimeout overrides defaultChainsyncDemotionTimeout in tests.
	demotionTimeout time.Duration
	// chainsyncClientStoppedHook, when set by a test, runs after
	// stopOutboundChainsync has stopped a client, whether it kept or closed
	// the connection.
	chainsyncClientStoppedHook func(ouroboros.ConnectionId)
	// registerer wraps config.PromRegistry and tracks every collector this
	// instance registers, so Close can hand them all back. See lifecycle.go.
	registerer *trackingRegisterer
	// subscriptions records the EventBus registrations this instance made on
	// its own behalf, so Close can remove them from a bus that outlives it.
	subscriptionsMu   sync.Mutex
	subscriptions     []subscription
	blockfetchMetrics *blockfetchMetrics
	protocolMetrics   *protocolMetrics
	chainsyncMetrics  *chainsyncMetrics

	// headerArrivalMetrics records chainsync header arrival against slot time.
	headerArrivalMetrics *headerArrivalMetrics

	// Shared cache of decoded blocks/headers keyed by content hash, so
	// multiple connections delivering byte-identical data (the common case
	// when several peers relay the same block) decode once instead of once
	// per connection. See decode_cache.go.
	blockDecodeCache   *decodeCache[gledger.Block]
	headerDecodeCache  *decodeCache[gledger.BlockHeader]
	decodeCacheMetrics *decodeCacheMetrics
	// blockFetchStarts is keyed by (connId, requestId) rather than connId
	// alone: pipelining allows more than one RequestRange call to be
	// outstanding on the same connection at once, and a connId-only key would
	// have one request's start time silently overwrite another's.
	blockFetchStarts map[blockFetchKey]time.Time
	// blockFetchDoneEarly holds the keys of requests whose RangeDoneFunc ran
	// before BlockfetchClientRequestRange recorded their start time.
	// RequestRange returns once the request is on the wire, so the peer's
	// terminal reply can reach blockfetchClientRangeDone on the protocol's
	// receive goroutine while the requester is still between that return and
	// its blockFetchStarts insert. The insert consumes the marker instead of
	// adding an entry that nothing would ever delete, since the request's
	// one and only terminal callback has already run. The value is the
	// terminal result, which the insert counts in
	// dingo_blockfetch_requests_completed_total.
	blockFetchDoneEarly map[blockFetchKey]error
	blockFetchMutex     sync.Mutex
	// blockfetchForward holds, per connection, the blockfetch events
	// received but not yet published to the ledger; see
	// blockfetch_forward.go.
	blockfetchForward   map[ouroboros.ConnectionId]*blockfetchForwardState
	blockfetchForwardMu sync.Mutex
	// blockfetchForwardSpawn and blockfetchForwardBeforePublish are nil in
	// production. Tests set them to observe forwarder starts and to hold a
	// forwarder inside its publish.
	blockfetchForwardSpawn         func(ouroboros.ConnectionId, func(ouroboros.ConnectionId))
	blockfetchForwardBeforePublish func(ouroboros.ConnectionId, event.Event)
	// blockfetchForwardMaxBytes and blockfetchForwardMaxEvents override the
	// per-connection forward queue bounds when positive; tests lower them.
	// blockfetchForwardClose, when set, replaces blockfetchForwardCloseLive
	// for a connection whose queue reached a bound; tests set it to observe
	// the close.
	blockfetchForwardMaxBytes  int
	blockfetchForwardMaxEvents int
	blockfetchForwardClose     func(ouroboros.ConnectionId)
	// blockfetchConnClient resolves the live request-range client for a
	// connection. Defaults to blockfetchConnClientLive; tests override it to
	// exercise BlockfetchClientRequestRange without a live connection.
	blockfetchConnClient blockfetchConnClientFunc
	// localstatequeryAcquiredPoints records the pinned point (zero value =
	// no pin, answer from live state) an NtC client acquired on this
	// connection's LocalStateQuery session, keyed by ConnectionId so
	// multiple simultaneous NtC clients don't share state. Populated by
	// localstatequeryServerAcquire when the client names a specific point,
	// read by localstatequeryServerQuery, and
	// cleared by localstatequeryServerRelease and on connection close.
	localstatequeryAcquiredPoints map[ouroboros.ConnectionId]ledger.QueryPoint
	localstatequeryOwners         map[ouroboros.ConnectionId]*olocalstatequery.Server
	// localstatequerySessions holds each connection's acquired ledger
	// snapshot. It is guarded by localstatequeryAcquireMutex like the maps
	// above. localstatequeryAcquisitions tracks a snapshot open in progress so
	// connection close can cancel it before it installs a session.
	localstatequerySessions     map[ouroboros.ConnectionId]*localstatequerySession
	localstatequeryAcquisitions map[ouroboros.ConnectionId]*localstatequeryAcquisition
	// localstatequeryRequests holds the reads in flight on each connection,
	// so closing the connection cancels them. Guarded by
	// localstatequeryAcquireMutex.
	localstatequeryRequests map[ouroboros.ConnectionId][]*localstatequeryRequest
	// localstatequeryVerifyHook and localstatequeryVerifiedHook, when set,
	// run just before Acquire or a reopen verifies its point and just after
	// the verified view opens. Tests use them to act at those exact moments.
	localstatequeryVerifyHook   func()
	localstatequeryVerifiedHook func()
	localstatequeryAcquireMutex sync.Mutex
	blockfetchNoBlocksCounts    map[ouroboros.ConnectionId]blockfetchNoBlocksState
	blockfetchRangeAdmission    *blockfetchRangeAdmission
	blockfetchLookupSlots       chan struct{}
	// blockfetchRangeBytes returns the expected wire size of a block range
	// for RangeRequest.ExpectedBytes, or 0 for no estimate. Defaults to the
	// ledger's queued-header estimate; tests override it.
	blockfetchRangeBytes func(start, end ocommon.Point) uint64
	// ChainSync measurement tracking for peer scoring
	chainsyncStats map[ouroboros.ConnectionId]*chainsyncPeerStats
	chainsyncMutex sync.Mutex
	// Future-header admission runs on the per-peer ChainSync callback before
	// any observed-tip, dedup, or ledger mutation. Resync timers recover the
	// protocol cursor after a deliberate beyond-skew drop without recycling
	// the connection; one earliest-onset timer is retained per connection.
	chainsyncHeaderBackpressure func(context.Context, int) error
	chainsyncHeaderAdmission    chainsyncHeaderAdmissionFunc
	// chainsyncObserverHorizonWait blocks an observer's header until the
	// ledger can forecast its slot.
	chainsyncObserverHorizonWait func(context.Context, ledger.ChainsyncEvent) error
	chainsyncHeaderSlotTime      func(uint64) (time.Time, error)
	// decodeLimits reports the bounds applied to peer bytes before the ledger
	// decoder runs. Nil derives them from ledgerState. Tests override it
	// without a LedgerState.
	decodeLimits func(txType uint) peerDecodeLimits
	// declaredBodySize and byronBlockSizeLimit bound a fetched block before
	// it is decoded. Nil reads them from ledgerState. Tests override them
	// without a LedgerState.
	declaredBodySize    func(hash []byte) (uint64, bool)
	byronBlockSizeLimit func(boundary bool) (uint64, bool)
	// chainsyncLocalTipBlock returns the local tip's block number and the
	// security parameter k. Tests override it without a LedgerState.
	chainsyncLocalTipBlock func() (tipBlock, k uint64)
	// leiosImmutableSlot returns the slot of the selected chain's immutable
	// point, k blocks behind the applied tip. found is false while the chain is
	// too short to have one. It is nil without a ledger, which disables every
	// immutable-tip-relative Leios retention and serving rule.
	leiosImmutableSlot func(context.Context) (slot uint64, found bool, err error)
	// leiosPinAdvance pins the endorser blocks certified by ranking blocks up
	// to the immutable point into the immutable partition of the Leios store.
	// The collection worker runs it before every collection, because a pin
	// is what keeps a certified endorser block out of the collector's reach.
	// Nil without a ledger, which leaves collection bounded only by the
	// immutable point.
	leiosPinAdvance func(context.Context) error
	// leiosGCSignal wakes the collection worker when the primary chain moves.
	leiosGCSignal chan struct{}
	// chainsyncHasBestPeer reports whether chain selection currently has a
	// best peer. Nil means none. Tests override it without a node.
	chainsyncHasBestPeer func() bool
	// behindTipRecycleAt is when a behind-local-tip recycle was last
	// requested on any connection; see claimBehindTipRecycle.
	behindTipRecycleMu sync.Mutex
	behindTipRecycleAt time.Time
	// promotedAheadRecycleAt is when a promoted observer above the local tip
	// was last re-synced on any connection; see claimPromotedAheadRecycle.
	promotedAheadRecycleMu sync.Mutex
	promotedAheadRecycleAt time.Time
	// heldTips refreshes held clients' tips. See chainsync_hold.go.
	heldTips heldTipRefresher
	// chainSelectionShouldVerifyHeaderCrypto and chainSelectionVerifyHeaderCrypto
	// gate whether a peer-reported header may influence Genesis chain-selection
	// density or corroboration before its VRF/KES cryptography (and, once local
	// state has caught up, leader eligibility) has been checked.
	// Derived from ledgerState the same way chainsyncHeaderAdmission is, so
	// tests exercising a single protocol handler can override either seam
	// directly instead of standing up a full LedgerState.
	chainSelectionShouldVerifyHeaderCrypto func(point ocommon.Point) bool
	chainSelectionVerifyHeaderCrypto       func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error)
	chainsyncScheduleAt chainsyncScheduleAtFunc
	// chainsyncHeaderCheckpoint rejects a peer header at a checkpointed
	// height whose hash differs from the configured checkpoint. It is nil
	// when no ledger state is attached.
	chainsyncHeaderCheckpoint func(gledger.BlockHeader) error
	// chainsyncHeaderHistoryLimit bounds the delivered headers a ChainSync
	// session keeps to check slot order after a rollback: the security
	// parameter plus one, the depth the chain selector keeps a peer's
	// delivered tips to, read once since a lookup per header would take the
	// ledger lock.
	chainsyncHeaderHistoryLimit int
	// dynamoCorroborationHoldBudget bounds the total hold of one dynamo
	// header (defaultDynamoCorroborationHoldBudget).
	dynamoCorroborationHoldBudget time.Duration
	// corroborationHoldTimeout bounds how long a roll-forward callback holds
	// a header for Genesis corroboration.
	corroborationHoldTimeout time.Duration
	// catchUpBandWaitTimeout bounds how long a roll-forward callback waits
	// in ChainsyncAwaitCatchUpBand.
	catchUpBandWaitTimeout time.Duration
	// eagernessWaitTimeout bounds how long a roll-forward callback waits in
	// ChainsyncAwaitEagerness.
	eagernessWaitTimeout time.Duration
	// chainsyncReintersectTimeout bounds how long a resync waits for a client
	// to drain and re-intersect in place before the connection is closed. On
	// an inbound connection it bounds only building the intersect points.
	chainsyncReintersectTimeout time.Duration
	// chainsyncReintersecting holds the latest in-place re-intersect of each
	// connection, so overlapping resyncs do not stack.
	chainsyncReintersectMu  sync.Mutex
	chainsyncReintersecting map[ouroboros.ConnectionId]*chainsyncReintersectRun
	// chainsyncCursorEpochs counts the in-place re-intersects of each
	// connection, guarded by chainsyncReintersectMu.
	chainsyncCursorEpochs map[ouroboros.ConnectionId]uint64
	// chainsyncLostCursorReintersects records when each connection was last
	// re-intersected for a lost cursor, guarded by chainsyncReintersectMu.
	chainsyncLostCursorReintersects map[ouroboros.ConnectionId]time.Time
	// observerParkPoll is how often a held observer checks whether it may
	// take an ingress slot or resume reading.
	observerParkPoll time.Duration
	// observerParkedHook runs when an observer's callback starts to be held.
	// Tests use it to wait for the hold.
	observerParkedHook func()
	// chainsyncReintersectReturnedHook runs once an in-place re-intersect has
	// returned and the re-intersected sync is already running. Tests use it to
	// hold the resync goroutine while the new cursor streams.
	chainsyncReintersectReturnedHook func()
	// chainsyncArrivalNow is an instance-local clock seam for deterministic
	// arrival-order tests. Production instances use time.Now.
	chainsyncArrivalNow      func() time.Time
	futureHeaderResyncMu     sync.Mutex
	futureHeaderResyncs      map[ouroboros.ConnectionId]*scheduledChainsyncResync
	futureHeaderResyncCtx    context.Context
	futureHeaderResyncCancel context.CancelFunc
	futureHeaderResyncClosed bool
	// deferredRecoveryRecycleAt is when a deferred-header recovery last
	// re-intersected a connection to each remote address; see
	// claimDeferredRecoveryRecycle.
	deferredRecoveryRecycleMu sync.Mutex
	deferredRecoveryRecycleAt map[string]time.Time
	// deferredRecoveryCooldown is the per-address window
	// claimDeferredRecoveryRecycle enforces; zero means
	// chainsyncDeferredRecoveryRepeatCooldown.
	deferredRecoveryCooldown time.Duration
	deferredHeaderRecoveryMu sync.Mutex
	deferredHeaderRecovery   map[ouroboros.ConnectionId]deferredHeaderRecoveryState
	// chainsyncServerPrevHashFunc replaces the primary-chain lookup of a
	// block's previous hash in the node-to-client ChainSync waiter. Tests set
	// it to inject a lookup failure.
	chainsyncServerPrevHashFunc func(ocommon.Point) ([]byte, error)
	// chainsyncServerAppliedWaitHook runs when the node-to-client ChainSync
	// waiter finds the next block ahead of the applied tip and starts waiting
	// for the ledger. Tests use it to publish the applied tip only once the
	// waiter has seen the tip behind the block; a tip published earlier is
	// served directly and never reaches the wait.
	chainsyncServerAppliedWaitHook func()
	// chainsyncServerAwaitNextHook runs before the post-AwaitReply iterator
	// read. Tests use it to synchronize failures with the waiter.
	chainsyncServerAwaitNextHook func()
	// chainsyncLocalChainTips returns the hashes of the local block tip and
	// header-queue tip. Tests override it without a LedgerState.
	chainsyncLocalChainTips func() (tipHash, headerTipHash []byte)
	// deferredHeaderIdleRetry records, per connection, the applied tip at
	// which a deferred header last forced an immediate re-intersection.
	deferredHeaderIdleRetry map[ouroboros.ConnectionId][]byte
	// withheldAncestryRetry records, per connection, the applied tip at which
	// a header withheld for unavailable ancestry last forced a
	// re-intersection. Guarded by deferredHeaderRecoveryMu and cleared when the
	// connection closes.
	withheldAncestryRetry map[ouroboros.ConnectionId][]byte
	// acceptedHeaderMu guards acceptedHeaderTips, the hash of the last header
	// from each connection that extended the local chain and that chain
	// selection accepted; any other outcome clears the entry. Ledger
	// admission is asynchronous, so a pipelined child can arrive before its
	// parent reaches the queue.
	acceptedHeaderMu   sync.Mutex
	acceptedHeaderTips map[ouroboros.ConnectionId][]byte
	// Per-peer rate limiter for TxSubmission server
	txSubmissionRateLimiter *txSubmissionRateLimiter
	// Pending headers share the announcement admission/expiry bounds. leiosMu
	// protects their ordered publication once the manifest can be served.
	leiosRelayPendingAnnouncements map[string][]leiosPendingRelayAnnouncement
	// Cached Leios EB material fetched from peers. This lets NtC
	// ChainSync serve merged RB+EB blocks without coupling the chain
	// package to Leios prototype protocols.
	leiosEndorserBlocks map[string]*leiosEndorserBlockData
	// leiosSelectedHeaders retains the exact selected announcing header while
	// ledger apply waits for its independently fetched endorser body. It is
	// keyed by occurrence and parent so overlapping validations cannot replace
	// one another's authority.
	leiosSelectedHeaders map[string]map[string]map[string]selectedLeiosHeader
	leiosMu              sync.RWMutex
	// leiosMaxVerifiedEbSlot is the highest slot for which an endorser block
	// has been corroborated -- see publishLeiosEndorserBlock. It is proof that
	// a ranking block exists at that slot, which the forge gate uses as a
	// lower bound on the header frontier.
	//
	// VERIFIED occurrences only. A peer-offered manifest carries that
	// connection's unverified claim about which slot it belongs to, and this
	// value can only ever make the node REFUSE to forge, so trusting an
	// unverified claim would let one peer suppress block production by
	// offering a manifest bound to a slot near the current one. Corroboration
	// comes from a validated ranking-block announcement or the ledger's own
	// chain-derived reference, neither of which a peer controls.
	leiosMaxVerifiedEbSlot atomic.Uint64
	// leiosEndorserBlockSeq is a monotonic counter assigned to a cache entry
	// while leiosMu is held, so eviction order reflects actual insertion order
	// even when a delayed goroutine captured an earlier wall-clock insertedAt
	// but loses the race for the lock. See leiosEndorserBlockData.seq.
	leiosEndorserBlockSeq uint64
	// Waiters blocked in the NtC serving path until an endorser block's
	// transaction closure is cached. Keyed by leiosBlockKey(ebHash); each
	// channel is closed once a complete closure is stored for that key.
	leiosClosureWaiters map[string][]chan struct{}
	// Waiters blocked in NtC closure or NtN pending-content serving, keyed by the serving
	// connection rather than by endorser block. Closed when that connection
	// goes away, so a closure wait cannot outlive the connection it serves.
	// The chainsync server callback owns gouroboros's receive loop while it
	// runs, so Protocol.DoneChan() cannot close underneath it; the release
	// signal has to come from connmanager's per-connection ErrorChan watcher
	// instead. Live close handling uses ReleaseLeiosServeWaitersOwner so a
	// delayed callback cannot release a replacement connection's waiter.
	leiosServeWaiters      map[ouroboros.ConnectionId][]leiosServeWaiter
	leiosServeWaitersMu    sync.Mutex
	leiosNotifyObservers   map[*oleiosnotify.Server]struct{}
	leiosNotifyObserversMu sync.Mutex
	// NtC CertRB closure-resolution metrics.
	leiosMetrics *leiosMetrics

	// Per-connection serialization and bound for asynchronous leios-fetch
	// client operations (manifest and EB-tx fetches). The leios-fetch client
	// is strict request/response, so operations on one connection are
	// serialized; running them off the leios-notify handler keeps a
	// multi-second EB fetch from head-of-line blocking every later offer on
	// the connection.
	leiosFetchGuards     sync.Map // ouroboros.ConnectionId → *leiosFetchGuard
	leiosTxFetchClaimsMu sync.Mutex
	leiosTxFetchClaims   map[string]*leiosTxFetchClaim
	// leiosTxFetchAttemptTimeoutOverride shortens the fixed attempt budget in
	// tests. Values above the production budget are ignored.
	leiosTxFetchAttemptTimeoutOverride time.Duration
	// leiosTxFetchBeforeLaunch is an instance-local test seam for the
	// owner-selection to worker-launch cancellation boundary.
	leiosTxFetchBeforeLaunch func()
	// Manifest offers have their own claim: a pending manifest fetch must not
	// suppress a transaction offer needed to complete the same occurrence.
	leiosManifestFetchInProgress sync.Map // leiosBlockKey(point.Slot, point.Hash) → *leiosManifestFetchClaim
	leiosFetchServeWaiting       atomic.Int32
	// Instance-local test override; production always uses the fixed serving budget.
	leiosFetchServeTimeoutOverride time.Duration
	// leiosFetchClaimPublished is an instance-local test seam used to hold a
	// claimed manifest before dispatch and expose admission ordering deterministically.
	leiosFetchClaimPublished func()
	// Exact-point peer provenance used by historical backfill. Entries share
	// the endorser-block cache's retention horizon and are owner-bound so a
	// replacement connection cannot inherit an earlier connection's offer.
	leiosBackfillSourcesMu sync.Mutex
	leiosBackfillSources   map[string]*leiosBackfillPointSources
	leiosBackfillSourceSeq uint64
	// leiosPendingOffers holds offers that arrived before their election was
	// observed, keyed by occurrence, until that election is observed.
	leiosPendingOffersMu sync.Mutex
	leiosPendingOffers   map[string]map[leiosPendingOfferKey]leiosPendingOffer
	leiosPendingOfferSeq uint64
	// leiosPeerOffers holds, per LeiosNotify connection, what its peer has
	// announced and offered, which decides whether a received offer is valid.
	leiosPeerOffersMu sync.Mutex
	leiosPeerOffers   map[string]*leiosPeerOfferState

	// Locally-forged EB broadcast log (cursors are owned by the log).
	leiosEBLog *leiosForgedEBLog
	// leiosVoteEnqueueCount counts EnqueueLeiosPrototypeVote calls -- see
	// LeiosVoteEnqueueCount's doc comment for why this, not a queue-depth
	// check, is what tests must use.
	leiosVoteEnqueueCount atomic.Uint64
	// LeiosNotify ranking-block announcements observed on this node. The map
	// is keyed by announcing ranking-block hash and prevents an inconsistent
	// second description of the same ranking block from being relayed.
	leiosAnnouncementsMu sync.Mutex
	leiosAnnouncements   map[string]leiosAnnouncement
	// leiosPendingForgedOffers holds this node's forged endorser blocks
	// whose announcing ranking-block header has not been sent yet. A peer may
	// offer only an endorser block it has announced, so their LeiosNotify
	// offers are queued only after that header. Guarded by
	// leiosAnnouncementsMu.
	leiosPendingForgedOffers   map[string]leiosPendingForgedOffer
	leiosAnnouncementInFlight  map[string]struct{}
	leiosInvalidAnnouncements  *ratewindow.FixedWindow
	leiosInvalidAnnouncementMu sync.Mutex
	// leiosOfferBudget caps how many endorser-block offers one remote host
	// may send per window, so a peer cannot keep the shared cache and
	// backfill-source locks busy with arbitrary points.
	leiosOfferBudget           *ratewindow.FixedWindow
	leiosOfferOverflowBudget   *ratewindow.FixedWindow
	leiosOfferBudgetMu         sync.Mutex
	leiosDeferredMu            sync.Mutex
	leiosDeferredAnnouncements map[string]leiosDeferredAnnouncement
	leiosAnnouncementSizes     map[string]uint64
	// leiosAnnouncementSlots records, for each announced endorser-block hash,
	// the set of slots a live (unexpired) announcement has declared it at, so
	// a later leios-fetch offer or store can be bound to a point its own
	// announcement actually vouched for instead of trusting whatever point
	// the offering connection supplies. It is a set rather than
	// a single scalar because the manifest is content-addressed: the same
	// hash can be a live, independently required occurrence at more than one
	// slot at once (two elections producing an identical transaction-
	// reference set), and a scalar would let a second live, legitimate
	// announcement be rejected as "inconsistent" with the first.
	leiosAnnouncementSlots map[string]map[uint64]struct{}
	// LeiosNotify permits at most two distinct announcements for one election
	// (slot plus issuer), shared across all sources so relays and reconnects
	// cannot reset the distinct-announcement budget.
	leiosAnnouncementElections map[string]map[string]struct{}

	// Endorser blocks are written to the LeiosDB synchronously by
	// persistLeiosEndorserBlock. leiosPersistLifecycleMu is held shared only to
	// register a write and exclusively by Close and the live-lifecycle pause,
	// which then wait for registered writes to finish.
	leiosPersistLifecycleMu sync.RWMutex
	leiosPersistMu          sync.Mutex
	// leiosPersistClosed is guarded by leiosPersistMu. It is permanent: Close
	// and the live-lifecycle pause both set it, and a write is refused once it
	// is.
	leiosPersistClosed bool
	// leiosPersistInflight counts registered writes; leiosPersistIdle is
	// closed when it returns to zero. A channel rather than a WaitGroup
	// because a waiter may time out and writes keep registering afterwards.
	leiosPersistInflight int
	leiosPersistIdle     chan struct{}
	leiosPersistStoreMu  sync.Mutex
	// leiosPersistPruneBeforeSlot is the active store's retention frontier.
	// Writers hold leiosPersistStoreMu through SetLeiosEB; GC publishes its
	// frontier under the same lock, then scans and prunes without holding it.
	leiosPersistPruneBeforeSlot uint64
	// The optional blob-store GC has its own worker so full prefix scans never
	// stall persistence writes. It is stopped before live storage replacement
	// and never restarted on the same instance.
	leiosPersistGCOnce     sync.Once
	leiosPersistGCStopOnce sync.Once
	leiosPersistGCStarted  atomic.Bool
	leiosPersistGCMu       sync.Mutex
	leiosPersistGCStop     chan struct{}
	leiosPersistGCCancel   context.CancelFunc
	leiosPersistGCDone     chan struct{}
}

// chainsyncPeerStats tracks ChainSync performance metrics per peer connection.
type chainsyncPeerStats struct {
	lastObservationTime time.Time
	headerCount         int64
}

func (o *Ouroboros) nodeToNodeNetworkMagic() uint32 {
	if o.config.NodeToNodeNetworkMagic != 0 {
		return o.config.NodeToNodeNetworkMagic
	}
	return o.config.NetworkMagic
}

// OuroborosConfig carries both the settings NewOuroboros applies at
// construction and the node dependencies Wire installs afterwards. The two
// groups are read at different points in the lifecycle and are not
// interchangeable — see the dependency block at the bottom of the struct and
// the field-ownership table on Wire.
type OuroborosConfig struct {
	// TracingContext carries the owning node's chain attribution into protocol
	// callbacks, whose library callback contexts intentionally retain only
	// protocol ownership.
	TracingContext context.Context
	// RequestWriteRecorder observes BlockFetch request transport writes.
	// Nil preserves the protocol library's allocation-free disabled path.
	RequestWriteRecorder *muxer.WriteRecorder
	// BodyReceiveRecorder observes native BlockFetch receipt and library decoding.
	// Nil preserves the ordinary protocol codec and message allocations.
	BodyReceiveRecorder *oblockfetch.ReceiveRecorder
	Logger              *slog.Logger
	// EventBus and ConnManager are read by both NewOuroboros and Wire.
	// Supplying them at construction is optional; Wire requires ConnManager
	// and requires that an EventBus was supplied by one of the two.
	EventBus        *event.EventBus
	ConnManager     *connmanager.ConnectionManager
	IntersectPoints []ocommon.Point
	// NetworkMagic is the Cardano network identity used by node-to-client
	// connections. NodeToNodeNetworkMagic may separate a consensus network
	// while preserving the standard local-client contract.
	NetworkMagic           uint32
	NodeToNodeNetworkMagic uint32
	PeerSharing            bool
	// AdvertiseAddress is the "IP:port" included in PeerSharing replies as
	// this node's own address. Empty means none is advertised.
	AdvertiseAddress string
	IntersectTip     bool
	PromRegistry     prometheus.Registerer
	// ChainsyncBlockTimeout bounds how long NtN chain-sync can wait for a
	// block reply after a peer enters a server-agency state. Values below
	// the protocol maximum are raised to the protocol maximum.
	ChainsyncBlockTimeout time.Duration
	// MaxTxSubmissionsPerSecond is the maximum number of transaction
	// submissions accepted per peer per second via the TxSubmission
	// mini-protocol. A value of 0 disables rate limiting, which is the
	// default because TxSubmission is pull-based and the local server
	// already controls the request pace. A negative value also disables
	// rate limiting.
	MaxTxSubmissionsPerSecond int
	// BlockfetchMaxRangesPerConn and BlockfetchMaxRangesGlobal bound the
	// BlockFetch ranges the server streams at once, per connection and
	// across all connections. A request beyond either bound is answered
	// with NoBlocks before any iterator is created. Values <= 0 select the
	// defaults.
	BlockfetchMaxRangesPerConn int
	BlockfetchMaxRangesGlobal  int
	// ChainsyncIngressEligible reports whether a peer is allowed to
	// feed chainsync events into the ledger pipeline. This lets us
	// keep inbound/public noise out of ledger ingress while still
	// tracking peer tips separately for selection and observability.
	ChainsyncIngressEligible func(ouroboros.ConnectionId) bool
	// ChainsyncHasBestPeer reports whether chain selection currently has a
	// selected best peer. It runs on the ChainSync callback goroutine for
	// every roll-forward, so it must not wait on locks held across a call back
	// into this package. When nil, no best peer is assumed.
	ChainsyncHasBestPeer func() bool
	// ChainsyncApplyEligible reports whether a peer's chainsync headers
	// and rollbacks may be APPLIED to the ledger. It is a second gate,
	// stricter than ChainsyncIngressEligible: a peer can be ingress-
	// eligible (so its tips are observed for chain selection) yet not
	// apply-eligible, so its blocks are not applied. This enforces the
	// Ouroboros Genesis corroboration stall — an uncorroborated fast source
	// is observed but cannot steer the ledger. When nil, every ingress-
	// eligible peer is apply-eligible (no behavior change).
	ChainsyncApplyEligible func(ouroboros.ConnectionId) bool
	// ChainsyncObservePeerTip stages a candidate update before the
	// ChainsyncApplyEligible gate. Accepted updates must not also publish a
	// candidate event. Pending far-tip claims are withheld from ingress;
	// rejected candidates terminate the protocol. Unhandled updates use the
	// async event path when no resolver is configured.
	// Deferred updates require a fresh verification of the same header and
	// must not penalize the peer for local ledger publication.
	// Candidates may inform Genesis corroboration and eagerness but must not
	// affect selection until the ledger admits the accompanying header.
	ChainsyncObservePeerTip func(chainselection.PeerTipUpdateEvent) chainselection.PeerTipUpdateDisposition
	// ChainsyncRecordDeliveredPeerTip records processed roll-forward headers for
	// bounded corroboration history, including observer connections that are
	// not eligible for chain-selection admission.
	ChainsyncRecordDeliveredPeerTip func(chainselection.PeerTipUpdateEvent)
	// ChainsyncRecoverDeliveredPeerTip may rebuild missing eagerness evidence
	// after authenticated delivery. The session predicate must remain true at
	// consumption; a retained raw header alone is not a verified path.
	// It may be called again for a retained authenticated delivery while the
	// next callback is parked, and must honor cancellation when it ends.
	ChainsyncRecoverDeliveredPeerTip func(
		context.Context,
		ochainsync.CallbackContext,
		chainselection.PeerTipUpdateEvent,
		gledger.BlockHeader,
		func() bool,
	)
	// ChainsyncRecordDeliveredPeerRollback trims a peer's bounded delivered
	// history after a rollback, including observer connections that are not
	// eligible for chain-selection admission and so never reach
	// ChainsyncObservePeerRollback. It must not register or select the peer.
	ChainsyncRecordDeliveredPeerRollback func(chainselection.PeerRollbackEvent)
	// ChainsyncPrepareForecastWitness temporarily records a connected header
	// that is waiting for the ledger forecast horizon. It may corroborate
	// verified staged candidates but cannot enter selection or admission. The
	// returned peers should be re-intersected to replay their now-corroborated
	// headers.
	ChainsyncPrepareForecastWitness func(chainselection.PeerTipUpdateEvent) []ouroboros.ConnectionId
	// ChainsyncRemoveForecastWitness removes the temporary witness after the
	// forecast wait ends.
	ChainsyncRemoveForecastWitness func(chainselection.PeerTipUpdateEvent)
	// ChainsyncResolvePeerTip synchronously resolves a staged candidate after
	// definite header admission or rejection. Deferred buffered headers are not
	// resolved until replay.
	ChainsyncResolvePeerTip func(chainselection.PeerTipUpdateEvent, bool)
	// ChainsyncAwaitEagerness blocks until a header numbered blockNumber from
	// connId is within the Limit on Eagerness, and returns an error if ctx is
	// cancelled first. The roll-forward callback blocks on it after the header's
	// tip has been observed and before the header is handed to the ledger, so a
	// peer running past the limit is paused rather than having headers dropped.
	// appliedTip, when non-nil, reads the live applied ledger tip. When the
	// hook is nil, no limit applies.
	// ChainsyncJumping configures ChainSync Jumping for outbound peers while
	// Genesis selection is active (chainsync_jumping.go).
	ChainsyncJumping        ChainsyncJumpingConfig
	ChainsyncAwaitEagerness func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
		blockNumber uint64,
		appliedTip func() ochainsync.Tip,
	) error
	// ChainsyncAwaitCatchUpBand blocks while connId's next header, whose
	// frontier is observedTip, overshoots the peer-relative plausibility bound
	// only because the local tip lags the headers the node is delivered. The
	// roll-forward callback blocks on it before the header is admitted,
	// verified, or observed, so the connection stops requesting headers and no
	// header is dropped or recorded early. It returns an error if ctx is
	// cancelled first, and the roll-forward bounds the wait. When nil, no wait
	// applies.
	ChainsyncAwaitCatchUpBand func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
		observedTip ochainsync.Tip,
	) error
	// ChainsyncHeaderVerificationSettled returns a channel closed by the
	// ledger's next snapshot publication or finished validation transition.
	// A roll-forward whose header verification is deferred takes it before
	// each attempt and waits on it, bounded, before verifying the header
	// again. When nil, a deferred header is parked at once.
	ChainsyncHeaderVerificationSettled func() <-chan struct{}
	// ChainsyncObserverDeliveriesUnused reports whether headers delivered by
	// observer connections are currently counted by nothing: they are not
	// ingested, and no Genesis corroboration is reading them as witness
	// evidence. While it reports true an observer stops reading headers
	// instead of downloading the chain once more per connected peer, unless
	// its peer's tip is within the security parameter of the local tip, where
	// it reads so that it can reach MsgAwaitReply for the Genesis exit rule.
	// When nil, observers always read.
	ChainsyncObserverDeliveriesUnused func() bool
	// ChainsyncAwaitCorroboration holds a roll-forward that ChainsyncApplyEligible
	// denied, while the denial is only a lack of Genesis corroboration, and
	// reports whether the header may then be applied. The peer's cursor stays
	// on the header instead of moving past one the ledger never receives. It
	// returns false without waiting for any other denial, and an error if ctx
	// is cancelled first. The roll-forward bounds the hold; when it expires
	// the header is withheld and the connection re-intersects, which delivers
	// it again. When nil, a denied header is withheld at once.
	ChainsyncAwaitCorroboration func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
	) (bool, error)
	// ChainsyncIntersectAtLedgerTip reports whether new chainsync sessions
	// must intersect at the applied ledger tip rather than at the primary
	// chain's header-ahead points. Genesis corroboration needs each peer's
	// candidate frontier to begin at the ledger tip, or held peers that start
	// above it never overlap. When nil, the primary chain's points are used.
	ChainsyncIntersectAtLedgerTip func() bool
	// ChainsyncObserveAwaitReply records the peer's explicit protocol-idle
	// frontier. It runs after gouroboros fences preceding pipelined updates.
	ChainsyncObserveAwaitReply func(ouroboros.ConnectionId, ocommon.Point)
	// ChainsyncObserveRollForward is called with the point of every header a
	// peer sends, before the header is verified or queued for admission, so
	// the peer's previous idle proof stops counting at once.
	ChainsyncObserveRollForward func(ouroboros.ConnectionId, ocommon.Point)
	// ChainsyncSyncTarget snapshots the policy-bounded target for one observed
	// peer-tip event. Its result is carried with that event into ledger
	// admission; ledger must not reread mutable selector state.
	ChainsyncSyncTarget func(chainselection.PeerTipUpdateEvent) (ochainsync.Tip, bool)
	// ChainsyncObservePeerRollback observes a peer rollback. It returns true if it
	// handled the observation synchronously, in which case the caller MUST NOT
	// also publish the async PeerRollbackEvent (avoids a double update). It
	// mirrors ChainsyncObservePeerTip for the roll-backward path: a rollback
	// trims the peer's observed frontier (ApplyRollback) and can therefore
	// change its corroboration status, so the node applies it to chain selection
	// synchronously before the ChainsyncApplyEligible gate runs, so the rollback
	// apply decision reflects the post-rollback state. Returning false (or nil
	// hook) falls back to the async PeerRollbackEvent path.
	ChainsyncObservePeerRollback func(chainselection.PeerRollbackEvent) bool
	// Enable experimental Leios protocol support
	EnableLeios bool
	// LeiosMinOfferLead is how many slots an endorser block must lie above
	// the immutable tip for this node to offer it to a peer. A peer disconnects
	// a node that offers an endorser block below the peer's own immutable tip.
	LeiosMinOfferLead uint64
	// LeiosPersistenceRetentionSlots sets how many slots behind the highest
	// persisted endorser block uncertified historical-serving Leios records
	// are kept. Zero prunes an uncertified record once the immutable point of
	// LedgerState passes its slot, and prunes nothing without a LedgerState.
	// A positive value never prunes past the immutable point. Records of a
	// certified endorser block are never pruned.
	LeiosPersistenceRetentionSlots uint64
	// LocalStateQueryViewMaxLifetime bounds how long a connection may hold
	// one acquired LocalStateQuery ledger snapshot before it is forcibly
	// closed. Values of 0 or below use the default of five minutes.
	LocalStateQueryViewMaxLifetime time.Duration
	// LeiosClosureWaitTimeout optionally overrides how long the NtC chainsync
	// server waits for a certifying ranking block's endorser block transaction
	// closure to become available before closing the connection. When 0 (the
	// default) the wait is derived from the ledger's Leios pipeline timing
	// (EndorserBlockWaitSlots × slot length), matching ledger application.
	LeiosClosureWaitTimeout time.Duration
	// EnableLeiosVotes initiates the standalone leios-votes mini-protocol
	// (protocol 20) toward peers. This is a dingo extension that is ahead
	// of the IOG Leios prototype: the prototype Haskell node does not run a
	// leios-votes responder, so sending on protocol 20 makes its muxer tear
	// down the whole bearer (observed as "connection reset by peer"). On the
	// prototype network, votes are instead pushed inline over leios-notify
	// (MsgVotes, tag 4). Keep this disabled when talking to the prototype;
	// enable it only for peers known to support the standalone protocol.
	EnableLeiosVotes bool
	// EnableLeiosTxFetch requests endorser-block transaction bodies over
	// leios-fetch in response to the peer's transactions offer
	// (MsgBlockTxsOffer) — the relay's signal that the EB's transactions are
	// ready. It is enabled on the Leios network (wired from
	// enableLeiosNetworking in node.go). Fetching before that offer (e.g. right
	// after the EB manifest) makes the IOG prototype relay reset the
	// connection, so the fetch is gated on the txs offer rather than disabled
	// outright. Best-effort: a fetch failure never tears down the shared
	// connection.
	EnableLeiosTxFetch bool
	// LeiosTxFetchTailBudget bounds how long an endorser-block tx fetch keeps
	// re-requesting the still-diffusing tail (the relay diffuses an EB's
	// transactions over several seconds, so the last partial window may lag)
	// before giving up, instead of aborting on the first no-progress round.
	// Zero disables tail-retry (fetch aborts on the first miss). Sourced from
	// the Leios diffusion window in node.go.
	LeiosTxFetchTailBudget time.Duration
	// KeepAliveTimeout overrides how long the keep-alive client waits for a
	// peer's pong before treating the connection as failed. Zero uses the
	// gouroboros default (10s). It is raised on the Musashi prototype network
	// (to okeepalive.ServerTimeout) so a pong delayed by the single relay's
	// saturated shared muxer does not trigger a false-positive drop and an
	// expensive reconnect + fork rollback; see keepaliveConnOpts. Values above
	// that bound are clamped there. Unset (0) on other networks, so dead peers
	// are still evicted quickly.
	KeepAliveTimeout time.Duration

	// Node dependencies, installed and validated by Wire rather than by
	// NewOuroboros. They live here rather than in a separate type so there is
	// one struct describing everything Ouroboros is given, but they are read
	// at a different point in the lifecycle than the settings above: see
	// Wire, and the field-ownership table in its doc comment. NewOuroboros
	// ignores every field in this group, with the documented exception of
	// EventBus and ConnManager above, which it also accepts so a caller that
	// already holds them (chiefly tests) can supply them up front.
	//
	// These cannot be constructor arguments because the wiring graph is
	// cyclic: ledger construction takes EndorserBlockTxsByHash,
	// FetchEndorserBlockByPoint and BlockfetchClientRequestRange from
	// Ouroboros, connmanager takes ConfigureListeners and OutboundConnOpts,
	// and peergov takes RequestPeersFromPeer. Ouroboros must therefore be
	// built before any of them exists.
	LedgerState ProtocolLedger
	// ChainLedger is the neutral SDK role over LedgerState. Node composition
	// supplies the Cardano adapter so protocol code reads shared chain state
	// through the plugin boundary.
	ChainLedger sdkchain.Ledger
	// LeiosAnnouncementLedger is the narrow ledger read/validation boundary
	// required when EnableLeios is true. Node composition supplies the same
	// LedgerState instance through this restricted surface.
	LeiosAnnouncementLedger LeiosAnnouncementLedger
	Mempool                 mempool.Service
	// ChainMempool is the optional chain role used for transaction admission.
	// Node composition adapts the selected built-in Cardano mempool provider.
	ChainMempool   sdkchain.Mempool
	ChainsyncState *chainsync.State
	PeerGov        *peergov.PeerGovernor
}

func (o *Ouroboros) tracingContext() context.Context {
	if o.config.TracingContext != nil {
		return o.config.TracingContext
	}
	return context.Background()
}

type blockfetchMetrics struct {
	servedBlockCount   prometheus.Counter
	blockDelay         prometheus.Gauge
	lateBlocks         prometheus.Counter
	blockDelayCdfOne   prometheus.Gauge
	blockDelayCdfThree prometheus.Gauge
	blockDelayCdfFive  prometheus.Gauge
	totalBlocksFetched atomic.Int64
	blocksUnder1s      atomic.Int64
	blocksUnder3s      atomic.Int64
	blocksUnder5s      atomic.Int64
	// Ring of the last N at-tip block delays, exported by block slot so a
	// per-block chart sees every block; blockDelay above keeps only the most
	// recent one, which a scrape interval longer than the block gap misses.
	recentDelays *recentBlockDelays
	// Histogram of the same at-tip delays by Leios ranking-block kind, so
	// the share of blocks under 1s/3s/5s can be computed from le buckets.
	blockDelayByKind *prometheus.HistogramVec
	// Ring of the distinct blocks observed competing for each of the same
	// heights tracked by recentDelays, so a dashboard can tell a fork-battle
	// delay from a genuinely slow fetch. See RecordForkBattleParticipants.
	recentForks *recentForkBattles
	// Wall-clock time spent decoding one fetched block's raw CBOR bytes
	// into a gledger.Block, by stage ("decode"). Only observed on a
	// decode-cache miss, since a hit reuses another connection's already
	// decoded result and does no decode work of its own. See
	// dingo_ledger_block_stage_duration_seconds in the ledger package for
	// the header-verify/validate/apply stages that follow once a decoded
	// block reaches the ledger.
	//
	// "enqueue" is the time the blockfetch receive callbacks spend handing
	// an event to the per-connection forward queue. "ledger_publish" is the
	// time the forwarder spends in EventBus.Publish delivering it to the
	// ledger, which includes any ledger backpressure.
	stageDuration      *prometheus.HistogramVec
	stageDecode        prometheus.Observer
	stageEnqueue       prometheus.Observer
	stageLedgerPublish prometheus.Observer
	// inFlightBytes/inFlightBlocks are the aggregate size and count of
	// blockfetch events received from peers but not yet handed to the
	// ledger by the per-connection forwarder (blockfetch_forward.go).
	// Aggregated across every connection rather than labelled by
	// connection_id, whose series would grow without bound with reconnects.
	inFlightBytes  prometheus.Gauge
	inFlightBlocks prometheus.Gauge
	// forwardOverflows counts connections closed because their forward
	// queue reached blockfetchForwardMaxBytes or blockfetchForwardMaxEvents.
	forwardOverflows prometheus.Counter
	// requestsIssued counts range requests accepted by a peer's blockfetch
	// client, and requestsCompleted the terminal outcomes reported through
	// RangeDoneFunc for those requests only, by result ("ok" or "error"), so
	// completed never exceeds issued. Neither is labelled by
	// connection: those series would grow without bound with reconnects.
	// Together with lastRequestUnixNano they tell a node that is fetching
	// from one that has headers queued and is not.
	requestsIssued       prometheus.Counter
	requestsCompletedOK  prometheus.Counter
	requestsCompletedErr prometheus.Counter
	// lastRequestUnixNano is when the most recent request was issued, or
	// zero before the first. One atomic store per request.
	lastRequestUnixNano atomic.Int64
}

// NewOuroboros builds a fully-wired Ouroboros. Every dependency is supplied up
// front and validated here, so the returned instance can never be observed in
// a partially-wired state.
//
// The node satisfies the apparent cycle — ledger, connmanager and peergov each
// consume callbacks from Ouroboros — by passing closures that resolve
// n.ouroboros at call time rather than method values bound at construction,
// and by giving connmanager lazy listener providers. See the composition
// order in Node.Run.
//
// The returned instance owns EventBus subscriptions and Prometheus collectors
// on registries that outlive it, so callers must Close it. The live
// snapshot/restore path depends on that: it discards this instance along with
// the dependencies it was built from and constructs a replacement.
func NewOuroboros(cfg OuroborosConfig) (*Ouroboros, error) {
	if err := cfg.validateDependencies(); err != nil {
		return nil, err
	}
	maxClients := cfg.ChainsyncState.MaxClients()
	admittedHeadroom := ledger.ChainsyncEventBufferSize + 1 + maxClients
	if err := ledger.ValidateChainsyncHeaderCapacity(admittedHeadroom); err != nil {
		return nil, fmt.Errorf("invalid chainsync capacity: %w", err)
	}
	return newOuroboros(cfg), nil
}

// newOuroboros constructs without validating dependencies. Production code
// goes through NewOuroboros; this exists for in-package tests that exercise a
// single protocol handler and would otherwise have to stand up a database,
// mempool, connection manager and peer governor to do it.
func newOuroboros(cfg OuroborosConfig) *Ouroboros {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	cfg.Logger = cfg.Logger.With("component", "ouroboros")
	catchUpBandWait := catchUpBandWaitTimeoutFor(cfg.ChainsyncBlockTimeout)
	cfg.ChainsyncBlockTimeout = effectiveChainsyncBlockTimeout(
		cfg.ChainsyncBlockTimeout,
	)
	futureHeaderResyncCtx, futureHeaderResyncCancel := context.WithCancel(
		context.Background(),
	)
	leiosValidationCtx, leiosValidationCancel := context.WithCancel(
		context.Background(),
	)
	o := &Ouroboros{
		leiosGCSignal:           make(chan struct{}, 1),
		config:                  cfg,
		registerer:              newTrackingRegisterer(cfg.PromRegistry),
		eventBus:                cfg.EventBus,
		connManager:             cfg.ConnManager,
		ledgerState:             cfg.LedgerState,
		leiosAnnouncementLedger: cfg.LeiosAnnouncementLedger,
		leiosValidationCtx:      leiosValidationCtx,
		leiosValidationCancel:   leiosValidationCancel,
		leiosValidationSlots:    make(chan struct{}, 2),
		mempool:                 cfg.Mempool,
		chainMempool:            cfg.ChainMempool,
		chainsyncState:          cfg.ChainsyncState,
		peerGov:                 cfg.PeerGov,
		blockFetchStarts:        make(map[blockFetchKey]time.Time),
		blockFetchDoneEarly:     make(map[blockFetchKey]error),
		localstatequeryAcquiredPoints: make(
			map[ouroboros.ConnectionId]ledger.QueryPoint,
		),
		localstatequeryOwners: make(
			map[ouroboros.ConnectionId]*olocalstatequery.Server,
		),
		localstatequerySessions: make(
			map[ouroboros.ConnectionId]*localstatequerySession,
		),
		blockfetchNoBlocksCounts: make(
			map[ouroboros.ConnectionId]blockfetchNoBlocksState,
		),
		blockfetchLookupSlots: make(
			chan struct{},
			blockfetchMaxConcurrentPointLookups,
		),
		chainsyncStats: make(
			map[ouroboros.ConnectionId]*chainsyncPeerStats,
		),
		chainsyncScheduleAt:           defaultChainsyncScheduleAt,
		chainsyncHeaderHistoryLimit:   defaultChainsyncHeaderHistoryLimit,
		corroborationHoldTimeout:      defaultCorroborationHoldTimeout,
		dynamoCorroborationHoldBudget: defaultDynamoCorroborationHoldBudget,
		catchUpBandWaitTimeout:        catchUpBandWait,
		eagernessWaitTimeout:          catchUpBandWait,
		chainsyncArrivalNow:           time.Now,
		futureHeaderResyncs: make(
			map[ouroboros.ConnectionId]*scheduledChainsyncResync,
		),
		deferredHeaderRecovery: make(
			map[ouroboros.ConnectionId]deferredHeaderRecoveryState,
		),
		chainsyncReintersectTimeout: defaultChainsyncReintersectTimeout,
		observerParkPoll:            defaultObserverParkPoll,
		chainsyncReintersecting: make(
			map[ouroboros.ConnectionId]*chainsyncReintersectRun,
		),
		chainsyncCursorEpochs: make(map[ouroboros.ConnectionId]uint64),
		chainsyncLostCursorReintersects: make(
			map[ouroboros.ConnectionId]time.Time,
		),
		futureHeaderResyncCtx:    futureHeaderResyncCtx,
		futureHeaderResyncCancel: futureHeaderResyncCancel,
		blockDecodeCache: newDecodeCacheWithByteLimit[gledger.Block](
			blockDecodeCacheMaxBytes,
		),
		headerDecodeCache: newDecodeCacheWithByteLimit[gledger.BlockHeader](
			headerDecodeCacheMaxBytes,
		),
		leiosEndorserBlocks:  make(map[string]*leiosEndorserBlockData),
		leiosBackfillSources: make(map[string]*leiosBackfillPointSources),
		leiosPendingOffers: make(
			map[string]map[leiosPendingOfferKey]leiosPendingOffer,
		),
		leiosSelectedHeaders: make(
			map[string]map[string]map[string]selectedLeiosHeader,
		),
		leiosClosureWaiters: make(map[string][]chan struct{}),
		leiosServeWaiters: make(
			map[ouroboros.ConnectionId][]leiosServeWaiter,
		),
		leiosEBLog:                newLeiosForgedEBLog(),
		leiosAnnouncements:        make(map[string]leiosAnnouncement),
		leiosAnnouncementInFlight: make(map[string]struct{}),
		leiosInvalidAnnouncements: ratewindow.NewFixedWindow(
			leiosInvalidAnnouncementWindow,
			0,
			0,
			leiosInvalidAnnouncementMaxPeers,
		),
		leiosDeferredAnnouncements: make(map[string]leiosDeferredAnnouncement),
		leiosAnnouncementSizes:     make(map[string]uint64),
		leiosAnnouncementSlots:     make(map[string]map[uint64]struct{}),
		leiosAnnouncementElections: make(map[string]map[string]struct{}),
	}
	o.blockfetchRangeAdmission = newBlockfetchRangeAdmission(
		cfg.BlockfetchMaxRangesPerConn,
		cfg.BlockfetchMaxRangesGlobal,
	)
	o.blockfetchConnClient = o.blockfetchConnClientLive
	o.chainsyncHasBestPeer = cfg.ChainsyncHasBestPeer
	o.initChainsyncJumping()
	o.blockfetchRangeBytes = func(ocommon.Point, ocommon.Point) uint64 { return 0 }
	if !isNilInterface(o.ledgerState) {
		o.chainLedger = cfg.ChainLedger
		o.blockfetchRangeBytes = o.ledgerState.BlockfetchRangeExpectedBytes
		o.chainsyncHeaderBackpressure = o.ledgerState.AwaitChainsyncHeaderCapacity
		o.chainsyncHeaderAdmission = o.ledgerState.AwaitChainsyncHeaderAdmission
		o.chainsyncObserverHorizonWait = o.ledgerState.AwaitObserverHeaderHorizon
		o.chainsyncHeaderSlotTime = o.ledgerState.SlotToTime
		o.chainsyncLocalTipBlock = func() (uint64, uint64) {
			k := max(o.ledgerSecurityParam(), 0)
			return o.ledgerTip().BlockNumber, uint64(k)
		}
		o.leiosImmutableSlot = func(
			ctx context.Context,
		) (uint64, bool, error) {
			point, found, err := o.ledgerState.ImmutablePoint(ctx)
			return point.Slot, found, err
		}
		o.leiosPinAdvance = o.ledgerState.AdvanceLeiosPins
		o.chainsyncHeaderCheckpoint = o.ledgerState.ValidateHeaderCheckpoint
		if k := o.ledgerSecurityParam(); k > 0 {
			o.chainsyncHeaderHistoryLimit = k + 1
		}
		o.deferredRecoveryCooldown = deferredRecoveryCooldownFor(
			o.ledgerSecurityParam(),
			o.ledgerState.ActiveSlotCoeff(),
			o.ledgerSlotLength(),
		)
		o.chainSelectionShouldVerifyHeaderCrypto = o.ledgerState.ShouldVerifyChainSelectionHeaderCrypto
		o.chainSelectionVerifyHeaderCrypto = o.ledgerState.ValidatePeerChainSelectionHeaderCryptoWithGeneration
		o.chainsyncLocalChainTips = func() ([]byte, []byte) {
			c := o.ledgerState.Chain()
			if c == nil {
				return nil, nil
			}
			return c.Tip().Point.Hash, c.HeaderTip().Point.Hash
		}
	}
	// Initialize per-peer TxSubmission rate limiter
	txRate := cfg.MaxTxSubmissionsPerSecond
	if txRate > 0 {
		// Burst allows small batches: 2x the per-second rate
		burst := float64(txRate) * 2
		o.txSubmissionRateLimiter = newTxSubmissionRateLimiter(
			float64(txRate),
			burst,
		)
	}
	if cfg.PromRegistry != nil {
		o.initBlockfetchMetrics()
		o.initHeaderArrivalMetrics()
		o.initProtocolMetrics()
		o.initLeiosMetrics()
		o.initChainsyncMetrics()
		o.initDecodeCacheMetrics()
	}
	o.subscribeLeiosAnnouncementRetries()
	o.subscribeTracked(ledger.BlockEventType, o.signalLeiosGC)
	o.subscribeDeferredHeaderRecovery()
	o.restoreLeiosVerifiedEbSlot()
	return o
}

func (o *Ouroboros) initBlockfetchMetrics() {
	promautoFactory := promauto.With(o.registerer)
	o.blockfetchMetrics = &blockfetchMetrics{}
	o.blockfetchMetrics.servedBlockCount = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_served_block_count_int",
			Help: "total blocks served to clients",
		},
	)
	o.blockfetchMetrics.blockDelay = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_blockfetchclient_blockdelay_s",
			Help: "delay in seconds for the most recent block fetch",
		},
	)
	o.blockfetchMetrics.recentDelays = newRecentBlockDelays()
	o.registerer.MustRegister(o.blockfetchMetrics.recentDelays)
	o.blockfetchMetrics.blockDelayByKind = newBlockDelayByKindHistogram()
	o.registerer.MustRegister(o.blockfetchMetrics.blockDelayByKind)
	o.blockfetchMetrics.recentForks = newRecentForkBattles()
	o.registerer.MustRegister(o.blockfetchMetrics.recentForks)
	o.blockfetchMetrics.lateBlocks = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_blockfetchclient_lateblocks",
			Help: "blocks that took more than 5 seconds to fetch",
		},
	)
	o.blockfetchMetrics.blockDelayCdfOne = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_blockfetchclient_blockdelay_cdfOne",
			Help: "percentage of blocks fetched in less than 1 second",
		},
	)
	o.blockfetchMetrics.blockDelayCdfThree = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_blockfetchclient_blockdelay_cdfThree",
			Help: "percentage of blocks fetched in less than 3 seconds",
		},
	)
	o.blockfetchMetrics.blockDelayCdfFive = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_blockfetchclient_blockdelay_cdfFive",
			Help: "percentage of blocks fetched in less than 5 seconds",
		},
	)
	o.blockfetchMetrics.stageDuration = promautoFactory.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "dingo_blockfetch_stage_duration_seconds",
			Help: "wall-clock time spent in each blockfetch-owned stage of per-block processing, by stage: decode (CBOR-decoding one fetched block's raw bytes, on a decode-cache miss only), enqueue (handing a received block or batch-done marker to the connection's forward queue) and ledger_publish (delivering it to the ledger). Observed only for events received through blockfetch, so it does not move while no range is being fetched",
			// 100us to ~419s, matching
			// dingo_ledger_block_stage_duration_seconds's bucket range (see
			// its doc comment for why) so the two histograms stay
			// comparable across the same block's stages.
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 23),
		},
		[]string{"stage"},
	)
	o.blockfetchMetrics.stageDecode = o.blockfetchMetrics.stageDuration.
		WithLabelValues("decode")
	o.blockfetchMetrics.stageEnqueue = o.blockfetchMetrics.stageDuration.
		WithLabelValues("enqueue")
	o.blockfetchMetrics.stageLedgerPublish = o.blockfetchMetrics.stageDuration.
		WithLabelValues("ledger_publish")
	o.blockfetchMetrics.inFlightBytes = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_blockfetch_inflight_bytes",
			Help: "aggregate bytes of blockfetch blocks received from peers but not yet handed to the ledger, across all connections",
		},
	)
	o.blockfetchMetrics.inFlightBlocks = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_blockfetch_inflight_blocks",
			Help: "aggregate count of blockfetch events (blocks and batch-done markers) received from peers but not yet handed to the ledger, across all connections",
		},
	)
	o.blockfetchMetrics.forwardOverflows = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_blockfetch_forward_overflow_total",
			Help: "connections closed because their queue of blockfetch events awaiting the ledger reached its byte or event limit",
		},
	)
	o.blockfetchMetrics.requestsIssued = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_blockfetch_requests_issued_total",
			Help: "blockfetch range requests accepted by a peer's blockfetch client; flat while headers are queued means no new request is being accepted, though one already accepted may still be delivering (compare dingo_blockfetch_requests_completed_total)",
		},
	)
	requestsCompleted := promautoFactory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_blockfetch_requests_completed_total",
			Help: "blockfetch range requests counted in dingo_blockfetch_requests_issued_total that reached a terminal outcome, by result: ok, or error (NoBlocks or any transport or protocol failure); never exceeds the issued count",
		},
		[]string{"result"},
	)
	o.blockfetchMetrics.requestsCompletedOK = requestsCompleted.
		WithLabelValues("ok")
	o.blockfetchMetrics.requestsCompletedErr = requestsCompleted.
		WithLabelValues("error")
	promautoFactory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_blockfetch_last_request_timestamp_seconds",
			Help: "unix time the most recent blockfetch range request was issued, or 0 when none has been issued since start",
		},
		func() float64 {
			nanos := o.blockfetchMetrics.lastRequestUnixNano.Load()
			if nanos == 0 {
				return 0
			}
			return float64(nanos) / float64(time.Second)
		},
	)
}

// isTrustedNtCListener reports whether l is verified reachable only from
// this machine, the actual property ConfigureListeners' disabled mux
// segment-read timeout depends on for safety -- "NtC" alone does
// not imply this: internal/node/node.go builds a UseNtC listener for both
// cfg.SocketPath (a Unix socket, always local-only by construction) and
// cfg.PrivateBindAddr:cfg.PrivatePort (an operator-configurable TCP
// address, defaulting to loopback but not code-enforced to stay there).
//
// A Unix-domain listener is trusted unconditionally: reaching it at all
// already requires filesystem access to this machine, the same trust
// boundary a TCP loopback bind provides. A TCP listener is trusted only
// when every address it could actually be reached at resolves to a
// loopback IP -- net.ResolveTCPAddr is used (not a string compare against
// "127.0.0.1"/"localhost") so a hostname, IPv6 "::1", or "localhost" are
// all recognised the same way a client connecting to this listener would
// resolve them. Anything else (including a wildcard bind like "0.0.0.0",
// which resolves to the unspecified address, not a loopback one) is
// untrusted, and gets gouroboros' own anti-DoS defaults instead. When the
// caller supplies a bound Listener, its Addr is authoritative; ListenAddress
// is used only when the connection manager will bind the listener itself.
func isTrustedNtCListener(l connmanager.ListenerConfig) bool {
	if l.Listener != nil {
		switch addr := l.Listener.Addr().(type) {
		case *net.TCPAddr:
			return addr.IP != nil && addr.IP.IsLoopback()
		case *net.UnixAddr:
			return true
		default:
			return false
		}
	}
	if l.ListenNetwork == "unix" {
		return true
	}
	if l.ListenNetwork != "tcp" {
		return false
	}
	addr, err := net.ResolveTCPAddr("tcp", l.ListenAddress)
	if err != nil || addr.IP == nil {
		return false
	}
	return addr.IP.IsLoopback()
}

func (o *Ouroboros) ConfigureListeners(
	ctx context.Context,
	listeners []connmanager.ListenerConfig,
) []connmanager.ListenerConfig {
	tmpListeners := make([]connmanager.ListenerConfig, len(listeners))
	for idx, l := range listeners {
		if l.UseNtC {
			// Node-to-client. trusted gates the disabled mux segment-read
			// timeout to a listener verified local-only (a Unix socket, or
			// TCP actually bound to loopback) -- see isTrustedNtCListener's
			// doc comment. It lets a large, legitimate query (a
			// whole-UTxO-set walk) run past gouroboros' anti-DoS default,
			// which is only safe to grant to a listener no non-local caller
			// can reach:
			// a PrivateBindAddr an
			// operator has pointed at a non-loopback address gets
			// gouroboros' own defaults instead, same as any other NtC
			// server would for an address reachable beyond this machine.
			//
			// A TCP address is resolved and rewritten to its numeric form
			// here, before classification, so the address
			// isTrustedNtCListener judges and the address startListener
			// later binds (connmanager/listener.go) are the exact same
			// literal string. Resolving the original hostname/"localhost"
			// independently in each place would let two separate DNS
			// lookups disagree -- a listener classified trusted from one
			// answer could then bind to a different, non-loopback address
			// DNS gives on the second lookup, handing that non-loopback
			// listener the disabled segment-read timeout meant only for a
			// verified-local one. A resolution failure here is
			// left for startListener's own bind to report --
			// isTrustedNtCListener treats it as untrusted either way.
			if l.Listener == nil && l.ListenNetwork == "tcp" {
				if addr, err := net.ResolveTCPAddr("tcp", l.ListenAddress); err == nil {
					l.ListenAddress = addr.String()
				}
			}
			trusted := isTrustedNtCListener(l)
			l.TrustedLocal = trusted
			ntcOpts := []ouroboros.ConnectionOptionFunc{
				ouroboros.WithNetworkMagic(o.config.NetworkMagic),
				o.chainsyncConnectionConfigOption(ctx, false, trusted),
				ouroboros.WithLocalStateQueryConfig(
					olocalstatequery.NewConfig(
						o.localstatequeryServerConnOpts(trusted)...,
					),
				),
				ouroboros.WithLocalTxMonitorConfig(
					olocaltxmonitor.NewConfig(
						o.localtxmonitorServerConnOpts(trusted)...,
					),
				),
				ouroboros.WithLocalTxSubmissionConfig(
					olocaltxsubmission.NewConfig(
						o.localtxsubmissionServerConnOpts(trusted)...,
					),
				),
			}
			if trusted {
				// LocalStateQuery has no protocol-level timeout at all
				// (Ouroboros Network Specification section 3.13.4: "No
				// timeouts") -- a large query, like a whole-UTxO-set walk
				// against this node's disk-backed store, can legitimately
				// take minutes. gouroboros' mux applies a fixed 120s
				// segment-read timeout by default as an anti-DoS guard
				// against an untrusted remote peer, which does not describe
				// a verified-local-only NtC client; disabling it here is
				// what stops a slow-but-legitimate reply from getting the
				// connection killed mid-flight.
				// Real cardano-node's own mux applies no equivalent timeout
				// on local NtC connections either.
				ntcOpts = append(
					ntcOpts,
					ouroboros.WithMuxerSegmentReadTimeout(0),
				)
			}
			l.ConnectionOpts = append(l.ConnectionOpts, ntcOpts...)
		} else {
			// Node-to-node config: full duplex with both client and
			// server handlers, matching cardano-node behavior. This
			// allows a single inbound TCP connection to carry both
			// directions of the Ouroboros mini-protocols.
			l.ConnectionOpts = append(
				l.ConnectionOpts,
				ouroboros.WithFullDuplex(true),
				ouroboros.WithKeepAlive(true),
				ouroboros.WithKeepAliveConfig(
					okeepalive.NewConfig(o.keepaliveConnOpts()...),
				),
				ouroboros.WithPeerSharing(o.config.PeerSharing),
				ouroboros.WithNetworkMagic(o.nodeToNodeNetworkMagic()),
				ouroboros.WithPeerSharingConfig(
					o.peerSharingConfig(),
				),
				ouroboros.WithTxSubmissionConfig(
					otxsubmission.NewConfig(
						slices.Concat(
							o.txsubmissionClientConnOpts(),
							o.txsubmissionServerConnOpts(),
						)...,
					),
				),
				o.chainsyncConnectionConfigOption(ctx, true),
				ouroboros.WithBlockFetchConfig(
					blockfetchConfig(
						slices.Concat(
							o.blockfetchClientConnOpts(),
							o.blockfetchServerConnOpts(),
						)...,
					),
				),
			)
			if o.config.EnableLeios {
				l.ConnectionOpts = append(
					l.ConnectionOpts,
					ouroboros.WithLeiosFetchConfig(
						oleiosfetch.NewConfig(
							slices.Concat(
								o.leiosfetchClientConnOpts(),
								o.leiosfetchServerConnOpts(),
							)...,
						),
					),
					ouroboros.WithLeiosNotifyConfig(
						oleiosnotify.NewConfig(
							slices.Concat(
								o.leiosnotifyClientConnOpts(),
								o.leiosnotifyServerConnOpts(),
							)...,
						),
					),
					ouroboros.WithLeiosVotesConfig(
						oleiosvotes.NewConfig(
							slices.Concat(
								o.leiosvotesClientConnOpts(),
								o.leiosvotesServerConnOpts(),
							)...,
						),
					),
				)
			}
		}
		tmpListeners[idx] = l
	}
	return tmpListeners
}

func (o *Ouroboros) OutboundConnOpts(
	ctx context.Context,
) []ouroboros.ConnectionOptionFunc {
	opts := []ouroboros.ConnectionOptionFunc{
		ouroboros.WithNetworkMagic(o.nodeToNodeNetworkMagic()),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithKeepAlive(true),
		ouroboros.WithKeepAliveConfig(
			okeepalive.NewConfig(o.keepaliveConnOpts()...),
		),
		ouroboros.WithFullDuplex(true),
		ouroboros.WithPeerSharing(o.config.PeerSharing),
		ouroboros.WithPeerSharingConfig(
			o.peerSharingConfig(),
		),
		ouroboros.WithTxSubmissionConfig(
			otxsubmission.NewConfig(
				slices.Concat(
					o.txsubmissionClientConnOpts(),
					o.txsubmissionServerConnOpts(),
				)...,
			),
		),
		o.chainsyncConnectionConfigOption(ctx, true),
		ouroboros.WithBlockFetchConfig(
			blockfetchConfig(
				slices.Concat(
					o.blockfetchClientConnOpts(),
					o.blockfetchServerConnOpts(),
				)...,
			),
		),
	}
	if o.config.EnableLeios {
		opts = append(
			opts,
			ouroboros.WithLeiosFetchConfig(
				oleiosfetch.NewConfig(
					slices.Concat(
						o.leiosfetchClientConnOpts(),
						o.leiosfetchServerConnOpts(),
					)...,
				),
			),
			ouroboros.WithLeiosNotifyConfig(
				oleiosnotify.NewConfig(
					slices.Concat(
						o.leiosnotifyClientConnOpts(),
						o.leiosnotifyServerConnOpts(),
					)...,
				),
			),
			ouroboros.WithLeiosVotesConfig(
				oleiosvotes.NewConfig(
					slices.Concat(
						o.leiosvotesClientConnOpts(),
						o.leiosvotesServerConnOpts(),
					)...,
				),
			),
		)
	}
	return opts
}

func (o *Ouroboros) HandleConnClosedEvent(evt event.Event) {
	e, ok := evt.Data.(connmanager.ConnectionClosedEvent)
	if !ok {
		o.config.Logger.Warn(
			"received unexpected event data type for connection closed event",
			"expected", "connmanager.ConnectionClosedEvent",
			"got", fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	connId := e.ConnectionId
	o.cancelFutureHeaderResync(connId)
	o.clearDeferredHeaderRecovery(connId)
	o.deferredHeaderRecoveryMu.Lock()
	delete(o.withheldAncestryRetry, connId)
	o.deferredHeaderRecoveryMu.Unlock()
	o.forgetAcceptedHeaderTip(connId)
	o.forgetServedActivity(connId)
	o.forgetLeiosPeerOfferStates()
	o.chainsyncReintersectMu.Lock()
	delete(o.chainsyncCursorEpochs, connId)
	delete(o.chainsyncLostCursorReintersects, connId)
	o.chainsyncReintersectMu.Unlock()

	// Counts keep-alive pong timeouts.
	if classifyKeepaliveTimeoutClose(e.Error) {
		o.recordKeepaliveTimeout()
	}

	localRestart := e.Error == nil &&
		event.IsLocalChainsyncResyncReason(e.LocalCloseReason)
	if o.peerGov != nil && !localRestart {
		o.peerGov.UpdatePeerConnectionStability(connId, 0.0)
	}

	// Remove outbound chainsync selection state. Server-side state is removed
	// by the connection-owner callback so a delayed close cannot delete a
	// replacement connection that shares the same ConnectionId.
	if o.chainsyncState != nil {
		o.chainsyncState.RemoveClientConnId(connId)
	}
	// After the client is removed, so that a dynamo rotation can take the
	// ingress slot it held.
	o.csjForget(connId)
	// Remove mempool consumer
	if o.mempool != nil {
		o.mempool.RemoveConsumer(connId)
	}
	// Clean up any pending block fetch start times and NoBlocks counters.
	// blockFetchStarts is keyed by (connId, requestId), and pipelining can
	// leave more than one entry outstanding for this connId, so every
	// matching key must be removed rather than a single connId-only key.
	o.blockFetchMutex.Lock()
	for key := range o.blockFetchStarts {
		if key.connId == connId {
			delete(o.blockFetchStarts, key)
		}
	}
	// A terminal-before-registration marker is normally consumed by the
	// dispatching call itself. It survives only when that call ends up
	// returning an error instead -- gouroboros can fail an already-queued
	// request during protocol shutdown, so its RangeDoneFunc runs while the
	// send that queued it is still on its way to failing -- which is a
	// teardown, and is therefore exactly this path.
	for key := range o.blockFetchDoneEarly {
		if key.connId == connId {
			delete(o.blockFetchDoneEarly, key)
		}
	}
	delete(o.blockfetchNoBlocksCounts, connId)
	o.blockFetchMutex.Unlock()
	o.releaseBlockfetchForwardOverflow(connId)
	// Clean up chainsync stats
	o.chainsyncMutex.Lock()
	delete(o.chainsyncStats, connId)
	o.chainsyncMutex.Unlock()
	// Clean up TxSubmission rate limiter state
	if o.txSubmissionRateLimiter != nil {
		o.txSubmissionRateLimiter.RemovePeer(connId)
	}
	// Clean up Leios vote serving state
	if o.leiosVotes != nil {
		o.leiosVotes.RemoveConnection(leiosConnectionIdString(connId))
	}
	o.dropDeferredLeiosAnnouncements(leiosConnectionIdString(connId))
	// Drop the per-connection leios-fetch guard. In-flight fetch goroutines
	// hold their own reference, so they finish safely after this.
	if guard, ok := o.leiosFetchGuards.Load(connId); ok {
		guard.(*leiosFetchGuard).cancelPendingLeiosFetches()
	}
	o.cancelLeiosTxFetchWaiters(connId)
	o.leiosFetchGuards.Delete(connId)
}

func (o *Ouroboros) HandlePeerEligibilityChangedEvent(evt event.Event) {
	e, ok := evt.Data.(peergov.PeerEligibilityChangedEvent)
	if !ok {
		o.config.Logger.Warn(
			"received unexpected event data type for peer eligibility change event",
			"expected",
			"peergov.PeerEligibilityChangedEvent",
			"got",
			fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	_ = o.reconcileChainsyncIngressAdmission(
		e.ConnectionId,
		e.Eligible,
	)
}

func (o *Ouroboros) HandleOutboundConnEvent(evt event.Event) {
	e, ok := evt.Data.(peergov.OutboundConnectionEvent)
	if !ok {
		o.config.Logger.Warn(
			"received unexpected event data type for outbound connection event",
			"expected", "peergov.OutboundConnectionEvent",
			"got", fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	connId := e.ConnectionId

	// The node subscribes this handler before Wire runs, so an event that
	// arrives early must be dropped with a diagnostic. Without this the
	// o.connManager dereference below panics: GetConnectionById locks a mutex
	// on its receiver, so a nil connection manager is a nil dereference, not
	// a nil result.
	if !o.hasDependencies() {
		o.config.Logger.Error(
			"dropping outbound connection event received before wiring completed",
			"component",
			"network",
			"connection_id",
			connId.String(),
		)
		return
	}

	// Record connection stability observation for peer scoring
	// Successful outbound connection establishment indicates good stability
	if o.peerGov != nil {
		// Treat successful connection as positive stability signal (1.0)
		o.peerGov.UpdatePeerConnectionStability(connId, 1.0)
	}

	// Log the negotiated node-to-node protocol version and diffusion mode for
	// this connection. This is the key diagnostic for Leios mini-protocol
	// interop: it tells us which NtN version the peer agreed to, which
	// determines whether the peer runs responders for the Leios protocol IDs.
	if conn := o.connManager.GetConnectionById(connId); conn != nil {
		ver, verData := conn.ProtocolVersion()
		fullDuplex := false
		peerSharing := false
		if verData != nil {
			// DiffusionMode() returns the raw wire bool, where true means
			// initiator-only (half duplex) and false means
			// initiator-and-responder (full duplex). Compare against the
			// constant so the log reports the negotiated mode correctly.
			fullDuplex = verData.DiffusionMode() == oprotocol.DiffusionModeInitiatorAndResponder
			peerSharing = verData.PeerSharing()
		}
		o.config.Logger.Debug(
			"outbound connection handshake negotiated",
			"component", "network",
			"connection_id", connId.String(),
			"ntn_version", ver,
			"full_duplex", fullDuplex,
			"peer_sharing", peerSharing,
			"enable_leios", o.config.EnableLeios,
		)
	}

	// Start chainsync client for this connection if not already tracking it.
	// If chainsync negotiation fails, we return early and do NOT start
	// txsubmission -- the connection is unusable if chainsync fails because
	// the Ouroboros handshake/protocol negotiation has already failed and the
	// peer will reject further mini-protocol starts on this connection.
	if o.chainsyncState != nil {
		// The connection the start runs on: the failure path closes this
		// one, not a reconnect that reused the id meanwhile.
		startedConn := o.connManager.GetConnectionById(connId)
		if startedConn != nil &&
			!o.startOutboundChainsyncLocked(connId, startedConn) {
			return
		}
	}
	// Start txsubmission client
	if err := o.txsubmissionClientStart(connId); err != nil {
		o.config.Logger.Error(
			"failed to start txsubmission client",
			"error",
			err,
		)
		return
	}
	// Start leiosnotify client
	if o.config.EnableLeios {
		if err := o.leiosnotifyClientStart(connId); err != nil {
			o.config.Logger.Error(
				"failed to start leiosnotify client",
				"error",
				err,
			)
			return
		}
		// Start leiosvotes client only when the standalone leios-votes
		// protocol is enabled. The Leios prototype relays do not run a
		// protocol-20 responder, so initiating it resets the connection;
		// there, votes arrive inline over leios-notify instead.
		if o.config.EnableLeiosVotes {
			if err := o.leiosvotesClientStart(connId); err != nil {
				o.config.Logger.Error(
					"failed to start leiosvotes client",
					"error",
					err,
				)
				return
			}
		}
	}
}

// closeOutboundConnAfterChainsyncFailure closes the connection that chainsync
// failed to start on, so peer governance observes the failure and applies its
// reconnect backoff.
//
// It closes startedConn only if that is still the connection manager's current
// connection for this id. ConnectionId is a (local addr, remote addr) pair, so
// a reconnect to the same peer can legitimately produce the same id: looking
// the connection up again after the start returned could hand back a healthy
// replacement, and closing that would tear down a good peer for a failure that
// belonged to its predecessor.
func (o *Ouroboros) closeOutboundConnAfterChainsyncFailure(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	startedConn *ouroboros.Connection,
) {
	if startedConn == nil {
		return
	}
	if current := o.connManager.GetConnectionById(connId); current != startedConn {
		o.config.Logger.Debug(
			"outbound connection no longer current after chainsync start failure, not closing",
			"component",
			"network",
			"connection_id",
			connId.String(),
			"replaced",
			current != nil,
		)
		return
	}
	if closeErr := connmanager.CloseOuroborosConn(
		context.WithoutCancel(ctx),
		startedConn,
	); closeErr != nil {
		o.config.Logger.Debug(
			"failed to close outbound connection after chainsync start failure",
			"component", "network",
			"connection_id", connId.String(),
			"error", closeErr,
		)
	}
}

// HandleInboundConnEvent starts client-side mini-protocols on full-duplex
// inbound connections. When the remote peer negotiated InitiatorAndResponder
// mode, a single TCP connection can carry both directions of the Ouroboros
// protocols, matching cardano-node's connection manager behavior.
func (o *Ouroboros) HandleInboundConnEvent(evt event.Event) {
	e, ok := evt.Data.(connmanager.InboundConnectionEvent)
	if !ok {
		o.config.Logger.Warn(
			"received unexpected event data type for inbound connection event",
			"expected", "connmanager.InboundConnectionEvent",
			"got", fmt.Sprintf("%T", evt.Data),
		)
		return
	}
	// Skip node-to-client connections — N2N mini-protocols don't
	// apply to local client connections.
	if e.IsNtC {
		return
	}
	connId := e.ConnectionId

	// Subscribed before Wire runs, so drop early events rather than
	// dereferencing a nil connection manager. See HandleOutboundConnEvent.
	if !o.hasDependencies() {
		o.config.Logger.Error(
			"dropping inbound connection event received before wiring completed",
			"component",
			"network",
			"connection_id",
			connId.String(),
		)
		return
	}

	// Look up the connection to check its negotiated diffusion mode
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		o.config.Logger.Debug(
			"inbound connection not found, skipping client start",
			"connection_id", connId.String(),
		)
		return
	}

	// Only start client protocols if the peer negotiated full duplex
	_, versionData := conn.ProtocolVersion()
	if versionData == nil ||
		versionData.DiffusionMode() != oprotocol.DiffusionModeInitiatorAndResponder {
		o.config.Logger.Debug(
			"inbound connection is not full-duplex, skipping client start",
			"connection_id", connId.String(),
		)
		return
	}

	o.config.Logger.Info(
		"full-duplex inbound connection, starting client protocols",
		"connection_id", connId.String(),
	)

	// Start chainsync client on this full-duplex inbound connection.
	// If the chainsync client fails (e.g. intersection not found,
	// stale connection ID after rollback), close the connection so
	// it doesn't consume a per-IP slot as a zombie. Zombie
	// connections that lack chainsync but count toward the per-IP
	// limit can prevent functional reconnections, causing permanent
	// chainsync stalls after rollback events.
	//
	// Ingress eligibility is delegated to ChainsyncIngressEligible so a
	// trusted upstream peer that happens to dial us first still feeds
	// the ledger. Random inbound peers remain observability-only because
	// peergov filters them at chainSelectionEligible. The default when no
	// policy is wired is fail-closed for inbound: we will not feed the
	// ledger from a peer we never decided to trust.
	if o.chainsyncState != nil {
		ingressEligible := false
		if o.config.ChainsyncIngressEligible != nil {
			ingressEligible = o.config.ChainsyncIngressEligible(connId)
		}
		if o.registerTrackedChainsyncClient(connId, ingressEligible, false) {
			if err := o.chainsyncClientStart(connId); err != nil {
				o.chainsyncState.RemoveClientConnId(connId)
				o.config.Logger.Warn(
					"chainsync client failed on inbound connection, closing to free per-IP slot",
					"error",
					err,
					"connection_id",
					connId.String(),
				)
				_ = connmanager.CloseOuroborosConn(context.Background(), conn)
				return
			} else {
				o.config.Logger.Debug(
					"started chainsync client on inbound connection",
					"connection_id", connId.String(),
					"total_clients", o.chainsyncState.ClientConnCount(),
				)
			}
		}
	}
	// Start TxSubmission client on full-duplex inbound connections.
	// This registers a mempool consumer and sends Init() so we can
	// offer our transactions to the peer. Without this, peers that
	// connect TO us (and whose inbound suppresses our outbound dial)
	// would never receive our mempool transactions.
	//
	// The remote peer's TxSubmission server is guaranteed to be ready
	// because the Ouroboros handshake completed bilaterally before
	// either side starts mini-protocol messages — the remote's
	// NewConnection() has finished and all protocol handlers are
	// registered by the time our InboundConnectionEvent fires.
	if o.mempool != nil {
		if err := o.txsubmissionClientStart(connId); err != nil {
			o.config.Logger.Warn(
				"txsubmission client failed on inbound connection",
				"error", err,
				"connection_id", connId.String(),
			)
			// Non-fatal: the connection is still useful for
			// chainsync, keep-alive, and peer-sharing.
		} else {
			o.config.Logger.Debug(
				"started txsubmission client on inbound connection",
				"connection_id", connId.String(),
			)
		}
	}
	if o.config.EnableLeios {
		if err := o.leiosnotifyClientStart(connId); err != nil {
			o.config.Logger.Warn(
				"leiosnotify client failed on inbound connection",
				"error", err,
				"connection_id", connId.String(),
			)
		} else {
			o.config.Logger.Debug(
				"started leiosnotify client on inbound connection",
				"connection_id", connId.String(),
			)
		}
		if o.config.EnableLeiosVotes {
			if err := o.leiosvotesClientStart(connId); err != nil {
				o.config.Logger.Warn(
					"leiosvotes client failed on inbound connection",
					"error", err,
					"connection_id", connId.String(),
				)
			} else {
				o.config.Logger.Debug(
					"started leiosvotes client on inbound connection",
					"connection_id", connId.String(),
				)
			}
		}
	}
}
