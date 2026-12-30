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

package dingo

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"math/big"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/api/blockfrost"
	"github.com/blinklabs-io/dingo/api/kupo"
	"github.com/blinklabs-io/dingo/api/mcp"
	"github.com/blinklabs-io/dingo/api/mesh"
	"github.com/blinklabs-io/dingo/api/utxorpc"
	"github.com/blinklabs-io/dingo/bark"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/connmanager"
	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/dmq"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/blockpromote"
	"github.com/blinklabs-io/dingo/internal/chainsyncrecycler"
	"github.com/blinklabs-io/dingo/internal/committeeauth"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/blinklabs-io/dingo/internal/historyexpiry"
	"github.com/blinklabs-io/dingo/internal/koiosparity"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/blinklabs-io/dingo/internal/offchainmetadata"
	"github.com/blinklabs-io/dingo/internal/plannerstats"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/internal/promutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/kesagent"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/leios"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/dingo/mempool"
	midnightindexer "github.com/blinklabs-io/dingo/midnight/indexer"
	midnightserver "github.com/blinklabs-io/dingo/midnight/server"
	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/blinklabs-io/dingo/peergov"
	"github.com/blinklabs-io/dingo/plugin"
	sdkcardano "github.com/blinklabs-io/dingo/sdk/cardano"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/muxer"
	oblockfetch "github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/prometheus/client_golang/prometheus"
)

type Node struct {
	// blockfetchRangeOverride replaces the Ouroboros blockfetch range request
	// when set, so a test can serve candidate bodies without a live peer.
	blockfetchRangeOverride atomic.Pointer[func(
		ouroboros.ConnectionId, ocommon.Point, ocommon.Point,
	) (uint64, error)]
	connManager *connmanager.ConnectionManager
	peerGovMu   sync.RWMutex
	peerGov     *peergov.PeerGovernor
	// networkingCoreMu keeps actions that must use peerGov and connManager as
	// one generation from landing between live lifecycle quiesce and rebuild.
	// Restore and Truncate hold it for their complete operation; shutdown does
	// not, because it stops the retained chain selector while holding its own
	// lifecycle gates.
	networkingCoreMu sync.Mutex
	// poolRelayProvider backs peerGov's LedgerPeerProvider. Tracked here (not
	// a throwaway local) so quiesceForLiveLifecycleOp can Close it -- it has
	// no Stop of its own otherwise, so a live database restore/truncate,
	// which constructs a fresh one on every cycle, would leak its EventBus
	// subscription every time (node_lifecycle.go).
	poolRelayProvider      *ledger.PoolRelayProvider
	chainsyncState         *chainsync.State
	chainSelector          *chainselection.ChainSelector
	chainSelectionMetrics  *chainSelectionMetrics
	chainSelectorForGauges atomic.Pointer[chainselection.ChainSelector]
	lastEagernessLimit     atomic.Pointer[chainselection.EagernessLimit]
	equivocation           *equivocationDetector
	eventBus               *event.EventBus
	pluginHost             *plugin.Host
	consensusProvider      nodeconsensus.Provider
	destinationRegistry    *lifecycle.DestinationRegistry
	mempool                mempool.Service
	chainMempool           sdkchain.Mempool
	// chainManagerMu guards chainManager against the lifecycle teardown
	// and rebuild that run while the chain selector's callbacks read it.
	chainManagerMu         sync.RWMutex
	chainManager           *chain.ChainManager
	db                     *database.Database
	indexerDB              *database.Database
	datumIndexDB           *database.Database
	indexerStore           *indexerdb.Store
	storageFeatureBackfill atomic.Pointer[storageFeatureBackfill]
	releasingBlocks        atomic.Bool
	indexerWriter          IndexerWriter
	indexerWakeSub         event.EventSubscriberId
	ledgerState            *ledger.LedgerState
	snapshotMgr            *snapshot.Manager
	utxoSet                *utxoset.Set
	utxoSetTempDir         string
	// availableDiskBytes reports free space on a path's volume for the
	// ImmutableDB promotion check; nil uses the platform's.
	availableDiskBytes func(path string) (uint64, error)
	// anchoredUtxoSet is the open live UTxO set the anchor updater feeds. It
	// follows utxoSet across a live close and reopen, which the updater
	// goroutine cannot read without a race.
	anchoredUtxoSet   atomic.Pointer[utxoset.Set]
	utxoSetReconciled bool
	// utxoCkptMu, utxoCkptCancel and utxoCkptWG own the goroutine that copies
	// the live set into a checkpoint.
	utxoCkptMu     sync.Mutex
	utxoCkptCancel context.CancelFunc
	utxoCkptWG     sync.WaitGroup

	// durableCloseProgress overrides defaultDurableCloseProgressInterval
	// when positive.
	durableCloseProgress time.Duration
	// finishLedgerReimport completes a re-import whose live set swap
	// finished, recording its Mithril anchor and clearing its marks.
	finishLedgerReimport func(ctx context.Context, point ocommon.Point) error
	dbLifecycleMgr       *dblifecycle.Manager
	// indexerPlannerStatsMgr is read by the IndexerDB writer's progress hook
	// while startup sets it.
	indexerPlannerStatsMgr  atomic.Pointer[plannerstats.Manager]
	leiosVoteManager        *leios.VoteManager
	leiosPipelineManager    *leios.PipelineManager
	leiosAdaptiveEb         *leios.AdaptiveEbController
	bark                    *bark.Bark
	eventNodeIDOnce         sync.Once
	eventNodeIDValue        string
	remoteEvents            *bark.RemoteEvents
	historyExpiry           *historyexpiry.Pruner
	blockPromoter           *blockpromote.Promoter
	committeeAuthSync       *committeeauth.Syncer
	koiosParityObserver     *koiosparity.Observer
	midnightServer          *midnightserver.Server
	dmqStack                *dmq.Stack
	dmqStake                dmqStakeAuthority
	offchainMetadataFetcher *offchainmetadata.Fetcher
	tokenRegistrySync       *offchainmetadata.TokenRegistrySync
	midnightIndexer         *midnightindexer.Indexer
	// ouroborosRef holds the current Ouroboros. It is atomic because a live
	// snapshot/restore replaces the instance while EventBus handlers and
	// component callbacks -- which resolve it at call time, by design -- may
	// be reading it from other goroutines. Read it through the ouroboros()
	// accessor; the only writer is the replacement in
	// reinitializeNetworkingCore and the initial construction in Run.
	ouroborosRef atomic.Pointer[ouroborosPkg.Ouroboros]
	// leiosCertificateVerifier is leiosVoteManager as seen by the ledger's
	// certificate callback. The ledger's block-processing goroutine starts
	// before initLeiosVoteManager runs, at startup and after a live
	// restore/truncate, so the callback cannot read the plain field.
	leiosCertificateVerifier atomic.Pointer[leios.VoteManager]
	// ouroborosConfig retains the settings half of the config Run built, so a
	// live restore can reconstruct ouroboros against rebuilt dependencies
	// without recomputing them and drifting from Run.
	ouroborosConfig ouroborosPkg.OuroborosConfig
	blockForger     *forging.BlockForger
	// blockProducerCreds is the live credential set the forger, builder and
	// leader election draw on. The node owns it: it is the target of a
	// credential reload and is closed, zeroizing the keys, when the forging
	// path stops. An atomic pointer because the reload trigger runs on its
	// own goroutine, concurrently with a live lifecycle teardown.
	blockProducerCreds atomic.Pointer[forging.PoolCredentials]
	// kesAgentClient is set when a KES agent is configured: a local socket
	// client (shelleyKESAgentSocket) in either serve-key or sign mode, or a
	// remote sign client (shelleyKESAgentAddress).
	// validateBlockProducerStartup owns dialing/closing it (closing the prior
	// one before replacing it, so a live-lifecycle rebuild via
	// reinitializeBlockProducer cannot leak a connection); node_shutdown.go
	// closes it during graceful shutdown.
	kesAgentClient  io.Closer
	kesAgentCancel  context.CancelFunc
	kesAgentMetrics *kesagent.Metrics
	// kesAgentMetricsMu guards kesAgentMetrics' lazy creation: a sign-mode
	// reload builds its client outside the lifecycle gates.
	kesAgentMetricsMu sync.Mutex
	// keyReload is the in-place credential reload's state: the agent's
	// newer-certificate offers, the file watch and the reload metrics.
	keyReload      keyReloadState
	leaderElection nodeconsensus.LeaderScheduler
	// multiPool holds what forging for more than one pool adds: the other
	// pools' producers, the slot arbiter and the shared tracking of this
	// node's own blocks. Its zero value serves a single-pool node.
	multiPool multiPoolState
	// scheduleComputeGate bounds how many pools compute a leader schedule
	// at once; nil for a single pool.
	scheduleComputeGate chan struct{}
	// leaderSchedulerRef mirrors leaderElection for readers outside the
	// node lifecycle goroutine, such as the ledger rollback callback.
	leaderSchedulerRef   atomic.Pointer[leaderSchedulerRef]
	rtsMetrics           *rtsMetrics
	shutdownFuncs        []func(context.Context) error
	requestWriteRecorder *muxer.WriteRecorder
	bodyReceiveRecorder  *oblockfetch.ReceiveRecorder
	// promGatherer reads the registry the node's metrics live in. The
	// configured registerer is wrapped before use, and the wrappers hide
	// the Gatherer, so it is kept from before the wrap.
	promGatherer    prometheus.Gatherer
	config          Config
	ctx             context.Context
	cancel          context.CancelFunc
	fatalErrMu      sync.Mutex
	fatalErr        error
	shutdownMu      sync.Mutex
	shutdownWait    chan struct{}
	shutdownRunning bool
	shutdownDone    bool
	shutdownErr     error
	startedAt       time.Time
	remoteLifecycle remoteLifecycle
	// serviceStops stops the running NodeServices (see node_services.go);
	// serviceStopsMu guards it, since a stop abandoned at a deadline goes on
	// shrinking it while the node shuts down.
	serviceStopsMu sync.Mutex
	serviceStops   []func()
	// startupLifecycleMu keeps the startup rollback and normal shutdown from
	// operating on the same partially initialized component concurrently. Run
	// holds it until startup has either completed or unwound its LIFO cleanup;
	// shutdown takes it before it begins its phase-ordered teardown.
	startupLifecycleMu               sync.Mutex
	chainsyncStallRecycler           *chainsyncrecycler.Recycler
	chainsyncIngressEligibilityMu    sync.RWMutex
	chainsyncIngressEligibilityCache map[ouroboros.ConnectionId]bool

	// EventBus subscriber IDs for handlers bound to components that a live
	// database restore/truncate rebuilds from scratch (node_lifecycle.go).
	// Every other Run()-registered handler is either a closure over n itself
	// (self-healing — reads the current field value at call time) or bound
	// to a component that lifecycle rebuild leaves untouched, so it needs no
	// tracked ID. Captured here (rather than discarded, as Run() otherwise
	// would) purely so node_lifecycle.go can unsubscribe the stale handler
	// before rebuilding its component; Run()'s own behavior is unchanged.
	chainsyncClientRemoveSubId event.EventSubscriberId
	connManagerRecycleSubId    event.EventSubscriberId
	leiosVoteEmittedSubId      event.EventSubscriberId
	leiosVoteReceivedSubId     event.EventSubscriberId
	// koiosParitySubId is tracked for the same reason: observer.
	// HandleEpochTransitionEvent is bound to the *koiosparity.Observer
	// instance startKoiosParityObserver creates, which a live database
	// restore/truncate must tear down and rebuild (a stale observer would
	// otherwise keep running against the pre-rebuild n.db) -- see
	// node_lifecycle.go's quiesceForLiveLifecycleOp/
	// reinitializeBackgroundManagers handling of it.
	koiosParitySubId event.EventSubscriberId

	// liveLifecycleMu serializes live database Restore/Truncate calls
	// (node_lifecycle.go) so two can never quiesce/rebuild concurrently.
	// Shutdown takes this mutex before cancelling components or closing
	// storage, so it cannot tear down a live operation in progress. The lock
	// order with networkingCoreMu and snapshotMu is always liveLifecycleMu,
	// then networkingCoreMu, then snapshotMu.
	// Deliberately NOT held by Snapshot (see snapshotMu): Snapshot never
	// nils/rebuilds n.ledgerState or n.chainsyncState the way Restore/
	// Truncate do, so a background reader like the chainsync recycler
	// tick only needs to know whether a REBUILD is in flight -- not
	// whether an unrelated, non-rebuilding Snapshot happens to be
	// running, which this mutex would otherwise make indistinguishable.
	// Code that only uses these components holds it for reading, through
	// TryRLock. Refusal then always means a lifecycle operation. With an
	// exclusive lock two users refuse each other, and each reads that as an
	// operation in progress and drops its work.
	liveLifecycleMu sync.RWMutex
	// activeConnectionMu serializes the chain-switch and selected-to-none
	// handlers. Each rechecks the chain selector before it changes the active
	// connection, so a switch that lands between the recheck and the clear of
	// the other handler would be erased.
	activeConnectionMu sync.Mutex
	// ingestHold carries the network ingest hold across chainsync state
	// rebuilds. Created by networkIngestHold.
	ingestHoldOnce sync.Once
	ingestHold     *chainsync.IngestHold
	// mithrilCoordinator runs node-managed Mithril catch-up, when enabled.
	// Set once at startup under liveLifecycleMu; a live Restore, Truncate or
	// shutdown aborts its run in progress through quiesceComponentStops.
	mithrilCoordinator *mithrilCoordinator
	// mithrilSource is the Mithril half of node-managed Mithril, nil when it
	// is not enabled. Built before the chain manager, so snapshot mode can
	// restore into the database before anything reads it.
	mithrilSource MithrilCatchUp
	// mithrilSuppressedUntil holds the coordinator's first check back after
	// a failed startup restore, as a failed check does.
	mithrilSuppressedUntil time.Time
	// mithrilRestore is the startup snapshot restore's progress, for the
	// readiness probe; nil when none is running.
	mithrilRestore atomic.Pointer[mithrilRestoreStatus]
	// mithrilRestoreGauge is dingo_mithril_snapshot_restore_state, nil
	// without a metrics registry.
	mithrilRestoreGauge prometheus.Gauge
	// mithrilMetrics counts source decisions and fallbacks; nil without a
	// metrics registry.
	mithrilMetrics *mithrilNodeMetrics

	// wallClockLedger is n.ledgerState once its Start has returned, for the
	// chain selector's wall-clock hook, which runs on the selector's goroutine
	// across live rebuilds. Start initializes the slot clock the hook reads,
	// so a ledger is published only after it (publishStartedLedgerState) and
	// withdrawn before it is replaced or closed (setLedgerState).
	wallClockLedger atomic.Pointer[ledger.LedgerState]
	// selectorChainsyncState mirrors n.chainsyncState for chain selector
	// hooks, which run under the selector lock across live rebuilds and so
	// cannot read the plain field. publishChainsyncState keeps them in step.
	selectorChainsyncState atomic.Pointer[chainsync.State]

	// A selected-to-none transition cannot be dropped while a live database
	// lifecycle operation holds liveLifecycleMu. One node-owned worker retains
	// only the latest contended transition and retries until the lifecycle lock
	// is available or the node context is cancelled, bounding both queued work
	// and goroutine count.
	chainSelectedNoneMu         sync.Mutex
	chainSelectedNonePending    chainselection.ChainSelectedNoneEvent
	chainSelectedNonePendingSet bool
	chainSelectedNoneWake       chan struct{}
	chainSelectedNoneWorkerDone chan struct{}

	// Genesis disconnects queued by the chain-selector hooks for the
	// node-owned worker (node_peer_disconnect.go), in report order.
	peerDisconnectMu         sync.Mutex
	peerDisconnectPending    map[string]func() func()
	peerDisconnectOrder      []string
	peerDisconnectWake       chan struct{}
	peerDisconnectWorkerDone chan struct{}

	// snapshotMu serializes Snapshot calls against each other and against
	// a concurrent Restore/Truncate (which closes n.db out from under an
	// in-progress Snapshot if not excluded), and is what enforces bark
	// DatabaseService's "one operation at a time" invariant for Snapshot
	// specifically. Restore/Truncate take both this and liveLifecycleMu, and
	// shutdown takes both in that same order; Snapshot takes only this one --
	// so a long-running Snapshot (a full
	// local copy plus cloud upload) never blocks a background reader that
	// only cares about liveLifecycleMu, such as the chainsync recycler
	// tick's stall-detection/plateau-recovery check, matching Snapshot's
	// own documented "keeps syncing normally" behavior.
	snapshotMu sync.Mutex

	// health carries the sync signals the readiness probe reads. See
	// node_health.go; it survives a live database restore/truncate rebuild.
	health nodeHealth

	// rebuildableMetrics tracks every Prometheus collector registered by a
	// component a live database restore/truncate rebuilds, so
	// closeStorageForLiveLifecycleOp can unregister them before the
	// rebuild re-registers fresh ones under the same names. See
	// metrics_registerer.go.
	rebuildableMetrics *rebuildableRegisterer
}

// consensusPluginSelection returns the consensus plugin selection, defaulting
// an unset provider to Praos. A config built from a caller-supplied internal
// config bypasses the loader's defaults, and an empty name would otherwise
// fail startup with a missing-provider error.
func (c *Config) consensusPluginSelection() plugin.Selection {
	selection := c.pluginSelections[plugin.CapabilityConsensus]
	if selection.Provider == "" {
		selection.Provider = nodeconsensus.PraosProviderName
	}
	return selection
}

func (n *Node) selectedConsensusProvider() nodeconsensus.Provider {
	if n != nil && n.consensusProvider != nil {
		return n.consensusProvider
	}
	return nodeconsensus.NewPraosProvider()
}

func New(cfg Config) (*Node, error) {
	pluginHost, err := internalplugins.NewHost()
	if err != nil {
		return nil, fmt.Errorf("create plugin host: %w", err)
	}
	// Cloud destination schemes (s3, gcs) are registered explicitly here,
	// at composition time, rather than via a process-global registry each
	// scheme's own package would otherwise populate through an init() —
	// see database/lifecycle/destination.go's DestinationRegistry doc
	// comment.
	destinationRegistry := lifecycle.NewDestinationRegistry()
	lifecycle.RegisterBuiltinDestinations(destinationRegistry)
	n := &Node{
		config:              cfg,
		pluginHost:          pluginHost,
		destinationRegistry: destinationRegistry,
		startedAt:           time.Now(),
		remoteLifecycle: remoteLifecycle{
			requests: make(chan ShutdownRequest, 1),
		},
	}
	// Deriving the magic from a network name rebuilds the plugin selections
	// from the raw configuration, so it runs before they are resolved.
	if err := n.configPopulateNetworkMagic(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	var storeConfig internalconfig.PluginStoreConfig
	if n.config.cfg != nil {
		storeConfig = n.config.cfg.PluginStore
	}
	// Every selection is checked against the plugin lock before anything
	// starts, so an executable that does not match its pinned digest is
	// refused whichever capability it serves.
	resolvedSelections := maps.Clone(n.config.pluginSelections)
	for capability, selection := range n.config.pluginSelections {
		resolved, err := internalplugins.ResolveInstalled(
			storeConfig, selection, n.config.logger,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"resolve %s plugin: %w", capability.Name(), err,
			)
		}
		resolvedSelections[capability] = resolved
	}
	n.config.pluginSelections = resolvedSelections
	cfg = n.config
	if backupSelection, ok := cfg.pluginSelections[plugin.CapabilityStorageBackup]; ok {
		if err := lifecycle.RegisterExternalDestination(pluginHost, backupSelection.Provider); err != nil {
			return nil, fmt.Errorf("register backup destination: %w", err)
		}
	}
	// A started external plugin that exits or stops answering ends the node
	// through the same fatal path as any other component failure, so Run
	// returns the plugin's error and shutdown stops providers in reverse
	// order.
	pluginHost.SetFailureHandler(func(f plugin.Failure) {
		n.cancelForFatal(fmt.Errorf(
			"plugin %s/%s failed: %w",
			f.Capability.Name(), f.Provider, f.Err,
		))
	})
	for capability, selection := range cfg.pluginSelections {
		if capability == plugin.CapabilityStorageImmutable {
			selection = n.storageSelections().ImmutableSelection()
		}
		// API capabilities are validated against their *merged* config
		// (shared api.tls defaults folded in) so an invalid
		// effective TLS policy -- e.g. a partial certificate/key
		// pair -- is rejected here, before any listener starts, using
		// the exact same merge apiPluginSelection applies at Start()/
		// reinitializeAPIServers time. See apiProviderConfig.
		if configPath, ok := apiProviderConfigPath[capability]; ok {
			var err error
			selection, err = cfg.apiProviderConfig(capability, selection)
			if err != nil {
				return nil, fmt.Errorf("invalid plugin selection: %w", err)
			}
			if err := validateAPIProviderSecurityPolicy(
				configPath, selection.Config,
			); err != nil {
				return nil, fmt.Errorf("invalid plugin selection: %w", err)
			}
		}
		if err := pluginHost.ValidateSelection(
			capability, selection.Provider, selection.Config,
		); err != nil {
			return nil, fmt.Errorf("invalid plugin selection: %w", err)
		}
	}
	for _, capability := range cfg.malformedPluginSelections {
		if _, err := plugin.ParseCapability(string(capability)); err != nil {
			return nil, fmt.Errorf("invalid plugin selection: %w", err)
		}
	}
	var extraSelections map[string]plugin.Selection
	if cfg.cfg != nil {
		extraSelections = cfg.cfg.Plugins.Extra
	}
	for name, selection := range extraSelections {
		capability, ok := pluginHost.Contract(name)
		if !ok {
			return nil, fmt.Errorf(
				"invalid plugin selection: no provider can serve %q: "+
					"the plugin host does not declare that capability",
				name,
			)
		}
		if err := pluginHost.ValidateSelection(
			capability, selection.Provider, selection.Config,
		); err != nil {
			return nil, fmt.Errorf("invalid plugin selection: %w", err)
		}
	}
	if err := n.configPopulateNetworkMagic(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	if err := n.configPopulateDMQNetworkMagic(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	// Invalid configuration must not leave collectors in a caller-owned
	// registry: callers may correct it and retry construction with that registry.
	if err := n.configValidate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	storageFeatures, err := n.storagePlan()
	if err != nil {
		return nil, fmt.Errorf("invalid storage configuration: %w", err)
	}
	n.config.storageFeatures = storageFeatures
	// Wrap the prometheus registry with a "network" label so all metrics
	// registered by subsystems carry the network name automatically.
	// This must happen before any component registers metrics.
	n.configWrapPromRegistry()
	metricsRegistration := promutil.NewRegistration(n.config.promRegistry)
	n.registerBuildInfo(metricsRegistration)
	n.registerRTSMetrics(metricsRegistration)
	n.registerChainSelectionMetrics(metricsRegistration)
	var equivocationRegistration *promutil.Registration
	if n.config.promRegistry != nil {
		equivocationRegistration = metricsRegistration
		n.mithrilRestoreGauge = promutil.Register(
			metricsRegistration,
			prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "dingo_mithril_snapshot_restore_state",
				Help: "startup Mithril snapshot restore: 0 none running, " +
					"1 restoring, 2 stuck (failing without progress), " +
					"3 waiting on the Mithril source",
			}),
		)
		n.mithrilMetrics = newMithrilNodeMetrics(metricsRegistration)
	}
	n.equivocation = newEquivocationDetector(
		equivocationRegistration,
		n.config.logger,
	)
	if err := metricsRegistration.Err(); err != nil {
		metricsRegistration.Rollback()
		return nil, fmt.Errorf("register metrics: %w", err)
	}
	// External plugins' metrics survive a live rebuild: the plugin processes
	// are not restarted by it, so their collectors register against the
	// pre-wrap registry. This precedes the EventBus because a failure here
	// must not leave a started bus behind with no Node to stop it.
	rollbackPluginMetrics := func() {}
	if n.config.promRegistry != nil {
		rollback, err := pluginHost.SetMetrics(n.config.promRegistry)
		if err != nil {
			metricsRegistration.Rollback()
			return nil, err
		}
		rollbackPluginMetrics = rollback
	}
	// NewEventBus starts background async-worker goroutines, so create the bus
	// only after configuration validates. If it were created earlier, a
	// validation failure would return a nil Node while leaving those goroutines
	// running, with no handle for the caller to Stop() them.
	eventBus, err := event.TryNewEventBus(
		n.config.promRegistry,
		n.config.logger,
	)
	if err != nil {
		rollbackPluginMetrics()
		metricsRegistration.Rollback()
		// TryNewEventBus names the failed registration in its error.
		return nil, err
	}
	n.eventBus = eventBus
	// Everything registered above (build info, RTS gauges, the EventBus)
	// lives for the node's entire lifetime and is never rebuilt, so it's
	// registered directly against the pre-wrap registerer. Everything
	// that reads n.config.promRegistry from here on — in Run() and in
	// every node_lifecycle.go reinitialize call — goes through this
	// wrapper instead, so a live restore/truncate can unregister and
	// re-register it without a duplicate-collector panic.
	if n.config.promRegistry != nil {
		n.rebuildableMetrics = newRebuildableRegisterer(n.config.promRegistry)
		n.config.promRegistry = n.rebuildableMetrics
	}
	return n, nil
}

// legacyUtxorpcTLSPolicy expresses the legacy root tlsCertFilePath/
// tlsKeyFilePath fields as an apiconfig.TLSPolicy, for UTxORPC only. It
// deliberately does not feed cfg.apiConfig.TLS (the shared api.tls default
// every provider inherits from): UTxORPC was the only provider these root
// fields ever configured TLS for, and promoting them to a shared default
// would silently switch Blockfrost/Kupo/Mesh from plaintext to TLS on upgrade
// for any deployment that set them, breaking existing plaintext clients.
// Returns the zero TLSPolicy (no effect on the merge) unless
// both root fields are set.
func legacyUtxorpcTLSPolicy(cfg *Config) apiconfig.TLSPolicy {
	if cfg.tlsCertFilePath == "" || cfg.tlsKeyFilePath == "" {
		return apiconfig.TLSPolicy{}
	}
	mode := string(apiconfig.TLSModeServer)
	return apiconfig.TLSPolicy{
		Mode:         &mode,
		CertFilePath: &cfg.tlsCertFilePath,
		KeyFilePath:  &cfg.tlsKeyFilePath,
	}
}

// apiProviderConfig merges the shared api.tls policy (and, for
// UTxORPC only, the legacy root TLS compatibility fields) into selection's
// own "tls" config section, field by field, and returns the result.
// It is the single place this merge happens, called both by the early
// plugin-selection validation in New() and by apiPluginSelection, so a
// provider config validated at startup and the one actually resolved at
// Start()/reinitializeAPIServers time can never diverge.
func (c *Config) apiProviderConfig(
	capability plugin.Capability,
	selection plugin.Selection,
) (plugin.Selection, error) {
	var legacyTLS apiconfig.TLSPolicy
	if capability == plugin.CapabilityAPIUtxorpc {
		legacyTLS = legacyUtxorpcTLSPolicy(c)
	}
	merged, err := apiconfig.MergeProviderConfig(
		selection.Config,
		legacyTLS,
		c.apiConfig.TLS,
	)
	if err != nil {
		return selection, fmt.Errorf(
			"merge api security policy for capability %s: %w",
			capability, err,
		)
	}
	selection.Config = merged
	return selection, nil
}

// apiProviderConfigPath maps each API capability to the dotted config path
// its provider config lives at, for error messages -- see
// validateAPIProviderSecurityPolicy and each provider's own
// cfg.TLS.Resolve call, which uses the identical path.
var apiProviderConfigPath = map[plugin.Capability]string{
	plugin.CapabilityAPIBlockfrost: "plugins.api.blockfrost.config",
	plugin.CapabilityAPIKupo:       "plugins.api.kupo.config",
	plugin.CapabilityAPIMesh:       "plugins.api.mesh.config",
	plugin.CapabilityAPIUtxorpc:    "plugins.api.utxorpc.config",
	plugin.CapabilityAPIMcp:        "plugins.api.mcp.config",
	plugin.CapabilityAPIOgmios:     "plugins.api.ogmios.config",
}

// validateAPIProviderSecurityPolicy resolves and validates the merged
// tls section of an API provider's config (already merged with the
// shared api.tls defaults by apiProviderConfig), surfacing a
// partial certificate/key pair or an invalid mode before any listener
// starts -- the same validation each provider's own RegisterProvider
// factory performs at Resolve()/Start() time, run here again so New()
// itself rejects it at construction, before Run() ever attempts to start
// a listener.
func validateAPIProviderSecurityPolicy(
	configPath string,
	rawConfig map[string]any,
) error {
	tlsPolicy, err := apiconfig.DecodeTLSPolicy(rawConfig)
	if err != nil {
		return fmt.Errorf("%s.tls: %w", configPath, err)
	}
	if _, err := tlsPolicy.Resolve(configPath + ".tls"); err != nil {
		// Resolve already prefixes its errors with the config path.
		return err
	}
	return nil
}

func (n *Node) apiPluginSelection(
	capability plugin.Capability,
) (plugin.Selection, uint, error) {
	selection, ok := n.config.pluginSelection(capability)
	if !ok {
		return selection, 0, fmt.Errorf(
			"plugin selection is missing for capability %s",
			capability,
		)
	}
	if selection.Provider == "" {
		return selection, 0, fmt.Errorf(
			"plugin provider is empty for capability %s",
			capability,
		)
	}
	if _, ok := apiProviderConfigPath[capability]; ok {
		var err error
		selection, err = n.config.apiProviderConfig(capability, selection)
		if err != nil {
			// apiProviderConfig names the capability in its error.
			return selection, 0, err
		}
	}
	portValue, ok := selection.Config["port"]
	if !ok {
		return selection, defaultAPIPort(capability), nil
	}
	var port uint64
	switch value := portValue.(type) {
	case int:
		if value < 0 {
			return selection, 0, fmt.Errorf("negative port for capability %s", capability)
		}
		port = uint64(value)
	case uint:
		port = uint64(value)
	case uint64:
		port = value
	case int64:
		if value < 0 {
			return selection, 0, fmt.Errorf("negative port for capability %s", capability)
		}
		port = uint64(value)
	case float64:
		if value < 0 || value != float64(uint64(value)) {
			return selection, 0, fmt.Errorf("invalid port for capability %s: %v", capability, value)
		}
		port = uint64(value)
	default:
		return selection, 0, fmt.Errorf("invalid port type for capability %s: %T", capability, portValue)
	}
	if port > 65535 {
		return selection, 0, fmt.Errorf(
			"port for capability %s exceeds 65535: %d",
			capability,
			port,
		)
	}
	return selection, uint(port), nil
}

var defaultAPIPorts = map[plugin.Capability]uint{
	plugin.CapabilityAPIBlockfrost: 3000,
	plugin.CapabilityAPIMesh:       8080,
	plugin.CapabilityAPIUtxorpc:    9090,
}

func defaultAPIPort(capability plugin.Capability) uint {
	return defaultAPIPorts[capability]
}

// effectiveBarkHost decides the interface Bark actually binds to.
// configuredHost (from --bark-host/DINGO_BARK_HOST/config) always wins when set
// -- an explicit operator choice. Otherwise, when lifecycleEnabled (the
// database lifecycle service's destructive Restore/Truncate/CreateSnapshot/
// etc. RPCs, the remote Stop/Restart RPCs, or the EventService will be
// mounted), this defaults to loopback-only rather than letting bark.go's own
// empty-Host default ("0.0.0.0") expose them on every interface; with none of
// these mounted, "" is returned unchanged so bark's own existing default
// behavior (all interfaces) is preserved for deployments only using it for the
// read-only Archive service. Bark serves these to anonymous callers unless the
// operator pins client certificates for the database or lifecycle service, and
// the EventService is always anonymous, so the bind address is the default
// exposure control and loopback is the default whenever any of them is
// mounted.
func effectiveBarkHost(configuredHost string, lifecycleEnabled bool) string {
	if configuredHost != "" {
		return configuredHost
	}
	if lifecycleEnabled {
		return "127.0.0.1"
	}
	return ""
}

// effectiveBarkTLSFilePaths returns the TLS key pair Bark serves: its own
// barkTlsCertFilePath/barkTlsKeyFilePath pair when either is set, otherwise
// the shared tlsCertFilePath/tlsKeyFilePath pair, which UTxO RPC also reads.
// The pair is chosen whole, never field by field, so a half-set Bark pair is
// never completed with the shared key; configValidate refuses such a pair
// before Run gets here.
func effectiveBarkTLSFilePaths(
	barkCertFile, barkKeyFile, sharedCertFile, sharedKeyFile string,
) (certFile, keyFile string) {
	if barkCertFile != "" || barkKeyFile != "" {
		return barkCertFile, barkKeyFile
	}
	return sharedCertFile, sharedKeyFile
}

// newOuroborosConfig builds the ouroboros configuration from the node's
// dependencies and settings. Run stores the result in n.ouroborosConfig, and
// the live restore path rebuilds from that copy, so the settings cannot differ
// between the two.
func (n *Node) newOuroborosConfig(
	leiosUnconditional bool,
	leiosTxFetchTailBudget time.Duration,
) ouroborosPkg.OuroborosConfig {
	return ouroborosPkg.OuroborosConfig{
		TracingContext:          n.ctx,
		Logger:                  n.config.logger,
		RequestWriteRecorder:    n.requestWriteRecorder,
		BodyReceiveRecorder:     n.bodyReceiveRecorder,
		EventBus:                n.eventBus,
		ConnManager:             n.connManager,
		LedgerState:             n.ledgerState,
		ChainLedger:             newSDKLedgerRole(n.ledgerState),
		LeiosAnnouncementLedger: n.ledgerState,
		Mempool:                 n.mempool,
		ChainMempool:            n.chainMempool,
		ChainsyncState:          n.chainsyncState,
		PeerGov:                 n.peerGov,
		NetworkMagic:            n.config.networkMagic,
		NodeToNodeNetworkMagic:  n.consensusNetworkMagic(),
		PeerSharing:             n.config.peerSharing,
		AdvertiseAddress:        n.config.advertiseAddress,
		IntersectTip:            n.config.intersectTip,
		IntersectPoints:         n.config.intersectPoints,
		PromRegistry:            n.retainedComponentPromRegistry(),
		ChainsyncBlockTimeout:   n.config.chainsyncStallTimeout,
		PostQuantum:             n.config.cardanoNodeConfig.PQConfig().Active(),
		// A post-quantum network initiates Leios only by explicit opt-in:
		// its relays negotiate node-to-node version 17 without running the
		// Leios mini-protocols, and reset a connection that sends them a
		// Leios request. Peers that send Leios requests to this node are
		// answered either way.
		EnableLeios: leiosUnconditional ||
			!n.config.cardanoNodeConfig.PQConfig().Active(),
		LeiosFollowsChain:              !leiosUnconditional,
		LeiosPersistenceRetentionSlots: n.config.leiosPersistenceRetentionSlots,
		LegacyNodeToNodeV16: cardano.DijkstraLegacyNodeToNodeV16(
			n.config.cardanoNodeConfig, n.config.network, n.config.networkMagic,
		),
		// Bounds how long a LocalStateQuery session holds one ledger snapshot.
		LocalStateQueryViewMaxLifetime: n.config.LocalStateQueryViewMaxLifetimeDuration(),
		// Current prototype votes sign their announcing ranking-block hash and
		// diffuse inline over leios-notify. Do not initiate protocol 20: its
		// client requests legacy slot-plus-EB-hash votes, and an idle exact-count
		// request eventually times out the shared bearer. The responder remains
		// wired for legacy peers whose requests can be satisfied by legacy votes.
		EnableLeiosVotes: false,
		// Request endorser-block transaction bodies over leios-fetch, driven by
		// the peer's transactions offer (MsgBlockTxsOffer) — the relay's signal
		// that the EB's transactions are ready. Fetching before that offer
		// (e.g. right after the manifest) makes the prototype relay reset the
		// connection, so the fetch is gated on the txs offer, not the block
		// offer. Best-effort: a fetch failure never tears down the shared
		// connection.
		EnableLeiosTxFetch:                   true,
		LeiosTxFetchTailBudget:               leiosTxFetchTailBudget,
		ChainsyncIngressEligible:             n.isChainsyncIngressEligible,
		ChainsyncHasBestPeer:                 n.chainsyncHasBestPeer,
		ChainsyncApplyEligible:               n.chainsyncApplyEligible,
		ChainsyncAwaitEagerness:              n.chainsyncAwaitEagerness,
		ChainsyncJumping:                     n.chainsyncJumpingConfig(),
		ChainsyncAwaitCatchUpBand:            n.chainsyncAwaitCatchUpBand,
		ChainsyncHeaderVerificationSettled:   n.chainsyncHeaderVerificationSettled,
		ChainsyncAwaitCorroboration:          n.chainsyncAwaitCorroboration,
		ChainsyncObserverDeliveriesUnused:    n.chainsyncObserverDeliveriesUnused,
		ChainsyncIntersectAtLedgerTip:        n.chainsyncIntersectAtLedgerTip,
		ChainsyncObservePeerTip:              n.chainsyncObservePeerTip,
		ChainsyncRecordDeliveredPeerTip:      n.chainsyncRecordDeliveredPeerTip,
		ChainsyncRecoverDeliveredPeerTip:     n.chainsyncRecoverDeliveredPeerTip,
		ChainsyncRecordDeliveredPeerRollback: n.chainsyncRecordDeliveredPeerRollback,
		ChainsyncPrepareForecastWitness:      n.chainsyncPrepareForecastWitness,
		ChainsyncRemoveForecastWitness:       n.chainsyncRemoveForecastWitness,
		ChainsyncResolvePeerTip:              n.chainsyncResolvePeerTip,
		ChainsyncObserveAwaitReply:           n.chainsyncObserveAwaitReply,
		ChainsyncObserveRollForward:          n.chainsyncObserveRollForward,
		ChainsyncSyncTarget:                  n.chainsyncSyncTarget,
		ChainsyncObservePeerRollback:         n.chainsyncObservePeerRollback,
		// Per-peer bound on inbound TxSubmission offers. The ouroboros
		// package leaves the limiter off at zero, so the Config default must
		// stay non-zero; zero reaches here only when an operator sets it.
		MaxTxSubmissionsPerSecond: n.config.txSubmissionMaxPerSecond,
	}
}

func newSDKLedgerRole(state *ledger.LedgerState) sdkchain.Ledger {
	if state == nil {
		return nil
	}
	role, err := sdkcardano.NewLedgerRole(state)
	if err != nil {
		return nil
	}
	return role
}

func newCardanoMempoolRole(source mempool.Service) (sdkchain.Mempool, error) {
	if source == nil {
		return nil, nil
	}
	return sdkcardano.NewMempoolRole(source)
}

// chainsyncJumpingConfig connects ChainSync Jumping to the chain selector.
// It is off when the operator disables it.
func (n *Node) chainsyncJumpingConfig() ouroborosPkg.ChainsyncJumpingConfig {
	if !n.config.genesisChainSyncJumping {
		return ouroborosPkg.ChainsyncJumpingConfig{}
	}
	return ouroborosPkg.ChainsyncJumpingConfig{
		Enabled: true,
		Active: func() bool {
			if n.chainSelector == nil {
				return false
			}
			active, _ := n.chainSelector.GenesisSelectionState()
			return active
		},
		PeerIdentity: n.peerCorroborationIdentityByConnId,
		BestPeer: func() *ouroboros.ConnectionId {
			if n.chainSelector == nil {
				return nil
			}
			return n.chainSelector.GetBestPeer()
		},
		DynamoFragment: func(
			connId ouroboros.ConnectionId,
		) ([]ocommon.Point, uint64, bool) {
			if n.chainSelector == nil {
				return nil, 0, false
			}
			return n.chainSelector.JumpFragment(connId)
		},
		RecordAgreement: func(
			jumper ouroboros.ConnectionId,
			dynamo ouroboros.ConnectionId,
			point ocommon.Point,
			jumperTip ochainsync.Tip,
		) bool {
			if n.chainSelector == nil {
				return false
			}
			return n.chainSelector.RecordJumpAgreement(
				jumper,
				dynamo,
				point,
				jumperTip,
			)
		},
		RecordRejection: func(jumper ouroboros.ConnectionId) bool {
			if n.chainSelector == nil {
				return false
			}
			return n.chainSelector.RecordJumpRejection(jumper)
		},
		// Half of k: the selector holds the dynamo k blocks past the
		// common point, which the jumpers' last agreement bounds.
		JumpBlocks: func() uint64 {
			return max(n.shelleySecurityParam()/2, 1)
		},
		// Either moves whenever the local chain does: the applied tip, or
		// the downloaded primary chain ahead of it.
		LocalProgress: func() uint64 {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return 0
			}
			return ls.Tip().Point.Slot + ls.PrimaryChainTipSlot()
		},
		Held: func(connId ouroboros.ConnectionId) bool {
			return n.chainSelector != nil &&
				n.chainSelector.EagernessPaused(connId)
		},
	}
}

// ouroboros returns the current Ouroboros instance. Callers resolve it through
// here rather than caching it, so a live restore's replacement is picked up
// automatically and the read is synchronized against the replacement.
func (n *Node) ouroboros() *ouroborosPkg.Ouroboros {
	return n.ouroborosRef.Load()
}

// Run wires *ledger.LedgerState in as the mempool's TxValidator, and the
// mempool discovers the optional validation-session capability on it with a
// runtime type assertion, silently falling back to unpinned per-transaction
// validation when that fails. Guard the pairing here, in the package that
// makes it, so drift cannot quietly unpin mempool revalidation from its
// ledger snapshot.
var (
	_ mempool.TxValidationSessionProvider   = (*ledger.LedgerState)(nil)
	_ mempool.TxSizeLimitProvider           = (*ledger.LedgerState)(nil)
	_ mempool.TxExUnitsLimitChecker         = (*ledger.LedgerState)(nil)
	_ mempool.TxRefScriptsSizeLimitProvider = (*ledger.LedgerState)(nil)
)

// Without the mempool session, revalidation would fall back to the forging
// session and judge validity intervals at the wall-clock slot instead of the
// slot after the applied tip.
var _ mempool.MempoolTxValidationSessionProvider = (*ledger.LedgerState)(nil)

// The mempool resolves confirmed input addresses for its address index
// through the same validator's session, again by interface assertion; losing
// the method would leave those inputs out of the index with no error.
var _ mempool.ResolvingTxValidationSessionProvider = (*ledger.LedgerState)(nil)

// Revalidation finds that session by interface assertion; without it,
// revalidation would fall back to the admission session and its rules.
var _ mempool.ResolvingTxRevalidationSessionProvider = (*ledger.LedgerState)(
	nil,
)

// The mempool evicts a Leios certifying ranking block's certified closure as
// confirmed (and restores it on rollback) through the same validator, again
// by interface assertion; losing the method would leave applied closure
// transactions in the pool until revalidation happened to catch them.
var _ mempool.CertifiedClosureProvider = (*ledger.LedgerState)(nil)

// The mempool keeps the outputs of the pool transactions a block confirmed
// resolvable until the ledger's applied tip reaches that block, reading the
// tip from the same validator by interface assertion; losing the method would
// let revalidation drop their descendants while the ledger lags the chain.
var _ mempool.AppliedTipProvider = (*ledger.LedgerState)(nil)

// An empty pool reports the tip the ledger shows readers, which during a fork
// switch stays at the old tip; losing the method would let the snapshot report
// the fork's ancestor.
var _ mempool.VisibleTipProvider = (*ledger.LedgerState)(nil)

// A chain-update revalidation that overlaps the ledger applying the block is
// retried when the ledger settles, through the same validator by interface
// assertion; losing the method would hold its verdicts (an expired validity
// interval among them) back for the failure cooldown and every chain update
// in it.
var _ mempool.TxValidationSettledProvider = (*ledger.LedgerState)(nil)

// newChainManager loads a chain manager from the node's database and gives it
// the network genesis hash. Every manager the node runs on needs that hash:
// without it a chain rolled back to origin checks only the block number of its
// first header, not its previous hash.
func (n *Node) newChainManager(
	ctx context.Context,
) (*chain.ChainManager, error) {
	cm, err := chain.NewManager(
		ctx,
		n.db,
		n.eventBus,
		n.config.promRegistry,
	)
	if err != nil {
		return nil, err
	}
	if nc := n.config.cardanoNodeConfig; nc != nil &&
		nc.ByronGenesisHash != "" {
		genesisHash, err := hex.DecodeString(nc.ByronGenesisHash)
		if err != nil {
			return nil, fmt.Errorf("decode Byron genesis hash: %w", err)
		}
		if err := cm.SetGenesisHash(genesisHash); err != nil {
			return nil, fmt.Errorf("configure chain genesis hash: %w", err)
		}
	}
	return cm, nil
}

//nolint:contextcheck // Run is the lifecycle boundary and derives n.ctx from the caller context.
func (n *Node) Run(ctx context.Context) (runErr error) {
	ctx = tracing.WithChainInstance(ctx, n.config.chainInstanceName)
	tracingReady := false
	if n.config.processTracing != nil && n.config.processTracingOwner {
		defer func() {
			if !tracingReady {
				n.config.processTracing.FailReady(runErr)
			}
		}()
	}
	// A signal can cancel ctx while this function is still constructing
	// components. Hold the lifecycle gate until either the startup cleanup has
	// finished or every component has started, so the command layer's Stop
	// cannot tear down a component while the rollback is doing the same.
	n.startupLifecycleMu.Lock()
	startupGateHeld := true
	var started []func()
	// Set to false by a storage-using component's LIFO stop if it cannot confirm
	// every background goroutine has exited. The db.Close and pluginHost.Stop
	// LIFO stops registered below then skip closing storage a still-running
	// goroutine may be using -- mirrors node_shutdown.go's shutdown()
	// ledgerStateDrainConfirmed guard on the normal signal-driven path.
	ledgerStateDrainConfirmed := true
	// Set false if Ouroboros cannot confirm its persistence workers stopped.
	// The DB and storage-provider cleanup below must then leave their backing
	// storage open, just as they do for an unconfirmed ledger-state drain.
	leiosPersistenceDrainConfirmed := true
	defer func() {
		if !startupGateHeld {
			return
		}
		r := recover()
		n.cleanupFailedStartup(started)
		if r != nil {
			panic(r)
		}
	}()

	// Configure tracing
	if n.config.processTracingOwner {
		n.warnIfTracingMisconfigured()
	}
	if n.config.tracing && n.config.processTracingOwner {
		if err := n.setupTracing(ctx); err != nil {
			if n.config.processTracing != nil {
				n.config.processTracing.signalReady(err)
				tracingReady = true
			}
			return fmt.Errorf("failed to set up tracing: %w", err)
		}
	}
	if n.config.tracing && n.config.processTracing != nil &&
		!n.config.processTracingOwner {
		if err := n.setupTracing(ctx); err != nil {
			return fmt.Errorf("failed to set up tracing recorders: %w", err)
		}
	}
	if n.config.processTracing != nil && n.config.processTracingOwner {
		n.config.processTracing.signalReady(nil)
		tracingReady = true
	}
	if err := n.setupMetricExport(ctx); err != nil {
		return fmt.Errorf("failed to set up metric export: %w", err)
	}
	n.ctx, n.cancel = context.WithCancel(ctx)
	defer func() {
		runErr = n.resolveRunError(runErr)
	}()

	// Start the RTS metrics updater goroutine. It samples runtime.MemStats
	// on a ticker and exits when n.ctx is cancelled by the existing
	// shutdown or startup-failure cleanup, so it does not need an entry in
	// the `started` cleanup stack.
	go n.runRTSMetricsUpdater(n.ctx, rtsMetricsUpdateInterval)

	// Track started components for cleanup on failure
	stopPluginCapability := func(capability plugin.Capability) func() {
		return func() {
			if err := n.pluginHost.StopCapability(
				context.Background(),
				capability,
			); err != nil {
				n.config.logger.Error(
					"failed to stop plugin capability during cleanup",
					"capability",
					capability,
					"error",
					err,
				)
			}
		}
	}
	// Register eventBus cleanup (created in New(), has background goroutines).
	// Close (not Stop): startup-failure cleanup is terminal, and Stop restarts
	// the async-worker pool, leaking those goroutines.
	started = append(started, func() { n.eventBus.Close() })
	started = append(started, func() {
		// Skipped on an unconfirmed ledger state drain for the same reason
		// the db.Close LIFO stop above is: storage plugins can be backed by
		// the same n.db a still-running background goroutine may be using.
		// This closure is registered before (so stops after) both the
		// ledgerState.Close and db.Close stops below, so it observes
		// ledgerStateDrainConfirmed's final value -- mirrors
		// node_shutdown.go's shutdown() phase 3 guard on pluginHost.Stop.
		if !ledgerStateDrainConfirmed || !leiosPersistenceDrainConfirmed {
			n.config.logger.Error(
				"skipping plugin host shutdown during startup-failure cleanup because a storage user drain was not confirmed",
			)
			return
		}
		if err := n.pluginHost.Stop(context.Background()); err != nil {
			n.config.logger.Error(
				"failed to stop plugin host during cleanup",
				"error",
				err,
			)
		}
	})
	if err := n.destinationRegistry.ResolveExternal(
		n.ctx, n.pluginHost, n.config.pluginSelections[plugin.CapabilityStorageBackup],
	); err != nil {
		return fmt.Errorf("resolve backup destination: %w", err)
	}
	consensusSelection := n.config.consensusPluginSelection()
	provider, err := plugin.Resolve[nodeconsensus.Provider](
		n.ctx,
		n.pluginHost,
		plugin.CapabilityConsensus,
		consensusSelection.Provider,
		consensusSelection.Config,
		struct{}{},
	)
	if err != nil {
		return fmt.Errorf("failed to resolve consensus plugin: %w", err)
	}
	n.consensusProvider = provider
	if err := validateConsensusConfiguration(&n.config, provider); err != nil {
		return fmt.Errorf("invalid consensus configuration: %w", err)
	}

	// Reconcile a live Restore's directory swap (node_lifecycle.go's
	// swapInRestoredDataDir) that was interrupted by a crash, process
	// kill, or power failure before it could be confirmed and cleaned up
	// -- must run before anything else below opens n.config.dataDir.
	if err := n.reconcileInterruptedRestore(n.ctx); err != nil {
		return err
	}

	// Resolve provider-owned storage before constructing the database that uses
	// it. The startup cleanup stack stops any provider that started before a
	// later storage resolution failure.
	deps, err := n.storageDependencies(n.config.dataDir)
	if err != nil {
		return err
	}
	if n.storageSelections().IndexerDB {
		if err := n.checkServerAdopted(n.ctx, deps); err != nil {
			return err
		}
	}
	deps.PromRegistry = n.config.promRegistry
	stores, err := internalplugins.ResolveStorage(
		n.ctx, n.pluginHost, n.storageSelections(), deps,
	)
	if err != nil {
		return fmt.Errorf("failed to resolve storage plugins: %w", err)
	}

	if err := n.migrateReleasedLedger(n.ctx, stores, deps); err != nil {
		return fmt.Errorf("migrate the v0.94.2 ledger state: %w", err)
	}
	// Load database
	dbConfig := n.databaseConfig()
	db, err := database.New(ctx, dbConfig, stores)
	if db == nil {
		if err != nil {
			n.config.logger.Error(
				"failed to create database",
				"error",
				err,
			)
			return fmt.Errorf("failed to create database: %w", err)
		}
		n.config.logger.Error(
			"failed to create database",
			"error",
			"empty database returned",
		)
		return errors.New("empty database returned")
	}
	n.db = db
	// ledgerStateDrainConfirmed (declared above) is set false by the
	// ledgerState.Close LIFO stop below on an unconfirmed drain; this
	// closure runs after that one in LIFO order (registered first, so
	// stopped last), so it observes the flag's final value.
	started = append(started, func() {
		if !ledgerStateDrainConfirmed || !leiosPersistenceDrainConfirmed {
			n.config.logger.Error(
				"skipping database close during startup-failure cleanup because a storage user drain was not confirmed",
			)
			return
		}
		n.db.Close()
	})
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	// Built before the node settings gate persists anything: a setting the
	// gate would latch can make the node's own interrupted snapshot restore
	// impossible to finish, and refusing first keeps the setting reversible.
	n.mithrilSource = n.newMithrilSource()
	if err := n.checkSnapshotRestoreSettings(n.ctx); err != nil {
		return err
	}
	if err := n.enforceConsensusDatabaseIdentity(); err != nil {
		return fmt.Errorf("consensus database compatibility: %w", err)
	}
	// Before the gates are written: refusing after them would latch
	// history_expiry_active, and the database could then not be started
	// with history expiry turned back off.
	if err := refuseHistoryExpiryOverImmutable(n.config, n.db); err != nil {
		return err
	}
	if err := n.db.EnforceNodeSettings(ctx, n.nodeSettingsGateValues()); err != nil {
		return fmt.Errorf("node settings: %w", err)
	}
	if pending, pendingErr := lifecycle.GetPendingTruncate(n.db); pendingErr != nil {
		return fmt.Errorf(
			"check for interrupted database truncate: %w",
			pendingErr,
		)
	} else if pending != nil {
		return fmt.Errorf(
			"database truncate was interrupted after it started (target slot %d, target id %d); rerun the truncate operation before starting the node",
			pending.TargetSlot,
			pending.TargetID,
		)
	}
	// Snapshot mode restores into an empty database here, before the chain
	// manager and the ledger state read it, so both are built on the
	// restored chain and the node goes live only once the restore is done.
	if err := n.mithrilSnapshotStartup(n.ctx); err != nil {
		return err
	}
	cm, err := n.newChainManager(ctx)
	if err != nil {
		return fmt.Errorf("failed to load chain manager: %w", err)
	}
	n.setChainManager(cm)
	n.chainsyncIngressEligibilityCache = make(
		map[ouroboros.ConnectionId]bool,
	)
	leiosUnconditional := n.config.leiosNetworkingUnconditional()
	// Initialize Ouroboros
	// The endorser-block tx fetch keeps re-requesting an EB's still-diffusing
	// tail for up to the Leios diffusion window before giving up (the relay
	// diffuses an EB's transactions over several seconds, so the last partial
	// window lags). Derived from the pipeline timing (DiffuseWindowSlots) and
	// the Shelley slot length; zero disables the retry (unknown slot length).
	var leiosTxFetchTailBudget time.Duration
	if n.config.cardanoNodeConfig != nil {
		if sg := n.config.cardanoNodeConfig.ShelleyGenesis(); sg != nil {
			if secs, _ := sg.SlotLength.Float64(); secs > 0 {
				leiosTxFetchTailBudget = time.Duration(
					float64(n.leiosPipelineTiming().DiffuseWindowSlots) *
						secs * float64(time.Second),
				)
			}
		}
	}
	// n.ouroboros is constructed further down, once every dependency it
	// requires exists. Nothing between here and there dereferences it: the
	// callbacks handed to ledger, connmanager and peergov below are closures
	// that resolve n.ouroboros when they fire, not method values bound now.
	if err := n.openUtxoSet(); err != nil {
		return err
	}
	started = append(started, func() {
		// Left open when the ledger may still be writing to it.
		if ledgerStateDrainConfirmed {
			_ = n.closeUtxoSet()
		}
	})
	// Load state
	state, err := ledger.NewLedgerState(n.ledgerStateConfig())
	if err != nil {
		return fmt.Errorf("failed to load state database: %w", err)
	}
	n.setLedgerState(state)
	started = append(started, func() {
		// Start can fail after launching database workers. Drain even a
		// partially started ledger before the earlier storage cleanup runs.
		if err := n.ledgerState.Close(); err != nil {
			ledgerStateDrainConfirmed = false
			runErr = errors.Join(runErr, errStorageDrainUnconfirmed, err)
			n.config.logger.Error(
				"ledger startup rollback did not drain; preserving storage",
				"error",
				err,
			)
		}
	})
	// n.ouroboros is constructed once every dependency exists; see the
	// NewOuroboros call below.
	if err := n.configureChainLedgerRole(); err != nil {
		return fmt.Errorf(
			"failed to configure chain security parameter: %w",
			err,
		)
	}

	if n.config.barkBaseUrl != "" {
		barkBlobStore, err := bark.NewBarkBlobStore(bark.BlobStoreBarkConfig{
			BaseUrl:                            n.config.barkBaseUrl,
			BlockDownloadAllowedHosts:          n.config.barkBlockDownloadHosts,
			BlockDownloadAllowPrivateAddresses: n.config.barkBlockDownloadAllowPrivateAddresses,
			MaxBlockSize:                       state.MaxBlockSize,
			HeaderHashEncoding:                 state.DijkstraHeaderHashEncoding,
			HTTPClient: &http.Client{
				Timeout: 30 * time.Second,
			},
		}, n.db.Blob())
		if err != nil {
			return fmt.Errorf("failed to create bark blob store: %w", err)
		}
		// The wrapper's upstream is the store it replaces and its Close
		// forwards there, so the replaced store stays in use: there is
		// nothing to drain and nothing to close. Both results are
		// deliberately discarded.
		n.db.SetBlobStore(barkBlobStore)
	}

	// The IndexerDB reads blocks through the ledger database's blob store, so
	// it opens after that store is recovered and closes before it. The
	// cleanups run in reverse: writer stop, then the IndexerDB close.
	if err := n.openIndexerWriter(ctx); err != nil {
		return fmt.Errorf("failed to open indexer: %w", err)
	}
	started = append(started, func() {
		if err := n.closeIndexerDatabase(); err != nil {
			n.config.logger.Error("indexer database close failed", "error", err)
		}
	})
	if err := n.openStorageFeatureStores(ctx); err != nil {
		return err
	}
	started = append(started, func() {
		if !ledgerStateDrainConfirmed {
			n.config.logger.Error(
				"skipping storage feature database close during startup-failure cleanup because its worker drain was not confirmed",
			)
			return
		}
		if err := n.closeStorageFeatureStores(); err != nil {
			n.config.logger.Error(
				"storage feature database close failed",
				"error", err,
			)
		}
	})

	// Unconditional and independent of history expiry: the committee
	// hot-key authorization pruner in the metadata store always runs and
	// always needs the live immutable-slot bound to be safe on a sparse
	// chain. A sync failure here is not fatal -- the pruner
	// falls back to its slot-window assumption when no live value has been
	// pushed -- so this only logs.
	n.committeeAuthSync = committeeauth.NewSyncer(committeeauth.SyncerConfig{
		PointAtDepth:     state.Chain().PointAtDepth,
		SecurityParam:    state.SecurityParam,
		SetImmutableSlot: n.db.SetCommitteeAuthImmutableSlot,
		Logger:           n.config.logger,
	})
	if err := n.committeeAuthSync.Start(n.ctx); err != nil {
		n.config.logger.Warn(
			"failed to start committee auth immutable slot sync",
			"error", err,
		)
	} else {
		started = append(started, func() {
			_ = n.committeeAuthSync.Stop(context.Background())
		})
	}

	if err := n.checkStakeSnapshotProvenance(); err != nil {
		return err
	}

	// Create and start the Midnight indexer before LedgerState.Start so that
	// (a) the synchronous backfill runs while no new blocks can arrive, and
	// (b) the EventBus subscription exists before any BlockActionApply events
	// can be emitted, eliminating the startup gap: LedgerState.Start publishes
	// an Apply for every stored block it has yet to apply, in chain order,
	// before any block added later. The
	// epoch cache and applied tip are loaded first because Midnight backfill
	// writes epoch-keyed Ariadne/candidate rows and resolves block timestamps
	// through the tip-anchored era horizon. Both the explicit opt-in and API
	// storage mode are required: the indexer depends on the api-mode indexes to
	// function, and storage mode alone is no longer sufficient to start it (an
	// api-mode deployment may not want Midnight indexing at all).
	if midnightIndexerActive(n.config.storageFeatures, n.config.midnight) {
		if err := n.prepareEpochCache(ctx); err != nil {
			return fmt.Errorf(
				"load epoch cache before Midnight indexer start: %w",
				err,
			)
		}
		midnightIdx, err := midnightindexer.New(n.midnightIndexerConfig())
		if err != nil {
			return fmt.Errorf("creating midnight indexer: %w", err)
		}
		n.midnightIndexer = midnightIdx
		n.config.logger.Info(
			"midnight indexer created, running backfill and subscribing to live events",
		)
		if err := n.midnightIndexer.Start(); err != nil {
			return fmt.Errorf("starting midnight indexer: %w", err)
		}
		started = append(started, func() {
			stopCtx, cancel := context.WithTimeout(
				context.Background(), n.configuredShutdownTimeout(),
			)
			defer cancel()
			if err := n.midnightIndexer.Stop(stopCtx); err != nil {
				ledgerStateDrainConfirmed = false
				runErr = errors.Join(runErr, errStorageDrainUnconfirmed, err)
				n.config.logger.Error(
					"midnight indexer startup rollback did not drain; preserving storage",
					"error",
					err,
				)
			}
		})
		n.config.logger.Info("midnight indexer started")
	}

	// Initialize snapshot manager for stake snapshot capture and wire the
	// authoritative epoch-boundary capture hooks before n.ledgerState.Start
	// below, whose slot-clock/block-processing goroutines are what can
	// first fire an epoch rollover: an epoch boundary reached before these
	// hooks exist would capture no mark snapshot, and — if
	// the Koios parity observer is also enabled — race the observer's own
	// event.EpochTransitionEvent subscription into validating an epoch whose
	// reward rows the snapshot manager never got a chance to commit via
	// these hooks. Configuring both before the observer is wired below (and
	// both before Start) keeps the dependency ordering unambiguous: hooks
	// configured → observer subscribed → ledger started.
	if err := n.configureSnapshotManager(); err != nil {
		return err
	}

	// A Conway boundary leaves its mark snapshot to the ledger's post-commit
	// job, which rebuilds the SNAP point from a read transaction pinned at the
	// boundary's commit.
	n.ledgerState.SetDeferredEpochBoundarySnapshotHooks(
		n.snapshotMgr.DeferEpochBoundaryCapture,
		n.snapshotMgr.DiscardEpochBoundaryCapture,
		func(txn ledgerdb.Txn, evt event.EpochTransitionEvent) error {
			return n.snapshotMgr.ResolveEpochBoundaryCapture(n.ctx, txn, evt)
		},
		func(
			txn ledgerdb.Txn,
			evt event.EpochTransitionEvent,
		) (ledger.DeferredBoundarySnapshot, error) {
			return n.snapshotMgr.PrepareEpochBoundarySnapshot(n.ctx, txn, evt)
		},
	)

	// Optional in-process Koios reward-parity observer. Wired
	// (and, critically, subscribed to event.EpochTransitionEventType) before
	// n.ledgerState.Start below, whose slot-clock/block-processing
	// goroutines are what can first publish that event — see
	// startKoiosParityObserver's doc comment (node_koiosparity.go). Wired
	// after the snapshot-manager hooks immediately above, so an epoch
	// boundary the observer reacts to always has its reward rows committed
	// via those hooks first.
	if n.config.koiosParity.Enabled {
		if err := n.startKoiosParityObserver(); err != nil {
			return fmt.Errorf("starting koios parity observer: %w", err)
		}
		started = append(started, func() {
			stopCtx, cancel := context.WithTimeout(
				context.Background(), n.configuredShutdownTimeout(),
			)
			defer cancel()
			if err := n.koiosParityObserver.Stop(stopCtx); err != nil {
				n.config.logger.Error(
					"failed to stop koios parity observer during cleanup",
					"error", err,
				)
			}
		})
	}

	if !n.utxoSetReconciled {
		if err := n.reconcileUtxoSet(ctx); err != nil {
			return err
		}
	}
	// Start ledger.
	if err := n.ledgerState.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf("failed to start ledger: %w", err)
	}
	n.publishStartedLedgerState()
	if err := n.startStorageFeatureBackfill(n.ctx); err != nil {
		return fmt.Errorf("start storage feature backfill: %w", err)
	}
	started = append(started, func() {
		stopCtx, cancel := context.WithTimeout(
			context.Background(), n.configuredShutdownTimeout(),
		)
		defer cancel()
		if err := n.stopStorageFeatureBackfill(stopCtx); err != nil {
			ledgerStateDrainConfirmed = false
			runErr = errors.Join(runErr, errStorageDrainUnconfirmed, err)
			n.config.logger.Error(
				"storage feature backfill startup rollback did not drain; preserving storage",
				"error",
				err,
			)
		}
	})
	if n.config.historyExpiry.Enabled {
		n.historyExpiry = n.newHistoryExpiryPruner()
		if err := n.historyExpiry.Start(n.ctx); err != nil {
			return fmt.Errorf("failed to start history expiry: %w", err)
		}
		started = append(started, func() {
			_ = n.historyExpiry.Stop(context.Background())
		})
	}
	// The promoter reads the started ledger's immutable point, so it starts
	// after the ledger has prepared its epoch cache.
	if n.immutableEnabled() {
		n.blockPromoter = n.newBlockPromoter()
		if err := n.blockPromoter.Start(n.ctx); err != nil { //nolint:contextcheck
			return fmt.Errorf("failed to start block promotion: %w", err)
		}
		started = append(started, func() {
			_ = n.blockPromoter.Stop(context.Background())
		})
	}

	n.startUtxoSetAnchorUpdater()
	if err := n.startIndexerWriter(n.ctx); err != nil { //nolint:contextcheck
		return err
	}
	started = append(started, func() {
		if err := n.stopIndexerWriter(context.Background()); err != nil {
			n.config.logger.Error("indexer writer stop failed", "error", err)
		}
	})
	// Capture genesis stake snapshot (epoch 0) so leader election works at epoch 2
	if err := n.snapshotMgr.CaptureGenesisSnapshot(ctx); err != nil {
		if err := n.handleGenesisSnapshotError(err); err != nil {
			return fmt.Errorf("failed to capture genesis snapshot: %w", err)
		}
	}
	if err := n.snapshotMgr.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf("failed to start snapshot manager: %w", err)
	}
	started = append(started, func() { _ = n.snapshotMgr.Stop() })
	// Initialize and start automatic database-snapshot manager (distinct
	// from the stake/reward snapshot manager above — see
	// internal/dblifecycle.Manager doc comment).
	n.dbLifecycleMgr = n.newDatabaseLifecycleManager()
	if err := n.dbLifecycleMgr.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf(
			"failed to start database lifecycle manager: %w",
			err,
		)
	}
	started = append(started, func() { _ = n.dbLifecycleMgr.Stop() })
	// The Leios managers verify certificates and track endorser blocks once
	// the chain reaches Dijkstra, which any network may do while running.
	//nolint:contextcheck // n.ctx is the node's lifecycle context
	if err := n.initLeiosVoteManager(n.ctx); err != nil {
		return fmt.Errorf("failed to initialize leios vote manager: %w", err)
	}
	started = append(started, func() { _ = n.leiosVoteManager.Stop() })
	// Initialize the Leios pipeline manager after the vote manager so it
	// stops first (LIFO cleanup): it consumes the vote manager's
	// EbQuorumEvent.
	//nolint:contextcheck // n.ctx is the node's lifecycle context
	if err := n.initLeiosPipelineManager(n.ctx); err != nil {
		return fmt.Errorf(
			"failed to initialize leios pipeline manager: %w",
			err,
		)
	}
	started = append(started, func() { _ = n.leiosPipelineManager.Stop() })
	// Resolve mempool only after ledger dependencies are available.
	mempoolSelection := n.config.pluginSelections[plugin.CapabilityMempool]
	n.mempool, err = plugin.Resolve[mempool.Service](
		n.ctx,
		n.pluginHost,
		plugin.CapabilityMempool,
		mempoolSelection.Provider,
		mempoolSelection.Config,
		n.mempoolDependencies(),
	)
	if err != nil {
		return fmt.Errorf("resolve mempool: %w", err)
	}
	n.chainMempool, err = newCardanoMempoolRole(n.mempool)
	if err != nil {
		return fmt.Errorf("adapt mempool chain role: %w", err)
	}
	started = append(
		started,
		stopPluginCapability(plugin.CapabilityMempool),
	)
	// Set mempool adapter in ledger state for block forging.
	n.ledgerState.SetMempool(&ledgerMempoolAdapter{source: n.mempool})
	chainsyncCfg := n.chainsyncConfig()
	// LedgerState.Start above starts its slot-clock goroutine before Run
	// creates chainsync state. Use the same lock live Restore/Truncate use
	// for this initial publication so late-bound ledger callbacks cannot
	// observe the state while its constructor is still writing it.
	n.liveLifecycleMu.Lock()
	n.publishChainsyncState(chainsync.NewStateWithConfig(
		n.eventBus,
		n.ledgerState,
		chainsyncCfg,
	))
	n.liveLifecycleMu.Unlock()
	// Both consumers update state from one-shot eligibility transitions; a
	// detach would leave peer governance or connection routing stale forever.
	n.subscribeRequiredEvent(
		peergov.PeerEligibilityChangedEventType,
		n.handlePeerEligibilityChangedEvent,
	)
	n.subscribeRequiredEvent(
		peergov.PeerEligibilityChangedEventType,
		func(evt event.Event) {
			n.ouroboros().HandlePeerEligibilityChangedEvent(evt)
		},
	)
	// Subscriber ID captured for the same reason as chainManager's above —
	// n.chainsyncState is rebuilt during a live database restore/truncate.
	// Client-removal requests are one-shot; dropping one leaves a chainsync
	// client alive after its owner has asked it to stop.
	n.chainsyncClientRemoveSubId = n.subscribeChainsyncClientRemoveRequests()
	// Initialize chain selector for multi-peer chain selection
	chainSelectorSecurityParam := uint64(0)
	if k := n.ledgerState.SecurityParam(); k > 0 {
		chainSelectorSecurityParam = uint64(k) //nolint:gosec
	}
	genesisWindowSlots, genesisDensityDisconnect := chainSelectorGenesisWindow(
		n.config.genesisWindowSlots,
		chainSelectorSecurityParam,
		n.ledgerState.ActiveSlotCoeffRat(),
	)
	genesisSelectionMode := n.initialGenesisSelectionMode()
	if n.config.onGenesisSelectionResolved != nil {
		n.config.onGenesisSelectionResolved(genesisSelectionMode)
	}
	chainSelectorConfig := n.buildChainSelectorConfig(
		chainSelectorSecurityParam,
		genesisSelectionMode,
		genesisWindowSlots,
	)
	if !genesisDensityDisconnect {
		chainSelectorConfig.OnGenesisDensityDisconnect = nil
	}
	n.chainSelector = chainselection.NewChainSelector(chainSelectorConfig)
	// Seed chain selection from the applied ledger tip before peers connect.
	// Without this initial observation, the plausibility guard treats the
	// local tip as block zero until the recycler's first tick, leaving a
	// startup window in which stale peer references cannot enter catch-up mode.
	if tip, ok := n.chainManager.LedgerTip(); ok {
		n.chainSelector.SetLocalChainTip(tip)
	} else {
		n.chainSelector.SetLocalTip(n.ledgerState.Tip())
	}
	// Published after the seed, so a scrape never reads a limit measured from
	// block zero.
	n.chainSelectorForGauges.Store(n.chainSelector)
	if genesisSelectionMode {
		n.config.logger.Info(
			"Genesis chain selection enabled",
			"genesis_window_slots", genesisWindowSlots,
			"security_param", chainSelectorSecurityParam,
			"min_corroborating_peers", n.config.genesisCorroborationPeers,
		)
	}
	// Wire chain-selector event subscriptions. Start the selected-to-none
	// deferral worker first so a contended one-shot transition is never lost.
	n.startChainSelectedNoneWorker(n.ctx)
	started = append(started, n.waitChainSelectedNoneWorker)
	n.startPeerDisconnectWorker(n.ctx)
	started = append(started, n.waitPeerDisconnectWorker)
	n.subscribeChainSelectorEvents()
	n.subscribeCaughtUpMarkerEvents()
	n.subscribeLedgerStateEvents()
	n.subscribeEquivocationDetector()
	// Start the chain selector
	if err := n.chainSelector.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf("failed to start chain selector: %w", err)
	}
	started = append(started, func() { n.chainSelector.Stop() })
	// The adaptive endorsement controller reads the chain selector's Genesis
	// state, so it starts once the selector exists. It stops before the vote
	// manager it queries.
	//nolint:contextcheck // n.ctx is the node's lifecycle context
	if err := n.initLeiosAdaptiveEndorsements(n.ctx); err != nil {
		return fmt.Errorf(
			"failed to initialize leios adaptive endorsements: %w",
			err,
		)
	}
	started = append(started, func() {
		if n.leiosAdaptiveEb != nil {
			_ = n.leiosAdaptiveEb.Stop()
		}
	})
	// Configure connection manager. The listener configs and outbound
	// connection options come from ouroboros, which does not exist yet
	// because it needs this ConnectionManager — so they are supplied as
	// providers, resolved on first use at Start, by which point ouroboros is
	// built.
	n.connManager = n.newConnectionManager()
	// Wire connection-manager and inbound/outbound connection events.
	n.subscribeConnectionEvents()
	// Configure peer governor before opening listeners so topology-driven
	// outbound connections start first and do not lose the race to inbounds.
	// Create ledger relay provider for discovering peers from stake pool relays.
	n.poolRelayProvider, err = ledger.NewPoolRelayProvider(
		n.ledgerState,
		n.db,
		n.eventBus,
	)
	if err != nil {
		return fmt.Errorf("failed to create ledger relay provider: %w", err)
	}
	n.setPeerGovernor(n.newPeerGovernor())
	// Construct ouroboros now that every dependency exists. It takes them all
	// up front and validates them, so it can never be observed partially
	// wired. This is deliberately the last construction before the peer
	// governor and connection manager start below.
	if err := validateLeiosPersistenceRetention(
		n.config.leiosPersistenceRetentionSlots,
		chainSelectorSecurityParam,
		n.ledgerState.ActiveSlotCoeffRat(),
	); err != nil {
		return err
	}
	n.ouroborosConfig = n.newOuroborosConfig(
		leiosUnconditional,
		leiosTxFetchTailBudget,
	)
	ouro, err := ouroborosPkg.NewOuroboros(n.ouroborosConfig)
	if err != nil {
		return fmt.Errorf("failed to construct ouroboros: %w", err)
	}
	closeOuroboros := func() error {
		closeErr := ouro.Close()
		if errors.Is(closeErr, ouroborosPkg.ErrLeiosPersistDrainUnconfirmed) {
			leiosPersistenceDrainConfirmed = false
		}
		return closeErr
	}
	started = append(started, func() {
		if closeErr := closeOuroboros(); closeErr != nil {
			n.config.logger.Error(
				"failed to close ouroboros during startup-failure cleanup",
				"error", closeErr,
			)
		}
	})
	// The Leios managers were started earlier in Run, before this instance
	// existed, so their handlers are attached here rather than at their own
	// construction. reinitializeNetworkingCore does the same after its
	// rebuild.
	if err := n.attachLeiosHandlers(ouro); err != nil {
		return fmt.Errorf("failed to attach Leios handlers: %w", err)
	}
	n.ouroborosRef.Store(ouro)
	// A closure, not a method value, even though n.ouroboros already exists
	// here: a live restore replaces the instance, and a method value would
	// pin this subscription to the replaced one forever, so outbound
	// connections would be handled by a closed Ouroboros and the node would
	// silently stop starting chainsync clients after any restore.
	// Outbound connection events are emitted once; losing one leaves an
	// established connection without its Ouroboros protocols.
	n.subscribeRequiredEvent(
		peergov.OutboundConnectionEventType,
		func(evt event.Event) { n.ouroboros().HandleOutboundConnEvent(evt) },
	)
	// Subscribe ouroboros to chainsync resync events from the ledger, so all
	// stop/restart orchestration lives in the ouroboros/chainsync component.
	// This is a method call rather than a handler registration, so unlike the
	// subscriptions in subscribeConnectionEvents it has to run after the
	// constructor above.
	n.ouroboros().SubscribeChainsyncResync(n.ctx) //nolint:contextcheck
	if n.config.topologyConfig != nil {
		topologyConfig := n.config.topologyConfig
		usePeerSnapshot := genesisSelectionMode &&
			topologyConfig.PeerSnapshot != nil &&
			topologyConfig.PeerSnapshot.HasRelays()
		n.peerGov.LoadTopologyConfig(topologyConfig)
		if usePeerSnapshot {
			added := n.peerGov.LoadPeerSnapshot(
				n.ctx,
				n.config.topologyConfig.PeerSnapshot,
			)
			if added > 0 {
				n.peerGov.PreferPeerSnapshot()
				n.config.logger.Info(
					"using peer snapshot for Genesis bootstrap",
					"snapshot_slot",
					n.config.topologyConfig.PeerSnapshot.Point.BlockPointSlot,
					"snapshot_peers_added",
					added,
					"bootstrap_peers_reserved",
					len(n.config.topologyConfig.BootstrapPeers),
				)
			} else {
				n.config.logger.Warn(
					"peer snapshot produced no usable peers; falling back to topology bootstrap peers",
					"snapshot_slot",
					n.config.topologyConfig.PeerSnapshot.Point.BlockPointSlot,
				)
			}
		}
	}
	if err := n.peerGov.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf("peer governor start failed: %w", err)
	}
	// Bounded, not context.Background(): Stop waits for an in-flight
	// GetPoolRelays call, so an unbounded wait here would let a later
	// startup failure block Node.Run forever instead of returning its
	// error.
	started = append(started, func() {
		stopCtx, cancel := context.WithTimeout(
			context.Background(),
			n.configuredShutdownTimeout(),
		)
		defer cancel()
		if err := n.peerGov.Stop(stopCtx); err != nil {
			n.config.logger.Warn(
				"peer governor shutdown during startup rollback",
				"error", err,
			)
		}
	})
	// Start listeners
	if err := n.connManager.Start(n.ctx); err != nil { //nolint:contextcheck
		return fmt.Errorf("failed to start connection manager: %w", err)
	}
	// A caller-supplied net.Listener (e.g. a test harness binding an
	// OS-assigned port up front) is single-use: Stop always closes every
	// listener it owns, including one it didn't create, so the exact
	// object can never be reused after a live Restore/Truncate's
	// quiesce-then-reinit cycle. Recording the concrete address it
	// actually resolved to now lets reinitializeNetworkingCore rebind a
	// fresh listener at that same address later, instead of trying (and
	// silently failing) to reuse the original, by-then-permanently-closed
	// object. See ConnectionManager.ResolvedListeners's doc comment.
	n.config.listeners = n.connManager.ResolvedListeners()
	// Bounded: Stop waits for every connection's callbacks, and one that
	// never returns would otherwise keep Node.Run from returning its error.
	started = append(started, func() { //nolint:contextcheck
		stopCtx, cancel := context.WithTimeout(
			context.Background(), n.configuredShutdownTimeout(),
		)
		defer cancel()
		if err := n.connManager.Stop(stopCtx); err != nil {
			n.config.logger.Error(
				"failed to stop connection manager during cleanup",
				"error",
				err,
			)
		}
	})
	// Detect stalled chainsync clients and recycle truly stuck connections.
	if err := n.startChainsyncStallRecycler(n.ctx, chainsyncCfg); err != nil { //nolint:contextcheck
		return fmt.Errorf("chainsync stall recycler start failed: %w", err)
	}
	// On startup failure or panic, stop the recycler and wait for it before
	// unwinding later components that the recycler can still touch.
	started = append(started, n.waitChainsyncStallRecycler)
	// Resolve UTxO RPC when the selected provider is enabled by the storage
	// plan and its configured port is non-zero.
	utxorpcSelection, utxorpcPort, err := n.apiPluginSelection(
		plugin.CapabilityAPIUtxorpc,
	)
	if err != nil {
		return fmt.Errorf("failed to select UTxO RPC API plugin: %w", err)
	}
	if n.apiProviderEnabled(
		plugin.CapabilityAPIUtxorpc, utxorpcSelection, utxorpcPort,
	) {
		err = plugin.ResolveProvider(
			n.ctx, n.pluginHost, plugin.CapabilityAPIUtxorpc,
			utxorpcSelection.Provider, utxorpcSelection.Config,
			utxorpc.ProviderDependencies{
				Listen: n.config.apiListenerFactory,
				Logger: n.config.logger, EventBus: n.eventBus,
				LedgerState: n.ledgerState, Mempool: n.mempool,
				QueryDatabase:      n.utxorpcQueryDatabase(),
				Host:               n.config.bindAddr,
				CORSAllowedOrigins: n.config.corsAllowedOrigins,
			},
		)
		if err != nil {
			return fmt.Errorf("resolve utxorpc API: %w", err)
		}
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIUtxorpc),
		)
	}

	if n.config.barkPort > 0 {
		lifecycleEnabled := n.config.databaseLifecycle.SnapshotDir != ""
		remoteLifecycleEnabled := n.config.barkLifecycleEnabled
		eventEnabled := n.config.cfg.BarkEventEnabled
		barkHost := effectiveBarkHost(
			n.config.barkHost,
			lifecycleEnabled || remoteLifecycleEnabled || eventEnabled,
		)
		barkCertFile, barkKeyFile := effectiveBarkTLSFilePaths(
			n.config.barkTlsCertFilePath,
			n.config.barkTlsKeyFilePath,
			n.config.tlsCertFilePath,
			n.config.tlsKeyFilePath,
		)
		barkConfig := bark.BarkConfig{
			Logger:                                   n.config.logger,
			DB:                                       db,
			TlsCertFilePath:                          barkCertFile,
			TlsKeyFilePath:                           barkKeyFile,
			TlsClientCAFilePath:                      n.config.barkClientCAFilePath,
			OperatorCertificateFingerprints:          n.config.barkOperatorCertificateFingerprints,
			LifecycleOperatorCertificateFingerprints: n.config.barkLifecycleOperatorCertificateFingerprints,
			OperatorClientCommonNames:                n.config.barkOperatorClientCommonNames,
			LifecycleOperatorClientCommonNames:       n.config.barkLifecycleOperatorClientCommonNames,
			Host:                                     barkHost,
			Port:                                     n.config.barkPort,
			CORSAllowedOrigins:                       n.config.corsAllowedOrigins,
			DestinationRegistry:                      n.destinationRegistry,
			ArchiveMaxConcurrentFetches:              n.config.barkArchiveMaxConcurrentFetches,
			ArchiveLookupsPerSecond:                  n.config.barkArchiveLookupsPerSecond,
			ArchiveCallerLookupsPerSecond:            n.config.barkArchiveCallerLookupsPerSecond,
			MaxRequestBytes:                          n.config.BarkMaxRequestBytes(),
		}
		if remoteLifecycleEnabled {
			barkConfig.Node = n
		}
		if eventEnabled {
			barkConfig.EventBus = n.eventBus
			barkConfig.EventPublishEnabled = n.config.cfg.BarkEventPublishEnabled
			barkConfig.EventPublishOperatorCertificateFingerprints = n.config.barkEventPublishOperatorCertificateFingerprints
			barkConfig.EventPublishOperatorClientCommonNames = n.config.barkEventPublishOperatorClientCommonNames
			barkConfig.EventNodeID = n.eventNodeID()
			barkConfig.EventBufferSize = n.config.cfg.BarkEventBufferSize
			barkConfig.EventMaxSubscribers = n.config.cfg.BarkEventMaxSubscribers
			barkConfig.EventMaxSubscribersPerClient = n.config.cfg.BarkEventMaxSubscribersPerClient
			barkConfig.EventEpochForSlot = n.eventEpochForSlot
			barkConfig.EventEraNameForEpoch = n.eventEraNameForEpoch
		}
		// Mount the DatabaseService only when a snapshot directory is
		// configured — bark.NewBark requires one alongside Lifecycle, and
		// an operator who enabled bark only for its Archive service
		// shouldn't get a DatabaseService that fails on first call.
		if lifecycleEnabled {
			barkConfig.Lifecycle = n.barkLifecycleService()
			barkConfig.SnapshotDir = n.config.databaseLifecycle.SnapshotDir
			barkConfig.SnapshotCloudDestination = lifecycle.EffectiveCloudDestination(
				n.config.databaseLifecycle.SnapshotCloudDestination,
				n.config.databaseLifecycle.SnapshotCloudDestinationPrefix,
			)
		}
		var err error
		n.bark, err = bark.NewBark(barkConfig)
		if err != nil {
			return fmt.Errorf("failed to create bark server: %w", err)
		}
		if err := n.bark.Start(n.ctx); err != nil { //nolint:contextcheck
			return fmt.Errorf("failed to start bark server: %w", err)
		}
		started = append(started, func() { //nolint:contextcheck
			if err := n.bark.Stop(context.Background()); err != nil {
				n.config.logger.Error(
					"failed to stop bark during cleanup",
					"error",
					err,
				)
			}
		})
	}

	if err := n.startRemoteEvents(); err != nil { //nolint:contextcheck
		return err
	}
	if n.remoteEvents != nil {
		started = append(started, func() { //nolint:contextcheck
			// Bounded: a source blocked publishing to a full subscriber
			// would otherwise hold failed-startup cleanup forever.
			ctx, cancel := context.WithTimeout(
				context.Background(),
				n.configuredShutdownTimeout(),
			)
			defer cancel()
			if err := n.remoteEvents.Stop(ctx); err != nil {
				n.config.logger.Error(
					"failed to stop remote event subscriber during cleanup",
					"error",
					err,
				)
			}
		})
	}

	// Configure the Midnight gRPC server only after the operator explicitly
	// enables it in API mode. The indexer has an independent opt-in.
	if midnightServerActive(n.config.storageFeatures, n.config.midnight) {
		var err error
		n.midnightServer, err = midnightserver.New(
			n.midnightServerConfig(),
		)
		if err != nil {
			return fmt.Errorf("failed to create midnight gRPC server: %w", err)
		}
		if err := n.midnightServer.Start(n.ctx); err != nil { //nolint:contextcheck
			return fmt.Errorf("starting midnight gRPC server: %w", err)
		}
		started = append(started, func() { //nolint:contextcheck
			if err := n.midnightServer.Stop(context.Background()); err != nil {
				n.config.logger.Error(
					"failed to stop midnight gRPC server during cleanup",
					"error",
					err,
				)
			}
		})
	}

	if err := n.startDMQ(); err != nil {
		return err
	}
	if n.dmqStack != nil {
		started = append(started, func() { //nolint:contextcheck
			stopCtx, cancel := context.WithTimeout(
				context.Background(), n.configuredShutdownTimeout(),
			)
			defer cancel()
			if err := n.dmqStack.Stop(stopCtx); err != nil {
				n.config.logger.Error(
					"failed to stop dmq stack during cleanup",
					"error",
					err,
				)
			}
		})
	}

	// Resolve Blockfrost API only in API mode with a non-zero configured port.
	blockfrostSelection, blockfrostPort, err := n.apiPluginSelection(
		plugin.CapabilityAPIBlockfrost,
	)
	if err != nil {
		return fmt.Errorf("failed to select Blockfrost API plugin: %w", err)
	}
	if n.apiProviderEnabled(
		plugin.CapabilityAPIBlockfrost, blockfrostSelection, blockfrostPort,
	) {
		adapter, err := blockfrost.NewNodeAdapter(
			n.ledgerState,
			n.mempool,
			n.indexerStore,
		)
		if err != nil {
			return fmt.Errorf(
				"creating blockfrost node adapter: %w",
				err,
			)
		}
		err = plugin.ResolveProvider(
			n.ctx, n.pluginHost, plugin.CapabilityAPIBlockfrost,
			blockfrostSelection.Provider, blockfrostSelection.Config,
			blockfrost.ProviderDependencies{
				Listen: n.config.apiListenerFactory,
				Node:   adapter, Logger: n.config.logger, Host: n.config.bindAddr,
				CORSAllowedOrigins: n.config.corsAllowedOrigins,
				Ready:              n.apiReadiness(),
			},
		)
		if err != nil {
			return fmt.Errorf("resolve blockfrost API: %w", err)
		}
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIBlockfrost),
		)
	}

	// Resolve Kupo API only in API mode with a non-zero configured port.
	kupoSelection, kupoPort, err := n.apiPluginSelection(
		plugin.CapabilityAPIKupo,
	)
	if err != nil {
		// apiPluginSelection names the capability in its errors.
		return err
	}
	if n.apiProviderEnabled(
		plugin.CapabilityAPIKupo, kupoSelection, kupoPort,
	) {
		adapter, err := kupo.NewNodeAdapter(
			n.ledgerState, n.indexerStore,
		)
		if err != nil {
			return fmt.Errorf("creating kupo node adapter: %w", err)
		}
		err = plugin.ResolveProvider(
			n.ctx, n.pluginHost, plugin.CapabilityAPIKupo,
			kupoSelection.Provider, kupoSelection.Config,
			kupo.ProviderDependencies{
				Listen: n.config.apiListenerFactory,
				Node:   adapter, Logger: n.config.logger, Host: n.config.bindAddr,
				CORSAllowedOrigins: n.config.corsAllowedOrigins,
				Ready:              n.apiReadiness(),
			},
		)
		if err != nil {
			return fmt.Errorf("resolve kupo API: %w", err)
		}
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIKupo),
		)
	}

	meshSelection, meshPort, err := n.apiPluginSelection(
		plugin.CapabilityAPIMesh,
	)
	if err != nil {
		return fmt.Errorf("failed to select Mesh API plugin: %w", err)
	}
	if n.apiProviderEnabled(
		plugin.CapabilityAPIMesh, meshSelection, meshPort,
	) {
		var genesisHash string
		if nc := n.config.cardanoNodeConfig; nc != nil {
			genesisHash = nc.ByronGenesisHash
		}
		if genesisHash == "" {
			return errors.New(
				"mesh API requires Cardano node config " +
					"(Byron genesis hash)",
			)
		}
		err = plugin.ResolveProvider(
			n.ctx, n.pluginHost, plugin.CapabilityAPIMesh,
			meshSelection.Provider, meshSelection.Config,
			mesh.ProviderDependencies{
				Listen:             n.config.apiListenerFactory,
				Logger:             n.config.logger,
				LedgerState:        n.ledgerState,
				Database:           n.meshDatabase(),
				Chain:              n.meshChain(),
				Ready:              n.apiReadiness(),
				Mempool:            n.mempool,
				Host:               n.config.bindAddr,
				Network:            n.config.network,
				NetworkMagic:       n.config.networkMagic,
				GenesisHash:        genesisHash,
				CORSAllowedOrigins: n.config.corsAllowedOrigins,
			},
		)
		if err != nil {
			return fmt.Errorf(
				"resolve mesh API: %w",
				err,
			)
		}
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIMesh),
		)
	}

	mcpSelection, mcpPort, err := n.apiPluginSelection(
		plugin.CapabilityAPIMcp,
	)
	if err != nil {
		// apiPluginSelection names the capability in its errors.
		return err
	}
	if n.apiProviderEnabled(
		plugin.CapabilityAPIMcp, mcpSelection, mcpPort,
	) {
		err = plugin.ResolveProvider(
			n.ctx, n.pluginHost, plugin.CapabilityAPIMcp,
			mcpSelection.Provider, mcpSelection.Config,
			mcp.ProviderDependencies{
				Logger:             n.config.logger,
				Database:           n.apiDatabase(),
				LedgerState:        n.ledgerState,
				Ready:              n.apiReadiness(),
				AddressLookup:      n.mcpAddressLookup(),
				Mempool:            n.mempool,
				Host:               n.config.bindAddr,
				Network:            n.config.network,
				CORSAllowedOrigins: n.config.corsAllowedOrigins,
			},
		)
		if err != nil {
			return fmt.Errorf("resolve mcp API: %w", err)
		}
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIMcp),
		)
	}
	if enabled, err := n.startOgmiosAPI(); err != nil {
		return err
	} else if enabled {
		started = append(
			started,
			stopPluginCapability(plugin.CapabilityAPIOgmios),
		)
	}

	if n.storageFeatureEnabled(plugin.StorageFeatureOffchainMetadata) {
		fetcher, err := offchainmetadata.New(
			n.offchainMetadataConfig(),
		)
		if err != nil {
			return fmt.Errorf("creating off-chain metadata fetcher: %w", err)
		}
		n.offchainMetadataFetcher = fetcher
		if err := n.offchainMetadataFetcher.Start(n.ctx); err != nil { //nolint:contextcheck
			return fmt.Errorf("starting off-chain metadata fetcher: %w", err)
		}
		started = append(started, func() { //nolint:contextcheck
			if err := n.offchainMetadataFetcher.Stop(context.Background()); err != nil {
				n.config.logger.Error(
					"failed to stop off-chain metadata fetcher during cleanup",
					"error",
					err,
				)
			}
		})
		if n.storageFeatureEnabled(plugin.StorageFeatureCIP26) &&
			n.config.tokenRegistry.Enabled {
			sync, err := n.newTokenRegistrySync()
			if err != nil {
				return fmt.Errorf("creating token registry sync: %w", err)
			}
			n.tokenRegistrySync = sync
			if err := n.tokenRegistrySync.Start(n.ctx); err != nil { //nolint:contextcheck
				return fmt.Errorf("starting token registry sync: %w", err)
			}
			started = append(started, func() { //nolint:contextcheck
				if err := n.tokenRegistrySync.Stop(context.Background()); err != nil {
					n.config.logger.Error(
						"failed to stop token registry sync during cleanup",
						"error",
						err,
					)
				}
			})
		}
	}

	// Initialize block forger if production mode is enabled
	if n.config.blockProducer {
		var err error
		started, err = n.startBlockProducer(n.ctx, started)
		if err != nil {
			return fmt.Errorf("failed to start block producer: %w", err)
		}
	}

	var servicesErr error
	started, servicesErr = n.startNodeServices(n.ctx, started)
	if servicesErr != nil {
		return servicesErr
	}

	// The IndexerDB's planner maintenance starts only after every API
	// listener is serving. Its startup pass runs first on the manager's
	// worker, serialized with later epoch refreshes, without
	// delaying API availability.
	if n.indexerDB != nil {
		if err := n.startIndexerPlannerStatsManager(n.ctx, true); err != nil { //nolint:contextcheck
			return fmt.Errorf(
				"failed to start IndexerDB planner statistics manager: %w",
				err,
			)
		}
		started = append(started, func() {
			_ = n.indexerPlannerStatsMgr.Load().Stop()
		})
	}

	// Node-managed Mithril starts last, once Ouroboros and the ledger it
	// holds off and hands back to are running.
	started = append(
		started,
		//nolint:contextcheck // n.ctx owns the node lifecycle.
		n.startMithrilCoordinator(n.ctx),
	)

	// All components started successfully
	n.startupLifecycleMu.Unlock()
	startupGateHeld = false

	// Only now -- every component above has actually started against
	// n.config.dataDir -- is a pre-restore backup left over from an
	// interrupted live restore swap (reconcileInterruptedLiveRestoreSwap,
	// above) confirmed unneeded; see swapInRestoredDataDir's doc comment
	// on why it must not be removed any earlier than this.
	n.removeConfirmedRestoreBackup()

	return n.waitForShutdown()
}

// barkLifecycleService builds the DatabaseService Bark mounts. Its operations
// delegate to n, but manifest verification reads the trust key from the
// configuration it is given, so it must carry n's lifecycle configuration for
// VerifySnapshot to check the same key Node.Snapshot signs with, and n's live
// UTxO set sizes for the restore that verification runs.
func (n *Node) barkLifecycleService() *dblifecycle.Service {
	svc := dblifecycle.NewService(
		&internalconfig.Config{
			DatabaseLifecycle:        n.config.databaseLifecycle,
			LedgerUtxoBlockCacheSize: n.config.LedgerUtxoBlockCacheSize(),
			LedgerUtxoMemTableSize:   n.config.LedgerUtxoMemTableSize(),
		},
		n.destinationRegistry,
		n.config.logger,
	)
	svc.SetLiveNode(n)
	return svc
}

// cleanupFailedStartup completes a failed startup while Run owns the startup
// lifecycle gate. The gate is released only after every started component has
// stopped, so shutdown cannot overlap the LIFO rollback on a startup signal.
func (n *Node) cleanupFailedStartup(started []func()) {
	defer n.startupLifecycleMu.Unlock()
	if n.cancel != nil {
		n.cancel()
	}
	// The chain selector may still be unwinding after cancellation. Withdraw
	// the ledger before the rollback stack closes it.
	n.wallClockLedger.Store(nil)
	for _, stop := range slices.Backward(started) {
		stop()
	}
	n.shutdownTelemetry()
}

// shutdownTelemetry flushes and stops the tracer and meter providers that
// Run set up, so a failed startup does not leave their exporters running.
func (n *Node) shutdownTelemetry() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, fn := range n.shutdownFuncs {
		if err := fn(ctx); err != nil {
			n.config.logger.Warn(
				"telemetry shutdown failed after startup error",
				"component", "node",
				"error", err,
			)
		}
	}
	n.shutdownFuncs = nil
	if n.config.processTracingOwner && n.config.processTracing == nil {
		tracing.Disable()
	}
}

// cancelForFatal records the first component failure before cancelling the
// node. Run returns that error after cancellation so supervisors and the CLI
// can distinguish a fatal component stop from signal-driven shutdown.
func (n *Node) cancelForFatal(err error) {
	n.fatalErrMu.Lock()
	if n.fatalErr == nil {
		n.fatalErr = err
	}
	n.fatalErrMu.Unlock()
	if n.cancel != nil {
		n.cancel()
	}
}

func (n *Node) waitForShutdown() error {
	<-n.ctx.Done()
	return n.resolveRunError(nil)
}

// resolveRunError preserves ordinary startup/runtime errors but replaces a
// cancellation-shaped exit with the component fatal error that caused it.
// The Run defer is necessary because an asynchronous component can fail after
// it starts but before Run reaches waitForShutdown; a later startup step then
// observes context.Canceled and would otherwise hide the original failure.
func (n *Node) resolveRunError(runErr error) error {
	n.fatalErrMu.Lock()
	fatalErr := n.fatalErr
	n.fatalErrMu.Unlock()
	if fatalErr != nil &&
		(runErr == nil || errors.Is(runErr, context.Canceled)) {
		return fatalErr
	}
	return runErr
}

// applyPeerTargets maps Dingo's composed peer targets into the peer governor.
// Keeping this mapping shared prevents live networking reinitialization from
// drifting from initial node startup.
func applyPeerTargets(cfg Config, peerGovConfig *peergov.PeerGovernorConfig) {
	peerGovConfig.TargetNumberOfKnownPeers = cfg.targetNumberOfKnownPeers
	peerGovConfig.TargetNumberOfEstablishedPeers = cfg.targetNumberOfEstablishedPeers
	peerGovConfig.TargetNumberOfActivePeers = cfg.targetNumberOfActivePeers
	peerGovConfig.TargetNumberOfRootPeers = cfg.targetNumberOfRootPeers
}

// midnightServerActive centralizes the startup and live-reinitialization gate.
func midnightServerActive(
	features []plugin.StorageFeature,
	cfg MidnightConfig,
) bool {
	return slices.Contains(features, plugin.StorageFeatureMidnight) &&
		cfg.ServerEnabled && cfg.Port > 0
}

// logErrIfNotNil logs err at Error level if non-nil, so a cleanup step run
// from the startup failure/shutdown unwind stack doesn't fail silently.
func logErrIfNotNil(logger *slog.Logger, msg string, err error) {
	if err != nil {
		logger.Error(msg, "error", err)
	}
}

// taintValue encodes a taint bit for EnforceNodeSettings. A taint records
// that the database was produced under relaxed conditions; tightening later
// cannot clear it.
func taintValue(relaxed bool) string {
	if relaxed {
		return nodesettings.LatchOn
	}
	return nodesettings.LatchOff
}

// ntcCloseLogLevel is the level for a closed node-to-client connection. A
// local client hanging up is routine, and tools that connect per request do
// it many times a second; anything else that ends a connection is a warning.
func ntcCloseLogLevel(err error) slog.Level {
	if _, ok := errors.AsType[*muxer.ConnectionClosedError](err); ok {
		return slog.LevelDebug
	}
	return slog.LevelWarn
}

// handleConnManagerTeardown releases every ConnectionId-keyed record of a
// departed node-to-node connection. The connection manager runs it before it
// registers another connection with the same ConnectionId, which a reconnect
// between two nodes that dial from their listening ports does, so the state
// removed here cannot belong to that replacement. It must stay synchronous:
// handing any part to an event subscriber would let the replacement register
// and start feeding that subscriber before the removal lands.
func (n *Node) handleConnManagerTeardown(e connmanager.ConnectionClosedEvent) {
	if o := n.ouroboros(); o != nil {
		o.HandleConnClosedEvent(
			event.NewEvent(connmanager.ConnectionClosedEventType, e),
		)
	}
	if n.chainSelector != nil {
		n.chainSelector.RemovePeer(e.ConnectionId)
	}
	n.deleteChainsyncIngressEligibility(e.ConnectionId)
	// wallClockLedger is nil while a live rebuild replaces the ledger, which
	// starts without any connection state.
	if ls := n.wallClockLedger.Load(); ls != nil {
		ls.HandleConnectionClosed(ledger.ConnectionClosedEvent{
			ConnectionId: e.ConnectionId,
			Error:        e.Error,
		})
	}
}

func (n *Node) handleConnManagerClosedOwner(
	conn *ouroboros.Connection,
	isNtC bool,
	err error,
) {
	if conn == nil {
		return
	}
	if isNtC && err != nil && n.config.logger != nil {
		n.config.logger.Log(
			context.Background(),
			ntcCloseLogLevel(err),
			"node-to-client connection closed",
			"connection_id", conn.Id().String(),
			"error", err,
		)
	}
	var chainsyncOwner *ochainsync.Server
	if protocol := conn.ChainSync(); protocol != nil {
		chainsyncOwner = protocol.Server
	}
	if n.chainsyncState != nil {
		n.chainsyncState.RemoveClientOwner(conn.Id(), chainsyncOwner)
	}
	if o := n.ouroboros(); o != nil {
		if chainsyncOwner != nil {
			o.ReleaseLeiosServeWaitersOwner(
				conn.Id(),
				chainsyncOwner,
			)
		}
		var localStateQueryOwner *olocalstatequery.Server
		if protocol := conn.LocalStateQuery(); protocol != nil {
			localStateQueryOwner = protocol.Server
		}
		o.ReleaseLocalStateQueryAcquiredPointOwner(
			conn.Id(),
			localStateQueryOwner,
		)
		if protocol := conn.LeiosNotify(); protocol != nil {
			o.RemoveLeiosNotifyConnectionOwner(conn.Id(), protocol.Server)
		}
	}
}

// subscribeRequiredEvent keeps an internal node consumer attached when its
// callback queue saturates. These event streams carry one-shot state
// transitions that have no safe full-state replay after detachment. Its
// handler must not synchronously publish to an EventBus path that can wait on
// this subscriber; move such follow-up work out of the callback instead.
func (n *Node) subscribeRequiredEvent(
	eventType event.EventType,
	handler event.EventHandlerFunc,
) event.EventSubscriberId {
	return n.eventBus.SubscribeFuncWithBufferPolicy(
		eventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureBlock,
		handler,
	)
}

// subscribeDetachableEvent is for observers whose missed events do not leave
// node state stale. Such callbacks must not be used for state transitions that
// have no replay or resynchronization path.
func (n *Node) subscribeDetachableEvent(
	eventType event.EventType,
	handler event.EventHandlerFunc,
) {
	n.eventBus.SubscribeFuncWithBufferPolicy(
		eventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureDetach,
		handler,
	)
}

func (n *Node) subscribeChainsyncClientRemoveRequests() event.EventSubscriberId {
	return n.subscribeRequiredEvent(
		chainsync.ClientRemoveRequestedEventType,
		n.chainsyncState.HandleClientRemoveRequestedEvent,
	)
}

// subscribeConnectionRecycleRequests subscribes handler to
// connmanager.ConnectionRecycleRequestedEventType with lossless delivery.
//
// Every recycle publisher (the chainsync stall recycler, peer governance, the
// ledger translation below) ends here, and a recycle request cannot be
// replayed: each publisher raises exactly one request per connection and then
// keeps its own "already asked" flag set. The leios-fetch backfill is the
// clearest case -- a connection whose leios-fetch request slot is permanently
// abandoned can never answer again, so dropping its single recycle request
// leaves that connection in the pool for the rest of its life and the by-point
// fetch keeps re-trying a corpse. Detaching this subscriber under
// backpressure would do exactly that, so it stays attached until it drains or
// node shutdown closes it.
func (n *Node) subscribeConnectionRecycleRequests(
	handler event.EventHandlerFunc,
) event.EventSubscriberId {
	return n.eventBus.SubscribeFuncWithBufferPolicy(
		connmanager.ConnectionRecycleRequestedEventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureBlock,
		handler,
	)
}

// subscribeLedgerConnectionRecycleTranslation translates ledger-owned recycle
// events to connmanager recycle events so ledger/ does not import connmanager/.
// It is the first hop of the same one-request-per-connection stream as
// subscribeConnectionRecycleRequests above and is lossless for the same reason:
// a detached translator silently strips every ledger- and ouroboros-side
// recycle request out of the stream.
func (n *Node) subscribeLedgerConnectionRecycleTranslation() {
	n.eventBus.SubscribeFuncWithBufferPolicy(
		ledger.ConnectionRecycleRequestedEventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureBlock,
		func(evt event.Event) {
			e, ok := evt.Data.(ledger.ConnectionRecycleRequestedEvent)
			if !ok {
				return
			}
			recycle := event.NewEvent(
				connmanager.ConnectionRecycleRequestedEventType,
				connmanager.ConnectionRecycleRequestedEvent{
					ConnectionId: e.ConnectionId,
					Reason:       e.Reason,
					// ConnKey is intentionally omitted:
					// HandleConnectionRecycleRequestedEvent never reads it.
				},
			)
			// The request dates from the ledger's event, not this hop: the
			// connection may have been replaced in between.
			recycle.Sequence = evt.Sequence
			n.eventBus.Publish(
				connmanager.ConnectionRecycleRequestedEventType,
				recycle,
			)
		},
	)
}

// subscribeConnectionEvents wires the connection-manager side of the EventBus:
// recycle requests, connection-closed and inbound-connection delivery to
// ouroboros, and the ledger<->connmanager event translation that keeps ledger/
// from importing connmanager/. Subscriptions are registered before listeners
// start so inbound connections from peers that connect immediately are not
// lost.
func (n *Node) subscribeConnectionEvents() {
	// Subscriber ID captured for the same reason as chainManager's above —
	// n.connManager is rebuilt during a live database restore/truncate.
	n.connManagerRecycleSubId = n.subscribeConnectionRecycleRequests(
		n.connManager.HandleConnectionRecycleRequestedEvent,
	)
	n.subscribeLedgerConnectionRecycleTranslation()
	// Subscribe to connection events BEFORE starting listeners so that
	// inbound connections from peers that connect immediately are not lost.
	//
	// These are closures rather than method values because this runs before
	// n.ouroboros is constructed; each resolves it when the event fires,
	// which cannot happen until the listeners below are open.
	// Inbound connections are delivered once; dropping the event leaves the
	// accepted connection unhandled for its lifetime.
	n.subscribeRequiredEvent(
		connmanager.InboundConnectionEventType,
		func(evt event.Event) { n.ouroboros().HandleInboundConnEvent(evt) },
	)
}

// chainSelectorGenesisWindow returns the Genesis window to give the chain
// selector and whether the Genesis Density Disconnector may run over it. A
// configured window, or ceil(3k/f) from the genesis parameters, is a Genesis
// window. Without either, DefaultGenesisWindowSlots keeps the selector's exit
// horizon unchanged, but density compared over that stand-in can disconnect
// honest peers, so the disconnector stays off.
func chainSelectorGenesisWindow(
	configured uint64,
	securityParam uint64,
	activeSlotsCoeff *big.Rat,
) (uint64, bool) {
	if configured > 0 {
		return configured, true
	}
	window := chainselection.GenesisWindowSlotsForParams(
		securityParam,
		activeSlotsCoeff,
	)
	if window > 0 {
		return window, true
	}
	return chainselection.DefaultGenesisWindowSlots, false
}

// buildChainSelectorConfig assembles the ChainSelectorConfig this node passes
// to chainselection.NewChainSelector. It is the single composition site for
// the selector's callbacks, so a hook that is not set here is silently absent
// at runtime no matter what the chainselection package offers.
func (n *Node) buildChainSelectorConfig(
	securityParam uint64,
	genesisMode bool,
	genesisWindowSlots uint64,
) chainselection.ChainSelectorConfig {
	config := chainselection.ChainSelectorConfig{
		ConsensusRole:         nodeChainConsensusRole{node: n},
		Logger:                n.config.logger,
		EventBus:              n.eventBus,
		SecurityParam:         securityParam,
		GenesisMode:           genesisMode,
		GenesisWindowSlots:    genesisWindowSlots,
		MinCorroboratingPeers: n.config.genesisCorroborationPeers,
		ChainSyncJumping:      n.config.genesisChainSyncJumping,
		GenesisStateMachine:   n.config.genesisSelectionEligible(),
		SlotTime:              n.selectorSlotTime,
		LocalTipPraosView:     n.selectorLocalTipPraosView,
		HistoricityCutoff:     n.genesisHistoricityCutoff(),
		ChainSyncConnections: func() []ouroboros.ConnectionId {
			state := n.selectorChainsyncState.Load()
			if state == nil {
				return nil
			}
			return state.GetClientConnIds()
		},
		OnHistoricityDisconnect: n.onHistoricityDisconnect,
		ConnectionLive: func(connId ouroboros.ConnectionId) bool {
			return n.connManager != nil &&
				n.connManager.GetConnectionById(connId) != nil
		},
		ConnectionEligible: func(connId ouroboros.ConnectionId) bool {
			return n.chainsyncIngressAdmitted(connId)
		},
		PeerIdentity: func(connId ouroboros.ConnectionId) string {
			return n.peerCorroborationIdentityByConnId(connId)
		},
		BlockfetchLatency: func(connId ouroboros.ConnectionId) (time.Duration, bool) {
			if n.chainsyncState == nil {
				return 0, false
			}
			return n.chainsyncState.BlockfetchLatency(connId)
		},
		OnRollbackRegistration:     n.recordRollbackRegistration,
		OnPeerTipRejected:          n.recordPeerTipRejection,
		OnGenesisDensityDisconnect: n.onGenesisDensityDisconnect,
		// The selector outlives a live Restore/Truncate and calls this under
		// its own lock, so it reads the ledger through an atomic rather than
		// capturing one instance or taking liveLifecycleMu.
		WallClockSlot: func() (uint64, bool) {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return 0, false
			}
			if ls.IsByronEra() {
				return 0, false
			}
			slot, err := ls.CurrentSlot()
			return slot, err == nil
		},
		AppliedChainTip: func() (sdkchain.Tip, bool) {
			cm := n.currentChainManager()
			if n.wallClockLedger.Load() == nil || cm == nil {
				return sdkchain.Tip{}, false
			}
			return cm.LedgerTip()
		},
		ChainPointOnLocalChain: func(point sdkchain.Point) bool {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return false
			}
			return ls.VerifyPointOnChain(
				context.Background(),
				ledger.QueryPoint{Slot: point.Slot, Hash: point.Hash},
			) == nil
		},
		LocalChainPointBlockNumber: func(point sdkchain.Point) (uint64, bool) {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return 0, false
			}
			return ls.PrimaryChainPointBlockNumber(
				context.Background(),
				ocommon.Point{Slot: point.Slot, Hash: point.Hash},
			)
		},
	}
	// The running node publishes its started ledger before constructing the
	// selector. Callers that build a standalone selector config without a
	// ledger retain the generation-free behavior used by non-ledger events.
	if n.wallClockLedger.Load() != nil {
		config.HeaderCryptoVerificationGenerationCurrent = func(generation uint64) bool {
			ls := n.wallClockLedger.Load()
			return ls != nil &&
				ls.HeaderCryptoVerificationGenerationCurrent(generation)
		}
		config.CurrentHeaderCryptoVerificationGeneration = func() uint64 {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return 0
			}
			return ls.CurrentHeaderCryptoVerificationGeneration()
		}
		config.PinHeaderCryptoVerificationGeneration = func(generation uint64) (func(), bool) {
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return nil, false
			}
			return ls.PinHeaderCryptoVerificationGeneration(generation)
		}
	}
	return config
}

// setLedgerState replaces n.ledgerState and withdraws the copy published to
// readers that cannot take liveLifecycleMu until publishStartedLedgerState.
func (n *Node) setLedgerState(ls *ledger.LedgerState) {
	n.wallClockLedger.Store(nil)
	n.ledgerState = ls
}

// publishStartedLedgerState publishes n.ledgerState to readers that cannot
// take liveLifecycleMu. Call it only after the ledger's Start has returned.
func (n *Node) publishStartedLedgerState() {
	n.wallClockLedger.Store(n.ledgerState)
}

func (n *Node) setPeerGovernor(peerGov *peergov.PeerGovernor) {
	n.peerGovMu.Lock()
	n.peerGov = peerGov
	n.peerGovMu.Unlock()
}

func (n *Node) peerCorroborationIdentityByConnId(
	connId ouroboros.ConnectionId,
) string {
	n.peerGovMu.RLock()
	defer n.peerGovMu.RUnlock()
	if n.peerGov == nil {
		return ""
	}
	return n.peerGov.CorroborationIdentityByConnId(connId)
}

func (n *Node) isLocalRootAddr(addr net.Addr) bool {
	n.peerGovMu.RLock()
	defer n.peerGovMu.RUnlock()
	return n.peerGov != nil && n.peerGov.IsLocalRootAddr(addr)
}

func (n *Node) isConfiguredRootConnection(
	connId ouroboros.ConnectionId,
) bool {
	n.peerGovMu.RLock()
	defer n.peerGovMu.RUnlock()
	return n.peerGov != nil && n.peerGov.IsConfiguredRootConnection(connId)
}

// chainsyncObserverDeliveriesUnused reports whether the headers observer
// connections deliver are counted by nothing. Observer headers are never
// ingested; Genesis corroboration counts them as witness evidence, so they are
// unused while Genesis selection runs without a corroboration threshold.
// Outside Genesis selection the node is at the tip, where observers follow new
// blocks and their tips keep chain selection informed. The Genesis exit rule
// also needs every observer to have sent MsgAwaitReply; the ouroboros package
// therefore stops holding an observer once its peer is within the security
// parameter of the local tip.
func (n *Node) chainsyncObserverDeliveriesUnused() bool {
	if n.chainSelector == nil || n.config.genesisCorroborationPeers > 0 {
		return false
	}
	active, _ := n.chainSelector.GenesisSelectionState()
	return active
}

// corroborationIdentityForIngress returns connId's Genesis corroboration
// identity while corroboration is in effect, and "" otherwise or when the peer
// has none. It is called with the chainsync client lock held, so it reads the
// selector's lock-free Genesis state rather than taking the selector mutex.
func (n *Node) corroborationIdentityForIngress(
	connId ouroboros.ConnectionId,
) string {
	if n.config.genesisCorroborationPeers <= 0 || n.chainSelector == nil {
		return ""
	}
	if active, _ := n.chainSelector.GenesisSelectionState(); !active {
		return ""
	}
	return n.peerCorroborationIdentityByConnId(connId)
}

func (n *Node) touchPeerByConnId(connId ouroboros.ConnectionId) {
	n.peerGovMu.RLock()
	defer n.peerGovMu.RUnlock()
	if n.peerGov != nil {
		n.peerGov.TouchPeerByConnId(connId)
	}
}

// subscribeChainSelectorEvents wires the EventBus subscriptions that feed the
// chain selector: peer tip/activity observations, chain switch and
// selected-to-none transitions, fork monitoring, connection teardown, and the
// peer-governance eligibility/priority forwarding. The peergov forwarding lives
// here in the node composition layer so chainselection/ keeps no dependency on
// peergov/.
func (n *Node) subscribeChainSelectorEvents() {
	// Subscribe chain selector to peer tip update events
	// Every peer tip observation contributes to chain selection; detachment
	// would leave its view stale with no complete resnapshot operation.
	n.subscribeRequiredEvent(
		chainselection.PeerTipUpdateEventType,
		n.chainSelector.HandlePeerTipUpdateEvent,
	)
	// Peer activity refreshes liveness and selection state. A missed event
	// cannot be recovered after permanent detachment.
	n.subscribeRequiredEvent(
		chainselection.PeerTipUpdateEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(chainselection.PeerTipUpdateEvent)
			if !ok {
				return
			}
			n.touchPeerByConnId(e.ConnectionId)
		},
	)
	// Activity events refresh selector and peer-governance liveness; the
	// subscription must resume after transient queue saturation.
	n.subscribeRequiredEvent(
		chainselection.PeerActivityEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(chainselection.PeerActivityEvent)
			if !ok {
				return
			}
			n.chainSelector.TouchPeerActivity(e.ConnectionId)
			n.touchPeerByConnId(e.ConnectionId)
		},
	)
	// Subscribe to chain switch events to update active connection
	// Chain switches update the active connection used by ledger processing.
	n.subscribeRequiredEvent(
		chainselection.ChainSwitchEventType,
		n.handleChainSwitchEvent,
	)
	// Subscribe to selected-to-none transitions (selection stalled, e.g. an
	// uncorroborated Genesis fast source). The handler clears the ledger's active
	// connection so it cannot retain a source ChainSelector no longer accepts.
	// A selected-to-none transition must clear the ledger's active connection;
	// losing it can leave the node applying from a rejected source.
	n.subscribeRequiredEvent(
		chainselection.ChainSelectedNoneEventType,
		n.handleChainSelectedNoneEvent,
	)
	// Subscribe to chain fork events for monitoring
	// This observer only emits diagnostics; dropping it does not affect state.
	n.subscribeDetachableEvent(
		chain.ChainForkEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(chain.ChainForkEvent)
			if !ok {
				return
			}
			n.config.logger.Warn(
				"chain fork detected",
				"fork_point_slot", e.ForkPoint.Slot,
				"fork_depth", e.ForkDepth,
				"alternate_head_slot", e.AlternateHead.Slot,
				"canonical_head_slot", e.CanonicalHead.Slot,
			)
		},
	)
	// Feed rolled-back blocks to the blockfetch fork-battle ring so a
	// dashboard can tell a fork-battle delay from a genuinely slow fetch.
	// ChainUpdateEventType also carries chain.ChainBlockEvent for ordinary
	// adds; only chain.ChainRollbackEvent is relevant here, so non-matching
	// payloads are silently ignored rather than logged as unexpected. This
	// observer only emits diagnostics; dropping it does not affect state.
	n.subscribeDetachableEvent(
		chain.ChainUpdateEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(chain.ChainRollbackEvent)
			if !ok {
				return
			}
			o := n.ouroboros()
			if o == nil {
				return
			}
			o.RecordForkBattleParticipants(e.RolledBackBlocks)
		},
	)
	// Forward peer-governance eligibility and priority updates to the chain
	// selector. Subscription is placed here (node composition layer) so that
	// chainselection/ has no dependency on peergov/.
	// Eligibility transitions gate future chain selection and must not be lost.
	n.subscribeRequiredEvent(
		peergov.PeerEligibilityChangedEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(peergov.PeerEligibilityChangedEvent)
			if !ok {
				return
			}
			n.chainSelector.SetConnectionEligible(e.ConnectionId, e.Eligible)
		},
	)
	// Priority transitions affect source ranking and have no later full-state
	// resynchronization, so keep this consumer attached under back-pressure.
	n.subscribeRequiredEvent(
		peergov.PeerPriorityChangedEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(peergov.PeerPriorityChangedEvent)
			if !ok {
				return
			}
			n.chainSelector.SetConnectionPriority(e.ConnectionId, e.Priority)
		},
	)
}

// nodeSettingsGateValues assembles the phase 2 gate values -- the era
// genesis hashes and the ledger-semantics gates -- from n.config, for
// EnforceNodeSettings.
func (n *Node) nodeSettingsGateValues() nodesettings.Values {
	gateValues := nodesettings.Values{
		// The two validation taints live here, not in phase 1. Only full
		// node startup knows these settings; a bool has no "unknown"
		// sentinel, and the partial database.Config callers would
		// otherwise compute a relaxed taint of "on" from a zero value and
		// fail against every normally-created database.
		"historical_validation_relaxed": taintValue(
			!n.config.validateHistorical,
		),
		"strict_utxo_validation_relaxed": taintValue(
			!n.config.strictUtxoValidation,
		),
		"history_expiry_active": nodesettings.EncodeLatchBool(
			n.config.historyExpiry.Enabled, "",
		),
		"pledge_leverage": nodesettings.EncodeLatchBool(
			n.config.pledgeLeverageEnabled,
			strconv.FormatUint(uint64(n.config.pledgeLeverage), 10),
		),
		"full_pot_rewards": nodesettings.EncodeLatchBool(
			n.config.fullPotRewardsEnabled, "",
		),
		"delegator_inactivity": nodesettings.EncodeLatchBool(
			n.config.delegatorInactivityEnabled,
			strconv.FormatUint(n.config.delegatorInactivity, 10),
		),
		"min_pool_margin": nodesettings.EncodeLatchBool(
			n.config.minPoolMargin != 0,
			strconv.FormatUint(uint64(n.config.minPoolMargin), 10),
		),
	}
	if nodeCfg := n.config.CardanoNodeConfig(); nodeCfg != nil {
		gateValues["byron_genesis_hash"] = nodeCfg.ByronGenesisHash
		gateValues["shelley_genesis_hash"] = nodeCfg.ShelleyGenesisHash
		gateValues["alonzo_genesis_hash"] = nodeCfg.AlonzoGenesisHash
		gateValues["conway_genesis_hash"] = nodeCfg.ConwayGenesisHash
		gateValues["dijkstra_genesis_hash"] = nodeCfg.DijkstraGenesisHash
	}
	return gateValues
}

// staleStakeSnapshotEpochs lists the epochs whose consensus stake snapshots
// LedgerDB holds from another accounting version.
func (n *Node) staleStakeSnapshotEpochs() ([]uint64, error) {
	if n.utxoSet == nil {
		return nil, errors.New("the live UTxO set is not open")
	}
	return n.utxoSet.StaleStakeSnapshotEpochs(
		models.RewardStakeCalculationVersion,
	)
}

// checkStakeSnapshotProvenance refuses a LedgerDB holding consensus stake
// snapshots produced by an older accounting version: such a database cannot be
// safely reconstructed. It runs once the live UTxO set equals the ledger,
// before ledger processing can advance the chain.
func (n *Node) checkStakeSnapshotProvenance() error {
	if !n.utxoSetReconciled {
		return nil
	}
	staleEpochs, err := n.staleStakeSnapshotEpochs()
	if err != nil {
		return fmt.Errorf("check stake snapshot provenance: %w", err)
	}
	if len(staleEpochs) > 0 {
		return fmt.Errorf(
			"consensus stake snapshots for epoch(s) %v were produced by an "+
				"older accounting version and cannot be safely reconstructed "+
				"from this database; rebootstrap from immutable blocks or a "+
				"trusted snapshot. See DATABASE.md's "+
				"RewardStakeCalculationVersion section",
			staleEpochs,
		)
	}
	return nil
}

// newTokenRegistrySync builds the API-mode CIP-26 token registry sync from
// node config. Both the startup path and the live storage-restart path use it
// so the two cannot drift in how they map configuration onto the syncer.
func (n *Node) newTokenRegistrySync() (
	*offchainmetadata.TokenRegistrySync,
	error,
) {
	return offchainmetadata.NewTokenRegistrySync(
		offchainmetadata.TokenRegistryConfig{
			Logger:                n.config.logger,
			Store:                 n.apiDatabase().Metadata(),
			HTTPClient:            n.config.tokenRegistry.HTTPClient,
			SourceURL:             n.config.tokenRegistry.SourceURL,
			ManifestURL:           n.config.tokenRegistry.ManifestURL,
			TrustedManifestKey:    n.config.tokenRegistry.TrustedManifestKey,
			Network:               n.config.network,
			UserAgent:             n.config.tokenRegistry.UserAgent,
			Headers:               n.config.tokenRegistry.Headers,
			Interval:              n.config.tokenRegistry.Interval,
			RequestTimeout:        n.config.tokenRegistry.RequestTimeout,
			MaxBytes:              n.config.tokenRegistry.MaxBytes,
			MaxDecompressedBytes:  n.config.tokenRegistry.MaxDecompressedBytes,
			MaxEntryBytes:         n.config.tokenRegistry.MaxEntryBytes,
			MaxArchiveEntries:     n.config.tokenRegistry.MaxArchiveEntries,
			MaxAcceptedEntries:    n.config.tokenRegistry.MaxAcceptedEntries,
			MaxBatchBytes:         n.config.tokenRegistry.MaxBatchBytes,
			StoreLogos:            n.config.tokenRegistry.StoreLogos,
			AllowPrivateAddresses: n.config.tokenRegistry.AllowPrivateAddresses,
			AllowRollback:         n.config.tokenRegistry.AllowRollback,
		},
	)
}

// chainsyncConfig builds the chainsync state configuration. Run and the live
// restore/truncate rebuild share it so a rebuilt state keeps the Genesis
// hooks and Limit on Patience settings. The Genesis callbacks read
// n.chainSelector lazily because it is created after the chainsync state.
func (n *Node) chainsyncConfig() chainsync.Config {
	chainsyncCfg := chainsync.DefaultConfig()
	if n.config.chainsyncMaxClients > 0 {
		chainsyncCfg.MaxClients = n.config.chainsyncMaxClients
	} else {
		if topologyConfig := n.config.topologyConfig; topologyConfig != nil {
			rootCount := 0
			addRoots := func(count int) {
				if count > math.MaxInt-rootCount {
					rootCount = math.MaxInt
					return
				}
				rootCount += count
			}
			for _, root := range topologyConfig.LocalRoots {
				addRoots(len(root.AccessPoints))
			}
			for _, root := range topologyConfig.PublicRoots {
				addRoots(len(root.AccessPoints))
			}
			if rootCount > chainsyncCfg.MaxClients {
				chainsyncCfg.MaxClients = rootCount
			}
		}
	}
	if n.config.chainsyncStallTimeout > 0 {
		chainsyncCfg.StallTimeout = n.config.chainsyncStallTimeout
	}
	chainsyncCfg.HeaderSyncStrategy = n.config.chainsyncStrategy
	chainsyncCfg.PromRegistry = n.config.promRegistry
	genesisBootstrap := n.config.GenesisBootstrap()
	chainsyncCfg.Patience = chainsync.PatienceConfig{
		Enabled:  genesisBootstrap.LimitOnPatienceEnabled,
		Capacity: genesisBootstrap.LimitOnPatienceCapacity,
		Rate:     genesisBootstrap.LimitOnPatienceRate,
	}
	chainsyncCfg.PatienceActiveFunc = func() bool {
		if n.chainSelector == nil {
			return false
		}
		active, _ := n.chainSelector.GenesisSelectionState()
		return active
	}
	chainsyncCfg.IsRoot = n.isConfiguredRootConnection
	chainsyncCfg.CorroborationIdentity = n.corroborationIdentityForIngress
	chainsyncCfg.AdvertisedTipStale = n.chainsyncAdvertisedTipStale
	chainsyncCfg.ObservedHeaderLimitFunc = func() int {
		if n.chainSelector == nil {
			return 0
		}
		active, window := n.chainSelector.GenesisSelectionState()
		if !active {
			return 0
		}
		return chainselection.GenesisCandidateHeaderLimit(
			window,
			n.shelleySecurityParam(),
		)
	}
	return chainsyncCfg
}

// shelleySecurityParam returns the Shelley genesis security parameter, or zero
// when it is unknown.
func (n *Node) shelleySecurityParam() uint64 {
	return nodestorage.SecurityParam(n.config.cardanoNodeConfig)
}

// wireDeferredRewardStakeInputs lets the authoritative boundary capture leave
// the snapshot's per-credential reward inputs to the ledger's background
// writer instead of writing them inside the boundary transaction.
func wireDeferredRewardStakeInputs(
	ls *ledger.LedgerState,
	mgr *snapshot.Manager,
) {
	ls.SetEpochBoundaryDeferredStakeInputsHook(
		func(txn ledgerdb.Txn) (func(ledgerdb.Txn) error, bool) {
			deferred, ok := mgr.TakeDeferredRewardStakeInputs(txn)
			if !ok {
				return nil, false
			}
			return deferred.Write, true
		},
	)
	mgr.SetDeferRewardStakeInputs(true)
}

func (n *Node) currentChainManager() *chain.ChainManager {
	n.chainManagerMu.RLock()
	defer n.chainManagerMu.RUnlock()
	return n.chainManager
}

func (n *Node) setChainManager(cm *chain.ChainManager) {
	n.chainManagerMu.Lock()
	defer n.chainManagerMu.Unlock()
	n.chainManager = cm
}
