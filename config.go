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

package dingo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"time"

	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/promutil"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/leios"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
)

type ListenerConfig = connmanager.ListenerConfig

// StorageMode controls how much data the metadata store persists.
type StorageMode string

const (
	// StorageModeCore stores only consensus and chain state data.
	// Witnesses, scripts, datums, redeemers, and tx metadata CBOR
	// are skipped. Current-chain consumers such as UTxO RPC may use it.
	StorageModeCore StorageMode = "core"
	// StorageModeAPI stores everything needed for API queries
	// (blockfrost, mesh, kupo, and historical UTxO RPC queries) in
	// addition to core data.
	StorageModeAPI StorageMode = "api"
)

// Valid returns true if the storage mode is a recognized value.
func (m StorageMode) Valid() bool {
	switch m {
	case StorageModeCore, StorageModeAPI:
		return true
	default:
		return false
	}
}

// IsAPI returns true if the storage mode includes API data.
func (m StorageMode) IsAPI() bool {
	return m == StorageModeAPI
}

// HistoryExpiryConfig controls local expiry of immutable block history.
type HistoryExpiryConfig struct {
	Enabled   bool
	Frequency time.Duration
}

// ImmutableDBConfig controls promotion of block bodies older than the security
// parameter into cardano-node compatible chunk files.
type ImmutableDBConfig struct {
	PromoteBatch     int
	PromoteFrequency time.Duration
}

// KoiosParityConfig controls the optional in-process Koios reward-parity
// observer. When Enabled, Run() subscribes an observer to the
// node's own EventBus (event.EpochTransitionEventType) that validates each
// newly closed epoch's committed reward state directly against Koios
// reference data as the node advances — see internal/koiosparity/README.md.
// This is a one-off validation aid, not a permanent subsystem; leave Enabled
// false for normal node operation.
type KoiosParityConfig struct {
	// Enabled subscribes the observer to epoch.transition when true.
	Enabled bool
	// Network is the Koios network to validate against ("preview" or
	// "preprod"). Empty defaults to this Config's own Network.
	Network string
	// CachePath is the Koios reference cache.db path. Empty defaults to
	// {DatabasePath}/.koios/cache.db.
	CachePath string
	// BaseURL overrides the public koios.rest host for the network, for a
	// self-hosted or mirrored Koios instance. Empty selects the public host.
	BaseURL string
	// AllowInsecureHTTP permits a plain-HTTP BaseURL. Local dev/test only.
	AllowInsecureHTTP bool
	// AllowPrivateAddresses permits a private, loopback, or special-use
	// BaseURL. Leave false unless the operator intentionally runs Koios on
	// such a network.
	AllowPrivateAddresses bool
	// APIKey is the Koios Bearer token for higher-rate-limit access.
	APIKey string
	// Strict stops/cancels the node on the first tool error, local cache
	// error or non-pass parity result, rather than logging it and continuing
	// normal operation. Three failures are logged, recorded and retried
	// instead: an epoch whose only significant mismatches are reference_lag
	// (Koios's data has not caught up yet) and a fetch that fails on Koios's
	// daily quota never stop the node, and a Koios request that failed
	// because Koios is unavailable (a transport error, timeout, 5xx or
	// exhausted 408 budget) stops it only after UnavailableRetryLimit
	// consecutive attempts.
	Strict bool
	// UnavailableRetryLimit bounds how many consecutive attempts at one
	// epoch's check may fail because Koios is unavailable (a transport
	// error, timeout, 5xx or exhausted 408 budget; daily-quota exhaustion
	// never counts).
	// In strict mode the attempt that reaches it stops the node; in
	// non-strict mode it is logged at ERROR and the check keeps retrying. A
	// Koios answer, including one that is still reference lag, resets the
	// count. A failed check is retried every ten minutes at the fastest, so
	// the default of 144 is at least about 24 hours of continuous
	// unavailability. 0 selects the default.
	UnavailableRetryLimit int
	// GraceHours is the window after an epoch closes during which a missing
	// Dingo-side row is treated as reference/sync lag rather than a
	// failure. 0 selects the default (24).
	GraceHours int
	// Accounts additionally runs the per-account exact-parity fetch+check
	// phase for every epoch the observer processes, alongside the existing
	// epoch-aggregate/pool phases. A nil pointer defaults to true — see
	// internalconfig.DefaultKoiosParityConfig — since a plain bool's zero
	// value (false) can't be distinguished from an explicit opt-out. Pass a
	// pointer to false to disable account-level checking explicitly.
	Accounts *bool
	// AccountChunkSize/AccountChunkMaxBytes bound each
	// /account_reward_history request issued by the Accounts phase above, by
	// both address count and encoded body size. 0 for either selects the
	// package default. Unused when Accounts resolves to false.
	AccountChunkSize     int
	AccountChunkMaxBytes int
}

// OffchainMetadataConfig controls API-mode off-chain metadata fetching.
// Zero values use the internal fetcher defaults.
type OffchainMetadataConfig struct {
	// Enabled runs the fetcher in API mode. Nil means true.
	Enabled               *bool
	HTTPClient            *http.Client
	Interval              time.Duration
	RequestTimeout        time.Duration
	UserAgent             string
	IPFSGatewayURL        string
	BatchSize             int
	MaxBytes              int64
	AllowPrivateAddresses bool
}

// TokenRegistryConfig controls the API-mode CIP-26 token registry sync, which
// populates the `metadata` field of GET /assets/{asset}. Zero values use the
// internal syncer defaults. Disabled unless Enabled is set: the mainnet
// registry is a roughly 240MB download.
type TokenRegistryConfig struct {
	HTTPClient            *http.Client
	SourceURL             string
	ManifestURL           string
	TrustedManifestKey    string
	UserAgent             string
	Headers               map[string]string
	Interval              time.Duration
	RequestTimeout        time.Duration
	MaxBytes              int64
	MaxDecompressedBytes  int64
	MaxEntryBytes         int64
	MaxArchiveEntries     int
	MaxAcceptedEntries    int
	MaxBatchBytes         int64
	Enabled               bool
	StoreLogos            bool
	AllowPrivateAddresses bool
	AllowRollback         bool
}

// MidnightConfig controls the Midnight indexer and optional gRPC listener.
// Indexing is only active when Enabled is true AND Dingo is running in API
// storage mode -- both are required, since the indexer depends on the
// api-mode indexes to function. ServerEnabled independently opts into the
// listener so persisted Midnight data can be served without running the
// indexer. Reflection remains a separate, default-off decision. TLS is optional.
type MidnightConfig struct {
	Enabled           bool
	ServerEnabled     bool
	ReflectionEnabled bool
	Port              uint
	Host              string

	CNightPolicyID              string
	CNightAssetName             string
	MappingValidatorAddress     string
	AuthTokenPolicyID           string
	AuthTokenAssetName          string
	CommitteeCandidateAddress   string
	TechnicalCommitteeAddress   string
	TechnicalCommitteePolicyID  string
	CouncilAddress              string
	CouncilPolicyID             string
	PermissionedCandidatePolicy string
}

type Config struct {
	apiListenerFactory func(string, string) (net.Listener, error)

	// cfg holds the internal configuration that was parsed from YAML/env/CLI.
	// This is the single source of truth for all configuration fields.
	cfg *internalconfig.Config

	// mempoolCapacitySet records capacity supplied through a mempool plugin
	// selection or loaded configuration, so the Leios default never replaces it.
	mempoolCapacitySet bool

	// mempoolCapacityLeiosDefault records that the Leios mempool capacity
	// came from the Leios or Musashi default rather than from the operator.
	// Only that default follows whether the epoch's committee can reach its
	// quorum; an explicit capacity is fixed.
	mempoolCapacityLeiosDefault bool

	// Runtime-only fields that are not loaded from YAML/env:
	promRegistry      prometheus.Registerer
	topologyConfig    *topology.TopologyConfig
	logger            *slog.Logger
	cardanoNodeConfig *cardano.CardanoNodeConfig
	intersectPoints   []ocommon.Point
	listeners         []ListenerConfig

	// Tracing mirrors populated by programmatic options or loaded configuration.
	tracing            bool
	tracingStdout      bool
	tracingComplete    bool
	tracingEndpoint    string
	tracingServiceName string
	tracingSampleRatio float64

	tracingAlwaysSamplePools []string

	ledgerPeerTarget    int
	leiosPipelineTiming *leios.PipelineTiming
	// Runtime-only, programmatic offchain metadata config (preserves HTTPClient)
	offchainMetadata OffchainMetadataConfig
	// Runtime-only, programmatic token registry config (preserves HTTPClient)
	tokenRegistry TokenRegistryConfig
	// Parsed duration for chainsync stall timeout (runtime convenience)
	chainsyncStallTimeout time.Duration
	// Parsed duration for the LocalStateQuery snapshot lifetime; zero selects
	// the ouroboros package default.
	localStateQueryViewMaxLifetime time.Duration
	// Compatibility mirrors used by the composition layer. cfg remains the
	// canonical loaded configuration; these are refreshed by syncCompatFields.
	dataDir string
	// chainInstanceName is this node instance's name. It is distinct
	// from the plugin SDK chain implementation ID: multiple named instances
	// may all run the built-in Cardano implementation.
	chainInstanceName string
	// metricExportDisabled lets a multi-node process appoint one node as the
	// OTLP exporter for the shared registry. Every node still registers its
	// labelled metrics in that registry.
	metricExportDisabled bool
	// metricExportNetworkDisabled omits a single network identity from a
	// process metric export that contains series for multiple networks.
	metricExportNetworkDisabled bool
	// processTracingOwner controls the process-global OpenTelemetry provider
	// and block-tracing state. A multi-node process appoints one owner.
	processTracingOwner bool
	// processTracing coordinates one provider with every named node's native
	// transport recorders. It is nil for an independently-run Node.
	processTracing *ProcessTracing
	// tracingResourceNetworkDisabled omits one network identity when the
	// process tracer receives spans from nodes on multiple networks.
	tracingResourceNetworkDisabled bool
	// malformedPluginSelections are capabilities WithPluginSelection could
	// not store. The option cannot return an error, so New reports them.
	malformedPluginSelections []hostplugin.Capability
	// hasIndexerDB is set when the IndexerDB holds the API rows.
	hasIndexerDB                    bool
	bindAddr                        string
	pluginSelections                map[hostplugin.Capability]hostplugin.Selection
	storageFeatures                 []hostplugin.StorageFeature
	network                         string
	tlsCertFilePath, tlsKeyFilePath string
	// apiConfig mirrors cfg.API -- the shared api.tls policy
	// defaults merged into every selected plugins.api.* provider's own
	// config by node.go before that provider resolves. See
	// ARCHITECTURE.md's "API security" section.
	apiConfig                                                                           internalconfig.APIConfig
	outboundSourcePort, barkPort                                                        uint
	barkBaseUrl                                                                         string
	barkBlockDownloadHosts                                                              []string
	barkBlockDownloadAllowPrivateAddresses                                              bool
	barkHost                                                                            string
	barkClientCAFilePath                                                                string
	barkTlsCertFilePath, barkTlsKeyFilePath                                             string
	barkArchiveMaxConcurrentFetches                                                     int
	barkArchiveLookupsPerSecond                                                         int
	barkArchiveCallerLookupsPerSecond                                                   int
	barkOperatorCertificateFingerprints                                                 []string
	barkLifecycleEnabled                                                                bool
	barkLifecycleOperatorCertificateFingerprints                                        []string
	barkOperatorClientCommonNames                                                       []string
	barkLifecycleOperatorClientCommonNames                                              []string
	barkEventPublishOperatorCertificateFingerprints                                     []string
	barkEventPublishOperatorClientCommonNames                                           []string
	databaseLifecycle                                                                   internalconfig.DatabaseLifecycleConfig
	historyExpiry                                                                       HistoryExpiryConfig
	immutableDB                                                                         ImmutableDBConfig
	mithrilCatchUp                                                                      MithrilCatchUpFactory
	mithrilLedgerReimport                                                               MithrilLedgerReimportFactory
	koiosParity                                                                         KoiosParityConfig
	corsAllowedOrigins                                                                  []string
	networkMagic                                                                        uint32
	intersectTip, peerSharing, validateHistorical, strictUtxoValidation                 bool
	advertiseAddress                                                                    string
	runMode                                                                             string
	startEra                                                                            internalconfig.StartEra
	shutdownTimeout                                                                     time.Duration
	DatabaseWorkerPoolConfig                                                            ledger.DatabaseWorkerPoolConfig
	targetNumberOfKnownPeers, targetNumberOfEstablishedPeers, targetNumberOfActivePeers int
	targetNumberOfRootPeers                                                             int
	activePeersTopologyQuota, activePeersGossipQuota, activePeersLedgerQuota            int
	minHotPeers                                                                         int
	reconcileInterval, inactivityTimeout                                                time.Duration
	bootstrapPromotionMinDiversityGroups                                                int
	inboundWarmTarget, inboundHotQuota                                                  int
	inboundMinTenure                                                                    time.Duration
	inboundHotScoreThreshold                                                            float64
	inboundPruneAfter, inboundCooldown                                                  time.Duration
	inboundDuplexOnlyForHot                                                             bool
	maxConnectionsPerIP, maxInboundConns, maxNtCConns, maxNtCConnectionsPerIP           int
	txSubmissionMaxPerSecond                                                            int
	maxTrustedLocalNtCConns                                                             int
	trustedNtCIdleTimeout                                                               time.Duration
	genesisBootstrap                                                                    bool
	genesisWindowSlots                                                                  uint64
	onGenesisSelectionResolved                                                          func(genesisSelectionMode bool)
	genesisCorroborationPeers                                                           int
	genesisChainSyncJumping                                                             bool
	blockProducer                                                                       bool
	services                                                                            []NodeService
	shelleyVRFKey, shelleyKESKey, shelleyOperationalCertificate                         string
	shelleyKESAgentSocket, shelleyKESAgentMode                                          string
	shelleyKESAgentSignTimeout                                                          time.Duration
	shelleyKeyWatchInterval                                                             time.Duration
	shelleyKESAgentAddress, shelleyKESAgentClientCertFile, shelleyKESAgentClientKeyFile string
	shelleyKESAgentServerSPKISHA256                                                     string
	shelleyKESAgentCAFile                                                               string
	blockProducerPools                                                                  []BlockProducerPool
	shelleyKESAgentPlaintext                                                            bool
	shelleyKESAgentProfile                                                              string
	shelleyKESAgentShared                                                               bool
	shelleyKESAgentAddresses                                                            []string
	forgeSyncToleranceSlots, forgeStaleGapThresholdSlots                                uint64
	forgeUpstreamStalenessSlots, forgeAppliedTipStalenessSlots                          uint64
	forgeEndorserBlockStalenessSlots                                                    uint64
	forgeEBMaxTxRefs, forgeEBMaxBytes                                                   *uint64
	forgeEBSelectionReserve                                                             time.Duration
	validateForgedBlock                                                                 bool
	blockPipelineEnabled                                                                bool
	blockPipelineEnabledSet                                                             bool
	blockPipelineValidateEnabled                                                        bool
	ledgerPrefetchAheadEnabled                                                          bool
	ledgerUtxoCheckpointEpochs, ledgerUtxoCheckpointKeep                                int
	ledgerValidateAheadEnabled                                                          bool
	blockfetchLowWatermarkEnabled                                                       bool
	minPoolMargin                                                                       uint
	cip0203Enabled                                                                      bool
	pledgeLeverageEnabled                                                               bool
	pledgeLeverage                                                                      uint
	fullPotRewardsEnabled, unsafeFullPotRewardsOnStandardNetworks                       bool
	delegatorInactivityEnabled                                                          bool
	delegatorInactivity                                                                 uint64
	leiosPersistenceRetentionSlots                                                      uint64
	leiosVoteSigningKeyFile                                                             string
	midnight                                                                            MidnightConfig
	chainsyncMaxClients                                                                 int
	chainsyncStrategy                                                                   chainsync.HeaderSyncStrategy
	storageMode                                                                         StorageMode
	indexerMaxReadyLagBlocks                                                            uint64
	indexerWriterFactory                                                                IndexerWriterFactory
	cacheBlockLRUEntries, cacheHotUtxoEntries, cacheHotTxEntries                        int
	cacheHotTxMaxBytes                                                                  int64
}

// configPopulateNetworkMagic uses the named network (if specified) to determine the network magic value (if not specified)
func (n *Node) configPopulateNetworkMagic() error {
	if n.config.cfg.NetworkMagic == 0 && n.config.cfg.Network != "" {
		tmpNetwork, ok := ouroboros.NetworkByName(n.config.cfg.Network)
		if !ok {
			return fmt.Errorf("unknown network name: %s", n.config.cfg.Network)
		}
		n.config.cfg.NetworkMagic = tmpNetwork.NetworkMagic
		// Refresh the compat mirror fields from the now-resolved canonical
		// config. syncCompatFields ran at construction time, before the magic
		// was derived from the network name, leaving Config.networkMagic at 0.
		// The ouroboros handshake reads Config.networkMagic (see node.go), and
		// gouroboros refuses every connection whose configured magic is 0
		// ("invalid network magic value provided: 0"), so it must be synced
		// here after resolution or a network started by name never connects.
		n.config.syncCompatFields()
	}
	return nil
}

// configWrapPromRegistry wraps the prometheus registry with chain-instance and
// network labels so metrics from distinct instances never collapse together.
func (n *Node) configWrapPromRegistry() {
	if n.config.promRegistry == nil {
		return
	}
	if g, ok := n.config.promRegistry.(prometheus.Gatherer); ok {
		n.promGatherer = g
	}
	// Determine the network name: prefer the configured name, fall back to
	// reverse-lookup by network magic.
	networkName := n.config.cfg.Network
	if networkName == "" {
		if net, ok := ouroboros.NetworkByNetworkMagic(n.config.cfg.NetworkMagic); ok {
			networkName = net.String()
		} else {
			networkName = strconv.FormatUint(uint64(n.config.cfg.NetworkMagic), 10)
		}
	}
	if networkName == "" {
		return
	}
	chainName := n.config.chainInstanceName
	if chainName == "" {
		chainName = "cardano"
	}
	n.config.promRegistry = prometheus.WrapRegistererWith(
		prometheus.Labels{
			"chain":   chainName,
			"network": networkName,
		},
		n.config.promRegistry,
	)
}

// registerBuildInfo registers a dingo_build_info gauge with version and
// commit labels. The gauge is always set to 1; Grafana reads the labels.
func (n *Node) registerBuildInfo(r *promutil.Registration) {
	if n.config.promRegistry == nil {
		return
	}
	promutil.Register(r, prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "dingo_build_info",
			Help: "dingo build information",
		},
		[]string{"version", "commit", "goversion"},
	)).WithLabelValues(
		version.GetVersionString(),
		version.CommitHash,
		runtime.Version(),
	).Set(1)
}

// rtsMetricsUpdateInterval is how often the background updater refreshes
// the RTS-style gauges from runtime.MemStats. Chosen to stay comfortably
// under the default Prometheus scrape interval (15s) so consecutive
// scrapes always see a fresh sample, without paying ReadMemStats
// stop-the-world cost more often than necessary.
const rtsMetricsUpdateInterval = 10 * time.Second

// rtsMetrics holds Haskell-cardano-node-style RTS memory gauges backed
// by Go runtime.MemStats. Matching the Haskell naming lets existing
// cardano-node dashboards and alert rules work against Dingo without
// rewriting queries. The gauges are approximate mappings from Go heap
// statistics to Haskell RTS GC concepts.
type rtsMetrics struct {
	gcLiveBytes prometheus.Gauge
	gcHeapBytes prometheus.Gauge
	gcMajorNum  prometheus.Gauge
	gcMinorNum  prometheus.Gauge
}

// registerRTSMetrics creates the four RTS gauges on the node's Prometheus
// registry. Safe to call when promRegistry is nil — in that case it
// returns early and leaves n.rtsMetrics nil, matching the registerBuildInfo
// nil-guard pattern.
func (n *Node) registerRTSMetrics(r *promutil.Registration) {
	if n.config.promRegistry == nil {
		return
	}
	n.rtsMetrics = &rtsMetrics{
		gcLiveBytes: promutil.Register(
			r,
			prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "cardano_node_metrics_RTS_gcLiveBytes_int",
				Help: "live heap bytes currently in use (Go runtime.MemStats.HeapAlloc)",
			}),
		),
		gcHeapBytes: promutil.Register(
			r,
			prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "cardano_node_metrics_RTS_gcHeapBytes_int",
				Help: "heap memory bytes obtained from the OS (Go runtime.MemStats.HeapSys)",
			}),
		),
		gcMajorNum: promutil.Register(
			r,
			prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "cardano_node_metrics_RTS_gcMajorNum_int",
				Help: "count of forced GCs (Go runtime.MemStats.NumForcedGC)",
			}),
		),
		gcMinorNum: promutil.Register(
			r,
			prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "cardano_node_metrics_RTS_gcMinorNum_int",
				Help: "count of automatic GCs (Go runtime.MemStats.NumGC - NumForcedGC)",
			}),
		),
	}
}

// updateRTSMetrics writes the four gauge values from a runtime.MemStats
// snapshot. Kept as a pure function (no ReadMemStats call, no timer) so
// unit tests can drive it with crafted MemStats values. The Go runtime
// guarantees NumForcedGC <= NumGC, so the subtraction never underflows.
func updateRTSMetrics(m *rtsMetrics, stats *runtime.MemStats) {
	m.gcLiveBytes.Set(float64(stats.HeapAlloc))
	m.gcHeapBytes.Set(float64(stats.HeapSys))
	m.gcMajorNum.Set(float64(stats.NumForcedGC))
	m.gcMinorNum.Set(float64(stats.NumGC - stats.NumForcedGC))
}

// runRTSMetricsUpdater samples runtime.MemStats on a ticker and writes
// the values into the RTS gauges. Collection happens on this goroutine
// rather than at Prometheus scrape time so a scrape never pays the
// ReadMemStats stop-the-world cost. Exits when ctx is cancelled.
//
// The interval parameter is accepted explicitly so tests can drive the
// updater with a much shorter tick without changing production cadence;
// production callers pass rtsMetricsUpdateInterval.
func (n *Node) runRTSMetricsUpdater(
	ctx context.Context,
	interval time.Duration,
) {
	if n.rtsMetrics == nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Prime the gauges immediately so a scrape arriving before the
	// first tick returns real values instead of zero.
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	updateRTSMetrics(n.rtsMetrics, &stats)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runtime.ReadMemStats(&stats)
			updateRTSMetrics(n.rtsMetrics, &stats)
		}
	}
}

// isDevMode returns true if running in development mode
func (c *Config) isDevMode() bool {
	return c.cfg.RunMode == internalconfig.RunModeDev
}

// isMusashiNetwork reports whether the configured network is the experimental
// Musashi testnet (the IOG Leios prototype network), identified either by its
// network name or its network magic. The Musashi testnet hard-forks into the
// Dijkstra era, so a node syncing it must enable the Dijkstra era table
// regardless of the configured run mode. This lets `dingo -n musashi` follow
// the chain without also requiring `--run-mode leios`.
func (c *Config) isMusashiNetwork() bool {
	if c.cfg == nil {
		return false
	}
	return c.cfg.Network == ouroboros.NetworkCardanoMusashi.Name ||
		c.cfg.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic
}

// musashiPrototypeIdentity reports whether the configuration unambiguously
// identifies the Musashi prototype network. It gates prototype-only protocol
// behavior: the GetStakePoolState query and the Praos2 chain-dependent state.
//
// This is deliberately stricter than isMusashiNetwork, which treats either
// half of the identity (name or magic) as Musashi. Here a half-match that
// also names or addresses a standard network yields false, so a mainnet,
// preprod, preview or sancho node never answers in a layout its clients
// cannot decode. configValidate rejects such a configuration outright; the
// extra check covers an embedder that builds a Config directly and never
// validates it.
func (c *Config) musashiPrototypeIdentity() bool {
	if c.cfg == nil {
		return false
	}
	return internalconfig.MusashiPrototypeNetwork(
		c.cfg.Network,
		c.cfg.NetworkMagic,
	)
}

// leiosNetworkingUnconditional reports whether leios-notify and leios-fetch
// requests start on every connection, without waiting for the peer and the
// chain to show Leios. Prototype relays on Musashi may negotiate an older
// node-to-node version, and a leios run mode or Dijkstra start era opts in
// explicitly. Every other node follows the chain: see
// ouroboros.OuroborosConfig.LeiosFollowsChain.
func (c *Config) leiosNetworkingUnconditional() bool {
	if c.cfg == nil {
		return false
	}
	return c.isMusashiNetwork() ||
		c.cfg.RunMode == internalconfig.RunModeLeios ||
		c.cfg.StartEra.IsDijkstra()
}

// leiosForgingEnabled reports whether the forger produces endorser blocks.
// The required Dijkstra header format is independent of this runtime opt-in.
func (c *Config) leiosForgingEnabled() bool {
	if c.cfg == nil {
		return false
	}
	return c.isMusashiNetwork() ||
		c.cfg.RunMode == internalconfig.RunModeLeios
}

// experimentalDijkstraEnabled reports whether the Dijkstra ledger era is
// active. It is active on every network: a node that serves a chain carrying
// Dijkstra's hard fork, or a private network that schedules it, must know the
// era, and without a Dijkstra block or an enacted hard fork the era is never
// entered. Linear Leios is part of that era, so its runtime components run on
// every network too and stay idle until the chain carries Dijkstra blocks.
func (*Config) experimentalDijkstraEnabled() bool {
	return true
}

func (n *Node) configValidate() error {
	if _, err := version.HeaderProtocolMinor(n.config.cfg.CIP0203Enabled); err != nil {
		return err
	}
	if n.config.cfg.AdvertiseAddress != "" {
		if err := internalconfig.ValidateAdvertiseAddress(
			n.config.cfg.AdvertiseAddress,
		); err != nil {
			return fmt.Errorf("invalid advertise address: %w", err)
		}
	}
	// Default storageMode to "core" when unset, and validate.
	storageMode := StorageMode(n.config.cfg.StorageMode)
	if storageMode == "" {
		storageMode = StorageModeCore
		n.config.cfg.StorageMode = string(storageMode)
	}
	if !storageMode.Valid() {
		return fmt.Errorf(
			"invalid storage mode %q: must be %q or %q",
			storageMode,
			StorageModeCore,
			StorageModeAPI,
		)
	}
	if !n.config.cfg.StartEra.Valid() {
		return fmt.Errorf(
			"invalid start era %q: must be empty or %q",
			n.config.cfg.StartEra,
			internalconfig.StartEraDijkstra,
		)
	}
	// Without a catch-up factory node-managed Mithril never runs, so its
	// settings are not read.
	if n.config.cfg.Mithril.Enabled && n.config.mithrilCatchUp != nil {
		errs := n.config.cfg.Mithril.ValidateNodeManaged()
		if len(errs) > 0 {
			return errors.Join(errs...)
		}
		if n.config.historyExpiry.Enabled && n.config.hasIndexerDB {
			return errors.New(
				"node-managed Mithril with history expiry keeps only " +
					"recent blocks, and storage mode api replays every " +
					"block from genesis: disable history expiry, or use " +
					"storage mode core",
			)
		}
	}
	if len(n.config.cfg.BlockProducerPools) > 0 &&
		n.config.cfg.HasSinglePoolKeys() {
		return errors.New(
			"WithBlockProducerPools replaces WithShelleyVRFKey, " +
				"WithShelleyKESKey, WithShelleyOperationalCertificate, " +
				"WithShelleyKESAgentSocket, WithShelleyKESAgentMode, " +
				"WithShelleyKESAgentRemote, WithShelleyKESAgentCAFile, " +
				"WithShelleyKESAgentPlaintext and " +
				"WithShelleyKESAgentProfile and WithShelleyKESAgentShared; set them in each pool",
		)
	}
	// Bark's own key pair replaces the shared one only as a pair: a half
	// pair would otherwise leave Bark serving plaintext with no error.
	if (n.config.cfg.BarkTlsCertFilePath == "") !=
		(n.config.cfg.BarkTlsKeyFilePath == "") {
		return errors.New(
			"WithBarkTlsCertFilePath and WithBarkTlsKeyFilePath must be " +
				"set together (only one is set)",
		)
	}
	if n.config.cfg.ShelleyKESAgentShared && !sharedKESAgentUsesSignMode(
		n.config.cfg.ShelleyKESAgentMode,
		n.config.cfg.ShelleyKESAgentSocket,
		n.config.cfg.ShelleyKESAgentAddress,
		n.config.cfg.ShelleyKESAgentAddresses,
	) {
		return errors.New(
			"WithShelleyKESAgentShared requires a KES agent in sign mode",
		)
	}
	for i, pool := range n.config.cfg.BlockProducerPools {
		if pool.ShelleyKESAgentShared && !sharedKESAgentUsesSignMode(
			pool.ShelleyKESAgentMode,
			pool.ShelleyKESAgentSocket,
			pool.ShelleyKESAgentAddress,
			pool.ShelleyKESAgentAddresses,
		) {
			return fmt.Errorf(
				"WithShelleyKESAgentShared on blockProducerPools[%d] requires a KES agent in sign mode",
				i,
			)
		}
	}
	for name, v := range map[string]int{
		"barkEventBufferSize":              n.config.cfg.BarkEventBufferSize,
		"barkEventMaxSubscribers":          n.config.cfg.BarkEventMaxSubscribers,
		"barkEventMaxSubscribersPerClient": n.config.cfg.BarkEventMaxSubscribersPerClient,
		"barkMaxRequestBytes":              n.config.cfg.BarkMaxRequestBytes,
	} {
		if v < 0 {
			return fmt.Errorf("invalid %s %d: must not be negative", name, v)
		}
	}
	if errs := internalconfig.ValidateBarkEventSources(
		n.config.cfg.BarkEventSources,
	); len(errs) > 0 {
		return errors.Join(errs...)
	}
	if errs := internalconfig.ValidateLedgerUtxoStorageSizes(
		n.config.cfg.LedgerUtxoBlockCacheSize,
		n.config.cfg.LedgerUtxoMemTableSize,
	); len(errs) > 0 {
		return errors.Join(errs...)
	}
	if n.config.cfg.MinPoolMargin > 10_000 {
		return fmt.Errorf(
			"min pool margin (%d) must be in [0, 10000] basis points",
			n.config.cfg.MinPoolMargin,
		)
	}
	if n.config.cfg.PledgeLeverageEnabled &&
		(n.config.cfg.PledgeLeverage < 1 || n.config.cfg.PledgeLeverage > 10_000) {
		return fmt.Errorf(
			"pledge leverage (%d) must be in [1, 10000] when enabled",
			n.config.cfg.PledgeLeverage,
		)
	}
	// The network name selects the built-in configuration while network magic
	// selects peers during the handshake. Refuse a configuration that identifies
	// both Musashi and a different predefined network.
	if network, ok := internalconfig.MusashiNetworkIdentityConflict(
		n.config.cfg.Network,
		n.config.cfg.NetworkMagic,
	); ok {
		return fmt.Errorf(
			"network identity conflict: network %q with networkMagic %d "+
				"identifies both the %q network and the Musashi prototype "+
				"network (name %q, magic %d)",
			n.config.cfg.Network,
			n.config.cfg.NetworkMagic,
			network,
			ouroboros.NetworkCardanoMusashi.Name,
			ouroboros.NetworkCardanoMusashi.NetworkMagic,
		)
	}
	// Peer snapshot relays replace the configured bootstrap peers during
	// Genesis selection. Validate the snapshot as one contract before any of
	// its endpoints can suppress those known-good peers.
	if n.config.topologyConfig != nil &&
		n.config.topologyConfig.PeerSnapshot != nil {
		if err := n.config.topologyConfig.PeerSnapshot.Validate(
			n.config.cfg.NetworkMagic,
		); err != nil {
			return fmt.Errorf(
				"invalid peer snapshot: %w",
				err,
			)
		}
	}
	// The block-decode pipeline's vendored decode stage
	// (gouroboros/pipeline.DecodeStage) calls ledger.NewBlockFromCbor
	// directly and has no hook for dingo's Leios-extended-header Conway
	// fallback (database/models.DecodeConwayBlock), which the Musashi
	// prototype network's blocks require. Enabling the pipeline there would
	// not error loudly: a Leios-extended block would fail strict decode,
	// decodeReadChainBatch would log and return ok=false,
	// ledgerReadChainIterator would return (closing resultCh), and
	// ledgerProcessBlocksFromSource treats a closed result channel as a
	// clean, non-error exit -- so chain replay would silently and
	// permanently stall until a full process restart, with no diagnostic.
	// Refuse the combination outright rather than let an operator hit that.
	if n.config.cfg.BlockPipelineEnabled && n.config.isMusashiNetwork() {
		return errors.New(
			"block pipeline is not supported on the Musashi prototype " +
				"network: its decode stage does not apply dingo's " +
				"Leios-extended Conway header fallback, so a Leios-extended " +
				"block would fail to decode and silently stall chain replay; " +
				"disable --block-pipeline-enabled (blockPipelineEnabled) to " +
				"sync Musashi",
		)
	}
	if n.config.cfg.BlockPipelineValidateEnabled &&
		!n.config.cfg.BlockPipelineEnabled {
		return errors.New(
			"block-pipeline-validate-enabled (blockPipelineValidateEnabled) " +
				"requires block-pipeline-enabled (blockPipelineEnabled) to " +
				"also be set",
		)
	}
	if n.config.cfg.FullPotRewardsEnabled &&
		!n.config.cfg.UnsafeFullPotRewardsOnStandardNetworks {
		if network, ok := internalconfig.FullPotRewardsStandardNetwork(n.config.cfg.Network, n.config.cfg.NetworkMagic); ok {
			return fmt.Errorf(
				"full pot rewards are not permitted on standard network %q without unsafe full-pot rewards opt-in",
				network,
			)
		}
	}
	// In core mode, ignore API ports — they are only used in API mode.
	// This lets defaults stay non-zero without requiring core-mode users
	// to explicitly disable each one.
	if n.config.cfg.NetworkMagic == 0 {
		return fmt.Errorf(
			"invalid network magic value: %d",
			n.config.cfg.NetworkMagic,
		)
	}
	for _, group := range n.config.cfg.GenesisBootstrap.ControlGroups {
		if err := group.Validate(); err != nil {
			return fmt.Errorf("genesis control groups: %w", err)
		}
	}
	if len(n.config.listeners) == 0 {
		return errors.New("no listeners defined")
	}
	for _, listener := range n.config.listeners {
		if listener.Listener != nil {
			continue
		}
		if listener.ListenNetwork != "" && listener.ListenAddress != "" {
			continue
		}
		return errors.New(
			"listener must provide net.Listener or listen network/address values",
		)
	}
	if n.config.CardanoNodeConfig() != nil {
		shelleyGenesis := n.config.CardanoNodeConfig().ShelleyGenesis()
		if shelleyGenesis == nil {
			return errors.New("unable to get Shelley genesis information")
		}
		if n.config.cfg.NetworkMagic != shelleyGenesis.NetworkMagic {
			return fmt.Errorf(
				"network magic (%d) doesn't match value from Shelley genesis (%d)",
				n.config.cfg.NetworkMagic,
				shelleyGenesis.NetworkMagic,
			)
		}
		if byronGenesis := n.config.CardanoNodeConfig().ByronGenesis(); byronGenesis != nil {
			byronProtocolMagic := byronGenesis.ProtocolConsts.ProtocolMagic
			if byronProtocolMagic < 0 ||
				int64(byronProtocolMagic) > math.MaxUint32 {
				return fmt.Errorf(
					"byron genesis protocol magic %d is out of uint32 range",
					byronProtocolMagic,
				)
			}
			if n.config.cfg.NetworkMagic != uint32(
				byronProtocolMagic,
			) { // #nosec G115 -- range-checked above
				return fmt.Errorf(
					"network magic (%d) doesn't match value from Byron genesis (%d)",
					n.config.cfg.NetworkMagic,
					byronProtocolMagic,
				)
			}
		}
	}
	return nil
}

func sharedKESAgentUsesSignMode(
	mode, socket, address string,
	addresses []string,
) bool {
	hasRemote := address != "" || len(addresses) > 0
	if mode == "" {
		switch {
		case hasRemote:
			mode = "sign"
		case socket != "":
			mode = "serve-key"
		}
	}
	return mode == "sign" && (socket != "" || hasRemote)
}

// ConfigOptionFunc is a type that represents functions that modify the Connection config
type ConfigOptionFunc func(*Config)

// NewConfig creates a new dingo config with the specified options.
// This is primarily for programmatic use (library API).
func NewConfig(opts ...ConfigOptionFunc) Config {
	// Start with a default internal config
	c := Config{
		cfg: &internalconfig.Config{
			BindAddr:                 "0.0.0.0",
			StorageMode:              string(StorageModeCore),
			RunMode:                  internalconfig.RunModeServe,
			ValidateHistorical:       true,
			StrictUtxoValidation:     true,
			TracingServiceName:       "dingo",
			TracingSampleRatio:       1,
			TracingTransportCapacity: 65536,
			BarkMaxRequestBytes:      internalconfig.DefaultBarkMaxRequestBytes,
			// Fail closed: self-validate locally-forged blocks before
			// adoption and diffusion unless an operator explicitly opts
			// out. Mirrors internalconfig's own package-level default
			// (globalConfig, built by its unexported newDefaultConfig)
			// -- this literal is a separate default source, not backfilled
			// from that one, so it must be set here too.
			ValidateForgedBlock: true,
			Cache:               internalconfig.DefaultCacheConfig(),
			Chainsync:           internalconfig.DefaultChainsyncConfig(),
			GenesisBootstrap:    internalconfig.DefaultGenesisBootstrapConfig(),
			HistoryExpiry:       internalconfig.DefaultHistoryExpiryConfig(),
			KoiosParity:         internalconfig.DefaultKoiosParityConfig(),
			Logging:             internalconfig.DefaultLoggingConfig(),
			Midnight:            internalconfig.DefaultMidnightConfig(),
			Mithril:             internalconfig.DefaultMithrilConfig(),
			DMQ:                 internalconfig.DefaultDMQConfig(),
			CORSAllowedOrigins:  []string{"*"},

			// SQLite planner statistics stay current unless an operator
			// opts out; see internalconfig.Config.PlannerStatsRefreshEnabled.
			PlannerStatsRefreshEnabled: true,
			// Mirrors internalconfig's default: block apply overlaps input
			// reads and signature checks with earlier blocks of its chunk.
			LedgerPrefetchAheadEnabled: true,
			LedgerValidateAheadEnabled: true,
			LedgerUtxoCheckpointEpochs: 1,
			LedgerUtxoCheckpointKeep:   2,
			Plugins: internalconfig.PluginsConfig{
				Consensus: hostplugin.Selection{
					Provider: "praos",
					Config:   map[string]any{},
				},
				Storage: internalconfig.StoragePluginsConfig{
					Blob: hostplugin.Selection{
						Provider: "badger",
						Config:   map[string]any{},
					},
					Metadata: hostplugin.Selection{
						Provider: "sqlite",
						Config:   map[string]any{},
					},
				},
				Mempool: hostplugin.Selection{
					Provider: "default",
					Config: map[string]any{
						"capacity": int64(
							internalconfig.DefaultMempoolCapacityPraos,
						),
						"evictionWatermark":  internalconfig.DefaultEvictionWatermark,
						"rejectionWatermark": internalconfig.DefaultRejectionWatermark,
					},
				},
				API: internalconfig.APIPluginsConfig{
					Blockfrost: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(3000)},
					},
					// Port 0 leaves Kupo disabled unless an operator
					// configures one, matching internal/config's default.
					// The provider still has to be named here:
					// apiPluginSelection rejects an empty Provider, and it
					// runs before the port gate that makes the API optional.
					Kupo: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(0)},
					},
					Mesh: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(8080)},
					},
					Utxorpc: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(9090)},
					},
					Mcp: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(0)},
					},
					Ogmios: hostplugin.Selection{
						Provider: "builtin",
						Config:   map[string]any{"port": uint(0)},
					},
				},
			},
		},
		// Default logger will throw away logs
		// We do this so we don't have to add guards around every log operation
		logger:              slog.New(slog.NewJSONHandler(io.Discard, nil)),
		chainInstanceName:   "cardano",
		processTracingOwner: true,
		tracingSampleRatio:  1,
	}
	// Apply options
	for _, opt := range opts {
		opt(&c)
	}
	if !c.blockPipelineEnabledSet {
		c.cfg.BlockPipelineEnabled = internalconfig.BlockPipelineEnabledByDefault(
			c.cfg,
		)
	}
	c.syncCompatFields()
	return c
}

func (c *Config) syncCompatFields() {
	// A collector endpoint turns tracing on. The tracing flag alone still
	// enables it with the OTEL_EXPORTER_OTLP_* destination.
	if c.tracingEndpoint != "" || c.tracingComplete {
		c.tracing = true
	}
	c.cfg.ApplyRunModeOverrides(c.cfg.RunMode)
	c.dataDir, c.bindAddr = c.cfg.DatabasePath, c.cfg.BindAddr
	c.network, c.networkMagic = c.cfg.Network, c.cfg.NetworkMagic
	c.tlsCertFilePath, c.tlsKeyFilePath = c.cfg.TlsCertFilePath, c.cfg.TlsKeyFilePath
	c.apiConfig = c.cfg.API
	c.barkBaseUrl, c.barkPort, c.barkBlockDownloadHosts = c.cfg.BarkBaseUrl, c.cfg.BarkPort, c.cfg.BarkBlockDownloadHosts
	// WithOutboundSourcePort stores the port in cfg.RelayPort; the
	// connection manager reads this mirror (newConnectionManager).
	c.outboundSourcePort = c.cfg.RelayPort
	c.barkBlockDownloadAllowPrivateAddresses = c.cfg.BarkBlockDownloadAllowPrivateAddresses
	c.barkHost = c.cfg.BarkHost
	c.barkClientCAFilePath = c.cfg.BarkClientCAFilePath
	c.barkTlsCertFilePath = c.cfg.BarkTlsCertFilePath
	c.barkTlsKeyFilePath = c.cfg.BarkTlsKeyFilePath
	c.barkArchiveMaxConcurrentFetches = c.cfg.BarkArchiveMaxConcurrentFetches
	c.barkArchiveLookupsPerSecond = c.cfg.BarkArchiveLookupsPerSecond
	c.barkArchiveCallerLookupsPerSecond = c.cfg.BarkArchiveCallerLookupsPerSecond
	c.barkOperatorCertificateFingerprints = slices.Clone(
		c.cfg.BarkOperatorCertificateFingerprints,
	)
	c.barkLifecycleEnabled = c.cfg.BarkLifecycleEnabled
	c.barkLifecycleOperatorCertificateFingerprints = slices.Clone(
		c.cfg.BarkLifecycleOperatorCertificateFingerprints,
	)
	c.barkOperatorClientCommonNames = slices.Clone(
		c.cfg.BarkOperatorClientCommonNames,
	)
	c.barkLifecycleOperatorClientCommonNames = slices.Clone(
		c.cfg.BarkLifecycleOperatorClientCommonNames,
	)
	c.barkEventPublishOperatorCertificateFingerprints = slices.Clone(
		c.cfg.BarkEventPublishOperatorCertificateFingerprints,
	)
	c.barkEventPublishOperatorClientCommonNames = slices.Clone(
		c.cfg.BarkEventPublishOperatorClientCommonNames,
	)
	c.databaseLifecycle = c.cfg.DatabaseLifecycle
	c.corsAllowedOrigins, c.intersectTip = c.cfg.CORSAllowedOrigins, c.cfg.IntersectTip
	c.peerSharing = c.cfg.PeerSharing != nil && *c.cfg.PeerSharing
	c.advertiseAddress = c.cfg.AdvertiseAddress
	c.validateHistorical, c.strictUtxoValidation = c.cfg.ValidateHistorical, c.cfg.StrictUtxoValidation
	// storageMode is the ledger's own store's mode, which is core when the
	// IndexerDB holds the API rows.
	c.hasIndexerDB = c.cfg.HasIndexerDB()
	c.runMode, c.startEra, c.storageMode = string(
		c.cfg.RunMode,
	), c.cfg.StartEra, StorageMode(
		c.cfg.ConsensusStorageMode(),
	)
	// Leios run mode and the Musashi testnet (which enables Leios networking
	// without changing the run mode) both default to the larger mempool.
	if !c.mempoolCapacitySet &&
		(c.runMode == string(internalconfig.RunModeLeios) ||
			c.isMusashiNetwork()) &&
		pluginInt64(
			c.cfg.Plugins.Mempool.Config["capacity"],
		) == internalconfig.DefaultMempoolCapacityPraos {
		c.cfg.Plugins.Mempool.Config["capacity"] = int64(
			internalconfig.DefaultMempoolCapacityLeios,
		)
		c.mempoolCapacityLeiosDefault = true
	}
	c.historyExpiry = HistoryExpiryConfig{
		Enabled:   c.cfg.HistoryExpiry.Enabled,
		Frequency: c.cfg.HistoryExpiry.Frequency,
	}
	c.immutableDB = ImmutableDBConfig{
		PromoteBatch:     c.cfg.ImmutableDB.PromoteBatch,
		PromoteFrequency: c.cfg.ImmutableDB.PromoteFrequency,
	}
	// c.cfg.KoiosParity.Accounts is already a fully-resolved bool by this
	// point (defaulted by WithKoiosParity or internal/config's LoadConfig),
	// so the mirror always carries a non-nil pointer.
	koiosParityAccounts := c.cfg.KoiosParity.Accounts
	c.koiosParity = KoiosParityConfig{
		Enabled:               c.cfg.KoiosParity.Enabled,
		Network:               c.cfg.KoiosParity.Network,
		CachePath:             c.cfg.KoiosParity.CachePath,
		APIKey:                c.cfg.KoiosParity.APIKey,
		BaseURL:               c.cfg.KoiosParity.BaseURL,
		AllowInsecureHTTP:     c.cfg.KoiosParity.AllowInsecureHTTP,
		AllowPrivateAddresses: c.cfg.KoiosParity.AllowPrivateAddresses,
		Strict:                c.cfg.KoiosParity.Strict,
		UnavailableRetryLimit: c.cfg.KoiosParity.UnavailableRetryLimit,
		GraceHours:            c.cfg.KoiosParity.GraceHours,
		Accounts:              &koiosParityAccounts,
		AccountChunkSize:      c.cfg.KoiosParity.AccountChunkSize,
		AccountChunkMaxBytes:  c.cfg.KoiosParity.AccountChunkMaxBytes,
	}
	// The token registry syncer reads this runtime mirror, so YAML, env, and
	// CLI values -- which only ever land on c.cfg -- have to be carried
	// across here. HTTPClient is runtime-only and has no internal-config
	// counterpart, so it is preserved rather than overwritten:
	// syncCompatFields runs after WithTokenRegistryConfig has applied.
	c.tokenRegistry = TokenRegistryConfig{
		HTTPClient:            c.tokenRegistry.HTTPClient,
		SourceURL:             c.cfg.TokenRegistry.SourceURL,
		ManifestURL:           c.cfg.TokenRegistry.ManifestURL,
		TrustedManifestKey:    c.cfg.TokenRegistry.TrustedManifestKey,
		UserAgent:             c.cfg.TokenRegistry.UserAgent,
		Headers:               c.cfg.TokenRegistry.HeaderSecrets,
		Interval:              c.cfg.TokenRegistry.Interval,
		RequestTimeout:        c.cfg.TokenRegistry.RequestTimeout,
		MaxBytes:              c.cfg.TokenRegistry.MaxBytes,
		MaxDecompressedBytes:  c.cfg.TokenRegistry.MaxDecompressedBytes,
		MaxEntryBytes:         c.cfg.TokenRegistry.MaxEntryBytes,
		MaxArchiveEntries:     c.cfg.TokenRegistry.MaxArchiveEntries,
		MaxAcceptedEntries:    c.cfg.TokenRegistry.MaxAcceptedEntries,
		MaxBatchBytes:         c.cfg.TokenRegistry.MaxBatchBytes,
		Enabled:               c.cfg.TokenRegistry.Enabled,
		StoreLogos:            c.cfg.TokenRegistry.StoreLogos,
		AllowPrivateAddresses: c.cfg.TokenRegistry.AllowPrivateAddresses,
		AllowRollback:         c.cfg.TokenRegistry.AllowRollback,
	}
	c.midnight = MidnightConfig{
		Enabled:                     c.cfg.Midnight.Enabled,
		ServerEnabled:               c.cfg.Midnight.ServerEnabled,
		ReflectionEnabled:           c.cfg.Midnight.ReflectionEnabled,
		Port:                        c.cfg.Midnight.Port,
		Host:                        c.cfg.Midnight.Host,
		CNightPolicyID:              c.cfg.Midnight.CNightPolicyID,
		CNightAssetName:             c.cfg.Midnight.CNightAssetName,
		MappingValidatorAddress:     c.cfg.Midnight.MappingValidatorAddress,
		AuthTokenPolicyID:           c.cfg.Midnight.AuthTokenPolicyID,
		AuthTokenAssetName:          c.cfg.Midnight.AuthTokenAssetName,
		CommitteeCandidateAddress:   c.cfg.Midnight.CommitteeCandidateAddress,
		TechnicalCommitteeAddress:   c.cfg.Midnight.TechnicalCommitteeAddress,
		TechnicalCommitteePolicyID:  c.cfg.Midnight.TechnicalCommitteePolicyID,
		CouncilAddress:              c.cfg.Midnight.CouncilAddress,
		CouncilPolicyID:             c.cfg.Midnight.CouncilPolicyID,
		PermissionedCandidatePolicy: c.cfg.Midnight.PermissionedCandidatePolicy,
	}
	c.shutdownTimeout, c.chainsyncMaxClients = 0, c.cfg.Chainsync.MaxClients
	if c.cfg.ShutdownTimeout != "" {
		c.shutdownTimeout, _ = time.ParseDuration(c.cfg.ShutdownTimeout)
	}
	c.chainsyncStallTimeout = c.ChainsyncStallTimeoutDuration()
	c.chainsyncStrategy, _ = chainsync.ParseHeaderSyncStrategy(
		c.cfg.Chainsync.Strategy,
	)
	c.DatabaseWorkerPoolConfig = ledger.DatabaseWorkerPoolConfig{
		WorkerPoolSize: c.cfg.DatabaseWorkers,
		TaskQueueSize:  c.cfg.DatabaseQueueSize,
	}
	c.targetNumberOfKnownPeers, c.targetNumberOfEstablishedPeers, c.targetNumberOfActivePeers = c.cfg.TargetNumberOfKnownPeers, c.cfg.TargetNumberOfEstablishedPeers, c.cfg.TargetNumberOfActivePeers
	c.targetNumberOfRootPeers = c.cfg.TargetNumberOfRootPeers
	c.activePeersTopologyQuota, c.activePeersGossipQuota, c.activePeersLedgerQuota = c.cfg.ActivePeersTopologyQuota, c.cfg.ActivePeersGossipQuota, c.cfg.ActivePeersLedgerQuota
	c.minHotPeers, c.reconcileInterval, c.inactivityTimeout = c.cfg.MinHotPeers, c.cfg.ReconcileInterval, c.cfg.InactivityTimeout
	c.inboundWarmTarget, c.inboundHotQuota, c.inboundMinTenure = c.cfg.InboundWarmTarget, c.cfg.InboundHotQuota, c.cfg.InboundMinTenure
	c.inboundHotScoreThreshold, c.inboundPruneAfter, c.inboundDuplexOnlyForHot, c.inboundCooldown = c.cfg.InboundHotScoreThreshold, c.cfg.InboundPruneAfter, c.cfg.InboundDuplexOnlyForHot, c.cfg.InboundCooldown
	c.maxConnectionsPerIP, c.maxInboundConns = c.cfg.MaxConnectionsPerIP, c.cfg.MaxInboundConns
	c.maxNtCConns, c.maxNtCConnectionsPerIP = c.cfg.MaxNtCConns, c.cfg.MaxNtCConnectionsPerIP
	c.txSubmissionMaxPerSecond = internalconfig.DefaultTxSubmissionMaxPerSecond
	if c.cfg.TxSubmissionMaxPerSecond != nil {
		c.txSubmissionMaxPerSecond = *c.cfg.TxSubmissionMaxPerSecond
	}
	c.maxTrustedLocalNtCConns = c.cfg.MaxTrustedLocalNtCConns
	c.trustedNtCIdleTimeout = c.cfg.TrustedNtCIdleTimeout
	c.genesisBootstrap, c.genesisWindowSlots, c.genesisCorroborationPeers = c.cfg.GenesisBootstrap.Enabled, c.cfg.GenesisBootstrap.WindowSlots, c.cfg.GenesisBootstrap.CorroborationPeers
	c.genesisChainSyncJumping = c.cfg.GenesisBootstrap.ChainSyncJumping
	c.blockProducer, c.shelleyVRFKey, c.shelleyKESKey, c.shelleyOperationalCertificate = c.cfg.BlockProducer, c.cfg.ShelleyVRFKey, c.cfg.ShelleyKESKey, c.cfg.ShelleyOperationalCertificate
	c.shelleyKESAgentSocket, c.shelleyKESAgentMode, c.shelleyKESAgentSignTimeout = c.cfg.ShelleyKESAgentSocket, c.cfg.ShelleyKESAgentMode, c.cfg.ShelleyKESAgentSignTimeout
	c.shelleyKESAgentAddress, c.shelleyKESAgentClientCertFile, c.shelleyKESAgentClientKeyFile = c.cfg.ShelleyKESAgentAddress, c.cfg.ShelleyKESAgentClientCertFile, c.cfg.ShelleyKESAgentClientKeyFile
	c.shelleyKESAgentServerSPKISHA256 = c.cfg.ShelleyKESAgentServerSPKISHA256
	c.shelleyKESAgentCAFile = c.cfg.ShelleyKESAgentCAFile
	c.shelleyKeyWatchInterval = c.cfg.ShelleyKeyWatchInterval
	c.blockProducerPools = slices.Clone(c.cfg.BlockProducerPools)
	c.shelleyKESAgentPlaintext = c.cfg.ShelleyKESAgentPlaintext
	c.shelleyKESAgentProfile = c.cfg.ShelleyKESAgentProfile
	c.shelleyKESAgentShared = c.cfg.ShelleyKESAgentShared
	c.shelleyKESAgentAddresses = slices.Clone(c.cfg.ShelleyKESAgentAddresses)
	c.forgeSyncToleranceSlots, c.forgeStaleGapThresholdSlots, c.validateForgedBlock = c.cfg.ForgeSyncToleranceSlots, c.cfg.ForgeStaleGapThresholdSlots, c.cfg.ValidateForgedBlock
	c.forgeUpstreamStalenessSlots, c.forgeAppliedTipStalenessSlots = c.cfg.ForgeUpstreamStalenessSlots, c.cfg.ForgeAppliedTipStalenessSlots
	c.forgeEndorserBlockStalenessSlots = c.cfg.ForgeEndorserBlockStalenessSlots
	c.forgeEBMaxTxRefs, c.forgeEBMaxBytes = c.cfg.ForgeEBMaxTxRefs, c.cfg.ForgeEBMaxBytes
	c.forgeEBSelectionReserve = c.cfg.ForgeEBSelectionReserve
	c.blockPipelineEnabled = c.cfg.BlockPipelineEnabled
	c.blockPipelineValidateEnabled = c.cfg.BlockPipelineValidateEnabled
	c.ledgerPrefetchAheadEnabled = c.cfg.LedgerPrefetchAheadEnabled
	c.ledgerUtxoCheckpointEpochs = c.cfg.LedgerUtxoCheckpointEpochs
	c.ledgerUtxoCheckpointKeep = c.cfg.LedgerUtxoCheckpointKeep
	c.ledgerValidateAheadEnabled = c.cfg.LedgerValidateAheadEnabled
	c.blockfetchLowWatermarkEnabled = c.cfg.BlockfetchLowWatermarkEnabled
	c.cip0203Enabled = c.cfg.CIP0203Enabled
	c.minPoolMargin, c.pledgeLeverageEnabled, c.pledgeLeverage = c.cfg.MinPoolMargin, c.cfg.PledgeLeverageEnabled, c.cfg.PledgeLeverage
	c.fullPotRewardsEnabled, c.unsafeFullPotRewardsOnStandardNetworks = c.cfg.FullPotRewardsEnabled, c.cfg.UnsafeFullPotRewardsOnStandardNetworks
	c.delegatorInactivityEnabled, c.delegatorInactivity = c.cfg.DelegatorInactivityEnabled, c.cfg.DelegatorInactivity
	c.leiosPersistenceRetentionSlots = c.cfg.LeiosPersistenceRetentionSlots
	c.leiosVoteSigningKeyFile = c.cfg.LeiosVoteSigningKeyFile
	c.cacheBlockLRUEntries, c.cacheHotUtxoEntries, c.cacheHotTxEntries, c.cacheHotTxMaxBytes = c.cfg.Cache.BlockLRUEntries, c.cfg.Cache.HotUtxoEntries, c.cfg.Cache.HotTxEntries, c.cfg.Cache.HotTxMaxBytes
	c.pluginSelections = map[hostplugin.Capability]hostplugin.Selection{
		hostplugin.CapabilityStorageBlob: c.cfg.Plugins.Storage.Blob, hostplugin.CapabilityStorageMetadata: c.cfg.Plugins.Storage.Metadata,
		hostplugin.CapabilityStorageImmutable: c.cfg.Plugins.Storage.Immutable,
		hostplugin.CapabilityConsensus:        c.cfg.Plugins.Consensus,
		hostplugin.CapabilityMempool:          c.cfg.Plugins.Mempool, hostplugin.CapabilityAPIBlockfrost: c.cfg.Plugins.API.Blockfrost,
		hostplugin.CapabilityAPIKupo: c.cfg.Plugins.API.Kupo,
		hostplugin.CapabilityAPIMesh: c.cfg.Plugins.API.Mesh, hostplugin.CapabilityAPIUtxorpc: c.cfg.Plugins.API.Utxorpc,
		hostplugin.CapabilityAPIMcp:    c.cfg.Plugins.API.Mcp,
		hostplugin.CapabilityAPIOgmios: c.cfg.Plugins.API.Ogmios,
	}
	backup := c.cfg.Plugins.Storage.Backup
	if backup.Provider != "" || len(backup.Config) > 0 {
		c.pluginSelections[hostplugin.CapabilityStorageBackup] = backup
	}
}

// pluginSelection returns the selection for capability. Built-in capabilities
// are found by exact contract; any other capability is found by name, because
// a configured selection carries no contract version.
func (c *Config) pluginSelection(
	capability hostplugin.Capability,
) (hostplugin.Selection, bool) {
	if selection, ok := c.pluginSelections[capability]; ok {
		return selection, true
	}
	if c.cfg == nil {
		return hostplugin.Selection{}, false
	}
	selection, ok := c.cfg.Plugins.Extra[capability.Name()]
	return selection, ok
}

// WithPluginSelection sets the selection for capability. Built-in
// capabilities replace their configuration fields. Any other well-formed
// capability is stored by name for a host that declares it. The selection
// is keyed by name, so the contract version in capability does not matter.
// A malformed capability makes New fail.
func WithPluginSelection(
	capability hostplugin.Capability,
	selection hostplugin.Selection,
) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		// Name() routes by name alone, so a malformed capability such as
		// "mempool/v01" must be stopped before it reaches a built-in field.
		if !capability.Valid() {
			c.malformedPluginSelections = append(
				c.malformedPluginSelections,
				capability,
			)
			return
		}
		name := capability.Name()
		if name == hostplugin.CapabilityMempool.Name() {
			// The selection replaces the whole mempool config, so its
			// capacity is explicit exactly when the caller supplied one.
			_, c.mempoolCapacitySet = selection.Config["capacity"]
			if c.mempoolCapacitySet {
				c.mempoolCapacityLeiosDefault = false
			}
		}
		selection.Config = clonePluginConfig(selection.Config)
		// The clone keeps the caller's map unchanged. A built-in selection
		// without a capacity takes the Praos default, which syncCompatFields
		// raises to the Leios default where that applies; without it the
		// pool would run with no capacity at all.
		if name == hostplugin.CapabilityMempool.Name() &&
			!c.mempoolCapacitySet &&
			(selection.Provider == "default" || selection.Provider == "fifo" || selection.Provider == "dag") {
			selection.Config["capacity"] = int64(
				internalconfig.DefaultMempoolCapacityPraos,
			)
		}
		switch name {
		case hostplugin.CapabilityStorageBlob.Name():
			c.cfg.Plugins.Storage.Blob = selection
		case hostplugin.CapabilityStorageMetadata.Name():
			c.cfg.Plugins.Storage.Metadata = selection
		case hostplugin.CapabilityStorageBackup.Name():
			c.cfg.Plugins.Storage.Backup = selection
		case hostplugin.CapabilityStorageImmutable.Name():
			c.cfg.Plugins.Storage.Immutable = selection
		case hostplugin.CapabilityConsensus.Name():
			c.cfg.Plugins.Consensus = selection
		case hostplugin.CapabilityMempool.Name():
			c.cfg.Plugins.Mempool = selection
		case hostplugin.CapabilityAPIBlockfrost.Name():
			c.cfg.Plugins.API.Blockfrost = selection
		case hostplugin.CapabilityAPIKupo.Name():
			c.cfg.Plugins.API.Kupo = selection
		case hostplugin.CapabilityAPIMesh.Name():
			c.cfg.Plugins.API.Mesh = selection
		case hostplugin.CapabilityAPIUtxorpc.Name():
			c.cfg.Plugins.API.Utxorpc = selection
		case hostplugin.CapabilityAPIMcp.Name():
			c.cfg.Plugins.API.Mcp = selection
		case hostplugin.CapabilityAPIOgmios.Name():
			c.cfg.Plugins.API.Ogmios = selection
		default:
			if c.cfg.Plugins.Extra == nil {
				c.cfg.Plugins.Extra = make(
					map[string]hostplugin.Selection,
				)
			}
			c.cfg.Plugins.Extra[name] = selection
		}
	}
}

// WithPluginStore sets where installed plugins live, which lock pins them,
// which signers an install trusts, and whether development plugins may run.
// The node checks every plugin selection against it before starting anything.
func WithPluginStore(store internalconfig.PluginStoreConfig) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.PluginStore = store
	}
}

func clonePluginConfig(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch x := v.(type) {
		case map[string]any:
			out[k] = clonePluginConfig(x)
		case []any:
			y := make([]any, len(x))
			copy(y, x)
			out[k] = y
		default:
			out[k] = v
		}
	}
	return out
}

// WithGenesisControlGroups sets the trusted relay operator groups that form the
// exclusive Genesis witness set. Dingo supplies no network defaults, so nil and
// an empty slice both leave witness identities to the ledger, a peer snapshot,
// or the connection address. The option copies its input.
func WithGenesisControlGroups(
	groups []topology.PeerControlGroup,
) ConfigOptionFunc {
	owned := topology.ClonePeerControlGroups(groups)
	return func(c *Config) {
		c.cfg.GenesisBootstrap.ControlGroups = topology.ClonePeerControlGroups(
			owned,
		)
	}
}

func WithGenesisCorroborationPeers(peers int) ConfigOptionFunc {
	return func(c *Config) { c.cfg.GenesisBootstrap.CorroborationPeers = peers }
}

// WithGenesisChainSyncJumping turns ChainSync Jumping on or off for Genesis
// selection.
func WithGenesisChainSyncJumping(enabled bool) ConfigOptionFunc {
	return func(c *Config) { c.cfg.GenesisBootstrap.ChainSyncJumping = enabled }
}

// WithGenesisLimitOnPatience configures the Genesis Limit on Patience for
// ChainSync peers. capacity is the per-peer bucket size in tokens and rate
// the leak in tokens per second; zero selects the chainsync package default.
func WithGenesisLimitOnPatience(
	enabled bool,
	capacity uint64,
	rate uint64,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.GenesisBootstrap.LimitOnPatienceEnabled = enabled
		c.cfg.GenesisBootstrap.LimitOnPatienceCapacity = capacity
		c.cfg.GenesisBootstrap.LimitOnPatienceRate = rate
	}
}

// WithCIP0203 enables build-version signalling in forged block headers.
func WithCIP0203(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.CIP0203Enabled = enabled
		c.cip0203Enabled = enabled
	}
}

func WithMinPoolMargin(v uint) ConfigOptionFunc {
	return func(c *Config) { c.cfg.MinPoolMargin, c.minPoolMargin = v, v }
}

func WithPledgeLeverage(enabled bool, v uint) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.PledgeLeverageEnabled, c.cfg.PledgeLeverage = enabled, v
		c.pledgeLeverageEnabled, c.pledgeLeverage = enabled, v
	}
}

func WithFullPotRewards(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.FullPotRewardsEnabled = enabled
		c.fullPotRewardsEnabled = enabled
	}
}

func WithUnsafeFullPotRewardsOnStandardNetworks(enabled bool) ConfigOptionFunc {
	return func(c *Config) { c.cfg.UnsafeFullPotRewardsOnStandardNetworks = enabled }
}

func WithDelegatorInactivity(enabled bool, epochs uint64) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.DelegatorInactivityEnabled = enabled
		c.cfg.DelegatorInactivity = epochs
		c.delegatorInactivityEnabled, c.delegatorInactivity = enabled, epochs
	}
}

// NewConfigFromInternal creates a Config from an already-loaded internal
// configuration, along with runtime-only dependencies (logger, cardano
// config, topology). This is the main path for the dingo CLI and node
// startup, eliminating manual field-by-field mapping.
func NewConfigFromInternal(
	cfg *internalconfig.Config,
	logger *slog.Logger,
	cardanoCfg *cardano.CardanoNodeConfig,
	topoCfg *topology.TopologyConfig,
	promRegistry prometheus.Registerer,
) (Config, error) {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	// If caller did not provide an internal config, seed defaults so accessors
	// and consumers never hit a nil pointer. This mirrors NewConfig's default
	// internal configuration.
	if cfg == nil {
		tmp := NewConfig()
		cfg = tmp.cfg
	}
	// Parse chainsync stall timeout for runtime use. Fail-fast on invalid config.
	var chainsyncDur time.Duration
	if cfg.Chainsync.StallTimeout != "" {
		d, err := time.ParseDuration(cfg.Chainsync.StallTimeout)
		if err != nil {
			return Config{}, fmt.Errorf(
				"invalid chainsync stall timeout: %w",
				err,
			)
		}
		chainsyncDur = d
	} else {
		chainsyncDur = 2 * time.Minute
	}
	c := Config{
		cfg:                   cfg,
		logger:                logger,
		chainInstanceName:     "cardano",
		processTracingOwner:   true,
		cardanoNodeConfig:     cardanoCfg,
		topologyConfig:        topoCfg,
		promRegistry:          promRegistry,
		chainsyncStallTimeout: chainsyncDur,
		tracing:               cfg.Tracing,
		tracingStdout:         cfg.TracingStdout,
		tracingComplete:       cfg.TracingComplete,
		tracingEndpoint:       cfg.TracingEndpoint,
		tracingServiceName:    cfg.TracingServiceName,
		tracingSampleRatio:    cfg.TracingSampleRatio,

		tracingAlwaysSamplePools: cfg.TracingAlwaysSamplePools,

		// The loaded config already resolved the capacity default from its
		// run mode and network.
		mempoolCapacitySet: true,
		// Only the default ApplyDefaults chose follows the committee's
		// quorum; a configured capacity is fixed.
		mempoolCapacityLeiosDefault: cfg.MempoolCapacityDefaulted(),
	}
	c.syncCompatFields()
	return c, nil
}

// WithCardanoNodeConfig specifies the CardanoNodeConfig object to use. This is mostly used for loading genesis config files
// referenced by the dingo config
func WithCardanoNodeConfig(
	cardanoNodeConfig *cardano.CardanoNodeConfig,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cardanoNodeConfig = cardanoNodeConfig
	}
}

// WithBindAddr specifies the IP address used by relay and public Blockfrost,
// Kupo, Mesh, and UTxO RPC listeners. The default is 0.0.0.0.
func WithBindAddr(addr string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BindAddr = addr
	}
}

// WithDatabasePath specifies the persistent data directory to use. The default is to store everything in memory
func WithDatabasePath(dataDir string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.DatabasePath = dataDir
	}
}

// WithIntersectPoints specifies intersect point(s) for the initial chainsync. The default is to start at chain genesis
func WithIntersectPoints(points []ocommon.Point) ConfigOptionFunc {
	return func(c *Config) {
		c.intersectPoints = points
	}
}

// WithIntersectTip specifies whether to start the initial chainsync at the current tip. The default is to start at chain genesis
func WithIntersectTip(intersectTip bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.IntersectTip = intersectTip
	}
}

// WithLogger specifies the logger to use. This defaults to discarding log output
func WithLogger(logger *slog.Logger) ConfigOptionFunc {
	return func(c *Config) {
		c.logger = logger
	}
}

// WithChainInstanceName sets this node instance's name.
// The name identifies logs, metrics, and host lifecycle state; it does not
// change the plugin SDK chain implementation ID.
func WithChainInstanceName(name string) ConfigOptionFunc {
	return func(c *Config) {
		if name != "" {
			c.chainInstanceName = name
		}
	}
}

// WithMetricExportEnabled controls whether this node creates the process's
// OTLP metric exporter. A multi-node process enables it on exactly one
// instance because every instance shares the same Prometheus gatherer.
func WithMetricExportEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.metricExportDisabled = !enabled
	}
}

// WithMetricExportNetworkAttributes controls whether process metric exports
// identify one Cardano network in their OpenTelemetry resource. Multi-node
// exports disable these attributes because each series already carries its
// own network label.
func WithMetricExportNetworkAttributes(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.metricExportNetworkDisabled = !enabled
	}
}

// WithProcessTracing coordinates tracing across every node in one process.
// The owner installs the process provider; all nodes contribute their native
// transport observations to its finalization.
func WithProcessTracing(
	process *ProcessTracing,
	owner bool,
) ConfigOptionFunc {
	return func(c *Config) {
		c.processTracing = process
		c.processTracingOwner = owner
	}
}

// WithTracingResourceNetworkAttributes controls whether the process tracer's
// OpenTelemetry resource identifies one Cardano network.
func WithTracingResourceNetworkAttributes(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingResourceNetworkDisabled = !enabled
	}
}

// WithListeners specifies the listener config(s) to use
func WithListeners(listeners ...ListenerConfig) ConfigOptionFunc {
	return func(c *Config) {
		c.listeners = append(c.listeners, listeners...)
	}
}

// WithNetwork specifies the named network to operate on. This will automatically set the appropriate network magic value
func WithNetwork(network string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Network = network
	}
}

// WithNetworkMagic specifies the network magic value to use. This will override any named network specified
func WithNetworkMagic(networkMagic uint32) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.NetworkMagic = networkMagic
	}
}

// WithOutboundSourcePort specifies the source port to use for outbound connections. This defaults to dynamic source ports
func WithOutboundSourcePort(port uint) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.RelayPort = port
	}
}

// WithUtxorpcTlsCertFilePath specifies the path to the TLS certificate for the gRPC API listener. This defaults to empty
func WithUtxorpcTlsCertFilePath(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.TlsCertFilePath = path
	}
}

// WithUtxorpcTlsKeyFilePath specifies the path to the TLS key for the gRPC API listener. This defaults to empty
func WithUtxorpcTlsKeyFilePath(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.TlsKeyFilePath = path
	}
}

// WithAPIConfig sets the shared api.tls policy applied to every
// selected plugins.api.* provider (Blockfrost, Kupo, Mesh, UTxORPC) unless
// that provider's own plugins.api.<name>.config.tls overrides a field.
// See internal/apiconfig and ARCHITECTURE.md's "API security" section.
func WithAPIConfig(cfg internalconfig.APIConfig) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.API = cfg
	}
}

// WithPeerSharing specifies whether to enable peer sharing. This is disabled by default
func WithPeerSharing(peerSharing bool) ConfigOptionFunc {
	return func(c *Config) {
		ps := peerSharing
		c.cfg.PeerSharing = &ps
	}
}

// WithAdvertiseAddress sets the public "IP:port" shared with peers as this
// node's own address in PeerSharing replies. Empty advertises nothing.
func WithAdvertiseAddress(addr string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.AdvertiseAddress = addr
	}
}

// WithPrometheusRegistry specifies a prometheus.Registerer instance to add metrics to. In most cases, prometheus.DefaultRegistry would be
// a good choice to get metrics working
func WithPrometheusRegistry(registry prometheus.Registerer) ConfigOptionFunc {
	return func(c *Config) {
		c.promRegistry = registry
	}
}

// WithTopologyConfig specifies a topology.TopologyConfig to use for outbound peers
func WithTopologyConfig(
	topologyConfig *topology.TopologyConfig,
) ConfigOptionFunc {
	return func(c *Config) {
		c.topologyConfig = topologyConfig
	}
}

// WithTracing enables tracing. By default, spans are submitted to a HTTP(s) endpoint using OTLP. This can be configured
// using the OTEL_EXPORTER_OTLP_* env vars documented in the README for [go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp]
func WithTracing(tracing bool) ConfigOptionFunc {
	return func(c *Config) {
		c.tracing = tracing
	}
}

// WithTracingComplete enables unsampled lifecycle observations and recording
// integrity checks. Enabling it also enables tracing.
func WithTracingComplete(complete bool) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingComplete = complete
	}
}

// WithTracingTransportCapacity bounds request-write records retained during
// complete tracing. A recording that exceeds this bound is incomplete.
func WithTracingTransportCapacity(capacity int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.TracingTransportCapacity = capacity
	}
}

// WithTracingEndpoint sets the OTLP HTTP collector URL and enables tracing. Empty leaves tracing to WithTracing and the destination to the OTEL_EXPORTER_OTLP_* env vars.
func WithTracingEndpoint(endpoint string) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingEndpoint = endpoint
	}
}

// WithTracingServiceName sets the service.name resource attribute on exported spans.
func WithTracingServiceName(name string) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingServiceName = name
	}
}

// WithTracingSampleRatio sets the ordinary tracing sample ratio, from 0 to 1.
// Complete mode records every span regardless of this setting.
func WithTracingSampleRatio(ratio float64) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingSampleRatio = ratio
	}
}

// WithTracingAlwaysSamplePools sets the stake pool IDs, bech32 or hex key
// hash, whose blocks are traced regardless of the sample ratio.
func WithTracingAlwaysSamplePools(pools []string) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingAlwaysSamplePools = pools
	}
}

// WithTracingStdout enables tracing output to stdout. This also requires tracing to enabled separately. This is mostly useful for debugging
func WithTracingStdout(stdout bool) ConfigOptionFunc {
	return func(c *Config) {
		c.tracingStdout = stdout
	}
}

// WithShutdownTimeout specifies the timeout for graceful shutdown. The default is 30 seconds
func WithShutdownTimeout(timeout time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShutdownTimeout = timeout.String()
	}
}

// WithMempoolCapacityDefaulted records that the capacity in the mempool plugin
// selection is the Leios default rather than one the operator set. Only that
// default follows whether the epoch's Leios committee can reach its quorum;
// a capacity the operator set stays fixed. Apply it after the mempool plugin
// selection, which clears the record for a selection that carries a capacity.
func WithMempoolCapacityDefaulted(defaulted bool) ConfigOptionFunc {
	return func(c *Config) {
		c.mempoolCapacityLeiosDefault = defaulted
	}
}

// MempoolCapacityLeiosDefault reports whether the mempool capacity is the
// Leios default, which follows the committee's quorum.
func (c *Config) MempoolCapacityLeiosDefault() bool {
	return c.mempoolCapacityLeiosDefault
}

// WithRunMode sets the operational mode ("serve", "load", or "dev").
// "dev" mode enables development behaviors (forge blocks, disable outbound).
func WithRunMode(mode string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.RunMode = internalconfig.RunMode(mode)
	}
}

// WithStartEra sets the experimental direct startup era. Empty uses the
// genesis protocol version; "dijkstra" starts directly in the Dijkstra era.
func WithStartEra(startEra string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.StartEra = internalconfig.StartEra(startEra)
	}
}

// WithValidateHistorical specifies whether to validate all historical blocks during ledger processing
func WithValidateHistorical(validate bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ValidateHistorical = validate
	}
}

// WithStrictUtxoValidation specifies whether an unrecoverable consumed UTxO
// past the recorded Mithril sync boundary is a hard error rather than a
// silently skipped condition. See database.Config.StrictUtxoValidation.
func WithStrictUtxoValidation(strict bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.StrictUtxoValidation = strict
	}
}

// WithDatabaseWorkerPoolConfig specifies the database worker pool configuration
func WithDatabaseWorkerPoolConfig(
	cfg ledger.DatabaseWorkerPoolConfig,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.DatabaseWorkers = cfg.WorkerPoolSize
		c.cfg.DatabaseQueueSize = cfg.TaskQueueSize
	}
}

// WithDatabaseLifecycle specifies configuration for automatic
// epoch-boundary database snapshots (see dblifecycle.Manager).
func WithDatabaseLifecycle(
	cfg internalconfig.DatabaseLifecycleConfig,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.DatabaseLifecycle = cfg
		c.databaseLifecycle = cfg
	}
}

// WithPeerTargets specifies the target number of peers in each state.
// Use 0 to use the default target, or -1 for unlimited.
// Default targets: known=150, established=50, active=20
func WithPeerTargets(
	targetKnown, targetEstablished, targetActive int,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.TargetNumberOfKnownPeers = targetKnown
		c.cfg.TargetNumberOfEstablishedPeers = targetEstablished
		c.cfg.TargetNumberOfActivePeers = targetActive
	}
}

// WithRootPeerTarget specifies the target number of root peers from topology.
// Use 0 to use the default target, or -1 for unlimited.
func WithRootPeerTarget(targetRoot int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.TargetNumberOfRootPeers = targetRoot
	}
}

// WithActivePeersQuotas specifies the per-source quotas for active peers.
// Use 0 to use the default quota, or a negative value to disable enforcement.
// Default quotas: topology=20, gossip=20, ledger=20
func WithActivePeersQuotas(
	topologyQuota, gossipQuota, ledgerQuota int,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ActivePeersTopologyQuota = topologyQuota
		c.cfg.ActivePeersGossipQuota = gossipQuota
		c.cfg.ActivePeersLedgerQuota = ledgerQuota
	}
}

// WithLedgerPeerTarget specifies the target number of known ledger peers.
// Discovery will add peers only until this target is reached.
// Negative values disable ledger peer discovery, 0 uses
// defaultLedgerPeerTarget, and positive values use that target. Default: 20.
func WithLedgerPeerTarget(n int) ConfigOptionFunc {
	return func(c *Config) {
		c.ledgerPeerTarget = n
	}
}

// WithMinHotPeers specifies the minimum number of hot peers before aggressive
// promotion is triggered. Non-positive values are ignored. Default: 10.
func WithMinHotPeers(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MinHotPeers = n
		}
	}
}

// WithBootstrapPromotionMinDiversityGroups sets the minimum number of
// bootstrap-time peer diversity groups to prefer before falling back to pure
// score ordering. Non-positive values use the peer-governor default.
func WithBootstrapPromotionMinDiversityGroups(n int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.GenesisBootstrap.PromotionMinDiversityGroups = n
	}
}

// WithReconcileInterval specifies how often the peer governor runs its
// reconciliation loop. Non-positive values are ignored. Default: 5m.
func WithReconcileInterval(d time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		if d > 0 {
			c.cfg.ReconcileInterval = d
		}
	}
}

// WithInactivityTimeout specifies how long a hot peer can be inactive
// before being demoted to warm. Non-positive values are ignored. Default: 10m.
func WithInactivityTimeout(d time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		if d > 0 {
			c.cfg.InactivityTimeout = d
		}
	}
}

// WithInboundPeerGovernance specifies explicit inbound peer governance budget
// and phase-1 policy fields. Non-positive values use peer governor defaults.
func WithInboundPeerGovernance(
	warmTarget int,
	hotQuota int,
	minTenure time.Duration,
	hotScoreThreshold float64,
	pruneAfter time.Duration,
	duplexOnlyForHot bool,
	cooldown time.Duration,
) ConfigOptionFunc {
	return func(c *Config) {
		if warmTarget > 0 {
			c.cfg.InboundWarmTarget = warmTarget
		}
		if hotQuota > 0 {
			c.cfg.InboundHotQuota = hotQuota
		}
		if minTenure > 0 {
			c.cfg.InboundMinTenure = minTenure
		}
		if hotScoreThreshold > 0 {
			c.cfg.InboundHotScoreThreshold = hotScoreThreshold
		}
		if pruneAfter > 0 {
			c.cfg.InboundPruneAfter = pruneAfter
		}
		c.cfg.InboundDuplexOnlyForHot = duplexOnlyForHot
		if cooldown > 0 {
			c.cfg.InboundCooldown = cooldown
		}
	}
}

// WithMaxConnectionsPerIP specifies the maximum number of concurrent
// inbound connections from a single IP. Non-positive values are ignored. Default: 5.
func WithMaxConnectionsPerIP(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MaxConnectionsPerIP = n
		}
	}
}

// WithTxSubmissionMaxPerSecond sets the per-peer rate of inbound TxSubmission
// transaction offers; the limiter's burst is twice this. 0 disables the
// limiter and negative values are ignored. Default: 100.
func WithTxSubmissionMaxPerSecond(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n >= 0 {
			c.cfg.TxSubmissionMaxPerSecond = &n
			// The runtime mirror is what newOuroborosConfig reads, and the
			// option may be applied after NewConfig has synced it.
			c.txSubmissionMaxPerSecond = n
		}
	}
}

// WithMaxInboundConns specifies the maximum number of inbound connections.
// Non-positive values are ignored. Default: 100.
func WithMaxInboundConns(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MaxInboundConns = n
		}
	}
}

// WithMaxNtCConns specifies the maximum number of node-to-client connections.
// Non-positive values are ignored. Default: 100.
func WithMaxNtCConns(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MaxNtCConns = n
		}
	}
}

// WithMaxNtCConnectionsPerIP specifies the maximum node-to-client connections
// from one IP address. Non-positive values are ignored. Default: 5.
func WithMaxNtCConnectionsPerIP(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MaxNtCConnectionsPerIP = n
		}
	}
}

// WithMaxTrustedLocalNtCConns specifies the maximum number of node-to-client
// connections accepted by listeners bound to local-only transports.
// Non-positive values are ignored. Default: 100.
func WithMaxTrustedLocalNtCConns(n int) ConfigOptionFunc {
	return func(c *Config) {
		if n > 0 {
			c.cfg.MaxTrustedLocalNtCConns = n
		}
	}
}

// WithTrustedNtCIdleTimeout specifies how long a trusted local
// node-to-client connection may stay idle before it is closed. Zero means no
// limit and negative values are ignored. Default: 0.
func WithTrustedNtCIdleTimeout(d time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		if d >= 0 {
			c.cfg.TrustedNtCIdleTimeout = d
		}
	}
}

// WithSkipRewardLiveStakeBackfillCheck has no effect: the ledger's database
// keeps no reward live-stake rows to verify. The stake-snapshot provenance
// check always runs.
func WithSkipRewardLiveStakeBackfillCheck(skip bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.SkipRewardLiveStakeBackfillCheck = skip
	}
}

// WithGenesisBootstrap enables Genesis-mode chain selection during from-origin
// bootstrap. Genesis mode automatically exits once the local tip is within the
// configured Genesis window of the best known peer tip.
func WithGenesisBootstrap(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.GenesisBootstrap.Enabled = enabled
	}
}

// WithGenesisWindowSlots overrides the Genesis density comparison window.
// A zero value lets the node derive the window from Shelley genesis parameters
// using 3k/f.
func WithGenesisWindowSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.GenesisBootstrap.WindowSlots = slots
	}
}

// WithBlockProducer enables block production mode (CARDANO_BLOCK_PRODUCER).
// When enabled, the node will attempt to produce blocks using the configured credentials.
func WithBlockProducer(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BlockProducer = enabled
	}
}

// WithShelleyVRFKey specifies the path to the VRF signing key file (CARDANO_SHELLEY_VRF_KEY).
// Required for block production.
func WithShelleyVRFKey(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyVRFKey = path
	}
}

// WithShelleyKESKey specifies the path to the KES signing key file (CARDANO_SHELLEY_KES_KEY).
// Required for block production.
func WithShelleyKESKey(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESKey = path
	}
}

// WithShelleyOperationalCertificate specifies the path to the operational certificate file
// (CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE). Required for block production.
func WithShelleyOperationalCertificate(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyOperationalCertificate = path
	}
}

// WithShelleyKESAgentSocket sources the KES signing key from a running bursa
// KES agent over the given Unix-domain service socket
// (CARDANO_SHELLEY_KES_AGENT_SOCKET) instead of a local
// WithShelleyKESKey file. The VRF key and operational certificate still
// apply. Leave empty to sign with a local KES key file.
func WithShelleyKESAgentSocket(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentSocket = path
	}
}

// WithShelleyKESAgentMode selects the KES agent service mode
// (CARDANO_SHELLEY_KES_AGENT_MODE): "serve-key", where the agent pushes the
// evolving KES sign key and the node signs headers locally, or "sign", where
// the node forwards header bodies and the agent returns signatures so the key
// never enters the node. Empty resolves to "serve-key" when a socket is set.
func WithShelleyKESAgentMode(mode string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentMode = mode
	}
}

// WithShelleyKESAgentSignTimeout bounds one sign-mode round trip to the KES
// agent (CARDANO_SHELLEY_KES_AGENT_SIGN_TIMEOUT). It must stay below a slot:
// forging calls the signer synchronously on the slot-aligned loop, so a
// longer timeout parks block production for several slots when the agent
// stops answering. 0 uses the client default of 500ms.
func WithShelleyKESAgentSignTimeout(timeout time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentSignTimeout = timeout
	}
}

// WithShelleyKeyWatchInterval makes a block producer poll its credential
// files (CARDANO_SHELLEY_KEY_WATCH_INTERVAL) and reload them in place, as on
// SIGHUP, once a change has held for two polls. It lets a mounted Secret be
// rotated without a restart. 0, the default, disables the watch; the dingo
// command's config validation refuses a non-zero value below 1s, which this
// option does not check. The watch runs with local key files and with a
// KES agent in sign mode. In KES agent serve-key mode, where the agent pushes
// key rotations, it is ignored and a warning is logged.
func WithShelleyKeyWatchInterval(interval time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKeyWatchInterval = interval
	}
}

// WithShelleyKESAgentRemote signs block headers through a bursa KES agent's
// remote sign listener at address (host:port)
// (CARDANO_SHELLEY_KES_AGENT_ADDRESS) over TLS 1.3. serverSPKISHA256 is the
// optional hex SHA-256 of the agent's server SubjectPublicKeyInfo, which pins
// the agent; without it the agent's certificate is verified with standard
// x509. certFile and keyFile are this node's optional PEM client certificate
// and key, set as a pair. It replaces WithShelleyKESAgentSocket and implies
// sign mode; WithShelleyKESAgentPlaintext selects plain TCP instead of TLS.
func WithShelleyKESAgentRemote(
	address, certFile, keyFile, serverSPKISHA256 string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentAddress = address
		c.cfg.ShelleyKESAgentClientCertFile = certFile
		c.cfg.ShelleyKESAgentClientKeyFile = keyFile
		c.cfg.ShelleyKESAgentServerSPKISHA256 = serverSPKISHA256
	}
}

// WithShelleyKESAgentCAFile sets a PEM bundle of the CAs that may sign the
// remote KES agent's server certificate (CARDANO_SHELLEY_KES_AGENT_CA_FILE),
// verified for the address's host name in place of the system roots; with a
// server SPKI pin from WithShelleyKESAgentRemote the agent must pass both.
// The bundle, and the client certificate and key, are read again for a new
// session whenever they change on disk. Empty, the default, uses the system
// roots or the pin alone.
func WithShelleyKESAgentCAFile(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentCAFile = path
		c.shelleyKESAgentCAFile = path
	}
}

// BarkEventSource names one node whose Bark EventService this node follows.
type BarkEventSource = internalconfig.BarkEventSource

// WithBarkEventSources makes the node follow the EventService of other nodes
// and republish what it receives on its own EventBus as bark.remote_event.
// It is off unless sources are given, and independent of whether this node
// serves its own EventService.
func WithBarkEventSources(sources ...BarkEventSource) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkEventSources = cloneBarkEventSources(sources)
	}
}

// BlockProducerPool is one pool a block producer forges for: its VRF key and
// operational certificate files and one KES source.
type BlockProducerPool = internalconfig.BlockProducerPool

// WithBlockProducerPools lists every pool this block producer forges for, each
// with its own VRF key, operational certificate and KES source. It replaces
// the single-pool WithShelleyVRFKey, WithShelleyKESKey,
// WithShelleyOperationalCertificate, WithShelleyKESAgentSocket,
// WithShelleyKESAgentMode, WithShelleyKESAgentRemote,
// WithShelleyKESAgentCAFile, WithShelleyKESAgentPlaintext,
// WithShelleyKESAgentProfile and
// WithShelleyKESAgentShared options; New
// refuses a config that sets any of them beside the pools.
// WithShelleyKESAgentSignTimeout and WithShelleyKeyWatchInterval apply to
// every pool.
func WithBlockProducerPools(pools ...BlockProducerPool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BlockProducerPools = slices.Clone(pools)
	}
}

// WithShelleyKESAgentPlaintext runs the remote KES agent link over plain TCP
// (CARDANO_SHELLEY_KES_AGENT_PLAINTEXT), for setups where something else
// secures it, such as a service mesh sidecar. A server pin and a client
// certificate need TLS, so it takes neither.
func WithShelleyKESAgentPlaintext(plaintext bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentPlaintext = plaintext
	}
}

// WithShelleyKESAgentAddresses lists the remote KES agents in order
// (CARDANO_SHELLEY_KES_AGENT_ADDRESSES). The node signs through the first one
// that admits it and moves to the next when a sign fails on the link,
// keeping that next one admitted ahead of each leader slot. It replaces the
// address of WithShelleyKESAgentRemote, which is the same as a one-entry
// list; the transport settings apply to every address.
func WithShelleyKESAgentAddresses(addresses ...string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentAddresses = slices.Clone(addresses)
	}
}

// WithShelleyKESAgentProfile names the remote KES agent profile to sign for
// (CARDANO_SHELLEY_KES_AGENT_PROFILE), sent when the agent admits a session.
// An agent that serves several pools on one listener binds each session to
// the profile it names; one with a single profile needs none.
func WithShelleyKESAgentProfile(profile string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentProfile = profile
	}
}

// WithShelleyKESAgentShared marks a sign-mode KES agent as shared by another
// producer for the same pool (CARDANO_SHELLEY_KES_AGENT_SHARED). Shared-agent
// producers forge only while a live upstream connection is selected, so a
// disconnected producer cannot consume the agent's first signature for a slot
// on a stale parent. False preserves solo-producer behavior.
func WithShelleyKESAgentShared(shared bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ShelleyKESAgentShared = shared
	}
}

// WithLeiosVoteSigningKeyFile specifies the path to a BLS12-381 Leios vote
// signing key file (DINGO_LEIOS_VOTE_SIGNING_KEY_FILE): a Cardano text
// envelope, a JSON array of envelopes, or a legacy raw hex scalar. When set on
// a block producer, the node emits votes for endorser blocks for the committee
// seats the keys hold. Experimental; votes start once the chain reaches
// Dijkstra.
func WithLeiosVoteSigningKeyFile(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LeiosVoteSigningKeyFile = path
	}
}

// WithLeiosPersistenceRetentionSlots sets the number of slots of uncertified
// Leios endorser-block history retained for historical serving. Zero prunes an
// uncertified endorser block once the immutable point passes its slot.
// Certified endorser blocks are always retained.
func WithLeiosPersistenceRetentionSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LeiosPersistenceRetentionSlots = slots
	}
}

// WithLeiosPipelineTiming overrides the provisional Leios pipeline stage
// timing windows. CIP-0164 has not finalized these parameters, so they are
// kept off-chain and overridable here rather than as protocol parameters.
// When unset, the one-second reference defaults are converted to the Shelley
// slot duration, rounding up to whole slots. Explicit overrides remain slot
// counts. Experimental.
func WithLeiosPipelineTiming(timing leios.PipelineTiming) ConfigOptionFunc {
	return func(c *Config) {
		t := timing
		c.leiosPipelineTiming = &t
	}
}

// WithForgeSyncToleranceSlots sets the slot gap tolerated before forging is skipped.
// Use 0 to fall back to the built-in default.
func WithForgeSyncToleranceSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeSyncToleranceSlots = slots
	}
}

// WithForgeUpstreamStalenessSlots sets how far the newest locally authenticated
// frontier may trail the policy-approved upstream sync target before forging
// is skipped.
// 0 (the default) DISABLES the bound -- it is not "fall back to a built-in
// default", and nothing fills it in: see
// internal/config.DefaultForgeUpstreamStalenessSlots, which is itself 0.
func WithForgeUpstreamStalenessSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeUpstreamStalenessSlots = slots
	}
}

// WithForgeAppliedTipStalenessSlots sets the optional wall-clock age bound
// for newestKnown when a corroborated upstream target is available. The bound
// is ignored when the target is unavailable, because tip age alone does not
// show that the network advanced. Zero disables the bound.
func WithForgeAppliedTipStalenessSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeAppliedTipStalenessSlots = slots
	}
}

// WithForgeEndorserBlockStalenessSlots sets how far a corroborated Leios
// endorser block may lead the ledger-applied tip before forging is skipped.
// 0 (the default) DISABLES the bound -- it is not "fall back to a built-in
// default", and nothing fills it in: see
// internal/config.DefaultForgeEndorserBlockStalenessSlots, which is itself 0.
//
// This bounds a network-stage announcement watermark against the local
// applied tip.
func WithForgeEndorserBlockStalenessSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeEndorserBlockStalenessSlots = slots
	}
}

// WithForgeStaleGapThresholdSlots sets the slot gap threshold for stale database warnings.
// Use 0 to fall back to the built-in default.
func WithForgeStaleGapThresholdSlots(slots uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeStaleGapThresholdSlots = slots
	}
}

// WithForgeEBSelectionReserve sets how much of the slot Leios
// endorser-block selection must leave for ranking-block assembly, signing
// and broadcast. Zero falls back to the built-in default.
func WithForgeEBSelectionReserve(d time.Duration) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeEBSelectionReserve = d
	}
}

// WithForgeEBMaxTxRefs caps the number of transaction references a forged
// Leios endorser block may carry. 0 disables the cap; leaving the option
// unset takes the built-in default. The slot deadline remains the
// operative bound in normal operation.
func WithForgeEBMaxTxRefs(refs uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeEBMaxTxRefs = &refs
	}
}

// WithForgeEBMaxBytes caps the total referenced transaction bytes a forged
// Leios endorser block may carry. 0 disables the cap; leaving the option
// unset takes the built-in default.
func WithForgeEBMaxBytes(bytes uint64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ForgeEBMaxBytes = &bytes
	}
}

// WithValidateForgedBlock controls self-validation of locally-forged blocks
// before they are adopted onto the chain and diffused to peers. When enabled,
// the forger runs VRF/KES header crypto, body-hash consistency, and per-tx
// ledger validation on each forged block. A failing block is dropped without
// being adopted or diffused. Enabled by default; pass false only to
// explicitly opt out.
func WithValidateForgedBlock(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ValidateForgedBlock = enabled
	}
}

// WithPlannerStatsRefresh controls SQLite's incremental planner-statistics
// maintenance, run during startup and after each epoch rollover. Shared API
// storage runs the startup pass after its listeners start so maintenance does
// not delay availability. Enabled by default; pass false only as an escape
// hatch. Other metadata backends are unaffected.
func WithPlannerStatsRefresh(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.PlannerStatsRefreshEnabled = enabled
	}
}

// PlannerStatsRefreshEnabled reports whether SQLite planner-statistics
// maintenance is on. A Config without an internal config, as hand-built test
// configs are, leaves it off.
func (c *Config) PlannerStatsRefreshEnabled() bool {
	return c.cfg != nil && c.cfg.PlannerStatsRefreshEnabled
}

// WithBlockPipelineEnabled enables the parallel block-decode pipeline for the
// chainsync replay loop (phase 1 of the pipeline). Not consensus-affecting;
// enabled by default in core mode except on Musashi. See
// LedgerStateConfig.BlockPipelineEnabled.
func WithBlockPipelineEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.SetBlockPipelineEnabled(enabled)
		c.blockPipelineEnabledSet = true
	}
}

// WithBlockPipelineValidateEnabled checks VRF/KES and OpCert header
// cryptography serially for blocks read back during replay, ahead of the
// decode pipeline's results. Off by default; requires
// WithBlockPipelineEnabled. See
// LedgerStateConfig.BlockPipelineValidateEnabled.
func WithBlockPipelineValidateEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BlockPipelineValidateEnabled = enabled
	}
}

// WithLedgerPrefetchAheadEnabled prefetches the next block's input UTxOs from a
// read-only transaction while the current block applies, for blocks under
// normal validation only. Not consensus-affecting; on by default. See
// LedgerStateConfig.LedgerPrefetchAheadEnabled.
func WithLedgerPrefetchAheadEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LedgerPrefetchAheadEnabled = enabled
	}
}

// WithLedgerUtxoCheckpoint writes a checkpoint of the live UTxO set every
// epochs epochs and keeps the newest keep of them; zero epochs writes none.
func WithLedgerUtxoCheckpoint(epochs, keep int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LedgerUtxoCheckpointEpochs = epochs
		c.cfg.LedgerUtxoCheckpointKeep = keep
	}
}

// WithLedgerUtxoStorage sets the live UTxO set's Badger block cache and
// memtable sizes in bytes; zero keeps Badger's default for that size.
func WithLedgerUtxoStorage(blockCacheSize, memTableSize int64) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LedgerUtxoBlockCacheSize = blockCacheSize
		c.cfg.LedgerUtxoMemTableSize = memTableSize
	}
}

// WithLedgerValidateAheadEnabled verifies the witness signatures of the
// validated blocks of a block-apply chunk on worker goroutines while earlier
// blocks of the chunk validate and write. Not consensus-affecting; on by
// default. See LedgerStateConfig.LedgerValidateAheadEnabled.
func WithLedgerValidateAheadEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LedgerValidateAheadEnabled = enabled
	}
}

// WithLedgerApplyRowBatchingEnabled sets a released setting that no longer
// has an effect: the ledger writes its state to the LedgerDB, which has no
// batched row path. It is kept so released configurations keep loading.
func WithLedgerApplyRowBatchingEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LedgerApplyRowBatchingEnabled = enabled
	}
}

// WithBlockfetchLowWatermarkEnabled starts blockfetch once one blockfetch
// range of headers is queued while the node is far from the peer tip, instead
// of waiting for four ranges. The header queue capacity is unchanged. Not
// consensus-affecting; off by default. See LedgerStateConfig.BlockfetchLowWatermarkEnabled.
func WithBlockfetchLowWatermarkEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BlockfetchLowWatermarkEnabled = enabled
	}
}

func WithBarkBaseUrl(baseUrl string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkBaseUrl = baseUrl
	}
}

// WithBarkBlockDownloadHosts configures allowed HTTPS origins for Bark block
// downloads. Entries without a scheme use HTTPS; ports are matched exactly.
func WithBarkBlockDownloadHosts(hosts []string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkBlockDownloadHosts = slices.Clone(hosts)
	}
}

// WithBarkBlockDownloadAllowPrivateAddresses permits Bark RPC and block
// downloads to private, loopback, and other special-use addresses, such as an
// archive and S3-compatible store on a private network. Allowed origins, HTTPS
// download, redirect, and proxy restrictions still apply. Disabled by default.
func WithBarkBlockDownloadAllowPrivateAddresses(allow bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkBlockDownloadAllowPrivateAddresses = allow
	}
}

func WithBarkPort(port uint) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkPort = port
	}
}

// WithBarkHost sets the interface Bark binds to. Empty leaves it to node.go's
// own safe-default logic (loopback-only when the database lifecycle service
// is mounted, all interfaces otherwise) rather than forcing a value here.
func WithBarkHost(host string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkHost = host
		c.barkHost = host
	}
}

// WithBarkClientCAFilePath sets the PEM bundle of CAs that may sign Bark
// client certificates. It restricts no caller on its own; a service checks
// certificates only once fingerprints are set for it.
func WithBarkClientCAFilePath(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkClientCAFilePath = path
		c.barkClientCAFilePath = path
	}
}

// WithBarkTlsCertFilePath sets the TLS certificate Bark serves, paired with
// WithBarkTlsKeyFilePath. Empty, Bark serves the shared certificate set by
// WithUtxorpcTlsCertFilePath; setting it leaves UTxO RPC's certificate
// unchanged.
func WithBarkTlsCertFilePath(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkTlsCertFilePath = path
		c.barkTlsCertFilePath = path
	}
}

// WithBarkTlsKeyFilePath sets the TLS private key Bark serves, paired with
// WithBarkTlsCertFilePath. Empty, Bark serves the shared key set by
// WithUtxorpcTlsKeyFilePath; setting it leaves UTxO RPC's key unchanged.
func WithBarkTlsKeyFilePath(path string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkTlsKeyFilePath = path
		c.barkTlsKeyFilePath = path
	}
}

// WithBarkArchiveMaxConcurrentFetches bounds how many Bark ArchiveService
// FetchBlock requests are served at once. Zero selects Bark's default.
func WithBarkArchiveMaxConcurrentFetches(limit int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkArchiveMaxConcurrentFetches = limit
		c.barkArchiveMaxConcurrentFetches = limit
	}
}

// WithBarkArchiveLookupsPerSecond sets the sustained rate of Bark
// ArchiveService block lookups across all callers. Zero selects Bark's
// default.
func WithBarkArchiveLookupsPerSecond(rate int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkArchiveLookupsPerSecond = rate
		c.barkArchiveLookupsPerSecond = rate
	}
}

// WithBarkArchiveCallerLookupsPerSecond sets the sustained rate of Bark
// ArchiveService block lookups for one caller address. Zero selects Bark's
// default.
func WithBarkArchiveCallerLookupsPerSecond(rate int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkArchiveCallerLookupsPerSecond = rate
		c.barkArchiveCallerLookupsPerSecond = rate
	}
}

// WithBarkOperatorCertificateFingerprints pins the client certificates that
// may call Bark's database service. Empty, with no common names either, leaves
// the service anonymous.
func WithBarkOperatorCertificateFingerprints(
	fingerprints []string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkOperatorCertificateFingerprints = slices.Clone(fingerprints)
		c.barkOperatorCertificateFingerprints = slices.Clone(fingerprints)
	}
}

// WithBarkOperatorClientCommonNames lists the client certificate common
// names that may call Bark's database service. A listed name is admitted
// only from a certificate the Bark client CA verified whose subject is that
// common name alone and whose extended key usage explicitly includes client
// authentication, so the client can renew its certificate without a
// configuration change. Empty adds nothing; with no fingerprints either the
// service stays anonymous.
func WithBarkOperatorClientCommonNames(names []string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkOperatorClientCommonNames = slices.Clone(names)
		c.barkOperatorClientCommonNames = slices.Clone(names)
	}
}

// WithBarkEventPublishOperatorCertificateFingerprints pins the client
// certificates that may call Bark EventService's Publish and PublishBatch
// once publishing is enabled. Subscriptions and schema calls stay open.
// Empty, with no common names either, leaves publishing anonymous.
func WithBarkEventPublishOperatorCertificateFingerprints(
	fingerprints []string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkEventPublishOperatorCertificateFingerprints = slices.Clone(
			fingerprints,
		)
		c.barkEventPublishOperatorCertificateFingerprints = slices.Clone(
			fingerprints,
		)
	}
}

// WithBarkEventPublishOperatorClientCommonNames lists the client certificate
// common names that may call Bark EventService's Publish and PublishBatch,
// as WithBarkOperatorClientCommonNames does for the database service.
func WithBarkEventPublishOperatorClientCommonNames(
	names []string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkEventPublishOperatorClientCommonNames = slices.Clone(names)
		c.barkEventPublishOperatorClientCommonNames = slices.Clone(names)
	}
}

// WithBarkEventService configures Bark's EventService. It is disabled by
// default; publish additionally lets it accept Publish and PublishBatch, and
// a zero buffer size selects the default and a zero subscriber limit means
// unlimited.
func WithBarkEventService(
	enabled, publish bool,
	bufferSize, maxSubscribers, maxSubscribersPerClient int,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkEventEnabled = enabled
		c.cfg.BarkEventPublishEnabled = publish
		c.cfg.BarkEventBufferSize = bufferSize
		c.cfg.BarkEventMaxSubscribers = maxSubscribers
		c.cfg.BarkEventMaxSubscribersPerClient = maxSubscribersPerClient
	}
}

// WithBarkMaxRequestBytes sets the largest request message Bark reads,
// compressed and decompressed. NewConfig defaults it to
// internalconfig.DefaultBarkMaxRequestBytes and zero is unlimited.
func WithBarkMaxRequestBytes(maxBytes int) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkMaxRequestBytes = maxBytes
	}
}

// WithBarkEventNodeID sets the origin_node_id Bark's EventService puts on
// this node's events. Empty, the default, selects a random identifier for
// each process run.
func WithBarkEventNodeID(id string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkEventNodeID = id
	}
}

// WithBarkLifecycleEnabled explicitly enables Bark's remote node lifecycle
// service. It is disabled by default.
func WithBarkLifecycleEnabled(enabled bool) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkLifecycleEnabled = enabled
		c.barkLifecycleEnabled = enabled
	}
}

// WithBarkLifecycleOperatorCertificateFingerprints pins the client
// certificates that may call Bark's lifecycle service. Empty, with no common
// names either, leaves the service anonymous.
func WithBarkLifecycleOperatorCertificateFingerprints(
	fingerprints []string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkLifecycleOperatorCertificateFingerprints = slices.Clone(
			fingerprints,
		)
		c.barkLifecycleOperatorCertificateFingerprints = slices.Clone(
			fingerprints,
		)
	}
}

// WithBarkLifecycleOperatorClientCommonNames lists the client certificate
// common names that may call Bark's lifecycle service, as
// WithBarkOperatorClientCommonNames does for the database service.
func WithBarkLifecycleOperatorClientCommonNames(
	names []string,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.BarkLifecycleOperatorClientCommonNames = slices.Clone(names)
		c.barkLifecycleOperatorClientCommonNames = slices.Clone(names)
	}
}

// MithrilConfig configures Mithril, including node-managed catch-up. Start
// from DefaultMithrilConfig: node-managed catch-up rejects zero window, batch,
// worker and interval settings.
type MithrilConfig = internalconfig.MithrilConfig

// DefaultMithrilConfig returns the Mithril settings NewConfig starts from.
// Set Enabled to turn on node-managed catch-up.
func DefaultMithrilConfig() MithrilConfig {
	return internalconfig.DefaultMithrilConfig()
}

// WithMithrilConfig replaces the Mithril configuration. Node-managed catch-up
// also requires WithMithrilCatchUp.
func WithMithrilConfig(cfg MithrilConfig) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Mithril = cfg
	}
}

// WithMithrilCatchUp supplies the Mithril half of node-managed Mithril
// catch-up. Run calls factory once; a nil MithrilCatchUp from it leaves the
// node syncing from Ouroboros alone. Without this option the node never
// contacts an aggregator, whatever mithril.enabled says. Programs embedding
// the node pass New from the mithril/nodemithril package.
func WithMithrilCatchUp(factory MithrilCatchUpFactory) ConfigOptionFunc {
	return func(c *Config) {
		c.mithrilCatchUp = factory
	}
}

// WithMithrilLedgerReimport supplies the Mithril re-import a node falls back
// to when its live UTxO set cannot be brought to the ledger from a checkpoint.
// It is independent of mithril.enabled: the network's aggregator is used. A
// nil reimporter from the factory leaves that recovery without a source.
// Programs embedding the node pass NewReimporter from the mithril/nodemithril
// package.
func WithMithrilLedgerReimport(
	factory MithrilLedgerReimportFactory,
) ConfigOptionFunc {
	return func(c *Config) {
		c.mithrilLedgerReimport = factory
	}
}

// WithHistoryExpiry configures local immutable block history expiry.
func WithHistoryExpiry(cfg HistoryExpiryConfig) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.HistoryExpiry = internalconfig.HistoryExpiryConfig{
			Enabled:   cfg.Enabled,
			Frequency: cfg.Frequency,
		}
	}
}

// WithImmutableDB configures promotion of block bodies into chunk files.
func WithImmutableDB(cfg ImmutableDBConfig) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.ImmutableDB = internalconfig.ImmutableDBConfig{
			PromoteBatch:     cfg.PromoteBatch,
			PromoteFrequency: cfg.PromoteFrequency,
		}
	}
}

// WithKoiosParity configures the optional in-process Koios reward-parity
// observer. See KoiosParityConfig's doc comment. This is how a
// library caller (or internal/node's composition of a real dingo.yaml/env
// config) enables live-driven parity validation for the node Run() starts —
// the one-off validation run and a normal sync share the same process and
// authoritative state path rather than requiring a second, separately
// synced Dingo instance.
func WithKoiosParity(cfg KoiosParityConfig) ConfigOptionFunc {
	return func(c *Config) {
		// Accounts defaults to true (matching
		// internalconfig.DefaultKoiosParityConfig) unless the caller
		// explicitly opts out via a non-nil pointer to false — a plain bool
		// field here would make an unset value indistinguishable from an
		// explicit false, silently disabling per-account checking.
		accounts := true
		if cfg.Accounts != nil {
			accounts = *cfg.Accounts
		}
		c.cfg.KoiosParity = internalconfig.KoiosParityConfig{
			Enabled:               cfg.Enabled,
			Network:               cfg.Network,
			CachePath:             cfg.CachePath,
			APIKey:                cfg.APIKey,
			BaseURL:               cfg.BaseURL,
			AllowInsecureHTTP:     cfg.AllowInsecureHTTP,
			AllowPrivateAddresses: cfg.AllowPrivateAddresses,
			Strict:                cfg.Strict,
			UnavailableRetryLimit: cfg.UnavailableRetryLimit,
			GraceHours:            cfg.GraceHours,
			Accounts:              accounts,
			AccountChunkSize:      cfg.AccountChunkSize,
			AccountChunkMaxBytes:  cfg.AccountChunkMaxBytes,
		}
	}
}

// WithCORSAllowedOrigins configures browser CORS access for public API
// servers. Use []string{"*"} to allow any origin, or an empty list to
// disable CORS headers.
func WithCORSAllowedOrigins(origins []string) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.CORSAllowedOrigins = slices.Clone(origins)
	}
}

// WithOffchainMetadataConfig configures the API-mode off-chain metadata
// fetcher. Zero values use the fetcher's internal defaults.
func WithOffchainMetadataConfig(cfg OffchainMetadataConfig) ConfigOptionFunc {
	return func(c *Config) {
		// Preserve the programmatic runtime-only HTTPClient and full cfg
		c.offchainMetadata = cfg
		var enabled *bool
		if cfg.Enabled != nil {
			enabled = new(*cfg.Enabled)
		}
		c.cfg.OffchainMetadata = internalconfig.OffchainMetadataConfig{
			Enabled:               enabled,
			Interval:              cfg.Interval,
			RequestTimeout:        cfg.RequestTimeout,
			UserAgent:             cfg.UserAgent,
			IPFSGatewayURL:        cfg.IPFSGatewayURL,
			BatchSize:             cfg.BatchSize,
			MaxBytes:              cfg.MaxBytes,
			AllowPrivateAddresses: cfg.AllowPrivateAddresses,
		}
	}
}

// WithTokenRegistryConfig configures the API-mode CIP-26 token registry sync.
// Zero values use the syncer's internal defaults.
func WithTokenRegistryConfig(cfg TokenRegistryConfig) ConfigOptionFunc {
	return func(c *Config) {
		// Preserve the programmatic runtime-only HTTPClient and full cfg
		c.tokenRegistry = cfg
		c.cfg.TokenRegistry = internalconfig.TokenRegistryConfig{
			Enabled:               cfg.Enabled,
			SourceURL:             cfg.SourceURL,
			ManifestURL:           cfg.ManifestURL,
			TrustedManifestKey:    cfg.TrustedManifestKey,
			Interval:              cfg.Interval,
			RequestTimeout:        cfg.RequestTimeout,
			UserAgent:             cfg.UserAgent,
			HeaderSecrets:         cfg.Headers,
			MaxBytes:              cfg.MaxBytes,
			MaxDecompressedBytes:  cfg.MaxDecompressedBytes,
			MaxEntryBytes:         cfg.MaxEntryBytes,
			MaxArchiveEntries:     cfg.MaxArchiveEntries,
			MaxAcceptedEntries:    cfg.MaxAcceptedEntries,
			MaxBatchBytes:         cfg.MaxBatchBytes,
			StoreLogos:            cfg.StoreLogos,
			AllowPrivateAddresses: cfg.AllowPrivateAddresses,
			AllowRollback:         cfg.AllowRollback,
		}
	}
}

// WithMidnightConfig configures the Midnight indexer and optional gRPC API.
func WithMidnightConfig(cfg MidnightConfig) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.Midnight = internalconfig.MidnightConfig{
			Enabled:                     cfg.Enabled,
			ServerEnabled:               cfg.ServerEnabled,
			ReflectionEnabled:           cfg.ReflectionEnabled,
			Port:                        cfg.Port,
			Host:                        cfg.Host,
			CNightPolicyID:              cfg.CNightPolicyID,
			CNightAssetName:             cfg.CNightAssetName,
			MappingValidatorAddress:     cfg.MappingValidatorAddress,
			AuthTokenPolicyID:           cfg.AuthTokenPolicyID,
			AuthTokenAssetName:          cfg.AuthTokenAssetName,
			CommitteeCandidateAddress:   cfg.CommitteeCandidateAddress,
			TechnicalCommitteeAddress:   cfg.TechnicalCommitteeAddress,
			TechnicalCommitteePolicyID:  cfg.TechnicalCommitteePolicyID,
			CouncilAddress:              cfg.CouncilAddress,
			CouncilPolicyID:             cfg.CouncilPolicyID,
			PermissionedCandidatePolicy: cfg.PermissionedCandidatePolicy,
		}
		c.midnight = cfg
	}
}

// DMQConfig configures the CIP-0137 Decentralized Message Queue stack.
type DMQConfig = internalconfig.DMQConfig

// WithDMQConfig configures the DMQ stack that runs alongside the Cardano
// stack when enabled.
func WithDMQConfig(cfg DMQConfig) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.DMQ = cfg
	}
}

// WithChainsyncMaxClients specifies the maximum number of concurrent chainsync
// client connections. Zero selects an automatic limit: at least 3 and large
// enough for every configured local-root access point.
func WithChainsyncMaxClients(
	maxClients int,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Chainsync.MaxClients = maxClients
	}
}

// WithLocalStateQueryViewMaxLifetime specifies how long a node-to-client
// LocalStateQuery session may hold one acquired ledger snapshot before the
// node closes it. Default is 5 minutes.
func WithLocalStateQueryViewMaxLifetime(
	lifetime time.Duration,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.LocalStateQueryViewMaxLifetime = lifetime.String()
		c.localStateQueryViewMaxLifetime = lifetime
	}
}

// WithChainsyncStallTimeout specifies the duration after
// which a chainsync client with no activity is considered
// stalled. Default is 2 minutes.
func WithChainsyncStallTimeout(
	timeout time.Duration,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Chainsync.StallTimeout = timeout.String()
		c.chainsyncStallTimeout = timeout
	}
}

// WithChainsyncHeaderStrategy selects how headers from multiple
// eligible chainsync peers drive ledger ingress. The default is
// chainsync.HeaderSyncStrategyPrimary (single active peer with
// failover).
func WithChainsyncHeaderStrategy(
	strategy chainsync.HeaderSyncStrategy,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Chainsync.Strategy = strategy.String()
	}
}

// WithAPIListenerFactory supplies sockets to the built-in Blockfrost, Kupo,
// Mesh, Ogmios, and UTxO RPC servers. Nil uses net.Listen. Each successful
// call transfers ownership to the server; the caller retains ownership of
// unused reservations. The factory must support every API start and restart.
func WithAPIListenerFactory(
	listen func(string, string) (net.Listener, error),
) ConfigOptionFunc {
	return func(c *Config) { c.apiListenerFactory = listen }
}

// IndexerWriter fills the IndexerDB from the ledger's canonical chain.
type IndexerWriter interface {
	// Start begins following the ledger. It returns once the writer runs.
	Start(ctx context.Context) error
	// Wake asks the writer to look for new blocks. Signals coalesce.
	Wake()
	// Stop ends the writer and waits for an in-flight batch to finish or
	// roll back, so the stores it writes can then close.
	Stop(ctx context.Context) error
	// RollbackTo removes everything the IndexerDB holds past target, a block
	// of the ledger's canonical chain, and does nothing when its tip is not
	// past target. It runs while the writer is not started and while the
	// ledger still stores the blocks being abandoned.
	RollbackTo(ctx context.Context, target indexerdb.Tip) error
}

// IndexerWriterDeps are what the node hands an IndexerWriterFactory.
type IndexerWriterDeps struct {
	// Consensus is the ledger's database, read for blocks and the tip.
	// Indexer is the IndexerDB's own database.
	Consensus, Indexer *database.Database
	NodeConfig         *cardano.CardanoNodeConfig
	Logger             *slog.Logger
	PromRegistry       prometheus.Registerer
	// SlotTime converts a slot to wall-clock time, for the lag in seconds.
	SlotTime                   func(uint64) (time.Time, error)
	MaxReadyLagBlocks          uint64
	DelegatorInactivityEnabled bool
	// The settings the epoch-boundary computation reads, which the ledger
	// runs with too.
	MinPoolMargin         uint
	PledgeLeverageEnabled bool
	PledgeLeverage        uint
	FullPotRewardsEnabled bool
	DelegatorInactivity   uint64
	// Fatal stops the node when the writer stops on an error no retry can
	// clear. Nil leaves the writer stopped.
	Fatal func(error)
	// Moved, when set, is called after each pass in which the writer moved
	// its tip, forward or back. It must not block.
	Moved func()
}

// IndexerWriterFactory builds the writer of an IndexerDB layout. It is a seam
// because the writer's block indexing lives in a package that imports this
// one.
type IndexerWriterFactory func(IndexerWriterDeps) (IndexerWriter, error)

// WithIndexerWriterFactory sets the writer an IndexerDB layout runs.
func WithIndexerWriterFactory(f IndexerWriterFactory) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.indexerWriterFactory = f
	}
}

// WithIndexerMaxReadyLagBlocks sets how far behind the ledger tip the
// IndexerDB may be while current-state endpoints are ready (IndexerDB layout).
func WithIndexerMaxReadyLagBlocks(blocks uint64) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.indexerMaxReadyLagBlocks = blocks
	}
}

// WithStorageMode specifies the storage mode. StorageModeCore
// stores only consensus data; StorageModeAPI adds full
// transaction metadata for API queries.
func WithStorageMode(mode StorageMode) ConfigOptionFunc {
	return func(c *Config) {
		if c.cfg == nil {
			*c = NewConfig()
		}
		c.cfg.StorageMode = string(mode)
		c.storageMode = StorageMode(c.cfg.ConsensusStorageMode())
	}
}

// WithCacheConfig sets the CBOR cache sizes for block LRU,
// hot UTxO, and hot TX caches.
func WithCacheConfig(
	blockLRU, hotUtxo, hotTx int,
	hotTxMaxBytes int64,
) ConfigOptionFunc {
	return func(c *Config) {
		c.cfg.Cache.BlockLRUEntries = blockLRU
		c.cfg.Cache.HotUtxoEntries = hotUtxo
		c.cfg.Cache.HotTxEntries = hotTx
		c.cfg.Cache.HotTxMaxBytes = hotTxMaxBytes
	}
}

// Accessor methods for reading config values.
// These provide the single public interface for accessing configuration fields,
// eliminating direct access to the internal config struct.

// Network returns the configured network name.
func (c *Config) Network() string {
	return c.cfg.Network
}

// NetworkMagic returns the configured network magic value.
func (c *Config) NetworkMagic() uint32 {
	return c.cfg.NetworkMagic
}

// DatabasePath returns the persistent data directory path.
func (c *Config) DatabasePath() string {
	return c.cfg.DatabasePath
}

// SocketPath returns the path to the UNIX domain socket for local client API.
func (c *Config) SocketPath() string {
	return c.cfg.SocketPath
}

// CardanoConfig returns the path to the cardano-node config JSON file.
func (c *Config) CardanoConfig() string {
	return c.cfg.CardanoConfig
}

// Topology returns the topology file path.
func (c *Config) Topology() string {
	return c.cfg.Topology
}

// BlobPlugin returns the configured blob storage plugin name.
func (c *Config) BlobPlugin() string {
	return c.cfg.Plugins.Storage.Blob.Provider
}

// MetadataPlugin returns the configured metadata storage plugin name.
func (c *Config) MetadataPlugin() string {
	return c.cfg.Plugins.Storage.Metadata.Provider
}

// ConsensusPlugin returns the configured consensus plugin name.
func (c *Config) ConsensusPlugin() string {
	return c.cfg.Plugins.Consensus.Provider
}

// BindAddr returns the IP address for relay and public API listeners.
func (c *Config) BindAddr() string {
	return c.cfg.BindAddr
}

// PrivateBindAddr returns the IP address for the private NtC listener.
func (c *Config) PrivateBindAddr() string {
	return c.cfg.PrivateBindAddr
}

// RelayPort returns the source port for outbound connections.
func (c *Config) RelayPort() uint {
	return c.cfg.RelayPort
}

// PrivatePort returns the port for the private NtC listener.
func (c *Config) PrivatePort() uint {
	return c.cfg.PrivatePort
}

// MetricsPort returns the Prometheus metrics endpoint port.
func (c *Config) MetricsPort() uint {
	return c.cfg.MetricsPort
}

// DebugPort returns the pprof debug endpoint port. 0 disables the endpoint.
func (c *Config) DebugPort() uint {
	return c.cfg.DebugPort
}

// BlockfrostPort returns the Blockfrost API port. 0 disables the server.
func (c *Config) BlockfrostPort() uint {
	return internalconfig.APIPluginPort(c.cfg.Plugins.API.Blockfrost)
}

// UtxorpcPort returns the UTxO RPC gRPC API port. 0 disables the server.
func (c *Config) UtxorpcPort() uint {
	return internalconfig.APIPluginPort(c.cfg.Plugins.API.Utxorpc)
}

// MeshPort returns the Mesh (Rosetta) API port. 0 disables the server.
func (c *Config) MeshPort() uint {
	return internalconfig.APIPluginPort(c.cfg.Plugins.API.Mesh)
}

// BarkPort returns the Bark API port. 0 disables the server.
func (c *Config) BarkPort() uint {
	return c.cfg.BarkPort
}

// BarkBaseUrl returns the base URL for the Bark service.
func (c *Config) BarkBaseUrl() string {
	return c.cfg.BarkBaseUrl
}

// BarkBlockDownloadHosts returns the allowed Bark block-download origins.
func (c *Config) BarkBlockDownloadHosts() []string {
	return c.cfg.BarkBlockDownloadHosts
}

// BarkBlockDownloadAllowPrivateAddresses reports whether Bark RPC and block
// downloads may reach private, loopback, and other special-use addresses.
func (c *Config) BarkBlockDownloadAllowPrivateAddresses() bool {
	return c.cfg.BarkBlockDownloadAllowPrivateAddresses
}

// BarkOperatorCertificateFingerprints returns the client certificates pinned
// for Bark's database service.
func (c *Config) BarkOperatorCertificateFingerprints() []string {
	return slices.Clone(c.cfg.BarkOperatorCertificateFingerprints)
}

// BarkLifecycleEnabled reports whether Bark's remote node lifecycle service
// is explicitly enabled.
// BarkArchiveLookupsPerSecond returns the configured global ArchiveService
// lookup rate; zero means Bark's default.
func (c *Config) BarkArchiveLookupsPerSecond() int {
	return c.barkArchiveLookupsPerSecond
}

// BarkMaxRequestBytes returns the largest request message Bark reads; zero
// means unlimited.
func (c *Config) BarkMaxRequestBytes() int {
	return c.cfg.BarkMaxRequestBytes
}

// BarkArchiveCallerLookupsPerSecond returns the configured per-caller
// ArchiveService lookup rate; zero means Bark's default.
func (c *Config) BarkArchiveCallerLookupsPerSecond() int {
	return c.barkArchiveCallerLookupsPerSecond
}

func (c *Config) BarkLifecycleEnabled() bool {
	return c.cfg.BarkLifecycleEnabled
}

// BarkEventNodeID returns the configured EventService origin node ID, or
// empty when a random one is drawn for each run.
func (c *Config) BarkEventNodeID() string {
	return c.cfg.BarkEventNodeID
}

// BarkEventSources returns the nodes whose EventService this node follows.
func (c *Config) BarkEventSources() []BarkEventSource {
	return cloneBarkEventSources(c.cfg.BarkEventSources)
}

// cloneBarkEventSources copies the filter slices as well as the sources, so
// a caller's slice cannot change this node's filters after the fact.
func cloneBarkEventSources(sources []BarkEventSource) []BarkEventSource {
	if sources == nil {
		return nil
	}
	out := make([]BarkEventSource, len(sources))
	for i, src := range sources {
		src.EventTypes = slices.Clone(src.EventTypes)
		src.OriginNodeIDs = slices.Clone(src.OriginNodeIDs)
		out[i] = src
	}
	return out
}

// BarkLifecycleOperatorCertificateFingerprints returns the client
// certificates pinned for Bark's lifecycle service.
func (c *Config) BarkLifecycleOperatorCertificateFingerprints() []string {
	return slices.Clone(c.cfg.BarkLifecycleOperatorCertificateFingerprints)
}

// TlsCertFilePath returns the path to the TLS certificate for gRPC APIs.
func (c *Config) TlsCertFilePath() string {
	return c.cfg.TlsCertFilePath
}

// TlsKeyFilePath returns the path to the TLS key for gRPC APIs.
func (c *Config) TlsKeyFilePath() string {
	return c.cfg.TlsKeyFilePath
}

// APIConfig returns the shared api.tls policy defaults applied to
// every selected plugins.api.* provider unless overridden. See
// WithAPIConfig and ARCHITECTURE.md's "API security" section.
func (c *Config) APIConfig() internalconfig.APIConfig {
	return c.cfg.API
}

// IntersectTip returns whether to start chainsync at the current chain tip.
func (c *Config) IntersectTip() bool {
	return c.cfg.IntersectTip
}

// ValidateHistorical returns whether to validate all historical blocks.
func (c *Config) ValidateHistorical() bool {
	return c.cfg.ValidateHistorical
}

// StrictUtxoValidation returns whether to error out when a consumed UTxO cannot be found.
func (c *Config) StrictUtxoValidation() bool {
	return c.cfg.StrictUtxoValidation
}

// ShutdownTimeout returns the graceful shutdown timeout as a string duration.
func (c *Config) ShutdownTimeout() string {
	if c.cfg == nil {
		return ""
	}
	return c.cfg.ShutdownTimeout
}

// ShutdownTimeoutDuration parses the configured graceful shutdown timeout.
func (c *Config) ShutdownTimeoutDuration() (time.Duration, error) {
	if c.cfg == nil {
		return 0, nil
	}
	if c.cfg.ShutdownTimeout == "" {
		return 0, nil
	}
	return time.ParseDuration(c.cfg.ShutdownTimeout)
}

// LedgerCatchupTimeout returns the maximum wait time for ledger catchup.
func (c *Config) LedgerCatchupTimeout() string {
	return c.cfg.LedgerCatchupTimeout
}

// MempoolCapacity returns the mempool capacity in bytes.
func (c *Config) MempoolCapacity() int64 {
	return pluginInt64(c.cfg.Plugins.Mempool.Config["capacity"])
}

// EvictionWatermark returns the mempool eviction watermark (0.0-1.0).
func (c *Config) EvictionWatermark() float64 {
	return pluginFloat64(c.cfg.Plugins.Mempool.Config["evictionWatermark"])
}

// RejectionWatermark returns the mempool rejection watermark (0.0-1.0).
func (c *Config) RejectionWatermark() float64 {
	return pluginFloat64(c.cfg.Plugins.Mempool.Config["rejectionWatermark"])
}

func pluginInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case uint:
		if uint64(v) > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(v)
	case float64:
		return int64(v)
	default:
		return 0
	}
}

func pluginFloat64(value any) float64 {
	switch v := value.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	default:
		return 0
	}
}

// RunMode returns the operational mode (serve, load, dev, or leios).
func (c *Config) RunMode() internalconfig.RunMode {
	return c.cfg.RunMode
}

// StartEra returns the experimental direct startup era.
func (c *Config) StartEra() internalconfig.StartEra {
	return c.cfg.StartEra
}

// ImmutableDbPath returns the path to an external ImmutableDB for load mode.
func (c *Config) ImmutableDbPath() string {
	return c.cfg.ImmutableDbPath
}

// StorageMode returns the storage mode (core or api).
func (c *Config) StorageMode() string {
	return c.cfg.StorageMode
}

// StorageModeEnum returns the storage mode as the typed StorageMode.
func (c *Config) StorageModeEnum() StorageMode {
	return StorageMode(c.cfg.StorageMode)
}

// SetStorageMode updates the storage mode. This is used during validation
// when a mode-specific default must be applied.
func (c *Config) SetStorageMode(mode string) {
	c.cfg.StorageMode = mode
}

// DatabaseWorkers returns the number of database worker goroutines.
func (c *Config) DatabaseWorkers() int {
	return c.cfg.DatabaseWorkers
}

// DatabaseQueueSize returns the database task queue size.
func (c *Config) DatabaseQueueSize() int {
	return c.cfg.DatabaseQueueSize
}

// BackfillBatchSize returns the configured backfillBatchSize. The setting has
// no effect; it is kept so existing configurations keep loading.
func (c *Config) BackfillBatchSize() int {
	return c.cfg.BackfillBatchSize
}

// TargetNumberOfKnownPeers returns the target number of known peers.
func (c *Config) TargetNumberOfKnownPeers() int {
	return c.cfg.TargetNumberOfKnownPeers
}

// SetTargetNumberOfKnownPeers updates the known peers target.
// This is used when applying cardano-node config fallbacks.
func (c *Config) SetTargetNumberOfKnownPeers(n int) {
	c.cfg.TargetNumberOfKnownPeers = n
}

// TargetNumberOfEstablishedPeers returns the target number of established peers.
func (c *Config) TargetNumberOfEstablishedPeers() int {
	return c.cfg.TargetNumberOfEstablishedPeers
}

// SetTargetNumberOfEstablishedPeers updates the established peers target.
// This is used when applying cardano-node config fallbacks.
func (c *Config) SetTargetNumberOfEstablishedPeers(n int) {
	c.cfg.TargetNumberOfEstablishedPeers = n
}

// TargetNumberOfActivePeers returns the target number of active peers.
func (c *Config) TargetNumberOfActivePeers() int {
	return c.cfg.TargetNumberOfActivePeers
}

// SetTargetNumberOfActivePeers updates the active peers target.
// This is used when applying cardano-node config fallbacks.
func (c *Config) SetTargetNumberOfActivePeers(n int) {
	c.cfg.TargetNumberOfActivePeers = n
}

// TargetNumberOfRootPeers returns the target number of root peers.
func (c *Config) TargetNumberOfRootPeers() int {
	return c.cfg.TargetNumberOfRootPeers
}

// ActivePeersTopologyQuota returns the per-source quota for topology peers.
func (c *Config) ActivePeersTopologyQuota() int {
	return c.cfg.ActivePeersTopologyQuota
}

// ActivePeersGossipQuota returns the per-source quota for gossip peers.
func (c *Config) ActivePeersGossipQuota() int {
	return c.cfg.ActivePeersGossipQuota
}

// ActivePeersLedgerQuota returns the per-source quota for ledger peers.
func (c *Config) ActivePeersLedgerQuota() int {
	return c.cfg.ActivePeersLedgerQuota
}

// MinHotPeers returns the minimum hot peers before aggressive promotion.
func (c *Config) MinHotPeers() int {
	return c.cfg.MinHotPeers
}

// ReconcileInterval returns the peer governor reconciliation interval.
func (c *Config) ReconcileInterval() time.Duration {
	return c.cfg.ReconcileInterval
}

// InactivityTimeout returns the hot peer inactivity timeout.
func (c *Config) InactivityTimeout() time.Duration {
	return c.cfg.InactivityTimeout
}

// InboundWarmTarget returns the inbound warm peer target.
func (c *Config) InboundWarmTarget() int {
	return c.cfg.InboundWarmTarget
}

// InboundHotQuota returns the inbound hot peer quota.
func (c *Config) InboundHotQuota() int {
	return c.cfg.InboundHotQuota
}

// InboundMinTenure returns the minimum tenure before inbound promotion.
func (c *Config) InboundMinTenure() time.Duration {
	return c.cfg.InboundMinTenure
}

// InboundHotScoreThreshold returns the score threshold for inbound hot promotion.
func (c *Config) InboundHotScoreThreshold() float64 {
	return c.cfg.InboundHotScoreThreshold
}

// InboundPruneAfter returns the duration before pruning idle inbound connections.
func (c *Config) InboundPruneAfter() time.Duration {
	return c.cfg.InboundPruneAfter
}

// InboundDuplexOnlyForHot returns whether duplex is required for hot inbound.
func (c *Config) InboundDuplexOnlyForHot() bool {
	return c.cfg.InboundDuplexOnlyForHot
}

// InboundCooldown returns the cooldown period after inbound demotion.
func (c *Config) InboundCooldown() time.Duration {
	return c.cfg.InboundCooldown
}

// MaxConnectionsPerIP returns the max concurrent inbound connections per IP.
func (c *Config) MaxConnectionsPerIP() int {
	return c.cfg.MaxConnectionsPerIP
}

// MaxInboundConns returns the maximum total inbound connections.
func (c *Config) MaxInboundConns() int {
	return c.cfg.MaxInboundConns
}

// MaxNtCConns returns the maximum total node-to-client connections.
func (c *Config) MaxNtCConns() int {
	return c.cfg.MaxNtCConns
}

// MaxNtCConnectionsPerIP returns the maximum node-to-client connections per IP.
func (c *Config) MaxNtCConnectionsPerIP() int {
	return c.cfg.MaxNtCConnectionsPerIP
}

// Cache returns the cache configuration.
func (c *Config) Cache() internalconfig.CacheConfig {
	return c.cfg.Cache
}

// Chainsync returns the chainsync configuration.
func (c *Config) Chainsync() internalconfig.ChainsyncConfig {
	return c.cfg.Chainsync
}

// ChainsyncStallTimeoutDuration returns the parsed chainsync stall timeout.
func (c *Config) ChainsyncStallTimeoutDuration() time.Duration {
	if c.chainsyncStallTimeout != 0 {
		return c.chainsyncStallTimeout
	}
	if c.cfg.Chainsync.StallTimeout != "" {
		if d, err := time.ParseDuration(c.cfg.Chainsync.StallTimeout); err == nil {
			return d
		}
	}
	return 2 * time.Minute
}

// LocalStateQueryViewMaxLifetimeDuration returns the parsed LocalStateQuery
// snapshot lifetime, or zero when it is unset or unparsable so the consumer
// applies its own default.
func (c *Config) LocalStateQueryViewMaxLifetimeDuration() time.Duration {
	if c.localStateQueryViewMaxLifetime != 0 {
		return c.localStateQueryViewMaxLifetime
	}
	d, err := time.ParseDuration(c.cfg.LocalStateQueryViewMaxLifetime)
	if err != nil {
		return 0
	}
	return d
}

// GenesisBootstrap returns the Genesis bootstrap configuration.
func (c *Config) GenesisBootstrap() internalconfig.GenesisBootstrapConfig {
	cfg := c.cfg.GenesisBootstrap
	cfg.ControlGroups = topology.ClonePeerControlGroups(cfg.ControlGroups)
	return cfg
}

// ImmutableDB returns the ImmutableDB configuration.
func (c *Config) ImmutableDB() internalconfig.ImmutableDBConfig {
	return c.cfg.ImmutableDB
}

// HistoryExpiry returns the history expiry configuration.
func (c *Config) HistoryExpiry() internalconfig.HistoryExpiryConfig {
	return c.cfg.HistoryExpiry
}

// OffchainMetadata returns the off-chain metadata fetcher configuration.
func (c *Config) OffchainMetadata() internalconfig.OffchainMetadataConfig {
	return c.cfg.OffchainMetadata
}

// TokenRegistry returns the CIP-26 token registry sync configuration.
func (c *Config) TokenRegistry() internalconfig.TokenRegistryConfig {
	return c.cfg.TokenRegistry
}

// Logging returns the logging configuration.
func (c *Config) Logging() internalconfig.LoggingConfig {
	return c.cfg.Logging
}

// Midnight returns the Midnight indexer configuration.
func (c *Config) Midnight() internalconfig.MidnightConfig {
	return c.cfg.Midnight
}

// DMQ returns the DMQ stack configuration.
func (c *Config) DMQ() internalconfig.DMQConfig {
	return c.cfg.DMQ
}

// CORSAllowedOrigins returns the CORS allowed origins list.
func (c *Config) CORSAllowedOrigins() []string {
	return c.cfg.CORSAllowedOrigins
}

// API returns the shared api.tls policy defaults applied to
// every selected plugins.api.* provider. See WithAPIConfig.
func (c *Config) API() internalconfig.APIConfig {
	return c.cfg.API
}

// SlotsPerKESPeriod returns the number of slots per KES period.
func (c *Config) SlotsPerKESPeriod() uint64 {
	return c.cfg.SlotsPerKESPeriod
}

// MaxKESEvolutions returns the maximum number of KES key evolutions.
func (c *Config) MaxKESEvolutions() uint64 {
	return c.cfg.MaxKESEvolutions
}

// BlockProducer returns whether block production mode is enabled.
func (c *Config) BlockProducer() bool {
	return c.cfg.BlockProducer
}

// ShelleyVRFKey returns the path to the VRF signing key file.
func (c *Config) ShelleyVRFKey() string {
	return c.cfg.ShelleyVRFKey
}

// ShelleyKESKey returns the path to the KES signing key file.
func (c *Config) ShelleyKESKey() string {
	return c.cfg.ShelleyKESKey
}

// ShelleyOperationalCertificate returns the path to the operational certificate.
func (c *Config) ShelleyOperationalCertificate() string {
	return c.cfg.ShelleyOperationalCertificate
}

// BlockProducerPools returns a copy of the pools listed with
// WithBlockProducerPools, or nil when the single-pool settings are used.
func (c *Config) BlockProducerPools() []BlockProducerPool {
	if len(c.cfg.BlockProducerPools) == 0 {
		return nil
	}
	return slices.Clone(c.cfg.BlockProducerPools)
}

// ForgeSyncToleranceSlots returns the sync tolerance for block forging.
func (c *Config) ForgeSyncToleranceSlots() uint64 {
	return c.cfg.ForgeSyncToleranceSlots
}

// ForgeUpstreamStalenessSlots returns how far the newest locally authenticated
// frontier may trail the policy-approved upstream sync target before forging
// is skipped.
func (c *Config) ForgeUpstreamStalenessSlots() uint64 {
	return c.cfg.ForgeUpstreamStalenessSlots
}

// ForgeAppliedTipStalenessSlots returns the optional wall-clock age bound for
// newestKnown when a corroborated upstream target is available. Zero disables
// the bound; an unavailable target is not evidence of network progress.
func (c *Config) ForgeAppliedTipStalenessSlots() uint64 {
	return c.cfg.ForgeAppliedTipStalenessSlots
}

// ForgeEndorserBlockStalenessSlots returns how far a corroborated Leios
// endorser block may lead the ledger-applied tip before forging is skipped.
// 0 disables the bound.
func (c *Config) ForgeEndorserBlockStalenessSlots() uint64 {
	return c.cfg.ForgeEndorserBlockStalenessSlots
}

// ForgeEBSelectionReserve returns the slot time reserved for
// ranking-block assembly after endorser-block selection.
func (c *Config) ForgeEBSelectionReserve() time.Duration {
	return c.cfg.ForgeEBSelectionReserve
}

// ForgeEBMaxTxRefs returns the endorser-block transaction reference cap.
// Nil means unset, so the forger applies its built-in default; a non-nil 0
// disables the cap.
func (c *Config) ForgeEBMaxTxRefs() *uint64 {
	return c.cfg.ForgeEBMaxTxRefs
}

// ForgeEBMaxBytes returns the endorser-block referenced-bytes cap. Nil
// means unset; a non-nil 0 disables the cap.
func (c *Config) ForgeEBMaxBytes() *uint64 {
	return c.cfg.ForgeEBMaxBytes
}

// ForgeStaleGapThresholdSlots returns the stale gap threshold for warnings.
func (c *Config) ForgeStaleGapThresholdSlots() uint64 {
	return c.cfg.ForgeStaleGapThresholdSlots
}

// ValidateForgedBlock returns whether to self-validate forged blocks.
func (c *Config) ValidateForgedBlock(ctx context.Context) bool {
	return c.cfg.ValidateForgedBlock
}

// BlockPipelineEnabled returns whether the parallel block-decode pipeline is
// enabled.
func (c *Config) BlockPipelineEnabled() bool {
	return c.cfg.BlockPipelineEnabled
}

// BlockPipelineValidateEnabled returns whether VRF/KES and OpCert header
// cryptography is checked during block-pipeline replay.
func (c *Config) BlockPipelineValidateEnabled() bool {
	return c.cfg.BlockPipelineValidateEnabled
}

// LedgerPrefetchAheadEnabled returns whether next-block UTxO prefetching is
// enabled.
func (c *Config) LedgerPrefetchAheadEnabled() bool {
	return c.cfg.LedgerPrefetchAheadEnabled
}

// LedgerUtxoCheckpointEpochs returns how many epochs pass between live UTxO
// set checkpoints; zero writes none.
func (c *Config) LedgerUtxoCheckpointEpochs() int {
	return c.cfg.LedgerUtxoCheckpointEpochs
}

// LedgerUtxoCheckpointKeep returns how many live UTxO set checkpoints are
// retained.
func (c *Config) LedgerUtxoCheckpointKeep() int {
	return c.cfg.LedgerUtxoCheckpointKeep
}

// LedgerUtxoBlockCacheSize returns the live UTxO set's Badger block cache size
// in bytes; zero keeps Badger's default.
func (c *Config) LedgerUtxoBlockCacheSize() int64 {
	if c.cfg == nil {
		return 0
	}
	return c.cfg.LedgerUtxoBlockCacheSize
}

// LedgerUtxoMemTableSize returns the live UTxO set's Badger memtable size in
// bytes; zero keeps Badger's default.
func (c *Config) LedgerUtxoMemTableSize() int64 {
	if c.cfg == nil {
		return 0
	}
	return c.cfg.LedgerUtxoMemTableSize
}

// LedgerValidateAheadEnabled returns whether state-independent validation
// work runs ahead of the serial apply loop.
func (c *Config) LedgerValidateAheadEnabled() bool {
	return c.cfg.LedgerValidateAheadEnabled
}

// LedgerApplyRowBatchingEnabled returns the released row-batching setting,
// which no longer has an effect.
func (c *Config) LedgerApplyRowBatchingEnabled() bool {
	return c.cfg.LedgerApplyRowBatchingEnabled
}

// BlockfetchLowWatermarkEnabled returns whether the far-from-tip blockfetch
// low watermark is enabled.
func (c *Config) BlockfetchLowWatermarkEnabled() bool {
	return c.cfg.BlockfetchLowWatermarkEnabled
}

// LeiosVoteSigningKeyFile returns the path to the Leios vote signing key.
func (c *Config) LeiosVoteSigningKeyFile() string {
	return c.cfg.LeiosVoteSigningKeyFile
}

// LeiosPersistenceRetentionSlots returns the configured Leios historical-
// serving retention window. Zero means keep all history.
func (c *Config) LeiosPersistenceRetentionSlots() uint64 {
	return c.cfg.LeiosPersistenceRetentionSlots
}

// PeerSharing returns the peer sharing configuration.
func (c *Config) PeerSharing() *bool {
	return c.cfg.PeerSharing
}

// AdvertiseAddress returns the address shared with peers as this node's own.
func (c *Config) AdvertiseAddress() string {
	return c.cfg.AdvertiseAddress
}

// Mithril returns the Mithril bootstrap configuration.
func (c *Config) Mithril() MithrilConfig {
	return c.cfg.Mithril
}

// Logger returns the configured logger instance.
func (c *Config) Logger() *slog.Logger {
	return c.logger
}

// CardanoNodeConfig returns the loaded Cardano node configuration.
func (c *Config) CardanoNodeConfig() *cardano.CardanoNodeConfig {
	return c.cardanoNodeConfig
}

// genesisSelectionEligible reports whether the Genesis state machine runs at
// all: Genesis bootstrap is enabled, no explicit intersection is configured,
// and the Cardano node configuration does not name PraosMode. Whether the
// selector starts in Genesis mode additionally depends on the caught-up marker
// (see initialGenesisSelectionMode).
func (c *Config) genesisSelectionEligible() bool {
	return c.genesisBootstrap &&
		!c.intersectTip &&
		len(c.intersectPoints) == 0 &&
		!c.cardanoNodeConfig.PraosConsensusMode()
}

// WithGenesisSelectionResolved registers fn to receive the mode the chain
// selector actually starts in, once the node has resolved it from the
// configuration and the caught-up marker. It is called once per node start,
// before the selector is built.
func WithGenesisSelectionResolved(
	fn func(genesisSelectionMode bool),
) ConfigOptionFunc {
	return func(c *Config) { c.onGenesisSelectionResolved = fn }
}

// TopologyConfig returns the loaded topology configuration.
func (c *Config) TopologyConfig() *topology.TopologyConfig {
	return c.topologyConfig
}

// PrometheusRegistry returns the Prometheus registry for metrics.
func (c *Config) PrometheusRegistry() prometheus.Registerer {
	return c.promRegistry
}

// IntersectPoints returns the intersect points for chainsync.
func (c *Config) IntersectPoints() []ocommon.Point {
	return c.intersectPoints
}

// Listeners returns the configured listener configurations.
func (c *Config) Listeners() []ListenerConfig {
	return c.listeners
}

// Tracing returns whether OpenTelemetry tracing is enabled.
func (c *Config) Tracing() bool {
	return c.tracing
}

// TracingStdout returns whether tracing output goes to stdout.
func (c *Config) TracingStdout() bool {
	return c.tracingStdout
}

// TracingComplete reports whether unsampled lifecycle observations are enabled.
func (c *Config) TracingComplete() bool {
	return c.tracingComplete
}

// TracingEndpoint returns the OTLP HTTP collector URL, or empty to use the
// OTEL_EXPORTER_OTLP_* env vars.
func (c *Config) TracingEndpoint() string {
	return c.tracingEndpoint
}

// TracingServiceName returns the service.name resource attribute on spans.
func (c *Config) TracingServiceName() string {
	return c.tracingServiceName
}

// TracingSampleRatio returns the configured trace sampling ratio.
func (c *Config) TracingSampleRatio() float64 {
	return c.tracingSampleRatio
}

// LedgerPeerTarget returns the target number of ledger peers.
func (c *Config) LedgerPeerTarget() int {
	return c.ledgerPeerTarget
}

// LeiosPipelineTiming returns the Leios pipeline timing configuration.
func (c *Config) LeiosPipelineTiming() *leios.PipelineTiming {
	return c.leiosPipelineTiming
}
