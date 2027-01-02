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

package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

const (
	storageModeCore = "core"
	storageModeAPI  = "api"
)

// flagSpec declares a CLI flag bound to a Config field by dotted path.
// register installs the flag using a configuration snapshot for defaults.
// ApplyFlags calls apply only for explicitly set flags.
type flagSpec struct {
	field    string
	name     string
	register func(*pflag.FlagSet, *Config)
	apply    func(*pflag.FlagSet, *Config) error
}

// flagSpecs is the single source of truth for every Config CLI flag.
// Ordering controls --help output and error reporting precedence.
var flagSpecs = []flagSpec{
	// Core
	stringFlag(
		"Plugins.Storage.Blob.Provider",
		"blob",
		"b",
		"blob store provider",
	),
	stringFlag(
		"Plugins.Storage.Metadata.Provider",
		"metadata",
		"m",
		"metadata store provider",
	),
	stringFlag(
		"Plugins.Storage.Backup.Provider",
		"backup-provider",
		"",
		"external snapshot backup provider and destination URI scheme",
	),
	stringFlag("Plugins.Mempool.Provider", "mempool", "", "mempool provider"),
	stringFlag(
		"Plugins.Consensus.Provider",
		"consensus",
		"",
		"consensus provider",
	),
	stringFlag(
		"DatabasePath",
		"data-dir",
		"",
		"data directory for all storage plugins (overrides CARDANO_DATABASE_PATH)",
	),
	stringFlag("BindAddr", "bind-addr", "", "public bind address"),
	stringFlag("SocketPath", "socket-path", "", "path to UNIX socket file"),
	stringFlag(
		"SocketMode",
		"socket-mode",
		"",
		"octal permissions for the UNIX socket file",
	),
	transformStringFlag(
		"RunMode",
		"run-mode",
		"",
		"run mode: serve, load, dev, or leios",
		normalizeRunMode,
	),
	transformStringFlag(
		"StartEra",
		"start-era",
		"",
		"experimental start era: dijkstra",
		normalizeStartEra,
	),
	transformStringFlag(
		"StorageMode",
		"storage-mode",
		"",
		`storage mode: "core" (minimal) or "api" (full indexing)`,
		normalizeStorageMode,
	),
	stringFlag(
		"CardanoConfig",
		"cardano-config",
		"",
		"path to Cardano config file",
	),
	stringFlag("Topology", "topology", "", "path to topology file"),
	stringFlag(
		"ShutdownTimeout",
		"shutdown-timeout",
		"",
		"graceful shutdown timeout",
	),
	stringFlag(
		"LedgerCatchupTimeout",
		"ledger-catchup-timeout",
		"",
		"ledger catch-up timeout for load mode",
	),
	stringFlag(
		"LocalStateQueryViewMaxLifetime",
		"local-state-query-view-max-lifetime",
		"",
		"maximum lifetime of a local-state-query ledger snapshot",
	),
	stringFlag(
		"TlsCertFilePath",
		"tls-cert-file-path",
		"",
		"path to TLS certificate file",
	),
	stringFlag(
		"TlsKeyFilePath",
		"tls-key-file-path",
		"",
		"path to TLS private key file",
	),
	stringFlag(
		"ImmutableDbPath",
		"immutable-db-path",
		"",
		"path or http(s) URL of the ImmutableDB for load mode",
	),
	boolFlag("IntersectTip", "intersect-tip", "start from current tip"),
	boolFlag(
		"ValidateHistorical",
		"validate-historical",
		"validate historical blocks",
	),
	boolFlag(
		"StrictUtxoValidation",
		"strict-utxo-validation",
		"error instead of skipping when a consumed UTxO past the Mithril sync boundary cannot be found or recovered",
	),
	boolFlag(
		"SkipRewardLiveStakeBackfillCheck",
		"skip-reward-live-stake-backfill-check",
		"no effect; accepted so existing configurations still load",
	),
	boolFlag(
		"Tracing",
		"tracing",
		"enable OpenTelemetry tracing (configure destination with OTEL_EXPORTER_OTLP_* env vars)",
	),
	stringFlag(
		"TracingEndpoint",
		"tracing-endpoint",
		"",
		"OTLP HTTP collector URL for spans; setting it enables tracing (default: OTEL_EXPORTER_OTLP_* env vars)",
	),
	boolFlag(
		"TracingComplete",
		"tracing-complete",
		"record unsampled lifecycle observations with recording integrity checks",
	),
	intFlag(
		"TracingTransportCapacity",
		"tracing-transport-capacity",
		"maximum request-write records retained with complete tracing (1..1000000)",
	),
	stringFlag(
		"TracingServiceName",
		"tracing-service-name",
		"",
		"service.name resource attribute on exported spans",
	),
	float64Flag(
		"TracingSampleRatio",
		"tracing-sample-ratio",
		"fraction of new traces sampled, from 0 to 1",
	),
	stringSliceFlag(
		"TracingAlwaysSamplePools",
		"tracing-always-sample-pools",
		"pool IDs (bech32 or hex) whose blocks are always traced",
	),
	boolFlag(
		"TracingStdout",
		"tracing-stdout",
		"export traces to stdout instead of OTLP (requires --tracing; for debugging)",
	),

	// Networking
	// An explicitly empty --network is allowed: Validate() enforces
	// that network or networkMagic is set, so a magic-only invocation
	// can clear a configured network name.
	transformStringFlag(
		"Network",
		"network",
		"n",
		"Cardano network name (e.g. preview, preprod, mainnet)",
		func(v string) (string, error) {
			if v == "" {
				return v, nil
			}
			return v, ValidateNetworkName(v)
		},
	),
	uint32Flag("NetworkMagic", "network-magic", "network magic override"),
	uintFlag("RelayPort", "port", "relay/NtN port"),
	stringFlag(
		"PrivateBindAddr",
		"private-bind-addr",
		"",
		"private bind address",
	),
	uintFlag("PrivatePort", "private-port", "private/NtC port"),
	stringFlag(
		"MetricsBindAddr",
		"metrics-bind-addr",
		"",
		"metrics bind address (wildcard exposure requires an explicit override)",
	),
	uintFlag("MetricsPort", "metrics-port", "metrics port"),
	boolFlag(
		"LeaderScheduleEndpoint",
		"leader-schedule-endpoint",
		"serve GET /leader/schedule on the metrics listener; reveals when this producer forges, so keep the listener private",
	),
	stringFlag(
		"DebugBindAddr",
		"debug-bind-addr",
		"",
		"pprof bind address (wildcard exposure requires an explicit override)",
	),
	uintFlag("DebugPort", "debug-port", "debug pprof port (0 = disabled)"),
	uintFlag(
		"DebugMutexProfileFraction",
		"debug-mutex-profile-fraction",
		"sample 1 in N mutex contention events for the pprof mutex profile (0 = off; needs --debug-port)",
	),
	uintFlag(
		"DebugBlockProfileRate",
		"debug-block-profile-rate",
		"pprof block profile rate in ns blocked per sample (0 = off, 1 = every event; needs --debug-port)",
	),
	uintFlag(
		"HealthPort",
		"health-port",
		"liveness/readiness probe port (0 = disabled)",
	),
	uintFlag(
		"HealthReadyGapSlots",
		"health-ready-gap-slots",
		"slots the chain tip may trail the wall clock and still be ready",
	),
	boolPtrFlag(
		"PeerSharing",
		"peer-sharing",
		"enable peer sharing protocol (default: cardano-node config.json fallback for non-block-producers, else true; false for block producers)",
	),
	stringFlag(
		"AdvertiseAddress",
		"advertise-address",
		"",
		"public IP:port shared with peers as this node's own address (PeerSharing)",
	),

	// APIs
	stringFlag(
		"Plugins.API.Utxorpc.Provider",
		"utxorpc-provider",
		"",
		"UTxO RPC API provider",
	),
	stringFlag(
		"Plugins.API.Blockfrost.Provider",
		"blockfrost-provider",
		"",
		"Blockfrost API provider",
	),
	stringFlag(
		"Plugins.API.Kupo.Provider",
		"kupo-provider",
		"",
		"Kupo API provider",
	),
	stringFlag(
		"Plugins.API.Mesh.Provider",
		"mesh-provider",
		"",
		"Mesh API provider",
	),
	stringFlag(
		"Plugins.API.Mcp.Provider",
		"mcp-provider",
		"",
		"MCP API provider",
	),
	stringFlag(
		"Plugins.API.Ogmios.Provider",
		"ogmios-provider",
		"",
		"Ogmios API provider",
	),
	stringSliceFlag(
		"CORSAllowedOrigins",
		"cors-allowed-origins",
		"CORS allowed origins for API servers",
	),

	// API security (shared TLS defaults for every selected
	// plugins.api.* provider; see internal/apiconfig and
	// ARCHITECTURE.md's "API security" section). Explicit
	// plugins.api.<name>.config.tls fields override these per
	// provider.
	stringPtrFlag(
		"API.TLS.Mode",
		"api-tls-mode",
		`shared API TLS mode: "disabled" or "server" (unset: inherit provider setting, else disabled)`,
	),
	stringPtrFlag(
		"API.TLS.CertFilePath",
		"api-tls-cert-file-path",
		"shared API TLS certificate file path",
	),
	stringPtrFlag(
		"API.TLS.KeyFilePath",
		"api-tls-key-file-path",
		"shared API TLS private key file path",
	),
	boolPtrFlag(
		"OffchainMetadata.Enabled",
		"offchain-metadata-enabled",
		`run the off-chain metadata fetcher when storageMode is "api" (default true)`,
	),
	durationFlag(
		"OffchainMetadata.Interval",
		"offchain-metadata-interval",
		"off-chain metadata fetch interval (0 = default)",
	),
	durationFlag(
		"OffchainMetadata.RequestTimeout",
		"offchain-metadata-request-timeout",
		"off-chain metadata HTTP request timeout (0 = default)",
	),
	stringFlag(
		"OffchainMetadata.UserAgent",
		"offchain-metadata-user-agent",
		"",
		"off-chain metadata HTTP user agent (empty = default)",
	),
	stringFlag(
		"OffchainMetadata.IPFSGatewayURL",
		"offchain-metadata-ipfs-gateway-url",
		"",
		"IPFS gateway URL for off-chain metadata (empty = default)",
	),
	intFlag(
		"OffchainMetadata.BatchSize",
		"offchain-metadata-batch-size",
		"off-chain metadata rows to claim per pass (0 = default)",
	),
	int64Flag(
		"OffchainMetadata.MaxBytes",
		"offchain-metadata-max-bytes",
		"off-chain metadata max response bytes (0 = default)",
	),
	boolFlag(
		"OffchainMetadata.AllowPrivateAddresses",
		"offchain-metadata-allow-private-addresses",
		"allow off-chain metadata fetches to private, loopback, and link-local addresses",
	),
	boolFlag(
		"TokenRegistry.Enabled",
		"token-registry-enabled",
		`enable the CIP-26 token registry sync (requires storageMode "api")`,
	),
	stringFlag(
		"TokenRegistry.SourceURL",
		"token-registry-source-url",
		"",
		"CIP-26 token registry tarball URL (empty = select by network)",
	),
	stringFlag(
		"TokenRegistry.ManifestURL",
		"token-registry-manifest-url",
		"",
		"HTTPS URL of the signed CIP-26 snapshot manifest",
	),
	stringFlag(
		"TokenRegistry.TrustedManifestKey",
		"token-registry-trusted-manifest-key",
		"",
		"hex-encoded Ed25519 key trusted to sign token registry manifests",
	),
	durationFlag(
		"TokenRegistry.Interval",
		"token-registry-interval",
		"CIP-26 token registry sync interval (0 = default)",
	),
	durationFlag(
		"TokenRegistry.RequestTimeout",
		"token-registry-request-timeout",
		"CIP-26 token registry download timeout (0 = default)",
	),
	stringFlag(
		"TokenRegistry.UserAgent",
		"token-registry-user-agent",
		"",
		"CIP-26 token registry HTTP user agent (empty = default)",
	),
	int64Flag(
		"TokenRegistry.MaxBytes",
		"token-registry-max-bytes",
		"CIP-26 token registry max compressed download bytes (0 = default)",
	),
	int64Flag(
		"TokenRegistry.MaxDecompressedBytes",
		"token-registry-max-decompressed-bytes",
		"CIP-26 token registry max expanded archive bytes (0 = default)",
	),
	int64Flag(
		"TokenRegistry.MaxEntryBytes",
		"token-registry-max-entry-bytes",
		"CIP-26 token registry max bytes per mapping (0 = default)",
	),
	intFlag(
		"TokenRegistry.MaxArchiveEntries",
		"token-registry-max-archive-entries",
		"CIP-26 token registry max archive entries (0 = default)",
	),
	intFlag(
		"TokenRegistry.MaxAcceptedEntries",
		"token-registry-max-accepted-entries",
		"CIP-26 token registry max accepted mappings (0 = default)",
	),
	int64Flag(
		"TokenRegistry.MaxBatchBytes",
		"token-registry-max-batch-bytes",
		"CIP-26 token registry max retained batch bytes (0 = default)",
	),
	boolFlag(
		"TokenRegistry.StoreLogos",
		"token-registry-store-logos",
		"persist CIP-26 token registry logos (roughly 90% of registry bytes)",
	),
	boolFlag(
		"TokenRegistry.AllowPrivateAddresses",
		"token-registry-allow-private-addresses",
		"allow token registry sync from private, loopback, and link-local addresses",
	),
	boolFlag(
		"TokenRegistry.AllowRollback",
		"token-registry-allow-rollback",
		"allow a signed token registry manifest below the stored sequence",
	),
	boolFlag(
		"Midnight.Enabled",
		"midnight-enabled",
		`enable the Midnight indexer (requires storageMode "api")`,
	),
	boolFlag(
		"Midnight.ServerEnabled",
		"midnight-server-enabled",
		`enable the Midnight gRPC server (requires storageMode "api")`,
	),
	boolFlag(
		"Midnight.ReflectionEnabled",
		"midnight-reflection-enabled",
		"enable Midnight gRPC reflection",
	),
	uintFlag(
		"Midnight.Port",
		"midnight-port",
		"Midnight gRPC port (must be non-zero when the server is enabled)",
	),
	stringFlag(
		"Midnight.Host",
		"midnight-host",
		"",
		"Midnight gRPC listen address",
	),
	boolFlag(
		"DMQ.Enabled",
		"dmq-enabled",
		"run the CIP-0137 DMQ stack alongside the Cardano stack",
	),
	stringFlag("DMQ.Topic", "dmq-topic", "", "DMQ topic (only mithril)"),
	uint32Flag(
		"DMQ.NetworkMagic",
		"dmq-network-magic",
		"DMQ network magic override",
	),
	stringFlag(
		"DMQ.SocketPath",
		"dmq-socket-path",
		"",
		"Unix socket for local DMQ message submission and notification",
	),
	stringFlag(
		"DMQ.SocketMode",
		"dmq-socket-mode",
		"",
		"octal permissions for the local DMQ Unix socket",
	),
	uintFlag(
		"DMQ.MessageTTL",
		"dmq-message-ttl",
		"longest message expiry accepted, in seconds",
	),
	uintFlag(
		"DMQ.MinPoolMessageInterval",
		"dmq-min-pool-message-interval",
		"shortest time, in seconds, between one pool's messages announced to a peer; 0 disables",
	),
	uintFlag(
		"DMQ.MaxMempoolSize",
		"dmq-max-mempool-size",
		"DMQ message pool size limit, in megabytes",
	),
	uintFlag(
		"DMQ.N2NPort",
		"dmq-n2n-port",
		"DMQ peer listener port (0 = local clients only)",
	),
	stringFlag(
		"DMQ.ListenAddress",
		"dmq-listen-address",
		"",
		"DMQ peer listener IPv4 address (empty = no IPv4 listener)",
	),
	stringFlag(
		"DMQ.ListenIPv6Address",
		"dmq-listen-ipv6-address",
		"",
		"DMQ peer listener IPv6 address (empty = no IPv6 listener)",
	),
	stringFlag(
		"DMQ.TopologyFile",
		"dmq-topology-file",
		"",
		"dmq-node topology file naming the DMQ peers to dial",
	),
	uintFlag("DMQ.MinPeers", "dmq-min-peers", "DMQ peers to keep connected"),
	uintFlag("DMQ.MaxPeers", "dmq-max-peers", "most DMQ peers to connect to"),

	// Bark
	stringFlag("BarkBaseUrl", "bark-url", "", "Bark archive fallback base URL"),
	stringSliceFlag(
		"BarkBlockDownloadHosts",
		"bark-block-download-hosts",
		"allowed HTTPS origins for Bark block downloads (ports matched exactly)",
	),
	boolFlag(
		"BarkBlockDownloadAllowPrivateAddresses",
		"bark-block-download-allow-private-addresses",
		"allow Bark RPC and block downloads from private, loopback, and special-use addresses",
	),
	uintFlag("BarkPort", "bark-port", "Bark RPC port"),
	stringFlag(
		"BarkHost",
		"bark-host",
		"",
		"Bark RPC listen address (defaults to loopback-only when the database lifecycle service is enabled, all interfaces otherwise)",
	),
	stringFlag(
		"BarkClientCAFilePath",
		"bark-client-ca-file-path",
		"",
		"PEM CA bundle for client certificates of the Bark database, lifecycle and event publish services; needed when fingerprints or client common names are set",
	),
	stringFlag(
		"BarkTlsCertFilePath",
		"bark-tls-cert-file-path",
		"",
		"path to the TLS certificate Bark serves, paired with --bark-tls-key-file-path (defaults to --tls-cert-file-path)",
	),
	stringFlag(
		"BarkTlsKeyFilePath",
		"bark-tls-key-file-path",
		"",
		"path to the TLS private key Bark serves, paired with --bark-tls-cert-file-path (defaults to --tls-key-file-path)",
	),
	intFlag(
		"BarkArchiveMaxConcurrentFetches",
		"bark-archive-max-concurrent-fetches",
		"maximum concurrent Bark ArchiveService FetchBlock requests; requests over the limit are refused (0 = unlimited)",
	),
	intFlag(
		"BarkArchiveLookupsPerSecond",
		"bark-archive-lookups-per-second",
		"sustained Bark ArchiveService block lookups per second across all callers; a FetchBlock over budget is refused (0 = unlimited)",
	),
	intFlag(
		"BarkArchiveCallerLookupsPerSecond",
		"bark-archive-caller-lookups-per-second",
		"sustained Bark ArchiveService block lookups per second for one caller address or IPv6 /64 (0 = unlimited)",
	),
	intFlag(
		"BarkMaxRequestBytes",
		"bark-max-request-bytes",
		"largest Bark request message in bytes, compressed and decompressed (0 = unlimited)",
	),
	stringSliceFlag(
		"BarkOperatorCertificateFingerprints",
		"bark-operator-certificate-fingerprints",
		"SHA-256 fingerprints of client certificates allowed to call the Bark database service; empty with no common names allows anonymous callers",
	),
	stringSliceFlag(
		"BarkOperatorClientCommonNames",
		"bark-operator-client-common-names",
		"common names of CN-only client-auth certificates from the client CA allowed to call the Bark database service",
	),
	boolFlag(
		"BarkLifecycleEnabled",
		"bark-lifecycle-enabled",
		"enable Bark remote Stop, Restart, and GetStatus RPCs",
	),
	boolFlag(
		"BarkEventEnabled",
		"bark-event-enabled",
		"enable Bark EventService streaming of node events",
	),
	boolFlag(
		"BarkEventPublishEnabled",
		"bark-event-publish-enabled",
		"let Bark EventService accept Publish and PublishBatch",
	),
	stringSliceFlag(
		"BarkEventPublishOperatorCertificateFingerprints",
		"bark-event-publish-operator-certificate-fingerprints",
		"SHA-256 fingerprints of client certificates allowed to call Bark EventService Publish and PublishBatch; empty with no common names allows anonymous callers",
	),
	stringSliceFlag(
		"BarkEventPublishOperatorClientCommonNames",
		"bark-event-publish-operator-client-common-names",
		"common names of CN-only client-auth certificates from the client CA allowed to call Bark EventService Publish and PublishBatch",
	),
	stringFlag(
		"BarkEventNodeID",
		"bark-event-node-id",
		"",
		"origin node ID on Bark EventService events (empty = random per run)",
	),
	intFlag(
		"BarkEventBufferSize",
		"bark-event-buffer-size",
		"events Bark EventService keeps for resuming subscribers (0 = default)",
	),
	intFlag(
		"BarkEventMaxSubscribers",
		"bark-event-max-subscribers",
		"most concurrent Bark EventService streams (0 = unlimited)",
	),
	intFlag(
		"BarkEventMaxSubscribersPerClient",
		"bark-event-max-subscribers-per-client",
		"most concurrent Bark EventService streams per caller address (0 = unlimited)",
	),
	stringSliceFlag(
		"BarkLifecycleOperatorCertificateFingerprints",
		"bark-lifecycle-operator-certificate-fingerprints",
		"SHA-256 fingerprints of client certificates allowed to call the Bark lifecycle service; empty with no common names allows anonymous callers",
	),
	stringSliceFlag(
		"BarkLifecycleOperatorClientCommonNames",
		"bark-lifecycle-operator-client-common-names",
		"common names of CN-only client-auth certificates from the client CA allowed to call the Bark lifecycle service",
	),

	// History expiry
	boolFlag(
		"HistoryExpiry.Enabled",
		"history-expiry-enabled",
		"enable local immutable block history expiry",
	),
	durationFlag(
		"HistoryExpiry.Frequency",
		"history-expiry-frequency",
		"history expiry scan frequency",
	),

	// ImmutableDB
	intFlag(
		"ImmutableDB.PromoteBatch",
		"immutable-db-promote-batch",
		"blocks promoted to the ImmutableDB per step",
	),
	durationFlag(
		"ImmutableDB.PromoteFrequency",
		"immutable-db-promote-frequency",
		"how often block bodies are promoted to the ImmutableDB",
	),
	// Indexer
	uintFlag(
		"Indexer.MaxReadyLagBlocks",
		"indexer-max-ready-lag-blocks",
		"blocks the IndexerDB may trail the ledger tip before current-state endpoints and readiness report not ready",
	),

	// Koios reward-parity observer (one-off validation aid, not a
	// permanent subsystem)
	boolFlag(
		"KoiosParity.Enabled",
		"koios-parity-enabled",
		"validate closed-epoch reward state against Koios reference data as the node advances",
	),
	stringFlag(
		"KoiosParity.Network",
		"koios-parity-network",
		"",
		"Koios network to validate against: preview, preprod or mainnet (default: node's own --network)",
	),
	stringFlag(
		"KoiosParity.CachePath",
		"koios-parity-cache-path",
		"",
		"Koios reference cache.db path (default: {data-dir}/.koios/cache.db)",
	),
	stringFlag(
		"KoiosParity.APIKeyFile",
		"koios-parity-api-key-file",
		"",
		"file holding the Koios Bearer token",
	),
	stringFlag(
		"KoiosParity.BaseURL",
		"koios-parity-base-url",
		"",
		"Koios v1 API root override for a self-hosted instance (default: the public host for --koios-parity-network)",
	),
	boolFlag(
		"KoiosParity.AllowInsecureHTTP",
		"koios-parity-allow-insecure-http",
		"allow a plain-HTTP --koios-parity-base-url (local dev/test only; the API key is sent as a Bearer token)",
	),
	boolFlag(
		"KoiosParity.AllowPrivateAddresses",
		"koios-parity-allow-private-addresses",
		"allow a private, loopback, or special-use "+
			"--koios-parity-base-url (intentional private deployments only)",
	),
	boolFlag(
		"KoiosParity.Strict",
		"koios-parity-strict",
		"stop/cancel the node on the first tool error, local cache error or non-pass parity result (a reference_lag-only result or a Koios daily quota error never stops the node; an unavailable Koios stops it only after --koios-parity-unavailable-retry-limit consecutive attempts)",
	),
	intFlag(
		"KoiosParity.UnavailableRetryLimit",
		"koios-parity-unavailable-retry-limit",
		"consecutive attempts at one epoch's check that may fail because Koios is unavailable before strict mode stops the node (0 = default, 144, at least about 24 hours)",
	),
	intFlag(
		"KoiosParity.GraceHours",
		"koios-parity-grace-hours",
		"hours after an epoch closes during which a missing Dingo-side row is treated as sync lag, not a failure",
	),
	boolFlag(
		"KoiosParity.Accounts",
		"koios-parity-accounts",
		"also validate #3097 per-account exact reward parity for every epoch (default: true)",
	),
	intFlag(
		"KoiosParity.AccountChunkSize",
		"koios-parity-account-chunk-size",
		"max stake addresses per /account_reward_history request (0 = package default, 100)",
	),
	intFlag(
		"KoiosParity.AccountChunkMaxBytes",
		"koios-parity-account-chunk-max-bytes",
		"max encoded body size per /account_reward_history request (0 = package default, 4KiB)",
	),

	// Peer governance
	intFlag(
		"TargetNumberOfKnownPeers",
		"target-known-peers",
		"target number of known peers",
	),
	intFlag(
		"TargetNumberOfEstablishedPeers",
		"target-established-peers",
		"target number of established peers",
	),
	intFlag(
		"TargetNumberOfActivePeers",
		"target-active-peers",
		"target number of active peers",
	),
	intFlag(
		"TargetNumberOfRootPeers",
		"target-root-peers",
		"target number of root peers",
	),
	intFlag(
		"ActivePeersTopologyQuota",
		"active-peers-topology-quota",
		"active peers topology source quota",
	),
	intFlag(
		"ActivePeersGossipQuota",
		"active-peers-gossip-quota",
		"active peers gossip source quota",
	),
	intFlag(
		"ActivePeersLedgerQuota",
		"active-peers-ledger-quota",
		"active peers ledger source quota",
	),
	intFlag("MinHotPeers", "min-hot-peers", "minimum hot peers"),
	durationFlag(
		"ReconcileInterval",
		"reconcile-interval",
		"peer governor reconcile interval",
	),
	durationFlag(
		"InactivityTimeout",
		"inactivity-timeout",
		"peer governor inactivity timeout",
	),
	intFlag(
		"InboundWarmTarget",
		"inbound-warm-target",
		"inbound warm peer target",
	),
	intFlag("InboundHotQuota", "inbound-hot-quota", "inbound hot peer quota"),
	durationFlag(
		"InboundMinTenure",
		"inbound-min-tenure",
		"minimum inbound tenure before hot promotion",
	),
	float64Flag(
		"InboundHotScoreThreshold",
		"inbound-hot-score-threshold",
		"minimum inbound score for hot promotion",
	),
	durationFlag(
		"InboundPruneAfter",
		"inbound-prune-after",
		"inbound prune grace duration",
	),
	boolFlag(
		"InboundDuplexOnlyForHot",
		"inbound-duplex-only-for-hot",
		"restrict duplex inbound handling to hot peers",
	),
	durationFlag(
		"InboundCooldown",
		"inbound-cooldown",
		"inbound governance cooldown duration",
	),
	intFlag(
		"MaxConnectionsPerIP",
		"max-connections-per-ip",
		"max simultaneous connections per IP",
	),
	intFlag("MaxInboundConns", "max-inbound-conns", "max inbound connections"),
	intPtrFlag(
		"TxSubmissionMaxPerSecond",
		"tx-submission-max-per-second",
		"max transaction offers per second accepted from each peer (0 = no limit)",
	),
	intFlag(
		"MaxNtCConns",
		"max-ntc-conns",
		"max node-to-client connections (0 = unlimited)",
	),
	intFlag(
		"MaxTrustedLocalNtCConns",
		"max-trusted-local-ntc-conns",
		"max trusted local node-to-client connections (0 = unlimited)",
	),
	durationFlag(
		"TrustedNtCIdleTimeout",
		"trusted-ntc-idle-timeout",
		"close idle trusted local node-to-client connections after this duration (0 = no limit)",
	),
	intFlag(
		"MaxNtCConnectionsPerIP",
		"max-ntc-connections-per-ip",
		"max node-to-client connections per IP (0 = unlimited)",
	),

	// Plugin store
	stringFlag(
		"PluginStore.Dir",
		"plugin-dir",
		"",
		"directory for installed external plugins",
	),
	stringFlag(
		"PluginStore.LockFile",
		"plugin-lock-file",
		"",
		"path of plugins.lock (default <plugin-dir>/plugins.lock)",
	),
	boolFlag(
		"PluginStore.AllowDev",
		"plugin-allow-dev",
		"allow file:// plugin providers that skip installation and signature verification",
	),
	stringFlag(
		"PluginStore.Trust.TrustedRoot",
		"plugin-trusted-root",
		"",
		"Sigstore trusted_root.json for offline plugin signature verification",
	),

	// Cache
	intFlag(
		"Cache.HotUtxoEntries",
		"cache-hot-utxo-entries",
		"hot UTxO cache entry limit",
	),
	intFlag(
		"Cache.HotTxEntries",
		"cache-hot-tx-entries",
		"hot TX cache entry limit",
	),
	int64Flag(
		"Cache.HotTxMaxBytes",
		"cache-hot-tx-max-bytes",
		"hot TX cache max bytes",
	),
	intFlag(
		"Cache.BlockLRUEntries",
		"cache-block-lru-entries",
		"block LRU cache entry limit",
	),
	intFlag(
		"Cache.WarmupBlocks",
		"cache-warmup-blocks",
		"cache warmup block count",
	),
	boolFlag(
		"Cache.WarmupSync",
		"cache-warmup-sync",
		"wait for cache warmup before serving",
	),

	// Chainsync
	intFlag(
		"Chainsync.MaxClients",
		"chainsync-max-clients",
		"max chainsync clients",
	),
	stringFlag(
		"Chainsync.StallTimeout",
		"chainsync-stall-timeout",
		"",
		"chainsync stall timeout",
	),
	stringFlag(
		"Chainsync.Strategy",
		"chainsync-strategy",
		"",
		"chainsync header sync strategy (primary|parallel|round-robin)",
	),

	// Genesis bootstrap
	boolFlag(
		"GenesisBootstrap.Enabled",
		"genesis-bootstrap-enabled",
		"enable Genesis bootstrap mode when starting from origin",
	),
	uint64Flag(
		"GenesisBootstrap.WindowSlots",
		"genesis-bootstrap-window-slots",
		"Genesis density comparison window in slots (0 derives from Shelley genesis 3k/f)",
	),
	intFlag(
		"GenesisBootstrap.PromotionMinDiversityGroups",
		"genesis-bootstrap-promotion-min-diversity-groups",
		"minimum diversity groups preferred during Genesis bootstrap peer promotion",
	),
	intFlag(
		"GenesisBootstrap.CorroborationPeers",
		"genesis-bootstrap-corroboration-peers",
		"independent peers that must corroborate a fast source before it drives Genesis selection (default 0, which disables the gate)",
	),
	boolFlag(
		"GenesisBootstrap.ChainSyncJumping",
		"genesis-csj",
		"use ChainSync Jumping while Genesis selection is active: one identified outbound hot peer streams headers and the other outbound hot peers vouch for it by MsgFindIntersect",
	),
	boolFlag(
		"GenesisBootstrap.LimitOnPatienceEnabled",
		"genesis-bootstrap-limit-on-patience-enabled",
		"disconnect ChainSync peers that deliver advertised progress too slowly during Genesis sync",
	),
	uint64Flag(
		"GenesisBootstrap.LimitOnPatienceCapacity",
		"genesis-bootstrap-limit-on-patience-capacity",
		"Genesis Limit on Patience bucket capacity in tokens (0 uses the default of 1000)",
	),
	uint64Flag(
		"GenesisBootstrap.LimitOnPatienceRate",
		"genesis-bootstrap-limit-on-patience-rate",
		"Genesis Limit on Patience leak rate in tokens per second (0 uses the default of 5)",
	),

	// Logging
	transformStringFlag(
		"Logging.Format",
		"logging-format",
		"",
		"log output format: text (default) or json",
		normalizeLoggingValue,
	),
	transformStringFlag(
		"Logging.Level",
		"logging-level",
		"",
		"log level: debug, info (default), warn, or error",
		normalizeLoggingValue,
	),

	// Database workers and API backfill
	intFlag(
		"DatabaseWorkers",
		"db-workers",
		"database worker pool worker count",
	),
	intFlag(
		"DatabaseQueueSize",
		"db-queue-size",
		"database worker pool task queue size",
	),
	intFlag(
		"BackfillBatchSize",
		"backfill-batch-size",
		"accepted for configuration compatibility; has no effect",
	),
	boolFlag(
		"BlockPipelineEnabled",
		"block-pipeline-enabled",
		"decode blocks in the chainsync replay loop with a parallel worker pool instead of serially (not consensus-affecting; default on in core mode except Musashi)",
	),
	boolFlag(
		"BlockPipelineValidateEnabled",
		"block-pipeline-validate-enabled",
		"also VRF/KES-validate blocks in the block-pipeline replay loop with a parallel worker pool (requires block-pipeline-enabled; default off)",
	),
	boolFlag(
		"LedgerPrefetchAheadEnabled",
		"ledger-prefetch-ahead-enabled",
		"prefetch the next block's input UTxOs from a read-only transaction while the current block applies, for validated blocks only (not consensus-affecting; default on)",
	),
	intFlag(
		"LedgerUtxoCheckpointEpochs",
		"ledger-utxo-checkpoint-epochs",
		"write a checkpoint of the live UTxO set at an epoch boundary every this many epochs, for recovery when its journal cannot bring it to the ledger; 0 writes none (default 1)",
	),
	intFlag(
		"LedgerUtxoCheckpointKeep",
		"ledger-utxo-checkpoint-keep",
		"how many live UTxO set checkpoints to retain (default 2)",
	),
	int64Flag(
		"LedgerUtxoBlockCacheSize",
		"ledger-utxo-block-cache-size",
		"live UTxO set Badger block cache size in bytes; 0 keeps Badger's default of 256 MiB",
	),
	int64Flag(
		"LedgerUtxoMemTableSize",
		"ledger-utxo-mem-table-size",
		"live UTxO set Badger memtable size in bytes, at least 6990507; 0 keeps Badger's default of 64 MiB",
	),
	boolFlag(
		"LedgerValidateAheadEnabled",
		"ledger-validate-ahead-enabled",
		"verify the witness signatures of a block-apply chunk's validated blocks on worker goroutines while earlier blocks apply (not consensus-affecting; default on)",
	),

	boolFlag(
		"LedgerApplyRowBatchingEnabled",
		"ledger-apply-row-batching-enabled",
		"accepted for released configurations; has no effect",
	),

	boolFlag(
		"BlockfetchLowWatermarkEnabled",
		"blockfetch-low-watermark-enabled",
		"start blockfetch once one range of headers is queued while far from the peer tip, instead of waiting for four ranges; the header queue capacity is unchanged (not consensus-affecting; default off)",
	),

	// Block production
	boolFlag("BlockProducer", "block-producer", "enable block production mode"),
	stringFlag(
		"ShelleyVRFKey",
		"shelley-vrf-key",
		"",
		"path to Shelley VRF signing key",
	),
	stringFlag(
		"ShelleyKESKey",
		"shelley-kes-key",
		"",
		"path to Shelley KES signing key",
	),
	stringFlag(
		"ShelleyOperationalCertificate",
		"shelley-opcert",
		"",
		"path to Shelley operational certificate",
	),
	stringFlag(
		"ShelleyKESAgentSocket",
		"shelley-kes-agent-socket",
		"",
		"path to a bursa KES agent service socket; sources the KES signing key from the agent instead of --shelley-kes-key (VRF key and opcert flags still apply)",
	),
	stringFlag(
		"ShelleyKESAgentMode",
		"shelley-kes-agent-mode",
		"",
		"KES agent service mode: serve-key (default) or sign",
	),
	stringFlag(
		"ShelleyKESAgentAddress",
		"shelley-kes-agent-address",
		"",
		"host:port of a bursa KES agent's remote sign listener; implies sign mode. TLS 1.3 by default (mutual TLS only when a client certificate is set); --shelley-kes-agent-plaintext selects plain TCP",
	),
	stringSliceFlag(
		"ShelleyKESAgentAddresses",
		"shelley-kes-agent-addresses",
		"ordered host:port list of bursa KES agent remote sign listeners; signs through the first that admits this node and moves to the next when a sign fails on the link (replaces --shelley-kes-agent-address)",
	),
	stringFlag(
		"ShelleyKESAgentClientCertFile",
		"shelley-kes-agent-client-cert-file",
		"",
		"path to this node's PEM TLS client certificate for the remote KES agent",
	),
	stringFlag(
		"ShelleyKESAgentClientKeyFile",
		"shelley-kes-agent-client-key-file",
		"",
		"path to this node's PEM TLS client key for the remote KES agent",
	),
	stringFlag(
		"ShelleyKESAgentServerSPKISHA256",
		"shelley-kes-agent-server-spki-sha256",
		"",
		"hex SHA-256 of the remote KES agent's TLS server key (SubjectPublicKeyInfo), logged by the agent as server_spki_sha256",
	),
	stringFlag(
		"ShelleyKESAgentCAFile",
		"shelley-kes-agent-ca-file",
		"",
		"path to a PEM CA bundle that verifies the remote KES agent's TLS server certificate in place of the system roots; reloaded when it changes",
	),
	boolFlag(
		"ShelleyKESAgentPlaintext",
		"shelley-kes-agent-plaintext",
		"run the remote KES agent link over plain TCP",
	),
	stringFlag(
		"ShelleyKESAgentProfile",
		"shelley-kes-agent-profile",
		"",
		"remote KES agent profile to sign for, named when the agent admits a session",
	),
	boolFlag(
		"ShelleyKESAgentShared",
		"shelley-kes-agent-shared",
		"require a live upstream before using this sign-mode KES agent because another producer shares it",
	),
	durationFlag(
		"ShelleyKeyWatchInterval",
		"shelley-key-watch-interval",
		"poll the block producer credential files at this interval and reload them in place on a change; applies with local key files or a KES agent in sign mode, ignored in serve-key mode (0 disables; otherwise at least 1s)",
	),
	durationFlag(
		"ShelleyKESAgentSignTimeout",
		"shelley-kes-agent-sign-timeout",
		"timeout for one sign-mode KES agent round trip; must stay below a slot (0 uses the 500ms default)",
	),
	uint64Flag(
		"SlotsPerKESPeriod",
		"slots-per-kes-period",
		"slots per KES period",
	),
	uint64Flag(
		"MaxKESEvolutions",
		"max-kes-evolutions",
		"maximum KES evolutions before certificate rotation",
	),
	uint64Flag(
		"ForgeSyncToleranceSlots",
		"forge-sync-tolerance-slots",
		"max slots behind tip before skipping block forging",
	),
	uint64Flag(
		"ForgeStaleGapThresholdSlots",
		"forge-stale-gap-threshold-slots",
		"slot gap threshold for stale slot clock alerts",
	),
	uint64Flag(
		"ForgeUpstreamStalenessSlots",
		"forge-upstream-staleness-slots",
		"max slots the newest locally authenticated frontier may trail the policy-approved upstream target before skipping block forging",
	),
	uint64Flag(
		"ForgeAppliedTipStalenessSlots",
		"forge-applied-tip-staleness-slots",
		"maximum slot lag for the applied tip when a corroborated upstream target exists (0 disables)",
	),
	uint64Flag(
		"ForgeEndorserBlockStalenessSlots",
		"forge-endorser-block-staleness-slots",
		"max slots a corroborated Leios endorser block may lead the ledger-applied tip before skipping block forging (0 disables)",
	),
	durationFlag(
		"ForgeEBSelectionReserve",
		"forge-eb-selection-reserve",
		"slot time reserved for ranking-block assembly after Leios endorser-block selection",
	),
	uint64PtrFlag(
		"ForgeEBMaxTxRefs",
		"forge-eb-max-tx-refs",
		"maximum transaction references in a forged Leios endorser block (0 = unlimited)",
	),
	uint64PtrFlag(
		"ForgeEBMaxBytes",
		"forge-eb-max-bytes",
		"maximum total referenced transaction bytes in a forged Leios endorser block (0 = unlimited)",
	),
	boolFlag(
		"ValidateForgedBlock",
		"validate-forged-block",
		"validate forged blocks before adoption and diffusion (header crypto, body hash, per-tx ledger rules)",
	),
	boolFlag(
		"PlannerStatsRefreshEnabled",
		"planner-stats-refresh-enabled",
		"keep SQLite planner statistics current with a bounded ANALYZE at startup and after epoch rollovers",
	),

	boolFlag(
		"CIP0203Enabled",
		"cip-0203-enabled",
		"include the build version in forged block headers (CIP-0203)",
	),

	// CIP-23 minimum pool margin / minimum variable fee (consensus-affecting; default 0 = off)
	uintFlag(
		"MinPoolMargin",
		"min-pool-margin",
		"CIP-23 minimum pool margin in basis points [0,10000] (150 = 1.5%); 0 disables (enable only where every node also enables it)",
	),
	// CIP-0163 full-pot reward distribution (consensus-affecting; default off)
	boolFlag(
		"FullPotRewardsEnabled",
		"full-pot-rewards-enabled",
		"enable CIP-0163 full-pot reward distribution (custom networks only unless explicitly unsafe)",
	),
	boolFlag(
		"UnsafeFullPotRewardsOnStandardNetworks",
		"unsafe-full-pot-rewards-on-standard-networks",
		"allow CIP-0163 full-pot rewards on predefined standard networks; consensus-breaking unless the network has adopted it",
	),
	// CIP-0163 reward-account inactivity expiry (consensus-affecting; default off)
	boolFlag(
		"DelegatorInactivityEnabled",
		"delegator-inactivity-enabled",
		"enable CIP-0163 reward-account inactivity expiry (only where every node also enables it)",
	),
	uint64Flag(
		"DelegatorInactivity",
		"delegator-inactivity",
		"CIP-0163 inactivity window in epochs, in [1,10000] (used when delegator-inactivity-enabled)",
	),

	// Experimental pre-Dijkstra CIP-50 override (consensus-affecting; default off)
	boolFlag(
		"PledgeLeverageEnabled",
		"pledge-leverage-enabled",
		"enable the experimental pre-Dijkstra pledge-leverage cap (match across local-network nodes)",
	),
	uintFlag(
		"PledgeLeverage",
		"pledge-leverage",
		"experimental pre-Dijkstra max pledge leverage L in [1,10000]",
	),

	// Leios voting (experimental)
	uint64Flag(
		"LeiosPersistenceRetentionSlots",
		"leios-persistence-retention-slots",
		"slots of uncertified Leios persistence to retain (0 prunes behind the immutable tip)",
	),
	stringFlag(
		"LeiosVoteSigningKeyFile",
		"leios-vote-signing-key-file",
		"",
		"path to a Cardano text-envelope BLS12-381 Leios vote signing key, a JSON array of such envelopes, or a legacy raw hex scalar",
	),
	// Mithril
	boolFlag(
		"Mithril.Enabled",
		"mithril-enabled",
		"sync from Mithril inside serve while behind the certified tip",
	),
	intFlag(
		"Mithril.WindowChunks",
		"mithril-window-chunks",
		"maximum immutable chunks on disk during node-managed Mithril sync",
	),
	intFlag(
		"Mithril.BatchChunks",
		"mithril-batch-chunks",
		"immutable chunks applied per ledger batch during node-managed Mithril sync",
	),
	intFlag(
		"Mithril.DownloadWorkers",
		"mithril-download-workers",
		"concurrent chunk downloads during node-managed Mithril sync",
	),
	uint64Flag(
		"Mithril.MinGapChunks",
		"mithril-min-gap-chunks",
		"minimum certified chunks ahead of the applied tip to start node-managed Mithril sync",
	),
	durationFlag(
		"Mithril.CheckInterval",
		"mithril-check-interval",
		"how often a live node re-checks the Mithril aggregator for a gap",
	),
	durationFlag(
		"Mithril.RetryBackoff",
		"mithril-retry-backoff",
		"wait after a Mithril failure before retrying node-managed sync",
	),
	stringFlag(
		"Mithril.AggregatorURL",
		"mithril-aggregator-url",
		"",
		"Mithril aggregator URL override",
	),
	stringFlag(
		"Mithril.Backend",
		"mithril-backend",
		"",
		"Mithril artifact backend: v2 (incremental database; empty selects v2)",
	),
	stringFlag(
		"Mithril.PinnedDigest",
		"mithril-pinned-digest",
		"",
		"Mithril artifact identity for a fresh bootstrap: a Cardano database artifact hash",
	),
	stringFlag(
		"Mithril.DownloadDir",
		"mithril-download-dir",
		"",
		"Mithril snapshot download directory",
	),
	stringFlag(
		"Mithril.DownloadIdleTimeout",
		"mithril-download-idle-timeout",
		"",
		"Mithril snapshot download idle timeout",
	),
	intFlag(
		"Mithril.DownloadMaxIdleRetries",
		"mithril-download-max-idle-retries",
		"Mithril snapshot download idle retries without progress",
	),
	int64Flag(
		"Mithril.DownloadMaxBytes",
		"mithril-download-max-bytes",
		"Mithril per-object compressed download limit in bytes (0 uses built-in limits)",
	),
	boolFlag(
		"Mithril.CleanupAfterLoad",
		"mithril-cleanup-after-load",
		"cleanup Mithril files after load",
	),
	boolFlag(
		"Mithril.VerifyCertificates",
		"mithril-verify-certs",
		"verify Mithril certificate chains",
	),
	boolFlag(
		"Mithril.AllowInsecureHTTP",
		"mithril-allow-insecure-http",
		"allow plain-HTTP Mithril aggregator/artifact URLs (local dev/test only)",
	),
	boolFlag(
		"Mithril.Signer.Enabled",
		"mithril-signer-enabled",
		"run the Mithril signer",
	),
	stringFlag(
		"Mithril.Signer.KESKey",
		"mithril-signer-kes-key",
		"",
		"Mithril signer KES signing key file (must match the block producer's when both run)",
	),
	stringFlag(
		"Mithril.Signer.OperationalCert",
		"mithril-signer-operational-cert",
		"",
		"Mithril signer operational certificate file (must match the block producer's when both run)",
	),
	stringFlag(
		"Mithril.Signer.ColdVKey",
		"mithril-signer-cold-vkey",
		"",
		"Mithril signer cold verification key file",
	),
	stringFlag(
		"Mithril.Signer.STMKey",
		"mithril-signer-stm-key",
		"",
		"file holding the Mithril signer's own signing key, created on first start",
	),
	stringFlag(
		"Mithril.Signer.AggregatorEndpoint",
		"mithril-signer-aggregator-endpoint",
		"",
		"Mithril aggregator the signer registers with and submits to",
	),

	uintFlag(
		"Mithril.Server.Port",
		"mithril-server-port",
		"port for the Mithril snapshot artifact server",
	),
	stringFlag(
		"Mithril.Server.PublicBaseURL",
		"mithril-server-public-base-url",
		"",
		"public HTTPS origin used in snapshot locations (HTTP only on loopback)",
	),
	stringFlag(
		"Mithril.Server.ArtifactStore",
		"mithril-server-artifact-store",
		"",
		"Mithril artifact store: directory, s3://bucket/prefix or gcs://bucket/prefix",
	),
	stringFlag(
		"Mithril.Server.RedirectBaseURL",
		"mithril-server-redirect-base-url",
		"",
		"redirect Mithril archive requests to this base URL instead of streaming them",
	),
	intFlag(
		"Mithril.Server.KeepSnapshots",
		"mithril-server-keep-snapshots",
		"newest Mithril snapshots to keep after producing one (0 keeps all)",
	),
	stringFlag(
		"Mithril.Server.AncillarySigningKeyFile",
		"mithril-server-ancillary-signing-key-file",
		"",
		"path to the Ed25519 key signing produced ancillary manifests",
	),
	boolFlag(
		"Mithril.Server.TLSEnabled",
		"mithril-server-tls-enabled",
		"serve the Mithril artifact server over HTTPS with the shared TLS certificate",
	),
	boolFlag(
		"Mithril.Server.Aggregator.Enabled",
		"mithril-aggregator-enabled",
		"collect signer registrations and signatures and certify stored snapshots",
	),
	uint64Flag(
		"Mithril.Server.Aggregator.Epoch",
		"mithril-aggregator-epoch",
		"epoch Mithril signers register for",
	),
	uint64Flag(
		"Mithril.Server.Aggregator.K",
		"mithril-aggregator-k",
		"Mithril STM quorum of lottery indices",
	),
	uint64Flag(
		"Mithril.Server.Aggregator.M",
		"mithril-aggregator-m",
		"Mithril STM lottery size",
	),
	float64Flag(
		"Mithril.Server.Aggregator.PhiF",
		"mithril-aggregator-phi-f",
		"Mithril STM lottery win probability",
	),
	stringFlag(
		"Mithril.Server.Aggregator.GenesisSigningKeyFile",
		"mithril-aggregator-genesis-signing-key-file",
		"",
		"file holding the Ed25519 Mithril genesis signing key",
	),
	stringFlag(
		"Mithril.Server.Aggregator.StakeDistributionFile",
		"mithril-aggregator-stake-distribution-file",
		"",
		"JSON file mapping each Mithril signer's pool ID to its stake and verification key",
	),
	float64Flag(
		"Mithril.Server.Aggregator.CloseStakeFraction",
		"mithril-aggregator-close-stake-fraction",
		"share of total stake that must be registered before closing the signer set, in (0, 1] (0 means 2/3)",
	),
	stringFlag(
		"Mithril.Server.Aggregator.OperatorTokenFile",
		"mithril-aggregator-operator-token-file",
		"",
		"legacy compatibility setting; ignored",
	),

	// Database lifecycle (snapshot/restore/truncate)
	boolFlag(
		"DatabaseLifecycle.SnapshotEnabled",
		"db-snapshot-enabled",
		"capture automatic database snapshots at epoch boundaries",
	),
	stringFlag(
		"DatabaseLifecycle.SnapshotDir",
		"db-snapshot-dir",
		"",
		"local filesystem directory for automatic database snapshots",
	),
	stringFlag(
		"DatabaseLifecycle.SnapshotCloudDestination",
		"db-snapshot-cloud-destination",
		"",
		"optional cloud destination to additionally mirror every snapshot to (s3://bucket/prefix or gcs://bucket/prefix); requires the dingo_extra_plugins build tag",
	),
	stringFlag(
		"DatabaseLifecycle.SnapshotCloudDestinationPrefix",
		"db-snapshot-cloud-destination-prefix",
		"",
		"additional path segment appended to the cloud destination before each snapshot's ID; set to a distinct value per node when multiple nodes share one cloud destination",
	),
	intFlag(
		"DatabaseLifecycle.SnapshotRetention",
		"db-snapshot-retention",
		"number of automatic snapshots to retain (0 = keep all)",
	),
	intFlag(
		"DatabaseLifecycle.SnapshotEveryNEpochs",
		"db-snapshot-every-n-epochs",
		"capture an automatic snapshot every N epoch boundaries",
	),
	stringFlag(
		"DatabaseLifecycle.SnapshotTrustKeyFile",
		"db-snapshot-trust-key-file",
		"",
		"file holding the shared secret that authenticates snapshot manifests; snapshots are signed with it and restores require it to verify",
	),
	durationFlag(
		"DatabaseLifecycle.SnapshotMaxCommitPause",
		"db-snapshot-max-commit-pause",
		"cancel a snapshot still holding the commit barrier after this long (default 30s; 0 = no bound)",
	),
}

// RegisterFlags registers persistent CLI flags for every Config field.
func RegisterFlags(cmd *cobra.Command) {
	flags := cmd.PersistentFlags()
	flags.SortFlags = false
	// One snapshot for the whole loop. GetConfig deep-copies, so calling it
	// per flag would deep-clone the config once per registered flag.
	defaults := GetConfig()
	for _, spec := range flagSpecs {
		spec.register(flags, defaults)
	}
}

// ApplyFlags writes explicitly set flags back to cfg. Flags the user did
// not pass are ignored so YAML and env-var values survive.
func ApplyFlags(cmd *cobra.Command, cfg *Config) error {
	if cfg == nil {
		return errors.New("nil config")
	}
	flags := cmd.Root().PersistentFlags()
	if err := applyChangedFlags(flags, cfg); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.namedChains)) {
		chainCfg := cfg.namedChains[name]
		if chainCfg == nil {
			return fmt.Errorf("chains.%s has no configuration", name)
		}
		if err := applyChangedFlags(flags, chainCfg); err != nil {
			return fmt.Errorf("chains.%s: %w", name, err)
		}
	}
	configMu.Lock()
	globalConfig = cloneConfig(cfg)
	configMu.Unlock()
	// Topology is not resolved here: Network and Topology are final at
	// this point, but the merged configuration has not been validated
	// yet, so cmd/dingo loads topology once after ApplyDefaults and
	// Validate.
	return nil
}

func applyChangedFlags(flags *pflag.FlagSet, cfg *Config) error {
	if cfg == nil {
		return errors.New("nil config")
	}
	previousNetwork := cfg.Network
	for _, spec := range flagSpecs {
		if !flags.Changed(spec.name) {
			continue
		}
		if err := spec.apply(flags, cfg); err != nil {
			return err
		}
		// Only tracked fields, per provenance's documented contract: this loop
		// walks every registered flag, and recording the rest would fill the
		// map with entries nothing reads.
		if isProvenanceField(spec.field) {
			cfg.recordProvenance(spec.field, SourceFlag)
		}
	}
	if err := applySecretFileFlags(flags, cfg); err != nil {
		return err
	}
	// Preview is only a default. Resolve a supplied magic after merging
	// all sources, before topology and genesis use the name. Leave its
	// provenance implicit so an existing database can still supply it.
	if cfg.Network == ouroboros.NetworkCardanoPreview.Name &&
		!cfg.provenance.IsExplicit("Network") &&
		cfg.provenance.IsExplicit("NetworkMagic") && cfg.NetworkMagic != 0 {
		cfg.Network = ""
		if known, ok := ouroboros.NetworkByNetworkMagic(cfg.NetworkMagic); ok {
			cfg.Network = known.Name
		}
	}
	ReapplyMidnightNetworkDefaults(cfg, previousNetwork)
	return nil
}

// fieldByPath walks a dotted path (e.g. "Cache.HotUtxoEntries") on v.
func fieldByPath(v reflect.Value, path string) reflect.Value {
	for p := range strings.SplitSeq(path, ".") {
		v = v.FieldByName(p)
	}
	return v
}

func configFieldValue(cfg *Config, field string) reflect.Value {
	return fieldByPath(reflect.ValueOf(cfg).Elem(), field)
}

func stringFlag(field, name, shorthand, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			def := configFieldValue(defaults, field).String()
			f.StringP(name, shorthand, def, help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetString(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetString(v)
			return nil
		},
	}
}

func stringSliceFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			def := configFieldValue(defaults, field).Interface().([]string)
			f.StringSlice(name, def, help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetStringSlice(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).Set(reflect.ValueOf(v))
			return nil
		},
	}
}

// transformStringFlag normalizes the parsed value (e.g. lowercasing)
// and may reject it; the transformed value is stored.
func transformStringFlag(
	field, name, shorthand, help string,
	transform func(string) (string, error),
) flagSpec {
	s := stringFlag(field, name, shorthand, help)
	s.apply = func(f *pflag.FlagSet, cfg *Config) error {
		v, err := f.GetString(name)
		if err != nil {
			return err
		}
		out, err := transform(v)
		if err != nil {
			return err
		}
		configFieldValue(cfg, field).SetString(out)
		return nil
	}
	return s
}

func boolFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Bool(name, configFieldValue(defaults, field).Bool(), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetBool(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetBool(v)
			return nil
		},
	}
}

// boolPtrFlag binds a CLI flag to a *bool field. The pointer distinguishes
// "operator did not set this" (nil) from "explicitly false", which the flag
// alone cannot express. The default the user sees in --help is false; we
// only write to the field when the flag was explicitly passed.
func boolPtrFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Bool(name, false, help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetBool(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).Set(reflect.ValueOf(&v))
			return nil
		},
	}
}

// stringPtrFlag binds a CLI flag to a *string field. The pointer
// distinguishes "operator did not set this" (nil, inherit from a broader
// scope or fall back to a disabled default) from an explicit value --
// needed for the api.tls policy fields (internal/apiconfig),
// where an explicit "disabled" is meaningfully different from never
// setting a mode at all. We only write to the field when the flag was
// explicitly passed, matching boolPtrFlag's own contract.
func stringPtrFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.String(name, "", help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetString(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).Set(reflect.ValueOf(&v))
			return nil
		},
	}
}

func intFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Int(name, int(configFieldValue(defaults, field).Int()), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetInt(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetInt(int64(v))
			return nil
		},
	}
}

func int64Flag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Int64(name, configFieldValue(defaults, field).Int(), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetInt64(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetInt(v)
			return nil
		},
	}
}

func uintFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Uint(name, uint(configFieldValue(defaults, field).Uint()), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetUint(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetUint(uint64(v))
			return nil
		},
	}
}

// uint32Flag exposes a flag as pflag.Uint but writes into a uint32 field,
// rejecting values above math.MaxUint32 to avoid silent truncation.
func uint32Flag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Uint(name, uint(configFieldValue(defaults, field).Uint()), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetUint(name)
			if err != nil {
				return err
			}
			if uint64(v) > math.MaxUint32 {
				return fmt.Errorf(
					"--%s value %d exceeds maximum of %d",
					name, v, uint64(math.MaxUint32),
				)
			}
			configFieldValue(cfg, field).SetUint(uint64(v))
			if field == "DMQ.NetworkMagic" {
				cfg.DMQ.networkMagicSet = true
			}
			return nil
		},
	}
}

// uint64PtrFlag binds a CLI flag to a *uint64 field. The pointer keeps an
// explicit 0 -- which disables the cap it controls -- distinct from never
// passing the flag at all, which takes the default. Only an explicitly
// passed flag writes to the field, matching boolPtrFlag's contract.
func uint64PtrFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			// Report the value that omitting the flag actually
			// produces, not the zero value of the pointer. The
			// ApplyFlags still accepts an explicit 0 to disable the cap.
			var def uint64
			if v := configFieldValue(defaults, field); !v.IsNil() {
				def = v.Elem().Uint()
			}
			f.Uint64(name, def, help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetUint64(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).Set(reflect.ValueOf(&v))
			return nil
		},
	}
}

// intPtrFlag binds a CLI flag to a *int field. The pointer keeps an explicit
// 0 -- which disables the limit it controls -- distinct from never passing
// the flag at all, which takes the default. Only an explicitly passed flag
// writes to the field, matching uint64PtrFlag's contract.
func intPtrFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			var def int
			if v := configFieldValue(defaults, field); !v.IsNil() {
				def = int(v.Elem().Int())
			}
			f.Int(name, def, help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetInt(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).Set(reflect.ValueOf(&v))
			return nil
		},
	}
}

func uint64Flag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Uint64(name, configFieldValue(defaults, field).Uint(), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetUint64(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetUint(v)
			return nil
		},
	}
}

func float64Flag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Float64(name, configFieldValue(defaults, field).Float(), help)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetFloat64(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetFloat(v)
			return nil
		},
	}
}

func durationFlag(field, name, help string) flagSpec {
	return flagSpec{
		field: field,
		name:  name,
		register: func(f *pflag.FlagSet, defaults *Config) {
			f.Duration(
				name,
				time.Duration(configFieldValue(defaults, field).Int()),
				help,
			)
		},
		apply: func(f *pflag.FlagSet, cfg *Config) error {
			v, err := f.GetDuration(name)
			if err != nil {
				return err
			}
			configFieldValue(cfg, field).SetInt(int64(v))
			return nil
		},
	}
}

func normalizeRunMode(v string) (string, error) {
	mode := RunMode(strings.ToLower(v))
	if !mode.Valid() {
		return "", fmt.Errorf(
			"invalid run mode %q: must be 'serve', 'load', 'dev', or 'leios'",
			v,
		)
	}
	return string(mode), nil
}

func normalizeStartEra(v string) (string, error) {
	era := StartEra(strings.ToLower(v))
	if !era.Valid() {
		return "", fmt.Errorf(
			"invalid start era %q: must be empty or 'dijkstra'",
			v,
		)
	}
	return string(era), nil
}

func normalizeStorageMode(v string) (string, error) {
	m := strings.ToLower(v)
	switch m {
	case storageModeCore, storageModeAPI:
		return m, nil
	default:
		return "", fmt.Errorf(
			"invalid storage mode %q: must be %q or %q",
			v, storageModeCore, storageModeAPI,
		)
	}
}

// normalizeLoggingValue lower-cases a logging format/level flag so values are
// accepted case-insensitively (e.g. --logging-format=JSON). It does not
// validate: unknown values are handled by the logger's warn-and-fallback path,
// keeping flag, env, and YAML behavior identical.
func normalizeLoggingValue(v string) (string, error) {
	return strings.ToLower(strings.TrimSpace(v)), nil
}
