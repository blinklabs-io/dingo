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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/apiconfig"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/kelseyhightower/envconfig"
	"gopkg.in/yaml.v3"
)

// validNetworkName matches names consisting only of alphanumeric
// characters, hyphens, and underscores.
var validNetworkName = regexp.MustCompile(
	`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`,
)

var validChainInstanceName = regexp.MustCompile(
	`^[a-z0-9][a-z0-9_-]*$`,
)

const defaultChainInstanceName = "cardano"

// ValidateNetworkName checks that a network name contains only
// permitted characters and returns an error if it does not.
func ValidateNetworkName(network string) error {
	if !validNetworkName.MatchString(network) {
		return fmt.Errorf(
			"invalid network name %q: "+
				"must contain only alphanumeric "+
				"characters, hyphens, and underscores",
			network,
		)
	}
	return nil
}

type ctxKey string

const configContextKey ctxKey = "dingo.config"

// DefaultShutdownTimeout bounds node shutdown except for storage closes. The
// badger blob store and the metadata SQL stores always close to completion,
// logging progress, so a supervisor's grace period (Kubernetes
// terminationGracePeriodSeconds, systemd TimeoutStopSec, docker stop -t) must
// cover the store close as well as this timeout.
const DefaultShutdownTimeout = "30s"

// DefaultLedgerCatchupTimeout is the maximum time LoadWithDB will wait
// for the ledger to process all blocks before returning an error.
const DefaultLedgerCatchupTimeout = "30m"

// DefaultLocalStateQueryViewMaxLifetime is how long a node-to-client
// LocalStateQuery session may hold one acquired ledger snapshot before the
// node closes it. It must match the fallback in the ouroboros package.
const DefaultLocalStateQueryViewMaxLifetime = "5m"

func WithContext(ctx context.Context, cfg *Config) context.Context {
	return context.WithValue(ctx, configContextKey, cfg)
}

func FromContext(ctx context.Context) *Config {
	cfg, ok := ctx.Value(configContextKey).(*Config)
	if !ok {
		return nil
	}
	return cfg
}

const (
	DefaultBlobPlugin                  = "badger"
	DefaultDebugBindAddr               = "127.0.0.1"
	DefaultMetricsBindAddr             = "127.0.0.1"
	DefaultMetadataPlugin              = "sqlite"
	DefaultEvictionWatermark           = 0.0
	DefaultRejectionWatermark          = 1.0
	DefaultForgeSyncToleranceSlots     = 100
	DefaultForgeStaleGapThresholdSlots = 1000
	DefaultHealthPort                  = 12799
	DefaultMithrilServerPort           = 8081
	DefaultMithrilWindowChunks         = 64
	DefaultMithrilBatchChunks          = 8
	DefaultMithrilDownloadWorkers      = 16
	DefaultMithrilMinGapChunks         = 4
	DefaultMithrilCheckInterval        = 10 * time.Minute
	DefaultMithrilRetryBackoff         = 30 * time.Minute
	// DefaultHealthReadyGapSlots matches
	// DefaultForgeStaleGapThresholdSlots: both answer "has this node
	// stopped following the chain?", and a readiness probe that flapped
	// more readily than the forger's own staleness gate would evict a
	// node the forger still considers current. At Cardano's f=0.05 an
	// empty 1000-slot stretch is not something a live chain produces, so
	// crossing it means the tip is genuinely stuck, not merely quiet.
	DefaultHealthReadyGapSlots = 1000
	// DefaultForgeUpstreamStalenessSlots is 0, which disables the upstream
	// staleness bound. The always-on forge gate covers the locally admitted,
	// crypto-verified header frontier. This optional bound can also compare a
	// policy-approved peer-advertised head within the bounded Genesis window,
	// which is not authenticated evidence for an always-on consensus gate.
	DefaultForgeUpstreamStalenessSlots = 0
	// DefaultForgeAppliedTipStalenessSlots is 0, which disables the optional
	// wall-clock age bound. The bound is ignored when no corroborated upstream
	// target is available because tip age alone does not show network progress.
	DefaultForgeAppliedTipStalenessSlots = 0
	// DefaultForgeEndorserBlockStalenessSlots is 0, which disables the
	// endorser-block staleness bound. It is opt-in because the corroborated
	// endorser-block slot is a network-stage watermark published at
	// leios-notify announcement time, while the applied
	// tip is a locally applied BLOCK, so the two legitimately differ during
	// ordinary operation. The watermark is also monotonic and never lowered on
	// a fork, so an always-on bound can withhold leader slots for as long as
	// the local chain sits below a slot corroborated for a chain this node
	// does not adopt.
	DefaultForgeEndorserBlockStalenessSlots = 0
	// DefaultTxSubmissionMaxPerSecond is the per-peer inbound TxSubmission
	// offer rate used when txSubmissionMaxPerSecond is unset.
	DefaultTxSubmissionMaxPerSecond = 100
	// Backstops on endorser-block construction. The slot deadline is the
	// operative bound in normal operation. An endorser block is bounded by
	// its size and execution units, never by how many transactions it
	// references, so the reference cap is off unless an operator sets one.
	// The byte cap is a runaway backstop above any endorser block size the
	// protocol allows, so it never binds before the chain's own limit.
	DefaultForgeEBMaxTxRefs = 0
	DefaultForgeEBMaxBytes  = 25165824 // 24 MiB, just under the Leios mempool default
	// DefaultForgeEBSelectionReserve is what endorser-block selection
	// leaves of the slot for ranking-block assembly, signing, adoption
	// and broadcast. It is the same number as the forging package's own
	// fallback, which the two pinning tests keep in step.
	DefaultForgeEBSelectionReserve     = 300 * time.Millisecond
	DefaultMempoolCapacityPraos        = 1048576  // 1 MiB
	DefaultMempoolCapacityLeios        = 26214400 // 25 MiB
	DefaultMempoolRevalidationDeltaCap = 64
	DefaultMempoolImplementation       = "fifo"
	// MempoolSelectionAdmission and MempoolSelectionFeeDensity are the values
	// of plugins.mempool.config.selection. They mirror mempool.SelectionPolicy,
	// which this package does not import.
	MempoolSelectionAdmission  = "admission"
	MempoolSelectionFeeDensity = "feeDensity"
)

// RunMode represents the operational mode of the dingo node
type RunMode string

const (
	RunModeServe RunMode = "serve" // Full node with network connectivity (default)
	RunModeLoad  RunMode = "load"  // Batch import from ImmutableDB
	// Development mode is isolated and requires API storage and block production.
	RunModeDev   RunMode = "dev"
	RunModeLeios RunMode = "leios" // Full node that forges and fetches Leios from the start

	// RunModeSync, RunModeMithril, RunModeMithrilServe, and
	// RunModeDatabase are effective run modes used only for validation,
	// not configurable runMode values (RunMode.Valid rejects them);
	// cmd/dingo passes the one matching the invoked command to
	// Config.Validate. None of them starts the relay/private serving
	// listeners or the API listeners. They differ in their
	// auxiliary-listener surface: RunModeSync is the Mithril snapshot sync
	// operation (via `dingo sync --mithril` or `dingo mithril sync`),
	// which starts a Prometheus metrics listener and an optional pprof
	// debug listener; RunModeMithril is the Mithril query and snapshot
	// production subcommands (`list`, `show`, `snapshot create`, and bare
	// `mithril`), which start no listeners at all; RunModeMithrilServe is
	// `dingo mithril serve`, which starts only the artifact server on
	// mithril.server.port; RunModeDatabase is the offline
	// `dingo database snapshot|restore|truncate` maintenance commands,
	// which also start no listeners. Keeping them distinct lets Validate
	// check exactly the ports each invocation binds.
	RunModeSync         RunMode = "sync"
	RunModeMithril      RunMode = "mithril"
	RunModeMithrilServe RunMode = "mithril-serve"
	RunModeDatabase     RunMode = "database"
)

// StartEra controls experimental direct startup in a later ledger era.
type StartEra string

const (
	StartEraDefault  StartEra = ""
	StartEraDijkstra StartEra = "dijkstra"
)

// Valid returns true if the RunMode is a known valid mode
func (m RunMode) Valid() bool {
	switch m {
	case RunModeServe, RunModeLoad, RunModeDev, RunModeLeios, "":
		return true
	case RunModeSync, RunModeMithril, RunModeMithrilServe, RunModeDatabase:
		// Effective-only modes used for validation; never configurable runModes.
		return false
	default:
		return false
	}
}

// IsDevMode reports whether this mode enables isolated development behaviors,
// including regular keyed block production and disabling outbound peers.
func (m RunMode) IsDevMode() bool {
	return m == RunModeDev
}

// ApplyRunModeOverrides applies settings required by a serving dev-mode node.
// Dev mode always uses API storage and the regular keyed block producer.
// One-shot commands do not inherit these overrides from a dev-mode config
// because they do not start a serving node.
func (c *Config) ApplyRunModeOverrides(effectiveMode RunMode) {
	if !effectiveMode.RequiresListeners() ||
		(effectiveMode != RunModeDev && !c.RunMode.IsDevMode()) {
		return
	}
	c.StorageMode = storageModeAPI
	c.BlockProducer = true
	// The pipeline default follows the storage mode, which was just
	// overridden, so derive it again unless an operator set it.
	if !c.Provenance().IsExplicit("BlockPipelineEnabled") {
		c.BlockPipelineEnabled = BlockPipelineEnabledByDefault(c)
	}
}

// RequiresListeners reports whether an (effective) run mode runs as a
// serving node, starting the relay and private (NtN/NtC) listeners. The
// serving modes (serve, dev, leios, and the empty default) do; the load
// and one-shot sync/mithril utilities do not. (The metrics and debug
// listeners are gated separately by Validate: serving modes and the
// Mithril sync operation start them, the read-only Mithril subcommands do
// not.)
func (m RunMode) RequiresListeners() bool {
	switch m {
	case RunModeServe, RunModeDev, RunModeLeios, "":
		return true
	case RunModeLoad, RunModeSync, RunModeMithril, RunModeMithrilServe,
		RunModeDatabase:
		return false
	default:
		return false
	}
}

func (e StartEra) Valid() bool {
	switch e {
	case StartEraDefault, StartEraDijkstra:
		return true
	default:
		return false
	}
}

func (e StartEra) IsDijkstra() bool {
	return e == StartEraDijkstra
}

type tempConfig struct {
	Config *Config `yaml:"config,omitempty"`
}

func collectMidnightYAMLFields(buf []byte) map[string]struct{} {
	var doc yaml.Node
	if err := yaml.Unmarshal(buf, &doc); err != nil {
		return nil
	}
	if len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	if configNode := mergedMappingValue(root, "config"); configNode != nil {
		root = configNode
	}
	return collectMidnightYAMLFieldsFromNode(root)
}

func collectMidnightYAMLFieldsFromNode(node *yaml.Node) map[string]struct{} {
	midnight := mergedMappingValue(node, "midnight")
	if midnight == nil {
		return nil
	}
	midnight = resolvePluginsAlias(midnight)
	if midnight.Kind != yaml.MappingNode {
		return nil
	}
	pairs, err := pluginMappingEntries(midnight, make(map[*yaml.Node]bool))
	if err != nil {
		return nil
	}
	fields := make(map[string]struct{}, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		fields[pairs[i].Value] = struct{}{}
	}
	return fields
}

func mappingValue(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

// mergedMappingValue finds key in a YAML mapping after applying merge keys.
// An explicit key wins over every merged mapping, and earlier entries in a
// merge sequence win over later entries, matching yaml.v3 decoding.
func mergedMappingValue(node *yaml.Node, key string) *yaml.Node {
	return mergedMappingValueAt(node, key, make(map[*yaml.Node]bool))
}

func mergedMappingValueAt(
	node *yaml.Node,
	key string,
	visiting map[*yaml.Node]bool,
) *yaml.Node {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node == nil || node.Kind != yaml.MappingNode || visiting[node] {
		return nil
	}
	visiting[node] = true
	defer delete(visiting, node)

	for i := 0; i+1 < len(node.Content); i += 2 {
		if !isMergeKey(node.Content[i]) && node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if !isMergeKey(node.Content[i]) {
			continue
		}
		value := node.Content[i+1]
		if value.Kind == yaml.AliasNode {
			value = value.Alias
		}
		if value == nil {
			continue
		}
		if value.Kind == yaml.SequenceNode {
			for _, source := range value.Content {
				if found := mergedMappingValueAt(
					source,
					key,
					visiting,
				); found != nil {
					return found
				}
			}
			continue
		}
		if found := mergedMappingValueAt(value, key, visiting); found != nil {
			return found
		}
	}
	return nil
}

// NamedChainConfig is one effective named chain configuration. Config is a
// defensive copy: callers may modify it without changing the loaded process
// configuration or another named chain.
type NamedChainConfig struct {
	Name   string
	Config *Config
}

func removeMappingValue(node *yaml.Node, key string) (*yaml.Node, bool, error) {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil, false, nil
	}
	var value *yaml.Node
	match := -1
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value != key {
			continue
		}
		if match >= 0 {
			return nil, false, fmt.Errorf("duplicate %s mapping", key)
		}
		match = i
		value = node.Content[i+1]
	}
	if match < 0 {
		return nil, false, nil
	}
	node.Content = append(node.Content[:match], node.Content[match+2:]...)
	return value, true, nil
}

// splitNamedChains removes chains from the effective YAML mapping and returns
// a document that the existing strict Config decoder can consume. The
// chain nodes stay attached to the parsed document so their aliases remain
// available while each overlay is decoded.
func splitNamedChains(buf []byte) ([]byte, *yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(buf, &doc); err != nil {
		return nil, nil, err
	}
	if len(doc.Content) == 0 {
		return buf, nil, nil
	}
	root := doc.Content[0]
	effective := root
	if configNode := mappingValue(root, "config"); configNode != nil {
		effective = configNode
	}
	chains, present, err := removeMappingValue(effective, "chains")
	if err != nil {
		return nil, nil, err
	}
	if !present {
		return buf, nil, nil
	}
	if chains == nil || chains.Kind != yaml.MappingNode {
		return nil, nil, errors.New("chains must be a mapping")
	}
	if len(chains.Content) == 0 {
		return nil, nil, errors.New("chains must contain at least one chain")
	}
	base, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, nil, fmt.Errorf("encode config without chains: %w", err)
	}
	return base, chains, nil
}

// cloneResolvedYAMLNode returns a self-contained copy of node with aliases
// replaced by copies of their targets. A named chain may reuse an anchor from
// the root template; resolving it before strict decoding preserves that
// existing YAML behavior when the chain mapping is decoded independently.
func cloneResolvedYAMLNode(
	node *yaml.Node,
	resolving map[*yaml.Node]bool,
) (*yaml.Node, error) {
	if node == nil {
		return nil, errors.New("nil YAML node")
	}
	if node.Kind == yaml.AliasNode {
		if node.Alias == nil {
			return nil, errors.New("YAML alias has no target")
		}
		if resolving[node.Alias] {
			return nil, errors.New("recursive YAML alias")
		}
		resolving[node.Alias] = true
		clone, err := cloneResolvedYAMLNode(node.Alias, resolving)
		delete(resolving, node.Alias)
		return clone, err
	}
	clone := *node
	clone.Anchor = ""
	clone.Alias = nil
	clone.Content = make([]*yaml.Node, len(node.Content))
	for i, child := range node.Content {
		resolved, err := cloneResolvedYAMLNode(child, resolving)
		if err != nil {
			return nil, err
		}
		clone.Content[i] = resolved
	}
	return &clone, nil
}

func decodeNamedChains(base *Config, node *yaml.Node) (map[string]*Config, error) {
	if node == nil {
		return nil, nil
	}
	chains := make(map[string]*Config, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		nameNode, configNode := node.Content[i], node.Content[i+1]
		if nameNode.Kind != yaml.ScalarNode || nameNode.ShortTag() != "!!str" {
			return nil, fmt.Errorf(
				"chains entry at line %d must have a string name",
				nameNode.Line,
			)
		}
		name := nameNode.Value
		if !validChainInstanceName.MatchString(name) {
			return nil, fmt.Errorf(
				"invalid chain name %q: must start with a lowercase letter or digit and contain only lowercase letters, digits, hyphens, and underscores",
				name,
			)
		}
		if _, exists := chains[name]; exists {
			return nil, fmt.Errorf("duplicate chain name %q", name)
		}
		if configNode.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("chains.%s must be a mapping", name)
		}
		resolved, err := cloneResolvedYAMLNode(
			configNode,
			make(map[*yaml.Node]bool),
		)
		if err != nil {
			return nil, fmt.Errorf("chains.%s: %w", name, err)
		}
		if raw, err := yaml.Marshal(resolved); err != nil {
			return nil, fmt.Errorf("chains.%s: encode config: %w", name, err)
		} else if err := checkSecretFileYAML(raw); err != nil {
			return nil, fmt.Errorf("chains.%s: %w", name, err)
		} else {
			child := cloneConfig(base)
			if child == nil {
				return nil, errors.New("nil root configuration")
			}
			child.namedChains = nil
			inheritedDMQ := child.DMQ
			applySecretFileYAMLOverlay(child, resolved)
			child.midnightYAMLFields = maps.Clone(base.midnightYAMLFields)
			if child.midnightYAMLFields == nil {
				child.midnightYAMLFields = make(map[string]struct{})
			}
			maps.Copy(
				child.midnightYAMLFields,
				collectMidnightYAMLFieldsFromNode(resolved),
			)
			decoder := yaml.NewDecoder(bytes.NewReader(raw))
			decoder.KnownFields(true)
			if err := decoder.Decode(child); err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("chains.%s: %w", name, err)
			}
			if dmqNode := mergedMappingValue(resolved, "dmq"); dmqNode != nil {
				child.DMQ = mergeDMQOverlay(inheritedDMQ, child.DMQ, dmqNode)
			}
			chains[name] = child
		}
	}
	return chains, nil
}

func (c *Config) midnightYAMLFieldSet(field string) bool {
	_, ok := c.midnightYAMLFields[field]
	return ok
}

// ChainsyncConfig holds configuration for the multi-client chainsync
// subsystem.
type ChainsyncConfig struct {
	// MaxClients is the maximum number of concurrent chainsync client
	// connections. Zero selects an automatic limit: at least 3 and large enough
	// for every configured local-root access point.
	MaxClients int `yaml:"maxClients"   envconfig:"DINGO_CHAINSYNC_MAX_CLIENTS"`
	// StallTimeout is the duration after which a client with no
	// activity is considered stalled. Default: "2m".
	StallTimeout string `yaml:"stallTimeout" envconfig:"DINGO_CHAINSYNC_STALL_TIMEOUT"`
	// Strategy selects how headers from multiple eligible peers drive
	// ledger ingress: "primary", "parallel", or "round-robin".
	// Default: "primary".
	Strategy string `yaml:"strategy"     envconfig:"DINGO_CHAINSYNC_STRATEGY"`
}

// GenesisBootstrapConfig holds configuration for Genesis-mode chain
// selection and bootstrap-time peer promotion.
type GenesisBootstrapConfig struct {
	// ControlGroups declares trusted relay operators, which form the exclusive
	// Genesis witness set. There are no network defaults: nil or an empty list
	// leaves witness identities to the ledger, a peer snapshot, or the
	// connection address.
	ControlGroups []topology.PeerControlGroup `yaml:"controlGroups" ignored:"true"`

	// Enabled controls whether Genesis bootstrap mode is used when the node
	// starts from origin.
	Enabled bool `yaml:"enabled"                     envconfig:"DINGO_GENESIS_BOOTSTRAP_ENABLED"`
	// WindowSlots overrides the Genesis density comparison window in slots.
	// A zero value derives the window from Shelley genesis parameters (3k/f).
	WindowSlots uint64 `yaml:"windowSlots"                 envconfig:"DINGO_GENESIS_BOOTSTRAP_WINDOW_SLOTS"`
	// PromotionMinDiversityGroups sets the minimum number of diversity groups
	// to prefer while promoting peers during bootstrap.
	PromotionMinDiversityGroups int `yaml:"promotionMinDiversityGroups" envconfig:"DINGO_GENESIS_BOOTSTRAP_PROMOTION_MIN_DIVERSITY_GROUPS"`
	// CorroborationPeers sets the number of independent peers that must report
	// the same recent blocks before a fast (shallow) block source may drive
	// Genesis-mode chain selection. This is the Ouroboros Genesis trust control
	// for biased fast-sync sources: an uncorroborated or divergent fast source
	// is denied selection and stalls rather than steering the local chain.
	// The default is zero, which leaves the gate off (density-only Genesis
	// selection), so a node with a single upstream peer syncs. A peer's
	// frontier still needs one independent witness before it can exclude other
	// candidates as behind.
	CorroborationPeers int `yaml:"corroborationPeers"          envconfig:"DINGO_GENESIS_BOOTSTRAP_CORROBORATION_PEERS"`
	// LimitOnPatienceEnabled turns on the Genesis Limit on Patience: while
	// Genesis selection is syncing, a ChainSync peer that delivers its
	// advertised progress more slowly than LimitOnPatienceRate headers per
	// second, beyond a LimitOnPatienceCapacity token allowance, is
	// disconnected.
	LimitOnPatienceEnabled bool `yaml:"limitOnPatienceEnabled"      envconfig:"DINGO_GENESIS_BOOTSTRAP_LIMIT_ON_PATIENCE_ENABLED"`
	// LimitOnPatienceCapacity is the per-peer patience bucket size in tokens
	// (one token per header that raises the peer's block number). 0 selects
	// the default of 1000.
	LimitOnPatienceCapacity uint64 `yaml:"limitOnPatienceCapacity"     envconfig:"DINGO_GENESIS_BOOTSTRAP_LIMIT_ON_PATIENCE_CAPACITY"`
	// LimitOnPatienceRate is the bucket leak rate in tokens per second. 0
	// selects the default of 5.
	LimitOnPatienceRate uint64 `yaml:"limitOnPatienceRate"         envconfig:"DINGO_GENESIS_BOOTSTRAP_LIMIT_ON_PATIENCE_RATE"`
	// ChainSyncJumping turns on ChainSync Jumping while Genesis selection is
	// active: one identified outbound hot peer streams headers and every
	// other outbound hot peer answers a periodic MsgFindIntersect for the
	// streamed chain instead of streaming it, an identified peer's answer
	// vouching for it in the Limit on Eagerness. Inbound peers take no
	// CSJ role. On by default.
	ChainSyncJumping bool `yaml:"chainSyncJumping"            envconfig:"DINGO_GENESIS_CSJ"`
}

// HistoryExpiryConfig controls local expiry of immutable block history.
type HistoryExpiryConfig struct {
	// Enabled starts the background expiry worker when true.
	Enabled bool `yaml:"enabled"   envconfig:"DINGO_HISTORY_EXPIRY_ENABLED"`
	// Frequency is the time between expiry rounds. A round that stops at its
	// block bound with more due is followed after 10 seconds, or after
	// Frequency when that is shorter.
	Frequency time.Duration `yaml:"frequency" envconfig:"DINGO_HISTORY_EXPIRY_FREQUENCY"`
}

// MaxImmutableDBPromoteBatch is the largest accepted immutableDb.promoteBatch.
// A batch commits in one blob transaction, which the store bounds well below
// this; the promoter lowers a batch further to fit.
const MaxImmutableDBPromoteBatch = 100000

// ImmutableDBConfig controls moving block bodies older than the security
// parameter from the badger VolatileDB into cardano-node compatible chunk
// files under the data directory.
type ImmutableDBConfig struct {
	// PromoteBatch bounds the blocks promoted per step. Zero uses the
	// built-in default.
	PromoteBatch int `yaml:"promoteBatch"     envconfig:"DINGO_IMMUTABLE_DB_PROMOTE_BATCH"`
	// PromoteFrequency is how often the promoter looks for blocks to move.
	PromoteFrequency time.Duration `yaml:"promoteFrequency" envconfig:"DINGO_IMMUTABLE_DB_PROMOTE_FREQUENCY"`
}

// DefaultImmutableDBConfig returns the default ImmutableDB settings.
func DefaultImmutableDBConfig() ImmutableDBConfig {
	return ImmutableDBConfig{
		PromoteBatch:     1000,
		PromoteFrequency: time.Minute,
	}
}

// Values of the indexer_layout node setting a database records. A database
// recorded with an IndexerDB (persisted as "split") is refused by a release
// that predates the layout.
const (
	// IndexerLayoutShared records a database with no IndexerDB: a core node's.
	IndexerLayoutShared = "shared"
	// IndexerLayoutIndexerDB records API rows in a separate IndexerDB.
	IndexerLayoutIndexerDB = "split"
)

// IndexerConfig tunes the IndexerDB, which holds the API and history rows in
// API storage mode.
type IndexerConfig struct {
	// MaxReadyLagBlocks is how far behind the ledger tip the IndexerDB may be
	// while current-state API endpoints, and /readyz on a node that does not
	// produce blocks, still report ready.
	MaxReadyLagBlocks uint64 `yaml:"maxReadyLagBlocks" envconfig:"DINGO_INDEXER_MAX_READY_LAG_BLOCKS"`
}

// HasIndexerDB reports whether API rows live in a separate IndexerDB.
func (c *Config) HasIndexerDB() bool {
	return c.StorageMode == storageModeAPI
}

// ConsensusStorageMode is the storage mode of the ledger's own store: core
// when the IndexerDB is the store opened in API mode, and the configured mode
// otherwise.
func (c *Config) ConsensusStorageMode() string {
	if c.HasIndexerDB() {
		return storageModeCore
	}
	return c.StorageMode
}

// DefaultIndexerMaxReadyLagBlocks is the default readiness lag bound.
const DefaultIndexerMaxReadyLagBlocks uint64 = 100

// DefaultIndexerConfig returns the default indexer settings.
func DefaultIndexerConfig() IndexerConfig {
	return IndexerConfig{
		MaxReadyLagBlocks: DefaultIndexerMaxReadyLagBlocks,
	}
}

// KoiosParityConfig controls the in-process Koios reward-parity observer
// When enabled, Dingo subscribes an epoch-boundary observer to
// its own EventBus (event.EpochTransitionEventType) and validates each newly
// closed epoch's committed reward state directly against Koios reference
// data as the node advances, with no separate process or second,
// independently synced copy of the metadata database. See
// internal/koiosparity/README.md. This is a one-off validation aid, not a
// permanent subsystem — leave it disabled for normal node operation.
type KoiosParityConfig struct {
	// Enabled subscribes the observer to epoch.transition when true.
	Enabled bool `yaml:"enabled"               envconfig:"DINGO_KOIOS_PARITY_ENABLED"`
	// Network is the Koios network to validate against: "preview",
	// "preprod" or "mainnet". Empty defaults to the node's own configured
	// Network.
	Network string `yaml:"network"               envconfig:"DINGO_KOIOS_PARITY_NETWORK"`
	// CachePath is the Koios reference cache.db path. Empty defaults to
	// {DatabasePath}/.koios/cache.db.
	CachePath string `yaml:"cachePath"             envconfig:"DINGO_KOIOS_PARITY_CACHE_PATH"`
	// APIKey is the Koios Bearer token for higher-rate-limit access. Empty
	// uses Koios's unauthenticated rate limit.
	APIKey string `yaml:"apiKey"               envconfig:"DINGO_KOIOS_PARITY_API_KEY"`
	// APIKeyFile names a file holding APIKey, so the token need not appear
	// in a command line or environment. ResolveSecretFiles reads it into
	// APIKey; setting both in one configuration source is an error.
	APIKeyFile string `yaml:"apiKeyFile"           envconfig:"DINGO_KOIOS_PARITY_API_KEY_FILE"`
	// BaseURL overrides the public koios.rest host for the network, for a
	// self-hosted or mirrored Koios instance. Full v1 API root, e.g.
	// "https://preview-koios.example.com/api/v1". Empty selects the public
	// host. A custom host is not subject to the public tier's burst cap; see
	// koiosparity.NewKoiosClient.
	BaseURL string `yaml:"baseUrl"               envconfig:"DINGO_KOIOS_PARITY_BASE_URL"`
	// AllowInsecureHTTP permits a plain-HTTP BaseURL. The client attaches the
	// APIKey as a Bearer token to every request, so cleartext transport would
	// expose it, and the reference data this tool compares against would be
	// tamperable in flight -- a MITM could induce a false PASS. Local dev and
	// test only, mirroring Mithril.AllowInsecureHTTP.
	AllowInsecureHTTP bool `yaml:"allowInsecureHttp"     envconfig:"DINGO_KOIOS_PARITY_ALLOW_INSECURE_HTTP"`
	// AllowPrivateAddresses permits a private, loopback, or special-use
	// BaseURL. Leave false for the default outbound request guard.
	AllowPrivateAddresses bool `yaml:"allowPrivateAddresses" envconfig:"DINGO_KOIOS_PARITY_ALLOW_PRIVATE_ADDRESSES"`
	// Strict stops/cancels the node on the first tool error, local cache
	// error or non-pass parity result, rather than logging it and continuing
	// normal operation. Three failures are logged, recorded and retried
	// instead: an epoch whose only significant mismatches are reference_lag
	// (Koios's data has not caught up yet) and a fetch that fails on Koios's
	// daily quota never stop the node, and a Koios request that failed
	// because Koios is unavailable (a transport error, timeout, 5xx or
	// exhausted 408 budget) stops it only after UnavailableRetryLimit
	// consecutive attempts.
	Strict bool `yaml:"strict"               envconfig:"DINGO_KOIOS_PARITY_STRICT"`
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
	UnavailableRetryLimit int `yaml:"unavailableRetryLimit" envconfig:"DINGO_KOIOS_PARITY_UNAVAILABLE_RETRY_LIMIT"`
	// GraceHours is the window after an epoch closes during which a
	// Dingo-side row still missing is treated as reference/sync lag rather
	// than a failure. 0 selects the default (24).
	GraceHours int `yaml:"graceHours"            envconfig:"DINGO_KOIOS_PARITY_GRACE_HOURS"`
	// Accounts additionally runs the per-account exact-parity fetch+check
	// phase for every epoch the observer processes, alongside the existing
	// epoch-aggregate/pool phases. Defaults to true (see
	// DefaultKoiosParityConfig). Set false explicitly to keep the
	// observer pool-level-only, e.g. to bound Koios request volume on a
	// resource-constrained deployment.
	Accounts bool `yaml:"accounts"              envconfig:"DINGO_KOIOS_PARITY_ACCOUNTS"`
	// AccountChunkSize/AccountChunkMaxBytes bound each
	// /account_reward_history request issued by the Accounts phase above, by
	// both address count and encoded body size. 0 for either selects the
	// package default (koiosparity.koiosAccountChunkSize/
	// koiosAccountChunkMaxBytesDefault). Unused when Accounts is false.
	AccountChunkSize     int `yaml:"accountChunkSize"      envconfig:"DINGO_KOIOS_PARITY_ACCOUNT_CHUNK_SIZE"`
	AccountChunkMaxBytes int `yaml:"accountChunkMaxBytes"  envconfig:"DINGO_KOIOS_PARITY_ACCOUNT_CHUNK_MAX_BYTES"`
}

// DefaultKoiosParityConfig returns the default (disabled) Koios parity
// observer settings. Strict and Accounts both default to true: once an
// operator opts into the feature at all (Enabled), the safety-motivated
// fail-stop behavior (Strict) and the complete per-account exact-parity
// coverage (Accounts) it exists for are both on unless explicitly
// disabled with --koios-parity-strict=false/--koios-parity-accounts=false or
// their DINGO_KOIOS_PARITY_STRICT/DINGO_KOIOS_PARITY_ACCOUNTS env var
// equivalents — matching KoiosParityConfig.Strict/Accounts's and
// internal/koiosparity.Observer's own doc comments, which already describe
// both as the operator default.
func DefaultKoiosParityConfig() KoiosParityConfig {
	return KoiosParityConfig{GraceHours: 24, Strict: true, Accounts: true}
}

// OffchainMetadataConfig holds API-mode off-chain metadata fetcher settings.
// Zero values fall back to the fetcher's internal defaults.
type OffchainMetadataConfig struct {
	// Enabled runs the fetcher when storageMode is "api". Nil means true, so
	// a Config built without LoadConfig keeps the fetcher on. When false,
	// APIs serve only the documents already stored.
	Enabled *bool `yaml:"enabled"               envconfig:"DINGO_OFFCHAIN_METADATA_ENABLED"`
	// Interval controls how often the fetcher discovers and fetches due rows.
	Interval time.Duration `yaml:"interval"              envconfig:"DINGO_OFFCHAIN_METADATA_INTERVAL"`
	// RequestTimeout limits each HTTP(S) metadata request.
	RequestTimeout time.Duration `yaml:"requestTimeout"        envconfig:"DINGO_OFFCHAIN_METADATA_REQUEST_TIMEOUT"`
	// UserAgent is sent with outbound metadata requests.
	UserAgent string `yaml:"userAgent"             envconfig:"DINGO_OFFCHAIN_METADATA_USER_AGENT"`
	// IPFSGatewayURL is the gateway prefix used for ipfs:// URLs.
	IPFSGatewayURL string `yaml:"ipfsGatewayUrl"        envconfig:"DINGO_OFFCHAIN_METADATA_IPFS_GATEWAY_URL"`
	// BatchSize bounds the number of due rows claimed per fetcher pass.
	BatchSize int `yaml:"batchSize"             envconfig:"DINGO_OFFCHAIN_METADATA_BATCH_SIZE"`
	// MaxBytes bounds the response body bytes read from each document.
	MaxBytes int64 `yaml:"maxBytes"              envconfig:"DINGO_OFFCHAIN_METADATA_MAX_BYTES"`
	// AllowPrivateAddresses permits fetching private, loopback, and link-local
	// addresses. Leave false for the default SSRF guard.
	AllowPrivateAddresses bool `yaml:"allowPrivateAddresses" envconfig:"DINGO_OFFCHAIN_METADATA_ALLOW_PRIVATE_ADDRESSES"`
}

// FetcherEnabled reports whether the fetcher runs in API storage mode: true
// unless Enabled is explicitly false.
func (c OffchainMetadataConfig) FetcherEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// TokenRegistryConfig holds API-mode CIP-26 token registry sync settings.
// The sync populates the `metadata` field of GET /assets/{asset} from the
// off-chain token registry, so wallets can show a token's name, ticker, and
// decimals without a per-asset lookup against a remote metadata server --
// which would reveal which assets the user holds. Zero values fall back to
// the syncer's internal defaults.
//
// Disabled by default: the mainnet registry is a roughly 240MB download, so
// enabling it is an explicit operator decision rather than something a node
// starts doing on upgrade.
type TokenRegistryConfig struct {
	// Enabled turns the sync on. Only effective in API storage mode.
	Enabled bool `yaml:"enabled"               envconfig:"DINGO_TOKEN_REGISTRY_ENABLED"`
	// SourceURL overrides the network-derived registry tarball URL, for
	// operators running a mirror. Empty selects by network: the Cardano
	// Foundation registry for mainnet, the IOG testnet registry otherwise.
	SourceURL string `yaml:"sourceUrl"             envconfig:"DINGO_TOKEN_REGISTRY_SOURCE_URL"`
	// ManifestURL identifies the signed manifest that authenticates each
	// snapshot for an operator-managed mirror. Empty uses the public registry.
	ManifestURL string `yaml:"manifestUrl"           envconfig:"DINGO_TOKEN_REGISTRY_MANIFEST_URL"`
	// TrustedManifestKey is the hex-encoded Ed25519 public key used to verify
	// an optional mirror manifest. Required only with ManifestURL.
	TrustedManifestKey string `yaml:"trustedManifestKey"    envconfig:"DINGO_TOKEN_REGISTRY_TRUSTED_MANIFEST_KEY"`
	// Interval controls how often the registry is re-checked. Each check
	// is a conditional request, so an unchanged registry costs no download.
	// Values below one minute are raised to it.
	Interval time.Duration `yaml:"interval"              envconfig:"DINGO_TOKEN_REGISTRY_INTERVAL"`
	// RequestTimeout bounds the whole download, not one request round trip.
	RequestTimeout time.Duration `yaml:"requestTimeout"        envconfig:"DINGO_TOKEN_REGISTRY_REQUEST_TIMEOUT"`
	// UserAgent is sent with the registry request.
	UserAgent string `yaml:"userAgent"             envconfig:"DINGO_TOKEN_REGISTRY_USER_AGENT"`
	// HeaderSecrets are sent as headers with every registry request, for
	// mirrors that need authentication (for example Authorization). They are
	// credentials: they are redacted from rendered configuration, dropped from
	// a redirect to another origin, and have no CLI flag, which would expose
	// them in the process list. The environment form is comma-separated
	// name:value pairs split at the first colon, so a value may contain
	// colons but not commas.
	HeaderSecrets map[string]string `yaml:"headerSecrets"         envconfig:"DINGO_TOKEN_REGISTRY_HEADER_SECRETS"          ignored:"true"`
	// MaxBytes bounds the compressed registry download.
	MaxBytes int64 `yaml:"maxBytes"              envconfig:"DINGO_TOKEN_REGISTRY_MAX_BYTES"`
	// MaxDecompressedBytes bounds all expanded tar content.
	MaxDecompressedBytes int64 `yaml:"maxDecompressedBytes"  envconfig:"DINGO_TOKEN_REGISTRY_MAX_DECOMPRESSED_BYTES"`
	// MaxEntryBytes bounds a single registry mapping document.
	MaxEntryBytes int64 `yaml:"maxEntryBytes"         envconfig:"DINGO_TOKEN_REGISTRY_MAX_ENTRY_BYTES"`
	// MaxArchiveEntries bounds all tar headers, including non-mappings.
	MaxArchiveEntries int `yaml:"maxArchiveEntries"     envconfig:"DINGO_TOKEN_REGISTRY_MAX_ARCHIVE_ENTRIES"`
	// MaxAcceptedEntries bounds parsed rows and database upsert work.
	MaxAcceptedEntries int `yaml:"maxAcceptedEntries"    envconfig:"DINGO_TOKEN_REGISTRY_MAX_ACCEPTED_ENTRIES"`
	// MaxBatchBytes bounds retained mapping payload per database batch.
	MaxBatchBytes int64 `yaml:"maxBatchBytes"         envconfig:"DINGO_TOKEN_REGISTRY_MAX_BATCH_BYTES"`
	// StoreLogos persists base64 logo payloads, which are roughly 90% of
	// registry bytes. Off by default; text properties are what wallets need.
	StoreLogos bool `yaml:"storeLogos"            envconfig:"DINGO_TOKEN_REGISTRY_STORE_LOGOS"`
	// AllowPrivateAddresses permits syncing from private, loopback, and
	// link-local addresses. Leave false for the default SSRF guard.
	AllowPrivateAddresses bool `yaml:"allowPrivateAddresses" envconfig:"DINGO_TOKEN_REGISTRY_ALLOW_PRIVATE_ADDRESSES"`
	// AllowRollback permits a correctly signed manifest sequence below the
	// currently stored sequence. Accepting it lowers the stored sequence.
	AllowRollback bool `yaml:"allowRollback"         envconfig:"DINGO_TOKEN_REGISTRY_ALLOW_ROLLBACK"`
}

// DefaultChainsyncConfig returns the default chainsync configuration.
// StallTimeout must match chainsync.DefaultStallTimeout and the
// fallback in internal/node/node.go.
func DefaultChainsyncConfig() ChainsyncConfig {
	return ChainsyncConfig{
		StallTimeout: "2m",
		Strategy:     "primary",
	}
}

// DefaultGenesisBootstrapConfig returns the default Genesis bootstrap
// configuration values.
func DefaultGenesisBootstrapConfig() GenesisBootstrapConfig {
	return GenesisBootstrapConfig{
		Enabled:                true,
		CorroborationPeers:     0,
		LimitOnPatienceEnabled: true,
		ChainSyncJumping:       true,
	}
}

// DefaultHistoryExpiryConfig returns the default history expiry settings.
func DefaultHistoryExpiryConfig() HistoryExpiryConfig {
	return HistoryExpiryConfig{
		Frequency: time.Hour,
	}
}

// DefaultPluginDir is where `dingo plugin install` puts plugins when
// pluginStore.dir is unset.
const DefaultPluginDir = ".dingo-plugins"

// PluginStoreConfig configures signed plugin distribution.
type PluginStoreConfig struct {
	// Dir is the plugin directory, <dir>/<name>/<digest>/. It also holds
	// plugins.lock unless LockFile is set. Empty means DefaultPluginDir.
	Dir string `yaml:"dir"      envconfig:"DINGO_PLUGIN_STORE_DIR"`
	// LockFile is the path of plugins.lock. Empty means <Dir>/plugins.lock.
	LockFile string `yaml:"lockFile" envconfig:"DINGO_PLUGIN_STORE_LOCK_FILE"`
	// AllowDev permits file:// plugin providers, which run a local executable
	// with no installation, signature check or lock. Leave it off in
	// production.
	AllowDev bool `yaml:"allowDev" envconfig:"DINGO_PLUGIN_STORE_ALLOW_DEV"`
	// Trust says whose signatures an install accepts.
	Trust PluginTrustConfig `yaml:"trust"`
}

// PluginTrustConfig is the plugin signature trust policy.
type PluginTrustConfig struct {
	// Identities are the accepted signers. Empty accepts only Blink Labs'
	// release signing identity.
	Identities []PluginTrustIdentity `yaml:"identities"`
	// TrustedRoot is a Sigstore trusted_root.json for offline verification.
	// Empty fetches the public-good root over TUF.
	TrustedRoot string `yaml:"trustedRoot" envconfig:"DINGO_PLUGIN_STORE_TRUSTED_ROOT"`
}

// PluginTrustIdentity is one accepted signer: the OIDC issuer of the signing
// certificate and a pattern its subject must match in full.
type PluginTrustIdentity struct {
	Issuer  string `yaml:"issuer"`
	Subject string `yaml:"subject"`
}

// DirOrDefault returns the plugin directory, DefaultPluginDir when unset.
func (c PluginStoreConfig) DirOrDefault() string {
	if c.Dir == "" {
		return DefaultPluginDir
	}
	return c.Dir
}

// LockPath returns the path of plugins.lock.
func (c PluginStoreConfig) LockPath() string {
	if c.LockFile != "" {
		return c.LockFile
	}
	return filepath.Join(c.DirOrDefault(), "plugins.lock")
}

// CacheConfig holds configuration for the tiered CBOR cache system.
type CacheConfig struct {
	// HotUtxoEntries is the maximum number of UTxO CBOR entries in the hot
	// cache.
	HotUtxoEntries int `yaml:"hotUtxoEntries"  envconfig:"DINGO_CACHE_HOT_UTXO_ENTRIES"`
	// HotTxEntries is the maximum number of transaction CBOR entries in the hot
	// cache.
	HotTxEntries int `yaml:"hotTxEntries"    envconfig:"DINGO_CACHE_HOT_TX_ENTRIES"`
	// HotTxMaxBytes is the maximum memory in bytes for the hot transaction
	// cache.
	HotTxMaxBytes int64 `yaml:"hotTxMaxBytes"   envconfig:"DINGO_CACHE_HOT_TX_MAX_BYTES"`
	// BlockLRUEntries is the maximum number of blocks in the LRU cache.
	BlockLRUEntries int `yaml:"blockLruEntries" envconfig:"DINGO_CACHE_BLOCK_LRU_ENTRIES"`
	// WarmupBlocks is the number of recent blocks to scan during cache warmup.
	WarmupBlocks int `yaml:"warmupBlocks"    envconfig:"DINGO_CACHE_WARMUP_BLOCKS"`
	// WarmupSync blocks startup until cache warmup is complete when true.
	WarmupSync bool `yaml:"warmupSync"      envconfig:"DINGO_CACHE_WARMUP_SYNC"`
}

// DefaultCacheConfig returns the default cache configuration values.
func DefaultCacheConfig() CacheConfig {
	return CacheConfig{
		HotUtxoEntries:  50000,
		HotTxEntries:    10000,
		HotTxMaxBytes:   268435456, // 256 MB
		BlockLRUEntries: 500,
		WarmupBlocks:    1000,
		WarmupSync:      true,
	}
}

// LoggingConfig holds log output configuration.
type LoggingConfig struct {
	// Format selects the log output handler: "text" (default) or "json".
	// JSON is intended for machine-parseable ingestion (ELK/Loki).
	Format string `yaml:"format" envconfig:"DINGO_LOGGING_FORMAT"`
	// Level is the minimum log level: "debug", "info" (default), "warn",
	// or "error". The --debug flag, when set, overrides this to "debug".
	Level string `yaml:"level"  envconfig:"DINGO_LOGGING_LEVEL"`
}

// DefaultLoggingConfig returns the default logging configuration.
func DefaultLoggingConfig() LoggingConfig {
	return LoggingConfig{
		Format: "text",
		Level:  "info",
	}
}

// MidnightConfig holds configuration for the Midnight indexer and its
// optional gRPC API surface. Indexing is only active when Enabled is true
// AND Dingo is running in API storage mode -- both are required, since the
// indexer depends on the API-mode indexes to function; Validate rejects
// Enabled without API storage mode. ServerEnabled independently opts into
// serving the stored Midnight state; when enabled, Port must be non-zero.
type MidnightConfig struct {
	// Enabled opts into running the Midnight indexer. Default false: an
	// api-mode deployment that wants Midnight indexing must set this
	// explicitly.
	Enabled bool `yaml:"enabled"           envconfig:"DINGO_MIDNIGHT_ENABLED"`
	// ServerEnabled independently opts into the Midnight gRPC listener.
	// Indexing and serving persisted Midnight rows are separate operations.
	ServerEnabled bool `yaml:"serverEnabled"     envconfig:"DINGO_MIDNIGHT_SERVER_ENABLED"`
	// ReflectionEnabled exposes gRPC service discovery when the server is
	// enabled. It defaults off because reflection broadens the public surface.
	ReflectionEnabled bool   `yaml:"reflectionEnabled" envconfig:"DINGO_MIDNIGHT_REFLECTION_ENABLED"`
	Port              uint   `yaml:"port"              envconfig:"DINGO_MIDNIGHT_PORT"`
	Host              string `yaml:"host"              envconfig:"DINGO_MIDNIGHT_HOST"`

	CNightPolicyID              string `yaml:"cnightPolicyId"`
	CNightAssetName             string `yaml:"cnightAssetName"`
	MappingValidatorAddress     string `yaml:"mappingValidatorAddress"`
	AuthTokenPolicyID           string `yaml:"authTokenPolicyId"`
	AuthTokenAssetName          string `yaml:"authTokenAssetName"`
	CommitteeCandidateAddress   string `yaml:"committeeCandidateAddress"`
	TechnicalCommitteeAddress   string `yaml:"technicalCommitteeAddress"`
	TechnicalCommitteePolicyID  string `yaml:"technicalCommitteePolicyId"`
	CouncilAddress              string `yaml:"councilAddress"`
	CouncilPolicyID             string `yaml:"councilPolicyId"`
	PermissionedCandidatePolicy string `yaml:"permissionedCandidatePolicy"`
}

// DefaultMidnightConfig returns the default Midnight indexer settings.
func DefaultMidnightConfig() MidnightConfig {
	return MidnightConfig{
		Port: 50051,
		Host: "127.0.0.1",
	}
}

// DMQConfig holds configuration for the CIP-0137 Decentralized Message Queue
// running alongside the Cardano stack in the same process.
type DMQConfig struct {
	// Enabled starts the DMQ stack. Default false.
	Enabled bool `yaml:"enabled"                envconfig:"DINGO_DMQ_ENABLED"`
	// Topic names the DMQ instance. It selects the default NetworkMagic for
	// the configured Cardano network; only "mithril" is supported.
	Topic string `yaml:"topic"                  envconfig:"DINGO_DMQ_TOPIC"`
	// NetworkMagic overrides the topic's default DMQ network magic. Required
	// when the Cardano network has no default for the topic.
	NetworkMagic    uint32 `yaml:"networkMagic"           envconfig:"DINGO_DMQ_NETWORK_MAGIC"`
	networkMagicSet bool
	// SocketPath is the Unix socket serving local message submission and
	// notification. It must differ from the Cardano SocketPath.
	SocketPath string `yaml:"socketPath"             envconfig:"DINGO_DMQ_SOCKET_PATH"`
	// SocketMode is the octal permission mode for SocketPath.
	SocketMode string `yaml:"socketMode"             envconfig:"DINGO_DMQ_SOCKET_MODE"`
	// MessageTTL is the longest expiry, in seconds, a submitted message may
	// claim.
	MessageTTL uint `yaml:"messageTtl"             envconfig:"DINGO_DMQ_MESSAGE_TTL"`
	// MinPoolMessageInterval is the shortest time, in seconds, between two
	// messages of one pool that are announced to a peer. dmq-node ends the
	// connection when a pool's messages come closer together than its own
	// setting, which defaults to 60 seconds. Zero announces without spacing.
	MinPoolMessageInterval uint `yaml:"minPoolMessageInterval" envconfig:"DINGO_DMQ_MIN_POOL_MESSAGE_INTERVAL"`
	// MaxMempoolSize bounds the message pool, in megabytes.
	MaxMempoolSize uint `yaml:"maxMempoolSize"         envconfig:"DINGO_DMQ_MAX_MEMPOOL_SIZE"`
	// N2NPort is the TCP port peers connect to. It is independent of the
	// Cardano relay port. Zero, the default, serves local clients only.
	N2NPort uint `yaml:"n2nPort"                envconfig:"DINGO_DMQ_N2N_PORT"`
	// ListenAddress is the IPv4 address the peer listener binds. Empty
	// disables the IPv4 listener.
	ListenAddress string `yaml:"listenAddress" envconfig:"DINGO_DMQ_LISTEN_ADDRESS"`
	// ListenIPv6Address is the IPv6 address the peer listener binds. Empty
	// disables the IPv6 listener.
	ListenIPv6Address string `yaml:"listenIpv6Address" envconfig:"DINGO_DMQ_LISTEN_IPV6_ADDRESS"`
	// TopologyFile is a dmq-node topology file naming the DMQ peers to dial.
	// It is separate from the Cardano topology.
	TopologyFile string `yaml:"topologyFile"           envconfig:"DINGO_DMQ_TOPOLOGY_FILE"`
	// MinPeers is the number of DMQ peers to keep dialed. Inbound connections
	// do not count toward it. It must not exceed MaxPeers.
	MinPeers uint `yaml:"minPeers"               envconfig:"DINGO_DMQ_MIN_PEERS"`
	// MaxPeers is the most DMQ peer connections to hold, inbound and dialed.
	// Inbound ones stop at MaxPeers less the room kept for dialed peers:
	// MinPeers, or the topology's local-root valency if larger. Zero allows
	// none, which needs MinPeers of zero too.
	MaxPeers uint `yaml:"maxPeers"               envconfig:"DINGO_DMQ_MAX_PEERS"`
}

// NetworkMagicExplicit reports whether a source supplied the DMQ network magic.
func (c DMQConfig) NetworkMagicExplicit() bool { return c.networkMagicSet }

// UnmarshalYAML records whether the network magic was explicitly supplied.
func (c *DMQConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := checkPluginFields(node, reflect.TypeFor[DMQConfig]()); err != nil {
		return err
	}
	type plain DMQConfig
	*c = DefaultDMQConfig()
	if err := node.Decode((*plain)(c)); err != nil {
		return err
	}
	c.networkMagicSet = mergedMappingValue(node, "networkMagic") != nil
	return nil
}

func mergeDMQOverlay(base, decoded DMQConfig, node *yaml.Node) DMQConfig {
	result := base
	typ := reflect.TypeFor[DMQConfig]()
	destination := reflect.ValueOf(&result).Elem()
	source := reflect.ValueOf(decoded)
	for i := range typ.NumField() {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "" || name == "-" {
			continue
		}
		value := mergedMappingValue(node, name)
		if value == nil || value.ShortTag() == "!!null" {
			continue
		}
		destination.Field(i).Set(source.Field(i))
	}
	networkMagic := mergedMappingValue(node, "networkMagic")
	result.networkMagicSet = base.networkMagicSet ||
		(networkMagic != nil && networkMagic.ShortTag() != "!!null")
	return result
}

// DefaultDMQConfig returns the default DMQ settings.
func DefaultDMQConfig() DMQConfig {
	return DMQConfig{
		Topic:                  "mithril",
		SocketPath:             "dingo-dmq.socket",
		SocketMode:             DefaultUnixSocketMode,
		MessageTTL:             1800,
		MinPoolMessageInterval: 60,
		MaxMempoolSize:         128,
		ListenAddress:          "0.0.0.0",
		ListenIPv6Address:      "::",
		MinPeers:               3,
		MaxPeers:               10,
	}
}

// DefaultBarkMaxRequestBytes is the default bound on one Bark request
// message: 16 MiB. Archive, database and lifecycle requests are small: a
// FetchBlock reference is under 100 bytes, so 16 MiB holds over 160000 of
// them. The largest legitimate message is an EventService PublishBatch. An
// event carries at most one block, under 92 KiB (the mainnet maxBlockBodySize
// of 90112 bytes plus a maxBlockHeaderSize of 1100), so 16 MiB holds a batch
// of about 170 blocks; a publisher splits a larger batch. It equals the bound
// a Bark client applies to each message it reads.
const DefaultBarkMaxRequestBytes = 16 << 20

type Config struct {
	// ServerCoreNamespace is resolved from an adopted SQL server store at
	// startup. It is internal state, not a YAML, environment or CLI setting.
	ServerCoreNamespace bool `yaml:"-"`

	Plugins PluginsConfig `yaml:"plugins"`
	// PluginStore configures where installed external plugins live, whose
	// signatures an install accepts, and the lock that pins what runs.
	PluginStore PluginStoreConfig `yaml:"pluginStore"`
	// API holds shared TLS policy defaults for every selected
	// plugins.api.* provider. See APIConfig's own doc comment.
	API                    APIConfig `yaml:"api"`
	TlsKeyFilePath         string    `yaml:"tlsKeyFilePath"                               envconfig:"TLS_KEY_FILE_PATH"`
	Topology               string    `yaml:"topology"`
	CardanoConfig          string    `yaml:"cardanoConfig"                                envconfig:"config"`
	DatabasePath           string    `yaml:"databasePath"                                                                                                    split_words:"true"`
	SocketPath             string    `yaml:"socketPath"                                                                                                      split_words:"true"`
	SocketMode             string    `yaml:"socketMode"                                                                                                      split_words:"true"`
	TlsCertFilePath        string    `yaml:"tlsCertFilePath"                              envconfig:"TLS_CERT_FILE_PATH"`
	BindAddr               string    `yaml:"bindAddr"                                                                                     split_words:"true"`
	PrivateBindAddr        string    `yaml:"privateBindAddr"                                                                              split_words:"true"`
	ShutdownTimeout        string    `yaml:"shutdownTimeout"                                                                                                 split_words:"true"`
	LedgerCatchupTimeout   string    `yaml:"ledgerCatchupTimeout"                         envconfig:"DINGO_LEDGER_CATCHUP_TIMEOUT"`
	Network                string    `yaml:"network"`
	NetworkMagic           uint32    `yaml:"networkMagic"                                                                                                    split_words:"true"`
	PrivatePort            uint      `yaml:"privatePort"                                                                                                     split_words:"true"`
	RelayPort              uint      `yaml:"relayPort"                                    envconfig:"port"`
	BarkBaseUrl            string    `yaml:"barkBaseUrl"                                  envconfig:"DINGO_BARK_BASE_URL"`
	BarkBlockDownloadHosts []string  `yaml:"barkBlockDownloadHosts"                       envconfig:"DINGO_BARK_BLOCK_DOWNLOAD_HOSTS"`
	// BarkBlockDownloadAllowPrivateAddresses permits the Bark service and block
	// downloads to use private, loopback, and other special-use addresses.
	// Origin, HTTPS download, redirect, and proxy checks still apply. Default:
	// false.
	BarkBlockDownloadAllowPrivateAddresses bool `yaml:"barkBlockDownloadAllowPrivateAddresses"       envconfig:"DINGO_BARK_BLOCK_DOWNLOAD_ALLOW_PRIVATE_ADDRESSES"`
	BarkPort                               uint `yaml:"barkPort"                                     envconfig:"DINGO_BARK_PORT"`
	// LocalStateQueryViewMaxLifetime is the longest a LocalStateQuery session
	// may hold one acquired ledger snapshot before the node closes it.
	// Default: "5m".
	LocalStateQueryViewMaxLifetime string `yaml:"localStateQueryViewMaxLifetime"               envconfig:"DINGO_LOCAL_STATE_QUERY_VIEW_MAX_LIFETIME"`
	// BarkHost is the interface Bark binds to. Left empty, node.go defaults
	// it to loopback-only (127.0.0.1) whenever the database lifecycle or
	// remote node lifecycle service is mounted, rather than bark's own
	// all-interfaces "0.0.0.0" default; set explicitly to widen that on
	// purpose.
	BarkHost string `yaml:"barkHost"                                     envconfig:"DINGO_BARK_HOST"`
	// BarkClientCAFilePath is a PEM bundle of the CAs that may sign client
	// certificates for Bark. It is required, along with a server key pair
	// (barkTlsCertFilePath/barkTlsKeyFilePath, or tlsCertFilePath/
	// tlsKeyFilePath when those are unset), once certificate fingerprints or
	// client common names are set for the database service, the lifecycle
	// service or EventService publishing. Every other Bark service, and
	// EventService's subscriptions, accept a client that presents no
	// certificate.
	BarkClientCAFilePath string `yaml:"barkClientCaFilePath"                         envconfig:"DINGO_BARK_CLIENT_CA_FILE_PATH"`
	// BarkTlsCertFilePath and BarkTlsKeyFilePath are the TLS key pair Bark
	// serves, set together. Unset (the default), Bark serves the shared
	// tlsCertFilePath/tlsKeyFilePath pair, which UTxO RPC also reads; set
	// them to give Bark its own certificate without changing UTxO RPC's.
	BarkTlsCertFilePath string `yaml:"barkTlsCertFilePath"                          envconfig:"DINGO_BARK_TLS_CERT_FILE_PATH"`
	BarkTlsKeyFilePath  string `yaml:"barkTlsKeyFilePath"                           envconfig:"DINGO_BARK_TLS_KEY_FILE_PATH"`
	// BarkArchiveMaxConcurrentFetches optionally bounds how many
	// ArchiveService FetchBlock requests Bark serves at once; a request over
	// the limit is refused rather than queued. Zero (the default) is
	// unlimited; a negative value is rejected.
	BarkArchiveMaxConcurrentFetches int `yaml:"barkArchiveMaxConcurrentFetches"              envconfig:"DINGO_BARK_ARCHIVE_MAX_CONCURRENT_FETCHES"`
	// BarkArchiveLookupsPerSecond is the sustained rate of block lookups
	// ArchiveService serves across all callers combined. Each lookup can cost
	// a cloud storage request whether or not the block exists, so a FetchBlock
	// whose references do not fit the remaining budget is refused whole. Zero
	// (the default) is unlimited; a negative value is rejected.
	BarkArchiveLookupsPerSecond int `yaml:"barkArchiveLookupsPerSecond"                  envconfig:"DINGO_BARK_ARCHIVE_LOOKUPS_PER_SECOND"`
	// BarkArchiveCallerLookupsPerSecond is the same rate for one caller
	// address (one IPv4 address or one IPv6 /64), so a single client cannot
	// spend the whole global budget. Callers behind one proxy share an
	// allowance. Zero (the default) is unlimited; a negative value is
	// rejected.
	BarkArchiveCallerLookupsPerSecond int `yaml:"barkArchiveCallerLookupsPerSecond"            envconfig:"DINGO_BARK_ARCHIVE_CALLER_LOOKUPS_PER_SECOND"`
	// BarkOperatorCertificateFingerprints pins the client certificates, as
	// hex SHA-256 of their DER bytes, that may call Bark's database service.
	// Empty (the default), with no client common names either, leaves the
	// service open to anonymous callers.
	BarkOperatorCertificateFingerprints []string `yaml:"barkOperatorCertificateFingerprints"          envconfig:"DINGO_BARK_OPERATOR_CERTIFICATE_FINGERPRINTS"`
	// BarkOperatorClientCommonNames lists the client certificate common
	// names that may call Bark's database service, admitted only from a
	// certificate the client CA verified whose subject is the common name
	// alone and whose extended key usage explicitly includes client
	// authentication. Unlike a fingerprint it survives the certificate's
	// renewal, so it suits a private CA that issues the operator's client
	// certificates. Empty (the default) adds nothing; with both lists empty
	// the service stays open to anonymous callers.
	BarkOperatorClientCommonNames []string `yaml:"barkOperatorClientCommonNames" envconfig:"DINGO_BARK_OPERATOR_CLIENT_COMMON_NAMES"`
	// BarkLifecycleEnabled explicitly mounts Bark's remote node lifecycle
	// service. It defaults to false.
	BarkLifecycleEnabled bool `yaml:"barkLifecycleEnabled" envconfig:"DINGO_BARK_LIFECYCLE_ENABLED"`
	// BarkEventEnabled mounts Bark's EventService, which streams the node's
	// internal events to remote subscribers. It defaults to false.
	BarkEventEnabled bool `yaml:"barkEventEnabled" envconfig:"DINGO_BARK_EVENT_ENABLED"`
	// BarkEventPublishEnabled additionally lets EventService accept Publish
	// and PublishBatch. It requires BarkEventEnabled and defaults to false.
	BarkEventPublishEnabled bool `yaml:"barkEventPublishEnabled" envconfig:"DINGO_BARK_EVENT_PUBLISH_ENABLED"`
	// BarkEventPublishOperatorCertificateFingerprints and
	// BarkEventPublishOperatorClientCommonNames limit Publish and
	// PublishBatch, once BarkEventPublishEnabled accepts them, to the
	// client certificates they name, as BarkOperatorCertificateFingerprints
	// and BarkOperatorClientCommonNames do for the database service.
	// Subscriptions and schema calls stay open. Both empty (the default)
	// leaves publishing open to anonymous callers.
	BarkEventPublishOperatorCertificateFingerprints []string `yaml:"barkEventPublishOperatorCertificateFingerprints" envconfig:"DINGO_BARK_EVENT_PUBLISH_OPERATOR_CERTIFICATE_FINGERPRINTS"`
	BarkEventPublishOperatorClientCommonNames       []string `yaml:"barkEventPublishOperatorClientCommonNames" envconfig:"DINGO_BARK_EVENT_PUBLISH_OPERATOR_CLIENT_COMMON_NAMES"`
	// BarkMaxRequestBytes bounds each Connect request message Bark reads,
	// compressed and decompressed. The default is DefaultBarkMaxRequestBytes
	// and zero is unlimited; a negative value is rejected.
	BarkMaxRequestBytes int `yaml:"barkMaxRequestBytes" envconfig:"DINGO_BARK_MAX_REQUEST_BYTES"`
	// BarkEventNodeID is the origin_node_id EventService puts on this
	// node's events. Empty selects a random identifier for each process
	// run, so no host or infrastructure name is published.
	BarkEventNodeID string `yaml:"barkEventNodeId" envconfig:"DINGO_BARK_EVENT_NODE_ID"`
	// BarkEventBufferSize is how many delivered events EventService keeps for
	// resuming subscribers. Zero selects the default.
	BarkEventBufferSize int `yaml:"barkEventBufferSize" envconfig:"DINGO_BARK_EVENT_BUFFER_SIZE"`
	// BarkEventMaxSubscribers bounds concurrent EventService streams. Zero
	// or unset means unlimited.
	BarkEventMaxSubscribers int `yaml:"barkEventMaxSubscribers" envconfig:"DINGO_BARK_EVENT_MAX_SUBSCRIBERS"`
	// BarkEventMaxSubscribersPerClient bounds concurrent EventService streams
	// from one caller address. Zero or unset means unlimited.
	BarkEventMaxSubscribersPerClient int `yaml:"barkEventMaxSubscribersPerClient" envconfig:"DINGO_BARK_EVENT_MAX_SUBSCRIBERS_PER_CLIENT"`
	// BarkEventSources lists other nodes whose Bark EventService this node
	// follows. Each event received is republished on this node's EventBus
	// as a bark.remote_event carrying the source name. It is set in YAML or
	// with dingo.WithBarkEventSources, is not read from the environment,
	// and defaults to none.
	BarkEventSources []BarkEventSource `yaml:"barkEventSources" ignored:"true"`
	// BarkLifecycleOperatorCertificateFingerprints pins the client
	// certificates, as hex SHA-256 of their DER bytes, that may call Bark's
	// lifecycle service. Empty (the default), with no client common names
	// either, leaves it open to anonymous callers.
	BarkLifecycleOperatorCertificateFingerprints []string `yaml:"barkLifecycleOperatorCertificateFingerprints" envconfig:"DINGO_BARK_LIFECYCLE_OPERATOR_CERTIFICATE_FINGERPRINTS"`
	// BarkLifecycleOperatorClientCommonNames lists the client certificate
	// common names that may call Bark's lifecycle service, as
	// BarkOperatorClientCommonNames does for the database service.
	BarkLifecycleOperatorClientCommonNames []string `yaml:"barkLifecycleOperatorClientCommonNames" envconfig:"DINGO_BARK_LIFECYCLE_OPERATOR_CLIENT_COMMON_NAMES"`
	CORSAllowedOrigins                     []string `yaml:"corsAllowedOrigins"                           envconfig:"DINGO_CORS_ALLOWED_ORIGINS"`
	// MetricsBindAddr is the interface used by the unauthenticated
	// Prometheus listener. It defaults to loopback independently of
	// BindAddr; operators must set this field explicitly to expose
	// metrics on a wildcard or remote-scrape address.
	MetricsBindAddr string `yaml:"metricsBindAddr" envconfig:"DINGO_METRICS_BIND_ADDR"`
	MetricsPort     uint   `yaml:"metricsPort"                                                                                                     split_words:"true"`
	// LeaderScheduleEndpoint serves GET /leader/schedule on the metrics
	// listener: the leader schedules this block producer has persisted for
	// its own pools. A future schedule tells anyone who can read it when the
	// producer forges, so it is off by default and the metrics listener must
	// stay private while it is on. It needs a non-zero MetricsPort. With
	// several chains, only the first one's metrics listener exists, so only
	// its schedules are served.
	LeaderScheduleEndpoint bool `yaml:"leaderScheduleEndpoint"                       envconfig:"DINGO_LEADER_SCHEDULE_ENDPOINT"`
	// MetricsAuthToken is ignored; metrics requests do not require authentication.
	MetricsAuthToken string `yaml:"metricsAuthToken" envconfig:"DINGO_METRICS_AUTH_TOKEN"`
	// DebugBindAddr is the interface used by the unauthenticated pprof
	// listener. It defaults to loopback independently of BindAddr and
	// PrivateBindAddr; operators must set this field explicitly to expose
	// pprof on a wildcard or management-network address.
	DebugBindAddr string `yaml:"debugBindAddr"                       envconfig:"DINGO_DEBUG_BIND_ADDR"`
	DebugPort     uint   `yaml:"debugPort"                                    envconfig:"DINGO_DEBUG_PORT"`
	// DebugMutexProfileFraction samples on average 1 in N contended mutex
	// events for the pprof mutex profile. 0 leaves mutex profiling off.
	// It only takes effect while DebugPort is non-zero.
	DebugMutexProfileFraction uint `yaml:"debugMutexProfileFraction"                    envconfig:"DINGO_DEBUG_MUTEX_PROFILE_FRACTION"`
	// DebugBlockProfileRate samples one blocking event per N nanoseconds
	// spent blocked for the pprof block profile. 0 leaves block profiling
	// off; 1 records every event. It only takes effect while DebugPort is
	// non-zero.
	DebugBlockProfileRate uint `yaml:"debugBlockProfileRate"                        envconfig:"DINGO_DEBUG_BLOCK_PROFILE_RATE"`
	// HealthPort serves the liveness (/health, /healthz) and readiness
	// (/readyz) probes on a listener of their own, so an operator can
	// expose them to an orchestrator or load balancer without also
	// exposing Prometheus metrics, pprof, or any API. It binds BindAddr,
	// the same address the relay listener uses and distinct
	// from the API listeners' own bind address: a probe is operational
	// surface, not API surface. 0 disables the listener.
	HealthPort uint `yaml:"healthPort"                                   envconfig:"DINGO_HEALTH_PORT"`
	// HealthReadyGapSlots is how far the chain tip may trail the
	// wall-clock slot while /readyz still reports ready. Liveness ignores
	// it entirely; see internal/health for why the two are separate.
	HealthReadyGapSlots uint `yaml:"healthReadyGapSlots"                          envconfig:"DINGO_HEALTH_READY_GAP_SLOTS"`
	IntersectTip        bool `yaml:"intersectTip"                                                                                                    split_words:"true"`
	// ValidateHistorical validates the complete replay from the selected
	// intersection. The default from-origin sync path must not trust peers to
	// have validated historical blocks for us.
	ValidateHistorical bool `yaml:"validateHistorical"                                                                                              split_words:"true"`
	// StrictUtxoValidation errors out (instead of silently skipping) when a
	// consumed UTxO cannot be found or recovered for a block past the
	// recorded Mithril sync boundary. A non-genesis intersect without a
	// Mithril snapshot should explicitly opt out when pre-intersect UTxOs are
	// intentionally unavailable.
	StrictUtxoValidation bool `yaml:"strictUtxoValidation"                                                                                            split_words:"true"`
	// SkipRewardLiveStakeBackfillCheck has no effect. The ledger's database
	// keeps no reward_live_stake table, so there is no startup scan to skip;
	// the key is accepted so configurations that set it still load.
	SkipRewardLiveStakeBackfillCheck bool `yaml:"skipRewardLiveStakeBackfillCheck"                                                                                split_words:"true"`
	// Tracing enables OpenTelemetry tracing. Disabled by default: with no
	// collector listening, the OTLP exporter logs noisy connection errors.
	// Spans are sent via OTLP HTTP; the destination defaults to the
	// standard OTEL_EXPORTER_OTLP_* env vars unless TracingEndpoint is set.
	Tracing bool `yaml:"tracing"                                      envconfig:"DINGO_TRACING_ENABLED"`
	// TracingComplete enables unsampled lifecycle observations, including
	// catch-up, with sequence counts and a shutdown finalization record.
	TracingComplete bool `yaml:"tracingComplete"                              envconfig:"DINGO_TRACING_COMPLETE"`
	// TracingTransportCapacity bounds retained request-write records per run.
	TracingTransportCapacity int `yaml:"tracingTransportCapacity"                     envconfig:"DINGO_TRACING_TRANSPORT_CAPACITY"`
	// TracingEndpoint is the OTLP HTTP collector URL (for example
	// http://localhost:4318). Setting it enables tracing; empty leaves tracing
	// to Tracing and the destination to the OTEL_EXPORTER_OTLP_* env vars.
	TracingEndpoint string `yaml:"tracingEndpoint"                              envconfig:"DINGO_TRACING_ENDPOINT"`
	// TracingServiceName is the service.name resource attribute on exported spans.
	TracingServiceName string `yaml:"tracingServiceName"                           envconfig:"DINGO_TRACING_SERVICE_NAME"`
	// TracingSampleRatio is the fraction of new traces sampled, from 0 to 1.
	TracingSampleRatio float64 `yaml:"tracingSampleRatio"                           envconfig:"DINGO_TRACING_SAMPLE_RATIO"`

	// TracingAlwaysSamplePools lists stake pool IDs (bech32 or hex key hash)
	// whose blocks are traced regardless of TracingSampleRatio.
	TracingAlwaysSamplePools []string `yaml:"tracingAlwaysSamplePools" envconfig:"DINGO_TRACING_ALWAYS_SAMPLE_POOLS"`

	// TracingStdout redirects spans to stdout instead of OTLP. Requires
	// Tracing to also be enabled. Mostly useful for local debugging.
	TracingStdout   bool     `yaml:"tracingStdout"                 envconfig:"DINGO_TRACING_STDOUT"`
	RunMode         RunMode  `yaml:"runMode"                       envconfig:"DINGO_RUN_MODE"`
	StartEra        StartEra `yaml:"startEra"                      envconfig:"DINGO_START_ERA"`
	ImmutableDbPath string   `yaml:"immutableDbPath"               envconfig:"DINGO_IMMUTABLE_DB_PATH"`
	// Database worker pool tuning (worker count and task queue size)
	DatabaseWorkers   int `yaml:"databaseWorkers"               envconfig:"DINGO_DATABASE_WORKERS"`
	DatabaseQueueSize int `yaml:"databaseQueueSize"             envconfig:"DINGO_DATABASE_QUEUE_SIZE"`
	// BackfillBatchSize is accepted for configuration compatibility and has
	// no effect: the IndexerDB writer sizes its own batches.
	BackfillBatchSize int `yaml:"backfillBatchSize"             envconfig:"DINGO_BACKFILL_BATCH_SIZE"`
	// BlockPipelineEnabled turns on parallel block decode in the chainsync
	// replay loop that reads blocks back from the primary chain and applies
	// them to the ledger. Not consensus-affecting -- it only changes how
	// CBOR decode work is scheduled, not validation or apply behavior. It is
	// enabled by default in core mode except on Musashi, whose extended Conway
	// headers require a decoder the pipeline does not provide. See
	// ledger/state.go.
	BlockPipelineEnabled bool `yaml:"blockPipelineEnabled"          envconfig:"DINGO_BLOCK_PIPELINE_ENABLED"`
	// BlockPipelineValidateEnabled checks VRF/KES and OpCert header
	// cryptography serially during block-pipeline replay. It requires
	// BlockPipelineEnabled. Admission-time header validation remains the
	// authoritative gate because ls.chain is visible to downstream readers
	// before replay reaches this stage. See ledger/state.go.
	BlockPipelineValidateEnabled bool `yaml:"blockPipelineValidateEnabled"  envconfig:"DINGO_BLOCK_PIPELINE_VALIDATE_ENABLED"`
	// LedgerPrefetchAheadEnabled resolves the next block's input UTxOs on a
	// separate goroutine while the current block applies, for blocks under
	// normal validation only. Not consensus-affecting; on by default.
	LedgerPrefetchAheadEnabled bool `yaml:"ledgerPrefetchAheadEnabled"    envconfig:"DINGO_LEDGER_PREFETCH_AHEAD_ENABLED"`
	// LedgerUtxoCheckpointEpochs writes a checkpoint of the live UTxO set at
	// the first epoch boundary after this many epochs since the last one, for
	// recovery when the set's journal cannot bring it to the ledger. Zero
	// writes none. The set is the only copy of the ledger state, so an
	// on-disk database writes them.
	LedgerUtxoCheckpointEpochs int `yaml:"ledgerUtxoCheckpointEpochs"    envconfig:"DINGO_LEDGER_UTXO_CHECKPOINT_EPOCHS"`
	// LedgerUtxoCheckpointKeep is how many checkpoints are retained.
	LedgerUtxoCheckpointKeep int `yaml:"ledgerUtxoCheckpointKeep"      envconfig:"DINGO_LEDGER_UTXO_CHECKPOINT_KEEP"`
	// LedgerUtxoBlockCacheSize is the live UTxO set Badger store's block cache
	// in bytes. Zero keeps Badger's default of 256 MiB, bounded by GOMEMLIMIT.
	LedgerUtxoBlockCacheSize int64 `yaml:"ledgerUtxoBlockCacheSize"      envconfig:"DINGO_LEDGER_UTXO_BLOCK_CACHE_SIZE"`
	// LedgerUtxoMemTableSize is the live UTxO set Badger store's memtable
	// size in bytes. Zero keeps Badger's default of 64 MiB, bounded by
	// GOMEMLIMIT; Badger holds up to six memtables in memory.
	LedgerUtxoMemTableSize int64 `yaml:"ledgerUtxoMemTableSize"        envconfig:"DINGO_LEDGER_UTXO_MEM_TABLE_SIZE"`
	// LedgerValidateAheadEnabled verifies the witness signatures of the
	// validated blocks of a block-apply chunk on worker goroutines while
	// earlier blocks of the chunk apply. Not consensus-affecting; on by
	// default.
	LedgerValidateAheadEnabled bool `yaml:"ledgerValidateAheadEnabled"    envconfig:"DINGO_LEDGER_VALIDATE_AHEAD_ENABLED"`
	// LedgerApplyRowBatchingEnabled is a released setting that no longer has
	// an effect: the ledger writes its state to the LedgerDB, which has no
	// batched row path. It still loads so released configurations start.
	LedgerApplyRowBatchingEnabled bool `yaml:"ledgerApplyRowBatchingEnabled" envconfig:"DINGO_LEDGER_APPLY_ROW_BATCHING_ENABLED"`

	// BlockfetchLowWatermarkEnabled starts blockfetch once one blockfetch
	// range of headers is queued while far from the peer tip, instead of
	// waiting for four ranges. The header queue capacity is unchanged. Not
	// consensus-affecting; off by default.
	BlockfetchLowWatermarkEnabled bool `yaml:"blockfetchLowWatermarkEnabled" envconfig:"DINGO_BLOCKFETCH_LOW_WATERMARK_ENABLED"`

	// Peer targets (0 = use default, -1 = unlimited)
	TargetNumberOfKnownPeers       int `yaml:"targetNumberOfKnownPeers"       envconfig:"DINGO_TARGET_KNOWN_PEERS"`
	TargetNumberOfEstablishedPeers int `yaml:"targetNumberOfEstablishedPeers" envconfig:"DINGO_TARGET_ESTABLISHED_PEERS"`
	TargetNumberOfActivePeers      int `yaml:"targetNumberOfActivePeers"      envconfig:"DINGO_TARGET_ACTIVE_PEERS"`
	TargetNumberOfRootPeers        int `yaml:"targetNumberOfRootPeers"        envconfig:"DINGO_TARGET_ROOT_PEERS"`

	// Per-source quotas for active peers (0 = use default, negative = disable)
	ActivePeersTopologyQuota int `yaml:"activePeersTopologyQuota" envconfig:"DINGO_ACTIVE_PEERS_TOPOLOGY_QUOTA"`
	ActivePeersGossipQuota   int `yaml:"activePeersGossipQuota"   envconfig:"DINGO_ACTIVE_PEERS_GOSSIP_QUOTA"`
	ActivePeersLedgerQuota   int `yaml:"activePeersLedgerQuota"   envconfig:"DINGO_ACTIVE_PEERS_LEDGER_QUOTA"`

	// Peer governor tuning (0 = use default)
	MinHotPeers              int           `yaml:"minHotPeers"              envconfig:"DINGO_MIN_HOT_PEERS"`
	ReconcileInterval        time.Duration `yaml:"reconcileInterval"        envconfig:"DINGO_RECONCILE_INTERVAL"`
	InactivityTimeout        time.Duration `yaml:"inactivityTimeout"        envconfig:"DINGO_INACTIVITY_TIMEOUT"`
	InboundWarmTarget        int           `yaml:"inboundWarmTarget"        envconfig:"DINGO_INBOUND_WARM_TARGET"`
	InboundHotQuota          int           `yaml:"inboundHotQuota"          envconfig:"DINGO_INBOUND_HOT_QUOTA"`
	InboundMinTenure         time.Duration `yaml:"inboundMinTenure"         envconfig:"DINGO_INBOUND_MIN_TENURE"`
	InboundHotScoreThreshold float64       `yaml:"inboundHotScoreThreshold" envconfig:"DINGO_INBOUND_HOT_SCORE_THRESHOLD"`
	InboundPruneAfter        time.Duration `yaml:"inboundPruneAfter"        envconfig:"DINGO_INBOUND_PRUNE_AFTER"`
	InboundDuplexOnlyForHot  bool          `yaml:"inboundDuplexOnlyForHot"  envconfig:"DINGO_INBOUND_DUPLEX_ONLY_FOR_HOT"`
	InboundCooldown          time.Duration `yaml:"inboundCooldown"          envconfig:"DINGO_INBOUND_COOLDOWN"`
	MaxConnectionsPerIP      int           `yaml:"maxConnectionsPerIP"      envconfig:"DINGO_MAX_CONNECTIONS_PER_IP"`
	MaxInboundConns          int           `yaml:"maxInboundConns"          envconfig:"DINGO_MAX_INBOUND_CONNS"`
	MaxNtCConns              int           `yaml:"maxNtCConns"              envconfig:"DINGO_MAX_NTC_CONNS"`
	MaxNtCConnectionsPerIP   int           `yaml:"maxNtCConnectionsPerIP"   envconfig:"DINGO_MAX_NTC_CONNECTIONS_PER_IP"`
	MaxTrustedLocalNtCConns  int           `yaml:"maxTrustedLocalNtCConns"  envconfig:"DINGO_MAX_TRUSTED_LOCAL_NTC_CONNS"`
	// TxSubmissionMaxPerSecond is the per-peer rate of transaction offers
	// the node accepts on inbound TxSubmission; the limiter's burst is twice
	// this. Pointer so that unset (nil, take the default) stays distinct from
	// an explicit 0, which turns the limiter off. Negative is rejected.
	TxSubmissionMaxPerSecond *int `yaml:"txSubmissionMaxPerSecond" envconfig:"DINGO_TX_SUBMISSION_MAX_PER_SECOND"`
	// TrustedNtCIdleTimeout closes a trusted local node-to-client connection
	// that has been idle this long. Zero, the default, means no limit.
	TrustedNtCIdleTimeout time.Duration `yaml:"trustedNtCIdleTimeout"    envconfig:"DINGO_TRUSTED_NTC_IDLE_TIMEOUT"`

	// Cache configuration for the tiered CBOR cache system
	Cache CacheConfig `yaml:"cache"`

	// Chainsync configuration for multi-client support
	Chainsync ChainsyncConfig `yaml:"chainsync"`

	// Genesis bootstrap configuration for from-origin chain selection.
	GenesisBootstrap GenesisBootstrapConfig `yaml:"genesisBootstrap"`

	// History expiry configuration for local immutable block CBOR expiry.
	HistoryExpiry HistoryExpiryConfig `yaml:"historyExpiry"`
	// ImmutableDB controls promotion of block bodies into chunk files; see
	// ImmutableDBConfig. The top-level key database is a rejected legacy
	// section, so this is not nested under it.
	ImmutableDB ImmutableDBConfig `yaml:"immutableDb"`

	// Indexer tunes the IndexerDB that holds API rows in API storage mode.
	Indexer IndexerConfig `yaml:"indexer"`

	// KoiosParity configures the optional in-process Koios reward-parity
	// observer Disabled by default.
	KoiosParity KoiosParityConfig `yaml:"koiosParity"`

	// Off-chain metadata fetcher configuration.
	OffchainMetadata OffchainMetadataConfig `yaml:"offchainMetadata"`

	// CIP-26 off-chain token registry sync (API mode).
	TokenRegistry TokenRegistryConfig `yaml:"tokenRegistry"`

	// Logging configuration (output format and level)
	Logging LoggingConfig `yaml:"logging"`

	// Midnight indexer and gRPC API configuration.
	Midnight MidnightConfig `yaml:"midnight"`
	// DMQ configures the CIP-0137 Decentralized Message Queue stack.
	DMQ DMQConfig `yaml:"dmq"`

	// KES (Key Evolving Signature) configuration for block production
	// SlotsPerKESPeriod is the number of slots in a KES period.
	// After this many slots, the KES key must be evolved to the next period.
	// Default: 129600 (mainnet value = 1.5 days at 1 second per slot)
	SlotsPerKESPeriod uint64 `yaml:"slotsPerKESPeriod" envconfig:"DINGO_SLOTS_PER_KES_PERIOD"`
	// MaxKESEvolutions is the maximum number of times a KES key can evolve.
	// For Cardano's KES depth of 6, this is 2^6 - 2 = 62 evolutions.
	// After this many evolutions, a new operational certificate must be issued.
	// Default: 62
	MaxKESEvolutions uint64 `yaml:"maxKESEvolutions"  envconfig:"DINGO_MAX_KES_EVOLUTIONS"`

	// Block production configuration (SPO mode)
	// Environment variables match cardano-node naming convention for compatibility
	// Note: envconfig.Process("cardano", ...) adds "CARDANO_" prefix automatically
	BlockProducer                 bool   `yaml:"blockProducer"                    envconfig:"BLOCK_PRODUCER"`
	ShelleyVRFKey                 string `yaml:"shelleyVrfKey"                    envconfig:"SHELLEY_VRF_KEY"`
	ShelleyKESKey                 string `yaml:"shelleyKesKey"                    envconfig:"SHELLEY_KES_KEY"`
	ShelleyOperationalCertificate string `yaml:"shelleyOperationalCertificate"    envconfig:"SHELLEY_OPERATIONAL_CERTIFICATE"`
	// ShelleyKESAgentSocket, when set, sources the KES signing key from a
	// running bursa KES agent over the given Unix-domain service socket
	// instead of a local --shelley-kes-key file. The VRF key and operational
	// certificate flags still apply. Mirrors cardano-node's
	// --shelley-kes-agent-socket.
	//
	// Block production is supported on Linux and macOS only, so this flag
	// does not apply on Windows. Relative filesystem paths are resolved once
	// at client construction and reused for every reconnect. The resolved path
	// must fit the platform's sun_path field -- 104 bytes on macOS, 108 on
	// Linux -- because a socket address is a fixed-size struct.
	ShelleyKESAgentSocket string `yaml:"shelleyKesAgentSocket"            envconfig:"SHELLEY_KES_AGENT_SOCKET"`
	// ShelleyKESAgentMode selects the agent service mode: "serve-key" (the
	// agent pushes the evolving KES sign key and the node signs headers
	// locally) or "sign" (the node forwards header bodies and the agent
	// returns signatures; the key never enters the node). Defaults to
	// "serve-key" when a socket is set.
	ShelleyKESAgentMode string `yaml:"shelleyKesAgentMode"              envconfig:"SHELLEY_KES_AGENT_MODE"`
	// ShelleyKESAgentSignTimeout bounds one sign-mode round trip to the KES
	// agent. It must stay below a slot: block production calls the signer
	// synchronously on the slot-aligned loop, so a longer timeout parks
	// forging for several slots when the agent stops answering. Zero uses
	// the client default (500ms).
	ShelleyKESAgentSignTimeout time.Duration `yaml:"shelleyKesAgentSignTimeout"       envconfig:"SHELLEY_KES_AGENT_SIGN_TIMEOUT"`
	// ShelleyKeyWatchInterval, when set, makes a block producer poll its
	// credential files at this interval and reload them in place, as on
	// SIGHUP, once a change has held for two polls -- so a rotated
	// Kubernetes Secret takes effect without a restart. Zero disables it; a
	// non-zero value must be at least 1s. It applies with local key files
	// and with a KES agent in sign mode. In KES agent serve-key mode, where
	// the agent pushes key rotations, it is ignored and a warning is logged.
	ShelleyKeyWatchInterval time.Duration `yaml:"shelleyKeyWatchInterval"          envconfig:"SHELLEY_KEY_WATCH_INTERVAL"`
	// ShelleyKESAgentAddress, when set, signs block headers through a bursa
	// KES agent's remote sign listener (host:port) instead of a local socket.
	// It implies sign mode. The link is TLS 1.3, with the agent authenticated
	// by the server key pin below or, without one, by x509 verification; the
	// client certificate is optional. ShelleyKESAgentPlaintext selects plain
	// TCP instead.
	ShelleyKESAgentAddress string `yaml:"shelleyKesAgentAddress"           envconfig:"SHELLEY_KES_AGENT_ADDRESS"`
	// ShelleyKESAgentAddresses is an ordered list of remote agents, the first
	// first: the node signs through the first one that admits it and moves to
	// the next when a sign fails on the link, keeping that next one admitted
	// ahead of each leader slot so the move needs no fresh connection. It
	// replaces ShelleyKESAgentAddress, which is the same as a one-entry list;
	// every other ShelleyKESAgent* setting applies to each address.
	ShelleyKESAgentAddresses []string `yaml:"shelleyKesAgentAddresses"         envconfig:"SHELLEY_KES_AGENT_ADDRESSES"`
	// ShelleyKESAgentClientCertFile and ShelleyKESAgentClientKeyFile are
	// this node's PEM TLS client certificate and key for the remote agent.
	// They are optional and set as a pair; without them no client
	// certificate is sent.
	ShelleyKESAgentClientCertFile string `yaml:"shelleyKesAgentClientCertFile"    envconfig:"SHELLEY_KES_AGENT_CLIENT_CERT_FILE"`
	ShelleyKESAgentClientKeyFile  string `yaml:"shelleyKesAgentClientKeyFile"     envconfig:"SHELLEY_KES_AGENT_CLIENT_KEY_FILE"`
	// ShelleyKESAgentServerSPKISHA256 pins the remote agent's TLS server key:
	// the hex SHA-256 of its certificate's SubjectPublicKeyInfo, which the
	// agent logs at startup as server_spki_sha256. The agent is authenticated
	// by this pin alone, not by a certificate authority. It is optional:
	// without it the agent's certificate is verified with standard x509
	// against the system roots for the address's host name (SSL_CERT_FILE
	// and SSL_CERT_DIR select a private CA on Unix).
	ShelleyKESAgentServerSPKISHA256 string `yaml:"shelleyKesAgentServerSpkiSha256"  envconfig:"SHELLEY_KES_AGENT_SERVER_SPKI_SHA256"`
	// ShelleyKESAgentCAFile is an optional PEM bundle of the CAs that may
	// sign the remote agent's server certificate, verified for the
	// address's host name in place of the system roots. With
	// ShelleyKESAgentServerSPKISHA256 also set, the agent must pass both.
	// The bundle and the client certificate and key are read again for a
	// new session whenever they change on disk, so they rotate without a
	// restart.
	ShelleyKESAgentCAFile string `yaml:"shelleyKesAgentCaFile" envconfig:"SHELLEY_KES_AGENT_CA_FILE"`
	// ShelleyKESAgentPlaintext runs the remote agent link over plain TCP,
	// for setups where something else secures it, such as a service mesh
	// sidecar. The agent's counterpart is kes_agent.attested_plaintext. A
	// server pin, a server CA and a client certificate need TLS, so it takes
	// none of them.
	ShelleyKESAgentPlaintext bool `yaml:"shelleyKesAgentPlaintext"         envconfig:"SHELLEY_KES_AGENT_PLAINTEXT"`
	// ShelleyKESAgentProfile names the remote agent profile this pool signs
	// for, sent when the agent admits a session. An agent that serves
	// several pools on one listener binds each session to the profile it
	// names; one with a single profile needs none.
	ShelleyKESAgentProfile string `yaml:"shelleyKesAgentProfile"           envconfig:"SHELLEY_KES_AGENT_PROFILE"`
	// ShelleyKESAgentShared marks a sign-mode agent as shared with another
	// producer for the same pool. A shared signer makes the first header it
	// receives for a slot authoritative, so this producer forges only while it
	// has a live upstream connection. The default is false, preserving solo
	// producer behavior.
	ShelleyKESAgentShared bool `yaml:"shelleyKesAgentShared"            envconfig:"SHELLEY_KES_AGENT_SHARED"`
	// BlockProducerPools lists every pool this block producer forges for,
	// each with its own VRF key, operational certificate and KES source. It
	// replaces the single-pool shelleyVrfKey, shelleyKesKey,
	// shelleyOperationalCertificate, shelleyKesAgentSocket,
	// shelleyKesAgentMode, shelleyKesAgentAddress,
	// shelleyKesAgentClientCertFile, shelleyKesAgentClientKeyFile,
	// shelleyKesAgentServerSpkiSha256, shelleyKesAgentPlaintext,
	// shelleyKesAgentProfile and shelleyKesAgentShared settings above, which
	// stay the way to configure
	// one pool; shelleyKesAgentSignTimeout and shelleyKeyWatchInterval apply
	// to every pool. It is set in YAML or with dingo.WithBlockProducerPools, and is not
	// read from the environment.
	BlockProducerPools          []BlockProducerPool `yaml:"blockProducerPools"                                                                      ignored:"true"`
	ForgeSyncToleranceSlots     uint64              `yaml:"forgeSyncToleranceSlots"          envconfig:"DINGO_FORGE_SYNC_TOLERANCE_SLOTS"`
	ForgeStaleGapThresholdSlots uint64              `yaml:"forgeStaleGapThresholdSlots"      envconfig:"DINGO_FORGE_STALE_GAP_THRESHOLD_SLOTS"`
	// ForgeUpstreamStalenessSlots bounds how far the newest block this node
	// holds may trail the corroborated upstream sync target before forging is
	// skipped. 0 (the default) disables it.
	//
	// Opt-in because the comparison is not like-for-like: the newest block
	// this node holds is a BLOCK, while the upstream target is published when
	// a HEADER is admitted, so the two differ by the inter-block gap during
	// ordinary operation. Set it well above the expected gap for the network.
	ForgeUpstreamStalenessSlots uint64 `yaml:"forgeUpstreamStalenessSlots"      envconfig:"DINGO_FORGE_UPSTREAM_STALENESS_SLOTS"`
	// ForgeAppliedTipStalenessSlots optionally bounds the current slot's lag
	// behind newestKnown when a corroborated upstream target is available. A
	// missing target is not evidence that the network is ahead, so the bound is
	// ignored in that state. Zero disables the bound.
	ForgeAppliedTipStalenessSlots uint64 `yaml:"forgeAppliedTipStalenessSlots"    envconfig:"DINGO_FORGE_APPLIED_TIP_STALENESS_SLOTS"`
	// ForgeEndorserBlockStalenessSlots bounds how far a corroborated Leios
	// endorser block may lead the ledger-applied tip before forging is
	// skipped. 0 (the default) disables it.
	//
	// Opt-in and separate from the local unapplied-block cap. This compares a
	// monotonic network-stage announcement watermark against the local applied
	// tip, so it could withhold leader slots indefinitely if the local chain
	// does not adopt the announcing peer's chain.
	ForgeEndorserBlockStalenessSlots uint64 `yaml:"forgeEndorserBlockStalenessSlots" envconfig:"DINGO_FORGE_ENDORSER_BLOCK_STALENESS_SLOTS"`
	// Endorser-block manifest backstops. Pointers so that "the operator
	// never mentioned this" (nil, take the default) stays distinct from
	// an explicit 0, which disables the cap.
	ForgeEBMaxTxRefs *uint64 `yaml:"forgeEbMaxTxRefs"                 envconfig:"DINGO_FORGE_EB_MAX_TX_REFS"`
	ForgeEBMaxBytes  *uint64 `yaml:"forgeEbMaxBytes"                  envconfig:"DINGO_FORGE_EB_MAX_BYTES"`
	// ForgeEBSelectionReserve is how much of the slot endorser-block
	// selection must leave for the ranking block. Zero or negative takes
	// DefaultForgeEBSelectionReserve.
	ForgeEBSelectionReserve time.Duration `yaml:"forgeEbSelectionReserve"          envconfig:"DINGO_FORGE_EB_SELECTION_RESERVE"`
	// ValidateForgedBlock self-validates locally-forged blocks before
	// adoption and diffusion. Defaults to true (fail closed); set to false
	// only to explicitly opt out.
	ValidateForgedBlock bool `yaml:"validateForgedBlock"              envconfig:"DINGO_VALIDATE_FORGED_BLOCK"`

	// CIP0203Enabled adds the build version to forged block identifiers.
	CIP0203Enabled bool `yaml:"cip0203Enabled" envconfig:"DINGO_CIP0203_ENABLED"`

	// MinPoolMargin is the CIP-23 minimum pool margin (minimum variable fee) in
	// basis points, [0, 10000] (150 = 1.5%); 0 disables it. Consensus-affecting
	// and off by default; effective only in Dijkstra and later. Enable a nonzero
	// value only where every node also enables the same value. It is persisted
	// as a startup gate, so changing it on an existing database fails startup.
	MinPoolMargin uint `yaml:"minPoolMargin"                          envconfig:"DINGO_MIN_POOL_MARGIN"`
	// Experimental pre-Dijkstra CIP-50 override. Dijkstra rewards use the
	// enacted MaxPledgeLeverage protocol parameter instead. This setting is
	// consensus-affecting and must match across nodes on local networks.
	PledgeLeverageEnabled bool `yaml:"pledgeLeverageEnabled"                  envconfig:"DINGO_PLEDGE_LEVERAGE_ENABLED"`
	PledgeLeverage        uint `yaml:"pledgeLeverage"                         envconfig:"DINGO_PLEDGE_LEVERAGE"`
	// CIP-0163 full-pot reward distribution. Consensus-affecting; defaults
	// off. When enabled the entire epoch reward pot is distributed to eligible
	// pools and delegators instead of returning the residual to reserves.
	// Enable only on a network where every node also enables it. See
	// ledger/epochengine/reward_calculation.go.
	FullPotRewardsEnabled bool `yaml:"fullPotRewardsEnabled"                  envconfig:"DINGO_FULL_POT_REWARDS_ENABLED"`
	// UnsafeFullPotRewardsOnStandardNetworks is an explicit unsafe override
	// for running CIP-0163 full-pot rewards on predefined public networks.
	// Leave false except for controlled off-consensus experiments.
	UnsafeFullPotRewardsOnStandardNetworks bool `yaml:"unsafeFullPotRewardsOnStandardNetworks" envconfig:"DINGO_UNSAFE_FULL_POT_REWARDS_ON_STANDARD_NETWORKS"`
	// CIP-0163 reward-account inactivity expiry. Consensus-affecting; defaults
	// off. See ledger/epochengine/account_expiry.go.
	DelegatorInactivityEnabled bool   `yaml:"delegatorInactivityEnabled"             envconfig:"DINGO_DELEGATOR_INACTIVITY_ENABLED"`
	DelegatorInactivity        uint64 `yaml:"delegatorInactivity"                    envconfig:"DINGO_DELEGATOR_INACTIVITY"`

	// Leios persistence retention (experimental).
	// LeiosPersistenceRetentionSlots bounds how far behind the highest
	// persisted Leios endorser block uncertified historical-serving records are
	// kept. Zero uses the default: uncertified records are pruned once the
	// immutable point passes their slot. A positive value must cover the
	// stability window and never prunes past the immutable point. Certified
	// endorser blocks are never pruned.
	LeiosPersistenceRetentionSlots uint64 `yaml:"leiosPersistenceRetentionSlots" envconfig:"DINGO_LEIOS_PERSISTENCE_RETENTION_SLOTS"`

	// Leios voting configuration (experimental; votes start once the chain
	// reaches Dijkstra).
	// LeiosVoteSigningKeyFile is the path to a Cardano text-envelope
	// BLS12-381 vote signing key, a JSON array of such envelopes (a rotation
	// pair or a bundle of pools' keys), or a legacy raw hex scalar. When set
	// on a block producer, the node emits Leios votes for endorser blocks for
	// every committee seat the keys hold.
	LeiosVoteSigningKeyFile string `yaml:"leiosVoteSigningKeyFile" envconfig:"DINGO_LEIOS_VOTE_SIGNING_KEY_FILE"`

	// PeerSharing enables the peer sharing protocol, allowing this node
	// to advertise known peers to other nodes on request. Pointer
	// distinguishes "operator did not set this" (nil) from "explicitly
	// false". On a block producer the resolved default is false unless
	// this field is explicitly set to true. Otherwise the default is the
	// cardano-node config.json PeerSharing value, or true when that is unset.
	PeerSharing *bool `yaml:"peerSharing" envconfig:"DINGO_PEER_SHARING"`

	// AdvertiseAddress is the public "IP:port" other nodes can use to reach
	// this node over NtN. When set and peer sharing is enabled, it is
	// included in PeerSharing replies as this node's own address. It is
	// independent of the local socket endpoint; behind NAT or a load balancer
	// the two differ. It must be an
	// IP literal because the PeerSharing wire format carries no hostnames.
	AdvertiseAddress string `yaml:"advertiseAddress" envconfig:"DINGO_ADVERTISE_ADDRESS"`

	// Storage mode: "core" (default) or "api".
	// "core" stores only consensus data
	// (UTxOs, certs, pools, pparams).
	// "api" additionally stores witnesses, scripts,
	// datums, redeemers, and tx metadata.
	// Blockfrost, Kupo and Mesh require "api" mode;
	// UTxO RPC and MCP serve either mode.
	StorageMode string `yaml:"storageMode" envconfig:"DINGO_STORAGE_MODE"`

	// Mithril snapshot bootstrap configuration
	Mithril MithrilConfig `yaml:"mithril"`

	// Database lifecycle (snapshot/restore/truncate) configuration
	DatabaseLifecycle DatabaseLifecycleConfig `yaml:"databaseLifecycle"`

	// PlannerStatsRefreshEnabled runs SQLite's incremental planner-statistics
	// maintenance when the node starts and after each
	// epoch rollover once some table has grown enough since the
	// last run. A database that never ran ANALYZE has no sqlite_stat1, and
	// without it some queries scan most of a large table instead of seeking an
	// index. Small databases use native ANALYZE under a byte cap. Large
	// databases copy at most 1000 rows per table into a bounded scratch
	// database, with additional bounded index-prefix probes.
	// Enabled by default; this is an escape hatch, not a tuning knob. Other
	// metadata backends are unaffected.
	PlannerStatsRefreshEnabled bool `yaml:"plannerStatsRefreshEnabled" envconfig:"DINGO_PLANNER_STATS_REFRESH_ENABLED"`

	// provenance records, for tracked fields, whether their value came
	// from an operator (CLI flag, environment variable, or YAML file) or
	// is still the built-in default. Populated by ApplyFlags and
	// RecordSourceProvenance, not by LoadConfig itself — see provenance.go
	// and RecordSourceProvenance's own doc comment for why.
	provenance Provenance

	// mempoolCapacityDefaulted records that ApplyDefaults chose the Leios
	// mempool capacity because none was configured. It is unexported so no
	// YAML, environment or flag can set it: only a capacity nobody set may
	// follow whether the committee can reach its quorum.
	mempoolCapacityDefaulted bool

	// namedChains contains explicit chains from YAML after each entry has been
	// overlaid on the root configuration. When this is nil, ChainConfigs exposes
	// the ordinary single Cardano node under the name "cardano".
	namedChains map[string]*Config

	// midnightYAMLFields records fields explicitly configured for this
	// effective chain. Network-keyed defaults must not overwrite or clear them.
	midnightYAMLFields map[string]struct{}
}

// ChainConfigs returns the effective named chain configurations in stable
// name order. An ordinary configuration returns its single Cardano node under
// the name "cardano". Every returned Config is deeply cloned.
func (c *Config) ChainConfigs() []NamedChainConfig {
	if c == nil {
		return nil
	}
	if len(c.namedChains) == 0 {
		clone := cloneConfig(c)
		clone.namedChains = nil
		return []NamedChainConfig{{
			Name:   defaultChainInstanceName,
			Config: clone,
		}}
	}
	names := slices.Sorted(maps.Keys(c.namedChains))
	ret := make([]NamedChainConfig, 0, len(names))
	for _, name := range names {
		chainCfg := c.namedChains[name]
		if chainCfg == nil {
			continue
		}
		clone := cloneConfig(chainCfg)
		clone.namedChains = nil
		ret = append(ret, NamedChainConfig{Name: name, Config: clone})
	}
	return ret
}

// HasNamedChains reports whether the loaded YAML explicitly configured a
// chains mapping. A one-entry mapping is still explicit and must not use
// process-global state derived from the root template.
func (c *Config) HasNamedChains() bool {
	return c != nil && c.namedChains != nil
}

// UpdateChainConfigs applies update to the effective chain configurations in
// stable name order. An ordinary configuration updates c itself as the
// "cardano" node. Named configurations are updated in place so later
// ChainConfigs calls observe persisted settings, defaults, and other post-load
// resolution.
func (c *Config) UpdateChainConfigs(
	update func(name string, cfg *Config) error,
) error {
	if c == nil {
		return errors.New("nil config")
	}
	if update == nil {
		return errors.New("nil chain config update")
	}
	if len(c.namedChains) == 0 {
		return update(defaultChainInstanceName, c)
	}
	for _, name := range slices.Sorted(maps.Keys(c.namedChains)) {
		chainCfg := c.namedChains[name]
		if chainCfg == nil {
			return fmt.Errorf("chain %q has no configuration", name)
		}
		if err := update(name, chainCfg); err != nil {
			return fmt.Errorf("chain %q: %w", name, err)
		}
	}
	return nil
}

// PluginsConfig is the canonical configuration tree for compiled-in plugin
// capabilities.
type PluginsConfig struct {
	Storage   StoragePluginsConfig `yaml:"storage"`
	Consensus hostplugin.Selection `yaml:"consensus"`
	Mempool   hostplugin.Selection `yaml:"mempool"`
	API       APIPluginsConfig     `yaml:"api"`
	// Extra holds the selections for every capability that has no field above,
	// keyed by capability name. In YAML the name's dot-separated segments nest
	// under plugins, so "example.widget" is plugins.example.widget with
	// provider and config keys, exactly as storage.blob is plugins.storage.blob.
	Extra map[string]hostplugin.Selection `yaml:"-"`
}

// UnmarshalYAML decodes the built-in selections into their fields and routes
// every other selection into Extra. A mapping is a selection when it has a
// provider or config key, directly or through a merge key; any other mapping
// is a namespace whose keys extend the capability name. A key that is neither
// a built-in field nor part of a selection is an error.
//
// Decoding runs on the parsed nodes, never on re-encoded YAML: an alias may
// refer to an anchor anywhere in the document only while the nodes keep their
// links, and errors must report source lines. Node.Decode does not enforce
// known fields, so checkPluginFields does that first.
func (p *PluginsConfig) UnmarshalYAML(node *yaml.Node) error {
	node = resolvePluginsAlias(node)
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: plugins must be a mapping", node.Line)
	}
	extras := make(map[string]*yaml.Node)
	fixed, _, err := splitPluginsNode(
		node, "", extras, make(map[*yaml.Node]bool),
	)
	if err != nil {
		return err
	}
	if fixed != nil {
		if err := checkPluginFields(
			fixed, reflect.TypeFor[PluginsConfig](),
		); err != nil {
			return err
		}
		type fixedPlugins PluginsConfig
		if err := fixed.Decode((*fixedPlugins)(p)); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(extras)) {
		selectionNode, ok := extras[name]
		if !ok || selectionNode == nil {
			continue
		}
		if err := checkPluginFields(
			selectionNode, reflect.TypeFor[hostplugin.Selection](),
		); err != nil {
			return fmt.Errorf("plugins selection %s: %w", name, err)
		}
		selection := clonePluginSelection(p.Extra[name])
		if err := selectionNode.Decode(&selection); err != nil {
			return fmt.Errorf("plugins selection %s: %w", name, err)
		}
		if p.Extra == nil {
			p.Extra = make(map[string]hostplugin.Selection)
		}
		p.Extra[name] = selection
	}
	return nil
}

// builtinPluginSelectionPaths are the plugins.* paths that have a struct
// field, keyed by capability name.
var builtinPluginSelectionPaths = map[string]struct{}{
	"storage.blob":      {},
	"storage.immutable": {},
	"storage.metadata":  {},
	"storage.backup":    {},
	"consensus":         {},
	"mempool":           {},
	"api.blockfrost":    {},
	"api.kupo":          {},
	"api.mesh":          {},
	"api.utxorpc":       {},
	"api.mcp":           {},
	"api.ogmios":        {},
}

func resolvePluginsAlias(node *yaml.Node) *yaml.Node {
	for node.Kind == yaml.AliasNode && node.Alias != nil {
		node = node.Alias
	}
	return node
}

func isMergeKey(key *yaml.Node) bool {
	return key.Kind == yaml.ScalarNode && key.Value == "<<" &&
		key.ShortTag() == "!!merge"
}

// pluginMappingEntries returns the key and value pairs of a mapping with its
// merge keys applied: an explicit key wins over a merged one, and an earlier
// merged mapping wins over a later one. visiting holds the mappings whose
// merges are being expanded, so a merge that reaches its own mapping is an
// error rather than unbounded recursion.
func pluginMappingEntries(
	node *yaml.Node,
	visiting map[*yaml.Node]bool,
) ([]*yaml.Node, error) {
	if visiting[node] {
		return nil, fmt.Errorf(
			"line %d: merge key refers to the mapping that contains it",
			node.Line,
		)
	}
	visiting[node] = true
	defer delete(visiting, node)
	var explicit, merged []*yaml.Node
	seen := make(map[string]bool)
	explicitLine := make(map[string]int)
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if !isMergeKey(key) {
			// The decoder's duplicate-key check never sees a namespace
			// or extra selection, which are taken apart here.
			if line, ok := explicitLine[key.Value]; ok {
				return nil, fmt.Errorf(
					"line %d: mapping key %q already defined at line %d",
					key.Line,
					key.Value,
					line,
				)
			}
			explicitLine[key.Value] = key.Line
			explicit = append(explicit, key, value)
			seen[key.Value] = true
			continue
		}
		value = resolvePluginsAlias(value)
		sources := []*yaml.Node{value}
		if value.Kind == yaml.SequenceNode {
			sources = value.Content
		}
		for _, source := range sources {
			source = resolvePluginsAlias(source)
			if source.Kind != yaml.MappingNode {
				return nil, fmt.Errorf(
					"line %d: merge key value must be a mapping or a sequence of mappings",
					source.Line,
				)
			}
			pairs, err := pluginMappingEntries(source, visiting)
			if err != nil {
				return nil, err
			}
			merged = append(merged, pairs...)
		}
	}
	for i := 0; i+1 < len(merged); i += 2 {
		if seen[merged[i].Value] {
			continue
		}
		seen[merged[i].Value] = true
		explicit = append(explicit, merged[i], merged[i+1])
	}
	return explicit, nil
}

func isPluginSelection(pairs []*yaml.Node) bool {
	for i := 0; i+1 < len(pairs); i += 2 {
		switch pairs[i].Value {
		case "provider", "config":
			return true
		}
	}
	return false
}

// splitPluginsNode walks the plugins mapping. It returns a mapping holding
// only what the struct decode must see, with namespace merge keys applied,
// and collects selection nodes for non-built-in capabilities into extras. The
// bool reports whether extras were taken from beneath node, so a namespace
// emptied that way is dropped. onPath holds the namespaces being walked, so an
// alias to an enclosing namespace is an error rather than unbounded recursion.
func splitPluginsNode(
	node *yaml.Node,
	path string,
	extras map[string]*yaml.Node,
	onPath map[*yaml.Node]bool,
) (*yaml.Node, bool, error) {
	node = resolvePluginsAlias(node)
	if node.Kind != yaml.MappingNode {
		return node, false, nil
	}
	if onPath[node] {
		return nil, false, fmt.Errorf(
			"line %d: plugins.%s refers to a mapping that contains it",
			node.Line,
			path,
		)
	}
	pairs, err := pluginMappingEntries(node, make(map[*yaml.Node]bool))
	if err != nil {
		return nil, false, err
	}
	if path != "" && isPluginSelection(pairs) {
		if _, ok := builtinPluginSelectionPaths[path]; ok {
			return node, false, nil
		}
		if slices.ContainsFunc(
			hostplugin.AllCapabilities(),
			func(c hostplugin.Capability) bool { return c.Name() == path },
		) {
			return nil, false, fmt.Errorf(
				"line %d: plugins.%s has no selection",
				node.Line,
				path,
			)
		}
		if err := validatePluginSelectionName(path); err != nil {
			return nil, false, fmt.Errorf("line %d: %w", node.Line, err)
		}
		// A host cannot declare a name nested with a built-in one, and
		// the built-in environment overlay would claim its variables.
		for _, builtin := range hostplugin.AllCapabilities() {
			name := builtin.Name()
			if strings.HasPrefix(path, name+".") ||
				strings.HasPrefix(name, path+".") {
				return nil, false, fmt.Errorf(
					"line %d: plugins.%s nests with built-in capability %s",
					node.Line,
					path,
					name,
				)
			}
		}
		if _, ok := extras[path]; ok {
			return nil, false, fmt.Errorf(
				"line %d: plugins.%s is already defined",
				node.Line,
				path,
			)
		}
		extras[path] = node
		return nil, true, nil
	}
	onPath[node] = true
	defer delete(onPath, node)
	out := &yaml.Node{
		Kind:   yaml.MappingNode,
		Tag:    node.Tag,
		Line:   node.Line,
		Column: node.Column,
	}
	tookExtras := false
	for i := 0; i+1 < len(pairs); i += 2 {
		key, value := pairs[i], pairs[i+1]
		child := key.Value
		if path != "" {
			child = path + "." + key.Value
		}
		kept, took, err := splitPluginsNode(value, child, extras, onPath)
		if err != nil {
			return nil, false, err
		}
		tookExtras = tookExtras || took
		if kept == nil || (took && len(kept.Content) == 0) {
			continue
		}
		out.Content = append(out.Content, key, kept)
	}
	if tookExtras && len(out.Content) == 0 {
		return nil, true, nil
	}
	return out, tookExtras, nil
}

// checkPluginFields reports a mapping key that names no field of t, the check
// a decoder enforcing known fields makes, with the key's source line. It
// descends only into struct-typed fields, so free-form provider config maps
// are not checked.
func checkPluginFields(node *yaml.Node, t reflect.Type) error {
	node = resolvePluginsAlias(node)
	if node.Kind != yaml.MappingNode || t.Kind() != reflect.Struct {
		return nil
	}
	fields := make(map[string]reflect.Type, t.NumField())
	for field := range t.Fields() {
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = strings.ToLower(field.Name)
		}
		fields[name] = field.Type
	}
	pairs, err := pluginMappingEntries(node, make(map[*yaml.Node]bool))
	if err != nil {
		return err
	}
	for i := 0; i+1 < len(pairs); i += 2 {
		key := pairs[i]
		fieldType, ok := fields[key.Value]
		if !ok {
			return fmt.Errorf(
				"line %d: field %s not found in type %s",
				key.Line,
				key.Value,
				t,
			)
		}
		if err := checkPluginFields(pairs[i+1], fieldType); err != nil {
			return err
		}
	}
	return nil
}

// validatePluginSelectionName checks that name could be a capability name by
// parsing it at an arbitrary contract version.
func validatePluginSelectionName(name string) error {
	if _, err := hostplugin.ParseCapability(name + "/v0"); err != nil {
		return fmt.Errorf(
			"plugins.%s is not a capability selection: %w",
			name,
			err,
		)
	}
	return nil
}

type StoragePluginsConfig struct {
	// Immutable configures the provider selected by the blob provider.
	Immutable hostplugin.Selection `yaml:"immutable"`
	Backup    hostplugin.Selection `yaml:"backup"`
	Blob      hostplugin.Selection `yaml:"blob"`
	Metadata  hostplugin.Selection `yaml:"metadata"`
}

type APIPluginsConfig struct {
	Blockfrost hostplugin.Selection `yaml:"blockfrost"`
	Kupo       hostplugin.Selection `yaml:"kupo"`
	Mesh       hostplugin.Selection `yaml:"mesh"`
	Utxorpc    hostplugin.Selection `yaml:"utxorpc"`
	Mcp        hostplugin.Selection `yaml:"mcp"`
	Ogmios     hostplugin.Selection `yaml:"ogmios"`
}

// APIConfig holds the shared TLS policy defaults
// applied to every selected plugins.api.* provider unless that
// provider's own plugins.api.<name>.config.tls
// overrides a field. See ARCHITECTURE.md's "API security" section and
// internal/apiconfig for the merge/validation rules; composition (node.go)
// performs the actual per-provider merge, not this package.
//
// bindAddr, debugBindAddr, and corsAllowedOrigins deliberately
// stay at the Config root rather than moving under this section: bindAddr is
// not API-specific (the relay/NtN listener uses it too) and remains the
// fallback for an explicitly empty Blockfrost or MCP provider host,
// debugBindAddr controls the separate pprof listener, and corsAllowedOrigins
// already applies uniformly to every API provider, so
// duplicating the shared settings here would add another source of truth.
type APIConfig struct {
	TLS apiconfig.TLSPolicy `yaml:"tls"`
}

func defaultPluginsConfig() PluginsConfig {
	return PluginsConfig{
		Storage: StoragePluginsConfig{
			Blob: hostplugin.Selection{
				Provider: "badger",
				Config:   map[string]any{},
			},
			Metadata: hostplugin.Selection{
				Provider: "sqlite",
				Config:   map[string]any{},
			},
		},
		Consensus: hostplugin.Selection{
			Provider: "praos",
			Config:   map[string]any{},
		},
		Mempool: hostplugin.Selection{
			Provider: DefaultMempoolImplementation,
			Config: map[string]any{
				"evictionWatermark":    DefaultEvictionWatermark,
				"rejectionWatermark":   DefaultRejectionWatermark,
				"revalidationDeltaCap": DefaultMempoolRevalidationDeltaCap,
			},
		},
		API: APIPluginsConfig{
			Blockfrost: hostplugin.Selection{
				Provider: "builtin",
				Config: map[string]any{
					"port": 3000,
					"host": "127.0.0.1",
				},
			},
			Kupo: hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": 0},
			},
			Mesh: hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": 8080},
			},
			Utxorpc: hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": 9090},
			},
			Mcp: hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": 0},
			},
			Ogmios: hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": 0},
			},
		},
	}
}

// midnightNetworkDefaults holds per-network Midnight constants sourced from
// Acropolis. At the time these defaults were added, Acropolis published
// constants for mainnet and preview only.
// https://github.com/input-output-hk/acropolis/tree/master/processes/midnight_indexer
var midnightNetworkDefaults = map[string]MidnightConfig{
	"mainnet": {
		CNightPolicyID:              "0691b2fecca1ac4f53cb6dfb00b7013e561d1f34403b957cbb5af1fa",
		CNightAssetName:             "4e49474854",
		MappingValidatorAddress:     "addr_test1wplxjzranravtp574s2wz00md7vz9rzpucu252je68u9a8qzjheng",
		TechnicalCommitteeAddress:   "addr_test1wqx3yfmsp82nmtyjj4k86s3l04l6lvwaqh2vk2ygcge7kdsk4xc7j",
		TechnicalCommitteePolicyID:  "0d12277009d53dac92956c7d423f7d7fafb1dd05d4cb2888c233eb36",
		CouncilAddress:              "addr_test1wqqwkauz0ypglg5e4u780kcp8hzt75u72yg6z7td62gnk0qed0p06",
		CouncilPolicyID:             "00eb778279028fa299af3c77db013dc4bf539e5111a1796dd2913b3c",
		PermissionedCandidatePolicy: "f8625f11a58fa5ab5b85502a8fe5c843ece460c9c5f9273be17d3424",
	},
	"preview": {
		CNightPolicyID:              "d2dbff622e509dda256fedbd31ef6e9fd98ed49ad91d5c0e07f68af1",
		MappingValidatorAddress:     "addr_test1wplxjzranravtp574s2wz00md7vz9rzpucu252je68u9a8qzjheng",
		CommitteeCandidateAddress:   "addr_test1wz5ax0hjvhx2uqef8sqrxnmfywd37hea4truhqxu4yxp9hsvggkfm",
		TechnicalCommitteeAddress:   "addr_test1wptcy7h9rmkhdnhn3jvm6tuhehcq2hhhzntvn00nq79ph8c44v43j",
		TechnicalCommitteePolicyID:  "57827ae51eed76cef38c99bd2f97cdf0055ef714d6c9bdf3078a1b9f",
		CouncilAddress:              "addr_test1wzy47zdsq22pg9l48c5v0f835ljdjzkz47sa5za9cehcejcw28k2d",
		CouncilPolicyID:             "895f09b002941417f53e28c7a4f1a7e4d90ac2afa1da0ba5c66f8ccb",
		PermissionedCandidatePolicy: "24dccfce2576ae6fa7149bc485850656ae6faf9f4158891316773a78",
	},
}

func applyMidnightNetworkDefaults(cfg *Config) {
	if cfg == nil {
		return
	}
	defaults, ok := midnightNetworkDefaults[cfg.Network]
	if !ok {
		return
	}
	// A blank YAML value receives a default and must follow later network
	// changes. Only nonempty overrides belong to the configured network.
	apply := func(key string, field *string, value string) {
		if *field == "" {
			delete(cfg.midnightYAMLFields, key)
			*field = value
		}
	}
	midnight := &cfg.Midnight
	apply("cnightPolicyId", &midnight.CNightPolicyID, defaults.CNightPolicyID)
	apply("cnightAssetName", &midnight.CNightAssetName, defaults.CNightAssetName)
	apply(
		"mappingValidatorAddress",
		&midnight.MappingValidatorAddress,
		defaults.MappingValidatorAddress,
	)
	apply(
		"authTokenAssetName",
		&midnight.AuthTokenAssetName,
		defaults.AuthTokenAssetName,
	)
	apply(
		"committeeCandidateAddress",
		&midnight.CommitteeCandidateAddress,
		defaults.CommitteeCandidateAddress,
	)
	apply(
		"technicalCommitteeAddress",
		&midnight.TechnicalCommitteeAddress,
		defaults.TechnicalCommitteeAddress,
	)
	apply(
		"technicalCommitteePolicyId",
		&midnight.TechnicalCommitteePolicyID,
		defaults.TechnicalCommitteePolicyID,
	)
	apply("councilAddress", &midnight.CouncilAddress, defaults.CouncilAddress)
	apply("councilPolicyId", &midnight.CouncilPolicyID, defaults.CouncilPolicyID)
	apply(
		"permissionedCandidatePolicy",
		&midnight.PermissionedCandidatePolicy,
		defaults.PermissionedCandidatePolicy,
	)
}

func clearMidnightNetworkDefaults(cfg *Config, network string) {
	if cfg == nil {
		return
	}
	defaults, ok := midnightNetworkDefaults[network]
	if !ok {
		return
	}
	if !cfg.midnightYAMLFieldSet("cnightPolicyId") &&
		cfg.Midnight.CNightPolicyID == defaults.CNightPolicyID {
		cfg.Midnight.CNightPolicyID = ""
	}
	if !cfg.midnightYAMLFieldSet("cnightAssetName") &&
		cfg.Midnight.CNightAssetName == defaults.CNightAssetName {
		cfg.Midnight.CNightAssetName = ""
	}
	if !cfg.midnightYAMLFieldSet("mappingValidatorAddress") &&
		cfg.Midnight.MappingValidatorAddress == defaults.MappingValidatorAddress {
		cfg.Midnight.MappingValidatorAddress = ""
	}
	if !cfg.midnightYAMLFieldSet("authTokenAssetName") &&
		cfg.Midnight.AuthTokenAssetName == defaults.AuthTokenAssetName {
		cfg.Midnight.AuthTokenAssetName = ""
	}
	if !cfg.midnightYAMLFieldSet("committeeCandidateAddress") &&
		cfg.Midnight.CommitteeCandidateAddress == defaults.CommitteeCandidateAddress {
		cfg.Midnight.CommitteeCandidateAddress = ""
	}
	if !cfg.midnightYAMLFieldSet("technicalCommitteeAddress") &&
		cfg.Midnight.TechnicalCommitteeAddress == defaults.TechnicalCommitteeAddress {
		cfg.Midnight.TechnicalCommitteeAddress = ""
	}
	if !cfg.midnightYAMLFieldSet("technicalCommitteePolicyId") &&
		cfg.Midnight.TechnicalCommitteePolicyID == defaults.TechnicalCommitteePolicyID {
		cfg.Midnight.TechnicalCommitteePolicyID = ""
	}
	if !cfg.midnightYAMLFieldSet("councilAddress") &&
		cfg.Midnight.CouncilAddress == defaults.CouncilAddress {
		cfg.Midnight.CouncilAddress = ""
	}
	if !cfg.midnightYAMLFieldSet("councilPolicyId") &&
		cfg.Midnight.CouncilPolicyID == defaults.CouncilPolicyID {
		cfg.Midnight.CouncilPolicyID = ""
	}
	if !cfg.midnightYAMLFieldSet("permissionedCandidatePolicy") &&
		cfg.Midnight.PermissionedCandidatePolicy == defaults.PermissionedCandidatePolicy {
		cfg.Midnight.PermissionedCandidatePolicy = ""
	}
}

// ReapplyMidnightNetworkDefaults re-derives the network-keyed Midnight
// defaults after a caller has changed cfg.Network. ApplyFlags already does
// this inline for a CLI flag that changes Network; this exported wrapper
// gives any other caller that changes cfg.Network after LoadConfig/ApplyFlags
// have run (e.g. internal/settingsresolve.Apply resuming Network from a
// persisted gate) the same re-derivation, so the previous network's
// constants do not linger under the new network. Explicitly configured
// values are preserved: clearMidnightNetworkDefaults skips any field the
// config file set (Config.midnightYAMLFieldSet), and applyMidnightNetworkDefaults
// only fills fields that are still empty.
func ReapplyMidnightNetworkDefaults(cfg *Config, previousNetwork string) {
	if cfg.Network != previousNetwork {
		clearMidnightNetworkDefaults(cfg, previousNetwork)
	}
	applyMidnightNetworkDefaults(cfg)
}

// MithrilConfig holds configuration for Mithril snapshot bootstrapping.
type MithrilConfig struct {
	// Enabled makes `dingo serve` sync from Mithril while it is behind the
	// aggregator's certified immutable tip, falling back to Ouroboros on any
	// failure. It requires core storage mode and defaults to false, which
	// leaves serve with Ouroboros only. `dingo mithril sync` does not consult
	// it.
	Enabled bool `yaml:"enabled"                envconfig:"DINGO_MITHRIL_ENABLED"`
	// WindowChunks bounds the immutable chunks held on disk at once while a
	// node-managed sync downloads ahead of ledger replay. They wait
	// undecoded, so it does not bound memory; BatchChunks does.
	WindowChunks int `yaml:"windowChunks"           envconfig:"DINGO_MITHRIL_WINDOW_CHUNKS"`
	// BatchChunks is the number of chunks applied per ledger batch. It must
	// not exceed WindowChunks.
	BatchChunks int `yaml:"batchChunks"            envconfig:"DINGO_MITHRIL_BATCH_CHUNKS"`
	// DownloadWorkers is the number of concurrent chunk downloads.
	DownloadWorkers int `yaml:"downloadWorkers"        envconfig:"DINGO_MITHRIL_DOWNLOAD_WORKERS"`
	// MinGapChunks is the smallest number of certified chunks ahead of the
	// applied tip that makes a node-managed sync worth starting.
	MinGapChunks uint64 `yaml:"minGapChunks"           envconfig:"DINGO_MITHRIL_MIN_GAP_CHUNKS"`
	// CheckInterval is how often a live node re-checks the aggregator for a
	// gap worth syncing.
	CheckInterval time.Duration `yaml:"checkInterval"          envconfig:"DINGO_MITHRIL_CHECK_INTERVAL"`
	// RetryBackoff is how long node-managed sync waits after a Mithril
	// failure before trying again; Ouroboros keeps syncing meanwhile.
	RetryBackoff time.Duration `yaml:"retryBackoff"           envconfig:"DINGO_MITHRIL_RETRY_BACKOFF"`
	// AggregatorURL overrides the default aggregator URL for the network.
	// If empty, the URL is auto-detected from the configured network.
	AggregatorURL string `yaml:"aggregatorUrl"          envconfig:"DINGO_MITHRIL_AGGREGATOR_URL"`
	// AllowInsecureHTTP permits AggregatorURL and the snapshot artifact
	// locations the aggregator returns to use plain HTTP instead of
	// HTTPS. Defaults to false; this is an explicit escape hatch for
	// local development and tests against a plaintext aggregator and
	// should not be enabled in production.
	AllowInsecureHTTP bool `yaml:"allowInsecureHttp"      envconfig:"DINGO_MITHRIL_ALLOW_INSECURE_HTTP"`
	// Backend selects the Mithril artifact backend: "v2" (default) uses
	// incremental Cardano database artifacts. "v1" is no longer supported and
	// is rejected by validation.
	Backend string `yaml:"backend"                envconfig:"DINGO_MITHRIL_BACKEND"`
	// PinnedDigest selects an exact Mithril artifact for a fresh bootstrap: a
	// Cardano database artifact hash. It is rejected
	// for catch-up runs and may not conflict with the durable artifact pin used
	// to resume an interrupted import.
	PinnedDigest string `yaml:"pinnedDigest"           envconfig:"DINGO_MITHRIL_PINNED_DIGEST"`
	// DownloadDir is the directory where snapshot archives are downloaded.
	// If empty, a randomized temporary directory is created automatically.
	DownloadDir string `yaml:"downloadDir"            envconfig:"DINGO_MITHRIL_DOWNLOAD_DIR"`
	// DownloadIdleTimeout is the maximum idle time to wait for snapshot
	// response headers or body bytes before retrying. Empty uses the
	// downloader default; a negative duration disables idle detection.
	DownloadIdleTimeout string `yaml:"downloadIdleTimeout"    envconfig:"DINGO_MITHRIL_DOWNLOAD_IDLE_TIMEOUT"`
	// DownloadMaxIdleRetries is the number of consecutive idle retries
	// allowed without additional bytes. Zero uses the downloader default.
	DownloadMaxIdleRetries int `yaml:"downloadMaxIdleRetries" envconfig:"DINGO_MITHRIL_DOWNLOAD_MAX_IDLE_RETRIES"`
	// DownloadMaxBytes bounds each compressed Mithril object, including
	// resumed bytes. Zero uses the built-in limit for each object type. A
	// positive value replaces those limits for every object, and raising it
	// lowers how many immutable archives download concurrently.
	DownloadMaxBytes int64 `yaml:"downloadMaxBytes"       envconfig:"DINGO_MITHRIL_DOWNLOAD_MAX_BYTES"`
	// CleanupAfterLoad controls whether temporary files are removed
	// after the ImmutableDB has been loaded.
	CleanupAfterLoad bool `yaml:"cleanupAfterLoad"       envconfig:"DINGO_MITHRIL_CLEANUP"`
	// VerifyCertificates enables STM certificate-chain verification during
	// bootstrap. When true, bootstrap requires the Cardano network config's
	// pinned Mithril genesis verification key and verifies the chain back to it.
	// False explicitly selects the unverified bootstrap flow.
	VerifyCertificates bool `yaml:"verifyCertificates"     envconfig:"DINGO_MITHRIL_VERIFY_CERTS"`
	// Signer configures the Mithril signer, which signs the aggregator's
	// stake distribution with the pool's KES key and operational certificate.
	Signer MithrilSignerConfig `yaml:"signer"`
	// Server configures snapshot production and serving
	// (`dingo mithril snapshot create` and `dingo mithril serve`).
	Server MithrilServerConfig `yaml:"server"`
}

// DefaultMithrilConfig returns the Mithril settings a node starts from.
// Enabled is false.
func DefaultMithrilConfig() MithrilConfig {
	return MithrilConfig{
		WindowChunks:       DefaultMithrilWindowChunks,
		BatchChunks:        DefaultMithrilBatchChunks,
		DownloadWorkers:    DefaultMithrilDownloadWorkers,
		MinGapChunks:       DefaultMithrilMinGapChunks,
		CheckInterval:      DefaultMithrilCheckInterval,
		RetryBackoff:       DefaultMithrilRetryBackoff,
		Backend:            "v2",
		CleanupAfterLoad:   true,
		VerifyCertificates: true,
		Server: MithrilServerConfig{
			Port: DefaultMithrilServerPort,
		},
	}
}

// MithrilServerConfig holds configuration for producing Mithril snapshot
// artifacts and serving them over HTTP. All endpoints accept anonymous requests.
type MithrilServerConfig struct {
	// Port is the TCP port `dingo mithril serve` listens on.
	Port uint `yaml:"port"                    envconfig:"DINGO_MITHRIL_SERVER_PORT"`
	// PublicBaseURL is the public HTTP(S) origin used in snapshot download locations.
	PublicBaseURL string `yaml:"publicBaseUrl"           envconfig:"DINGO_MITHRIL_SERVER_PUBLIC_BASE_URL"`
	// ArtifactStore is where produced artifacts are kept and served from: a
	// filesystem directory, or an s3://bucket/prefix or gcs://bucket/prefix
	// URI (binaries built with dingo_extra_plugins).
	ArtifactStore string `yaml:"artifactStore"           envconfig:"DINGO_MITHRIL_SERVER_ARTIFACT_STORE"`
	// RedirectBaseURL, when set, makes the server answer archive requests
	// with a redirect to this base URL plus the object key instead of
	// streaming the object itself. Use it with a remote ArtifactStore whose
	// objects are publicly readable at that URL.
	RedirectBaseURL string `yaml:"redirectBaseUrl"         envconfig:"DINGO_MITHRIL_SERVER_REDIRECT_BASE_URL"`
	// KeepSnapshots is how many of the newest snapshots to retain after
	// `dingo mithril snapshot create` writes a new one. Zero keeps all.
	KeepSnapshots int `yaml:"keepSnapshots"           envconfig:"DINGO_MITHRIL_SERVER_KEEP_SNAPSHOTS"`
	// AncillarySigningKeyFile is the Ed25519 key that signs the ancillary
	// manifest of produced snapshots, in the Mithril JSON-hex key format.
	AncillarySigningKeyFile string `yaml:"ancillarySigningKeyFile" envconfig:"DINGO_MITHRIL_SERVER_ANCILLARY_SIGNING_KEY_FILE"`
	// TLSEnabled serves HTTPS using the shared tlsCertFilePath and
	// tlsKeyFilePath. It is off by default and is optional on every bind address.
	TLSEnabled bool `yaml:"tlsEnabled"              envconfig:"DINGO_MITHRIL_SERVER_TLS_ENABLED"`
	// Aggregator configures certificate production for the stored snapshots.
	Aggregator MithrilAggregatorConfig `yaml:"aggregator"`
}

// MithrilAggregatorConfig configures the aggregator that collects signer
// registrations and signatures and certifies stored snapshots. It runs on the
// `dingo mithril serve` listener.
type MithrilAggregatorConfig struct {
	// Enabled mounts the signer registration and signature endpoints.
	Enabled bool `yaml:"enabled"               envconfig:"DINGO_MITHRIL_AGGREGATOR_ENABLED"`
	// Epoch is the epoch signers register for; the genesis certificate is
	// issued at the epoch before it, so it must be at least 1.
	Epoch uint64 `yaml:"epoch"                 envconfig:"DINGO_MITHRIL_AGGREGATOR_EPOCH"`
	// K, M and PhiF are the STM protocol parameters: the quorum of lottery
	// indices, the lottery size and the lottery win probability.
	K    uint64  `yaml:"k"                     envconfig:"DINGO_MITHRIL_AGGREGATOR_K"`
	M    uint64  `yaml:"m"                     envconfig:"DINGO_MITHRIL_AGGREGATOR_M"`
	PhiF float64 `yaml:"phiF"                  envconfig:"DINGO_MITHRIL_AGGREGATOR_PHI_F"`
	// GenesisSigningKeyFile holds the Ed25519 genesis signing key, in the
	// Mithril JSON-hex key format, that signs the genesis certificate.
	GenesisSigningKeyFile string `yaml:"genesisSigningKeyFile" envconfig:"DINGO_MITHRIL_AGGREGATOR_GENESIS_SIGNING_KEY_FILE"`
	// StakeDistributionFile holds the epoch's trusted stake distribution, a
	// JSON object mapping each signer's pool ID to an object holding its
	// stake in lovelace ("stake") and the hex of its 96-byte BLS
	// verification key ("verification_key"). Signer stake comes from this
	// file, not from registration requests, and a signer can register only
	// the key the file pins to its pool.
	StakeDistributionFile string `yaml:"stakeDistributionFile" envconfig:"DINGO_MITHRIL_AGGREGATOR_STAKE_DISTRIBUTION_FILE"`
	// CloseStakeFraction is the share of the stake distribution's total that
	// registered signers must hold before the signer set can be closed. Zero
	// or unset means 2/3; otherwise it must be in (0, 1].
	CloseStakeFraction float64 `yaml:"closeStakeFraction"    envconfig:"DINGO_MITHRIL_AGGREGATOR_CLOSE_STAKE_FRACTION"`
	// OperatorTokenFile is a legacy configuration input with no effect.
	// Dingo APIs do not authenticate or authorize callers.
	OperatorTokenFile string `yaml:"operatorTokenFile"     envconfig:"DINGO_MITHRIL_AGGREGATOR_OPERATOR_TOKEN_FILE"`
}

// MithrilSignerConfig holds configuration for the Mithril signer.
type MithrilSignerConfig struct {
	// Enabled runs the signer alongside the node.
	Enabled bool `yaml:"enabled"            envconfig:"DINGO_MITHRIL_SIGNER_ENABLED"`
	// KESKey is the pool's KES signing key file. When block production is
	// also enabled it must be the block producer's key file.
	KESKey string `yaml:"kesKey"             envconfig:"DINGO_MITHRIL_SIGNER_KES_KEY"`
	// OperationalCert is the pool's operational certificate file. When block
	// production is also enabled it must be the block producer's file.
	OperationalCert string `yaml:"operationalCert"    envconfig:"DINGO_MITHRIL_SIGNER_OPERATIONAL_CERT"`
	// ColdVKey is the pool's cold verification key file.
	ColdVKey string `yaml:"coldVkey"           envconfig:"DINGO_MITHRIL_SIGNER_COLD_VKEY"`
	// STMKey is the file holding the signer's own Mithril signing key. It is
	// created on first start and must be kept, since the aggregator knows the
	// matching public key. It must lie outside databasePath, which a
	// database restore empties.
	STMKey string `yaml:"stmKey"             envconfig:"DINGO_MITHRIL_SIGNER_STM_KEY"`
	// AggregatorEndpoint is the aggregator the signer registers and submits
	// to. It must serve the reference Mithril aggregator API, which Dingo's
	// own aggregator does not. If empty, mithril.aggregatorUrl is used, then
	// the network default.
	AggregatorEndpoint string `yaml:"aggregatorEndpoint" envconfig:"DINGO_MITHRIL_SIGNER_AGGREGATOR_ENDPOINT"`
}

// DatabaseLifecycleConfig holds configuration for automatic epoch-boundary
// database snapshots and the `dingo database` snapshot/restore/truncate
// CLI surface. Every snapshot is always written locally under SnapshotDir;
// if SnapshotCloudDestination is also set, it is additionally uploaded
// there — the cloud copy is a mirror alongside the local one, not a
// replacement for it.
type DatabaseLifecycleConfig struct {
	// SnapshotEnabled controls whether automatic epoch-boundary database
	// snapshots are captured. It is unsupported when the primary blob provider
	// is s3 or gcs because their backup walk would hold the commit barrier for
	// an unbounded remote-object read. Manual snapshots via the CLI are always
	// available regardless of this setting.
	SnapshotEnabled bool `yaml:"snapshotEnabled"                envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_ENABLED"`
	// SnapshotDir is the local filesystem directory automatic snapshots
	// are written under (one subdirectory per snapshot). Required if
	// SnapshotEnabled is true.
	SnapshotDir string `yaml:"snapshotDir"                    envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_DIR"`
	// SnapshotCloudDestination optionally mirrors every snapshot (manual
	// or automatic) to an object-storage location in addition to
	// SnapshotDir, as a URI: s3://<bucket>/<prefix> or
	// gcs://<bucket>/<prefix> (matching the scheme
	// database/plugin/blob/gcs already uses, not gs://), or a scheme
	// served by Plugins.Storage.Backup. The compiled-in destinations
	// require dingo_extra_plugins and use the ambient AWS/GCS SDK credential
	// chain. All remote destinations require SnapshotTrustKeyFile. Empty
	// disables cloud upload.
	//
	// Each snapshot is uploaded under its own sub-path — <this URI>/
	// <snapshotID> — not flat directly under this URI, so more than one
	// snapshot can exist at the same configured destination without
	// overwriting each other. Restore accepts that same per-snapshot URI
	// directly in place of a local snapshot directory: it downloads the
	// snapshot into a local temp directory first, then proceeds exactly
	// as a local restore. This is also how a snapshot created on one node
	// can be restored onto another.
	SnapshotCloudDestination string `yaml:"snapshotCloudDestination"       envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_CLOUD_DESTINATION"`
	// SnapshotCloudDestinationPrefix is an additional path segment appended
	// after SnapshotCloudDestination and before each snapshot's own ID
	// (e.g. epoch-<N> for automatic snapshots), so multiple nodes can point
	// at the very same SnapshotCloudDestination (a shared disaster-recovery
	// bucket, say) without their automatic epoch-boundary snapshots
	// colliding at the same remote key: every node captures its epoch-<N>
	// snapshot under the identical deterministic name, so without a
	// distinct prefix per node, two nodes sharing one destination would
	// race to upload to the same path, and an interleaving could even
	// leave one node's manifest.json paired with another node's backup
	// files at the same remote location. Leave unset for a single node (or
	// multiple nodes each already using distinct SnapshotCloudDestination
	// values); operators sharing one destination across nodes must set
	// this to a distinct value per node.
	SnapshotCloudDestinationPrefix string `yaml:"snapshotCloudDestinationPrefix" envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_CLOUD_DESTINATION_PREFIX"`
	// SnapshotRetention is the number of most-recent automatic snapshots
	// to keep before pruning older ones. Zero keeps all of them.
	SnapshotRetention int `yaml:"snapshotRetention"              envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_RETENTION"`
	// SnapshotEveryNEpochs captures an automatic snapshot every N epoch
	// boundaries instead of every single one.
	SnapshotEveryNEpochs int `yaml:"snapshotEveryNEpochs"           envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_EVERY_N_EPOCHS"`
	// SnapshotTrustKeyFile is the path to a file holding the shared secret
	// that authenticates snapshot manifests. When set, every snapshot's
	// manifest is signed with it and a restore refuses a manifest that does
	// not verify, so a writer to the cloud destination cannot substitute
	// payloads. It is required for cloud snapshot creation and restore.
	// Local-only snapshots and restores may use the unkeyed checksum only
	// when this is unset. Every node that restores another's snapshots must
	// hold the same secret. The file must be a regular, non-symlink file of at
	// most 1 KiB. Ownership and access are checked using the platform's
	// controls: Unix requires the current user and no group/other access;
	// Windows permits the current user or BUILTIN Administrators as owner and
	// applies its restricted DACL rules.
	SnapshotTrustKeyFile string `yaml:"snapshotTrustKeyFile"           envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_TRUST_KEY_FILE"`
	// SnapshotMaxCommitPause bounds how long a snapshot (manual or
	// automatic) may hold the commit barrier once acquired. A snapshot still
	// running at the bound is cancelled and removed, and commits resume.
	// Zero disables the bound; the default is 30 seconds.
	SnapshotMaxCommitPause time.Duration `yaml:"snapshotMaxCommitPause"         envconfig:"DINGO_DB_LIFECYCLE_SNAPSHOT_MAX_COMMIT_PAUSE"`
}

const defaultSnapshotMaxCommitPause = 30 * time.Second

var configMu sync.RWMutex

// newDefaultConfig returns a fresh Config carrying every built-in default.
// This is the single source of truth for those defaults: globalConfig
// (mutated over the process lifetime by LoadConfig/ApplyFlags) is seeded
// from it. A test that needs to pin one of these defaults directly --
// rather than through resetGlobalConfig's own, deliberately narrower test
// literal (config_test.go), which leaves several fields at their zero
// value on purpose so other tests can exercise fill-in-if-empty
// defaulting logic in isolation -- should call this instead of adding a
// third hand-maintained copy. TestValidateForgedBlockDefaultsToTrue
// (flags_test.go) is a regression test for exactly this: this literal
// gained ValidateForgedBlock: true as the fail-closed forging default, but
// resetGlobalConfig's copy did not, and no test noticed.
func newDefaultConfig() *Config {
	return &Config{
		Plugins:                             defaultPluginsConfig(),
		BindAddr:                            "0.0.0.0",
		CardanoConfig:                       "", // Will be set dynamically based on network
		DatabasePath:                        ".dingo",
		SocketPath:                          "dingo.socket",
		SocketMode:                          DefaultUnixSocketMode,
		IntersectTip:                        false,
		ValidateHistorical:                  true,
		StrictUtxoValidation:                true,
		Tracing:                             false,
		TracingStdout:                       false,
		TracingSampleRatio:                  1,
		TracingTransportCapacity:            65536,
		Network:                             "preview",
		NetworkMagic:                        0,
		MetricsPort:                         12798,
		DebugBindAddr:                       DefaultDebugBindAddr,
		MetricsBindAddr:                     DefaultMetricsBindAddr,
		DebugPort:                           0,
		DebugMutexProfileFraction:           0,
		DebugBlockProfileRate:               0,
		HealthPort:                          DefaultHealthPort,
		HealthReadyGapSlots:                 DefaultHealthReadyGapSlots,
		PrivateBindAddr:                     "127.0.0.1",
		PrivatePort:                         0,
		RelayPort:                           3001,
		BarkBaseUrl:                         "",
		BarkPort:                            0,
		BarkHost:                            "",
		BarkClientCAFilePath:                "",
		BarkTlsCertFilePath:                 "",
		BarkTlsKeyFilePath:                  "",
		BarkOperatorCertificateFingerprints: nil,
		BarkOperatorClientCommonNames:       nil,
		BarkLifecycleEnabled:                false,
		BarkMaxRequestBytes:                 DefaultBarkMaxRequestBytes,
		BarkLifecycleOperatorCertificateFingerprints: nil,
		BarkLifecycleOperatorClientCommonNames:       nil,
		CORSAllowedOrigins:                           []string{"*"},
		Topology:                                     "",
		TlsCertFilePath:                              "",
		TlsKeyFilePath:                               "",
		StorageMode:                                  "core",
		RunMode:                                      RunModeServe,
		StartEra:                                     StartEraDefault,
		ImmutableDbPath:                              "",
		ShutdownTimeout:                              DefaultShutdownTimeout,
		LedgerCatchupTimeout:                         DefaultLedgerCatchupTimeout,
		LocalStateQueryViewMaxLifetime:               DefaultLocalStateQueryViewMaxLifetime,
		// Defaults for database worker pool and API backfill tuning
		DatabaseWorkers:   5,
		DatabaseQueueSize: 50,
		BackfillBatchSize: 200,
		// CIP-50 default L (feature disabled by default via PledgeLeverageEnabled)
		PledgeLeverage: 100,
		PluginStore:    PluginStoreConfig{Dir: DefaultPluginDir},
		// Cache configuration defaults
		Cache: DefaultCacheConfig(),
		// Chainsync configuration defaults
		Chainsync: DefaultChainsyncConfig(),
		// Genesis bootstrap defaults
		GenesisBootstrap: DefaultGenesisBootstrapConfig(),
		// History expiry defaults
		HistoryExpiry: DefaultHistoryExpiryConfig(),
		ImmutableDB:   DefaultImmutableDBConfig(),
		Indexer:       DefaultIndexerConfig(),
		// Koios parity observer defaults (disabled)
		KoiosParity: DefaultKoiosParityConfig(),
		// Logging defaults (text output at info level)
		Logging: DefaultLoggingConfig(),
		// Midnight defaults
		Midnight: DefaultMidnightConfig(),
		DMQ:      DefaultDMQConfig(),
		// KES configuration defaults (mainnet values)
		SlotsPerKESPeriod: 129600, // 1.5 days at 1 second per slot
		MaxKESEvolutions:  62,     // 2^6 - 2 for KES depth 6
		Mithril:           DefaultMithrilConfig(),
		// Database lifecycle defaults
		DatabaseLifecycle: DatabaseLifecycleConfig{
			SnapshotEveryNEpochs:   1,
			SnapshotMaxCommitPause: defaultSnapshotMaxCommitPause,
		},
		// Forging defaults
		ForgeSyncToleranceSlots:          DefaultForgeSyncToleranceSlots,
		ForgeStaleGapThresholdSlots:      DefaultForgeStaleGapThresholdSlots,
		ForgeUpstreamStalenessSlots:      DefaultForgeUpstreamStalenessSlots,
		ForgeAppliedTipStalenessSlots:    DefaultForgeAppliedTipStalenessSlots,
		ForgeEndorserBlockStalenessSlots: DefaultForgeEndorserBlockStalenessSlots,
		ForgeEBSelectionReserve:          DefaultForgeEBSelectionReserve,
		ForgeEBMaxTxRefs: forgeEBCapDefault(
			DefaultForgeEBMaxTxRefs,
		),
		ForgeEBMaxBytes: forgeEBCapDefault(
			DefaultForgeEBMaxBytes,
		),
		TxSubmissionMaxPerSecond: new(DefaultTxSubmissionMaxPerSecond),
		// Fail closed: self-validate locally-forged blocks before adoption and
		// diffusion unless an operator explicitly opts out.
		ValidateForgedBlock: true,
		// SQLite planner statistics stay current unless an operator opts out.
		PlannerStatsRefreshEnabled: true,
		// Block apply overlaps input reads and signature checks with earlier
		// blocks of its chunk. Neither changes a verdict or stored state.
		LedgerPrefetchAheadEnabled: true,
		LedgerValidateAheadEnabled: true,
		// A database checkpoints its live UTxO set once an epoch
		// and keeps the last two.
		LedgerUtxoCheckpointEpochs: 1,
		LedgerUtxoCheckpointKeep:   2,
	}
}

// forgeEBCapDefault returns a pointer to v, for the endorser-block cap
// defaults. A nil cap means "unset"; an explicit 0 disables the cap.
func forgeEBCapDefault(v uint64) *uint64 {
	return new(v)
}

var globalConfig = newDefaultConfig()

// deepCopyPluginValue duplicates the reference-typed values a YAML plugin
// config can hold. A nested `plugins.*.config` mapping or sequence decodes into
// a map or slice, and GetConfig hands out snapshots, so copying only the top
// level would leave those nested values shared between every snapshot and
// globalConfig.
func deepCopyPluginValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		clone := make(map[string]any, len(typed))
		for key, inner := range typed {
			clone[key] = deepCopyPluginValue(inner)
		}
		return clone
	case map[any]any:
		clone := make(map[any]any, len(typed))
		for key, inner := range typed {
			clone[key] = deepCopyPluginValue(inner)
		}
		return clone
	case []any:
		clone := make([]any, len(typed))
		for i, inner := range typed {
			clone[i] = deepCopyPluginValue(inner)
		}
		return clone
	default:
		// Scalars are copied by assignment. A plugin config value of some
		// other reference type would still be shared, but YAML decoding only
		// produces scalars, maps, and sequences.
		return value
	}
}

func clonePluginSelection(selection hostplugin.Selection) hostplugin.Selection {
	clone := selection
	if selection.Config == nil {
		return clone
	}
	clone.Config = make(map[string]any, len(selection.Config))
	for key, value := range selection.Config {
		clone.Config[key] = deepCopyPluginValue(value)
	}
	return clone
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// cloneTLSPolicy deep-copies every pointer field so a
// clone never shares a *string with the Config it was cloned from --
// matching PeerSharing's own defensive-copy discipline just above, even
// though every pointer in practice is replaced wholesale (never mutated
// in place) once set.
func cloneTLSPolicy(p apiconfig.TLSPolicy) apiconfig.TLSPolicy {
	return apiconfig.TLSPolicy{
		Mode:         cloneStringPtr(p.Mode),
		CertFilePath: cloneStringPtr(p.CertFilePath),
		KeyFilePath:  cloneStringPtr(p.KeyFilePath),
	}
}

func cloneConfig(cfg *Config) *Config {
	if cfg == nil {
		return nil
	}
	clone := *cfg
	clone.GenesisBootstrap.ControlGroups = topology.ClonePeerControlGroups(
		cfg.GenesisBootstrap.ControlGroups,
	)
	clone.TokenRegistry.HeaderSecrets = maps.Clone(
		cfg.TokenRegistry.HeaderSecrets,
	)
	clone.BarkBlockDownloadHosts = append(
		[]string(nil),
		cfg.BarkBlockDownloadHosts...,
	)
	clone.BarkOperatorCertificateFingerprints = append(
		[]string(nil),
		cfg.BarkOperatorCertificateFingerprints...,
	)
	clone.BarkLifecycleOperatorCertificateFingerprints = append(
		[]string(nil),
		cfg.BarkLifecycleOperatorCertificateFingerprints...,
	)
	clone.BarkOperatorClientCommonNames = append(
		[]string(nil),
		cfg.BarkOperatorClientCommonNames...,
	)
	clone.BarkLifecycleOperatorClientCommonNames = append(
		[]string(nil),
		cfg.BarkLifecycleOperatorClientCommonNames...,
	)
	clone.BarkEventPublishOperatorCertificateFingerprints = append(
		[]string(nil),
		cfg.BarkEventPublishOperatorCertificateFingerprints...,
	)
	clone.BarkEventPublishOperatorClientCommonNames = append(
		[]string(nil),
		cfg.BarkEventPublishOperatorClientCommonNames...,
	)
	clone.CORSAllowedOrigins = append([]string(nil), cfg.CORSAllowedOrigins...)
	clone.BarkEventSources = nil
	for _, src := range cfg.BarkEventSources {
		src.EventTypes = append([]string(nil), src.EventTypes...)
		src.OriginNodeIDs = append([]string(nil), src.OriginNodeIDs...)
		clone.BarkEventSources = append(clone.BarkEventSources, src)
	}
	clone.BlockProducerPools = append(
		[]BlockProducerPool(nil),
		cfg.BlockProducerPools...,
	)
	for i := range clone.BlockProducerPools {
		clone.BlockProducerPools[i].ShelleyKESAgentAddresses = append(
			[]string(nil),
			cfg.BlockProducerPools[i].ShelleyKESAgentAddresses...,
		)
	}
	clone.ShelleyKESAgentAddresses = append(
		[]string(nil),
		cfg.ShelleyKESAgentAddresses...,
	)
	clone.TracingAlwaysSamplePools = append(
		[]string(nil),
		cfg.TracingAlwaysSamplePools...,
	)
	if cfg.PeerSharing != nil {
		peerSharing := *cfg.PeerSharing
		clone.PeerSharing = &peerSharing
	}
	if cfg.OffchainMetadata.Enabled != nil {
		enabled := *cfg.OffchainMetadata.Enabled
		clone.OffchainMetadata.Enabled = &enabled
	}
	if cfg.ForgeEBMaxTxRefs != nil {
		maxTxRefs := *cfg.ForgeEBMaxTxRefs
		clone.ForgeEBMaxTxRefs = &maxTxRefs
	}
	if cfg.ForgeEBMaxBytes != nil {
		maxBytes := *cfg.ForgeEBMaxBytes
		clone.ForgeEBMaxBytes = &maxBytes
	}
	if cfg.TxSubmissionMaxPerSecond != nil {
		txRate := *cfg.TxSubmissionMaxPerSecond
		clone.TxSubmissionMaxPerSecond = &txRate
	}
	clone.API.TLS = cloneTLSPolicy(cfg.API.TLS)
	clone.Plugins.Storage.Backup = clonePluginSelection(cfg.Plugins.Storage.Backup)
	clone.Plugins.Storage.Blob = clonePluginSelection(
		cfg.Plugins.Storage.Blob,
	)
	clone.Plugins.Storage.Immutable = clonePluginSelection(
		cfg.Plugins.Storage.Immutable,
	)
	clone.Plugins.Storage.Metadata = clonePluginSelection(
		cfg.Plugins.Storage.Metadata,
	)
	clone.Plugins.Consensus = clonePluginSelection(cfg.Plugins.Consensus)
	clone.Plugins.Mempool = clonePluginSelection(cfg.Plugins.Mempool)
	clone.Plugins.API.Blockfrost = clonePluginSelection(
		cfg.Plugins.API.Blockfrost,
	)
	clone.Plugins.API.Kupo = clonePluginSelection(cfg.Plugins.API.Kupo)
	clone.Plugins.API.Mesh = clonePluginSelection(cfg.Plugins.API.Mesh)
	clone.Plugins.API.Utxorpc = clonePluginSelection(cfg.Plugins.API.Utxorpc)
	clone.Plugins.API.Mcp = clonePluginSelection(cfg.Plugins.API.Mcp)
	clone.Plugins.API.Ogmios = clonePluginSelection(cfg.Plugins.API.Ogmios)
	if cfg.Plugins.Extra != nil {
		clone.Plugins.Extra = make(
			map[string]hostplugin.Selection,
			len(cfg.Plugins.Extra),
		)
		for name, selection := range cfg.Plugins.Extra {
			clone.Plugins.Extra[name] = clonePluginSelection(selection)
		}
	}
	if cfg.provenance != nil {
		clone.provenance = make(Provenance, len(cfg.provenance))
		maps.Copy(clone.provenance, cfg.provenance)
	}
	if cfg.namedChains != nil {
		clone.namedChains = make(map[string]*Config, len(cfg.namedChains))
		for name, chainCfg := range cfg.namedChains {
			if chainCfg == nil {
				continue
			}
			chainClone := cloneConfig(chainCfg)
			chainClone.namedChains = nil
			clone.namedChains[name] = chainClone
		}
	}
	clone.midnightYAMLFields = maps.Clone(cfg.midnightYAMLFields)
	return &clone
}

// systemConfigPath is the system-wide fallback config file. It is a variable
// only so this package's TestMain can point it away from a host config.
var systemConfigPath = "/etc/dingo/dingo.yaml"

// resolveConfigFile applies the same default config file discovery
// LoadConfig has always used: an explicit configFile wins outright;
// otherwise ~/.dingo/dingo.yaml is used if it exists, else
// /etc/dingo/dingo.yaml if that exists, else "" (no config file).
// RecordSourceProvenance (provenance.go) calls this too, so it inspects
// the exact same file LoadConfig actually read.
func resolveConfigFile(configFile string) string {
	if configFile != "" {
		return configFile
	}
	if homeDir, err := os.UserHomeDir(); err == nil {
		userPath := filepath.Join(homeDir, ".dingo", "dingo.yaml")
		if _, err := os.Stat(userPath); err == nil {
			return userPath
		}
	}
	if _, err := os.Stat(systemConfigPath); err == nil {
		return systemConfigPath
	}
	return ""
}

func LoadConfig(configFile string) (*Config, error) {
	configMu.Lock()
	defer configMu.Unlock()
	cfg := cloneConfig(globalConfig)
	// Each load derives named chains from the selected file. Do not retain an
	// earlier load's explicit collection when the new file has no chains mapping
	// or no file is present.
	cfg.namedChains = nil
	configFile = resolveConfigFile(configFile)
	if value := os.Getenv("DINGO_LEIOS_VOTER_PUBLIC_KEYS"); value != "" {
		return nil, errors.New(
			"DINGO_LEIOS_VOTER_PUBLIC_KEYS is no longer supported; reference-compatible Leios voting requires a proof-verified on-chain key registration",
		)
	}

	if configFile != "" {
		buf, err := os.ReadFile(configFile)
		if err != nil {
			return nil, fmt.Errorf("error reading config file: %w", err)
		}
		cfg.midnightYAMLFields = collectMidnightYAMLFields(buf)
		if err := checkSecretFileYAML(buf); err != nil {
			return nil, fmt.Errorf("config file %s: %w", configFile, err)
		}
		baseBuf, chainsNode, err := splitNamedChains(buf)
		if err != nil {
			return nil, fmt.Errorf(
				"error parsing config file %s: %w",
				configFile,
				err,
			)
		}

		var root map[string]yaml.Node
		if err := yaml.Unmarshal(baseBuf, &root); err != nil {
			return nil, fmt.Errorf(
				"error parsing config file %s: %w",
				configFile,
				err,
			)
		}
		if _, wrapped := root["config"]; wrapped {
			tempCfg := tempConfig{Config: cfg}
			decoder := yaml.NewDecoder(bytes.NewReader(baseBuf))
			decoder.KnownFields(true)
			if err := decoder.Decode(&tempCfg); err != nil &&
				!errors.Is(err, io.EOF) {
				return nil, fmt.Errorf(
					"error parsing config section in %s: %w",
					configFile,
					err,
				)
			}
			if tempCfg.Config == nil {
				return nil, fmt.Errorf(
					"config section in %s must be a mapping",
					configFile,
				)
			}
		} else {
			decoder := yaml.NewDecoder(bytes.NewReader(baseBuf))
			decoder.KnownFields(true)
			if err := decoder.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf(
					"error parsing config file %s: %w",
					configFile,
					err,
				)
			}
		}
		cfg.namedChains, err = decodeNamedChains(cfg, chainsNode)
		if err != nil {
			return nil, fmt.Errorf(
				"error parsing config file %s: %w",
				configFile,
				err,
			)
		}
	}
	pluginEnviron := os.Environ()
	if err := applyConfigEnvironment(cfg, pluginEnviron); err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.namedChains)) {
		chainCfg := cfg.namedChains[name]
		if chainCfg == nil {
			return nil, fmt.Errorf("chains.%s has no configuration", name)
		}
		if err := applyConfigEnvironment(
			chainCfg,
			pluginEnviron,
		); err != nil {
			return nil, fmt.Errorf("chains.%s: %w", name, err)
		}
	}

	// LoadConfig only parses and merges configuration sources; it makes
	// no semantic judgments about the merged values. CLI flags are a
	// higher-precedence source merged afterwards by ApplyFlags, so any
	// defaulting or validation here would act on values a flag may
	// still override — defaults derived from the final configuration
	// are applied by ApplyDefaults, and semantic checks run in
	// Validate, both called after ApplyFlags.
	//
	// The Midnight network defaults applied here are the exception:
	// they let a config loaded without CLI flags resolve its per-network
	// values, and ApplyFlags compensates for a network change by
	// clearing the previous network's defaults and reapplying.
	applyMidnightNetworkDefaults(cfg)
	for _, chainCfg := range cfg.namedChains {
		applyMidnightNetworkDefaults(chainCfg)
	}

	// NOTE: Do not set a default CardanoConfig here. The network flag
	// can be overridden after LoadConfig returns (see main.go
	// PersistentPreRunE). Each consumer resolves the cardano config
	// path using cfg.Network at call time instead. Topology is likewise
	// not resolved here: it derives from Network and Topology, both of
	// which a CLI flag may still change, so cmd/dingo loads it once
	// after the merged configuration has been defaulted and validated.

	globalConfig = cloneConfig(cfg)
	return cfg, nil
}

func applyConfigEnvironment(cfg *Config, pluginEnviron []string) error {
	if cfg == nil {
		return errors.New("nil config")
	}
	if err := envconfig.Process("cardano", cfg); err != nil {
		return fmt.Errorf("error processing environment: %+w", err)
	}
	if _, present := os.LookupEnv("DINGO_DMQ_NETWORK_MAGIC"); present {
		cfg.DMQ.networkMagicSet = true
	}
	if err := applyTokenRegistryHeaderSecretsEnvironment(cfg); err != nil {
		return err
	}
	if err := applySecretFileEnvironment(cfg); err != nil {
		return err
	}
	if err := applyAPIPortCompatibilityEnvironment(
		cfg,
		pluginEnviron,
	); err != nil {
		return fmt.Errorf(
			"process API port compatibility environment: %w",
			err,
		)
	}
	pluginSelections := []struct {
		capability hostplugin.Capability
		selection  *hostplugin.Selection
	}{
		{hostplugin.CapabilityStorageBlob, &cfg.Plugins.Storage.Blob},
		{hostplugin.CapabilityStorageImmutable, &cfg.Plugins.Storage.Immutable},
		{hostplugin.CapabilityStorageMetadata, &cfg.Plugins.Storage.Metadata},
		{hostplugin.CapabilityStorageBackup, &cfg.Plugins.Storage.Backup},
		{hostplugin.CapabilityConsensus, &cfg.Plugins.Consensus},
		{hostplugin.CapabilityMempool, &cfg.Plugins.Mempool},
		{hostplugin.CapabilityAPIBlockfrost, &cfg.Plugins.API.Blockfrost},
		{hostplugin.CapabilityAPIKupo, &cfg.Plugins.API.Kupo},
		{hostplugin.CapabilityAPIMesh, &cfg.Plugins.API.Mesh},
		{hostplugin.CapabilityAPIUtxorpc, &cfg.Plugins.API.Utxorpc},
		{hostplugin.CapabilityAPIMcp, &cfg.Plugins.API.Mcp},
		{hostplugin.CapabilityAPIOgmios, &cfg.Plugins.API.Ogmios},
	}
	for _, item := range pluginSelections {
		if err := hostplugin.ApplyEnvironment(
			item.capability,
			item.selection,
			pluginEnviron,
		); err != nil {
			return fmt.Errorf("process plugin environment: %w", err)
		}
	}
	// The environment names no capability version, so a selection present in
	// the loaded configuration is overlaid at the lowest one. Only the name
	// shapes the variable prefix.
	for name, selection := range cfg.Plugins.Extra {
		capability := hostplugin.Capability(name + "/v0")
		if err := hostplugin.ApplyEnvironment(
			capability,
			&selection,
			pluginEnviron,
		); err != nil {
			return fmt.Errorf("process plugin environment: %w", err)
		}
		cfg.Plugins.Extra[name] = selection
	}
	return nil
}

// applyAPIPortCompatibilityEnvironment maps the API port environment names
// used before API providers became plugins onto their canonical plugin config.
// The generic plugin environment is applied afterwards, so the canonical name
// wins when an operator sets both forms during a migration.
func applyAPIPortCompatibilityEnvironment(cfg *Config, environ []string) error {
	type apiPortCompatibility struct {
		legacyName    string
		canonicalName string
		selection     *hostplugin.Selection
	}
	ports := []apiPortCompatibility{
		{
			legacyName:    "DINGO_BLOCKFROST_PORT",
			canonicalName: "DINGO_PLUGINS_API_BLOCKFROST_CONFIG_PORT",
			selection:     &cfg.Plugins.API.Blockfrost,
		},
		{
			legacyName:    "DINGO_MESH_PORT",
			canonicalName: "DINGO_PLUGINS_API_MESH_CONFIG_PORT",
			selection:     &cfg.Plugins.API.Mesh,
		},
		{
			legacyName:    "DINGO_UTXORPC_PORT",
			canonicalName: "DINGO_PLUGINS_API_UTXORPC_CONFIG_PORT",
			selection:     &cfg.Plugins.API.Utxorpc,
		},
		{
			legacyName:    "DINGO_MCP_PORT",
			canonicalName: "DINGO_PLUGINS_API_MCP_CONFIG_PORT",
			selection:     &cfg.Plugins.API.Mcp,
		},
	}
	values := make(map[string]string, len(environ))
	for _, entry := range environ {
		name, value, ok := strings.Cut(entry, "=")
		if ok {
			values[name] = value
		}
	}
	for _, port := range ports {
		if _, ok := values[port.canonicalName]; ok {
			continue
		}
		value, ok := values[port.legacyName]
		if !ok {
			continue
		}
		scalar, err := strconv.ParseUint(value, 0, 64)
		if err != nil {
			return fmt.Errorf("parse %s: %w", port.legacyName, err)
		}
		if port.selection.Config == nil {
			port.selection.Config = make(map[string]any)
		}
		port.selection.Config["port"] = scalar
	}
	return nil
}

// MempoolCapacityDefaulted reports whether ApplyDefaults chose the Leios
// mempool capacity because the configuration set none.
func (c *Config) MempoolCapacityDefaulted() bool {
	return c.mempoolCapacityDefaulted
}

// ApplyDefaults fills in unset values whose defaults depend on other
// settings in the fully merged configuration — most notably
// MempoolCapacity, whose default is chosen by RunMode. It must run
// after every configuration source has been merged (defaults, YAML,
// environment, and CLI flags via ApplyFlags): defaulting earlier would
// derive values from settings a higher-precedence source is still
// allowed to change. Call it before Validate; Validate rejects any
// value that is still invalid after defaulting.
func (c *Config) ApplyDefaults() {
	// An empty runMode selects the standard serving mode
	if c.RunMode == "" {
		c.RunMode = RunModeServe
	}
	// Never let an empty debug address inherit the public wildcard bind.
	// This also keeps manually constructed Config values fail-safe.
	if c.DebugBindAddr == "" {
		c.DebugBindAddr = DefaultDebugBindAddr
	}
	if c.MetricsBindAddr == "" {
		c.MetricsBindAddr = DefaultMetricsBindAddr
	}
	if !c.Provenance().IsExplicit("BlockPipelineEnabled") {
		c.BlockPipelineEnabled = BlockPipelineEnabledByDefault(c)
	}
	if c.ShelleyKESAgentSocket != "" && c.ShelleyKESAgentMode == "" {
		c.ShelleyKESAgentMode = "serve-key"
	}
	if (c.ShelleyKESAgentAddress != "" ||
		len(c.ShelleyKESAgentAddresses) > 0) && c.ShelleyKESAgentMode == "" {
		c.ShelleyKESAgentMode = "sign"
	}
	for i := range c.BlockProducerPools {
		c.BlockProducerPools[i].applyDefaults()
	}
	// Match the Midnight server's default for explicitly empty YAML or
	// environment values.
	if c.Midnight.Host == "" {
		c.Midnight.Host = DefaultMidnightConfig().Host
	}
	if c.Plugins.Mempool.Config == nil {
		c.Plugins.Mempool.Config = make(map[string]any)
	}
	// Unset mempool capacity defaults based on RunMode. Musashi enables Leios
	// networking without changing the run mode, so it takes the Leios size too.
	if _, ok := c.Plugins.Mempool.Config["capacity"]; !ok {
		if c.RunMode == RunModeLeios ||
			c.Network == ouroboros.NetworkCardanoMusashi.Name ||
			c.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic {
			c.Plugins.Mempool.Config["capacity"] = int64(
				DefaultMempoolCapacityLeios,
			)
			c.mempoolCapacityDefaulted = true
		} else {
			c.Plugins.Mempool.Config["capacity"] = int64(DefaultMempoolCapacityPraos)
		}
	}
	// The presence of evictionWatermark distinguishes an explicit zero (which
	// disables FIFO eviction) from an unset value.
	if _, ok := c.Plugins.Mempool.Config["evictionWatermark"]; !ok {
		c.Plugins.Mempool.Config["evictionWatermark"] = DefaultEvictionWatermark
	}
	// Zero is not a valid rejection watermark, so retain the historical
	// zero-as-unset behavior for this field.
	if pluginFloat64(c.Plugins.Mempool.Config["rejectionWatermark"]) == 0 {
		c.Plugins.Mempool.Config["rejectionWatermark"] = DefaultRejectionWatermark
	}
	if _, ok := c.Plugins.Mempool.Config["revalidationDeltaCap"]; !ok {
		defaultDeltaCap := DefaultMempoolRevalidationDeltaCap
		c.Plugins.Mempool.Config["revalidationDeltaCap"] = defaultDeltaCap
	}
	if c.ForgeSyncToleranceSlots == 0 {
		c.ForgeSyncToleranceSlots = DefaultForgeSyncToleranceSlots
	}
	if c.ForgeStaleGapThresholdSlots == 0 {
		c.ForgeStaleGapThresholdSlots = DefaultForgeStaleGapThresholdSlots
	}
	// Zero would make every probe ready only at an exact-tip match, which
	// no live node sustains; take the default instead. Disabling the
	// readiness signal is done by disabling the listener (healthPort 0).
	if c.HealthReadyGapSlots == 0 {
		c.HealthReadyGapSlots = DefaultHealthReadyGapSlots
	}
	// Neither staleness bound is defaulted here: for both, 0 is the "disabled"
	// value rather than "unset", so filling one with a default would turn on a
	// forge refusal an operator never asked for.
	// A reserve of zero or less leaves the ranking block no time at all,
	// so it can only mean "unset": take the default.
	if c.ForgeEBSelectionReserve <= 0 {
		c.ForgeEBSelectionReserve = DefaultForgeEBSelectionReserve
	}
	// Only an unset (nil) cap takes the default. An explicit 0 is
	// preserved: it means the operator switched the cap off, which the
	// flag help and the forger contract both document.
	if c.ForgeEBMaxTxRefs == nil {
		c.ForgeEBMaxTxRefs = forgeEBCapDefault(DefaultForgeEBMaxTxRefs)
	}
	if c.ForgeEBMaxBytes == nil {
		c.ForgeEBMaxBytes = forgeEBCapDefault(DefaultForgeEBMaxBytes)
	}
	// Only an unset (nil) rate takes the default; an explicit 0 turns the
	// per-peer limiter off.
	if c.TxSubmissionMaxPerSecond == nil {
		c.TxSubmissionMaxPerSecond = new(DefaultTxSubmissionMaxPerSecond)
	}
	// Only an unset (zero) frequency takes the default; an explicitly
	// negative value is preserved so Validate can reject it instead of
	// the node silently starting the expiry worker on the default cadence
	if c.HistoryExpiry.Frequency == 0 {
		c.HistoryExpiry.Frequency = time.Hour
	}
	if c.ImmutableDB.PromoteBatch == 0 {
		c.ImmutableDB.PromoteBatch = DefaultImmutableDBConfig().PromoteBatch
	}
	if c.ImmutableDB.PromoteFrequency == 0 {
		c.ImmutableDB.PromoteFrequency = DefaultImmutableDBConfig().PromoteFrequency
	}
	if c.Indexer.MaxReadyLagBlocks == 0 {
		c.Indexer.MaxReadyLagBlocks = DefaultIndexerMaxReadyLagBlocks
	}
	if c.KoiosParity.GraceHours == 0 {
		c.KoiosParity.GraceHours = 24
	}
	// A collector endpoint turns tracing on; see TracingEndpoint.
	if c.TracingEndpoint != "" || c.TracingComplete {
		c.Tracing = true
	}
	if c.TracingComplete {
		c.TracingSampleRatio = 1
	}
	for _, chainCfg := range c.namedChains {
		chainCfg.ApplyDefaults()
	}
}

// BlockPipelineEnabledByDefault reports whether cfg's final network and
// storage mode select parallel replay when no operator source sets the flag.
func BlockPipelineEnabledByDefault(cfg *Config) bool {
	if cfg == nil ||
		cfg.Network == ouroboros.NetworkCardanoMusashi.Name ||
		cfg.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic {
		return false
	}
	return cfg.StorageMode == "" || cfg.StorageMode == storageModeCore
}

// DebugListenAddress returns the dedicated pprof TCP listen address. The
// listener remains disabled when DebugPort is zero; callers check that before
// binding.
func (c *Config) DebugListenAddress() string {
	host := c.DebugBindAddr
	if host == "" {
		host = DefaultDebugBindAddr
	}
	return net.JoinHostPort(
		host,
		strconv.FormatUint(uint64(c.DebugPort), 10),
	)
}

// MetricsListenAddress returns the Prometheus TCP listen address.
func (c *Config) MetricsListenAddress() string {
	host := c.MetricsBindAddr
	if host == "" {
		host = DefaultMetricsBindAddr
	}
	return net.JoinHostPort(
		host,
		strconv.FormatUint(uint64(c.MetricsPort), 10),
	)
}

func pluginInt64(value any) int64 {
	switch value := value.(type) {
	case int:
		return int64(value)
	case int64:
		return value
	case uint:
		// #nosec G115 -- semantic range validation runs immediately afterwards.
		return int64(value)
	case uint64:
		// #nosec G115 -- semantic range validation runs immediately afterwards.
		return int64(value)
	case float64:
		return int64(value)
	default:
		return 0
	}
}

func pluginUint(value any) uint {
	// #nosec G115 -- semantic port range validation runs afterwards.
	return uint(pluginInt64(value))
}

// MempoolSettings returns the canonical default-provider settings after
// ApplyDefaults has run.
func (c *Config) MempoolSettings() (int64, float64, float64) {
	return pluginInt64(c.Plugins.Mempool.Config["capacity"]),
		pluginFloat64(c.Plugins.Mempool.Config["evictionWatermark"]),
		pluginFloat64(c.Plugins.Mempool.Config["rejectionWatermark"])
}

// APIPluginPort returns the configured port for a built-in API selection.
func APIPluginPort(selection hostplugin.Selection) uint {
	return pluginUint(selection.Config["port"])
}

func pluginFloat64(value any) float64 {
	switch value := value.(type) {
	case float64:
		return value
	case int:
		return float64(value)
	case int64:
		return float64(value)
	default:
		return 0
	}
}

func GetConfig() *Config {
	configMu.RLock()
	defer configMu.RUnlock()
	return cloneConfig(globalConfig)
}

// PublishConfig replaces the process-wide configuration snapshot returned
// by GetConfig with a clone of cfg. LoadConfig and ApplyFlags already
// publish their own results this way; call PublishConfig after any later
// mutation of a *Config a caller is threading through by pointer, since
// consumers such as LoadTopologyConfig read the package-level snapshot via
// GetConfig, not the caller's own pointer, and would otherwise silently
// see a stale value.
func PublishConfig(cfg *Config) {
	configMu.Lock()
	defer configMu.Unlock()
	globalConfig = cloneConfig(cfg)
}

var globalTopologyConfig = &topology.TopologyConfig{}

func LoadTopologyConfig() (*topology.TopologyConfig, error) {
	tc, err := LoadTopologyConfigFor(GetConfig())
	if err != nil {
		return nil, err
	}
	globalTopologyConfig = tc
	return globalTopologyConfig, nil
}

func LoadTopologyConfigFor(cfg *Config) (*topology.TopologyConfig, error) {
	if cfg == nil {
		return nil, errors.New("nil config")
	}
	if cfg.RunMode.IsDevMode() {
		return &topology.TopologyConfig{}, nil
	}
	if cfg.Topology == "" {
		if cfg.Network == "" {
			// A networkMagic-only configuration has no network name to
			// resolve an embedded topology or bootstrap peers from;
			// peers must come from an explicit topology file. Return an
			// empty topology (as dev mode does) rather than failing
			// config load.
			return &topology.TopologyConfig{}, nil
		}
		embeddedTopologyPath := path.Join(cfg.Network, "topology.json")
		tc, err := topology.NewTopologyConfigFromFS(
			cardano.EmbeddedConfigFS,
			embeddedTopologyPath,
		)
		if err == nil {
			return tc, nil
		}
		if !errors.Is(err, fs.ErrNotExist) ||
			!embeddedTopologyFileMissing(embeddedTopologyPath) {
			return nil, fmt.Errorf(
				"failed to load embedded topology file: %w",
				err,
			)
		}
		network, ok := ouroboros.NetworkByName(cfg.Network)
		if !ok {
			return nil, fmt.Errorf("unknown network: %s", cfg.Network)
		}
		if len(network.BootstrapPeers) == 0 {
			return nil, fmt.Errorf(
				"no known bootstrap peers for network %s",
				cfg.Network,
			)
		}
		ret := &topology.TopologyConfig{}
		for _, peer := range network.BootstrapPeers {
			ret.BootstrapPeers = append(
				ret.BootstrapPeers,
				topology.TopologyConfigP2PAccessPoint{
					Address: peer.Address,
					Port:    peer.Port,
				},
			)
		}
		return ret, nil
	}
	tc, err := topology.NewTopologyConfigFromFile(cfg.Topology)
	if err != nil {
		return nil, fmt.Errorf("failed to load topology file: %+w", err)
	}
	return tc, nil
}

func embeddedTopologyFileMissing(file string) bool {
	topologyFile, err := cardano.EmbeddedConfigFS.Open(file)
	if err == nil {
		_ = topologyFile.Close()
		return false
	}
	return errors.Is(err, fs.ErrNotExist)
}

func GetTopologyConfig() *topology.TopologyConfig {
	return globalTopologyConfig
}

// applyTokenRegistryHeaderSecretsEnvironment parses the registry header
// secrets itself because envconfig quotes the whole raw value into its parse
// errors, which would put the credentials in the startup error. Errors here
// name only the variable and the item position.
func applyTokenRegistryHeaderSecretsEnvironment(cfg *Config) error {
	const name = "DINGO_TOKEN_REGISTRY_HEADER_SECRETS"
	value, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	headers := make(map[string]string)
	if value != "" {
		for i, item := range strings.Split(value, ",") {
			header, secret, found := strings.Cut(item, ":")
			if !found || header == "" {
				return fmt.Errorf(
					"%s item %d is not a name:value pair", name, i+1,
				)
			}
			headers[header] = secret
		}
	}
	cfg.TokenRegistry.HeaderSecrets = headers
	return nil
}

// BarkEventSource names one node whose Bark EventService this node follows.
type BarkEventSource struct {
	// Name labels the source on republished events and in logs. It must be
	// unique among sources.
	Name string `yaml:"name"`
	// URL is the base URL of the remote node's Bark server.
	URL string `yaml:"url"`
	// EventTypes selects event type names or category patterns such as
	// "peergov.*". Empty selects every type the remote node serves.
	EventTypes []string `yaml:"eventTypes"`
	// OriginNodeIDs limits events to those created on the named nodes.
	// Empty selects every origin.
	OriginNodeIDs []string `yaml:"originNodeIds"`
}

// BlockProducerPool is one pool a block producer forges for: its VRF key,
// its operational certificate, and one KES source -- a local key file, a
// local KES agent socket, or a remote KES agent. The fields mean what the
// top-level settings of the same name mean.
type BlockProducerPool struct {
	ShelleyVRFKey                   string   `yaml:"shelleyVrfKey"`
	ShelleyKESKey                   string   `yaml:"shelleyKesKey"`
	ShelleyOperationalCertificate   string   `yaml:"shelleyOperationalCertificate"`
	ShelleyKESAgentSocket           string   `yaml:"shelleyKesAgentSocket"`
	ShelleyKESAgentMode             string   `yaml:"shelleyKesAgentMode"`
	ShelleyKESAgentAddress          string   `yaml:"shelleyKesAgentAddress"`
	ShelleyKESAgentClientCertFile   string   `yaml:"shelleyKesAgentClientCertFile"`
	ShelleyKESAgentClientKeyFile    string   `yaml:"shelleyKesAgentClientKeyFile"`
	ShelleyKESAgentServerSPKISHA256 string   `yaml:"shelleyKesAgentServerSpkiSha256"`
	ShelleyKESAgentCAFile           string   `yaml:"shelleyKesAgentCaFile"`
	ShelleyKESAgentAddresses        []string `yaml:"shelleyKesAgentAddresses"`
	ShelleyKESAgentPlaintext        bool     `yaml:"shelleyKesAgentPlaintext"`
	ShelleyKESAgentProfile          string   `yaml:"shelleyKesAgentProfile"`
	ShelleyKESAgentShared           bool     `yaml:"shelleyKesAgentShared"`
}

// isZero reports whether no key setting of the pool is set.
func (p *BlockProducerPool) isZero() bool {
	return p.ShelleyVRFKey == "" && p.ShelleyKESKey == "" &&
		p.ShelleyOperationalCertificate == "" &&
		p.ShelleyKESAgentSocket == "" && p.ShelleyKESAgentMode == "" &&
		p.ShelleyKESAgentAddress == "" &&
		p.ShelleyKESAgentClientCertFile == "" &&
		p.ShelleyKESAgentClientKeyFile == "" &&
		p.ShelleyKESAgentServerSPKISHA256 == "" &&
		p.ShelleyKESAgentCAFile == "" &&
		len(p.ShelleyKESAgentAddresses) == 0 &&
		!p.ShelleyKESAgentPlaintext &&
		p.ShelleyKESAgentProfile == "" &&
		!p.ShelleyKESAgentShared
}

// RemoteAgentAddresses returns the pool's remote agents in order:
// ShelleyKESAgentAddresses, or ShelleyKESAgentAddress as a one-entry list, or
// none.
func (p *BlockProducerPool) RemoteAgentAddresses() []string {
	if len(p.ShelleyKESAgentAddresses) > 0 {
		return p.ShelleyKESAgentAddresses
	}
	if p.ShelleyKESAgentAddress != "" {
		return []string{p.ShelleyKESAgentAddress}
	}
	return nil
}

func (p *BlockProducerPool) applyDefaults() {
	if p.ShelleyKESAgentMode != "" {
		return
	}
	switch {
	case len(p.RemoteAgentAddresses()) > 0:
		p.ShelleyKESAgentMode = "sign"
	case p.ShelleyKESAgentSocket != "":
		p.ShelleyKESAgentMode = "serve-key"
	}
}

// HasSinglePoolKeys reports whether any top-level key setting that
// BlockProducerPools replaces is set. The KES agent sign timeout and the key
// watch interval apply to every pool and are not among them.
func (c *Config) HasSinglePoolKeys() bool {
	single := c.singlePool()
	return !single.isZero()
}

// singlePool is the pool the top-level key settings describe.
func (c *Config) singlePool() BlockProducerPool {
	return BlockProducerPool{
		ShelleyVRFKey:                   c.ShelleyVRFKey,
		ShelleyKESKey:                   c.ShelleyKESKey,
		ShelleyOperationalCertificate:   c.ShelleyOperationalCertificate,
		ShelleyKESAgentSocket:           c.ShelleyKESAgentSocket,
		ShelleyKESAgentMode:             c.ShelleyKESAgentMode,
		ShelleyKESAgentAddress:          c.ShelleyKESAgentAddress,
		ShelleyKESAgentClientCertFile:   c.ShelleyKESAgentClientCertFile,
		ShelleyKESAgentClientKeyFile:    c.ShelleyKESAgentClientKeyFile,
		ShelleyKESAgentServerSPKISHA256: c.ShelleyKESAgentServerSPKISHA256,
		ShelleyKESAgentCAFile:           c.ShelleyKESAgentCAFile,
		ShelleyKESAgentAddresses:        c.ShelleyKESAgentAddresses,
		ShelleyKESAgentPlaintext:        c.ShelleyKESAgentPlaintext,
		ShelleyKESAgentProfile:          c.ShelleyKESAgentProfile,
		ShelleyKESAgentShared:           c.ShelleyKESAgentShared,
	}
}
