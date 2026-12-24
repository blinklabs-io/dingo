// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"io/fs"
	"net"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	blobstore "github.com/blinklabs-io/dingo/database/plugin/blob"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	ouroboros "github.com/blinklabs-io/gouroboros"
)

type chainListener struct {
	setting string
	host    string
	port    uint
}

// ValidateChainProcessSettings rejects per-chain values for process-owned
// settings. A process has one command mode, logger and runtime profiling
// configuration, independent of how many named nodes it hosts.
func ValidateChainProcessSettings(
	process *Config,
	chains []NamedChainConfig,
) error {
	if process == nil {
		return errors.New("nil process config")
	}
	for _, chain := range chains {
		if chain.Config == nil {
			return fmt.Errorf("chain %q has no configuration", chain.Name)
		}
		if chain.Config.RunMode != process.RunMode {
			return fmt.Errorf(
				"chain %q runMode differs from the process runMode",
				chain.Name,
			)
		}
		if chain.Config.Logging != process.Logging {
			return fmt.Errorf(
				"chain %q logging differs from the process logging configuration",
				chain.Name,
			)
		}
		if chain.Config.DebugMutexProfileFraction !=
			process.DebugMutexProfileFraction ||
			chain.Config.DebugBlockProfileRate != process.DebugBlockProfileRate {
			return fmt.Errorf(
				"chain %q profiling rates differ from the process profiling configuration",
				chain.Name,
			)
		}
		if chain.Config.MetricsBindAddr != process.MetricsBindAddr ||
			chain.Config.MetricsPort != process.MetricsPort {
			return fmt.Errorf(
				"chain %q metrics listener differs from the process metrics configuration",
				chain.Name,
			)
		}
		if chain.Config.DebugBindAddr != process.DebugBindAddr ||
			chain.Config.DebugPort != process.DebugPort {
			return fmt.Errorf(
				"chain %q debug listener differs from the process debug configuration",
				chain.Name,
			)
		}
		if chain.Config.Tracing != process.Tracing ||
			chain.Config.TracingComplete != process.TracingComplete ||
			chain.Config.TracingTransportCapacity != process.TracingTransportCapacity ||
			chain.Config.TracingEndpoint != process.TracingEndpoint ||
			chain.Config.TracingServiceName != process.TracingServiceName ||
			chain.Config.TracingSampleRatio != process.TracingSampleRatio ||
			!slices.Equal(
				chain.Config.TracingAlwaysSamplePools,
				process.TracingAlwaysSamplePools,
			) || chain.Config.TracingStdout != process.TracingStdout {
			return fmt.Errorf(
				"chain %q tracing differs from the process telemetry configuration",
				chain.Name,
			)
		}
	}
	return nil
}

func chainListeners(c *Config, mode RunMode) []chainListener {
	serving := mode.RequiresListeners()
	aux := serving || mode == RunModeSync
	apiStorage := mode == RunModeDev || c.RunMode.IsDevMode() ||
		c.StorageMode == storageModeAPI
	listeners := make([]chainListener, 0, 14)
	add := func(setting, host string, port uint, active bool) {
		if active && port != 0 {
			listeners = append(listeners, chainListener{
				setting: setting,
				host:    host,
				port:    port,
			})
		}
	}
	add("relayPort", c.BindAddr, c.RelayPort, serving)
	add("privatePort", c.PrivateBindAddr, c.PrivatePort, serving)
	add("healthPort", c.BindAddr, c.HealthPort, aux)
	add("barkPort", c.BarkHost, c.BarkPort, serving)

	apiHosts := effectiveAPIListenerHosts(c)
	add("plugins.api.mcp.config.port", apiHosts.mcp,
		APIPluginPort(c.Plugins.API.Mcp), serving)
	add("plugins.api.ogmios.config.port", c.BindAddr,
		APIPluginPort(c.Plugins.API.Ogmios), serving)
	add("plugins.api.utxorpc.config.port", apiHosts.utxorpc,
		APIPluginPort(c.Plugins.API.Utxorpc), serving)
	add("plugins.api.blockfrost.config.port", apiHosts.blockfrost,
		APIPluginPort(c.Plugins.API.Blockfrost),
		serving && apiSelectionActive(
			c.Plugins.API.Blockfrost, apiStorage, 3000,
		))
	add("plugins.api.kupo.config.port", c.BindAddr,
		APIPluginPort(c.Plugins.API.Kupo),
		serving && apiSelectionActive(c.Plugins.API.Kupo, apiStorage, 0))
	add("plugins.api.mesh.config.port", c.BindAddr,
		APIPluginPort(c.Plugins.API.Mesh),
		serving && apiSelectionActive(c.Plugins.API.Mesh, apiStorage, 8080))
	add("midnight.port", c.Midnight.Host, c.Midnight.Port,
		serving && apiStorage && c.Midnight.ServerEnabled)
	if serving && c.DMQ.Enabled {
		hosts := []string{c.DMQ.ListenAddress, c.DMQ.ListenIPv6Address}
		if hosts[0] == "" && hosts[1] == "" {
			hosts = []string{""}
		}
		for _, host := range hosts {
			if host != "" || len(hosts) == 1 {
				add("dmq.n2nPort", host, c.DMQ.N2NPort, true)
			}
		}
	}
	return listeners
}

func apiSelectionActive(
	selection hostplugin.Selection,
	apiStorage bool,
	defaultPort uint,
) bool {
	port := APIPluginPort(selection)
	if port == 0 {
		return false
	}
	return apiStorage || selection.Provider != "builtin" || port != defaultPort
}

type chainPathOwner struct {
	chain   string
	setting string
	path    string
}

func normalizeLocalPath(path string) (string, bool, error) {
	if path == "" || strings.Contains(path, "://") {
		return "", false, nil
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", false, err
	}
	absolute = filepath.Clean(absolute)
	for candidate := absolute; ; candidate = filepath.Dir(candidate) {
		resolved, err := filepath.EvalSymlinks(candidate)
		if err == nil {
			remainder, relErr := filepath.Rel(candidate, absolute)
			if relErr != nil {
				return "", false, relErr
			}
			if remainder == "." {
				return filepath.Clean(resolved), true, nil
			}
			return filepath.Clean(filepath.Join(resolved, remainder)), true, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", false, err
		}
		if filepath.Dir(candidate) == candidate {
			return absolute, true, nil
		}
	}
}

func localPathsOverlap(a, b string) bool {
	for _, pair := range [][2]string{{a, b}, {b, a}} {
		relative, err := filepath.Rel(pair[0], pair[1])
		if err != nil || filepath.IsAbs(relative) {
			continue
		}
		if relative == "." ||
			(relative != ".." &&
				!strings.HasPrefix(relative, ".."+string(filepath.Separator))) {
			return true
		}
	}
	return false
}

func pluginConfigString(config map[string]any, key, fallback string) string {
	if value, ok := config[key].(string); ok && value != "" {
		return value
	}
	return fallback
}

func pluginConfigPort(config map[string]any, key string, fallback uint) uint {
	if value := pluginUint(config[key]); value != 0 {
		return value
	}
	return fallback
}

func normalizeDatabaseHost(host string) string {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" || host == "localhost" {
		return "loopback"
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return "loopback"
	}
	return host
}

func databaseDestinationKey(
	provider, host string,
	port uint,
	database string,
) string {
	return strings.Join([]string{
		provider,
		normalizeDatabaseHost(host),
		strconv.FormatUint(uint64(port), 10),
		database,
	}, "\x00")
}

func postgresDSNDestination(dsn string) (string, bool) {
	parsed, err := url.Parse(dsn)
	if err == nil &&
		(parsed.Scheme == "postgres" || parsed.Scheme == "postgresql") &&
		parsed.Hostname() != "" {
		port := uint(5432)
		if value := parsed.Port(); value != "" {
			parsedPort, parseErr := strconv.ParseUint(value, 10, 16)
			if parseErr != nil {
				return "", false
			}
			port = uint(parsedPort)
		}
		database, pathErr := url.PathUnescape(strings.TrimPrefix(parsed.Path, "/"))
		if pathErr != nil {
			return "", false
		}
		return databaseDestinationKey(
			"postgres",
			parsed.Hostname(),
			port,
			database,
		), true
	}
	values, ok := parseKeywordDSN(dsn)
	if !ok {
		return "", false
	}
	host := values["host"]
	if host == "" {
		host = "localhost"
	}
	port := uint(5432)
	if value := values["port"]; value != "" {
		parsedPort, parseErr := strconv.ParseUint(value, 10, 16)
		if parseErr != nil {
			return "", false
		}
		port = uint(parsedPort)
	}
	database := values["dbname"]
	if database == "" {
		database = values["database"]
	}
	if database == "" {
		return "", false
	}
	return databaseDestinationKey("postgres", host, port, database), true
}

func parseKeywordDSN(dsn string) (map[string]string, bool) {
	values := make(map[string]string)
	for i := 0; i < len(dsn); {
		for i < len(dsn) && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n') {
			i++
		}
		if i == len(dsn) {
			break
		}
		keyStart := i
		for i < len(dsn) && dsn[i] != '=' && dsn[i] != ' ' && dsn[i] != '\t' {
			i++
		}
		if i == keyStart || i == len(dsn) || dsn[i] != '=' {
			return nil, false
		}
		key := strings.ToLower(dsn[keyStart:i])
		i++
		var value strings.Builder
		quoted := i < len(dsn) && dsn[i] == '\''
		if quoted {
			i++
		}
		closed := !quoted
		for i < len(dsn) {
			if dsn[i] == '\\' && i+1 < len(dsn) {
				i++
				value.WriteByte(dsn[i])
				i++
				continue
			}
			if quoted && dsn[i] == '\'' {
				i++
				closed = true
				break
			}
			if !quoted && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n') {
				break
			}
			value.WriteByte(dsn[i])
			i++
		}
		if !closed {
			return nil, false
		}
		values[key] = value.String()
	}
	return values, len(values) > 0
}

func mysqlDSNDestination(dsn string) (string, bool) {
	rest := dsn
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		rest = rest[at+1:]
	}
	depth := 0
	slash := -1
	for i, char := range rest {
		switch char {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case '/':
			if depth == 0 {
				slash = i
			}
		}
		if slash >= 0 {
			break
		}
	}
	if slash < 0 {
		return "", false
	}
	endpoint := rest[:slash]
	database := rest[slash+1:]
	if query := strings.IndexByte(database, '?'); query >= 0 {
		database = database[:query]
	}
	decodedDatabase, err := url.PathUnescape(database)
	if err != nil || decodedDatabase == "" {
		return "", false
	}
	if endpoint == "" {
		return databaseDestinationKey(
			"mysql",
			"localhost",
			3306,
			decodedDatabase,
		), true
	}
	if strings.HasPrefix(endpoint, "tcp(") && strings.HasSuffix(endpoint, ")") {
		address := strings.TrimSuffix(strings.TrimPrefix(endpoint, "tcp("), ")")
		host, portText, splitErr := net.SplitHostPort(address)
		if splitErr != nil {
			host = address
			portText = "3306"
		}
		port, parseErr := strconv.ParseUint(portText, 10, 16)
		if parseErr != nil {
			return "", false
		}
		return databaseDestinationKey(
			"mysql",
			host,
			uint(port),
			decodedDatabase,
		), true
	}
	if strings.HasPrefix(endpoint, "unix(") && strings.HasSuffix(endpoint, ")") {
		path := strings.TrimSuffix(strings.TrimPrefix(endpoint, "unix("), ")")
		return strings.Join(
			[]string{"mysql", "unix", filepath.Clean(path), decodedDatabase},
			"\x00",
		), true
	}
	return "", false
}

func metadataDestination(cfg *Config) (string, bool) {
	selection := cfg.Plugins.Storage.Metadata
	provider := strings.ToLower(selection.Provider)
	if provider != "postgres" && provider != "mysql" {
		return "", false
	}
	if dsn, ok := selection.Config["dsn"].(string); ok && dsn != "" {
		if provider == "postgres" {
			if key, parsed := postgresDSNDestination(dsn); parsed {
				return key, true
			}
		} else if key, parsed := mysqlDSNDestination(dsn); parsed {
			return key, true
		}
		// An unparsed DSN can still be compared exactly without rendering it or
		// its credentials in an error.
		return provider + "\x00dsn\x00" + dsn, true
	}
	if provider == "postgres" {
		return databaseDestinationKey(
			provider,
			pluginConfigString(selection.Config, "host", "localhost"),
			pluginConfigPort(selection.Config, "port", 5432),
			pluginConfigString(selection.Config, "database", "postgres"),
		), true
	}
	return databaseDestinationKey(
		provider,
		pluginConfigString(selection.Config, "host", "localhost"),
		pluginConfigPort(selection.Config, "port", 3306),
		pluginConfigString(selection.Config, "database", "dingo"),
	), true
}

type remoteBlobDestination struct {
	provider           string
	endpoint           string
	bucket             string
	prefix             string
	namespaceExclusion string
}

func normalizeBlobEndpoint(endpoint string) string {
	endpoint = strings.TrimSpace(endpoint)
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return strings.TrimRight(endpoint, "/")
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Hostname())
	port := parsed.Port()
	if (parsed.Scheme == "https" && port == "443") ||
		(parsed.Scheme == "http" && port == "80") {
		port = ""
	}
	if port != "" {
		parsed.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		parsed.Host = "[" + host + "]"
	} else {
		parsed.Host = host
	}
	parsed.User = nil
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = strings.TrimRight(parsed.RawPath, "/")
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}

func blobNamespaceExclusion(prefix string) string {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	return prefix + ".dingo-namespaces/"
}

func remoteBlobDestinationForConfig(
	cfg *Config,
) (remoteBlobDestination, bool, error) {
	selection := cfg.Plugins.Storage.Blob
	provider := strings.ToLower(selection.Provider)
	if provider != "s3" && provider != "gcs" {
		return remoteBlobDestination{}, false, nil
	}
	bucket := pluginConfigString(selection.Config, "bucket", "")
	if bucket == "" {
		return remoteBlobDestination{}, false, nil
	}
	namespace, err := blobstore.ReadNamespace(cfg.DatabasePath)
	if err != nil {
		return remoteBlobDestination{}, false, fmt.Errorf(
			"read %s blob namespace: %w",
			provider,
			err,
		)
	}
	prefix := ""
	endpoint := provider
	if provider == "s3" {
		prefix = pluginConfigString(selection.Config, "prefix", "")
		if namespace != "" && prefix != "" &&
			!strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
		configuredEndpoint := pluginConfigString(
			selection.Config,
			"endpoint",
			"",
		)
		if configuredEndpoint == "" {
			endpoint = "s3:aws"
		} else {
			endpoint = "s3:" + normalizeBlobEndpoint(configuredEndpoint)
		}
	}
	prefix = blobstore.NamespacePrefix(prefix, namespace)
	return remoteBlobDestination{
		provider:           provider,
		endpoint:           endpoint,
		bucket:             strings.ToLower(bucket),
		prefix:             prefix,
		namespaceExclusion: blobNamespaceExclusion(prefix),
	}, true, nil
}

func remoteBlobDestinationsOverlap(a, b remoteBlobDestination) bool {
	if a.provider != b.provider || a.endpoint != b.endpoint ||
		a.bucket != b.bucket {
		return false
	}
	if a.prefix == b.prefix {
		return true
	}
	if strings.HasPrefix(b.prefix, a.prefix) {
		return !strings.HasPrefix(b.prefix, a.namespaceExclusion)
	}
	if strings.HasPrefix(a.prefix, b.prefix) {
		return !strings.HasPrefix(a.prefix, b.namespaceExclusion)
	}
	return false
}

// snapshotCloudDestinationKey matches the bucket and object-prefix identity
// used by the lifecycle S3 and GCS destinations after the configured per-node
// prefix is applied. Those providers ignore URI credentials, query and
// fragment values.
func snapshotCloudDestinationKey(
	base string,
	prefix string,
) (string, bool, error) {
	if base == "" {
		return "", false, nil
	}
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", false, errors.New("invalid snapshot cloud destination")
	}
	effectivePath := parsed.Path
	if prefix != "" {
		effectivePath = strings.TrimRight(effectivePath, "/") + "/" + prefix
	}
	if effectivePath != "" {
		effectivePath = path.Clean(effectivePath)
	}
	return strings.Join([]string{
		strings.ToLower(parsed.Scheme),
		strings.ToLower(parsed.Host),
		strings.Trim(effectivePath, "/"),
	}, "\x00"), true, nil
}

// snapshotCloudDestinationsOverlap reports whether two keys from
// snapshotCloudDestinationKey name the same bucket and one object prefix
// equals or contains the other on a path-segment boundary. Deleting a
// snapshot removes every object beneath its prefix, so a nested destination
// would lose its objects with the containing one.
func snapshotCloudDestinationsOverlap(a, b string) bool {
	aParts := strings.SplitN(a, "\x00", 3)
	bParts := strings.SplitN(b, "\x00", 3)
	if len(aParts) != 3 || len(bParts) != 3 ||
		aParts[0] != bParts[0] || aParts[1] != bParts[1] {
		return false
	}
	aPath := aParts[2]
	bPath := bParts[2]
	if aPath == bPath || aPath == "" || bPath == "" {
		return true
	}
	return strings.HasPrefix(aPath, bPath+"/") ||
		strings.HasPrefix(bPath, aPath+"/")
}

func chainNetworkIdentity(cfg *Config) string {
	if cfg.NetworkMagic != 0 {
		return "magic:" + strconv.FormatUint(uint64(cfg.NetworkMagic), 10)
	}
	if cfg.Network != "" {
		if network, ok := ouroboros.NetworkByName(cfg.Network); ok {
			return "magic:" + strconv.FormatUint(
				uint64(network.NetworkMagic),
				10,
			)
		}
		return "name:" + strings.ToLower(cfg.Network)
	}
	return "magic:0"
}

func chainProducerPools(cfg *Config) []BlockProducerPool {
	if !cfg.BlockProducer {
		return nil
	}
	if len(cfg.BlockProducerPools) > 0 {
		return cfg.BlockProducerPools
	}
	return []BlockProducerPool{cfg.singlePool()}
}

// ValidateChainResources rejects mutable paths and listeners that two named
// instances would open concurrently. Per-instance Validate must run first;
// this function only compares otherwise valid effective configurations.
func ValidateChainResources(
	chains []NamedChainConfig,
	mode RunMode,
) error {
	type pathResource struct {
		setting string
		path    string
	}
	paths := make([]chainPathOwner, 0, len(chains)*2)
	type listenerOwner struct {
		chain string
		chainListener
	}
	ports := make(map[uint][]listenerOwner)
	metadataOwners := make(map[string]string)
	type blobOwner struct {
		chain string
		remoteBlobDestination
	}
	blobOwners := make([]blobOwner, 0, len(chains))
	type snapshotOwner struct {
		chain string
		key   string
	}
	var snapshotCloudOwners []snapshotOwner
	producerOwners := make(map[string]struct {
		chain   string
		setting string
	})
	for _, chain := range chains {
		if chain.Config == nil {
			return fmt.Errorf("chain %q has no configuration", chain.Name)
		}
		pathItems := []pathResource{
			{setting: "databasePath", path: chain.Config.DatabasePath},
			{setting: "socketPath", path: chain.Config.SocketPath},
		}
		for _, storage := range []struct {
			setting  string
			provider string
			config   map[string]any
		}{
			{
				setting:  "plugins.storage.blob.config.dataDir",
				provider: chain.Config.Plugins.Storage.Blob.Provider,
				config:   chain.Config.Plugins.Storage.Blob.Config,
			},
			{
				setting:  "plugins.storage.metadata.config.dataDir",
				provider: chain.Config.Plugins.Storage.Metadata.Provider,
				config:   chain.Config.Plugins.Storage.Metadata.Config,
			},
		} {
			if storage.provider != "badger" && storage.provider != "sqlite" {
				continue
			}
			if dataDir, ok := storage.config["dataDir"].(string); ok {
				pathItems = append(pathItems, pathResource{
					setting: storage.setting,
					path:    dataDir,
				})
			}
		}
		if chain.Config.DMQ.Enabled {
			pathItems = append(pathItems, pathResource{
				setting: "dmq.socketPath", path: chain.Config.DMQ.SocketPath,
			})
		}
		if chain.Config.Mithril.Enabled {
			pathItems = append(pathItems, pathResource{
				setting: "mithril.downloadDir",
				path:    chain.Config.Mithril.DownloadDir,
			})
		}
		if chain.Config.KoiosParity.Enabled {
			pathItems = append(pathItems, pathResource{
				setting: "koiosParity.cachePath",
				path:    chain.Config.KoiosParity.CachePath,
			})
		}
		if chain.Config.DatabaseLifecycle.SnapshotEnabled ||
			chain.Config.BarkPort > 0 {
			pathItems = append(pathItems, pathResource{
				setting: "databaseLifecycle.snapshotDir",
				path:    chain.Config.DatabaseLifecycle.SnapshotDir,
			})
		}
		for _, item := range pathItems {
			if item.path == "" {
				continue
			}
			path, local, err := normalizeLocalPath(item.path)
			if err != nil {
				return fmt.Errorf(
					"chain %q %s: resolve path: %w",
					chain.Name, item.setting, err,
				)
			}
			if !local {
				continue
			}
			for _, owner := range paths {
				if owner.chain == chain.Name ||
					!localPathsOverlap(owner.path, path) {
					continue
				}
				return fmt.Errorf(
					"chains %q (%s) and %q (%s) use overlapping paths %q and %q",
					owner.chain,
					owner.setting,
					chain.Name,
					item.setting,
					owner.path,
					path,
				)
			}
			paths = append(paths, chainPathOwner{
				chain: chain.Name, setting: item.setting, path: path,
			})
		}
		if destination, ok := metadataDestination(chain.Config); ok {
			if owner, exists := metadataOwners[destination]; exists &&
				owner != chain.Name {
				return fmt.Errorf(
					"chains %q and %q use the same %s metadata destination",
					owner,
					chain.Name,
					chain.Config.Plugins.Storage.Metadata.Provider,
				)
			}
			metadataOwners[destination] = chain.Name
		}
		blobDestination, remote, err := remoteBlobDestinationForConfig(
			chain.Config,
		)
		if err != nil {
			return fmt.Errorf("chain %q: %w", chain.Name, err)
		}
		if remote {
			for _, owner := range blobOwners {
				if !remoteBlobDestinationsOverlap(
					owner.remoteBlobDestination,
					blobDestination,
				) {
					continue
				}
				return fmt.Errorf(
					"chains %q and %q use overlapping %s blob destinations",
					owner.chain,
					chain.Name,
					blobDestination.provider,
				)
			}
			blobOwners = append(blobOwners, blobOwner{
				chain:                 chain.Name,
				remoteBlobDestination: blobDestination,
			})
		}
		snapshotDestination, configured, err := snapshotCloudDestinationKey(
			chain.Config.DatabaseLifecycle.SnapshotCloudDestination,
			chain.Config.DatabaseLifecycle.SnapshotCloudDestinationPrefix,
		)
		if err != nil {
			return fmt.Errorf("chain %q: %w", chain.Name, err)
		}
		// A chain with no upload path never mounts the snapshot service, so
		// an inherited destination is not in use.
		uploads := chain.Config.DatabaseLifecycle.SnapshotEnabled ||
			(chain.Config.BarkPort > 0 &&
				chain.Config.DatabaseLifecycle.SnapshotDir != "")
		if configured && uploads {
			for _, owner := range snapshotCloudOwners {
				if owner.chain == chain.Name ||
					!snapshotCloudDestinationsOverlap(
						owner.key,
						snapshotDestination,
					) {
					continue
				}
				return fmt.Errorf(
					"chains %q and %q use overlapping snapshot cloud destinations",
					owner.chain,
					chain.Name,
				)
			}
			snapshotCloudOwners = append(snapshotCloudOwners, snapshotOwner{
				chain: chain.Name,
				key:   snapshotDestination,
			})
		}
		for i, pool := range chainProducerPools(chain.Config) {
			for _, identity := range []struct {
				setting string
				path    string
			}{
				{setting: "shelleyVrfKey", path: pool.ShelleyVRFKey},
				{
					setting: "shelleyOperationalCertificate",
					path:    pool.ShelleyOperationalCertificate,
				},
			} {
				path, local, err := normalizeLocalPath(identity.path)
				if err != nil {
					return fmt.Errorf(
						"chain %q block producer %s: resolve path: %w",
						chain.Name,
						identity.setting,
						err,
					)
				}
				if !local {
					continue
				}
				setting := identity.setting
				if len(chain.Config.BlockProducerPools) > 0 {
					setting = fmt.Sprintf(
						"blockProducerPools[%d].%s",
						i,
						identity.setting,
					)
				}
				key := strings.Join([]string{
					chainNetworkIdentity(chain.Config),
					identity.setting,
					path,
				}, "\x00")
				if owner, exists := producerOwners[key]; exists &&
					owner.chain != chain.Name {
					return fmt.Errorf(
						"chains %q (%s) and %q (%s) use the same block-producer identity on network %q",
						owner.chain,
						owner.setting,
						chain.Name,
						setting,
						chain.Config.Network,
					)
				}
				producerOwners[key] = struct {
					chain   string
					setting string
				}{chain: chain.Name, setting: setting}
			}
		}
		for _, listener := range chainListeners(chain.Config, mode) {
			for _, owner := range ports[listener.port] {
				if owner.chain == chain.Name ||
					!bindAddrsOverlap(owner.host, listener.host) {
					continue
				}
				return fmt.Errorf(
					"chains %q (%s) and %q (%s) both bind port %d on overlapping addresses",
					owner.chain, owner.setting, chain.Name, listener.setting,
					listener.port,
				)
			}
			ports[listener.port] = append(ports[listener.port], listenerOwner{
				chain:         chain.Name,
				chainListener: listener,
			})
		}
	}
	return nil
}
