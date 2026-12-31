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
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validTestConfig returns a minimal configuration that passes
// validation, mirroring the production defaults.
func validTestConfig() *Config {
	cfg := &Config{
		DatabasePath:         ".dingo",
		Plugins:              defaultPluginsConfig(),
		Network:              "preview",
		RunMode:              RunModeServe,
		StorageMode:          storageModeCore,
		RelayPort:            3001,
		PrivatePort:          3002,
		MetricsPort:          12798,
		HealthPort:           DefaultHealthPort,
		HealthReadyGapSlots:  DefaultHealthReadyGapSlots,
		DebugBindAddr:        DefaultDebugBindAddr,
		MetricsBindAddr:      DefaultMetricsBindAddr,
		ShutdownTimeout:      DefaultShutdownTimeout,
		LedgerCatchupTimeout: DefaultLedgerCatchupTimeout,
		Cache:                DefaultCacheConfig(),
		Chainsync:            DefaultChainsyncConfig(),
		HistoryExpiry:        DefaultHistoryExpiryConfig(),
		Midnight:             DefaultMidnightConfig(),
		Mithril:              newDefaultConfig().Mithril,
	}
	cfg.Plugins.Mempool.Config["capacity"] = int64(DefaultMempoolCapacityPraos)
	return cfg
}

func setPluginPort(selection *hostplugin.Selection, port any) {
	selection.Config["port"] = port
}

func setMempoolSetting(c *Config, name string, value any) {
	c.Plugins.Mempool.Config[name] = value
}

func TestValidateDefaultsPass(t *testing.T) {
	cfg := validTestConfig()
	assert.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

func TestValidateCompleteTracingCapacity(t *testing.T) {
	t.Parallel()
	for _, capacity := range []int{-1, 0, 1, 65536, 1000000, 1000001} {
		cfg := validTestConfig()
		cfg.TracingComplete = true
		cfg.TracingTransportCapacity = capacity
		err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
		if capacity < 1 || capacity > 1000000 {
			require.ErrorContains(t, err, "tracingTransportCapacity")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestValidateUnixSocketModes(t *testing.T) {
	t.Parallel()

	cfg := validTestConfig()
	cfg.SocketMode = "0660"
	cfg.DMQ.SocketMode = "0600"
	require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))

	cfg.SocketMode = "0666"
	if runtime.GOOS == "windows" {
		// Windows has no group or other permission bits to restrict.
		require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
	} else {
		require.ErrorContains(
			t,
			cfg.validate(cfg.RunMode, minUnprivilegedPort),
			"socketMode \"0666\" must not permit writes by other users",
		)
	}

	cfg = validTestConfig()
	cfg.SocketMode = "0000"
	require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

func TestDefaultUnixSocketModes(t *testing.T) {
	t.Parallel()

	cfg := newDefaultConfig()
	require.Equal(t, DefaultUnixSocketMode, cfg.SocketMode)
	require.Equal(t, DefaultUnixSocketMode, cfg.DMQ.SocketMode)
}

func TestValidateTrustedNtCIdleTimeout(t *testing.T) {
	cfg := validTestConfig()
	assert.Zero(t, cfg.TrustedNtCIdleTimeout)

	cfg.TrustedNtCIdleTimeout = 2 * time.Minute
	assert.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))

	cfg.TrustedNtCIdleTimeout = -time.Second
	assert.ErrorContains(
		t,
		cfg.validate(cfg.RunMode, minUnprivilegedPort),
		"invalid trustedNtCIdleTimeout",
	)
}

func TestValidateDevModeForcesStandardProductionAndAPIStorage(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeDev
	cfg.StorageMode = storageModeCore
	cfg.BlockProducer = false
	cfg.ShelleyVRFKey = "vrf.skey"
	cfg.ShelleyKESKey = "kes.skey"
	cfg.ShelleyOperationalCertificate = "opcert.cert"

	require.NoError(t, cfg.Validate(RunModeServe))
	assert.Equal(t, storageModeAPI, cfg.StorageMode)
	assert.True(t, cfg.BlockProducer)
}

func TestValidateDevModeRequiresBlockProducerCredentials(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeDev
	cfg.BlockProducer = false

	err := cfg.Validate(RunModeDev)
	require.ErrorContains(
		t,
		err,
		"blockProducer enabled but missing required key paths",
	)
	assert.True(t, cfg.BlockProducer)
}

func TestValidateOneShotCommandLeavesConfiguredDevModeAlone(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeDev
	cfg.StorageMode = storageModeCore
	cfg.BlockProducer = false

	require.NoError(t, cfg.Validate(RunModeDatabase))
	assert.Equal(t, storageModeCore, cfg.StorageMode)
	assert.False(t, cfg.BlockProducer)
}

func TestValidateTokenRegistryAggregateBounds(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		field  string
		mutate func(*Config)
	}{
		"decompressed bytes": {
			field: "tokenRegistry.maxDecompressedBytes",
			mutate: func(cfg *Config) {
				cfg.TokenRegistry.MaxDecompressedBytes = -1
			},
		},
		"archive entries": {
			field: "tokenRegistry.maxArchiveEntries",
			mutate: func(cfg *Config) {
				cfg.TokenRegistry.MaxArchiveEntries = -1
			},
		},
		"accepted entries": {
			field: "tokenRegistry.maxAcceptedEntries",
			mutate: func(cfg *Config) {
				cfg.TokenRegistry.MaxAcceptedEntries = -1
			},
		},
		"batch bytes": {
			field: "tokenRegistry.maxBatchBytes",
			mutate: func(cfg *Config) {
				cfg.TokenRegistry.MaxBatchBytes = -1
			},
		},
		"batch smaller than entry": {
			field: "tokenRegistry.maxBatchBytes",
			mutate: func(cfg *Config) {
				cfg.TokenRegistry.MaxEntryBytes = 2048
				cfg.TokenRegistry.MaxBatchBytes = 1024
			},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := validTestConfig()
			test.mutate(cfg)

			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)

			require.ErrorContains(t, err, test.field)
		})
	}
}

func TestValidateTokenRegistryTrustConfiguration(t *testing.T) {
	t.Parallel()

	t.Run("enabled supports upstream without manifest", func(t *testing.T) {
		t.Parallel()
		cfg := validTestConfig()
		cfg.TokenRegistry.Enabled = true

		err := cfg.validate(cfg.RunMode, minUnprivilegedPort)

		require.NoError(t, err)
	})

	t.Run("key has Ed25519 width", func(t *testing.T) {
		t.Parallel()
		cfg := validTestConfig()
		cfg.TokenRegistry.TrustedManifestKey = "abcd"

		err := cfg.validate(cfg.RunMode, minUnprivilegedPort)

		require.ErrorContains(t, err, "tokenRegistry.trustedManifestKey")
	})

	t.Run("transport stays HTTPS", func(t *testing.T) {
		t.Parallel()
		cfg := validTestConfig()
		cfg.TokenRegistry.ManifestURL = "http://mirror.example/manifest.json"
		cfg.TokenRegistry.SourceURL = "http://mirror.example/snapshot.tar.gz"

		err := cfg.validate(cfg.RunMode, minUnprivilegedPort)

		require.ErrorContains(t, err, "tokenRegistry.manifestUrl")
		require.ErrorContains(t, err, "tokenRegistry.sourceUrl")
	})

	t.Run("URLs reject embedded credentials", func(t *testing.T) {
		t.Parallel()
		cfg := validTestConfig()
		cfg.TokenRegistry.ManifestURL =
			"https://user:secret@mirror.example/manifest.json"
		cfg.TokenRegistry.SourceURL =
			"https://user:secret@mirror.example/snapshot.tar.gz"

		err := cfg.validate(cfg.RunMode, minUnprivilegedPort)

		require.ErrorContains(t, err, "tokenRegistry.manifestUrl")
		require.ErrorContains(t, err, "tokenRegistry.sourceUrl")
	})

	t.Run("complete trust configuration", func(t *testing.T) {
		t.Parallel()
		cfg := validTestConfig()
		cfg.TokenRegistry.Enabled = true
		cfg.TokenRegistry.ManifestURL = "https://mirror.example/manifest.json"
		cfg.TokenRegistry.TrustedManifestKey = strings.Repeat("ab", 32)

		require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
	})
}

func TestValidatePublicAPIAllowsLoopback(t *testing.T) {
	cfg := validTestConfig()
	cfg.StorageMode = storageModeAPI
	cfg.BindAddr = "127.0.0.1"

	require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

func TestValidateMithrilPublicBaseURL(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		value   string
		wantErr bool
	}{
		{name: "https", value: "https://snapshots.example.org"},
		{name: "https with port", value: "https://snapshots.example.org:8443"},
		{name: "localhost HTTP", value: "http://localhost:8080"},
		{name: "IPv4 loopback HTTP", value: "http://127.0.0.1:8080"},
		{name: "IPv6 loopback HTTP", value: "http://[::1]:8080"},
		{
			name: "remote HTTP", value: "http://snapshots.example.org",
		},
		{
			name: "unsupported scheme", value: "ftp://snapshots.example.org",
			wantErr: true,
		},
		{
			name: "userinfo", value: "https://user@snapshots.example.org",
			wantErr: true,
		},
		{
			name: "path", value: "https://snapshots.example.org/path",
			wantErr: true,
		},
		{
			name: "query", value: "https://snapshots.example.org?query=1",
			wantErr: true,
		},
		{
			name: "fragment", value: "https://snapshots.example.org#fragment",
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateMithrilPublicBaseURL(test.value)
			if test.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestValidateMithrilPublicBaseURLMalformedErrorOmitsValue covers a value
// that does not parse: url.Parse quotes its whole input, and a '/' in a
// password ends the authority early, so the error must not quote it.
func TestValidateMithrilPublicBaseURLMalformedErrorOmitsValue(t *testing.T) {
	t.Parallel()

	const (
		username = "SENTINEL-PUBLIC-BASE-USERNAME"
		secret   = "SENTINEL-PUBLIC-BASE-SECRET"
	)
	err := ValidateMithrilPublicBaseURL(
		"https://" + username + ":" + secret + "/x@snapshots.example.org",
	)

	require.Error(t, err)
	require.NotContains(t, err.Error(), username)
	require.NotContains(t, err.Error(), secret)
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr string
	}{
		{
			name:    "invalid run mode",
			modify:  func(c *Config) { c.RunMode = "batch" },
			wantErr: "invalid runMode",
		},
		{name: "advertise address unset", modify: func(*Config) {}},
		{
			name:   "advertise address ipv4",
			modify: func(c *Config) { c.AdvertiseAddress = "45.0.0.7:3001" },
		},
		{
			name: "advertise address ipv6",
			modify: func(c *Config) {
				c.AdvertiseAddress = "[2001:4860:4860::8888]:3001"
			},
		},
		{
			name: "advertise address hostname",
			modify: func(c *Config) {
				c.AdvertiseAddress = "relay.example.com:3001"
			},
			wantErr: "invalid advertiseAddress",
		},
		{
			name:    "advertise address without port",
			modify:  func(c *Config) { c.AdvertiseAddress = "45.0.0.7" },
			wantErr: "invalid advertiseAddress",
		},
		{
			name:    "advertise address zero port",
			modify:  func(c *Config) { c.AdvertiseAddress = "45.0.0.7:0" },
			wantErr: "invalid advertiseAddress",
		},
		{
			name:    "advertise address private",
			modify:  func(c *Config) { c.AdvertiseAddress = "10.0.0.1:3001" },
			wantErr: "invalid advertiseAddress",
		},
		{
			name:    "advertise address wildcard",
			modify:  func(c *Config) { c.AdvertiseAddress = "0.0.0.0:3001" },
			wantErr: "invalid advertiseAddress",
		},
		{
			name:    "invalid start era",
			modify:  func(c *Config) { c.StartEra = "byron" },
			wantErr: "invalid startEra",
		},
		{
			name:    "invalid storage mode",
			modify:  func(c *Config) { c.StorageMode = "full" },
			wantErr: "invalid storageMode",
		},
		{
			name: "immutable db promote batch above the limit",
			modify: func(c *Config) {
				c.ImmutableDB.PromoteBatch = MaxImmutableDBPromoteBatch + 1
			},
			wantErr: "invalid immutableDb.promoteBatch",
		},
		{
			name: "negative immutable db promote batch",
			modify: func(c *Config) {
				c.ImmutableDB.PromoteBatch = -1
			},
			wantErr: "invalid immutableDb.promoteBatch",
		},
		{
			name: "negative immutable db promote frequency",
			modify: func(c *Config) {
				c.ImmutableDB.PromoteFrequency = -5 * time.Second
			},
			wantErr: "invalid immutableDb.promoteFrequency",
		},
		{
			name: "negative history expiry frequency",
			modify: func(c *Config) {
				c.HistoryExpiry.Frequency = -time.Second
			},
			wantErr: "invalid historyExpiry.frequency",
		},
		{
			name: "zero history expiry frequency",
			modify: func(c *Config) {
				c.HistoryExpiry.Frequency = 0
			},
			wantErr: "invalid historyExpiry.frequency",
		},
		{
			name: "negative koios parity unavailable retry limit",
			modify: func(c *Config) {
				c.KoiosParity.UnavailableRetryLimit = -1
			},
			wantErr: "invalid koiosParity.unavailableRetryLimit",
		},
		{
			name: "zero koios parity unavailable retry limit selects default",
			modify: func(c *Config) {
				c.KoiosParity.UnavailableRetryLimit = 0
			},
		},
		{
			name:    "load mode without immutable db path",
			modify:  func(c *Config) { c.RunMode = RunModeLoad },
			wantErr: "requires immutableDbPath",
		},
		{
			name: "load mode with immutable db path",
			modify: func(c *Config) {
				c.RunMode = RunModeLoad
				c.ImmutableDbPath = "/data/immutable"
			},
		},
		{
			name: "load mode allows unset listener ports",
			modify: func(c *Config) {
				c.RunMode = RunModeLoad
				c.ImmutableDbPath = "/data/immutable"
				c.RelayPort = 0
				c.PrivatePort = 0
				c.MetricsPort = 0
			},
		},
		{
			name:   "serve mode accepts the disabled private listener",
			modify: func(c *Config) { c.PrivatePort = 0 },
		},
		{
			name:    "serve mode still requires listener ports",
			modify:  func(c *Config) { c.RelayPort = 0 },
			wantErr: "port (relay/NtN) must be set",
		},
		{
			name: "port above maximum",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				setPluginPort(&c.Plugins.API.Utxorpc, 99999999)
			},
			wantErr: "invalid plugins.api.utxorpc.config.port: 99999999 (must be at most 65535)",
		},
		{
			name: "privileged port without privileges",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				setPluginPort(&c.Plugins.API.Blockfrost, 443)
			},
			wantErr: "privileged port",
		},
		{
			name:    "required port set to zero",
			modify:  func(c *Config) { c.RelayPort = 0 },
			wantErr: "port (relay/NtN) must be set",
		},
		{
			name:   "metrics port zero disables the listener",
			modify: func(c *Config) { c.MetricsPort = 0 },
		},
		{
			name:    "MCP port range in core mode",
			modify:  func(c *Config) { setPluginPort(&c.Plugins.API.Mcp, 65536) },
			wantErr: "invalid plugins.api.mcp.config.port",
		},
		{
			name:    "MCP collision in core mode",
			modify:  func(c *Config) { setPluginPort(&c.Plugins.API.Mcp, c.RelayPort) },
			wantErr: "is assigned to both",
		},
		{
			name:    "Ogmios port range in core mode",
			modify:  func(c *Config) { setPluginPort(&c.Plugins.API.Ogmios, 65536) },
			wantErr: "invalid plugins.api.ogmios.config.port",
		},
		{
			name:    "Ogmios inherits node bind address",
			modify:  func(c *Config) { setPluginPort(&c.Plugins.API.Ogmios, c.RelayPort) },
			wantErr: "is assigned to both",
		},
		{
			name: "MCP empty host inherits node bind address",
			modify: func(c *Config) {
				c.BindAddr = "127.0.0.2"
				c.Plugins.API.Mcp.Config["host"] = ""
				setPluginPort(&c.Plugins.API.Mcp, c.RelayPort)
			},
			wantErr: "is assigned to both",
		},
		{
			name:   "MCP distinct host avoids collision",
			modify: func(c *Config) { c.BindAddr = "127.0.0.2"; setPluginPort(&c.Plugins.API.Mcp, c.RelayPort) },
		},
		{
			name: "UTxORPC default host collides with MCP default host",
			modify: func(c *Config) {
				c.BindAddr = "127.0.0.2"
				setPluginPort(&c.Plugins.API.Mcp, 14000)
				setPluginPort(&c.Plugins.API.Utxorpc, 14000)
			},
			wantErr: "is assigned to both",
		},
		{
			name: "UTxORPC empty host inherits node bind address",
			modify: func(c *Config) {
				c.BindAddr = "127.0.0.2"
				c.Plugins.API.Utxorpc.Config["host"] = ""
				setPluginPort(&c.Plugins.API.Utxorpc, c.RelayPort)
			},
			wantErr: "is assigned to both",
		},
		{
			name: "UTxORPC distinct host avoids MCP collision",
			modify: func(c *Config) {
				setPluginPort(&c.Plugins.API.Mcp, 14000)
				setPluginPort(&c.Plugins.API.Utxorpc, 14000)
				c.Plugins.API.Utxorpc.Config["host"] = "127.0.0.2"
			},
		},
		{
			name: "optional port disabled with zero",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				setPluginPort(&c.Plugins.API.Utxorpc, 0)
			},
		},
		{
			name:    "duplicate port assignment",
			modify:  func(c *Config) { c.PrivatePort = c.RelayPort },
			wantErr: "is assigned to both",
		},
		{
			name: "duplicate zero ports do not collide",
			modify: func(c *Config) {
				c.DebugPort = 0
				c.BarkPort = 0
			},
		},
		{
			// Blockfrost/Kupo/Mesh/Midnight bind only under API storage mode;
			// in core mode their ports never bind, so even an
			// out-of-range or privileged value must not be rejected.
			name: "core mode skips inactive API port validation",
			modify: func(c *Config) {
				c.StorageMode = storageModeCore
				setPluginPort(&c.Plugins.API.Blockfrost, 443)
			},
		},
		{
			name: "core mode validates active UTxORPC port",
			modify: func(c *Config) {
				c.StorageMode = storageModeCore
				setPluginPort(&c.Plugins.API.Utxorpc, 99999999)
			},
			wantErr: "invalid plugins.api.utxorpc.config.port",
		},
		{
			// An API port colliding with an active serving port is not a
			// real clash in core mode because the API listener is inactive.
			name: "core mode ignores API/serving port collision",
			modify: func(c *Config) {
				c.StorageMode = storageModeCore
				c.MetricsPort = APIPluginPort(c.Plugins.API.Mesh)
			},
		},
		{
			// Under API storage the same collision is real: both listeners
			// bind, so it must be reported.
			name: "api mode rejects API/serving port collision",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.MetricsPort = APIPluginPort(c.Plugins.API.Mesh)
			},
			wantErr: "is assigned to both",
		},
		{
			// Listeners bound to distinct specific addresses can legally
			// share a port; only overlapping bind addresses collide.
			name: "distinct bind addresses may share a port",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.DebugBindAddr = "127.0.0.1"
				c.PrivateBindAddr = "127.0.0.1"
				c.DebugPort = 13000
				c.Midnight.Host = "127.0.0.2"
				c.Midnight.Port = 13000
			},
		},
		{
			// metricsPort binds metricsBindAddr, not bindAddr, so a
			// loopback metrics listener may share a port with a listener
			// on a different specific address.
			name: "metrics bind address distinct from bindAddr may share a port",
			modify: func(c *Config) {
				c.BindAddr = "127.0.0.2"
				c.PrivateBindAddr = "127.0.0.1"
				c.MetricsBindAddr = "127.0.0.1"
				c.HealthPort = c.MetricsPort
			},
		},
		{
			// Two spellings of one IPv6 literal name one listener. A
			// string comparison lets them past validation, and the
			// health listener is then one of two servers racing for the
			// same TCP endpoint.
			name: "equivalent IPv6 spellings collide",
			modify: func(c *Config) {
				c.BindAddr = "::1"
				c.PrivateBindAddr = "127.0.0.1"
				c.DebugBindAddr = "0:0:0:0:0:0:0:1"
				c.DebugPort = c.HealthPort
			},
			wantErr: "is assigned to both",
		},
		{
			// The long-form IPv6 wildcard selects every interface just as
			// "::" does, so it overlaps a specific address.
			name: "long-form IPv6 wildcard overlaps a specific address",
			modify: func(c *Config) {
				c.BindAddr = "0:0:0:0:0:0:0:0"
				c.PrivateBindAddr = "127.0.0.1"
				c.DebugBindAddr = "127.0.0.1"
				c.DebugPort = c.HealthPort
			},
			wantErr: "is assigned to both",
		},
		{
			// Normalization must not invent collisions: distinct
			// loopback addresses still legally share a port.
			name: "distinct IPv6 addresses may share a port",
			modify: func(c *Config) {
				c.BindAddr = "::1"
				c.PrivateBindAddr = "127.0.0.1"
				c.DebugBindAddr = "::2"
				c.DebugPort = c.HealthPort
			},
		},
		{
			name: "mesh and metrics on the same bind address collide",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.BindAddr = "127.0.0.2"
				c.MetricsBindAddr = "127.0.0.2"
				c.MetricsPort = APIPluginPort(c.Plugins.API.Mesh)
			},
			wantErr: "is assigned to both",
		},
		{
			name: "bark on distinct bind address may share a port",
			modify: func(c *Config) {
				c.BindAddr = "127.0.0.1"
				c.BarkHost = "127.0.0.2"
				c.BarkPort = c.MetricsPort
			},
		},
		{
			// A wildcard bind address contends with every specific one.
			name: "wildcard bind address collides with specific",
			modify: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.DebugBindAddr = "0.0.0.0"
				c.DebugPort = 13000
				c.Midnight.Host = "127.0.0.2"
				c.Midnight.Port = 13000
			},
			wantErr: "is assigned to both",
		},
		{
			// The health listener binds BindAddr, like metrics, so two of
			// them on one port is a real bind failure at startup.
			name: "health port collides with metrics port",
			modify: func(c *Config) {
				c.HealthPort = c.MetricsPort
			},
			wantErr: "is assigned to both",
		},
		{
			name: "health port disabled with zero",
			modify: func(c *Config) {
				c.HealthPort = 0
			},
		},
		{
			// The health listener is not storage-gated, unlike the API
			// listeners, so its collision is reported in core mode too.
			name: "core mode still validates health port collision",
			modify: func(c *Config) {
				c.StorageMode = storageModeCore
				c.HealthPort = c.RelayPort
			},
			wantErr: "is assigned to both",
		},
		{
			name: "cardano config path traversal",
			modify: func(c *Config) {
				c.CardanoConfig = "configs/../../etc/passwd"
			},
			wantErr: "must not contain \"..\"",
		},
		{
			name:    "cardano config bare parent reference",
			modify:  func(c *Config) { c.CardanoConfig = ".." },
			wantErr: "must not contain \"..\"",
		},
		{
			// An inner ".." would clean away, but the contract is that
			// no ".." component appears at all: cleaning first would
			// let "configs/../secret.json" through.
			name: "cardano config inner dotdot rejected",
			modify: func(c *Config) {
				c.CardanoConfig = "/etc/dingo/../dingo/config.json"
			},
			wantErr: "must not contain \"..\"",
		},
		{
			name: "cardano config inner dotdot that cleans inside the tree",
			modify: func(c *Config) {
				c.CardanoConfig = "configs/../secret.json"
			},
			wantErr: "must not contain \"..\"",
		},
		{
			name:   "cardano config absolute path",
			modify: func(c *Config) { c.CardanoConfig = "/etc/dingo/config.json" },
		},
		{
			name:    "tls cert without key",
			modify:  func(c *Config) { c.TlsCertFilePath = "/certs/tls.crt" },
			wantErr: "must both be set",
		},
		{
			name:    "tls key without cert",
			modify:  func(c *Config) { c.TlsKeyFilePath = "/certs/tls.key" },
			wantErr: "must both be set",
		},
		{
			name: "tls cert and key together",
			modify: func(c *Config) {
				c.TlsCertFilePath = "/certs/tls.crt"
				c.TlsKeyFilePath = "/certs/tls.key"
			},
		},
		{
			name: "bark tls cert without key",
			modify: func(c *Config) {
				c.BarkTlsCertFilePath = "/certs/bark.crt"
			},
			wantErr: "barkTlsCertFilePath and barkTlsKeyFilePath must both be set",
		},
		{
			name: "bark tls key without cert",
			modify: func(c *Config) {
				c.BarkTlsKeyFilePath = "/certs/bark.key"
			},
			wantErr: "barkTlsCertFilePath and barkTlsKeyFilePath must both be set",
		},
		{
			// The shared pair does not complete a half-set Bark pair.
			name: "bark tls cert without key beside a shared pair",
			modify: func(c *Config) {
				c.TlsCertFilePath = "/certs/tls.crt"
				c.TlsKeyFilePath = "/certs/tls.key"
				c.BarkTlsCertFilePath = "/certs/bark.crt"
			},
			wantErr: "barkTlsCertFilePath and barkTlsKeyFilePath must both be set",
		},
		{
			name: "bark tls cert and key together",
			modify: func(c *Config) {
				c.BarkTlsCertFilePath = "/certs/bark.crt"
				c.BarkTlsKeyFilePath = "/certs/bark.key"
			},
		},
		{
			name:    "negative mempool capacity",
			modify:  func(c *Config) { setMempoolSetting(c, "capacity", -1) },
			wantErr: "invalid plugins.mempool.config.capacity",
		},
		{
			name:    "eviction watermark out of range",
			modify:  func(c *Config) { setMempoolSetting(c, "evictionWatermark", 1.5) },
			wantErr: "invalid plugins.mempool.config.evictionWatermark",
		},
		{
			name:    "rejection watermark out of range",
			modify:  func(c *Config) { setMempoolSetting(c, "rejectionWatermark", 1.5) },
			wantErr: "invalid plugins.mempool.config.rejectionWatermark",
		},
		{
			name: "non-positive mempool revalidation delta cap",
			modify: func(c *Config) {
				setMempoolSetting(c, "revalidationDeltaCap", 0)
			},
			wantErr: "invalid plugins.mempool.config.revalidationDeltaCap",
		},
		{
			name: "mempool fee-density selection",
			modify: func(c *Config) {
				setMempoolSetting(c, "selection", MempoolSelectionFeeDensity)
			},
		},
		{
			name:    "unknown mempool selection",
			modify:  func(c *Config) { setMempoolSetting(c, "selection", "feedensity") },
			wantErr: "invalid plugins.mempool.config.selection",
		},
		{
			// Every ordered comparison with NaN is false, so a plain
			// out-of-range check would let NaN through (e.g. from
			// --eviction-watermark NaN, which strconv parses).
			name:    "NaN eviction watermark",
			modify:  func(c *Config) { setMempoolSetting(c, "evictionWatermark", math.NaN()) },
			wantErr: "invalid plugins.mempool.config.evictionWatermark",
		},
		{
			name:    "NaN rejection watermark",
			modify:  func(c *Config) { setMempoolSetting(c, "rejectionWatermark", math.NaN()) },
			wantErr: "invalid plugins.mempool.config.rejectionWatermark",
		},
		{
			name: "eviction above rejection",
			modify: func(c *Config) {
				setMempoolSetting(c, "evictionWatermark", 0.95)
				setMempoolSetting(c, "rejectionWatermark", 0.90)
			},
			wantErr: "must be less than rejectionWatermark",
		},
		{
			name:    "block producer missing key paths",
			modify:  func(c *Config) { c.BlockProducer = true },
			wantErr: "missing required key paths",
		},
		{
			name: "block producer with all key paths",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESKey = "/keys/kes.skey"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
			},
		},
		{
			name: "block producer with KES agent socket instead of local key",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
			},
		},
		{
			name: "block producer with local and agent KES keys",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESKey = "/keys/kes.skey"
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
			},
			wantErr: "cannot set both shelleyKesKey and shelleyKesAgentSocket",
		},
		{
			name: "block producer with remote KES agent",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
			},
		},
		{
			name: "remote KES agent in serve-key mode",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentMode = "serve-key"
			},
			wantErr: "supports only shelleyKesAgentMode",
		},
		{
			name: "remote KES agent with a local socket",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
			},
			wantErr: "cannot set shelleyKesAgentAddress together with",
		},
		{
			name: "remote KES agent without a port",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentAddress = "kes-agent.example"
			},
			wantErr: "must be host:port",
		},
		{
			name: "plaintext without a remote KES agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESKey = "/keys/kes.skey"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
				c.ShelleyKESAgentPlaintext = true
			},
			wantErr: "shelleyKesAgentPlaintext requires shelleyKesAgentAddress",
		},
		{
			name: "profile without a remote KES agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESKey = "/keys/kes.skey"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
				c.ShelleyKESAgentProfile = "pool-a"
			},
			wantErr: "shelleyKesAgentProfile requires shelleyKesAgentAddress",
		},
		{
			name: "client certificate without a remote KES agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESKey = "/keys/kes.skey"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
				c.ShelleyKESAgentClientCertFile = "/keys/client.crt"
			},
			wantErr: "shelleyKesAgentClientCertFile requires shelleyKesAgentAddress",
		},
		{
			name: "client key without a remote KES agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
				c.ShelleyKESAgentClientKeyFile = "/keys/client.key"
			},
			wantErr: "shelleyKesAgentClientKeyFile requires shelleyKesAgentAddress",
		},
		{
			name: "server pin without a remote KES agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "/keys/vrf.skey"
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
				c.ShelleyOperationalCertificate = "/keys/node.cert"
				c.ShelleyKESAgentServerSPKISHA256 = strings.Repeat("ab", 32)
			},
			wantErr: "shelleyKesAgentServerSpkiSha256 requires shelleyKesAgentAddress",
		},
		{
			name: "remote KES agent with an empty host",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentAddress = ":3443"
			},
			wantErr: "empty host",
		},
		{
			name: "remote KES agent with an out-of-range port",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentAddress = "kes-agent.example:70000"
			},
			wantErr: "is not in 1-65535",
		},
		{
			name: "remote KES agent with a non-numeric port",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentAddress = "kes-agent.example:https"
			},
			wantErr: "is not in 1-65535",
		},
		{
			name: "remote KES agent with a client certificate but no key",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentClientKeyFile = ""
			},
			wantErr: "must be set together",
		},
		{
			name: "remote KES agent without a client certificate",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentClientCertFile = ""
				c.ShelleyKESAgentClientKeyFile = ""
			},
		},
		{
			name: "remote KES agent without a server pin",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentServerSPKISHA256 = ""
			},
		},
		{
			name: "remote KES agent over plain TCP",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentServerSPKISHA256 = ""
				c.ShelleyKESAgentClientCertFile = ""
				c.ShelleyKESAgentClientKeyFile = ""
				c.ShelleyKESAgentPlaintext = true
			},
		},
		{
			name: "remote KES agent over plain TCP with a pin",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentClientCertFile = ""
				c.ShelleyKESAgentClientKeyFile = ""
				c.ShelleyKESAgentPlaintext = true
			},
			wantErr: "shelleyKesAgentPlaintext takes neither",
		},
		{
			name: "remote KES agent over plain TCP with a client certificate",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentServerSPKISHA256 = ""
				c.ShelleyKESAgentPlaintext = true
			},
			wantErr: "shelleyKesAgentPlaintext takes neither",
		},
		{
			name: "remote KES agent with a short server pin",
			modify: func(c *Config) {
				setRemoteKESAgent(c)
				c.ShelleyKESAgentServerSPKISHA256 = "abcd"
			},
			wantErr: "shelleyKesAgentServerSpkiSha256 must be 64 hex characters",
		},
		{
			name:    "invalid KES agent mode",
			modify:  func(c *Config) { c.ShelleyKESAgentMode = "signing" },
			wantErr: "invalid shelleyKesAgentMode",
		},
		{
			name: "negative KES agent sign timeout",
			modify: func(c *Config) {
				c.ShelleyKESAgentSignTimeout = -time.Second
			},
			wantErr: "shelleyKesAgentSignTimeout",
		},
		{
			name: "explicit KES agent sign timeout",
			modify: func(c *Config) {
				c.ShelleyKESAgentSignTimeout = 300 * time.Millisecond
			},
		},
		{
			name: "KES agent sign timeout defaults at zero",
			modify: func(c *Config) {
				c.ShelleyKESAgentSignTimeout = 0
			},
		},
		{
			name: "KES agent sign timeout at slot boundary",
			modify: func(c *Config) {
				c.ShelleyKESAgentSignTimeout = time.Second
			},
			wantErr: "shelleyKesAgentSignTimeout",
		},
		{
			name: "KES agent sign timeout above slot boundary",
			modify: func(c *Config) {
				c.ShelleyKESAgentSignTimeout = time.Second + time.Nanosecond
			},
			wantErr: "shelleyKesAgentSignTimeout",
		},
		{
			name: "key watch disabled at zero",
			modify: func(c *Config) {
				c.ShelleyKeyWatchInterval = 0
			},
		},
		{
			name: "key watch interval of ten seconds",
			modify: func(c *Config) {
				c.ShelleyKeyWatchInterval = 10 * time.Second
			},
		},
		{
			name: "key watch interval below a second",
			modify: func(c *Config) {
				c.ShelleyKeyWatchInterval = 500 * time.Millisecond
			},
			wantErr: "shelleyKeyWatchInterval",
		},
		{
			name: "negative key watch interval",
			modify: func(c *Config) {
				c.ShelleyKeyWatchInterval = -time.Second
			},
			wantErr: "shelleyKeyWatchInterval",
		},
		{
			name: "no network and no magic",
			modify: func(c *Config) {
				c.Network = ""
				c.NetworkMagic = 0
			},
			wantErr: "network or networkMagic must be set",
		},
		{
			name: "network magic without network name",
			modify: func(c *Config) {
				c.Network = ""
				c.NetworkMagic = 2
			},
		},
		{
			name: "full pot rewards reject standard network by name",
			modify: func(c *Config) {
				c.FullPotRewardsEnabled = true
			},
			wantErr: "fullPotRewardsEnabled is not permitted on standard network \"preview\"",
		},
		{
			name: "full pot rewards reject standard network by magic",
			modify: func(c *Config) {
				c.Network = "private-preview-mirror"
				c.NetworkMagic = 2
				c.FullPotRewardsEnabled = true
			},
			wantErr: "fullPotRewardsEnabled is not permitted on standard network \"preview\"",
		},
		{
			name: "full pot rewards allow standard network with unsafe opt-in",
			modify: func(c *Config) {
				c.FullPotRewardsEnabled = true
				c.UnsafeFullPotRewardsOnStandardNetworks = true
			},
		},
		{
			name: "full pot rewards allow custom network",
			modify: func(c *Config) {
				c.Network = "private-net"
				c.NetworkMagic = 9_999
				c.FullPotRewardsEnabled = true
			},
		},
		{
			name: "full pot rewards allow devnet",
			modify: func(c *Config) {
				c.Network = "devnet"
				c.NetworkMagic = 42
				c.FullPotRewardsEnabled = true
			},
		},
		{
			name:    "network name with traversal characters",
			modify:  func(c *Config) { c.Network = "../mainnet" },
			wantErr: "invalid network name",
		},
		{
			name:    "unparseable shutdown timeout",
			modify:  func(c *Config) { c.ShutdownTimeout = "thirty" },
			wantErr: "invalid shutdownTimeout",
		},
		{
			name:    "negative shutdown timeout",
			modify:  func(c *Config) { c.ShutdownTimeout = "-5s" },
			wantErr: "invalid shutdownTimeout \"-5s\": must be positive",
		},
		{
			name:    "unparseable ledger catchup timeout",
			modify:  func(c *Config) { c.LedgerCatchupTimeout = "1 hour" },
			wantErr: "invalid ledgerCatchupTimeout",
		},
		{
			name: "unparseable local state query view lifetime",
			modify: func(c *Config) {
				c.LocalStateQueryViewMaxLifetime = "a while"
			},
			wantErr: "invalid localStateQueryViewMaxLifetime",
		},
		{
			name: "non-positive local state query view lifetime",
			modify: func(c *Config) {
				c.LocalStateQueryViewMaxLifetime = "0s"
			},
			wantErr: "invalid localStateQueryViewMaxLifetime \"0s\": must be positive",
		},
		{
			name:    "unparseable chainsync stall timeout",
			modify:  func(c *Config) { c.Chainsync.StallTimeout = "soon" },
			wantErr: "invalid chainsync.stallTimeout",
		},
		{
			name: "negative mithril idle timeout allowed",
			modify: func(c *Config) {
				c.Mithril.DownloadIdleTimeout = "-1s"
			},
		},
		{
			name: "unparseable mithril idle timeout",
			modify: func(c *Config) {
				c.Mithril.DownloadIdleTimeout = "later"
			},
			wantErr: "invalid mithril.downloadIdleTimeout",
		},
		{
			name: "negative mithril server retention",
			modify: func(c *Config) {
				c.Mithril.Server.KeepSnapshots = -1
			},
			wantErr: "invalid mithril.server.keepSnapshots",
		},
		{
			name: "negative mithril download limit",
			modify: func(c *Config) {
				c.Mithril.DownloadMaxBytes = -1
			},
			wantErr: "invalid mithril.downloadMaxBytes",
		},
		{
			name: "positive mithril download limit",
			modify: func(c *Config) {
				c.Mithril.DownloadMaxBytes = 1 << 30
			},
		},
		{
			name:    "invalid chainsync strategy",
			modify:  func(c *Config) { c.Chainsync.Strategy = "fastest" },
			wantErr: "invalid chainsync.strategy",
		},
		{
			name:   "chainsync strategy round_robin alias",
			modify: func(c *Config) { c.Chainsync.Strategy = "round_robin" },
		},
		{
			name:    "negative chainsync max clients",
			modify:  func(c *Config) { c.Chainsync.MaxClients = -1 },
			wantErr: "invalid chainsync.maxClients",
		},
		{
			name: "negative genesis corroboration peers",
			modify: func(c *Config) {
				c.GenesisBootstrap.CorroborationPeers = -1
			},
			wantErr: "invalid genesisBootstrap.corroborationPeers",
		},
		{
			name: "zero genesis corroboration peers allowed",
			modify: func(c *Config) {
				c.GenesisBootstrap.CorroborationPeers = 0
			},
		},
		{
			name:    "invalid mithril backend",
			modify:  func(c *Config) { c.Mithril.Backend = "v3" },
			wantErr: `must be empty or "v2"`,
		},
		{
			name:   "empty mithril backend",
			modify: func(c *Config) { c.Mithril.Backend = "" },
		},
		{
			name: "history expiry in api storage mode",
			modify: func(c *Config) {
				c.StorageMode = "api"
				c.HistoryExpiry.Enabled = true
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			tt.modify(cfg)
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestValidateMithrilServer covers the settings only `dingo mithril serve`
// uses, so they are validated in that effective mode.
func TestValidateMithrilServer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr string
	}{
		{
			name: "mithril server port above range",
			modify: func(c *Config) {
				c.Mithril.Server.Port = 70000
			},
			wantErr: "invalid mithril.server.port",
		},
		{
			name: "mithril server public HTTP base URL",
			modify: func(c *Config) {
				c.Mithril.Server.PublicBaseURL = "http://snapshots.example.org"
			},
		},
		{
			name: "enabled mithril aggregator needs an epoch",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.Epoch = 0
			},
			wantErr: "invalid mithril.server.aggregator.epoch",
		},
		{
			name: "enabled mithril aggregator needs positive k and m",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.K = 0
			},
			wantErr: "mithril.server.aggregator.k and",
		},
		{
			name: "enabled mithril aggregator needs positive m",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.M = 0
			},
			wantErr: "mithril.server.aggregator.k and",
		},
		{
			name: "enabled mithril aggregator k above m",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.K = 41
			},
			wantErr: "k must not exceed m",
		},
		{
			name: "mithril server privileged port",
			modify: func(c *Config) {
				c.Mithril.Server.Port = 443
			},
			wantErr: "invalid mithril.server.port",
		},
		{
			name: "enabled mithril aggregator phiF above one",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.PhiF = 1.5
			},
			wantErr: "invalid mithril.server.aggregator.phiF",
		},
		{
			name: "enabled mithril aggregator closeStakeFraction negative",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.CloseStakeFraction = -0.5
			},
			wantErr: "invalid mithril.server.aggregator.closeStakeFraction",
		},
		{
			name: "enabled mithril aggregator closeStakeFraction above one",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.CloseStakeFraction = 1.5
			},
			wantErr: "invalid mithril.server.aggregator.closeStakeFraction",
		},
		{
			name: "enabled mithril aggregator closeStakeFraction NaN",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.CloseStakeFraction = math.NaN()
			},
			wantErr: "invalid mithril.server.aggregator.closeStakeFraction",
		},
		{
			name: "enabled mithril aggregator needs a genesis key",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.GenesisSigningKeyFile = ""
			},
			wantErr: "mithril.server.aggregator.genesisSigningKeyFile",
		},
		{
			name: "enabled mithril aggregator needs a stake distribution",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.StakeDistributionFile = ""
			},
			wantErr: "mithril.server.aggregator.stakeDistributionFile",
		},
		{
			name: "enabled mithril aggregator permits anonymous requests",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.Aggregator.OperatorTokenFile = ""
				c.BindAddr = "127.0.0.1"
			},
		},
		{
			name: "public mithril aggregator permits plaintext HTTP",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
			},
		},
		{
			name: "enabled mithril aggregator fully configured",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.BindAddr = "127.0.0.1"
			},
		},
		{
			name: "public mithril aggregator with tls",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator = validMithrilAggregator()
				c.Mithril.Server.TLSEnabled = true
				c.TlsCertFilePath = "server.crt"
				c.TlsKeyFilePath = "server.key"
			},
		},
		{
			name: "disabled mithril aggregator is not validated",
			modify: func(c *Config) {
				c.Mithril.Server.Aggregator.PhiF = 7
			},
		},
		{
			name: "mithril server retention and port in range",
			modify: func(c *Config) {
				c.Mithril.Server.KeepSnapshots = 3
				c.Mithril.Server.Port = 8081
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			tt.modify(cfg)
			err := cfg.validate(RunModeMithrilServe, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestValidateMithrilServerSettingsOnlyForMithrilServe guards the other
// commands sharing a configuration file: a server port this process may not
// bind, or an aggregator that is unusable as configured, must not stop a
// command that never starts the Mithril server.
func TestValidateMithrilServerSettingsOnlyForMithrilServe(t *testing.T) {
	t.Parallel()
	for _, mode := range []RunMode{
		RunModeServe, RunModeSync, RunModeMithril, RunModeDatabase,
	} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Mithril.Server.Port = 443
			cfg.Mithril.Server.PublicBaseURL = "http://snapshots.example.org"
			cfg.Mithril.Server.Aggregator = validMithrilAggregator()
			cfg.Mithril.Server.Aggregator.K = 41
			assert.NoError(t, cfg.validate(mode, minUnprivilegedPort))
		})
	}
}

func TestValidatePledgeLeverage(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		l       uint
		wantErr string
	}{
		{name: "disabled ignores out-of-range value", enabled: false, l: 0},
		{name: "enabled at minimum", enabled: true, l: 1},
		{name: "enabled within range", enabled: true, l: 100},
		{name: "enabled at maximum", enabled: true, l: 10_000},
		{
			name:    "enabled below minimum",
			enabled: true,
			l:       0,
			wantErr: "pledgeLeverage",
		},
		{
			name:    "enabled above maximum",
			enabled: true,
			l:       10_001,
			wantErr: "pledgeLeverage",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.PledgeLeverageEnabled = tt.enabled
			cfg.PledgeLeverage = tt.l
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestValidateMidnightEnabled pins the contradiction check: the Midnight
// The composition layer owns storage-tier compatibility so it can report all
// incompatible consumers together. Parsing and field validation must leave
// that decision to Node.New.
func TestValidateMidnightEnabled(t *testing.T) {
	tests := []struct {
		name        string
		enabled     bool
		storageMode string
	}{
		{
			name:        "disabled with core mode",
			enabled:     false,
			storageMode: storageModeCore,
		},
		{
			name:        "disabled with api mode",
			enabled:     false,
			storageMode: storageModeAPI,
		},
		{
			name:        "enabled with api mode",
			enabled:     true,
			storageMode: storageModeAPI,
		},
		{
			name:        "enabled with core mode",
			enabled:     true,
			storageMode: storageModeCore,
		},
		{
			name:        "enabled with unset storage mode",
			enabled:     true,
			storageMode: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Midnight.Enabled = tt.enabled
			cfg.StorageMode = tt.storageMode
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			assert.NoError(t, err)
		})
	}
}

// TestValidateMidnightEnabledAllowedInDevMode keeps the configuration-layer
// contract consistent when dev mode later selects the API tier.
func TestValidateMidnightEnabledAllowedInDevMode(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeDev
	cfg.StorageMode = storageModeCore
	cfg.Midnight.Enabled = true
	assert.NoError(t, cfg.validate(RunModeServe, minUnprivilegedPort))
	assert.NoError(t, cfg.validate(RunModeDev, minUnprivilegedPort))
}

func TestValidateMidnightServerPolicy(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Config)
		wantErr   string
	}{
		{
			name: "disabled server ignores configured port",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.Port = maxPort + 1
			},
		},
		{
			name: "disabled server ignores listener collision",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.Host = c.BindAddr
				c.Midnight.Port = c.RelayPort
			},
		},
		{
			name: "disabled server ignores remote plaintext host",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.Host = "0.0.0.0"
			},
		},
		{
			name: "enabled server tier check belongs to composition",
			configure: func(c *Config) {
				c.Midnight.ServerEnabled = true
			},
		},
		{
			name: "enabled server requires a port",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Port = 0
			},
			wantErr: "midnight.port must be set",
		},
		{
			name: "enabled server allowed in dev mode",
			configure: func(c *Config) {
				c.RunMode = RunModeDev
				c.Midnight.ServerEnabled = true
			},
		},
		{
			name: "auth token asset name requires policy id",
			configure: func(c *Config) {
				c.Midnight.AuthTokenAssetName = "61757468"
			},
			wantErr: "midnight.authTokenPolicyId and midnight.authTokenAssetName must be set together",
		},
		{
			name: "auth token policy id requires asset name",
			configure: func(c *Config) {
				c.Midnight.AuthTokenPolicyID = strings.Repeat("cc", 28)
			},
			wantErr: "midnight.authTokenPolicyId and midnight.authTokenAssetName must be set together",
		},
		{
			name: "auth token policy id and asset name together",
			configure: func(c *Config) {
				c.Midnight.AuthTokenPolicyID = strings.Repeat("cc", 28)
				c.Midnight.AuthTokenAssetName = "61757468"
			},
		},
		{
			name: "reflection requires server",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ReflectionEnabled = true
			},
			wantErr: "midnight.reflectionEnabled requires midnight.serverEnabled",
		},
		{
			name: "loopback ipv4 plaintext",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "127.0.0.1"
			},
		},
		{
			name: "loopback ipv6 plaintext",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "::1"
			},
		},
		{
			name: "localhost plaintext",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "localhost"
			},
		},
		{
			name: "remote plaintext allowed",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "192.0.2.1"
			},
		},
		{
			name: "wildcard ipv4 plaintext allowed",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "0.0.0.0"
			},
		},
		{
			name: "wildcard ipv6 plaintext allowed",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "::"
			},
		},
		{
			name: "unspecified plaintext allowed",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = ""
			},
		},
		{
			name: "remote tls",
			configure: func(c *Config) {
				c.StorageMode = storageModeAPI
				c.Midnight.ServerEnabled = true
				c.Midnight.Host = "192.0.2.1"
				c.TlsCertFilePath = "/tls/server.crt"
				c.TlsKeyFilePath = "/tls/server.key"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			tt.configure(cfg)
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestValidateDelegatorInactivity pins the CIP-0163 range check: the
// inactivity window is only validated when the gate is enabled, and must
// fall in [1, 10000] when it is.
func TestValidateDelegatorInactivity(t *testing.T) {
	tests := []struct {
		name       string
		enabled    bool
		inactivity uint64
		wantErr    string
	}{
		{
			name:       "disabled ignores out-of-range value",
			enabled:    false,
			inactivity: 10_001,
		},
		{name: "enabled at minimum", enabled: true, inactivity: 1},
		{name: "enabled within range", enabled: true, inactivity: 90},
		{name: "enabled at maximum", enabled: true, inactivity: 10_000},
		{
			name:       "enabled below minimum",
			enabled:    true,
			inactivity: 0,
			wantErr:    "delegatorInactivity",
		},
		{
			name:       "enabled above maximum",
			enabled:    true,
			inactivity: 10_001,
			wantErr:    "delegatorInactivity",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.DelegatorInactivityEnabled = tt.enabled
			cfg.DelegatorInactivity = tt.inactivity
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestValidateDatabaseLifecycleSnapshotCloudDestination guards a config
// that reaches Manager.Start with a malformed SnapshotCloudDestination:
// without this check, the only place a bad URI ever surfaced was a
// logged-and-swallowed failure inside handleEpochTransitionEvent, up to a
// full epoch after the node had already started running with it.
func TestValidateDatabaseLifecycleSnapshotCloudDestination(t *testing.T) {
	tests := []struct {
		name    string
		dest    string
		backup  string
		wantErr string
	}{
		{name: "empty is fine, no cloud mirroring configured", dest: ""},
		{
			name:    "well-formed s3 URI",
			dest:    "s3://bucket/prefix",
			wantErr: unsupportedCloudSchemeTestError("s3"),
		},
		{
			name:    "well-formed gcs URI",
			dest:    "gcs://bucket/prefix",
			wantErr: unsupportedCloudSchemeTestError("gcs"),
		},
		{
			name:   "external s3 provider is usable in every build",
			dest:   "s3://bucket/prefix",
			backup: "s3",
		},
		{
			name:   "custom external provider scheme",
			dest:   "backup://bucket/prefix",
			backup: "backup",
		},
		{
			name:   "development provider registers under its executable's name",
			dest:   "myplugin://bucket/prefix",
			backup: "file:///opt/plugins/dingo-plugin-myplugin",
		},
		{
			name:    "development provider does not claim another scheme",
			dest:    "other://bucket/prefix",
			backup:  "file:///opt/plugins/dingo-plugin-myplugin",
			wantErr: "snapshotCloudDestination",
		},
		{
			name:    "typoed scheme",
			dest:    "s33://bucket/prefix",
			wantErr: "snapshotCloudDestination",
		},
		{
			name:    "credentialed typoed scheme",
			dest:    "s33://user:secret@bucket/prefix?token=private#fragment",
			wantErr: "snapshotCloudDestination",
		},
		{
			name:    "missing scheme separator",
			dest:    "s3bucket/prefix",
			wantErr: "snapshotCloudDestination",
		},
		{
			name:    "scheme with no host",
			dest:    "s3://",
			wantErr: "snapshotCloudDestination",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotCloudDestination = tt.dest
			cfg.Plugins.Storage.Backup.Provider = tt.backup
			if tt.dest != "" {
				cfg.DatabaseLifecycle.SnapshotTrustKeyFile =
					"snapshot-trust.key"
			}
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			for _, secret := range []string{"user", "secret", "private", "fragment"} {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func TestValidateDatabaseLifecycleCloudDestinationRequiresTrustKey(
	t *testing.T,
) {
	cfg := validTestConfig()
	cfg.DatabaseLifecycle.SnapshotCloudDestination = "s3://bucket/prefix"

	err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
	require.ErrorContains(t, err, "snapshotTrustKeyFile is required")
}

func TestValidateDatabaseLifecycleSnapshotMaxCommitPause(t *testing.T) {
	cfg := validTestConfig()
	cfg.DatabaseLifecycle.SnapshotMaxCommitPause = -time.Second
	err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "snapshotMaxCommitPause")

	cfg = validTestConfig()
	cfg.DatabaseLifecycle.SnapshotMaxCommitPause = time.Minute
	assert.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

// An interrupted live restore swap leaves the old database at
// <databasePath>.pre-restore and no databasePath, and recovery rolls back only
// while databasePath is absent. Validation runs before recovery, so it must
// not create a snapshotDir inside databasePath while that backup exists.
func TestValidateSnapshotDirInsideDatabasePathWaitsForSwapRecovery(
	t *testing.T,
) {
	t.Parallel()

	for name, interrupted := range map[string]bool{
		"no interrupted swap creates the directory":   false,
		"interrupted swap leaves databasePath absent": true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			dbPath := filepath.Join(root, "db")
			if interrupted {
				require.NoError(t, os.Mkdir(dbPath+".pre-restore", 0o700))
			}
			cfg := validTestConfig()
			cfg.DatabasePath = dbPath
			cfg.DatabaseLifecycle.SnapshotEnabled = true
			cfg.DatabaseLifecycle.SnapshotDir = filepath.Join(dbPath, "snapshots")
			require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))

			_, err := os.Lstat(dbPath)
			if interrupted {
				require.True(t, os.IsNotExist(err), "validation recreated databasePath")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateDatabaseLifecycleSnapshotDirWritability guards against a raw
// filesystem permission error surfacing deep inside a snapshot attempt
// instead of a clean, actionable one at startup -- the failure mode for a
// --db-snapshot-dir bind-mounted from a host directory the Docker image's
// non-root user doesn't own (see dingo.yaml.example's snapshotDir entry).
func TestValidateDatabaseLifecycleSnapshotDirWritability(t *testing.T) {
	t.Run(
		"existing snapshot directory is restricted to the current user",
		func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("Windows does not expose Unix permission bits")
			}
			dir := filepath.Join(t.TempDir(), "snapshots")
			require.NoError(t, os.Mkdir(dir, 0o755))
			require.NoError(t, os.Chmod(dir, 0o755))

			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotEnabled = true
			cfg.DatabaseLifecycle.SnapshotDir = dir
			require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))

			info, err := os.Stat(dir)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
		},
	)

	t.Run(
		"writable directory passes and is created if missing",
		func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "nested", "snapshots")
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotEnabled = true
			cfg.DatabaseLifecycle.SnapshotDir = dir
			require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
			info, err := os.Stat(dir)
			require.NoError(t, err)
			require.True(t, info.IsDir())
		},
	)

	t.Run(
		"unwritable directory fails with an actionable error",
		func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip(
					"root can write anywhere regardless of mode -- skip when running as root",
				)
			}
			parent := t.TempDir()
			dir := filepath.Join(parent, "readonly")
			require.NoError(t, os.Mkdir(dir, 0o555))
			if runtime.GOOS == "windows" {
				testutil.MakeDirectoryUnwritable(t, dir)
			} else {
				t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
			}
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotEnabled = true
			cfg.DatabaseLifecycle.SnapshotDir = dir
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "snapshotDir")
			// Asserted on every platform: the hint is a static string in
			// validate.go's snapshotDir wrap, so if the error is produced at
			// all it carries the hint, and that hint is the actionable half of
			// the message.
			assert.Contains(t, err.Error(), "1000:1000")
		},
	)

	t.Run(
		"disabled snapshots skip the writability check when bark is also disabled",
		func(t *testing.T) {
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotEnabled = false
			cfg.BarkPort = 0
			cfg.DatabaseLifecycle.SnapshotDir = filepath.Join(
				t.TempDir(), "never-created",
			)
			require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
		},
	)

	// TestValidateDatabaseLifecycleSnapshotDirWritability/bark-enabled
	// guards against a real gap: snapshotDir also backs Bark's
	// DatabaseService CreateSnapshot/Restore RPCs whenever bark is
	// enabled (barkPort > 0) with a snapshotDir configured -- regardless
	// of whether automatic epoch-boundary snapshots (snapshotEnabled) are
	// on. Checking only snapshotEnabled left that combination (Bark
	// snapshots without automatic ones) completely unvalidated.
	t.Run(
		"unwritable directory fails even with automatic snapshots disabled, when bark is enabled",
		func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip(
					"root can write anywhere regardless of mode -- skip when running as root",
				)
			}
			parent := t.TempDir()
			dir := filepath.Join(parent, "readonly")
			require.NoError(t, os.Mkdir(dir, 0o555))
			if runtime.GOOS == "windows" {
				testutil.MakeDirectoryUnwritable(t, dir)
			} else {
				t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
			}
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotEnabled = false
			cfg.DatabaseLifecycle.SnapshotDir = dir
			cfg.BarkPort = 8091
			cfg.BarkClientCAFilePath = "/certs/ca.crt"
			cfg.BarkOperatorCertificateFingerprints = []string{
				strings.Repeat("00", 32),
			}
			cfg.TlsCertFilePath = "/certs/tls.crt"
			cfg.TlsKeyFilePath = "/certs/tls.key"
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "snapshotDir")
			if runtime.GOOS != "windows" {
				assert.Contains(t, err.Error(), "1000:1000")
			}
		},
	)
}

func TestValidateBarkLifecyclePort(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.BarkLifecycleEnabled = true
	cfg.BarkPort = 8091
	require.NoError(t, cfg.validate(RunModeServe, minUnprivilegedPort))
	cfg.BarkPort = 0
	require.ErrorContains(
		t,
		cfg.validate(RunModeServe, minUnprivilegedPort),
		"barkPort must be non-zero",
	)
}

func TestValidateDatabaseLifecycleSnapshotCloudDestinationPrefix(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prefix  string
		wantErr bool
	}{
		{name: "empty", prefix: ""},
		{name: "safe segment", prefix: "node-a"},
		{name: "parent", prefix: "..", wantErr: true},
		{name: "current directory", prefix: ".", wantErr: true},
		{name: "forward slash", prefix: "nodes/a", wantErr: true},
		{name: "backslash", prefix: `nodes\a`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.DatabaseLifecycle.SnapshotCloudDestinationPrefix = tt.prefix
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr {
				require.ErrorContains(
					t,
					err,
					"snapshotCloudDestinationPrefix",
				)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestValidatePrivilegedPortAllowedWhenBindable covers a process that
// may bind any port (root, Windows, or CAP_NET_BIND_SERVICE):
// minBindable is 0, so a sub-1024 port passes.
func TestValidatePrivilegedPortAllowedWhenBindable(t *testing.T) {
	cfg := validTestConfig()
	cfg.StorageMode = storageModeAPI
	setPluginPort(&cfg.Plugins.API.Blockfrost, 443)
	assert.NoError(t, cfg.validate(cfg.RunMode, 0))
}

// TestValidateLoweredPrivilegedPortCutoff covers a Linux deployment
// with net.ipv4.ip_unprivileged_port_start lowered to a nonzero value:
// ports at or above the cutoff must pass while ports below it are
// still rejected.
func TestValidateLoweredPrivilegedPortCutoff(t *testing.T) {
	cfg := validTestConfig()
	cfg.StorageMode = storageModeAPI
	setPluginPort(&cfg.Plugins.API.Blockfrost, 80)
	assert.NoError(t, cfg.validate(cfg.RunMode, 80))
	setPluginPort(&cfg.Plugins.API.Blockfrost, 79)
	err := cfg.validate(cfg.RunMode, 80)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "privileged port")
}

// TestValidateUtilityModesRelaxListenerAndSource verifies that the
// one-shot sync and mithril invocations neither require the serving
// listener ports nor an ImmutableDB source, even though the configured
// runMode is the default serve. Their metrics/debug listeners accept an
// unset port, which disables them.
func TestValidateUtilityModesRelaxListenerAndSource(t *testing.T) {
	for _, mode := range []RunMode{RunModeSync, RunModeMithril} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := validTestConfig()
			cfg.RelayPort = 0
			cfg.PrivatePort = 0
			cfg.MetricsPort = 0
			cfg.DebugPort = 0
			cfg.ImmutableDbPath = ""
			assert.NoError(t, cfg.validate(mode, minUnprivilegedPort))
		})
	}
}

// TestValidateSyncModeIgnoresInactiveListenerCollision reproduces
// `dingo --metrics-port 8080 sync`: the metrics port matches the default
// mesh port, but sync starts no Mesh listener, so there is no real
// collision and validation must pass.
func TestValidateSyncModeIgnoresInactiveListenerCollision(t *testing.T) {
	cfg := validTestConfig()
	cfg.MetricsPort = APIPluginPort(cfg.Plugins.API.Mesh)
	cfg.RelayPort = 0
	cfg.PrivatePort = 0
	cfg.ImmutableDbPath = ""
	assert.NoError(t, cfg.validate(RunModeSync, minUnprivilegedPort))
}

// TestValidateSyncModeValidatesMetricsPort verifies that the Mithril sync
// operation still validates the metrics port it starts, even though it
// skips the serving and API listener ports.
func TestValidateSyncModeValidatesMetricsPort(t *testing.T) {
	cfg := validTestConfig()
	cfg.MetricsPort = 99999999
	err := cfg.validate(RunModeSync, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid metricsPort")
}

// TestValidateSyncModeValidatesHealthPort covers the probe listener the
// Mithril bootstrap now serves. The image's HEALTHCHECK runs against
// healthPort for the hours a bootstrap takes, so a bad value there has to be
// rejected before the sync starts rather than surfacing as a refused probe and
// a replaced container.
func TestValidateSyncModeValidatesHealthPort(t *testing.T) {
	cfg := validTestConfig()
	cfg.HealthPort = 99999999
	err := cfg.validate(RunModeSync, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid healthPort")
}

// TestValidateSyncModeRejectsHealthMetricsCollision covers the collision the
// bootstrap can now actually hit: the metrics and health listeners both bind
// bindAddr during a Mithril sync, so sharing a port fails at bind time and one
// of the two is lost silently.
func TestValidateSyncModeRejectsHealthMetricsCollision(t *testing.T) {
	cfg := validTestConfig()
	cfg.RelayPort = 0
	cfg.PrivatePort = 0
	cfg.ImmutableDbPath = ""
	cfg.MetricsPort = 12798
	cfg.HealthPort = 12798
	err := cfg.validate(RunModeSync, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "healthPort")
}

// TestValidateMithrilReadOnlyModeSkipsAuxPorts is a regression test for
// the read-only Mithril subcommands (`mithril list`, `mithril show`),
// which query the aggregator and start no listeners: a bad metrics or
// debug port must not block them.
func TestValidateMithrilReadOnlyModeSkipsAuxPorts(t *testing.T) {
	cfg := validTestConfig()
	cfg.MetricsPort = 99999999
	cfg.DebugPort = 99999999
	assert.NoError(t, cfg.validate(RunModeMithril, minUnprivilegedPort))
}

// TestValidateDevConfigViaServeChecksApiPorts covers `dingo serve` with
// a configured runMode of "dev": the effective mode is serve, but
// node.Run keys dev behavior off the configured mode and forces API
// storage, so the API listener ports bind and must still be validated.
func TestValidateDevConfigViaServeChecksApiPorts(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeDev
	cfg.StorageMode = storageModeCore
	setPluginPort(&cfg.Plugins.API.Utxorpc, 99999999)
	err := cfg.validate(RunModeServe, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid plugins.api.utxorpc.config.port")
}

// TestValidateLoadModeSkipsAllListenerPorts verifies that load, which
// starts no listeners, does not reject otherwise out-of-range listener
// ports: they never bind during an import.
func TestValidateLoadModeSkipsAllListenerPorts(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = RunModeLoad
	cfg.ImmutableDbPath = "/data/immutable"
	cfg.MetricsPort = 99999999
	setPluginPort(&cfg.Plugins.API.Utxorpc, 99999999)
	assert.NoError(t, cfg.validate(RunModeLoad, minUnprivilegedPort))
}

// TestValidateInvalidModeStillReportsListeners verifies that when the
// bare root falls back to an effective serve mode for an invalid
// configured runMode, the listener-port violations are reported
// alongside the invalid-runMode error rather than being suppressed.
func TestValidateInvalidModeStillReportsListeners(t *testing.T) {
	cfg := validTestConfig()
	cfg.RunMode = "batch"
	cfg.RelayPort = 0
	// cmd/dingo passes RunModeServe as the effective mode for an invalid
	// configured runMode at the bare root.
	err := cfg.validate(RunModeServe, minUnprivilegedPort)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid runMode")
	assert.Contains(t, err.Error(), "port (relay/NtN) must be set")
}

func TestValidateMinPoolMargin(t *testing.T) {
	tests := []struct {
		name    string
		v       uint
		wantErr string
	}{
		{name: "zero disabled", v: 0},
		{name: "within range", v: 150},
		{name: "at maximum", v: 10_000},
		{name: "above maximum", v: 10_001, wantErr: "minPoolMargin"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.MinPoolMargin = tt.v
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestValidateDMQ(t *testing.T) {
	t.Parallel()
	topologyDir := t.TempDir()
	topologyFile := filepath.Join(topologyDir, "dmq-topology.json")
	require.NoError(t, os.WriteFile(topologyFile, []byte("{}"), 0o600))
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:   "disabled ignores its other settings",
			mutate: func(c *Config) { c.DMQ.SocketPath = c.SocketPath },
		},
		{
			name: "enabled defaults",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.N2NPort = 0
			},
		},
		{
			name:   "enabled with a peer listener",
			mutate: func(c *Config) { c.DMQ.Enabled = true },
		},
		{
			name: "socket shared with the cardano socket",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.SocketPath = c.SocketPath
			},
			wantErr: "dmq.socketPath must differ from socketPath",
		},
		{
			name: "empty socket",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.SocketPath = ""
			},
			wantErr: "dmq.socketPath must be set",
		},
		{
			name: "empty topic",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.Topic = ""
			},
			wantErr: "dmq.topic must be set",
		},
		{
			name: "zero ttl",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.MessageTTL = 0
			},
			wantErr: "dmq.messageTtl must be positive",
		},
		{
			name: "zero mempool size",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.MaxMempoolSize = 0
			},
			wantErr: "dmq.maxMempoolSize must be positive",
		},
		{
			name: "zero max peers with the default min peers",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.MaxPeers = 0
			},
			wantErr: "dmq.minPeers must not exceed dmq.maxPeers",
		},
		{
			name: "no peers allowed",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.MinPeers = 0
				c.DMQ.MaxPeers = 0
			},
		},
		{
			name: "peer counts checked without a peer listener",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.N2NPort = 0
				c.DMQ.MinPeers = 11
			},
			wantErr: "dmq.minPeers must not exceed dmq.maxPeers",
		},
		{
			name: "topology file",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.TopologyFile = topologyFile
			},
		},
		{
			name: "missing topology file",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.TopologyFile = filepath.Join(topologyDir, "absent.json")
			},
			wantErr: "invalid dmq.topologyFile",
		},
		{
			name: "topology file is a directory",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.TopologyFile = topologyDir
			},
			wantErr: "not a regular file",
		},
		{
			name: "topology file with a parent directory component",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.TopologyFile = topologyDir + "/../dmq-topology.json"
			},
			wantErr: "path must not contain",
		},
		{
			name: "topology file ignored when disabled",
			mutate: func(c *Config) {
				c.DMQ.TopologyFile = filepath.Join(topologyDir, "absent.json")
			},
		},
		{
			name: "min peers above max peers",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.MinPeers = 11
			},
			wantErr: "dmq.minPeers must not exceed dmq.maxPeers",
		},
		{
			name: "n2n port above range",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.N2NPort = 70000
			},
			wantErr: "invalid dmq.n2nPort",
		},
		{
			name: "n2n port shared with the relay port",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.N2NPort = c.RelayPort
			},
			wantErr: "is assigned to both port (relay/NtN) and dmq.n2nPort",
		},
		{
			name: "ipv6 listener overlaps another listener on the same port",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.BindAddr = "::1"
				c.DMQ.ListenAddress = "127.0.0.1"
				c.DMQ.ListenIPv6Address = "::1"
				c.DMQ.N2NPort = c.RelayPort
			},
			wantErr: "is assigned to both port (relay/NtN) and dmq.n2nPort",
		},
		{
			name: "n2n port zero skips listener checks",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.N2NPort = 0
				c.DMQ.ListenAddress = "not-an-address"
			},
		},
		{
			name: "no listen address with an n2n port",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenAddress = ""
				c.DMQ.ListenIPv6Address = ""
			},
			wantErr: "dmq.listenAddress or dmq.listenIpv6Address must be set",
		},
		{
			name: "ipv6 only listener",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenAddress = ""
			},
		},
		{
			name: "ipv6 literal in the ipv4 address",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenAddress = "::1"
			},
			wantErr: "dmq.listenAddress \"::1\" must be an IPv4 address",
		},
		{
			name: "hostname in the ipv4 address",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenAddress = "localhost"
			},
			wantErr: "must be an IPv4 address",
		},
		{
			name: "ipv4 literal in the ipv6 address",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenIPv6Address = "127.0.0.1"
			},
			wantErr: "must be an IPv6 address",
		},
		{
			name: "ipv4-mapped literal in the ipv6 address",
			mutate: func(c *Config) {
				c.DMQ.Enabled = true
				c.DMQ.ListenIPv6Address = "::ffff:127.0.0.1"
			},
			wantErr: "must be an IPv6 address",
		},
		{
			name: "disabled ignores peer settings",
			mutate: func(c *Config) {
				c.DMQ.MaxPeers = 0
				c.DMQ.N2NPort = c.RelayPort
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := validTestConfig()
			cfg.SocketPath = "dingo.socket"
			cfg.DMQ = DefaultDMQConfig()
			cfg.DMQ.N2NPort = 4001
			tt.mutate(cfg)
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestValidateDMQN2NPortRangeReportedOnce(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.SocketPath = "dingo.socket"
	cfg.DMQ = DefaultDMQConfig()
	cfg.DMQ.Enabled = true
	cfg.DMQ.N2NPort = 70000
	err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
	require.Error(t, err)
	assert.Equal(t, 1, strings.Count(err.Error(), "invalid dmq.n2nPort"))
	assert.NotContains(t, err.Error(), "assigned to both dmq.n2nPort")
}

func TestValidateDMQBounds(t *testing.T) {
	t.Parallel()
	// The scaled limits below exceed a 32-bit uint, so those cases have no
	// representable input there and are skipped.
	maxTTL := uint64(math.MaxInt64 / int64(time.Second))
	maxMempool := uint64(math.MaxInt64 >> 20)
	tests := []struct {
		name    string
		wide    bool
		mutate  func(*Config)
		wantErr string
	}{
		{
			name: "socket equal to the cardano socket after cleaning",
			mutate: func(c *Config) {
				c.SocketPath = "dingo.socket"
				c.DMQ.SocketPath = "./run/../dingo.socket"
			},
			wantErr: "dmq.socketPath must differ from socketPath",
		},
		{
			name: "relative socket naming the absolute cardano socket",
			mutate: func(c *Config) {
				wd, err := os.Getwd()
				if err != nil {
					panic(err)
				}
				c.SocketPath = filepath.Join(wd, "dingo.socket")
				c.DMQ.SocketPath = "dingo.socket"
			},
			wantErr: "dmq.socketPath must differ from socketPath",
		},
		{
			name: "largest message ttl",
			wide: true,
			mutate: func(c *Config) {
				c.DMQ.MessageTTL = uint(maxTTL)
			},
		},
		{
			name: "message ttl overflowing a duration",
			wide: true,
			mutate: func(c *Config) {
				c.DMQ.MessageTTL = uint(maxTTL + 1)
			},
			wantErr: "dmq.messageTtl must be at most",
		},
		{
			name: "pool message interval turned off",
			mutate: func(c *Config) {
				c.DMQ.MinPoolMessageInterval = 0
			},
		},
		{
			name: "pool message interval overflowing a duration",
			wide: true,
			mutate: func(c *Config) {
				c.DMQ.MinPoolMessageInterval = uint(maxTTL + 1)
			},
			wantErr: "dmq.minPoolMessageInterval must be at most",
		},
		{
			name: "largest mempool size",
			wide: true,
			mutate: func(c *Config) {
				c.DMQ.MaxMempoolSize = uint(maxMempool)
			},
		},
		{
			name: "mempool size overflowing a byte count",
			wide: true,
			mutate: func(c *Config) {
				c.DMQ.MaxMempoolSize = uint(maxMempool + 1)
			},
			wantErr: "dmq.maxMempoolSize must be at most",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.wide && strconv.IntSize < 64 {
				t.Skip("uint is too narrow for this limit on this target")
			}
			cfg := validTestConfig()
			cfg.SocketPath = "dingo.socket"
			cfg.DMQ = DefaultDMQConfig()
			cfg.DMQ.Enabled = true
			tt.mutate(cfg)
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func validMithrilAggregator() MithrilAggregatorConfig {
	return MithrilAggregatorConfig{
		Enabled:               true,
		Epoch:                 10,
		K:                     5,
		M:                     40,
		PhiF:                  0.5,
		GenesisSigningKeyFile: "genesis.skey",
		StakeDistributionFile: "stake.json",
		OperatorTokenFile:     "operator.token",
	}
}

func TestValidateRejectsEmptyDatabasePathForSQLite(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.DatabasePath = ""
	err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
	require.ErrorContains(t, err, "databasePath must be set")
	cfg.Plugins.Storage.Metadata.Provider = "postgres"
	assert.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

func TestDMQExplicitZeroMagic(t *testing.T) {
	// Not t.Parallel: the configuration pipeline resets process-global config.
	for _, source := range []string{"yaml", "env", "flag"} {
		t.Run(source, func(t *testing.T) {
			t.Setenv("DINGO_DMQ_NETWORK_MAGIC", "")
			require.NoError(t, os.Unsetenv("DINGO_DMQ_NETWORK_MAGIC"))
			body := "dmq:\n  enabled: true\n"
			var flags []string
			switch source {
			case "yaml":
				body += "  networkMagic: 0\n"
			case "env":
				t.Setenv("DINGO_DMQ_NETWORK_MAGIC", "0")
			case "flag":
				flags = []string{"--dmq-network-magic=0"}
			}
			cfg, err := loadConfigThroughPipeline(t, body, flags)
			require.NoError(t, err)
			require.True(t, cfg.DMQ.networkMagicSet)
			require.Zero(t, cfg.DMQ.NetworkMagic)
		})
	}
}

func TestValidateDMQRejectsUnknownTopic(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.DMQ = DefaultDMQConfig()
	cfg.DMQ.Enabled = true
	cfg.DMQ.Topic = "typo"
	require.ErrorContains(
		t,
		cfg.validate(cfg.RunMode, minUnprivilegedPort),
		"dmq.topic must be mithril",
	)
}

func TestValidateRejectsNegativeBarkArchiveLookupRates(t *testing.T) {
	t.Parallel()

	cfg := validTestConfig()
	cfg.BarkArchiveLookupsPerSecond = -1
	require.ErrorContains(
		t,
		cfg.validate(RunModeServe, minUnprivilegedPort),
		"invalid barkArchiveLookupsPerSecond -1",
	)

	cfg = validTestConfig()
	cfg.BarkArchiveCallerLookupsPerSecond = -1
	require.ErrorContains(
		t,
		cfg.validate(RunModeServe, minUnprivilegedPort),
		"invalid barkArchiveCallerLookupsPerSecond -1",
	)

	cfg = validTestConfig()
	cfg.BarkMaxRequestBytes = -1
	require.ErrorContains(
		t,
		cfg.validate(RunModeServe, minUnprivilegedPort),
		"invalid barkMaxRequestBytes -1",
	)

	cfg = validTestConfig()
	require.NoError(t, cfg.validate(RunModeServe, minUnprivilegedPort))
}

// setRemoteKESAgent configures a block producer that signs through a remote
// KES agent.
func setRemoteKESAgent(c *Config) {
	c.BlockProducer = true
	c.ShelleyVRFKey = "/keys/vrf.skey"
	c.ShelleyOperationalCertificate = "/keys/node.cert"
	c.ShelleyKESAgentAddress = "kes-agent.example:3443"
	c.ShelleyKESAgentClientCertFile = "/keys/kes-client.crt"
	c.ShelleyKESAgentClientKeyFile = "/keys/kes-client.key"
	c.ShelleyKESAgentServerSPKISHA256 = strings.Repeat("ab", 32)
}

// An API-mode node builds its IndexerDB from every block since genesis, which
// a Mithril snapshot restore with history expiry never keeps, so the
// combination is refused before any restore begins.
func TestValidateRefusesMithrilSnapshotRestoreInAPIMode(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    string
		mithril bool
		expiry  bool
		wantErr bool
	}{
		{"api, mithril and expiry", storageModeAPI, true, true, true},
		{"api, mithril only", storageModeAPI, true, false, false},
		{"api, expiry only", storageModeAPI, false, true, false},
		{"core, mithril and expiry", storageModeCore, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.StorageMode = tc.mode
			cfg.Mithril.Enabled = tc.mithril
			cfg.HistoryExpiry.Enabled = tc.expiry
			err := cfg.validate(RunModeServe, minUnprivilegedPort)
			if !tc.wantErr {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), "historyExpiry")
		})
	}
}

func TestValidateRefusesOneShotMithrilSyncWithExpiredAPIHistory(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.StorageMode = storageModeAPI
	cfg.Mithril.Enabled = false
	cfg.HistoryExpiry.Enabled = true
	require.ErrorContains(
		t, cfg.validate(RunModeSync, minUnprivilegedPort), "historyExpiry",
	)
}

func TestValidateMithrilSigner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := func(name string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte("key"), 0o600))
		return path
	}
	kesKey := file("kes.skey")
	kesKeyAlias := filepath.Join(dir, "kes-alias.skey")
	require.NoError(t, os.Symlink(kesKey, kesKeyAlias))
	opCert := file("op.cert")
	coldVKey := file("cold.vkey")
	enabled := func(c *Config) {
		c.Mithril.Signer = MithrilSignerConfig{
			Enabled:         true,
			KESKey:          kesKey,
			OperationalCert: opCert,
			ColdVKey:        coldVKey,
			STMKey:          filepath.Join(dir, "stm.key"),
		}
	}
	tests := []struct {
		name    string
		modify  func(c *Config)
		wantErr string
	}{
		{name: "enabled and complete", modify: func(*Config) {}},
		{
			name: "disabled ignores missing settings",
			modify: func(c *Config) {
				c.Mithril.Signer = MithrilSignerConfig{}
			},
		},
		{
			name: "missing settings",
			modify: func(c *Config) {
				c.Mithril.Signer.KESKey = ""
				c.Mithril.Signer.STMKey = ""
			},
			wantErr: "missing required settings: [kesKey stmKey]",
		},
		{
			name: "stm key inside the database path",
			modify: func(c *Config) {
				c.DatabasePath = dir
			},
			wantErr: "mithril.signer.stmKey must not be inside databasePath",
		},
		{
			name: "kes key inside the database path",
			modify: func(c *Config) {
				c.DatabasePath = filepath.Dir(dir)
			},
			wantErr: "mithril.signer.kesKey must not be inside databasePath",
		},
		{
			name: "key files beside the database path",
			modify: func(c *Config) {
				c.DatabasePath = filepath.Join(dir, "db")
			},
		},
		{
			name: "key file does not exist",
			modify: func(c *Config) {
				c.Mithril.Signer.ColdVKey = filepath.Join(dir, "absent")
			},
			wantErr: "invalid mithril.signer.coldVkey",
		},
		{
			name: "https endpoint",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "https://aggregator.example/aggregator"
			},
		},
		{
			name: "endpoint rejects userinfo",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "https://user:pass@aggregator.example"
			},
			wantErr: "must not include userinfo, query, or fragment",
		},
		{
			name: "endpoint rejects query and fragment",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "https://aggregator.example?token=x#section"
			},
			wantErr: "must not include userinfo, query, or fragment",
		},
		{
			name: "endpoint without host",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "https:///aggregator"
			},
			wantErr: "mithril.signer.aggregatorEndpoint: must be a URL with a host",
		},
		{
			name: "endpoint is not a URL",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "aggregator.example"
			},
			wantErr: "mithril.signer.aggregatorEndpoint",
		},
		{
			name: "plain http endpoint",
			modify: func(c *Config) {
				c.Mithril.Signer.AggregatorEndpoint = "http://aggregator.example"
			},
			wantErr: "must use https",
		},
		{
			name: "plain http endpoint with insecure http allowed",
			modify: func(c *Config) {
				c.Mithril.AllowInsecureHTTP = true
				c.Mithril.Signer.AggregatorEndpoint = "http://aggregator.example"
			},
		},
		{
			name: "block producer sharing the key files",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
				c.ShelleyKESKey = kesKey
				c.ShelleyOperationalCertificate = dir + "/./op.cert"
			},
		},
		{
			name: "block producer sharing a symlinked KES key",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
				c.ShelleyKESKey = kesKey
				c.ShelleyOperationalCertificate = opCert
				c.Mithril.Signer.KESKey = kesKeyAlias
			},
		},
		{
			name: "block producer with a different KES key",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
				c.ShelleyKESKey = "/other/kes.skey"
				c.ShelleyOperationalCertificate = opCert
			},
			wantErr: "mithril.signer.kesKey",
		},
		{
			name: "block producer with a different operational certificate",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
				c.ShelleyKESKey = kesKey
				c.ShelleyOperationalCertificate = "/other/op.cert"
			},
			wantErr: "mithril.signer.operationalCert",
		},
		{
			name: "different key files without a block producer",
			modify: func(c *Config) {
				c.ShelleyKESKey = "/other/kes.skey"
			},
		},
		{
			name: "key path is a directory",
			modify: func(c *Config) {
				c.Mithril.Signer.ColdVKey = dir
			},
			wantErr: "invalid mithril.signer.coldVkey",
		},
		{
			name: "bootstrap aggregator used by the signer must use https",
			modify: func(c *Config) {
				c.Mithril.AggregatorURL = "http://aggregator.example"
			},
			wantErr: "invalid mithril.aggregatorUrl: must use https",
		},
		{
			name: "bootstrap aggregator used by the signer rejects a query",
			modify: func(c *Config) {
				c.Mithril.AggregatorURL = "https://aggregator.example?x=1"
			},
			wantErr: "invalid mithril.aggregatorUrl: must not include",
		},
		{
			name: "signer endpoint takes precedence over bootstrap aggregator",
			modify: func(c *Config) {
				c.Mithril.AggregatorURL = "http://aggregator.example"
				c.Mithril.Signer.AggregatorEndpoint = "https://aggregator.example"
			},
		},
		{
			name: "block producer pools include the signer's pool",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.BlockProducerPools = []BlockProducerPool{
					{
						ShelleyVRFKey:                 "vrf1.skey",
						ShelleyKESKey:                 "/other/kes.skey",
						ShelleyOperationalCertificate: "/other/op.cert",
					},
					{
						ShelleyVRFKey:                 "vrf2.skey",
						ShelleyKESKey:                 kesKey,
						ShelleyOperationalCertificate: opCert,
					},
				}
			},
		},
		{
			name: "block producer pools without the signer's pool",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.BlockProducerPools = []BlockProducerPool{{
					ShelleyVRFKey:                 "vrf1.skey",
					ShelleyKESKey:                 "/other/kes.skey",
					ShelleyOperationalCertificate: "/other/op.cert",
				}}
			},
			wantErr: "one block producer pool",
		},
		{
			name: "signer key and certificate from two different pools",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.BlockProducerPools = []BlockProducerPool{
					{
						ShelleyVRFKey:                 "vrf1.skey",
						ShelleyKESKey:                 kesKey,
						ShelleyOperationalCertificate: "/other/op.cert",
					},
					{
						ShelleyVRFKey:                 "vrf2.skey",
						ShelleyKESKey:                 "/other/kes.skey",
						ShelleyOperationalCertificate: opCert,
					},
				}
			},
			wantErr: "one block producer pool",
		},
		{
			name: "block producer keeps its KES key in a local agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
				c.ShelleyKESAgentSocket = "/run/kes-agent.sock"
				c.ShelleyOperationalCertificate = opCert
			},
			wantErr: "one block producer pool",
		},
		{
			name: "block producer signs through a remote agent",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.BlockProducerPools = []BlockProducerPool{{
					ShelleyVRFKey:                 "vrf1.skey",
					ShelleyKESAgentAddress:        "agent.example:3000",
					ShelleyOperationalCertificate: opCert,
				}}
			},
			wantErr: "one block producer pool",
		},
		{
			name: "pool missing its paths is left to producer validation",
			modify: func(c *Config) {
				c.BlockProducer = true
				c.ShelleyVRFKey = "vrf.skey"
			},
			wantErr: "missing required key paths",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := validTestConfig()
			enabled(cfg)
			tt.modify(cfg)
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestSameFilePathResolvesRelativePaths(t *testing.T) {
	t.Parallel()
	cwd, err := os.Getwd()
	require.NoError(t, err)
	require.True(t, sameFilePath("validate.go", filepath.Join(cwd, "validate.go")))
}

// Only a serving node runs the signer, so a one-shot command sharing the
// configuration does not fail on signer settings it never loads.
func TestValidateMithrilSignerOnlyWhenServing(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	cfg.Mithril.Signer = MithrilSignerConfig{Enabled: true}
	require.ErrorContains(
		t,
		cfg.validate(RunModeServe, minUnprivilegedPort),
		"mithril.signer enabled but missing required settings",
	)
	cfg = validTestConfig()
	cfg.Mithril.Signer = MithrilSignerConfig{Enabled: true}
	err := cfg.validate(RunModeMithril, minUnprivilegedPort)
	if err != nil {
		assert.NotContains(t, err.Error(), "mithril.signer")
	}
}

func TestValidateAcceptsMithrilAggregatorCloseStakeFraction(t *testing.T) {
	t.Parallel()
	for _, fraction := range []float64{0, 0.5, 1} {
		cfg := validTestConfig()
		cfg.Mithril.Server.Aggregator = validMithrilAggregator()
		cfg.Mithril.Server.Aggregator.CloseStakeFraction = fraction
		assert.NoError(t,
			cfg.validate(RunModeMithrilServe, minUnprivilegedPort),
			"fraction %v", fraction)
	}
}

func TestPathInsideResolvesMissingFileBelowSymlinkedDirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	require.NoError(t, os.Mkdir(realDir, 0o750))
	linkDir := filepath.Join(root, "link")
	require.NoError(t, os.Symlink(realDir, linkDir))
	missing := filepath.Join(linkDir, "not-created-yet.key")

	assert.True(t, pathInside(missing, realDir))
	assert.True(t, sameFilePath(missing, filepath.Join(realDir, "not-created-yet.key")))
	assert.False(t, pathInside(missing, filepath.Join(root, "elsewhere")))
}

func TestValidateTxSubmissionMaxPerSecond(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		rate    *int
		wantErr bool
	}{
		{name: "unset", rate: nil},
		{name: "zero disables the limiter", rate: new(0)},
		{name: "positive", rate: new(250)},
		{name: "negative", rate: new(-1), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := validTestConfig()
			cfg.TxSubmissionMaxPerSecond = tc.rate
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tc.wantErr {
				assert.ErrorContains(t, err, "invalid txSubmissionMaxPerSecond")
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestTxSubmissionMaxPerSecondUnsetTakesTheDefault(t *testing.T) {
	t.Parallel()

	unset := &Config{}
	unset.ApplyDefaults()
	require.NotNil(t, unset.TxSubmissionMaxPerSecond)
	assert.Equal(
		t,
		DefaultTxSubmissionMaxPerSecond,
		*unset.TxSubmissionMaxPerSecond,
	)

	zero := &Config{TxSubmissionMaxPerSecond: new(0)}
	zero.ApplyDefaults()
	require.NotNil(t, zero.TxSubmissionMaxPerSecond)
	assert.Zero(t, *zero.TxSubmissionMaxPerSecond,
		"an explicit 0 must survive defaulting")
}
