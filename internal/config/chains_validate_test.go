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
	"os"
	"path/filepath"
	"testing"

	blobstore "github.com/blinklabs-io/dingo/database/plugin/blob"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func namedResourceConfig(name string, cfg *Config) NamedChainConfig {
	return NamedChainConfig{Name: name, Config: cfg}
}

func remoteBlobConfig(
	databasePath, provider string,
	providerConfig map[string]any,
) *Config {
	return &Config{
		DatabasePath: databasePath,
		Plugins: PluginsConfig{Storage: StoragePluginsConfig{
			Blob: hostplugin.Selection{
				Provider: provider,
				Config:   providerConfig,
			},
		}},
	}
}

func TestValidateChainProcessSettings(t *testing.T) {
	t.Parallel()
	process := &Config{
		RunMode:                   RunModeServe,
		Logging:                   DefaultLoggingConfig(),
		MetricsBindAddr:           "127.0.0.1",
		MetricsPort:               12798,
		DebugBindAddr:             "127.0.0.1",
		DebugPort:                 6060,
		DebugMutexProfileFraction: 5,
		DebugBlockProfileRate:     100,
	}
	matching := cloneConfig(process)
	require.NoError(t, ValidateChainProcessSettings(
		process,
		[]NamedChainConfig{namedResourceConfig("first", matching)},
	))

	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr string
	}{
		{
			name: "metrics listener",
			modify: func(cfg *Config) {
				cfg.MetricsPort++
			},
			wantErr: "metrics listener",
		},
		{
			name: "debug listener",
			modify: func(cfg *Config) {
				cfg.DebugBindAddr = "127.0.0.2"
			},
			wantErr: "debug listener",
		},
		{
			name: "profiling rates",
			modify: func(cfg *Config) {
				cfg.DebugBlockProfileRate++
			},
			wantErr: "profiling rates",
		},
		{
			name: "telemetry",
			modify: func(cfg *Config) {
				cfg.TracingSampleRatio = 0.5
			},
			wantErr: "telemetry configuration",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			chain := cloneConfig(process)
			test.modify(chain)
			err := ValidateChainProcessSettings(
				process,
				[]NamedChainConfig{namedResourceConfig("first", chain)},
			)
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestValidateChainResourcesRejectsSharedDatabase(t *testing.T) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{DatabasePath: "/data/shared"}),
		namedResourceConfig("second", &Config{DatabasePath: "/data/shared"}),
	}, RunModeServe)
	require.ErrorContains(t, err, "overlapping paths")
	require.ErrorContains(t, err, "databasePath")
}

func TestValidateChainResourcesNormalizesPaths(t *testing.T) {
	t.Parallel()
	absolute, err := filepath.Abs("shared-chain-state")
	require.NoError(t, err)
	err = ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "shared-chain-state",
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: absolute,
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "databasePath")
}

func TestValidateChainResourcesRejectsNestedPaths(t *testing.T) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{DatabasePath: "/data/first"}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second",
			SocketPath:   "/data/first/run/dingo.socket",
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "overlapping paths")
	require.ErrorContains(t, err, "databasePath")
	require.ErrorContains(t, err, "socketPath")
}

func TestValidateChainResourcesRejectsSymlinkAliases(t *testing.T) {
	realPath := filepath.Join(t.TempDir(), "node-state")
	require.NoError(t, os.Mkdir(realPath, 0o700))
	aliasPath := filepath.Join(t.TempDir(), "state-alias")
	require.NoError(t, os.Symlink(realPath, aliasPath))

	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{DatabasePath: realPath}),
		namedResourceConfig("second", &Config{DatabasePath: aliasPath}),
	}, RunModeServe)
	require.ErrorContains(t, err, "overlapping paths")
}

func TestValidateChainResourcesRejectsSharedEnabledAuxiliaryPath(
	t *testing.T,
) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "/data/first",
			DMQ: DMQConfig{
				Enabled: true, SocketPath: "/run/dingo/dmq.socket",
			},
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second",
			DMQ: DMQConfig{
				Enabled: true, SocketPath: "/run/dingo/dmq.socket",
			},
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "dmq.socketPath")
}

func TestValidateChainResourcesAllowsOneChainDualStackDMQ(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		DatabasePath: "/data/first",
		DMQ: DMQConfig{
			Enabled:           true,
			N2NPort:           4001,
			ListenAddress:     "0.0.0.0",
			ListenIPv6Address: "::",
		},
	}
	require.NoError(t, ValidateChainResources(
		[]NamedChainConfig{namedResourceConfig("first", cfg)},
		RunModeServe,
	))
}

func TestValidateChainResourcesRejectsSharedStorageOverride(t *testing.T) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "/data/first",
			Plugins: PluginsConfig{Storage: StoragePluginsConfig{
				Blob: hostplugin.Selection{
					Provider: "badger",
					Config: map[string]any{
						"dataDir": "/data/shared-blob",
					},
				},
			}},
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second",
			Plugins: PluginsConfig{Storage: StoragePluginsConfig{
				Blob: hostplugin.Selection{
					Provider: "badger",
					Config: map[string]any{
						"dataDir": "/data/shared-blob",
					},
				},
			}},
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "plugins.storage.blob.config.dataDir")
}

func TestValidateChainResourcesRejectsSharedRemoteMetadataDestination(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name     string
		provider string
		first    map[string]any
		second   map[string]any
	}{
		{
			name:     "postgres fields",
			provider: "postgres",
			first: map[string]any{
				"host": "db.example", "port": 5432,
				"database": "cardano", "user": "first",
			},
			second: map[string]any{
				"host": "db.example", "port": 5432,
				"database": "cardano", "user": "second",
			},
		},
		{
			name:     "postgres URL DSN",
			provider: "postgres",
			first: map[string]any{
				"dsn": "postgres://first:secret@db.example:5432/cardano?sslmode=require",
			},
			second: map[string]any{
				"dsn": "postgres://second:different@db.example/cardano?sslmode=verify-full",
			},
		},
		{
			name:     "mysql DSN",
			provider: "mysql",
			first: map[string]any{
				"dsn": "first:secret@tcp(db.example:3306)/cardano?timeout=1s",
			},
			second: map[string]any{
				"dsn": "second:different@tcp(db.example:3306)/cardano?timeout=2s",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("first", &Config{
					DatabasePath: "/data/first",
					Plugins: PluginsConfig{Storage: StoragePluginsConfig{
						Metadata: hostplugin.Selection{
							Provider: test.provider,
							Config:   test.first,
						},
					}},
				}),
				namedResourceConfig("second", &Config{
					DatabasePath: "/data/second",
					Plugins: PluginsConfig{Storage: StoragePluginsConfig{
						Metadata: hostplugin.Selection{
							Provider: test.provider,
							Config:   test.second,
						},
					}},
				}),
			}, RunModeServe)
			require.ErrorContains(t, err, "metadata destination")
			require.NotContains(t, err.Error(), "secret")
			require.NotContains(t, err.Error(), "different")
		})
	}
}

func TestValidateChainResourcesRejectsOverlappingRemoteBlobDestination(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name     string
		provider string
		first    map[string]any
		second   map[string]any
	}{
		{
			name:     "same S3 destination",
			provider: "s3",
			first: map[string]any{
				"endpoint": "HTTPS://objects.example:443/?source=first",
				"bucket":   "cardano",
				"prefix":   "blocks/",
			},
			second: map[string]any{
				"endpoint": "https://objects.example",
				"bucket":   "cardano",
				"prefix":   "blocks/",
			},
		},
		{
			name:     "nested S3 prefix",
			provider: "s3",
			first: map[string]any{
				"endpoint": "https://objects.example",
				"bucket":   "cardano",
				"prefix":   "blocks/",
			},
			second: map[string]any{
				"endpoint": "https://objects.example",
				"bucket":   "cardano",
				"prefix":   "blocks/archive/",
			},
		},
		{
			name:     "same GCS destination",
			provider: "gcs",
			first:    map[string]any{"bucket": "cardano"},
			second:   map[string]any{"bucket": "cardano"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("first", remoteBlobConfig(
					t.TempDir(), test.provider, test.first,
				)),
				namedResourceConfig("second", remoteBlobConfig(
					t.TempDir(), test.provider, test.second,
				)),
			}, RunModeServe)
			require.ErrorContains(t, err, "blob destinations")
			require.ErrorContains(t, err, test.provider)
		})
	}
}

func TestValidateChainResourcesAllowsDistinctRemoteBlobDestination(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name     string
		provider string
		first    map[string]any
		second   map[string]any
	}{
		{
			name:     "S3 endpoint",
			provider: "s3",
			first: map[string]any{
				"endpoint": "https://objects-a.example",
				"bucket":   "cardano",
				"prefix":   "blocks/",
			},
			second: map[string]any{
				"endpoint": "https://objects-b.example",
				"bucket":   "cardano",
				"prefix":   "blocks/",
			},
		},
		{
			name:     "S3 bucket",
			provider: "s3",
			first:    map[string]any{"bucket": "cardano-a"},
			second:   map[string]any{"bucket": "cardano-b"},
		},
		{
			name:     "S3 prefix",
			provider: "s3",
			first: map[string]any{
				"bucket": "cardano", "prefix": "first/",
			},
			second: map[string]any{
				"bucket": "cardano", "prefix": "second/",
			},
		},
		{
			name:     "GCS bucket",
			provider: "gcs",
			first:    map[string]any{"bucket": "cardano-a"},
			second:   map[string]any{"bucket": "cardano-b"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("first", remoteBlobConfig(
					t.TempDir(), test.provider, test.first,
				)),
				namedResourceConfig("second", remoteBlobConfig(
					t.TempDir(), test.provider, test.second,
				)),
			}, RunModeServe))
		})
	}
}

func TestValidateChainResourcesRejectsSharedSnapshotCloudDestination(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name         string
		firstBase    string
		firstPrefix  string
		secondBase   string
		secondPrefix string
	}{
		{
			name:         "same inherited destination",
			firstBase:    "s3://snapshots/shared",
			firstPrefix:  "cardano",
			secondBase:   "s3://snapshots/shared",
			secondPrefix: "cardano",
		},
		{
			name:        "base includes effective prefix",
			firstBase:   "s3://snapshots/shared",
			firstPrefix: "cardano",
			secondBase:  "s3://snapshots/shared/cardano/",
		},
		{
			name:         "second destination nested in first",
			firstBase:    "s3://snapshots/shared",
			firstPrefix:  "cardano",
			secondBase:   "s3://snapshots/shared/cardano/nested",
			secondPrefix: "",
		},
		{
			name:         "first destination nested in second",
			firstBase:    "s3://snapshots/shared/cardano/nested",
			firstPrefix:  "",
			secondBase:   "s3://snapshots/shared",
			secondPrefix: "cardano",
		},
		{
			name:       "bucket root contains every destination",
			firstBase:  "gcs://snapshots",
			secondBase: "gcs://snapshots/other",
		},
		{
			name:         "ignored URI fields and normalized path",
			firstBase:    "s3://first:secret@snapshots/root//stage/..",
			firstPrefix:  "cardano",
			secondBase:   "s3://second:different@snapshots/root/%63ardano?region=west#copy",
			secondPrefix: "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := func(databasePath, base, prefix string) *Config {
				return &Config{
					DatabasePath: databasePath,
					DatabaseLifecycle: DatabaseLifecycleConfig{
						SnapshotEnabled:                true,
						SnapshotCloudDestination:       base,
						SnapshotCloudDestinationPrefix: prefix,
					},
				}
			}
			err := ValidateChainResources([]NamedChainConfig{
				namedResourceConfig(
					"first",
					config("/data/first", test.firstBase, test.firstPrefix),
				),
				namedResourceConfig(
					"second",
					config("/data/second", test.secondBase, test.secondPrefix),
				),
			}, RunModeServe)
			require.ErrorContains(t, err, "snapshot cloud destination")
			require.NotContains(t, err.Error(), "secret")
			require.NotContains(t, err.Error(), "different")
		})
	}
}

func TestValidateChainResourcesIgnoresSnapshotDestinationWithoutUpload(
	t *testing.T,
) {
	t.Parallel()
	config := func(databasePath string, enabled bool) *Config {
		return &Config{
			DatabasePath: databasePath,
			DatabaseLifecycle: DatabaseLifecycleConfig{
				SnapshotEnabled:          enabled,
				SnapshotCloudDestination: "s3://snapshots/shared",
			},
		}
	}
	require.NoError(t, ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", config("/data/first", true)),
		namedResourceConfig("second", config("/data/second", false)),
	}, RunModeServe))
}

func TestValidateChainResourcesAllowsDistinctSnapshotCloudDestination(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name         string
		firstBase    string
		firstPrefix  string
		secondBase   string
		secondPrefix string
	}{
		{
			name:         "prefix",
			firstBase:    "s3://snapshots/shared",
			firstPrefix:  "first",
			secondBase:   "s3://snapshots/shared",
			secondPrefix: "second",
		},
		{
			name:       "bucket",
			firstBase:  "s3://snapshots-a/shared",
			secondBase: "s3://snapshots-b/shared",
		},
		{
			name:       "scheme",
			firstBase:  "s3://snapshots/shared",
			secondBase: "gcs://snapshots/shared",
		},
		{
			name:       "path",
			firstBase:  "s3://snapshots/first",
			secondBase: "s3://snapshots/second",
		},
		{
			name:       "sibling sharing a string prefix",
			firstBase:  "s3://snapshots/first",
			secondBase: "s3://snapshots/first2",
		},
	}
	config := func(databasePath, base, prefix string) *Config {
		return &Config{
			DatabasePath: databasePath,
			DatabaseLifecycle: DatabaseLifecycleConfig{
				SnapshotEnabled:                true,
				SnapshotCloudDestination:       base,
				SnapshotCloudDestinationPrefix: prefix,
			},
		}
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateChainResources([]NamedChainConfig{
				namedResourceConfig(
					"first", config(
						"/data/first", test.firstBase, test.firstPrefix,
					),
				),
				namedResourceConfig(
					"second", config(
						"/data/second", test.secondBase, test.secondPrefix,
					),
				),
			}, RunModeServe))
		})
	}
}

func TestValidateChainResourcesRejectsSharedBarkSnapshotDir(t *testing.T) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "/data/first",
			BarkPort:     4001,
			DatabaseLifecycle: DatabaseLifecycleConfig{
				SnapshotDir: "/snapshots/shared",
			},
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second",
			BarkPort:     4002,
			DatabaseLifecycle: DatabaseLifecycleConfig{
				SnapshotDir: "/snapshots/shared",
			},
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "databaseLifecycle.snapshotDir")
}

func TestValidateChainResourcesUsesRemoteBlobNamespace(t *testing.T) {
	t.Parallel()
	const (
		firstNamespace  = "11111111111111111111111111111111"
		secondNamespace = "22222222222222222222222222222222"
	)
	for _, provider := range []string{"s3", "gcs"} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			firstDir := t.TempDir()
			secondDir := t.TempDir()
			plainDir := t.TempDir()
			require.NoError(t, blobstore.WriteNamespace(
				firstDir,
				firstNamespace,
			))
			require.NoError(t, blobstore.WriteNamespace(
				secondDir,
				firstNamespace,
			))
			providerConfig := map[string]any{"bucket": "cardano"}
			if provider == "s3" {
				providerConfig["prefix"] = "blocks"
			}
			first := remoteBlobConfig(firstDir, provider, providerConfig)
			second := remoteBlobConfig(secondDir, provider, providerConfig)
			err := ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("first", first),
				namedResourceConfig("second", second),
			}, RunModeServe)
			require.ErrorContains(t, err, "blob destinations")

			require.NoError(t, blobstore.WriteNamespace(
				secondDir,
				secondNamespace,
			))
			require.NoError(t, ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("first", first),
				namedResourceConfig("second", second),
			}, RunModeServe))
			require.NoError(t, ValidateChainResources([]NamedChainConfig{
				namedResourceConfig("plain", remoteBlobConfig(
					plainDir, provider, providerConfig,
				)),
				namedResourceConfig("namespaced", second),
			}, RunModeServe))
		})
	}
}

func TestValidateChainResourcesRejectsSameNetworkProducerIdentity(
	t *testing.T,
) {
	t.Parallel()
	producer := func(network, databasePath, vrfPath, certPath string) *Config {
		return &Config{
			Network:                       network,
			DatabasePath:                  databasePath,
			BlockProducer:                 true,
			ShelleyVRFKey:                 vrfPath,
			ShelleyOperationalCertificate: certPath,
		}
	}
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig(
			"first",
			producer("preview", "/data/first", "/keys/pool.vrf", "/keys/a.cert"),
		),
		namedResourceConfig(
			"second",
			producer("preview", "/data/second", "/keys/pool.vrf", "/keys/b.cert"),
		),
	}, RunModeServe)
	require.ErrorContains(t, err, "same block-producer identity")
	require.ErrorContains(t, err, "shelleyVrfKey")

	require.NoError(t, ValidateChainResources([]NamedChainConfig{
		namedResourceConfig(
			"first",
			producer("preview", "/data/first", "/keys/pool.vrf", "/keys/a.cert"),
		),
		namedResourceConfig(
			"second",
			producer("preprod", "/data/second", "/keys/pool.vrf", "/keys/b.cert"),
		),
	}, RunModeServe))

	first := producer("first-name", "/data/first", "/keys/pool.vrf", "/keys/a.cert")
	first.NetworkMagic = 2
	second := producer("second-name", "/data/second", "/keys/pool.vrf", "/keys/b.cert")
	second.NetworkMagic = 2
	err = ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", first),
		namedResourceConfig("second", second),
	}, RunModeServe)
	require.ErrorContains(t, err, "same block-producer identity")

	byName := producer("preview", "/data/first", "/keys/pool.vrf", "/keys/a.cert")
	byMagic := producer("", "/data/second", "/keys/pool.vrf", "/keys/b.cert")
	byMagic.NetworkMagic = 2
	err = ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", byName),
		namedResourceConfig("second", byMagic),
	}, RunModeServe)
	require.ErrorContains(t, err, "same block-producer identity")
}

func TestValidateChainResourcesIncludesConfiguredAPIsInCoreMode(t *testing.T) {
	t.Parallel()
	chain := func(databasePath string) *Config {
		return &Config{
			DatabasePath: databasePath,
			BindAddr:     "127.0.0.1",
			StorageMode:  storageModeCore,
			Plugins: PluginsConfig{API: APIPluginsConfig{
				Blockfrost: hostplugin.Selection{
					Provider: "builtin",
					Config: map[string]any{
						"host": "127.0.0.1", "port": 3100,
					},
				},
			}},
		}
	}
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", chain("/data/first")),
		namedResourceConfig("second", chain("/data/second")),
	}, RunModeServe)
	require.ErrorContains(t, err, "plugins.api.blockfrost.config.port")
}

func TestValidateChainResourcesRejectsOverlappingListeners(t *testing.T) {
	t.Parallel()
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "/data/first", BindAddr: "0.0.0.0", RelayPort: 3001,
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second", BindAddr: "127.0.0.1", RelayPort: 3001,
		}),
	}, RunModeServe)
	require.ErrorContains(t, err, "both bind port 3001")
	require.ErrorContains(t, err, "first")
	require.ErrorContains(t, err, "second")
}

func TestValidateChainResourcesAllowsSpecificAddresses(t *testing.T) {
	t.Parallel()
	require.NoError(t, ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath: "/data/first", BindAddr: "127.0.0.1", RelayPort: 3001,
		}),
		namedResourceConfig("second", &Config{
			DatabasePath: "/data/second", BindAddr: "127.0.0.2", RelayPort: 3001,
		}),
	}, RunModeServe))
}

func TestValidateChainResourcesUsesEffectiveUtxorpcHost(t *testing.T) {
	t.Parallel()
	utxorpc := func(host string) hostplugin.Selection {
		config := map[string]any{"port": 9090}
		if host != "default" {
			config["host"] = host
		}
		return hostplugin.Selection{Provider: "builtin", Config: config}
	}
	chain := func(databasePath, bindAddr, host string) *Config {
		return &Config{
			DatabasePath: databasePath,
			BindAddr:     bindAddr,
			Plugins: PluginsConfig{API: APIPluginsConfig{
				Utxorpc: utxorpc(host),
			}},
		}
	}
	err := ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", chain("/data/first", "127.0.0.2", "default")),
		namedResourceConfig("second", chain("/data/second", "127.0.0.3", "default")),
	}, RunModeServe)
	require.ErrorContains(t, err, "plugins.api.utxorpc.config.port")

	require.NoError(t, ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", chain("/data/first", "127.0.0.2", "127.0.0.2")),
		namedResourceConfig("second", chain("/data/second", "127.0.0.3", "127.0.0.3")),
	}, RunModeServe))
}

func TestValidateChainResourcesAllowsProcessOwnedListeners(t *testing.T) {
	t.Parallel()
	require.NoError(t, ValidateChainResources([]NamedChainConfig{
		namedResourceConfig("first", &Config{
			DatabasePath:    "/data/first",
			MetricsBindAddr: "127.0.0.1",
			MetricsPort:     12798,
			DebugBindAddr:   "127.0.0.1",
			DebugPort:       6060,
		}),
		namedResourceConfig("second", &Config{
			DatabasePath:    "/data/second",
			MetricsBindAddr: "127.0.0.1",
			MetricsPort:     12798,
			DebugBindAddr:   "127.0.0.1",
			DebugPort:       6060,
		}),
	}, RunModeServe))
}
