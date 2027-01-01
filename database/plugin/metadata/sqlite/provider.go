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

package sqlite

import (
	"context"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
)

// ProviderName is the plugin selector used to register SQLite metadata.
const ProviderName = "sqlite"

// Config contains SQLite-specific configuration.
type Config struct {
	// DataDir overrides the application-wide database path for this provider.
	// An empty value uses ProviderDependencies.DataDir.
	DataDir string `yaml:"dataDir"`
	// VacuumIntervalSeconds enables periodic space reclaim when positive. Zero
	// disables it because the first run needs a full VACUUM, which holds the
	// write pool and SQLite's database-wide writer lock for the whole rewrite.
	VacuumIntervalSeconds uint64 `yaml:"vacuumIntervalSeconds"`
	// MaxConnections is the connection pool size. Zero selects the node's
	// database worker count, or one read connection for a file-backed partial
	// IndexerDB profile store.
	MaxConnections int `yaml:"maxConnections"`
	// WriteCacheSizeMb is the write connection's page cache in MiB. Zero
	// selects 128 in core storage mode and for a partial IndexerDB profile
	// store. In API storage mode it selects a sixteenth of the memory
	// available to the process, from 256 to 2048.
	WriteCacheSizeMb uint64 `yaml:"writeCacheSizeMb"`
	// ReadCacheSizeMb is each read connection's page cache in MiB. Zero
	// selects 32.
	ReadCacheSizeMb uint64 `yaml:"readCacheSizeMb"`
	// MmapSizeMb is the memory map size in MiB for every connection. Zero
	// selects 1024 in API storage mode and 256 in core storage mode and for a
	// partial IndexerDB profile store.
	MmapSizeMb uint64 `yaml:"mmapSizeMb"`
}

// DefaultMaxConnections is the default SQLite connection pool size.
const DefaultMaxConnections = 5

// ResolveDataDir returns the directory containing the SQLite database file,
// preferring cfg.DataDir over fallbackDataDir.
func ResolveDataDir(cfg Config, fallbackDataDir string) string {
	if cfg.DataDir != "" {
		return cfg.DataDir
	}
	return fallbackDataDir
}

// RegisterProvider registers the SQLite metadata provider with host.
func RegisterProvider(host *hostplugin.Host) error {
	return hostplugin.Register(
		host,
		hostplugin.Descriptor{
			Capability:   hostplugin.CapabilityStorageMetadata,
			Name:         ProviderName,
			Description:  "SQLite relational database",
			DurableClose: true,
		},
		func() Config { return Config{} },
		func(ctx context.Context, cfg Config, deps metadata.ProviderDependencies) (*sqlstore.Store, hostplugin.Instance, error) {
			// The host supplies a profile-specific data directory.
			profile := metadata.IndexerProfile(ctx)
			//nolint:contextcheck // the disk-size probe runs on the store's metrics goroutine, not under the plugin start ctx
			store, err := newProfileSQLStore(cfg, deps, profile)
			if err != nil {
				return nil, nil, err
			}
			lifecycle := hostplugin.Lifecycle{
				StartFunc: store.Start,
				StopFunc: func(ctx context.Context) error {
					return store.CloseContext(ctx)
				},
			}
			return store, lifecycle, nil
		},
	)
}
