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

package badger

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
)

// Config contains Badger-specific configuration. Shared application settings
// such as the data directory and storage mode are supplied through
// Dependencies.
type Config struct {
	// DataDir overrides the application-wide database path for this provider.
	// An empty value uses ProviderDependencies.DataDir.
	DataDir          string  `yaml:"dataDir"`
	BlockCacheSize   *uint64 `yaml:"blockCacheSize"`
	IndexCacheSize   *uint64 `yaml:"indexCacheSize"`
	ValueLogFileSize uint64  `yaml:"valueLogFileSize"`
	// MemTableSize overrides the run-mode default. Zero selects the default.
	MemTableSize   uint64  `yaml:"memTableSize"`
	ValueThreshold *uint64 `yaml:"valueThreshold"`
	GC             *bool   `yaml:"gc"`
	// GCInterval is how often value-log GC runs, such as "5m". Zero uses
	// DefaultGCInterval.
	GCInterval time.Duration `yaml:"gcInterval"`
	// GCDiscardRatio is the discard ratio for each GC pass, in (0, 1). Nil
	// uses DefaultGCDiscardRatio.
	GCDiscardRatio   *float64 `yaml:"gcDiscardRatio"`
	Compression      *bool    `yaml:"compression"`
	CompressionLevel uint64   `yaml:"compressionLevel"`
}

func defaultConfig() Config {
	return Config{
		ValueLogFileSize: DefaultValueLogFileSize,
		CompressionLevel: DefaultCompressionLevel,
	}
}

func resolvedMemTableSize(
	configured uint64,
	deps blob.ProviderDependencies,
) uint64 {
	if configured != 0 {
		return configured
	}
	if deps.StorageMode == "core" && deps.RunMode == "sync" {
		// The bulk-import memtable alone would exceed a small Go memory
		// limit, so when one is set it is capped at the larger of a
		// sixteenth of the limit and 8 MiB.
		// #nosec G115 -- the result is between zero and the default.
		return uint64(badgermem.MemTableSize(DefaultCoreSyncMemTableSize))
	}
	return DefaultMemTableSize
}

// RegisterProvider registers the Badger blob provider with host.
func RegisterProvider(host *hostplugin.Host) error {
	return hostplugin.Register(
		host,
		hostplugin.Descriptor{
			Capability:   hostplugin.CapabilityStorageBlob,
			Name:         "badger",
			Description:  "BadgerDB local key-value store",
			DurableClose: true,
		},
		defaultConfig,
		func(_ context.Context, cfg Config, deps blob.ProviderDependencies) (*BlobStoreBadger, hostplugin.Instance, error) {
			dataDir := deps.DataDir
			if cfg.DataDir != "" {
				dataDir = cfg.DataDir
			}
			blockCacheSize := uint64(DefaultCoreBlockCacheSize)
			indexCacheSize := uint64(DefaultCoreIndexCacheSize)
			compression := DefaultCoreCompressionEnabled
			if deps.StorageMode == "api" {
				blockCacheSize = DefaultAPIBlockCacheSize
				indexCacheSize = DefaultAPIIndexCacheSize
				compression = DefaultAPICompressionEnabled
			}
			if cfg.BlockCacheSize != nil {
				blockCacheSize = *cfg.BlockCacheSize
			}
			if cfg.IndexCacheSize != nil {
				indexCacheSize = *cfg.IndexCacheSize
			}
			if cfg.Compression != nil {
				compression = *cfg.Compression
			}
			valueThreshold := uint64(DefaultValueThreshold)
			if deps.RunMode == "sync" {
				valueThreshold = DefaultSyncValueThreshold
			}
			if deps.StorageMode == "core" && deps.RunMode == "leios" {
				valueThreshold = DefaultCoreLeiosValueThreshold
			}
			if cfg.ValueThreshold != nil {
				valueThreshold = *cfg.ValueThreshold
			}
			// Bulk import runs (load, and the Mithril sync that feeds the
			// same bulk path) keep value-log GC off regardless of config.
			bulkImport := deps.RunMode == "load" || deps.RunMode == "sync"
			gcEnabled := !bulkImport
			if cfg.GC != nil && !bulkImport {
				gcEnabled = *cfg.GC
			}
			if cfg.GCInterval != 0 && cfg.GCInterval < time.Second {
				return nil, nil, errors.New(
					"gcInterval must be at least one second",
				)
			}
			gcDiscardRatio := DefaultGCDiscardRatio
			if cfg.GCDiscardRatio != nil {
				gcDiscardRatio = *cfg.GCDiscardRatio
			}
			memTableSize := resolvedMemTableSize(cfg.MemTableSize, deps)
			store, err := New(
				WithDataDir(dataDir),
				WithLogger(deps.Logger),
				WithPromRegistry(deps.PromRegistry),
				WithBlockCacheSize(blockCacheSize),
				WithIndexCacheSize(indexCacheSize),
				// #nosec G115 -- values are capped to the destination maximum.
				WithValueLogFileSize(
					int64(min(cfg.ValueLogFileSize, uint64(math.MaxInt64))),
				),
				// #nosec G115 -- values are capped to the destination maximum.
				WithMemTableSize(
					int64(min(memTableSize, uint64(math.MaxInt64))),
				),
				// #nosec G115 -- values are capped to the destination maximum.
				WithInMemoryMemTableSize(
					int64(min(cfg.MemTableSize, uint64(math.MaxInt64))),
				),
				// #nosec G115 -- values are capped to the destination maximum.
				WithValueThreshold(
					int64(min(valueThreshold, uint64(math.MaxInt64))),
				),
				WithCompactBlockMetadata(
					useCompactBlockMetadata(deps.RunMode, deps.StorageMode),
				),
				WithGc(gcEnabled),
				WithGcInterval(cfg.GCInterval),
				WithGcDiscardRatio(gcDiscardRatio),
				WithCompressionEnabled(compression),
				// #nosec G115 -- value is capped to the destination maximum.
				WithCompressionLevel(
					int(min(cfg.CompressionLevel, uint64(math.MaxInt))),
				),
				WithOnDiskFull(deps.OnDiskFull),
				WithDeferOpen(),
			)
			if err != nil {
				return nil, nil, err
			}
			lifecycle := hostplugin.Lifecycle{
				StartFunc: func(context.Context) error { return store.Start() },
				StopFunc:  store.CloseContext,
			}
			return store, lifecycle, nil
		},
	)
}
