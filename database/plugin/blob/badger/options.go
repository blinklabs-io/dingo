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

package badger

import (
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type BlobStoreBadgerOptionFunc func(*BlobStoreBadger)

// WithLogger specifies the logger object to use for logging messages
func WithLogger(logger *slog.Logger) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.logger = logger
	}
}

// WithPromRegistry specifies the prometheus registry to use for metrics
func WithPromRegistry(
	registry prometheus.Registerer,
) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.promRegistry = registry
	}
}

// WithDataDir specifies the data directory to use for storage
func WithDataDir(dataDir string) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.dataDir = dataDir
	}
}

// WithOnDiskFull sets fn to be called once when the store stops writing
// because its filesystem is nearly full. fn must not block.
func WithOnDiskFull(fn func(error)) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.onDiskFull = fn
	}
}

// WithSubdir selects the directory under the data directory that holds the
// badger files. The default is "blob"; a second store in the same data
// directory, such as the Leios store, names its own.
func WithSubdir(subdir string) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.subdir = subdir
	}
}

// WithBlockCacheSize specifies the block cache size
func WithBlockCacheSize(size uint64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.blockCacheSize = size
	}
}

// WithIndexCacheSize specifies the index cache size
func WithIndexCacheSize(size uint64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.indexCacheSize = size
	}
}

// WithGc specifies whether garbage collection is enabled
func WithGc(enabled bool) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.gcEnabled = enabled
	}
}

// WithGcInterval specifies how often background value-log GC runs. New
// rejects a negative interval; zero selects DefaultGCInterval.
func WithGcInterval(interval time.Duration) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.gcInterval = interval
	}
}

// WithGcDiscardRatio specifies the discard ratio passed to each value-log GC
// pass. New rejects values outside the open interval (0, 1).
func WithGcDiscardRatio(ratio float64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.gcDiscardRatio = ratio
	}
}

// WithValueLogFileSize specifies the value log file size in bytes
func WithValueLogFileSize(size int64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.valueLogFileSize = size
	}
}

// WithMemTableSize specifies the memtable size in bytes
func WithMemTableSize(size int64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.memTableSize = size
	}
}

// WithInMemoryMemTableSize specifies the memtable size in bytes of an
// in-memory store, which has no data directory. Zero keeps Badger's own
// default, which differs from the on-disk default set by WithMemTableSize.
func WithInMemoryMemTableSize(size int64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.inMemoryMemTableSize = size
	}
}

// WithValueThreshold specifies the value threshold for keeping values in LSM tree
func WithValueThreshold(threshold int64) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.valueThreshold = threshold
	}
}

// WithCompactBlockMetadata enables a compact binary metadata format for blocks.
func WithCompactBlockMetadata(enabled bool) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.compactBlockMetadata = enabled
	}
}

// WithCompressionEnabled controls ZSTD compression of SSTable blocks.
// Disabling compression allows block cache size 0 (pure mmap).
func WithCompressionEnabled(enabled bool) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.compressionEnabled = enabled
	}
}

// WithCompressionLevel sets the ZSTD compression level used when compression
// is enabled. Higher levels yield better compression ratios at the cost of
// throughput. Has no effect when compression is disabled.
func WithCompressionLevel(level int) BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.compressionLevel = level
	}
}

// WithDeferOpen defers opening Badger until Start() is called.
// This allows a logger to be injected via SetLogger before Badger
// emits any startup logs.
func WithDeferOpen() BlobStoreBadgerOptionFunc {
	return func(b *BlobStoreBadger) {
		b.deferOpen = true
	}
}
