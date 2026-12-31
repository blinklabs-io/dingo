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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	badgerdb "github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestProviderDataDirPrecedence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		override bool
	}{
		{name: "database path shortcut"},
		{name: "provider override", override: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			injected := t.TempDir()
			want := injected
			config := map[string]any(nil)
			if tt.override {
				want = t.TempDir()
				config = map[string]any{"dataDir": want}
			}
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})

			store, err := plugin.Resolve[*BlobStoreBadger](
				context.Background(), host,
				plugin.CapabilityStorageBlob, "badger", config,
				blob.ProviderDependencies{DataDir: injected},
			)
			require.NoError(t, err)
			require.Equal(t, want, store.dataDir)
		})
	}
}

func TestResolvedMemTableSize(t *testing.T) {
	t.Parallel()

	require.Zero(t, defaultConfig().MemTableSize)
	require.EqualValues(t, 1<<30, DefaultCoreSyncMemTableSize)
	// A 32-bit build lowers both memtable defaults to 64 MiB.
	coreSync := uint64(DefaultCoreSyncMemTableSize)
	other := uint64(DefaultMemTableSize)
	if strconv.IntSize == 32 {
		coreSync, other = 64<<20, 64<<20
	}
	tests := []struct {
		name        string
		configured  uint64
		storageMode string
		runMode     string
		want        uint64
	}{
		{
			name:        "core sync",
			storageMode: "core",
			runMode:     "sync",
			want:        coreSync,
		},
		{
			name:        "core serve",
			storageMode: "core",
			runMode:     "serve",
			want:        other,
		},
		{
			name:        "api sync",
			storageMode: "api",
			runMode:     "sync",
			want:        other,
		},
		{
			name:        "explicit core sync override",
			configured:  DefaultMemTableSize,
			storageMode: "core",
			runMode:     "sync",
			want:        DefaultMemTableSize,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := resolvedMemTableSize(tt.configured, blob.ProviderDependencies{
				StorageMode: tt.storageMode,
				RunMode:     tt.runMode,
			})
			require.Equal(t, tt.want, got)
		})
	}
}

// resolveBadgerProvider registers and resolves the badger blob provider through
// a plugin host, returning the started store. Resolution runs the provider
// factory, so the returned store's fields reflect the storage-mode/run-mode
// derivation performed in RegisterProvider.
func resolveBadgerProvider(
	t *testing.T,
	config map[string]any,
	deps blob.ProviderDependencies,
) *BlobStoreBadger {
	t.Helper()
	if deps.DataDir == "" {
		deps.DataDir = t.TempDir()
	}
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() {
		require.NoError(t, host.Stop(context.Background()))
	})
	store, err := plugin.Resolve[*BlobStoreBadger](
		context.Background(), host,
		plugin.CapabilityStorageBlob, "badger", config, deps,
	)
	require.NoError(t, err)
	return store
}

// TestProviderStorageModeRunModeDefaults verifies the cache-size, compression,
// GC, compact-block-metadata, and compression-level values the badger provider
// derives from the injected storage mode and run mode when the provider config
// leaves them unset. This derivation lives in RegisterProvider and is otherwise
// unexercised by tests.
func TestProviderStorageModeRunModeDefaults(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		storageMode      string
		runMode          string
		wantBlockCache   uint64
		wantIndexCache   uint64
		wantCompression  bool
		wantGC           bool
		wantCompactBlock bool
	}{
		{
			name:             "core serve",
			storageMode:      "core",
			runMode:          "serve",
			wantBlockCache:   DefaultCoreBlockCacheSize,
			wantIndexCache:   DefaultCoreIndexCacheSize,
			wantCompression:  DefaultCoreCompressionEnabled,
			wantGC:           true,
			wantCompactBlock: true,
		},
		{
			name:             "api serve",
			storageMode:      "api",
			runMode:          "serve",
			wantBlockCache:   DefaultAPIBlockCacheSize,
			wantIndexCache:   DefaultAPIIndexCacheSize,
			wantCompression:  DefaultAPICompressionEnabled,
			wantGC:           true,
			wantCompactBlock: false,
		},
		{
			name:             "core load disables gc",
			storageMode:      "core",
			runMode:          "load",
			wantBlockCache:   DefaultCoreBlockCacheSize,
			wantIndexCache:   DefaultCoreIndexCacheSize,
			wantCompression:  DefaultCoreCompressionEnabled,
			wantGC:           false,
			wantCompactBlock: false,
		},
		{
			name:             "core sync disables gc",
			storageMode:      "core",
			runMode:          "sync",
			wantBlockCache:   DefaultCoreBlockCacheSize,
			wantIndexCache:   DefaultCoreIndexCacheSize,
			wantCompression:  DefaultCoreCompressionEnabled,
			wantGC:           false,
			wantCompactBlock: false,
		},
		{
			name:             "core leios keeps compact metadata",
			storageMode:      "core",
			runMode:          "leios",
			wantBlockCache:   DefaultCoreBlockCacheSize,
			wantIndexCache:   DefaultCoreIndexCacheSize,
			wantCompression:  DefaultCoreCompressionEnabled,
			wantGC:           true,
			wantCompactBlock: true,
		},
		{
			name:             "core without run mode",
			storageMode:      "core",
			wantBlockCache:   DefaultCoreBlockCacheSize,
			wantIndexCache:   DefaultCoreIndexCacheSize,
			wantCompression:  DefaultCoreCompressionEnabled,
			wantGC:           true,
			wantCompactBlock: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := resolveBadgerProvider(
				t,
				testutil.BadgerBlobConfig(),
				blob.ProviderDependencies{
					StorageMode: tt.storageMode,
					RunMode:     tt.runMode,
				},
			)
			require.Equal(t, tt.wantBlockCache, store.blockCacheSize)
			require.Equal(t, tt.wantIndexCache, store.indexCacheSize)
			require.Equal(t, tt.wantCompression, store.compressionEnabled)
			require.Equal(t, tt.wantGC, store.gcEnabled)
			require.Equal(t, tt.wantCompactBlock, store.compactBlockMetadata)
			// Unset provider config uses the default compression level.
			require.Equal(t, DefaultCompressionLevel, store.compressionLevel)
		})
	}
}

func TestProviderValueThresholdDefaults(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		storageMode string
		runMode     string
		want        uint64
	}{
		{
			name:        "core sync",
			storageMode: "core",
			runMode:     "sync",
			want:        DefaultSyncValueThreshold,
		},
		{
			name:        "api sync",
			storageMode: "api",
			runMode:     "sync",
			want:        DefaultSyncValueThreshold,
		},
		{
			name:        "core leios",
			storageMode: "core",
			runMode:     "leios",
			want:        DefaultCoreLeiosValueThreshold,
		},
		{
			name:        "api leios",
			storageMode: "api",
			runMode:     "leios",
			want:        DefaultValueThreshold,
		},
		{
			name:        "core load",
			storageMode: "core",
			runMode:     "load",
			want:        DefaultValueThreshold,
		},
		{
			name:        "core serve",
			storageMode: "core",
			runMode:     "serve",
			want:        DefaultValueThreshold,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := resolveBadgerProvider(
				t,
				testutil.BadgerBlobConfig(),
				blob.ProviderDependencies{
					StorageMode: tt.storageMode,
					RunMode:     tt.runMode,
				},
			)
			if store.valueThreshold != int64(tt.want) {
				t.Fatalf("value threshold = %d, want %d",
					store.valueThreshold, tt.want)
			}
		})
	}
}

// TestProviderExplicitConfigOverridesDefaults verifies that explicit provider
// config values win over the storage-mode/run-mode-derived defaults. API mode
// with the load run mode would otherwise force large caches and compression
// on, so the explicit cache and compression values must override those
// defaults. GC is the exception: Badger's Load must be the only operation on
// the store, so the load run mode keeps GC off even when config sets gc: true.
func TestProviderExplicitConfigOverridesDefaults(t *testing.T) {
	t.Parallel()
	store := resolveBadgerProvider(t, map[string]any{
		"blockCacheSize":   uint64(4096),
		"indexCacheSize":   uint64(8192),
		"compression":      false,
		"gc":               true,
		"compressionLevel": 7,
		"valueThreshold":   uint64(2048),
	}, blob.ProviderDependencies{
		StorageMode: "api",
		RunMode:     "load",
	})
	require.Equal(t, uint64(4096), store.blockCacheSize)
	require.Equal(t, uint64(8192), store.indexCacheSize)
	require.False(t, store.compressionEnabled)
	require.False(t, store.gcEnabled)
	require.Equal(t, 7, store.compressionLevel)
	require.Equal(t, int64(2048), store.valueThreshold)
}

// TestProviderExplicitZeroValueThresholdOverridesSyncDefault proves an
// explicit 0 is honoured rather than read as unset and replaced by the Core
// sync default.
func TestProviderExplicitZeroValueThresholdOverridesSyncDefault(t *testing.T) {
	t.Parallel()
	store := resolveBadgerProvider(t, map[string]any{
		"valueThreshold": uint64(0),
	}, blob.ProviderDependencies{
		StorageMode: "core",
		RunMode:     "sync",
	})
	require.Zero(t, store.valueThreshold)
}

func TestProviderExplicitValueThresholdOverridesAPISyncDefault(t *testing.T) {
	store := resolveBadgerProvider(t, map[string]any{
		"valueThreshold": uint64(DefaultValueThreshold),
	}, blob.ProviderDependencies{
		StorageMode: "api",
		RunMode:     "sync",
	})
	require.Equal(t, int64(DefaultValueThreshold), store.valueThreshold)
}

func TestProviderExplicitValueThresholdOverridesLeiosDefault(t *testing.T) {
	t.Parallel()
	for _, threshold := range []uint64{0, 2048, DefaultValueThreshold} {
		t.Run(strconv.FormatUint(threshold, 10), func(t *testing.T) {
			store := resolveBadgerProvider(t, map[string]any{
				"valueThreshold": threshold,
			}, blob.ProviderDependencies{
				StorageMode: "core",
				RunMode:     "leios",
			})
			if store.valueThreshold != int64(threshold) {
				t.Fatalf("explicit value threshold = %d, want %d",
					store.valueThreshold, threshold)
			}
		})
	}
}

func TestProviderStopWaitsForValueLogGCPastDeadline(t *testing.T) {
	t.Parallel()
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	store, err := plugin.Resolve[*BlobStoreBadger](
		context.Background(),
		host,
		plugin.CapabilityStorageBlob,
		"badger",
		map[string]any{"gc": true},
		blob.ProviderDependencies{DataDir: t.TempDir()},
	)
	require.NoError(t, err)

	gcStarted := make(chan struct{})
	releaseGC := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseGC) }) }
	var stopStarted atomic.Bool
	// Cleanup never waits on a close the test body has already started: if
	// that close is stuck, the body has reported why, and waiting here would
	// only turn the failure into a hang.
	t.Cleanup(func() {
		release()
		if stopStarted.Load() {
			return
		}
		closed := make(chan error, 1)
		go func() { closed <- store.Close() }()
		require.NoError(t, testutil.RequireReceive(
			t, closed, testutil.AsyncWait, "store close did not finish",
		))
	})

	var attempts atomic.Int32
	var closedDuringGC atomic.Bool
	store.runValueLogGC = func(float64) error {
		if attempts.Add(1) == 1 {
			close(gcStarted)
			<-releaseGC
			closedDuringGC.Store(store.DB().IsClosed())
			return nil
		}
		return badgerdb.ErrNoRewrite
	}
	closeWaiting := make(chan struct{})
	store.gcWaitHook = func(wait func()) {
		close(closeWaiting)
		wait()
	}
	gcTicks := make(chan time.Time, 1)
	store.gcWg.Add(1)
	go store.blobGc(gcTicks, store.gcStopCh)
	gcTicks <- time.Time{}
	testutil.RequireReceive(
		t, gcStarted, testutil.AsyncWait,
		"value-log GC did not start",
	)

	// Stop starts with its context already expired, so only the durable
	// close keeps it waiting for the in-flight value-log rewrite.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stopDone := make(chan error, 1)
	stopStarted.Store(true)
	go func() { stopDone <- host.Stop(ctx) }()

	// The rewrite is held, so the close can only reach its wait for GC or,
	// if it skipped that wait, finish without it.
	select {
	case <-closeWaiting:
	case err := <-stopDone:
		t.Fatalf(
			"provider stop returned before waiting for value-log GC: %v",
			err,
		)
	case <-store.Closed():
		t.Fatal("store closed without waiting for value-log GC")
	case <-time.After(testutil.AsyncWait):
		t.Fatal("store close did not wait for value-log GC")
	}
	// The stop signal is sent before the close begins waiting, so it must
	// already be visible here.
	select {
	case <-store.gcStopCh:
	default:
		t.Fatal("store close waited for value-log GC without stopping it")
	}
	select {
	case err := <-stopDone:
		t.Fatalf("provider stop returned while value-log GC ran: %v", err)
	case <-store.Closed():
		t.Fatal("store closed while value-log GC ran")
	default:
	}
	require.False(t, store.DB().IsClosed())

	release()
	require.NoError(t, testutil.RequireReceive(
		t, stopDone, testutil.AsyncWait,
		"provider stop did not finish after value-log GC drained",
	))
	require.Equal(t, int32(1), attempts.Load())
	require.False(t, closedDuringGC.Load(),
		"store closed before the value-log rewrite returned")
	require.True(t, store.DB().IsClosed())
	require.NoError(t, host.Stop(context.Background()))
}
