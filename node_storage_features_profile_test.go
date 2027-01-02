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

package dingo

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/types"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type profileLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *profileLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// record returns the first JSON log record with the given message.
func (b *profileLogBuffer) record(t *testing.T, msg string) map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	for line := range bytes.Lines(b.buf.Bytes()) {
		var rec map[string]any
		require.NoError(t, json.Unmarshal(line, &rec))
		if rec["msg"] == msg {
			return rec
		}
	}
	t.Fatalf("no %q log record", msg)
	return nil
}

// A core node's datum_index store is opened with the core store sizes and a
// single read connection, and backfill, datum reads and history expiry all run
// against it.
func TestCoreDatumIndexStoreUsesCoreSizes(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 3)
	logs := &profileLogBuffer{}
	host, err := internalplugins.NewHost()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, host.Stop(context.WithoutCancel(t.Context())))
	})
	n := c.node
	n.pluginHost = host
	n.config.logger = slog.New(slog.NewJSONHandler(logs, nil))
	n.config.dataDir = t.TempDir()
	n.config.storageMode = StorageModeCore
	n.config.DatabaseWorkerPoolConfig.WorkerPoolSize = 5
	n.config.storageFeatures = []plugin.StorageFeature{
		plugin.StorageFeatureDatumIndex,
	}
	n.config.pluginSelections = map[plugin.Capability]plugin.Selection{
		plugin.CapabilityStorageBlob: {
			Provider: "badger", Config: map[string]any{},
		},
		plugin.CapabilityStorageMetadata: {
			Provider: "sqlite", Config: map[string]any{},
		},
	}
	require.NoError(t, n.openStorageFeatureStores(t.Context()))
	t.Cleanup(func() { require.NoError(t, n.closeStorageFeatureStores()) })

	pool, ok := n.datumIndexDB.Metadata().(interface{ ReadPoolStats() sql.DBStats })
	require.True(t, ok)
	require.Equal(t, 1, pool.ReadPoolStats().MaxOpenConnections)
	rec := logs.record(t, "SQLite memory map and page cache")
	require.EqualValues(t, 128*1024, rec["write_cache_kib"])
	require.EqualValues(t, 32*1024, rec["read_cache_kib"])
	require.EqualValues(t, 256<<20, rec["write_mmap_bytes"])
	require.EqualValues(t, 256<<20, rec["read_mmap_bytes"])

	// A datum lookup needing a second read connection would block until this
	// deadline.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	require.NoError(t, c.worker.backfillDatums(ctx))
	cp, err := n.datumIndexDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.True(t, cp.Completed)

	// Seed one datum named by an offset into a stored block, so the lookups
	// below resolve it through the store's own payload resolver.
	block := c.blocks[2]
	raw := block.Cbor[1:33]
	locator, err := types.NewBlockPayloadLocator(
		block.Slot, block.Hash, block.Cbor,
	)
	require.NoError(t, err)
	require.NoError(t, n.datumIndexDB.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(
				locator,
			)
			return n.datumIndexDB.SetDatum(raw, block.Slot, txn)
		},
	))
	hashes := [][]byte{lcommon.Blake2b256Hash(raw).Bytes()}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range cap(errs) {
		wg.Go(func() {
			got, err := n.datumIndexDB.GetDatums(ctx, hashes)
			if err == nil &&
				(got[0] == nil || !bytes.Equal(got[0].RawDatum, raw)) {
				err = database.ErrDatumNotFound
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	c.seedTxIndex(t)
	require.NoError(t, c.worker.prepareBlockExpiry(
		ctx, c.blocks[0].Slot, c.blocks[0].Hash,
	))
	require.Equal(t, c.blocks[1].Slot, c.worker.datumFloor.Load())
	_, ok, err = c.worker.expiryCeiling()
	require.NoError(t, err)
	require.True(t, ok)
}
