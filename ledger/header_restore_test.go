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

package ledger

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

var errHeldCommit = errors.New("injected chain batch commit failure")

// heldCommitBlobStore wraps a real blob store. The next read-write
// transaction opened after the gate is armed fails its commit, after
// reporting on entered and waiting for release.
//
// Commit runs once the chain batch has released the chain locks, so the
// batch's popped headers are off the queue while it waits, and the restore
// follows the injected error.
type heldCommitBlobStore struct {
	blob.BlobStore

	// gate controls which commit is held.
	gate *heldCommitGate
}

func (s heldCommitBlobStore) NewTransaction(readWrite bool) dbtypes.Txn {
	txn := s.BlobStore.NewTransaction(readWrite)
	if !readWrite || !s.gate.armed.CompareAndSwap(true, false) {
		return txn
	}

	return &heldCommitBlobTxn{Txn: txn, gate: s.gate}
}

func (s heldCommitBlobStore) Get(txn dbtypes.Txn, key []byte) ([]byte, error) {
	return s.BlobStore.Get(unwrapHeldCommitTxn(txn), key)
}

func (s heldCommitBlobStore) Set(txn dbtypes.Txn, key, val []byte) error {
	return s.BlobStore.Set(unwrapHeldCommitTxn(txn), key, val)
}

func (s heldCommitBlobStore) Delete(txn dbtypes.Txn, key []byte) error {
	return s.BlobStore.Delete(unwrapHeldCommitTxn(txn), key)
}

func (s heldCommitBlobStore) NewIterator(
	txn dbtypes.Txn,
	opts dbtypes.BlobIteratorOptions,
) dbtypes.BlobIterator {
	return s.BlobStore.NewIterator(unwrapHeldCommitTxn(txn), opts)
}

func (s heldCommitBlobStore) SetBlock(
	txn dbtypes.Txn,
	slot uint64,
	hash []byte,
	cbor []byte,
	id uint64,
	blockType uint,
	height uint64,
	prevHash []byte,
) error {
	return s.BlobStore.SetBlock(
		unwrapHeldCommitTxn(txn),
		slot, hash, cbor, id, blockType, height, prevHash,
	)
}

func (s heldCommitBlobStore) SetTx(
	txn dbtypes.Txn,
	txHash []byte,
	offsetData []byte,
) error {
	return s.BlobStore.SetTx(unwrapHeldCommitTxn(txn), txHash, offsetData)
}

func (s heldCommitBlobStore) GetBlock(
	txn dbtypes.Txn,
	slot uint64,
	hash []byte,
) ([]byte, dbtypes.BlockMetadata, error) {
	return s.BlobStore.GetBlock(unwrapHeldCommitTxn(txn), slot, hash)
}

func (s heldCommitBlobStore) DeleteBlock(
	txn dbtypes.Txn,
	slot uint64,
	hash []byte,
	id uint64,
) error {
	return s.BlobStore.DeleteBlock(unwrapHeldCommitTxn(txn), slot, hash, id)
}

func (s heldCommitBlobStore) TombstoneBlock(
	txn dbtypes.Txn,
	slot uint64,
	hash []byte,
) error {
	return s.BlobStore.TombstoneBlock(unwrapHeldCommitTxn(txn), slot, hash)
}

func (s heldCommitBlobStore) GetBlockURL(
	ctx context.Context,
	txn dbtypes.Txn,
	point ocommon.Point,
) (dbtypes.SignedURL, dbtypes.BlockMetadata, error) {
	return s.BlobStore.GetBlockURL(ctx, unwrapHeldCommitTxn(txn), point)
}

func (s heldCommitBlobStore) SetUtxo(
	txn dbtypes.Txn,
	txId []byte,
	outputIdx uint32,
	cbor []byte,
) error {
	return s.BlobStore.SetUtxo(unwrapHeldCommitTxn(txn), txId, outputIdx, cbor)
}

func (s heldCommitBlobStore) GetUtxo(
	txn dbtypes.Txn,
	txId []byte,
	outputIdx uint32,
) ([]byte, error) {
	return s.BlobStore.GetUtxo(unwrapHeldCommitTxn(txn), txId, outputIdx)
}

func (s heldCommitBlobStore) DeleteUtxo(
	txn dbtypes.Txn,
	txId []byte,
	outputIdx uint32,
) error {
	return s.BlobStore.DeleteUtxo(unwrapHeldCommitTxn(txn), txId, outputIdx)
}

func (s heldCommitBlobStore) GetTx(
	txn dbtypes.Txn,
	txHash []byte,
) ([]byte, error) {
	return s.BlobStore.GetTx(unwrapHeldCommitTxn(txn), txHash)
}

func (s heldCommitBlobStore) DeleteTx(txn dbtypes.Txn, txHash []byte) error {
	return s.BlobStore.DeleteTx(unwrapHeldCommitTxn(txn), txHash)
}

// heldCommitGate is shared by the store's copies. entered and release are
// made inside the synctest bubble, so a held commit blocks durably.
type heldCommitGate struct {
	// armed selects the next read-write transaction.
	armed atomic.Bool
	// entered reports that the held commit has been reached.
	entered chan struct{}
	// release lets the held commit fail.
	release chan struct{}
}

// heldCommitBlobTxn is the transaction whose commit is held.
type heldCommitBlobTxn struct {
	dbtypes.Txn

	// gate is the store's gate.
	gate *heldCommitGate
}

func (t *heldCommitBlobTxn) Commit() error {
	_ = t.Txn.Rollback()
	t.gate.entered <- struct{}{}
	<-t.gate.release

	return errHeldCommit
}

// headerRestoreFixture is a ledger over an empty chain whose next block batch
// commit can be held and then fails.
type headerRestoreFixture struct {
	// ls is the ledger under test.
	ls *LedgerState
	// conn is the selected block-fetch peer.
	conn ouroboros.ConnectionId
	// blocks extend the origin; their headers are what gets queued.
	blocks []gledger.Block
	// gate holds the failing commit.
	gate *heldCommitGate
	// requests records the block-fetch ranges the ledger asks for.
	requests chan queuedFlushTestRequest
}

// newHeaderRestoreFixture runs inside the bubble, so that the flush timer is
// on the fake clock.
func newHeaderRestoreFixture(
	t *testing.T,
	db *database.Database,
	gate *heldCommitGate,
) *headerRestoreFixture {
	t.Helper()
	manager, err := chain.NewManager(t.Context(), db, nil)
	require.NoError(t, err)

	gate.entered = make(chan struct{})
	gate.release = make(chan struct{})
	first := rowBatchingBlock(t, 10, 0, lcommon.Blake2b256{})
	f := &headerRestoreFixture{
		conn: ouroboros.ConnectionId{
			LocalAddr:  &net.TCPAddr{Port: 6000},
			RemoteAddr: &net.TCPAddr{Port: 3001},
		},
		blocks: []gledger.Block{
			first,
			rowBatchingBlock(t, 12, 1, first.Hash()),
		},
		gate:     gate,
		requests: make(chan queuedFlushTestRequest, 4),
	}
	ctx, cancel := context.WithCancel(t.Context())
	f.ls = &LedgerState{
		ctx:   ctx,
		db:    db,
		chain: manager.PrimaryChain(),
		config: LedgerStateConfig{
			Logger: testLogger(),
			GetActiveConnectionFunc: func() *ouroboros.ConnectionId {
				return &f.conn
			},
			BlockfetchRequestRangeFunc: func(
				peer ouroboros.ConnectionId,
				start, end ocommon.Point,
			) (uint64, error) {
				f.requests <- queuedFlushTestRequest{peer, start, end}
				return 1, nil
			},
		},
	}

	t.Cleanup(func() {
		f.ls.closed.Store(true)
		cancel()
		f.ls.stopQueuedBlockfetchFlush()
		f.ls.blockfetchContinuationWG.Wait()

		f.ls.chainsyncBlockfetchMutex.Lock()
		defer f.ls.chainsyncBlockfetchMutex.Unlock()
		if f.ls.chainsyncBlockfetchTimeoutTimer != nil {
			f.ls.chainsyncBlockfetchTimeoutTimer.Stop()
		}
	})

	return f
}

// applyWithHeldCommit runs ApplyTrustedBatch over the fixture's blocks, waits
// until its chain batch has popped the queued headers and is held in its
// commit, runs inWindow there, then lets the commit fail and returns the
// batch's error.
func (f *headerRestoreFixture) applyWithHeldCommit(
	t *testing.T,
	inWindow func(),
) error {
	t.Helper()
	resume := f.ls.PauseChainIngest()
	defer resume()

	release := sync.OnceFunc(func() { close(f.gate.release) })
	defer release()

	done := make(chan error, 1)
	f.gate.armed.Store(true)
	go func() {
		_, err := f.ls.ApplyTrustedBatch(
			t.Context(), ocommon.Point{}, f.blocks,
		)
		done <- err
	}()

	testutil.RequireReceive(t, f.gate.entered, testutil.AsyncWait,
		"the chain batch reaches its commit")
	require.Zero(t, f.ls.chain.HeaderCount(),
		"the chain batch has popped the queued headers")
	inWindow()
	release()

	return testutil.RequireReceive(t, done, testutil.AsyncWait,
		"ApplyTrustedBatch returns")
}

// requireFlushed checks that count restored headers, with no block-fetch
// batch running, are requested within the flush's maximum wait.
func (f *headerRestoreFixture) requireFlushed(t *testing.T, count int) {
	t.Helper()
	require.Equal(t, count, f.ls.chain.HeaderCount(),
		"the failed commit restores the popped headers")

	time.Sleep(queuedBlockfetchMaxWait)
	synctest.Wait()

	require.Len(t, f.requests, 1,
		"restored headers stranded: no flush after the failed trusted batch")
	request := <-f.requests
	require.Equal(t, f.conn, request.conn)
	require.Equal(t, blockPoint(f.blocks[0]), request.start)
	require.Equal(t, blockPoint(f.blocks[count-1]), request.end)
}

// newHeaderRestoreDatabase opens the store outside the synctest bubble:
// Badger's goroutines are not the test's and would outlive it.
func newHeaderRestoreDatabase(
	t *testing.T,
) (*database.Database, *heldCommitGate) {
	t.Helper()
	base, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(base)) })

	gate := &heldCommitGate{}
	db, err := database.New(t.Context(), base.Config(), database.Stores{
		Blob:     heldCommitBlobStore{BlobStore: base.Blob(), gate: gate},
		Metadata: base.Metadata(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	return db, gate
}

func unwrapHeldCommitTxn(txn dbtypes.Txn) dbtypes.Txn {
	if wrapped, ok := txn.(*heldCommitBlobTxn); ok {
		return wrapped.Txn
	}

	return txn
}

// A network ingest hold issues no block-fetch. A header queued by a route that
// bypasses the hold, popped and then restored by a failed trusted batch,
// re-arms the flush; the header is restored and the flush must still request
// nothing while held.
func TestTrustedBatchFailureUnderHoldIssuesNoFetch(t *testing.T) {
	t.Parallel()

	db, gate := newHeaderRestoreDatabase(t)
	synctest.Test(t, func(t *testing.T) {
		f := newHeaderRestoreFixture(t, db, gate)
		releaseIngest := f.ls.HoldNetworkIngest()
		defer releaseIngest()
		require.NoError(t, f.ls.chain.AddBlockHeader(
			t.Context(), f.blocks[0].Header(),
		))

		err := f.applyWithHeldCommit(t, func() {})

		require.ErrorIs(t, err, errHeldCommit)
		require.Equal(t, 1, f.ls.chain.HeaderCount(),
			"the failed commit restores the popped header")

		time.Sleep(queuedBlockfetchMaxWait)
		synctest.Wait()

		require.Empty(t, f.requests,
			"block-fetch issued while network ingest is held")
	})
}

// The flush fires while a trusted batch holds the queued headers: it reads an
// empty queue and is spent. The failed commit then puts the headers back, so
// the flush must be armed again.
func TestTrustedBatchCommitFailureAfterFlushRearmsFlush(t *testing.T) {
	t.Parallel()

	db, gate := newHeaderRestoreDatabase(t)
	synctest.Test(t, func(t *testing.T) {
		f := newHeaderRestoreFixture(t, db, gate)
		for _, blk := range f.blocks {
			require.NoError(t, f.ls.handleEventChainsyncBlockHeader(
				ChainsyncEvent{
					ConnectionId: f.conn,
					Point:        blockPoint(blk),
					BlockHeader:  blk.Header(),
					Tip: ochainsync.Tip{
						Point:       ocommon.NewPoint(100_000, []byte("tip")),
						BlockNumber: 100_000,
					},
				},
			))
		}
		require.Empty(t, f.requests,
			"the admitted headers stay below the batch threshold")

		err := f.applyWithHeldCommit(t, func() {
			time.Sleep(queuedBlockfetchMaxWait)
			synctest.Wait()
			require.Empty(t, f.requests,
				"the flush fired on the empty queue and started nothing")
		})

		require.ErrorIs(t, err, errHeldCommit)
		f.requireFlushed(t, len(f.blocks))
	})
}

// A trusted batch that stores only a prefix of the queued headers pops the
// armed flush's head, so the flush finds a different head and is spent. The
// remaining headers must still be requested, so the flush is armed again
// after a successful store.
func TestTrustedBatchPrefixStoreRearmsFlush(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// A successful chain batch commits through Badger's write loop, which
		// must share the bubble with the test, unlike the held failing commit.
		db, gate := newHeaderRestoreDatabase(t)
		f := newHeaderRestoreFixture(t, db, gate)
		third := rowBatchingBlock(t, 14, 2, f.blocks[1].Hash())
		for _, blk := range append(f.blocks[:2:2], third) {
			require.NoError(t, f.ls.handleEventChainsyncBlockHeader(
				ChainsyncEvent{
					ConnectionId: f.conn,
					Point:        blockPoint(blk),
					BlockHeader:  blk.Header(),
					Tip: ochainsync.Tip{
						Point:       ocommon.NewPoint(100_000, []byte("tip")),
						BlockNumber: 100_000,
					},
				},
			))
		}
		require.Equal(t, 3, f.ls.chain.HeaderCount())

		require.NoError(t, f.ls.storeTrustedBatchBlocks(
			t.Context(), ocommon.Point{}, f.blocks,
		))
		require.Equal(t, 1, f.ls.chain.HeaderCount(),
			"the stored prefix pops its headers")

		time.Sleep(queuedBlockfetchMaxWait)
		synctest.Wait()

		require.Len(t, f.requests, 1,
			"queued tail stranded: no flush after the prefix was stored")
		request := <-f.requests
		require.Equal(t, blockPoint(third), request.start)
		require.Equal(t, blockPoint(third), request.end)
	})
}

// Trusted batches that each store one more prefix of the queued headers move
// the armed flush's head every time. The tail was admitted under the first
// arming, so it must be requested within queuedBlockfetchMaxWait of its
// admission however often the head moves before then.
func TestTrustedBatchPrefixStoresKeepFlushDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// A successful chain batch commits through Badger's write loop, which
		// must share the bubble with the test.
		db, gate := newHeaderRestoreDatabase(t)
		f := newHeaderRestoreFixture(t, db, gate)
		blocks := f.blocks[:2:2]
		for len(blocks) < 6 {
			prev := blocks[len(blocks)-1]
			blocks = append(blocks, rowBatchingBlock(
				t, prev.SlotNumber()+2, prev.BlockNumber()+1, prev.Hash(),
			))
		}

		for _, blk := range blocks {
			require.NoError(t, f.ls.handleEventChainsyncBlockHeader(
				ChainsyncEvent{
					ConnectionId: f.conn,
					Point:        blockPoint(blk),
					BlockHeader:  blk.Header(),
					Tip: ochainsync.Tip{
						Point:       ocommon.NewPoint(100_000, []byte("tip")),
						BlockNumber: 100_000,
					},
				},
			))
		}

		// Each store comes before the idle cutoff of the arming before it, so
		// only the first arming's deadline bounds the tail's wait.
		const stores = 4
		step := queuedBlockfetchMaxWait / (stores + 1)
		for i := range stores {
			time.Sleep(step)
			require.NoError(t, f.ls.storeTrustedBatchBlocks(
				t.Context(), ocommon.Point{}, blocks[:i+1],
			))
		}

		require.Equal(t, len(blocks)-stores, f.ls.chain.HeaderCount(),
			"each stored prefix pops its header")
		require.Empty(t, f.requests,
			"the flush stays within its first deadline while the head moves")

		time.Sleep(queuedBlockfetchMaxWait - stores*step)
		synctest.Wait()

		require.Len(t, f.requests, 1,
			"queued tail not requested within the first arming's deadline")
		request := <-f.requests
		require.Equal(t, blockPoint(blocks[stores]), request.start)
		require.Equal(t, blockPoint(blocks[len(blocks)-1]), request.end)
	})
}

// Every BlobStore method that takes a transaction must reach the wrapped
// store with the real one, or Badger rejects the held transaction's wrapper.
func TestHeldCommitBlobStoreUnwrapsTxn(t *testing.T) {
	t.Parallel()

	base, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(base)) })

	var (
		hash   = []byte("block-hash")
		txHash = []byte("tx-hash")
	)
	for _, tc := range []struct {
		name string
		call func(blob.BlobStore, dbtypes.Txn) error
	}{
		{
			name: "GetBlock",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				_, _, err := s.GetBlock(txn, 1, hash)
				return err
			},
		},
		{
			name: "DeleteBlock",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				return s.DeleteBlock(txn, 1, hash, 1)
			},
		},
		{
			name: "TombstoneBlock",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				return s.TombstoneBlock(txn, 1, hash)
			},
		},
		{
			name: "GetUtxo",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				_, err := s.GetUtxo(txn, txHash, 0)
				return err
			},
		},
		{
			name: "DeleteUtxo",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				return s.DeleteUtxo(txn, txHash, 0)
			},
		},
		{
			name: "GetTx",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				_, err := s.GetTx(txn, txHash)
				return err
			},
		},
		{
			name: "DeleteTx",
			call: func(s blob.BlobStore, txn dbtypes.Txn) error {
				return s.DeleteTx(txn, txHash)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := &heldCommitGate{}
			gate.armed.Store(true)
			store := heldCommitBlobStore{BlobStore: base.Blob(), gate: gate}
			txn := store.NewTransaction(true)
			defer func() { _ = txn.Rollback() }()

			require.IsType(t, &heldCommitBlobTxn{}, txn)
			require.NoError(
				t,
				store.SetBlock(txn, 1, hash, []byte{0x80}, 1, 0, 1, nil),
			)
			require.NoError(t, store.SetUtxo(txn, txHash, 0, []byte{0x80}))
			require.NoError(t, store.SetTx(txn, txHash, []byte{0x80}))

			require.NoError(t, tc.call(store, txn))
		})
	}
}
