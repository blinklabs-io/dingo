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

package server_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/midnight"
	"github.com/blinklabs-io/dingo/midnight/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// setupTestStore creates a SQLite metadata store in a temporary directory,
// seeded from the already-migrated schema template so each test skips the
// full migration.
func setupTestStore(t *testing.T) *dbtest.PayloadStore {
	t.Helper()
	return setupTestStoreWithConfig(t, sqlite.Config{})
}

func setupTestStoreWithConfig(
	t *testing.T,
	config sqlite.Config,
) *dbtest.PayloadStore {
	t.Helper()
	// Seed the already-migrated metadata template: running the full schema
	// migration per test dominates these tests' cost.
	dataDir := t.TempDir()
	template, err := dbtest.MetadataTemplateBytes()
	require.NoError(t, err)
	require.NoError(t, dbtest.SeedMetadataTemplateBytes(dataDir, template))
	config.DataDir = dataDir
	store, err := sqlite.NewSQLStore(
		config,
		metadata.ProviderDependencies{
			Logger: slog.New(slog.NewTextHandler(os.Stderr, nil)),
		},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	return dbtest.NewPayloadStore(store)
}

func startTestServerWithMetadata(t *testing.T, md *dbtest.PayloadStore) string {
	t.Helper()
	return startTestServerConfig(t, server.Config{Metadata: md})
}

// startTestServerWithChain starts a server whose block resolver treats every
// hashForByte(n) block as canonical at height n, so tests can resume from the
// hashed cursors the server returns.
func startTestServerWithChain(t *testing.T, md *dbtest.PayloadStore) string {
	t.Helper()
	return startTestServerConfig(t, server.Config{
		Metadata: md,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			if len(hash) != 32 || !bytes.Equal(hash, hashForByte(hash[31])) {
				return 0, false, nil
			}
			return uint64(hash[31]), true, nil
		},
	})
}

func hashForByte(b byte) []byte {
	h := make([]byte, 32)
	h[31] = b
	return h
}

func TestEventRPCs_EmptyDatabase(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	creates, err := client.GetAssetCreates(
		ctx, &midnight.AssetCreatesRequest{UtxoCapacity: 10},
	)
	require.NoError(t, err)
	require.Empty(t, creates.GetCreates())

	spends, err := client.GetAssetSpends(
		ctx, &midnight.AssetSpendsRequest{UtxoCapacity: 10},
	)
	require.NoError(t, err)
	require.Empty(t, spends.GetSpends())

	registrations, err := client.GetRegistrations(
		ctx, &midnight.RegistrationsRequest{UtxoCapacity: 10},
	)
	require.NoError(t, err)
	require.Empty(t, registrations.GetRegistrations())

	deregistrations, err := client.GetDeregistrations(
		ctx, &midnight.DeregistrationsRequest{UtxoCapacity: 10},
	)
	require.NoError(t, err)
	require.Empty(t, deregistrations.GetDeregistrations())

	events, err := client.GetUtxoEvents(
		ctx, &midnight.UtxoEventsRequest{TxCapacity: 10},
	)
	require.NoError(t, err)
	require.Empty(t, events.GetEvents())
	require.Nil(t, events.GetNextPosition())
}

func TestGetAssetCreates_CursorPagination(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	for i, p := range []struct {
		block uint64
		tx    uint32
	}{{1, 0}, {1, 1}, {2, 0}, {3, 0}} {
		require.NoError(
			t,
			store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
				Address:     []byte{0x01},
				Quantity:    uint64(i + 1),
				TxHash:      hashForByte(byte(i + 1)),
				OutputIndex: 0,
				BlockNumber: p.block,
				BlockHash:   hashForByte(byte(p.block)),
				TxIndex:     p.tx,
			}),
		)
	}

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var startBlock, startTxIndex uint32
	type pos struct {
		block uint64
		tx    uint32
	}
	var got []pos
	for range 5 {
		resp, err := client.GetAssetCreates(ctx, &midnight.AssetCreatesRequest{
			StartBlock:   startBlock,
			StartTxIndex: startTxIndex,
			UtxoCapacity: 2,
		})
		require.NoError(t, err)
		if len(resp.GetCreates()) == 0 {
			break
		}
		require.LessOrEqual(t, len(resp.GetCreates()), 2)
		for _, c := range resp.GetCreates() {
			got = append(got, pos{c.GetBlockNumber(), c.GetTxIndex()})
		}
		last := resp.GetCreates()[len(resp.GetCreates())-1]
		startBlock, startTxIndex = uint32(
			last.GetBlockNumber(),
		), last.GetTxIndex()
	}

	require.Equal(t, []pos{{1, 0}, {1, 1}, {2, 0}, {3, 0}}, got)
}

func TestGetUtxoEvents_NextPositionBlockNumberOutOfDomain(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	const badBlockNumber = uint64(math.MaxUint32) + 1
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(1),
			OutputIndex: 0,
			BlockNumber: badBlockNumber,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetUtxoEvents(
		ctx,
		&midnight.UtxoEventsRequest{TxCapacity: 10},
	)
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))
	msg := status.Convert(err).Message()
	require.NotContains(
		t,
		msg,
		"4294967296",
		"internal error must not leak the raw stored value to the client",
	)
	require.True(
		t,
		strings.HasSuffix(msg, "failed"),
		"client message must be the stable generic form, got %q",
		msg,
	)
}

// TestGetUtxoEvents_KindOrderTieBreak seeds one row of each of the four
// event types at the same (block_number, tx_index) and asserts GetUtxoEvents
// merges them in kind_order: create, spend, registration, deregistration.
func TestGetUtxoEvents_KindOrderTieBreak(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	const block, tx = uint64(5), uint32(2)
	require.NoError(
		t,
		store.CreateMidnightDeregistration(nil, &models.MidnightDeregistration{
			FullDatum:   []byte{0xd0},
			TxHash:      hashForByte(1),
			UtxoTxHash:  hashForByte(2),
			UtxoIndex:   0,
			BlockNumber: block,
			BlockHash:   hashForByte(byte(block)),
			TxIndex:     tx,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightRegistration(nil, &models.MidnightRegistration{
			FullDatum:   []byte{0xd1},
			TxHash:      hashForByte(3),
			OutputIndex: 0,
			BlockNumber: block,
			BlockHash:   hashForByte(byte(block)),
			TxIndex:     tx,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightAssetSpend(nil, &models.MidnightAssetSpend{
			Address:        []byte{0x01},
			Quantity:       1,
			SpendingTxHash: hashForByte(4),
			UtxoTxHash:     hashForByte(5),
			UtxoIndex:      0,
			BlockNumber:    block,
			BlockHash:      hashForByte(byte(block)),
			TxIndex:        tx,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(6),
			OutputIndex: 0,
			BlockNumber: block,
			BlockHash:   hashForByte(byte(block)),
			TxIndex:     tx,
		}),
	)

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUtxoEvents(
		ctx,
		&midnight.UtxoEventsRequest{TxCapacity: 10},
	)
	require.NoError(t, err)
	require.Len(t, resp.GetEvents(), 4)

	require.NotNil(t, resp.GetEvents()[0].GetAssetCreate())
	require.NotNil(t, resp.GetEvents()[1].GetAssetSpend())
	require.NotNil(t, resp.GetEvents()[2].GetRegistration())
	require.NotNil(t, resp.GetEvents()[3].GetDeregistration())

	next := resp.GetNextPosition()
	require.NotNil(t, next)
	require.Equal(t, uint32(block), next.GetBlockNumber())
	require.Equal(t, tx, next.GetTxIndex())
}

// TestGetUtxoEvents_CursorPagination verifies the next_position cursor
// returned from one page correctly resumes the merged stream on the next
// call, with no duplicates and no gaps across event kinds.
func TestGetUtxoEvents_CursorPagination(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(1),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightRegistration(nil, &models.MidnightRegistration{
			FullDatum:   []byte{0xd1},
			TxHash:      hashForByte(2),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     1,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightAssetSpend(nil, &models.MidnightAssetSpend{
			Address:        []byte{0x01},
			Quantity:       1,
			SpendingTxHash: hashForByte(3),
			UtxoTxHash:     hashForByte(4),
			UtxoIndex:      0,
			BlockNumber:    2,
			BlockHash:      hashForByte(2),
			TxIndex:        0,
		}),
	)

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithChain(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	page1, err := client.GetUtxoEvents(
		ctx,
		&midnight.UtxoEventsRequest{TxCapacity: 2},
	)
	require.NoError(t, err)
	require.Len(t, page1.GetEvents(), 2)
	require.NotNil(t, page1.GetEvents()[0].GetAssetCreate())
	require.NotNil(t, page1.GetEvents()[1].GetRegistration())
	require.NotNil(t, page1.GetNextPosition())

	page2, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    2,
		StartPosition: page1.GetNextPosition(),
	})
	require.NoError(t, err)
	require.Len(t, page2.GetEvents(), 1)
	require.NotNil(t, page2.GetEvents()[0].GetAssetSpend())

	page3, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    2,
		StartPosition: page2.GetNextPosition(),
	})
	require.NoError(t, err)
	require.Empty(t, page3.GetEvents())
}

// TestGetUtxoEvents_TxCapacityDoesNotSplitTxGroup verifies that when
// tx_capacity would otherwise cut through events sharing the same
// (block_number, tx_index) but different kinds (e.g. a cNIGHT create and a
// mapping-validator registration written by the same tx), the page is
// extended to include the whole group rather than dropping the remainder.
func TestGetUtxoEvents_TxCapacityDoesNotSplitTxGroup(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(1),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightRegistration(nil, &models.MidnightRegistration{
			FullDatum:   []byte{0xd1},
			TxHash:      hashForByte(2),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightAssetSpend(nil, &models.MidnightAssetSpend{
			Address:        []byte{0x01},
			Quantity:       1,
			SpendingTxHash: hashForByte(3),
			UtxoTxHash:     hashForByte(4),
			UtxoIndex:      0,
			BlockNumber:    2,
			BlockHash:      hashForByte(2),
			TxIndex:        0,
		}),
	)

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithChain(t, store)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// tx_capacity=1 would naturally cut after just the create, splitting
	// the (1,0) group; the handler must extend to include the registration
	// too, without pulling in the unrelated spend at (2,0).
	resp, err := client.GetUtxoEvents(
		ctx,
		&midnight.UtxoEventsRequest{TxCapacity: 1},
	)
	require.NoError(t, err)
	require.Len(
		t,
		resp.GetEvents(),
		2,
		"must extend past tx_capacity to include the full (1,0) group",
	)
	require.NotNil(t, resp.GetEvents()[0].GetAssetCreate())
	require.NotNil(t, resp.GetEvents()[1].GetRegistration())

	next := resp.GetNextPosition()
	require.NotNil(t, next)
	require.Equal(t, uint32(1), next.GetBlockNumber())
	require.Equal(t, uint32(0), next.GetTxIndex())

	page2, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    1,
		StartPosition: next,
	})
	require.NoError(t, err)
	require.Len(
		t,
		page2.GetEvents(),
		1,
		"resuming must find exactly the spend, with no duplicates",
	)
	require.NotNil(t, page2.GetEvents()[0].GetAssetSpend())
}

// TestGetUtxoEvents_EndBlockHashRequiresResolver verifies end_block_hash
// fails clearly when no block resolver is configured, instead of silently
// ignoring the boundary.
func TestGetUtxoEvents_EndBlockHashRequiresResolver(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(1),
	})
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

// TestGetUtxoEvents_StartPositionHashRequiresResolver verifies a hashed
// start_position fails clearly when no block resolver is configured, instead
// of being trusted unchecked.
func TestGetUtxoEvents_StartPositionHashRequiresResolver(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerWithMetadata(t, store)),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
		},
	})
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

// TestGetUtxoEvents_EndBlockHashStopsAtBlockWithNoEvents verifies the
// end_block_hash boundary is honored even when the target block itself
// carries no Midnight events — resolved via the configured block resolver,
// not by scanning the fetched event rows (which would never find a hash
// belonging to an event-less block).
func TestGetUtxoEvents_EndBlockHashStopsAtBlockWithNoEvents(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(1),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(2),
			OutputIndex: 0,
			BlockNumber: 3,
			BlockHash:   hashForByte(3),
			TxIndex:     0,
		}),
	)

	// Block 2 is resolvable on-chain but has zero Midnight events of its
	// own.
	blockNumbers := map[string]uint64{
		string(hashForByte(1)): 1,
		string(hashForByte(2)): 2,
		string(hashForByte(3)): 3,
	}
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			n, ok := blockNumbers[string(hash)]
			return n, ok, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(2),
	})
	require.NoError(t, err)
	require.Len(
		t,
		resp.GetEvents(),
		1,
		"must include block 1's create but exclude block 3's, even though the boundary block 2 has no events of its own",
	)
	require.Equal(
		t,
		uint64(1),
		resp.GetEvents()[0].GetAssetCreate().GetBlockNumber(),
	)
}

// TestGetUtxoEvents_EndBlockHashResolverStopsWhenRequestCanceled verifies
// the end_block_hash resolver runs under the RPC's context, so a canceled
// request releases the resolver instead of holding its admission slot until
// the lookup returns on its own.
func TestGetUtxoEvents_EndBlockHashResolverStopsWhenRequestCanceled(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)

	entered := make(chan struct{})
	resolverErr := make(chan error, 1)
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(
			ctx context.Context,
			_ []byte,
		) (uint64, bool, error) {
			close(entered)
			<-ctx.Done()
			resolverErr <- ctx.Err()
			return 0, false, ctx.Err()
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	callErr := make(chan error, 1)
	go func() {
		_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
			TxCapacity:   10,
			EndBlockHash: hashForByte(1),
		})
		callErr <- err
	}()

	testutil.RequireReceive(
		t, entered, 5*time.Second, "resolver was not called",
	)
	cancel()

	require.ErrorIs(
		t,
		testutil.RequireReceive(
			t, resolverErr, 5*time.Second,
			"resolver context was not canceled with the request",
		),
		context.Canceled,
	)
	err := testutil.RequireReceive(
		t, callErr, 5*time.Second, "RPC did not return after cancellation",
	)
	require.Equal(t, codes.Canceled, status.Code(err))
}

// TestGetUtxoEvents_EndBlockHashResolverStopsAtRequestDeadline verifies a
// request that times out while the resolver is running returns
// DeadlineExceeded and releases the resolver, rather than waiting for it.
func TestGetUtxoEvents_EndBlockHashResolverStopsAtRequestDeadline(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)

	entered := make(chan struct{})
	resolverErr := make(chan error, 1)
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(
			ctx context.Context,
			_ []byte,
		) (uint64, bool, error) {
			close(entered)
			<-ctx.Done()
			resolverErr <- ctx.Err()
			return 0, false, ctx.Err()
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))

	// The deadline covers connecting and the event reads before the
	// resolver runs, so it is long enough for those and the test confirms
	// the resolver was entered before the deadline could be what ended it.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(1),
	})
	testutil.RequireReceive(
		t, entered, time.Second, "resolver was not called before the deadline",
	)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	// The server may observe the client's expiry as either DeadlineExceeded
	// or Canceled (a stream reset), so only require that it ended.
	require.Error(
		t,
		testutil.RequireReceive(
			t, resolverErr, 5*time.Second,
			"resolver context was not done at the request deadline",
		),
	)
}

// spyEventStore wraps a real store and records the txn passed to
// ReadTransaction and to each Find*From call, so a test can assert
// GetUtxoEvents shares exactly one read transaction across all four tables
// instead of passing nil (a separate, independently-timed read) to each.
type spyEventStore struct {
	*sqlstore.Store
	readTxnCalls int
	seenTxns     []types.Txn
}

func (s *spyEventStore) ReadTransaction(ctx context.Context) types.Txn {
	s.readTxnCalls++
	return s.Store.ReadTransaction(ctx)
}

func (s *spyEventStore) FindMidnightAssetCreatesFrom(
	startBlock uint64,
	startTxIndex uint32,
	limit int,
	txn types.Txn,
) ([]models.MidnightAssetCreate, error) {
	s.seenTxns = append(s.seenTxns, txn)
	return s.Store.FindMidnightAssetCreatesFrom(
		startBlock,
		startTxIndex,
		limit,
		txn,
	)
}

func (s *spyEventStore) FindMidnightAssetSpendsFrom(
	startBlock uint64,
	startTxIndex uint32,
	limit int,
	txn types.Txn,
) ([]models.MidnightAssetSpend, error) {
	s.seenTxns = append(s.seenTxns, txn)
	return s.Store.FindMidnightAssetSpendsFrom(
		startBlock,
		startTxIndex,
		limit,
		txn,
	)
}

func (s *spyEventStore) FindMidnightRegistrationsFrom(
	startBlock uint64,
	startTxIndex uint32,
	limit int,
	txn types.Txn,
) ([]models.MidnightRegistration, error) {
	s.seenTxns = append(s.seenTxns, txn)
	return s.Store.FindMidnightRegistrationsFrom(
		startBlock,
		startTxIndex,
		limit,
		txn,
	)
}

func (s *spyEventStore) FindMidnightDeregistrationsFrom(
	startBlock uint64,
	startTxIndex uint32,
	limit int,
	txn types.Txn,
) ([]models.MidnightDeregistration, error) {
	s.seenTxns = append(s.seenTxns, txn)
	return s.Store.FindMidnightDeregistrationsFrom(
		startBlock,
		startTxIndex,
		limit,
		txn,
	)
}

// TestGetUtxoEvents_SharesOneReadTransactionAcrossTables verifies GetUtxoEvents
// opens exactly one read transaction and passes that SAME transaction to all
// four Find*From calls, rather than four independent (nil-txn) reads that
// could each observe a different point in time while the live indexer is
// mid-block.
func TestGetUtxoEvents_SharesOneReadTransactionAcrossTables(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	spy := &spyEventStore{Store: store.Store}

	client := midnight.NewMidnightStateClient(
		dial(t, startTestServerConfig(t, server.Config{Metadata: spy})),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetUtxoEvents(
		ctx,
		&midnight.UtxoEventsRequest{TxCapacity: 10},
	)
	require.NoError(t, err)

	require.Equal(
		t,
		1,
		spy.readTxnCalls,
		"GetUtxoEvents must open exactly one read transaction",
	)
	require.Len(t, spy.seenTxns, 4, "all four Find*From calls must have run")
	for i, txn := range spy.seenTxns {
		require.NotNil(
			t,
			txn,
			"call %d must receive the shared transaction, not nil",
			i,
		)
		require.True(
			t,
			txn == spy.seenTxns[0],
			"call %d must receive the SAME transaction object as the others",
			i,
		)
	}
}

// TestGetUtxoEvents_EndBlockHashNotFound verifies an end_block_hash the
// resolver cannot find is refused like an unknown block in the block RPCs,
// instead of leaving the response unbounded. A block above the IndexerDB tip
// resolves as not found, so a hidden block takes this path.
func TestGetUtxoEvents_EndBlockHashNotFound(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(1),
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   hashForByte(1),
			TxIndex:     0,
		}),
	)
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(context.Context, []byte) (uint64, bool, error) {
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(9),
	})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// TestGetUtxoEvents_UnknownEndHashWinsOverStaleTip verifies an unknown
// end_block_hash is NotFound even when the snapshot's tip is no longer
// canonical, which on its own fails a hashed request with
// FailedPrecondition.
func TestGetUtxoEvents_UnknownEndHashWinsOverStaleTip(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	require.NoError(t, store.SetSyncState(
		indexerdb.TipSyncKey,
		"1:5:"+hex.EncodeToString(hashForByte(2)),
		nil,
	))
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			if bytes.Equal(hash, hashForByte(1)) {
				return 5, true, nil
			}
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cursor := &midnight.CardanoPosition{
		BlockHash:   hashForByte(1),
		BlockNumber: 5,
		TxIndex:     1,
	}

	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    10,
		StartPosition: cursor,
	})
	require.Equal(
		t, codes.FailedPrecondition, status.Code(err),
		"the snapshot tip should be stale on its own: %v", err,
	)
	_, err = client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    10,
		StartPosition: cursor,
		EndBlockHash:  hashForByte(9),
	})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// TestGetUtxoEvents_UnknownEndHashWinsOverInvalidCursor verifies an unknown
// end_block_hash is NotFound even when the start_position block hash is not
// on the current chain, which on its own is FailedPrecondition.
func TestGetUtxoEvents_UnknownEndHashWinsOverInvalidCursor(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(context.Context, []byte) (uint64, bool, error) {
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cursor := &midnight.CardanoPosition{
		BlockHash:   hashForByte(1),
		BlockNumber: 5,
		TxIndex:     1,
	}

	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    10,
		StartPosition: cursor,
	})
	require.Equal(
		t, codes.FailedPrecondition, status.Code(err),
		"the cursor should be invalid on its own: %v", err,
	)
	_, err = client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:    10,
		StartPosition: cursor,
		EndBlockHash:  hashForByte(9),
	})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// TestGetUtxoEvents_StaleStartPositionHashRejected verifies a cursor whose
// block hash no longer resolves to its block number (the block was replaced
// at the same height) is refused instead of being paged by number alone,
// which would skip the replacement chain's events at or before tx_index.
func TestGetUtxoEvents_StaleStartPositionHashRejected(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	// Replacement block 5 (hash 2) holds an event at tx index 0, which a
	// cursor at (5, tx 1) from the replaced block (hash 1) would skip.
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(7),
			OutputIndex: 0,
			BlockNumber: 5,
			BlockHash:   hashForByte(2),
			TxIndex:     0,
		}),
	)
	canonical := map[string]uint64{string(hashForByte(2)): 5}
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			n, ok := canonical[string(hash)]
			return n, ok, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(1),
			BlockNumber: 5,
			TxIndex:     1,
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)

	// A cursor on the canonical block is still accepted.
	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(2),
			BlockNumber: 5,
			TxIndex:     1,
		},
	})
	require.NoError(t, err)
	require.Empty(t, resp.GetEvents())
}

// TestGetUtxoEvents_StartPositionHashCheckedAfterRead verifies the cursor's
// hash is checked after the page is read, not before. A rollback that lands
// between an early check and the read would page the replacement chain by
// number alone, skipping its events at or before the cursor's tx index.
func TestGetUtxoEvents_StartPositionHashCheckedAfterRead(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	var once sync.Once
	var replaceErr error
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(context.Context, []byte) (uint64, bool, error) {
			// The cursor's block is canonical when resolved; the
			// replacement of block 5, with events at tx 0 and tx 3, is
			// indexed straight after.
			once.Do(func() {
				for i, txIndex := range []uint32{0, 3} {
					replaceErr = errors.Join(
						replaceErr,
						store.CreateMidnightAssetCreate(
							nil,
							&models.MidnightAssetCreate{
								Address:     []byte{0x01},
								Quantity:    1,
								TxHash:      hashForByte(byte(10 + i)),
								OutputIndex: 0,
								BlockNumber: 5,
								BlockHash:   hashForByte(2),
								TxIndex:     txIndex,
							},
						),
					)
				}
			})
			return 5, true, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(1),
			BlockNumber: 5,
			TxIndex:     1,
		},
	})
	require.NoError(t, replaceErr)
	require.NoError(t, err)
	require.Empty(
		t,
		resp.GetEvents(),
		"the page holds replacement-chain events read past a cursor checked against the replaced chain",
	)
}

// TestGetUtxoEvents_RejectsSnapshotOfReplacedChain verifies a hashed request
// is refused when the chain tip its event reads were taken at is no longer
// canonical. Block 5 was replaced by B and is canonical again (A to B to A),
// so the cursor's own hash resolves, but the rows read belong to B.
func TestGetUtxoEvents_RejectsSnapshotOfReplacedChain(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	require.NoError(t, store.CreateMidnightAssetCreate(
		nil,
		&models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(10),
			BlockNumber: 5,
			BlockHash:   hashForByte(2),
			TxIndex:     3,
		},
	))
	require.NoError(t, store.SetSyncState(
		indexerdb.TipSyncKey,
		"1:5:"+hex.EncodeToString(hashForByte(2)),
		nil,
	))
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			if bytes.Equal(hash, hashForByte(1)) {
				return 5, true, nil
			}
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(1),
			BlockNumber: 5,
			TxIndex:     1,
		},
	})
	require.Equal(
		t, codes.FailedPrecondition, status.Code(err),
		"rows from the replaced chain were returned: %v", resp.GetEvents(),
	)

	// Control: with the snapshot tip canonical the same request succeeds.
	require.NoError(t, store.SetSyncState(
		indexerdb.TipSyncKey,
		"1:5:"+hex.EncodeToString(hashForByte(1)),
		nil,
	))
	resp, err = client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(1),
			BlockNumber: 5,
			TxIndex:     1,
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.GetEvents(), 1)
}

// TestGetUtxoEvents_ResolverReadsWithOneConnection verifies the handler
// releases its read transaction before resolving block hashes. The production
// resolver reads the IndexerDB tip through the same connection pool, so with
// a single connection a resolver call under the open transaction never gets
// one.
func TestGetUtxoEvents_ResolverReadsWithOneConnection(t *testing.T) {
	t.Parallel()
	store := setupTestStoreWithConfig(t, sqlite.Config{MaxConnections: 1})
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(ctx context.Context, _ []byte) (uint64, bool, error) {
			txn := store.ReadTransaction(ctx)
			defer txn.Rollback() //nolint:errcheck
			if _, err := store.FindMidnightAssetCreatesFrom(
				0, 0, 1, txn,
			); err != nil {
				return 0, false, err
			}
			return 5, true, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity: 10,
		StartPosition: &midnight.CardanoPosition{
			BlockHash:   hashForByte(1),
			BlockNumber: 5,
			TxIndex:     1,
		},
		EndBlockHash: hashForByte(1),
	})
	require.NoError(t, err)
}

// TestGetUtxoEvents_RejectsReplacementBetweenTipCheckAndBoundary verifies a
// chain replacement that lands while the request resolves its hashes is
// caught. The rows belong to the snapshot tip's chain; the end block resolves
// on the replacement chain at the same height, so cutting the old rows by it
// would return the replaced chain's events.
func TestGetUtxoEvents_RejectsReplacementBetweenTipCheckAndBoundary(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)
	require.NoError(t, store.CreateMidnightAssetCreate(
		nil,
		&models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(10),
			BlockNumber: 5,
			BlockHash:   hashForByte(1),
			TxIndex:     3,
		},
	))
	require.NoError(t, store.SetSyncState(
		indexerdb.TipSyncKey,
		"1:5:"+hex.EncodeToString(hashForByte(1)),
		nil,
	))
	var replaced atomic.Bool
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			switch {
			case bytes.Equal(hash, hashForByte(2)):
				// The replacement chain's block at height 5 is resolved,
				// and the replacement lands with it.
				replaced.Store(true)
				return 5, true, nil
			case bytes.Equal(hash, hashForByte(1)):
				return 5, !replaced.Load(), nil
			}
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(2),
	})
	require.Equal(
		t, codes.FailedPrecondition, status.Code(err),
		"rows from the replaced chain were returned: %v", resp.GetEvents(),
	)
}

// TestGetUtxoEvents_RejectsEndBlockFromOtherBranchOfSnapshot verifies the end
// block belongs to the branch the rows were read from. The snapshot holds
// branch A; the end hash resolves while branch B is canonical, and A is
// restored before the tip check, so A's tip passes. Cutting A's rows by B's
// height would return A's events for a B boundary.
func TestGetUtxoEvents_RejectsEndBlockFromOtherBranchOfSnapshot(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)
	require.NoError(t, store.CreateMidnightAssetCreate(
		nil,
		&models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    1,
			TxHash:      hashForByte(10),
			BlockNumber: 5,
			BlockHash:   hashForByte(1),
			TxIndex:     3,
		},
	))
	require.NoError(t, store.SetSyncState(
		indexerdb.TipSyncKey,
		"1:5:"+hex.EncodeToString(hashForByte(1)),
		nil,
	))
	// Resolver calls are the clock: the first sees branch B canonical, every
	// later one sees branch A restored.
	var calls atomic.Int32
	addr := startTestServerConfig(t, server.Config{
		Metadata: store,
		BlockNumberByHash: func(_ context.Context, hash []byte) (uint64, bool, error) {
			onB := calls.Add(1) == 1
			switch {
			case bytes.Equal(hash, hashForByte(2)):
				return 5, onB, nil
			case bytes.Equal(hash, hashForByte(1)):
				return 5, !onB, nil
			}
			return 0, false, nil
		},
	})
	client := midnight.NewMidnightStateClient(dial(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUtxoEvents(ctx, &midnight.UtxoEventsRequest{
		TxCapacity:   10,
		EndBlockHash: hashForByte(2),
	})
	require.Equal(
		t, codes.FailedPrecondition, status.Code(err),
		"branch A rows were returned for a branch B boundary: %v",
		resp.GetEvents(),
	)
}
