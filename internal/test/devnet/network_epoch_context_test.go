//go:build linux && devnet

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

package devnet

import (
	"bytes"
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"

	ouroboros "github.com/blinklabs-io/gouroboros"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	lsq "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

func TestPinnedLedgerContextRetainsEraAndEpochAcrossAcquisitions(t *testing.T) {
	t.Parallel()
	points := []pcommon.Point{
		pcommon.NewPoint(10, bytes.Repeat([]byte{0xaa}, 32)),
		pcommon.NewPoint(20, bytes.Repeat([]byte{0xbb}, 32)),
	}
	entries := []mock.ConversationEntry{
		mock.ConversationEntryHandshakeRequestGeneric,
		mock.ConversationEntryHandshakeNtCResponse,
	}
	for i, point := range points {
		era := 6 + i
		eraQuery, err := mock.LocalStateQueryQuery(
			[]any{
				lsq.QueryTypeBlock,
				[]any{
					lsq.QueryTypeHardFork,
					[]any{lsq.QueryTypeHardForkCurrentEra},
				},
			},
		)
		require.NoError(t, err)
		eraResponse, err := mock.LocalStateQueryResult(era)
		require.NoError(t, err)
		epochQuery, err := mock.LocalStateQueryQuery(
			[]any{
				lsq.QueryTypeBlock,
				[]any{
					lsq.QueryTypeShelley,
					[]any{era, []any{lsq.QueryTypeShelleyEpochNo}},
				},
			},
		)
		require.NoError(t, err)
		epochResponse, err := mock.LocalStateQueryResult([]int{42 + i})
		require.NoError(t, err)
		entries = append(
			entries,
			mock.LocalStateQueryAcquire(point),
			mock.LocalStateQueryAcquired(),
			eraQuery,
			eraResponse,
			epochQuery,
			epochResponse,
			mock.LocalStateQueryRelease(),
		)
	}
	entries = append(entries, mock.LocalStateQueryDone())
	peer := mock.NewConnection(mock.ProtocolRoleClient, entries).(*mock.Connection)
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	conn, err := ouroboros.New(
		ouroboros.WithConnection(peer),
		ouroboros.WithNetworkMagic(mock.MockNetworkMagic),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	t.Cleanup(
		func() { require.NoError(t, conn.Close(context.Background())); <-conn.ErrorChan() },
	)
	_, err = queryPinnedLedgerContext(conn, nil)
	require.Error(t, err)
	for i, point := range points {
		got, err := queryPinnedLedgerContext(conn, &point)
		require.NoError(t, err)
		require.Equal(
			t,
			pinnedLedgerContext{Epoch: uint64(42 + i), Era: uint64(6 + i)},
			got,
		)
	}
	require.NoError(
		t,
		conn.LocalStateQuery().Client.SendMessage(lsq.NewMsgDone()),
	)
	select {
	case err, ok := <-peer.ErrorChan():
		require.False(t, ok, "conversation failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("pinned context conversation did not finish")
	}
}

func TestPinnedClockContextKeepsLosslessRepliesInOneAcquisition(t *testing.T) {
	t.Parallel()
	point := pcommon.NewPoint(10, bytes.Repeat([]byte{0xaa}, 32))
	start := lsq.SystemStartResult{
		Year:        *big.NewInt(2026),
		Day:         1,
		Picoseconds: *big.NewInt(1234567890123),
	}
	history := []any{
		[]any{
			[]any{uint64(0), uint64(0), uint64(0)},
			[]any{uint64(500000000000000), uint64(500), uint64(1)},
			[]any{uint64(500), uint64(1000), []any{uint64(1)}, uint64(40)},
		},
	}
	type reply struct {
		query  []any
		result any
	}
	replies := []reply{
		{
			[]any{
				lsq.QueryTypeBlock,
				[]any{
					lsq.QueryTypeHardFork,
					[]any{lsq.QueryTypeHardForkCurrentEra},
				},
			},
			6,
		},
		{
			[]any{
				lsq.QueryTypeBlock,
				[]any{
					lsq.QueryTypeShelley,
					[]any{6, []any{lsq.QueryTypeShelleyEpochNo}},
				},
			},
			[]int{0},
		},
		{[]any{lsq.QueryTypeSystemStart}, start},
		{
			[]any{
				lsq.QueryTypeBlock,
				[]any{
					lsq.QueryTypeHardFork,
					[]any{lsq.QueryTypeHardForkEraHistory},
				},
			},
			history,
		},
	}
	entries := []mock.ConversationEntry{
		mock.ConversationEntryHandshakeRequestGeneric,
		mock.ConversationEntryHandshakeNtCResponse,
		mock.LocalStateQueryAcquire(point),
		mock.LocalStateQueryAcquired(),
	}
	for _, reply := range replies {
		query, err := mock.LocalStateQueryQuery(reply.query)
		require.NoError(t, err)
		result, err := mock.LocalStateQueryResult(reply.result)
		require.NoError(t, err)
		entries = append(entries, query, result)
	}
	entries = append(
		entries,
		mock.LocalStateQueryRelease(),
		mock.LocalStateQueryDone(),
	)
	peer := mock.NewConnection(mock.ProtocolRoleClient, entries).(*mock.Connection)
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	conn, err := ouroboros.New(
		ouroboros.WithConnection(peer),
		ouroboros.WithNetworkMagic(mock.MockNetworkMagic),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	t.Cleanup(
		func() { require.NoError(t, conn.Close(context.Background())); <-conn.ErrorChan() },
	)
	_, err = queryPinnedClockContext(conn, nil)
	require.Error(t, err)
	got, err := queryPinnedClockContext(conn, &point)
	require.NoError(t, err)
	require.Equal(t, pinnedLedgerContext{Epoch: 0, Era: 6}, got.Context)
	var decodedStart lsq.SystemStartResult
	_, err = cbor.Decode(got.Clock.SystemStartCBOR, &decodedStart)
	require.NoError(t, err)
	require.Equal(t, "2026", decodedStart.Year.String())
	require.EqualValues(t, 1, decodedStart.Day)
	require.Equal(t, "1234567890123", decodedStart.Picoseconds.String())
	expectedHistory, err := cbor.Encode(history)
	require.NoError(t, err)
	require.Equal(t, expectedHistory, got.Clock.EraHistoryCBOR)
	require.NoError(
		t,
		conn.LocalStateQuery().Client.SendMessage(lsq.NewMsgDone()),
	)
	select {
	case err, ok := <-peer.ErrorChan():
		require.False(t, ok, "clock conversation failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("clock conversation did not finish")
	}
}
