//go:build linux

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

package experiment

import (
	"context"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

func TestReadMempoolSnapshotUsesOneAtomicProtocolPopulation(t *testing.T) {
	t.Parallel()
	for _, count := range []uint32{0, 1, 2} {
		t.Run(string(rune('0'+count)), func(t *testing.T) {
			t.Parallel()
			tx := []byte{0x84, 0xa0, 0xa0, 0xf5, 0xf6}
			entries := []mock.ConversationEntry{
				mock.ConversationEntryHandshakeRequestGeneric, mock.ConversationEntryHandshakeNtCResponse,
				mock.LocalTxMonitorAcquire(), mock.LocalTxMonitorAcquired(456),
				mock.LocalTxMonitorGetSizes(), mock.LocalTxMonitorReplyGetSizes(1000, 204, count),
			}
			if count > 0 {
				entries = append(
					entries,
					mock.LocalTxMonitorNextTx(),
					mock.LocalTxMonitorReplyNextTx(6, tx),
				)
			}
			entries = append(
				entries,
				mock.LocalTxMonitorNextTx(),
				mock.LocalTxMonitorReplyNextTx(0, nil),
				mock.LocalTxMonitorRelease(),
				mock.LocalTxMonitorDone(),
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
			origin := time.Now()
			sample := MempoolSample{}
			err = readMempoolSnapshot(conn.LocalTxMonitor().Client, origin, &sample)
			if count == 2 {
				require.ErrorContains(t, err, "ended before")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, uint32(204), sample.SizeBytes)
			require.Equal(t, count, sample.Count)
			require.Equal(t, uint32(1000), sample.CapacityBytes)
			require.GreaterOrEqual(t, sample.AcquireEndNS, sample.AcquireStartNS)
			require.Nil(t, sample.AcquiredSlot)
			if count > 0 {
				require.Equal(t, [][]byte{tx}, sample.Transactions)
			} else {
				require.Empty(t, sample.Transactions)
			}
			require.NoError(t, conn.LocalTxMonitor().Client.Stop(t.Context()))
			select {
			case err, ok := <-peer.ErrorChan():
				require.False(t, ok, "conversation failed: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("mempool conversation did not complete")
			}
		})
	}
}

func TestMempoolSamplingRejectsUnspecifiedOrOverlappingReadBudget(t *testing.T) {
	t.Parallel()
	require.NoError(t, (MempoolSampling{PeriodNS: 10, ReadTimeoutNS: 5}).Validate())
	for _, p := range []MempoolSampling{{}, {PeriodNS: 10}, {ReadTimeoutNS: 5}, {PeriodNS: -1, ReadTimeoutNS: 1}, {PeriodNS: 10, ReadTimeoutNS: 11}} {
		require.Error(t, p.Validate())
	}
}
