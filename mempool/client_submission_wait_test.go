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

package mempool

import (
	"context"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// fullPoolForTestTx returns a pool with no room for the test transaction,
// which one removal of its filler makes room for, and that transaction.
func fullPoolForTestTx(t *testing.T) (*Mempool, []byte) {
	t.Helper()
	txBytes := getTestTxBytes(t)
	size := retainedSize(t, txBytes)
	m := newTestMempoolWithCapacity(t, 2*size, 0, 1.0)
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	addMockTransactionsOfSize(t, m, 1, int(2*size-size/2))
	require.Less(t, m.AdmissionHeadroomBytes(), size)
	return m, txBytes
}

// cardano-node holds a client's submission while the mempool has no room for
// it and validates it once a block frees room; LocalTxSubmission has no
// "mempool full" answer. Client submissions, through node-to-client or an
// API, wait the same way.
func TestClientSubmissionWaitsForRoom(t *testing.T) {
	t.Parallel()
	for name, mark := range map[string]func(context.Context) context.Context{
		"api":            WithAPISubmission,
		"node-to-client": WithClientSubmission,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m, txBytes := fullPoolForTestTx(t)
			result := make(chan error, 1)
			go func() {
				result <- m.AddTransaction(
					mark(context.Background()),
					uint(conway.EraIdConway),
					txBytes,
				)
			}()
			require.Never(
				t,
				func() bool { return len(result) > 0 },
				100*time.Millisecond,
				5*time.Millisecond,
				"a full pool holds the client's submission",
			)

			m.RemoveTransaction("tx-sized-0")
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("submission was not admitted once room was freed")
			}
			require.Len(t, m.Transactions(), 1)
		})
	}
}

// A client that goes away releases its waiting submission.
func TestClientSubmissionWaitEndsWithContext(t *testing.T) {
	t.Parallel()
	m, txBytes := fullPoolForTestTx(t)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- m.AddTransaction(
			WithClientSubmission(ctx),
			uint(conway.EraIdConway),
			txBytes,
		)
	}()
	require.Never(
		t,
		func() bool { return len(result) > 0 },
		50*time.Millisecond,
		5*time.Millisecond,
	)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled submission did not return")
	}
	require.Len(t, m.Transactions(), 1)
}

// Peer relay keeps its own headroom wait ahead of admission, so an unmarked
// submission is still refused at once.
func TestPeerSubmissionRefusedWhenFull(t *testing.T) {
	t.Parallel()
	m, txBytes := fullPoolForTestTx(t)
	var full *MempoolFullError
	require.ErrorAs(
		t,
		m.AddTransaction(context.Background(), uint(conway.EraIdConway), txBytes),
		&full,
	)
}

// A transaction larger than the whole admission capacity can never fit, so
// waiting cannot help it; it is refused at once.
func TestClientSubmissionLargerThanCapacityRefused(t *testing.T) {
	t.Parallel()
	txBytes := getTestTxBytes(t)
	size := retainedSize(t, txBytes)
	m := newTestMempoolWithCapacity(t, size-1, 0, 1.0)
	defer m.Stop(context.Background())
	var full *MempoolFullError
	require.ErrorAs(
		t,
		m.AddTransaction(
			WithClientSubmission(context.Background()),
			uint(conway.EraIdConway),
			txBytes,
		),
		&full,
	)
}
