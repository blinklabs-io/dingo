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

package badgerutxo_test

import (
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// TestChunkedBatchSnapshotAndSummaryReadsSeeTheSetBeforeIt holds a chunked
// batch between transactions, after its pool stake snapshot rows have
// committed, and reads the snapshot row and the epoch summary. Both return
// without waiting, and show the set as it was before the batch; once the batch
// ends they show it after.
func TestChunkedBatchSnapshotAndSummaryReadsSeeTheSetBeforeIt(t *testing.T) {
	t.Parallel()
	const (
		summaryEpoch = 5
		snapEpoch    = 7
		snapType     = "mark"
		snapPools    = 4000
	)
	pool := func(i int) []byte {
		return binary.BigEndian.AppendUint32(nil, uint32(i)) //nolint:gosec
	}
	betweenChunks, resume := make(chan struct{}), make(chan struct{})
	var s *badgerutxo.Store
	var before uint64
	paused := false
	s = storeWithMemtable(
		t,
		t.TempDir(),
		chunkMemtable,
		badgerutxo.WithAggregator(
			func([]byte) ([]byte, uint64, bool) {
				if !paused && s.DurableVersionForTest() > before {
					paused = true
					close(betweenChunks)
					<-resume
				}
				return nil, 0, false
			},
		),
	)
	defer s.Close()
	bootstrap(t, s, point(0, 0))
	_, err := s.ApplyLedgerBatch(nil, badgerutxo.LedgerBatch{
		Summaries: []badgerutxo.SummaryRow{
			{Epoch: summaryEpoch, Value: []byte("old")},
		},
	})
	require.NoError(t, err)
	before = s.DurableVersionForTest()

	ops := make([]badgerutxo.SnapshotOp, snapPools)
	for i := range ops {
		ops[i] = badgerutxo.SnapshotOp{
			Kind: badgerutxo.SnapshotPut,
			Row: badgerutxo.SnapshotRow{
				Epoch: snapEpoch, Type: snapType, Pool: pool(i),
				Value: []byte("new"),
			},
		}
	}
	changes := bigChanges(chunkPoints, chunkPerPoint)
	tip := changes[len(changes)-1].Point
	applied := make(chan error, 1)
	go func() {
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			Changes:     changes,
			SnapshotOps: ops,
			Summaries: []badgerutxo.SummaryRow{
				{Epoch: summaryEpoch, Value: []byte("new")},
			},
		})
		applied <- err
	}()
	released := false
	release := func() {
		if !released {
			released = true
			close(resume)
		}
	}
	defer release()
	select {
	case <-betweenChunks:
	case err := <-applied:
		t.Fatalf("the batch ended before a second transaction: %v", err)
	}

	type snapResult struct {
		row *badgerutxo.SnapshotRow
		err error
	}
	type summaryResult struct {
		row   badgerutxo.SummaryRow
		found bool
		err   error
	}
	snapRead := make(chan snapResult, 1)
	summaryRead := make(chan summaryResult, 1)
	// The reads run on the real store while the batch is held between
	// transactions; each is expected to finish without the batch ending.
	go func() {
		// Pool 0 is in a transaction the batch has committed already when
		// the batch is held.
		row, err := s.SnapshotRowFor(snapEpoch, snapType, pool(0))
		snapRead <- snapResult{row, err}
	}()
	go func() {
		row, found, err := s.Summary(summaryEpoch)
		summaryRead <- summaryResult{row, found, err}
	}()
	snapGot := testutil.RequireReceive(
		t, snapRead, testutil.AsyncWait,
		"the snapshot row read waited for the chunked batch",
	)
	require.NoError(t, snapGot.err)
	require.Nil(t, snapGot.row, "a mid-batch read saw part of the batch")
	summaryGot := testutil.RequireReceive(
		t, summaryRead, testutil.AsyncWait,
		"the summary read waited for the chunked batch",
	)
	require.NoError(t, summaryGot.err)
	require.True(t, summaryGot.found)
	require.Equal(t, []byte("old"), summaryGot.row.Value)

	release()
	require.NoError(t, <-applied)
	row, err := s.SnapshotRowFor(snapEpoch, snapType, pool(0))
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, []byte("new"), row.Value)
	sum, found, err := s.Summary(summaryEpoch)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte("new"), sum.Value)
}
