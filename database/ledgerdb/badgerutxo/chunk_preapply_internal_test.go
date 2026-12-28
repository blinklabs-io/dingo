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

package badgerutxo

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

const preApplySummaryEpoch = 5

// preApplyStore opens a store holding one epoch summary and returns it.
func preApplyStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Bootstrap(
		ocommon.Point{Slot: 1, Hash: bytes.Repeat([]byte{1}, 32)},
		func(func(Output) error) error { return nil },
	))
	_, err = s.ApplyLedgerBatch(nil, LedgerBatch{
		Summaries: []SummaryRow{
			{Epoch: preApplySummaryEpoch, Value: []byte("old")},
		},
	})
	require.NoError(t, err)
	return s
}

type summaryResult struct {
	row   SummaryRow
	found bool
	err   error
}

func readSummary(s *Store) <-chan summaryResult {
	out := make(chan summaryResult, 1)
	go func() {
		row, found, err := s.Summary(preApplySummaryEpoch)
		out <- summaryResult{row, found, err}
	}()
	return out
}

// TestPreApplyReadBetweenGateAndViewIsServed starts a read after a chunked
// batch holds gate and before its pre-apply view is published. Once the view
// is published the read must finish while gate is still held.
func TestPreApplyReadBetweenGateAndViewIsServed(t *testing.T) {
	t.Parallel()
	s := preApplyStore(t)
	blocked := make(chan struct{}, 1)
	s.onReadBlocked = func() {
		select {
		case blocked <- struct{}{}:
		default:
		}
	}

	s.lockForChunked()
	var sn *snapshot
	defer func() {
		if sn == nil {
			s.gate.Unlock()
			s.viewMu.Unlock()
			return
		}
		s.endChunked(sn)
	}()
	res := readSummary(s)
	testutil.RequireReceive(
		t, blocked, testutil.AsyncWait,
		"the read did not reach its wait",
	)
	sn = s.openPreApplyView()
	got := testutil.RequireReceive(
		t, res, testutil.AsyncWait,
		"a read that began before the view was published waited for the batch",
	)
	require.NoError(t, got.err)
	require.True(t, got.found)
	require.Equal(t, []byte("old"), got.row.Value)
}

// TestPreApplyReadDuringViewCleanupIsServed starts a read while the batch
// drains a read that still holds its pre-apply view. The read must finish
// without waiting for that drain.
func TestPreApplyReadDuringViewCleanupIsServed(t *testing.T) {
	t.Parallel()
	s := preApplyStore(t)
	var blocked atomic.Int32
	s.onReadBlocked = func() { blocked.Add(1) }

	s.lockForChunked()
	sn := s.openPreApplyView()
	draining := make(chan struct{}, 1)
	sn.onReleaseWait = func() {
		select {
		case draining <- struct{}{}:
		default:
		}
	}

	inFlight, hold := make(chan struct{}), make(chan struct{})
	var holdOnce sync.Once
	releaseHold := func() { holdOnce.Do(func() { close(hold) }) }
	inFlightDone := make(chan error, 1)
	go func() {
		inFlightDone <- s.viewUnlessChunked(func(*badger.Txn) error {
			close(inFlight)
			<-hold
			return nil
		})
	}()
	cleaned := make(chan struct{})
	defer func() {
		releaseHold()
		<-cleaned
	}()
	testutil.RequireReceive(
		t, inFlight, testutil.AsyncWait, "the first read did not start",
	)
	go func() {
		defer close(cleaned)
		s.endChunked(sn)
	}()
	testutil.RequireReceive(
		t, draining, testutil.AsyncWait, "the cleanup did not start draining",
	)

	got := testutil.RequireReceive(
		t, readSummary(s), testutil.AsyncWait,
		"a read that began during the cleanup waited for it",
	)
	require.NoError(t, got.err)
	require.True(t, got.found)
	require.Equal(t, []byte("old"), got.row.Value)
	require.Zero(t, blocked.Load())

	releaseHold()
	require.NoError(t, testutil.RequireReceive(
		t, inFlightDone, testutil.AsyncWait, "the first read did not finish",
	))
}
