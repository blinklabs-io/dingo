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
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// bigOut is the i'th output of a synthetic run: unique across i, with a
// payload large enough to count towards the transaction's byte budget.
func bigOut(i uint32) badgerutxo.Output {
	var id [32]byte
	binary.BigEndian.PutUint32(id[:], i)
	return badgerutxo.Output{
		Ref:  badgerutxo.NewRef(id[:], 0),
		Cbor: make([]byte, 60),
	}
}

// bigChanges returns points blocks of perPoint outputs each, at slots
// 1..points.
func bigChanges(points, perPoint int) []badgerutxo.Change {
	changes := make([]badgerutxo.Change, 0, points)
	n := uint32(0)
	for p := range points {
		c := badgerutxo.Change{Point: point(uint64(p+1), byte(p%250+1))}
		for range perPoint {
			c.Added = append(c.Added, bigOut(n))
			n++
		}
		changes = append(changes, c)
	}
	return changes
}

func TestApplyBatchLargerThanOneTransactionApplies(t *testing.T) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"single-goroutine apply of 120k outputs at Badger's real "+
			"transaction limit; the small-budget chunk tests keep the "+
			"chunking under -race",
	)
	s := open(t, t.TempDir())
	defer s.Close()
	start := point(0, 0)
	bootstrap(t, s, start)
	// 400 blocks of 300 outputs is over Badger's per-transaction entry
	// budget for its default memtable.
	const points, perPoint = 400, 300
	changes := bigChanges(points, perPoint)
	tip := changes[len(changes)-1].Point
	res, err := s.ApplyBatch(&tip, changes)
	require.NoError(t, err)
	require.Empty(t, res.Missing)
	require.Empty(t, res.Duplicate)
	requireTip(t, s, tip)
	requireCount(t, s, points*perPoint)
	for _, i := range []uint32{0, 1, points*perPoint/2 + 7, points*perPoint - 1} {
		_, ok, err := s.Get(bigOut(i).Ref)
		require.NoError(t, err)
		require.True(t, ok)
	}
	// The journal reaches back through every block the chunks wrote.
	rb, err := s.Rollback(start)
	require.NoError(t, err)
	require.Len(t, rb.Removed, points*perPoint)
	requireCount(t, s, 0)
	requireTip(t, s, start)
}

const (
	chunkPoints   = 12
	chunkPerPoint = 10
	chunkMemtable = 128 << 10
)

// storeWithMemtable uses native Badger limits small enough to exercise
// chunking without a large fixture. Bootstrap initializes the ledger layout.
func storeWithMemtable(
	t *testing.T, dir string, memtable int64, options ...badgerutxo.Option,
) *badgerutxo.Store {
	t.Helper()
	s, err := badgerutxo.OpenWithBadgerOptionsForTest(
		chunkBadgerOptions(dir, memtable),
		options...,
	)
	require.NoError(t, err)
	return s
}

func chunkedStore(t *testing.T, dir string) *badgerutxo.Store {
	t.Helper()
	return storeWithMemtable(t, dir, chunkMemtable)
}

func chunkNonces(changes []badgerutxo.Change) []badgerutxo.Nonce {
	nonces := make([]badgerutxo.Nonce, 0, len(changes))
	for _, c := range changes {
		nonces = append(nonces, badgerutxo.Nonce{
			Point: c.Point,
			Nonce: []byte{byte(c.Point.Slot)},
		})
	}
	return nonces
}

func TestChunkedBatchCommitsTheRowsAndTipLast(t *testing.T) {
	t.Parallel()
	s := chunkedStore(t, t.TempDir())
	defer s.Close()
	start := point(0, 0)
	bootstrap(t, s, start)
	changes := bigChanges(chunkPoints, chunkPerPoint)
	tip := changes[len(changes)-1].Point
	before := s.DurableVersionForTest()
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Changes: changes,
		Nonces:  chunkNonces(changes),
	})
	require.NoError(t, err)
	requireBatchCommittedLast(t, s, before, changes[0].Point.Slot, chunkPoints)
	requireTip(t, s, tip)
	requireCount(t, s, chunkPoints*chunkPerPoint)
	ns, err := s.NoncesInSlotRange(0, tip.Slot+1)
	require.NoError(t, err)
	require.Len(t, ns, chunkPoints)
	_, failed, err := s.Failed()
	require.NoError(t, err)
	require.False(t, failed, "a finished batch leaves no failure mark")
	// Every point has its own journal record, whichever chunk wrote it.
	for _, c := range changes[:len(changes)-1] {
		has, err := s.HasJournalPoint(c.Point)
		require.NoError(t, err)
		require.True(t, has, "slot %d", c.Point.Slot)
	}
	mid := changes[5].Point
	_, err = s.Rollback(mid)
	require.NoError(t, err)
	requireTip(t, s, mid)
	requireCount(t, s, 6*chunkPerPoint)
}

func TestChunkedBatchStoppedBetweenChunksRewindsFromItsMark(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := chunkedStore(t, dir)
	start := point(0, 0)
	bootstrap(t, s, start)
	changes := bigChanges(chunkPoints, chunkPerPoint)
	tip := changes[len(changes)-1].Point
	require.NoError(t, s.Close())
	crashChunkBatch(t, dir, chunkMemtable, 1, &tip, badgerutxo.LedgerBatch{
		Changes: changes,
		Nonces:  chunkNonces(changes),
	})
	s = open(t, dir)
	defer s.Close()
	requireTip(t, s, start)
	n, err := s.Count()
	require.NoError(t, err)
	require.Positive(t, n, "the first chunk's outputs are in the store")
	require.Less(t, n, uint64(chunkPoints*chunkPerPoint))
	nonces, err := s.NoncesInSlotRange(0, tip.Slot+1)
	require.NoError(t, err)
	require.Empty(t, nonces, "the final transaction writes the nonces")
	slot, failed, err := s.Failed()
	require.NoError(t, err)
	require.True(t, failed)
	before, found, err := s.PointBefore(slot)
	require.NoError(t, err)
	require.True(
		t,
		found,
		"the chunk's journal records are at or past the mark",
	)
	require.Equal(t, start.Slot, before.Slot)
	// The tip is already the point before the batch, so the rewind has to
	// undo records that lie past the tip.
	_, err = s.Rollback(before)
	require.NoError(t, err)
	requireTip(t, s, start)
	requireCount(t, s, 0)
	_, ok, err := s.Get(bigOut(0).Ref)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestChunkedBatchKeepsAnEarlierFailureMark(t *testing.T) {
	t.Parallel()
	s := chunkedStore(t, t.TempDir())
	defer s.Close()
	bootstrap(t, s, point(0, 0))
	require.NoError(t, s.MarkFailed(0))
	changes := bigChanges(chunkPoints, chunkPerPoint)
	tip := changes[len(changes)-1].Point
	_, err := s.ApplyBatch(&tip, changes)
	require.NoError(t, err)
	slot, failed, err := s.Failed()
	require.NoError(t, err)
	require.True(t, failed)
	require.Zero(t, slot)
}

func TestChunkedBatchIsHiddenFromReadersUntilItEnds(t *testing.T) {
	t.Parallel()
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
				// The first chunk has committed, and the next one is
				// building its Badger transaction but has not tried to commit.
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
	before = s.DurableVersionForTest()
	blocked := make(chan struct{})
	s.OnReadBlockedForTest(func() { close(blocked) })
	changes := bigChanges(chunkPoints, chunkPerPoint)
	tip := changes[len(changes)-1].Point
	applied := make(chan error, 1)
	go func() {
		_, err := s.ApplyBatch(&tip, changes)
		applied <- err
	}()
	select {
	case <-betweenChunks:
	case err := <-applied:
		t.Fatalf("the batch ended before a second transaction: %v", err)
	case <-time.After(testutil.AsyncWait):
		close(resume)
		<-applied
		t.Fatal("the batch did not reach the next transaction")
	}

	type readResult struct {
		count uint64
		err   error
	}
	read := make(chan readResult, 1)
	go func() {
		count, err := s.Count()
		read <- readResult{count, err}
	}()
	// The read either waits for the batch, or runs to its end without one.
	select {
	case <-blocked:
	case result := <-read:
		close(resume)
		require.NoError(t, <-applied)
		t.Fatalf(
			"a mid-batch read finished with %d outputs: %v",
			result.count,
			result.err,
		)
	case <-time.After(testutil.AsyncWait):
		close(resume)
		<-applied
		t.Fatal("the read neither waited for the batch nor finished")
	}
	close(resume)
	require.NoError(t, <-applied)
	select {
	case result := <-read:
		require.NoError(t, result.err)
		require.EqualValues(t, chunkPoints*chunkPerPoint, result.count)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("the read did not complete once the batch ended")
	}
}

// largeOutputs makes each point's undo fit on its own, but the undo journal
// for all the points exceeds a Badger transaction's real byte limit. The
// planner reserves a fixed estimate for a removed output's previous value.
func largeOutputs(changes []badgerutxo.Change) []badgerutxo.Change {
	const bodySize = 16 << 10
	removals := make([]badgerutxo.Change, len(changes))
	for i, c := range changes {
		slot := changes[len(changes)-1].Point.Slot + c.Point.Slot
		removals[i].Point = point(slot, c.Point.Hash[0])
		for j, output := range c.Added {
			body := make([]byte, bodySize)
			copy(body, output.Cbor)
			changes[i].Added[j].Cbor = body
			removals[i].Removed = append(removals[i].Removed, output.Ref)
		}
	}
	return removals
}

func TestApplyBatchHalvesAPlanThatBadgerRefuses(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(t.TempDir(), badgerutxo.WithMemTableSize(8<<20))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(0, 0))
	const points, perPoint = 6, 30
	changes := bigChanges(points, perPoint)
	removals := largeOutputs(changes)
	seedTip := changes[len(changes)-1].Point
	_, err = s.ApplyBatch(&seedTip, changes)
	require.NoError(t, err)
	requireCount(t, s, points*perPoint)

	tip := removals[len(removals)-1].Point
	_, err = s.ApplyBatch(&tip, removals)
	require.NoError(t, err)
	requireTip(t, s, tip)
	requireCount(t, s, 0)

	_, err = s.Rollback(seedTip)
	require.NoError(t, err)
	requireTip(t, s, seedTip)
	requireCount(t, s, points*perPoint)
	restored, present, err := s.Get(changes[0].Added[0].Ref)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, changes[0].Added[0].Cbor, restored)
}
