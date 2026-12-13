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

package kupo

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// setIndexerTip commits tip as the IndexerDB tip, standing in for the writer
// applying a rollback or a new block between two reads of a stream.
func setIndexerTip(
	t *testing.T,
	adapter *NodeAdapter,
	db *database.Database,
	tip indexerdb.Tip,
) {
	t.Helper()
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return adapter.indexer.SetTip(tip, txn)
		},
	))
}

// createLedgerBlock stores a ledger block at the given block index, the
// position the ledger block index names it at.
func createLedgerBlock(
	t *testing.T,
	adapter *NodeAdapter,
	id uint64,
	slot uint64,
	hashByte byte,
) {
	t.Helper()
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		ID:     id,
		Slot:   slot,
		Hash:   bytes.Repeat([]byte{hashByte}, 32),
		Cbor:   []byte{0x80},
		Number: id,
		Type:   1,
	}, nil))
}

// drainMatches consumes the iterator and returns the rows read and the error
// that ended it.
func drainMatches(iter MatchIterator) (int, error) {
	rows := 0
	for {
		_, ok, err := iter.Next()
		if err != nil || !ok {
			return rows, err
		}
		rows++
	}
}

// openMatchesAtPageBoundary opens a stream and reads its whole first page,
// so the next Next call opens a new page snapshot.
func openMatchesAtPageBoundary(
	t *testing.T,
	adapter *NodeAdapter,
) MatchIterator {
	t.Helper()
	iter, err := adapter.Matches(
		t.Context(),
		MatchQuery{Pattern: "*", OldestFirst: true},
	)
	require.NoError(t, err)
	t.Cleanup(iter.Close)
	for range historyFixturePageSize {
		_, ok, err := iter.Next()
		require.NoError(t, err)
		require.True(t, ok)
	}
	return iter
}

// TestMatchStreamEndsWhenTheChainChangesBetweenPages pins that a later page
// snapshot on a different chain does not extend a response already sent under
// the first snapshot's checkpoint.
func TestMatchStreamEndsWhenTheChainChangesBetweenPages(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	for name, tip := range map[string]indexerdb.Tip{
		"replaced tip at the same slot": {
			Slot:        historyFixtureSlots,
			BlockNumber: historyFixtureSlots,
			Hash:        bytes.Repeat([]byte{0xdd}, 32),
		},
		"rolled back to a lower slot": {
			Slot:        historyFixtureSlots - 2,
			BlockNumber: historyFixtureSlots - 2,
			Hash:        bytes.Repeat([]byte{0xcc}, 32),
		},
		"advanced past an abandoned tip": {
			Slot:        historyFixtureSlots + 1,
			BlockNumber: historyFixtureSlots + 1,
			Hash:        bytes.Repeat([]byte{0xbb}, 32),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, db, _ := newHistoryFixture(
				t,
				func(int) lcommon.Address { return enterprise },
				0,
			)
			iter := openMatchesAtPageBoundary(t, adapter)
			setIndexerTip(t, adapter, db, tip)

			rows, err := drainMatches(iter)
			require.ErrorIs(t, err, ErrChainChanged)
			require.Zero(t, rows, "no row of the later pages may be served")
		})
	}
}

// TestMatchStreamRefusesRetryAfterChainChange pins that a rejected page
// snapshot is released and that a retried Next checks the chain again instead
// of reading rows through the refused snapshot.
func TestMatchStreamRefusesRetryAfterChainChange(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	adapter, db, _ := newHistoryFixture(
		t,
		func(int) lcommon.Address { return enterprise },
		0,
	)
	iter := openMatchesAtPageBoundary(t, adapter)
	setIndexerTip(t, adapter, db, indexerdb.Tip{
		Slot:        historyFixtureSlots - 2,
		BlockNumber: historyFixtureSlots - 2,
		Hash:        bytes.Repeat([]byte{0xcc}, 32),
	})

	_, _, err := iter.Next()
	require.ErrorIs(t, err, ErrChainChanged)
	require.Nil(t, iter.(*nodeMatchIterator).txn,
		"a refused page snapshot must be released")

	_, ok, err := iter.Next()
	require.ErrorIs(t, err, ErrChainChanged)
	require.False(t, ok)
}

// TestMatchStreamContinuesWhenTheOriginalTipRemainsCanonical is the control:
// a later snapshot whose tip is newer, with the first snapshot's tip block
// still canonical, is the same chain and the stream completes.
func TestMatchStreamContinuesWhenTheOriginalTipRemainsCanonical(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	adapter, db, keys := newHistoryFixture(
		t,
		func(int) lcommon.Address { return enterprise },
		0,
	)
	createLedgerBlock(t, adapter, database.BlockInitialIndex,
		historyFixtureSlots, 0xee)
	createLedgerBlock(t, adapter, database.BlockInitialIndex+1,
		historyFixtureSlots+1, 0xbb)
	iter := openMatchesAtPageBoundary(t, adapter)
	setIndexerTip(t, adapter, db, indexerdb.Tip{
		Slot:        historyFixtureSlots + 1,
		BlockNumber: historyFixtureSlots + 1,
		Hash:        bytes.Repeat([]byte{0xbb}, 32),
	})

	rows, err := drainMatches(iter)
	require.NoError(t, err)
	require.Equal(t, len(keys)-historyFixturePageSize, rows)
}

// TestMatchStreamEndsWhenTheNewTipIsNotCanonical pins that a newer snapshot tip
// the ledger block index does not hold ends the stream even while the original
// tip is still canonical: the indexer is on a fork that does not contain it.
func TestMatchStreamEndsWhenTheNewTipIsNotCanonical(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	adapter, db, _ := newHistoryFixture(
		t,
		func(int) lcommon.Address { return enterprise },
		0,
	)
	createLedgerBlock(t, adapter, database.BlockInitialIndex,
		historyFixtureSlots, 0xee)
	iter := openMatchesAtPageBoundary(t, adapter)
	setIndexerTip(t, adapter, db, indexerdb.Tip{
		Slot:        historyFixtureSlots + 1,
		BlockNumber: historyFixtureSlots + 1,
		Hash:        bytes.Repeat([]byte{0xbb}, 32),
	})

	rows, err := drainMatches(iter)
	require.ErrorIs(t, err, ErrChainChanged)
	require.Zero(t, rows)
}

// TestMatchStreamEndsWhenTheTipIndexEntryHoldsAnotherSlot pins that the block
// index entry is compared on slot as well as hash: an entry carrying the tip's
// hash at a different slot is not the tip.
func TestMatchStreamEndsWhenTheTipIndexEntryHoldsAnotherSlot(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	adapter, db, _ := newHistoryFixture(
		t,
		func(int) lcommon.Address { return enterprise },
		0,
	)
	createLedgerBlock(t, adapter, database.BlockInitialIndex,
		historyFixtureSlots, 0xee)
	// Re-point the first block index at the same hash one slot earlier.
	createLedgerBlock(t, adapter, database.BlockInitialIndex,
		historyFixtureSlots-1, 0xee)
	createLedgerBlock(t, adapter, database.BlockInitialIndex+1,
		historyFixtureSlots+1, 0xbb)
	iter := openMatchesAtPageBoundary(t, adapter)
	setIndexerTip(t, adapter, db, indexerdb.Tip{
		Slot:        historyFixtureSlots + 1,
		BlockNumber: historyFixtureSlots + 1,
		Hash:        bytes.Repeat([]byte{0xbb}, 32),
	})

	rows, err := drainMatches(iter)
	require.ErrorIs(t, err, ErrChainChanged)
	require.Zero(t, rows)
}

// TestMetadataNamesNoBlockBeyondTheCheckpoint drives Metadata itself: the
// ledger already stores a block past the IndexerDB tip, and a request whose
// first block at or after slot_no is that block is refused rather than
// answered with a block newer than the advertised checkpoint.
func TestMetadataNamesNoBlockBeyondTheCheckpoint(t *testing.T) {
	t.Parallel()

	enterprise := historyFixtureEnterprise(t)
	adapter, _, _ := newHistoryFixture(
		t,
		func(int) lcommon.Address { return enterprise },
		0,
	)
	createLedgerBlock(t, adapter, database.BlockInitialIndex,
		historyFixtureSlots+2, 0xaa)

	_, _, _, err := adapter.Metadata(
		t.Context(), historyFixtureSlots+1, nil,
	)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

// chainChangedNode fails the stream on its first read.
type chainChangedNode struct {
	mockNode
}

func (n *chainChangedNode) Matches(
	context.Context,
	MatchQuery,
) (MatchIterator, error) {
	return &chainChangedIterator{}, nil
}

type chainChangedIterator struct{ sliceMatchIterator }

func (*chainChangedIterator) Next() (Match, bool, error) {
	return Match{}, false, ErrChainChanged
}

// TestMatchesChainChangedBeforeHeadersIsRetryable pins that a chain change
// seen on the first read, before any header is sent, is a 503 and not a
// generic internal error.
func TestMatchesChainChangedBeforeHeadersIsRetryable(t *testing.T) {
	t.Parallel()

	rec := serve(
		t,
		newTestServer(&chainChangedNode{}),
		http.MethodGet,
		"/matches",
		nil,
	)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NotContains(t, rec.Body.String(), "internal server error")
}
