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
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// archiveServesBlobStore stands in for a Bark archive that never saw this
// node's rollback: a GetBlock that misses locally is answered with the block
// at point, with metadata ID 0 as an archive reports it. GetBlockLocal is the
// local-only probe and never falls through.
type archiveServesBlobStore struct {
	blob.BlobStore
	point ocommon.Point
	cbor  []byte
}

func (s *archiveServesBlobStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	cbor, metadata, err := s.BlobStore.GetBlock(txn, slot, hash)
	if errors.Is(err, types.ErrBlobKeyNotFound) &&
		slot == s.point.Slot && string(hash) == string(s.point.Hash) {
		return s.cbor, types.BlockMetadata{Type: 1, Height: 2}, nil
	}
	return cbor, metadata, err
}

func (s *archiveServesBlobStore) GetBlockLocal(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	return s.BlobStore.GetBlock(txn, slot, hash)
}

// retireFixtureTip drops the fixture's current block from the primary chain
// as a peer rollback does, then lets an archive keep serving it. It returns
// the retired block's point.
func retireFixtureTip(t *testing.T, f *chainsyncRollbackFixture) ocommon.Point {
	t.Helper()
	point := f.currentTip.Point
	require.NoError(t, f.ls.chain.Rollback(context.Background(), f.ancestorTip.Point))
	f.ls.db.SetBlobStore(&archiveServesBlobStore{
		BlobStore: f.ls.db.Blob(),
		point:     point,
		cbor:      chainsyncFixtureBlockCbor,
	})

	return point
}

// The archive answers a by-point read for a block the chain retired, with ID
// 0, while the local-only read refuses it. This is the premise of the
// callers' membership predicate.
func TestRetiredBlockServedByArchiveIsNotLocal(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	point := retireFixtureTip(t, f)

	block, err := database.BlockByPoint(t.Context(), f.ls.db, point)
	require.NoError(t, err)
	require.Zero(t, block.ID)

	_, err = database.BlockIDByPointLocal(f.ls.db, point)
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	onChain, err := f.ls.primaryChainContainsPointLocal(point)
	require.NoError(t, err)
	require.False(t, onChain)
}

// The apply check refuses a candidate a rollback retired even though an
// archive still serves it.
func TestBlockApplyRefusesRetiredCandidateServedByArchive(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	candidate := retireFixtureTip(t, f)
	require.NoError(t, f.ls.db.SetTip(f.ancestorTip, nil))
	f.ls.currentTip = f.ancestorTip

	called := false
	err := f.ls.submitBlockApplyDBTxn(
		t.Context(), f.ancestorTip, candidate, "",
		func(ledgerdb.Txn) error {
			called = true
			return nil
		},
	)
	require.ErrorIs(t, err, errStaleChainIterator)
	require.False(t, called)
}

// A rollover that is not gated on a membership check reaches the same apply
// check, so it refuses a retired boundary candidate too.
func TestUngatedRolloverApplyRefusesRetiredCandidate(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	boundary := retireFixtureTip(t, f)
	require.NoError(t, f.ls.db.SetTip(f.ancestorTip, nil))
	f.ls.currentTip = f.ancestorTip

	err := f.ls.withRollbackBoundary(func() error {
		return f.ls.submitBlockApplyDBTxn(
			t.Context(), f.ancestorTip, boundary, "",
			func(ledgerdb.Txn) error { return nil },
		)
	})
	require.ErrorIs(t, err, errStaleChainIterator)
}

// A tip whose body expired locally keeps its metadata and block index entry,
// so it still counts as on the chain and the apply check admits it.
func TestBlockApplyAdmitsExpiredCandidateOnChain(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	expirePrimaryChainBlock(t, f.ls, f.currentTip.Point)

	called := false
	err := f.ls.submitBlockApplyDBTxn(
		t.Context(), f.currentTip, f.currentTip.Point, "",
		func(ledgerdb.Txn) error {
			called = true
			return nil
		},
	)
	require.NoError(t, err)
	require.True(t, called)
}

// An entry stored with local ID 0 is not a chain block, so the apply check
// refuses it.
func TestBlockApplyRefusesCandidateWithLocalIDZero(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	zero := ocommon.NewPoint(30, testHashBytes("id-zero-block"))
	require.NoError(t, f.ls.db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		return txn.BlobStore().SetBlock(
			txn.Blob(), zero.Slot, zero.Hash,
			chainsyncFixtureBlockCbor, 0, 1, 3, f.currentTip.Point.Hash,
		)
	}))

	called := false
	err := f.ls.submitBlockApplyDBTxn(
		t.Context(), f.currentTip, zero, "",
		func(ledgerdb.Txn) error {
			called = true
			return nil
		},
	)
	require.ErrorIs(t, err, errStaleChainIterator)
	require.False(t, called)
}

// A stale chain iterator rollback keeps the ledger tip only when the tip is
// on the current chain. A tip the chain retired takes the rollback branch even
// when an archive still serves its block.
func TestStaleIteratorRollbackIgnoresArchiveForRetiredLedgerTip(t *testing.T) {
	t.Parallel()

	f := newChainsyncRollbackFixture(t)
	retireFixtureTip(t, f)
	require.NoError(t, f.ls.chain.AddRawBlocks(
		context.Background(),
		[]chain.RawBlock{{
			Slot:        30,
			Hash:        testHashBytes("replacement-block"),
			BlockNumber: 2,
			Type:        1,
			PrevHash:    f.ancestorTip.Point.Hash,
			Cbor:        chainsyncFixtureBlockCbor,
		}},
	))

	err := f.ls.processChainIteratorRollback(
		t.Context(), f.ancestorTip.Point, nil,
	)
	require.ErrorIs(t, err, errRestartLedgerPipeline)
	require.Equal(t, f.ancestorTip, f.ls.currentTip)
}
