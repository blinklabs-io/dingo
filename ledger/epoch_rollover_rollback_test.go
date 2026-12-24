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
	"bytes"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type rolloverCommitObserver struct {
	ledgerdb.LedgerDB
	afterWrite func()
}

// GetTip observes the durable tip check used by both block-apply paths.
func (db rolloverCommitObserver) GetTip(txn ledgerdb.Txn) (ochainsync.Tip, error) {
	tip, err := db.LedgerDB.GetTip(txn)
	if err == nil && txn != nil && txn.IsReadWrite() {
		txn.AfterCommit(db.afterWrite)
	}
	return tip, err
}

func TestEpochRolloverRefusesBoundaryRemovedBeforeAdmission(t *testing.T) {
	t.Parallel()

	ls, _, firstShelley := newByronShelleyBoundaryLedger(t)
	byronTip := ls.Tip()
	byronEpoch := ls.CurrentEpoch()
	boundaryPoint := ocommon.NewPoint(
		firstShelley.SlotNumber(), firstShelley.Hash().Bytes(),
	)
	boundary, err := database.BlockByPoint(t.Context(), ls.db, boundaryPoint)
	require.NoError(t, err)
	boundaryDeferred := make(chan struct{})
	// Hold the production admission lock until the first successful write
	// transaction has deferred the boundary. The rollback below owns that lock.
	ls.rollbackMutex.Lock()
	release := sync.OnceFunc(ls.rollbackMutex.Unlock)
	defer release()
	observe := sync.OnceFunc(func() { close(boundaryDeferred) })
	ls.ldb = rolloverCommitObserver{
		LedgerDB:   ls.ledgerDB(),
		afterWrite: observe,
	}

	results := make(chan readChainResult, 1)
	done := make(chan struct{})
	results <- readChainResult{blocks: []gledger.Block{firstShelley}, done: done}
	close(results)
	processDone := make(chan error, 1)
	go func() {
		processDone <- ls.processBlocksFromSource(
			t.Context(),
			results,
			blockSourceOptions{gated: true},
		)
	}()
	testutil.RequireReceive(
		t,
		boundaryDeferred,
		testutil.AsyncWait,
		"boundary was not deferred",
	)
	// The peer drops the unapplied boundary and leaves the applied tip at
	// the same point, so comparing only tip hashes cannot detect the move.
	require.NoError(
		t,
		ls.chain.Rollback(t.Context(), byronTip.Point),
	)
	require.Equal(t, byronTip, ls.Tip())
	// A backend can retain an abandoned body without the primary index
	// entry. Make the point lookup succeed so it cannot mask the admission
	// check that the boundary is still on the primary chain.
	require.NoError(t, ls.db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		store := txn.BlobStore()
		if err := store.SetBlock(
			txn.Blob(), boundary.Slot, boundary.Hash, boundary.Cbor,
			boundary.ID, boundary.Type, boundary.Number, boundary.PrevHash,
		); err != nil {
			return err
		}
		return store.Delete(txn.Blob(), types.BlockBlobIndexKey(boundary.ID))
	}))
	retained, err := database.BlockByPoint(t.Context(), ls.db, boundaryPoint)
	require.NoError(t, err)
	require.Equal(t, boundary.ID, retained.ID)
	release()
	processErr := testutil.RequireReceive(
		t, processDone, testutil.AsyncWait, "block processing did not exit",
	)
	testutil.RequireReceive(
		t,
		done,
		testutil.AsyncWait,
		"read result was not completed",
	)

	epoch, err := ls.ledgerDB().GetLatestEpoch(nil)
	require.NoError(t, err)
	require.NotNil(t, epoch)
	require.Equal(
		t,
		byronEpoch,
		epoch.EpochId,
		"the removed boundary wrote durable epoch state",
	)
	require.Equal(
		t,
		byronEpoch,
		ls.CurrentEpoch(),
		"the removed boundary published epoch state",
	)
	require.Nil(t, ls.GetCurrentPParams())
	require.ErrorIs(t, processErr, errRestartLedgerPipeline)
}

func TestEpochRolloverExcludesRollbackThroughPublication(t *testing.T) {
	t.Parallel()

	byronBlocks := loadPreprodByronChain(t)
	ls, _, firstShelley := newUnseededByronShelleyBoundaryLedgerFromBlocks(
		t,
		loadPreprodNodeConfig(t),
		byronBlocks,
		loadBoundaryBlock(t, "preprod-shelley-first-86400.cbor", 2),
		3,
		64_800,
		21_600,
	)
	byronEpoch := ls.CurrentEpoch()
	ancestor := byronBlocks[len(byronBlocks)-2]
	ancestorPoint := ocommon.NewPoint(
		ancestor.SlotNumber(),
		ancestor.Hash().Bytes(),
	)
	require.NoError(
		t,
		ls.config.UtxoSet.ApplyUtxoChanges(&ancestorPoint, []UtxoEvent{{
			Added: []UtxoOutput{{
				Ref:  models.UtxoId{Hash: bytes.Repeat([]byte{0x03}, 32)},
				Cbor: boundaryOutputCbor(t, 1_000_000_000),
			}},
		}}),
	)
	require.NoError(t, seedBlockNonce(
		t,
		ls.db,
		ancestorPoint.Hash,
		ancestorPoint.Slot,
		bytes.Repeat([]byte{0x42}, 32),
		false,
		nil,
	))

	committed := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	holdPublication := sync.OnceFunc(func() {
		close(committed)
		<-resume
	})
	db := ls.ledgerDB()
	ls.ldb = rolloverCommitObserver{
		LedgerDB: db,
		afterWrite: func() {
			epoch, err := db.GetLatestEpoch(nil)
			if err != nil {
				t.Errorf("read committed epoch: %v", err)
				return
			}
			if epoch != nil && epoch.EpochId == byronEpoch+1 {
				holdPublication()
			}
		},
	}

	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{firstShelley}}
	close(results)
	processDone := make(chan error, 1)
	go func() {
		processDone <- ls.ledgerProcessBlocksFromSource(t.Context(), results)
	}()
	testutil.RequireReceive(
		t,
		committed,
		testutil.AsyncWait,
		"boundary did not commit",
	)

	epoch, err := ls.ledgerDB().GetLatestEpoch(nil)
	require.NoError(t, err)
	require.NotNil(t, epoch)
	require.Equal(
		t,
		byronEpoch+1,
		epoch.EpochId,
		"the boundary must already be durable",
	)
	require.Equal(
		t,
		byronEpoch,
		ls.CurrentEpoch(),
		"the boundary must still await publication",
	)
	if ls.rollbackMutex.TryLock() {
		ls.rollbackMutex.Unlock()
		t.Error(
			"rollback can enter between the boundary commit and publication",
		)
	}

	release()
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			processDone,
			testutil.AsyncWait,
			"boundary did not publish",
		),
	)
	require.Equal(t, byronEpoch+1, ls.CurrentEpoch())
	require.NoError(
		t,
		ls.rollbackChainAndStateDeferred(t.Context(), ancestorPoint, nil),
	)
	epoch, err = ls.ledgerDB().GetLatestEpoch(nil)
	require.NoError(t, err)
	require.NotNil(t, epoch)
	require.Equal(
		t,
		byronEpoch,
		epoch.EpochId,
		"rollback did not remove the boundary",
	)
	require.Equal(
		t,
		byronEpoch,
		ls.CurrentEpoch(),
		"rollback did not restore the published epoch",
	)
	require.Equal(t, eras.ByronEraDesc.Id, epoch.EraId)
	require.Nil(t, ls.GetCurrentPParams())
	require.Equal(t, ancestorPoint, ls.Tip().Point)
}
