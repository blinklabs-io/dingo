// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package governance

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type drepLoadCounter struct {
	ledgerdb.LedgerDB
	loads atomic.Int64
	mu    sync.Mutex
	seen  []int
}

func (c *drepLoadCounter) GetActiveDreps(
	ctx context.Context,
	txn ledgerdb.Txn,
) ([]*models.Drep, error) {
	c.loads.Add(1)
	dreps, err := c.LedgerDB.GetActiveDreps(ctx, txn)
	c.mu.Lock()
	c.seen = append(c.seen, len(dreps))
	c.mu.Unlock()
	return dreps, err
}

// The boundary snapshots expiries and counts voters from one DRep load;
// the voting state and its tally read the set twice more.
func TestProcessEpochBoundaryLoadsDRepsOnceForSnapshotAndCount(t *testing.T) {
	t.Parallel()

	const (
		prevEpoch = uint64(4)
		newEpoch  = uint64(5)
	)
	db, store := newTallyTestDB(t)
	seedNoConfidenceProposal(t, db, prevEpoch-2, prevEpoch)
	cred := testBytes(28, 0x81)
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		Credential:  cred,
		Active:      true,
		ExpiryEpoch: 20,
	}))
	seedDRepStake(
		t, store, testBytes(28, 0x83), cred,
		models.DrepTypeAddrKeyHash, 70, 0x84,
	)
	counter := &drepLoadCounter{LedgerDB: dbadapter.New(db)}
	txn := db.MetadataTxn(context.Background(), true)
	defer txn.Release()
	_, err := ProcessEpoch(context.Background(), &EpochInput{
		DB:           counter,
		Txn:          txn,
		PrevEpoch:    prevEpoch,
		NewEpoch:     newEpoch,
		BoundarySlot: newEpoch * 100,
		PParams:      conwayPParamsFixture(10),
		UpdateFn: func(
			pparams lcommon.ProtocolParameters,
			_ any,
		) (lcommon.ProtocolParameters, error) {
			return pparams, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, txn.Commit())
	require.Equal(t, int64(3), counter.loads.Load())
}

// A deferred Decide counts voters from its own snapshot, so a DRep registered
// after the boundary is counted, as before the boundary shared its load.
func TestDeferredRatifyCountsDRepRegisteredAfterBoundary(t *testing.T) {
	t.Parallel()

	const (
		prevEpoch = uint64(4)
		newEpoch  = uint64(5)
	)
	db, store := newTallyTestDB(t)
	seedNoConfidenceProposal(t, db, prevEpoch-2, prevEpoch)
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		Credential:  testBytes(28, 0x81),
		Active:      true,
		ExpiryEpoch: 20,
	}))
	counter := &drepLoadCounter{LedgerDB: dbadapter.New(db)}
	txn := db.MetadataTxn(context.Background(), true)
	defer txn.Release()
	out, err := ProcessEpoch(context.Background(), &EpochInput{
		DB:                       counter,
		Txn:                      txn,
		PrevEpoch:                prevEpoch,
		NewEpoch:                 newEpoch,
		BoundarySlot:             newEpoch * 100,
		PParams:                  conwayPParamsFixture(10),
		DeferRatification:        true,
		BoundarySPOStateDeferred: true,
		UpdateFn: func(
			pparams lcommon.ProtocolParameters,
			_ any,
		) (lcommon.ProtocolParameters, error) {
			return pparams, nil
		},
	})
	require.NoError(t, err)
	require.NotNil(t, out.Ratification)
	require.NoError(t, txn.Commit())
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		Credential:  testBytes(28, 0x82),
		Active:      true,
		ExpiryEpoch: 20,
	}))

	read := db.MetadataTxn(context.Background(), false)
	defer read.Release()
	counter.mu.Lock()
	counter.seen = nil
	counter.mu.Unlock()
	out.Ratification.SetBoundarySPOState(&SPOVotingState{})
	_, err = out.Ratification.Decide(context.Background(), read)
	require.NoError(t, err)
	counter.mu.Lock()
	defer counter.mu.Unlock()
	require.NotEmpty(t, counter.seen, "Decide loaded no DReps")
	for _, n := range counter.seen {
		require.Equal(t, 2, n, "Decide read DReps from outside its snapshot")
	}
}

// A deferred plan decided in the boundary transaction reuses the boundary's
// voter count instead of loading the DReps again, and one decided in another
// transaction still counts from its own snapshot.
func TestDeferredRatifyInBoundaryTxnReusesTheDRepCount(t *testing.T) {
	t.Parallel()

	const (
		prevEpoch = uint64(4)
		newEpoch  = uint64(5)
	)
	db, store := newTallyTestDB(t)
	seedNoConfidenceProposal(t, db, prevEpoch-2, prevEpoch)
	cred := testBytes(28, 0x81)
	require.NoError(t, store.CreateDrep(nil, &models.Drep{
		Credential: cred, Active: true, ExpiryEpoch: 20,
	}))
	seedDRepStake(
		t, store, testBytes(28, 0x83), cred,
		models.DrepTypeAddrKeyHash, 70, 0x84,
	)
	counter := &drepLoadCounter{LedgerDB: dbadapter.New(db)}
	txn := db.MetadataTxn(context.Background(), true)
	defer txn.Release()
	out, err := ProcessEpoch(context.Background(), &EpochInput{
		DB:                       counter,
		Txn:                      txn,
		PrevEpoch:                prevEpoch,
		NewEpoch:                 newEpoch,
		BoundarySlot:             newEpoch * 100,
		PParams:                  conwayPParamsFixture(10),
		DeferRatification:        true,
		BoundarySPOStateDeferred: true,
		UpdateFn: func(
			pparams lcommon.ProtocolParameters,
			_ any,
		) (lcommon.ProtocolParameters, error) {
			return pparams, nil
		},
	})
	require.NoError(t, err)
	require.NotNil(t, out.Ratification)
	out.Ratification.SetBoundarySPOState(&SPOVotingState{})
	_, err = out.Ratification.Decide(context.Background(), txn)
	require.NoError(t, err)
	require.NoError(t, txn.Commit())
	require.Equal(t, int64(3), counter.loads.Load(),
		"the snapshot load, the voting state and its tally")

	before := counter.loads.Load()
	read := db.MetadataTxn(context.Background(), false)
	defer read.Release()
	_, err = out.Ratification.Decide(context.Background(), read)
	require.NoError(t, err)
	require.Greater(t, counter.loads.Load(), before+1,
		"a Decide outside the boundary transaction recounts")
}
