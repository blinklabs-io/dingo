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
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type observingTachysStakeDB struct {
	ledgerdb.LedgerDB
	afterRead func(ledgerdb.Txn)
}

func (db observingTachysStakeDB) GetPoolStakeSnapshotsByEpoch(
	epoch uint64,
	snapshotType string,
	txn ledgerdb.Txn,
) ([]*models.PoolStakeSnapshot, error) {
	rows, err := db.LedgerDB.GetPoolStakeSnapshotsByEpoch(epoch, snapshotType, txn)
	if err == nil {
		db.afterRead(txn)
	}
	return rows, err
}

func TestTachysPoolsIgnoreZeroStakeBuckets(t *testing.T) {
	t.Parallel()

	var positiveID, zeroID common.PoolKeyHash
	positiveID[0] = 1
	zeroID[0] = 2
	pools, err := tachysPoolsFromStakeDistribution(map[string]uint64{
		hex.EncodeToString(positiveID[:]): 9,
		hex.EncodeToString(zeroID[:]):     0,
	}, 9)
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, positiveID, pools[0].ID)
	require.Equal(t, uint64(9), pools[0].Stake)
}

func TestTachysPoolsRejectMismatchedSnapshotTotal(t *testing.T) {
	t.Parallel()

	var poolID common.PoolKeyHash
	poolID[0] = 1
	_, err := tachysPoolsFromStakeDistribution(map[string]uint64{
		hex.EncodeToString(poolID[:]): 9,
	}, 10)
	require.ErrorContains(t, err, "total mismatch")
}

// A consensus publication that lands while the distribution is being read
// says nothing about the header, so verification must defer rather than
// report an unavailable stake snapshot, which hard-rejects once the ledger
// apply cursor has reached the header's slot.
func TestTachysEligibilityDefersWhenContextChangesDuringLoad(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	db := fxOpenDB(t)
	snapshotEpoch := praos.StakeSnapshotEpoch(epochID)
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{
			markSnapshot(t, snapshotEpoch, ssPool1Hex, oneTrillion),
		},
		nil,
	))
	require.NoError(t, seedDB(t, db).SaveEpochSummary(
		epochSummary(snapshotEpoch, oneTrillion),
		nil,
	))
	ls := &LedgerState{db: db, currentEpoch: models.Epoch{EpochId: epochID}}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	initial := ls.loadConsensusSnapshot()
	var pinnedAtRead, releaseObserved bool
	ls.ldb = observingTachysStakeDB{
		LedgerDB: ls.ledgerDB(),
		afterRead: func(txn ledgerdb.Txn) {
			pinnedAtRead = ls.pinOf(txn) != nil
			if txn != nil {
				txn.OnFinish(func() {
					releaseObserved = ls.pinOf(txn) == nil
					ls.Lock()
					ls.currentEpoch.EpochId++
					ls.publishSnapshotsLocked()
					ls.Unlock()
				})
			}
		},
	}
	block := &envelopeTestBlock{header: &envelopeTestHeader{
		era:  babbage.EraBabbage,
		slot: 300,
	}}

	err := ls.verifyTachysLeaderEligibility(
		t.Context(),
		block,
		epochID,
		ls.epochCacheSnapshot(),
		electingSnapshot{},
		make([]byte, common.Blake2b256Size),
	)
	require.Error(t, err)
	require.True(t, IsHeaderVerificationDeferred(err), err)
	require.NotErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
	require.True(t, pinnedAtRead, "the stake read must use a pinned view")
	require.True(t, releaseObserved, "the publication must follow pin release")
	require.Greater(t, ls.loadConsensusSnapshot().contextGeneration,
		initial.contextGeneration)
	require.Empty(t, ls.tachysDistributions, "discard the superseded distribution")
}

// A snapshot recapture that commits between the pool stake read and the total
// read does not reach a distribution being loaded: both come from the capture
// the load started on.
func TestTachysDistributionReadsOneCaptureAcrossRecapture(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	db := fxOpenDB(t)
	snapshotEpoch := praos.StakeSnapshotEpoch(epochID)
	ls := newPoolDistr2Ledger(t, db)
	capture := func(stake uint64) {
		t.Helper()
		txn := ls.ledgerDB().Begin(t.Context(), true)
		defer func() { require.NoError(t, txn.Rollback()) }()
		require.NoError(t, ls.ledgerDB().SavePoolStakeSnapshots(
			[]*models.PoolStakeSnapshot{
				markSnapshot(t, snapshotEpoch, ssPool1Hex, stake),
			},
			txn,
		))
		require.NoError(t, ls.ledgerDB().SaveEpochSummary(
			epochSummary(snapshotEpoch, stake),
			txn,
		))
		require.NoError(t, txn.Commit())
	}
	capture(oneTrillion)
	ls.currentEpoch = models.Epoch{EpochId: epochID}
	ls.publishSnapshotsLocked()
	base := ls.ledgerDB()
	var recaptured bool
	ls.ldb = observingTachysStakeDB{
		LedgerDB: base,
		afterRead: func(txn ledgerdb.Txn) {
			require.NotNil(t, ls.pinOf(txn))
			capture(2 * oneTrillion)
			recaptured = true
		},
	}

	distribution, err := ls.TachysDistribution(t.Context(), snapshotEpoch)
	require.NoError(t, err)
	require.True(t, recaptured)
	require.Equal(t, uint64(oneTrillion), distribution.TotalStake())
	pools := distribution.Pools()
	require.Len(t, pools, 1)
	require.Equal(t, uint64(oneTrillion), pools[0].Stake)
	liveTotal, err := base.GetTotalActiveStake(snapshotEpoch, "mark", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2*oneTrillion), liveTotal)
}
