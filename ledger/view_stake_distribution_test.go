// Copyright 2025 Blink Labs Software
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
	"context"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/leios"
	"github.com/stretchr/testify/require"
)

// A Leios committee has a seat only for pools in the ledger's pool
// distribution, which holds a pool only when a credential delegates to it.
func TestGetStakeDistributionLeavesOutUndelegatedPools(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	funded := bytes.Repeat([]byte{0x04}, 28)
	delegatedEmpty := bytes.Repeat([]byte{0x03}, 28)
	undelegated := bytes.Repeat([]byte{0x01}, 28)
	uncounted := bytes.Repeat([]byte{0x02}, 28)
	const epoch = 8
	mark := func(
		poolKeyHash []byte, stake, delegators uint64,
	) *models.PoolStakeSnapshot {
		return &models.PoolStakeSnapshot{
			Epoch:              epoch,
			SnapshotType:       models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:        poolKeyHash,
			TotalStake:         dbtypes.Uint64(stake),
			DelegatorCount:     delegators,
			CalculationVersion: models.RewardStakeCalculationVersion,
		}
	}
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{
			mark(funded, 100, 2),
			mark(delegatedEmpty, 0, 1),
			mark(undelegated, 0, 0),
			// Stake implies a delegator, whatever the count says.
			mark(uncounted, 50, 0),
		},
		nil,
	))

	txn := db.Transaction(context.Background(), false)
	defer txn.Release()
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)
	dist, err := ls.NewView(txn).GetStakeDistribution(epoch)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{
		hex.EncodeToString(funded):         100,
		hex.EncodeToString(uncounted):      50,
		hex.EncodeToString(delegatedEmpty): 0,
	}, dist.PoolStakes)
	require.Equal(t, uint64(150), dist.TotalStake)

	// The undelegated pool has the lowest key hash, so it would win the
	// zero-stake tie for the last of these seats.
	committee, err := leios.ComputeCommittee(
		epoch+1, epoch, dist.PoolStakes, dist.TotalStake, 3,
	)
	require.NoError(t, err)
	last, ok := committee.Member(2)
	require.True(t, ok)
	require.Equal(t, delegatedEmpty, last.PoolKeyHash)
}
