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

package snapshot

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// stakeInputRecorder records how a capture saves its stake inputs.
type stakeInputRecorder struct {
	ledgerdb.LedgerDB
	setEpochs []uint64
	setRows   [][]*models.RewardStakeInput
	rowSaves  int
}

func (r *stakeInputRecorder) DeleteRewardOutputsForEpoch(
	uint64, ledgerdb.Txn,
) error {
	return nil
}

func (r *stakeInputRecorder) DeleteRewardInputsForEpoch(
	uint64, ledgerdb.Txn,
) error {
	return nil
}

func (r *stakeInputRecorder) SaveRewardPoolInputs(
	[]*models.RewardPoolInput, ledgerdb.Txn,
) error {
	return nil
}

func (r *stakeInputRecorder) SaveRewardStakeInputs(
	[]*models.RewardStakeInput, ledgerdb.Txn,
) error {
	r.rowSaves++
	return nil
}

func (r *stakeInputRecorder) SaveRewardStakeInputSet(
	epoch uint64, rows []*models.RewardStakeInput, _ ledgerdb.Txn,
) error {
	r.setEpochs = append(r.setEpochs, epoch)
	r.setRows = append(r.setRows, rows)
	return nil
}

// The boundary capture hands the epoch's whole stake set to the store as a
// set, so a store can keep only what changed; a deferred capture writes none.
func TestCaptureSavesStakeInputsAsASet(t *testing.T) {
	t.Parallel()
	m := &Manager{}
	bundle := &rewardStateBundle{
		snapshot:    &models.RewardSnapshot{},
		stakeInputs: []*models.RewardStakeInput{{Epoch: 9}},
	}

	rec := &stakeInputRecorder{}
	require.NoError(t, m.saveRewardStateInputRows(9, bundle, false, rec, nil))
	require.Equal(t, []uint64{9}, rec.setEpochs)
	require.Equal(t, [][]*models.RewardStakeInput{bundle.stakeInputs}, rec.setRows)
	require.Zero(t, rec.rowSaves)

	rec = &stakeInputRecorder{}
	require.NoError(t, m.saveRewardStateInputRows(9, bundle, true, rec, nil))
	require.Empty(t, rec.setEpochs)
	require.Zero(t, rec.rowSaves)
}
