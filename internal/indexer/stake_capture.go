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

package indexer

import (
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
)

// The deriver's LedgerDB hands the snapshot manager the metadata store's
// stake capture, so the epoch-boundary capture reads the changed credentials.
var _ ledgerdb.RewardStakeCapture = indexedTipDB{}

// BeginRewardStakeCapture starts the capture in the store, which empties the
// dirty set, but hands back no base while the deferred-index cycle is open:
// the capture then reads every credential and saves through
// SaveRewardStakeInputSet as full rows. A stored full-row epoch is never a
// usable base, so the following captures of the cycle read in full as well.
func (db indexedTipDB) BeginRewardStakeCapture(
	epoch uint64,
	expiryEpoch uint64,
	txn ledgerdb.Txn,
) (*models.RewardStakeCaptureBase, error) {
	base, err := db.d.adapter.BeginRewardStakeCapture(epoch, expiryEpoch, txn)
	if err != nil || db.d.fullRowStakeInputs.Load() {
		return nil, err
	}
	return base, nil
}

// SaveRewardStakeInputSet stores the epoch's stake inputs as full
// reward_stake_input rows while the deferred indexes are dropped, and as
// spans otherwise. On mainnet nearly every delegator's stake changes every
// epoch, so spans compress nothing; while the credential-and-epoch index is
// dropped the full rows insert several times faster, but once it exists they
// are slower than spans. The snapshot manager has already
// deleted the epoch's inputs when it saves the set, so adding the rows
// replaces it.
func (db indexedTipDB) SaveRewardStakeInputSet(
	epoch uint64,
	inputs []*models.RewardStakeInput,
	txn ledgerdb.Txn,
) error {
	if db.d.fullRowStakeInputs.Load() {
		return db.d.adapter.SaveRewardStakeInputs(inputs, txn)
	}
	return db.LedgerDB.SaveRewardStakeInputSet(epoch, inputs, txn)
}

func (db indexedTipDB) GetLiveStakeInputsForCredentials(
	refs []models.StakeCredentialRef,
	expiryEpoch uint64,
	txn ledgerdb.Txn,
) ([]*models.RewardStakeInput, error) {
	return db.d.adapter.GetLiveStakeInputsForCredentials(refs, expiryEpoch, txn)
}

func (db indexedTipDB) GetLivePoolDelegators(
	pools [][]byte,
	txn ledgerdb.Txn,
) ([]models.StakeCredentialRef, error) {
	return db.d.adapter.GetLivePoolDelegators(pools, txn)
}

func (db indexedTipDB) GetOpenRewardStakeInputs(
	refs []models.StakeCredentialRef,
	txn ledgerdb.Txn,
) ([]*models.RewardStakeInput, error) {
	return db.d.adapter.GetOpenRewardStakeInputs(refs, txn)
}

func (db indexedTipDB) SaveRewardStakeInputDelta(
	epoch uint64,
	capturedSlot uint64,
	boundarySlot uint64,
	inputs []*models.RewardStakeInput,
	candidates []models.StakeCredentialRef,
	excludedPools [][]byte,
	txn ledgerdb.Txn,
) error {
	return db.d.adapter.SaveRewardStakeInputDelta(
		epoch, capturedSlot, boundarySlot, inputs, candidates,
		excludedPools, txn,
	)
}

func (db indexedTipDB) FinalizeRewardStakeCapture(
	epoch uint64,
	valid bool,
	sticky []models.StakeCredentialRef,
	txn ledgerdb.Txn,
) error {
	return db.d.adapter.FinalizeRewardStakeCapture(epoch, valid, sticky, txn)
}
