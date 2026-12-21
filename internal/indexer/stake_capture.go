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

// SaveRewardStakeInputSet stores the epoch's stake inputs as full
// reward_stake_input rows. On mainnet nearly every delegator's stake changes
// every epoch, so spans compress nothing while each one maintains six span
// indexes and closes a scattered row. The snapshot manager has already
// deleted the epoch's inputs when it saves the set, so adding the rows
// replaces it.
//
// indexedTipDB deliberately does not implement ledgerdb.RewardStakeCapture:
// an incremental capture needs the preceding set stored as spans, and a
// capture without a base reads every credential and saves through here.
func (db indexedTipDB) SaveRewardStakeInputSet(
	_ uint64,
	inputs []*models.RewardStakeInput,
	txn ledgerdb.Txn,
) error {
	return db.d.adapter.SaveRewardStakeInputs(inputs, txn)
}
