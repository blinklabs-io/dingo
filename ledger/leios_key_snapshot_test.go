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
	"context"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestLedgerViewGetLeiosKeysUsesRequestedSnapshotAfterPoolRotation(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	OpenLiveSetForTest(t, db)
	poolKeyHash := bytes.Repeat([]byte{0x41}, 28)
	oldPublic := bytes.Repeat([]byte{0x51}, 96)
	oldProof := bytes.Repeat([]byte{0x61}, 48)
	newPublic := bytes.Repeat([]byte{0x52}, 96)
	newProof := bytes.Repeat([]byte{0x62}, 48)

	importPool := func(slot uint64, public, proof []byte) {
		t.Helper()
		record := &models.Pool{
			PoolKeyHash:             append([]byte(nil), poolKeyHash...),
			VrfKeyHash:              bytes.Repeat([]byte{0x71}, 32),
			LeiosKeyPublic:          append([]byte(nil), public...),
			LeiosKeyPossessionProof: append([]byte(nil), proof...),
		}
		registration := &models.PoolRegistration{
			PoolKeyHash:             append([]byte(nil), poolKeyHash...),
			VrfKeyHash:              bytes.Repeat([]byte{0x71}, 32),
			AddedSlot:               slot,
			Pledge:                  dbtypes.Uint64(1),
			Cost:                    dbtypes.Uint64(1),
			LeiosKeyPublic:          append([]byte(nil), public...),
			LeiosKeyPossessionProof: append([]byte(nil), proof...),
		}
		poolSeedRegistered(t, db, record.PoolKeyHash, registration)
	}

	importPool(50, oldPublic, oldProof)
	require.NoError(t, seedDB(t, db).SetEpoch(0, 6, nil, nil, nil, nil, 3, 1, 100, nil))
	require.NoError(t, seedDB(t, db).SetEpoch(100, 7, nil, nil, nil, nil, 3, 1, 100, nil))
	keyRegistrationEpoch := uint64(7)
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{{
			Epoch:                         8,
			SnapshotType:                  models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:                   append([]byte(nil), poolKeyHash...),
			TotalStake:                    dbtypes.Uint64(100),
			CapturedSlot:                  199,
			LeiosKeyPublic:                append([]byte(nil), oldPublic...),
			LeiosKeyPossessionProof:       append([]byte(nil), oldProof...),
			LeiosKeyRegistrationEpoch:     &keyRegistrationEpoch,
			CalculationVersion:            1,
			RewardAccountAutoVote:         models.PoolRewardAccountAutoVoteNone,
			RewardAccountAutoVoteResolved: true,
		}},
		nil,
	))

	// Rotate the live registration only after Mark[8] has frozen the old key.
	importPool(250, newPublic, newProof)
	var poolHash lcommon.PoolKeyHash
	copy(poolHash[:], poolKeyHash)
	current, err := seedDB(t, db).GetPools(t.Context(), []lcommon.PoolKeyHash{poolHash}, nil)
	require.NoError(t, err)
	require.Len(t, current, 1)
	require.Equal(t, newPublic, current[0].LeiosKeyPublic)

	for _, snapshotEpoch := range []uint64{26, 27, 28} {
		require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
			[]*models.PoolStakeSnapshot{{
				Epoch:                     snapshotEpoch,
				SnapshotType:              models.PoolStakeSnapshotTypeMark,
				PoolKeyHash:               append([]byte(nil), poolKeyHash...),
				TotalStake:                dbtypes.Uint64(100),
				LeiosKeyPublic:            append([]byte(nil), oldPublic...),
				LeiosKeyPossessionProof:   append([]byte(nil), oldProof...),
				LeiosKeyRegistrationEpoch: &keyRegistrationEpoch,
			}},
			nil,
		))
	}
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{{
			Epoch:                     9,
			SnapshotType:              models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:               append([]byte(nil), poolKeyHash...),
			TotalStake:                dbtypes.Uint64(100),
			LeiosKeyPublic:            append([]byte(nil), oldPublic...),
			LeiosKeyPossessionProof:   append([]byte(nil), oldProof...),
			LeiosKeyRegistrationEpoch: nil,
		}},
		nil,
	))
	txn := db.Transaction(context.Background(), false)
	defer txn.Release()
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
		},
	}
	attachTestLiveSet(t, ls)
	ls.consensus.Store(&consensusSnapshot{currentEra: eras.ShelleyEraDesc})
	ls.slotsPerKESPeriod.Store(ls.loadSlotsPerKESPeriod())
	view := ls.NewView(txn)
	keys, err := view.GetLeiosKeys(8, []lcommon.PoolKeyHash{poolHash})
	require.NoError(t, err)
	key := keys[hex.EncodeToString(poolKeyHash)]
	require.NotNil(t, key)
	require.Equal(t, oldPublic, key.PublicKey,
		"committee key must come from requested Mark[8], not live pool state")
	require.Equal(t, oldProof, key.PossessionProof)
	maxAgeEpochs, err := ls.maxLeiosKeyAgeEpochs()
	require.NoError(t, err)
	require.Equal(t, uint64(21), maxAgeEpochs)
	// The key age is judged against the committee epoch, which is the
	// snapshot epoch plus one. With registration epoch 7 and a max age of 21,
	// committee epoch 27 (Mark[26]) is the last keyed epoch.
	beforeExpiry, err := view.GetLeiosKeys(26, []lcommon.PoolKeyHash{poolHash})
	require.NoError(t, err)
	require.Contains(t, beforeExpiry, hex.EncodeToString(poolKeyHash))
	atExpiry, err := view.GetLeiosKeys(27, []lcommon.PoolKeyHash{poolHash})
	require.NoError(t, err)
	require.NotContains(t, atExpiry, hex.EncodeToString(poolKeyHash),
		"committee epoch 28 is registration epoch plus max key age")
	pastExpiry, err := view.GetLeiosKeys(28, []lcommon.PoolKeyHash{poolHash})
	require.NoError(t, err)
	require.NotContains(t, pastExpiry, hex.EncodeToString(poolKeyHash))
	unknownAge, err := view.GetLeiosKeys(9, []lcommon.PoolKeyHash{poolHash})
	require.NoError(t, err)
	require.NotContains(t, unknownAge, hex.EncodeToString(poolKeyHash),
		"the reference requires a known registration epoch to establish key eligibility")
}

func TestLedgerViewGetLeiosKeysReturnsKeyImportedWithoutProof(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	OpenLiveSetForTest(t, db)
	poolKeyHash := bytes.Repeat([]byte{0x41}, 28)
	public := bytes.Repeat([]byte{0x51}, 192)
	keyRegistrationEpoch := uint64(7)

	require.NoError(t, seedDB(t, db).SetEpoch(0, 6, nil, nil, nil, nil, 3, 1, 100, nil))
	require.NoError(t, seedDB(t, db).SetEpoch(100, 7, nil, nil, nil, nil, 3, 1, 100, nil))
	// A key read from a ledger state snapshot carries the epoch it was
	// registered in and no proof: the proof was checked at registration and
	// the state does not keep it.
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{{
			Epoch:                         8,
			SnapshotType:                  models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:                   append([]byte(nil), poolKeyHash...),
			TotalStake:                    dbtypes.Uint64(100),
			CapturedSlot:                  199,
			LeiosKeyPublic:                append([]byte(nil), public...),
			LeiosKeyRegistrationEpoch:     &keyRegistrationEpoch,
			CalculationVersion:            1,
			RewardAccountAutoVote:         models.PoolRewardAccountAutoVoteNone,
			RewardAccountAutoVoteResolved: true,
		}},
		nil,
	))

	txn := db.Transaction(context.Background(), false)
	defer txn.Release()
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
		},
	}
	attachTestLiveSet(t, ls)
	ls.consensus.Store(&consensusSnapshot{currentEra: eras.ShelleyEraDesc})
	ls.slotsPerKESPeriod.Store(ls.loadSlotsPerKESPeriod())
	var poolHash lcommon.PoolKeyHash
	copy(poolHash[:], poolKeyHash)
	keys, err := ls.NewView(txn).GetLeiosKeys(
		8,
		[]lcommon.PoolKeyHash{poolHash},
	)
	require.NoError(t, err)
	key := keys[hex.EncodeToString(poolKeyHash)]
	require.NotNil(t, key, "a key imported without a proof must reach the committee")
	require.Equal(t, public, key.PublicKey)
	require.Empty(t, key.PossessionProof)
}
