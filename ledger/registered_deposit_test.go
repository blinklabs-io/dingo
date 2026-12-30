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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// seedRetiringPoolWithoutDeposit is fxRetiringPool for a pool whose state
// holds no deposit.
func seedRetiringPoolWithoutDeposit(
	t testing.TB,
	db *database.Database,
	keyHash, rewardAccount []byte,
	regSlot, retireEpoch, retireSlot uint64,
) {
	t.Helper()
	reg := &models.PoolRegistration{
		PoolKeyHash:   bytes.Clone(keyHash),
		RewardAccount: bytes.Clone(rewardAccount),
		AddedSlot:     regSlot,
	}
	fxSeed(t, db, LedgerChanges{
		Pools: []PoolChange{
			{Slot: regSlot, State: PoolState{
				Pool:   bytes.Clone(keyHash),
				Params: CleanPoolRegistration(reg),
			}},
			{Slot: retireSlot, State: PoolState{
				Pool:          bytes.Clone(keyHash),
				Params:        CleanPoolRegistration(reg),
				RetiringEpoch: &retireEpoch,
			}},
		},
		PoolEvents: []PoolEventChange{
			{
				Pool:  bytes.Clone(keyHash),
				Event: PoolEvent{Slot: regSlot, Registration: reg},
			},
			{
				Pool: bytes.Clone(keyHash),
				Event: PoolEvent{
					Slot: retireSlot, RetiringEpoch: retireEpoch,
				},
			},
		},
	})
}

// A retiring pool whose set state has no deposit must fail the boundary
// rather than refund zero to its reward account.
func TestApplyPoolRetirementsFailsWithoutPoolDeposit(t *testing.T) {
	t.Parallel()

	ls, db, _ := newPoolreapTestLedger(t)
	const newEpoch = uint64(5)
	seedRetiringPoolWithoutDeposit(
		t, db, reapCred28(0xAB), reapCred28(0x12), 100, newEpoch, 200,
	)

	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyPoolRetirements(
			context.Background(), txn, newEpoch, 1_000,
			eras.ConwayEraDesc.Id,
		)
	})
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A registered DRep with no recorded deposit fails GetDRepState, in both the
// unrestricted and the credential-filtered form, rather than reporting zero.
func TestQueryDRepStateFailsWithoutDRepDeposit(t *testing.T) {
	t.Parallel()

	cred := drepRefundTestCredential(0xe5)
	for name, creds := range map[string][]lcommon.Credential{
		"unrestricted": nil,
		"filtered":     {cred},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			drepSeedRegistered(t, db, cred, nil, 100, true)
			ls := &LedgerState{db: db}
			attachTestLiveSet(t, ls)
			ls.currentPParams = &conway.ConwayProtocolParameters{
				DRepDeposit: 500_000_000,
			}
			ls.publishSnapshotsLocked()

			_, err := ls.queryShelleyDRepState(
				context.Background(), creds, QueryPoint{}, nil,
			)
			require.ErrorIs(t, err, ErrRegisteredDepositMissing)
		})
	}
}

// A registered stake account whose baseline has no deposit fails
// GetStakeDelegDeposits rather than reporting zero.
func TestQueryStakeDelegDepositsFailsWithoutAccountDeposit(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	key := reapCred28(0x31)
	ref := models.NewStakeCredentialRef(0, key)
	fxSeed(t, db, LedgerChanges{
		Accounts: []AccountChange{{Slot: 100, Account: models.Account{
			StakingKey: key, Active: true, AddedSlot: 100,
		}}},
		ImportBaselines: []ImportBaselineChange{{
			Slot:     100,
			Baseline: ImportBaseline{Ref: ref, Active: true, AddedSlot: 100},
		}},
	})
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)

	_, err := ls.queryShelleyStakeDelegDeposits(
		context.Background(),
		[]olocalstatequery.StakeCredential{{
			Tag:   uint64(0),
			Bytes: gledger.NewBlake2b224(key),
		}},
		QueryPoint{}, nil,
	)
	require.ErrorIs(t, err, ErrRegisteredDepositMissing)
}

// A registration certificate whose deposit could not be computed must stop
// block application; any other certificate may have no deposit.
func TestRequireCertificateDeposit(t *testing.T) {
	t.Parallel()

	zero := uint64(0)
	for name, tc := range map[string]struct {
		cert    lcommon.Certificate
		deposit *uint64
		wantErr bool
	}{
		"pool registration without deposit": {
			cert: &lcommon.PoolRegistrationCertificate{}, wantErr: true,
		},
		"stake registration without deposit": {
			cert: &lcommon.StakeRegistrationCertificate{}, wantErr: true,
		},
		"drep registration without deposit": {
			cert: &lcommon.RegistrationDrepCertificate{}, wantErr: true,
		},
		"registration with a zero deposit": {
			cert: &lcommon.StakeRegistrationCertificate{}, deposit: &zero,
		},
		"deregistration without deposit": {
			cert: &lcommon.StakeDeregistrationCertificate{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := requireCertificateDeposit(tc.cert, tc.deposit)
			if tc.wantErr {
				require.ErrorIs(t, err, ErrRegisteredDepositMissing)
				return
			}
			require.NoError(t, err)
		})
	}
}
