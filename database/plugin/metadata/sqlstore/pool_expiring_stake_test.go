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

package sqlstore

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// poolExpiringRows reads pool_expiring_stake, leaving out the rows that sum
// to zero, which carry nothing for a capture.
func poolExpiringRows(t *testing.T, store *Store, step string) map[string]string {
	t.Helper()
	rows, err := store.writeDB.Query(`SELECT pool_key_hash, expiration_epoch,
 utxo_stake, reward_stake, delegators, funded FROM pool_expiring_stake`)
	require.NoError(t, err, step)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var pool []byte
		var exp, utxo, reward, delegators, funded int64
		require.NoError(t, rows.Scan(&pool, &exp, &utxo, &reward, &delegators, &funded), step)
		if utxo != 0 || reward != 0 || delegators != 0 || funded != 0 {
			out[fmt.Sprintf("%x/%d", pool, exp)] = fmt.Sprint(utxo, reward, delegators, funded)
		}
	}
	require.NoError(t, rows.Err(), step)
	return out
}

// TestGatedPoolCaptureMatchesTheScan drives a random history of delegations,
// stake moves, reward credits, unfolded rounds, witness renewals, the
// activation stamp and its reset, deregistrations and account rollbacks
// through the store's writers. After every step pool_expiring_stake equals a
// rebuild, and for gates before, inside and after the expirations the
// capture base's pool totals equal the gated read of every credential summed
// per pool, the gated read of the credentials equals that read's rows, and
// the accounts the capture reads again when its gate moves cover every
// credential the move adds or removes.
func TestGatedPoolCaptureMatchesTheScan(t *testing.T) {
	t.Parallel()
	testGatedPoolCaptureScenario(t, newMigratedSQLiteStore(t), 1)
}

func testGatedPoolCaptureScenario(t *testing.T, store *Store, seed uint64) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(seed, 7041)) //nolint:gosec // deterministic test history
	pools := [][]byte{
		bytes.Repeat([]byte{0x71}, 28), bytes.Repeat([]byte{0x72}, 28),
		bytes.Repeat([]byte{0x73}, 28),
	}
	const accounts = 20
	gates := []uint64{0, 1, 3, 5, 7, 9, 30}
	refs := make([]models.StakeCredentialRef, 0, accounts)
	for n := 1; n <= accounts; n++ {
		refs = append(refs, models.NewStakeCredentialRef(0, powerKey(n)))
	}
	inputKey := func(in *models.RewardStakeInput) string {
		return fmt.Sprintf("%x/%d/%x", in.PoolKeyHash, in.CredentialTag, in.StakingKey)
	}
	check := func(step string) {
		t.Helper()
		got := poolExpiringRows(t, store, step)
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return migrations.RebuildPoolExpiringStake(ctx, db, store.dialect.Rebind)
			}), step)
		require.Equal(t, poolExpiringRows(t, store, step), got, step+": pool_expiring_stake")
		included := map[uint64]map[string]struct{}{}
		for _, gate := range gates {
			name := fmt.Sprintf("%s, gate %d", step, gate)
			scan, err := store.GetLiveStakeInputsForPools(pools, gate, nil)
			require.NoError(t, err, name)
			want := map[string]models.RewardPoolLiveStake{}
			wantRows := map[string]uint64{}
			included[gate] = map[string]struct{}{}
			for _, in := range scan {
				p := want[string(in.PoolKeyHash)]
				p.Stake += uint64(in.Stake)
				p.Delegators++
				if in.Stake > 0 {
					p.Funded++
				}
				want[string(in.PoolKeyHash)] = p
				wantRows[inputKey(in)] = uint64(in.Stake)
				included[gate][string(in.StakingKey)] = struct{}{}
			}
			db, txCtx, err := store.readDBFromTxn(nil)
			require.NoError(t, err, name)
			base, err := store.readRewardStakeCaptureBase(txCtx, db, 0, 0, int64(gate)) //nolint:gosec // a small gate
			require.NoError(t, err, name)
			gotPools := map[string]models.RewardPoolLiveStake{}
			for _, p := range base.Pools {
				gotPools[string(p.PoolKeyHash)] = models.RewardPoolLiveStake{
					Stake: p.Stake, Delegators: p.Delegators, Funded: p.Funded,
				}
			}
			require.Equal(t, want, gotPools, name+": pool totals")
			rows, err := store.GetLiveStakeInputsForCredentials(refs, gate, nil)
			require.NoError(t, err, name)
			gotRows := map[string]uint64{}
			for _, in := range rows {
				gotRows[inputKey(in)] = uint64(in.Stake)
			}
			require.Equal(t, wantRows, gotRows, name+": credential inputs")
		}
		for _, from := range gates {
			for _, to := range gates {
				moved := map[string]struct{}{}
				require.NoError(t, store.addGateMoved(ctx, store.writeDB,
					int64(from), int64(to), //nolint:gosec // small gates
					func(ref models.StakeCredentialRef) { moved[string(ref.Key)] = struct{}{} },
				))
				for key := range included[from] {
					if _, ok := included[to][key]; !ok {
						require.Contains(t, moved, key, "%s: gate %d to %d", step, from, to)
					}
				}
				for key := range included[to] {
					if _, ok := included[from][key]; !ok {
						require.Contains(t, moved, key, "%s: gate %d to %d", step, from, to)
					}
				}
			}
		}
	}
	certSlot := uint64(100)
	delegate := func(n int, active bool, pool []byte) {
		t.Helper()
		certSlot++
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(n), certSlot,
					certificateAccountState{active: active, pool: pool})
			}))
		registration := "stake_registration"
		if !active {
			registration = "stake_deregistration"
		}
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO `+registration+` (staking_key, credential_tag, added_slot) VALUES (?, 0, ?)`),
			powerKey(n), certSlot)
		require.NoError(t, err)
		if active {
			_, err = store.writeDB.Exec(
				store.dialect.Rebind(`INSERT INTO stake_delegation (staking_key, credential_tag, pool_key_hash, added_slot) VALUES (?, 0, ?, ?)`),
				powerKey(n), pool, certSlot)
			require.NoError(t, err)
		}
	}
	for n := 1; n <= accounts; n++ {
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: powerKey(n), Pool: pools[n%3], Active: true,
			AddedSlot:       uint64(10 + n),
			ExpirationEpoch: uint64(rng.IntN(3)) * uint64(1+rng.IntN(9)),
		}))
		if n%5 != 0 {
			require.NoError(t, store.withWriteTransaction(nil,
				func(db queryer, ctx context.Context) error {
					return store.refreshRewardLiveStakeAggregateDelta(
						ctx, db, refs[n-1], uint64(20+n), int64(1000*n),
					)
				}))
		}
	}
	check("accounts created")
	var outputs []*models.RewardAccountOutput
	for n := 1; n <= accounts; n += 2 {
		out := pendingOutput(n, 5, uint64(100*n), true, 500)
		out.PoolKeyHash = pools[n%3]
		outputs = append(outputs, out)
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))
	check("unfolded outputs and a credited round")

	for step := range 40 {
		n := 1 + rng.IntN(accounts)
		var name string
		switch op := rng.IntN(10); op {
		case 0, 1:
			epoch := uint64(1 + rng.IntN(12))
			renewed := []models.StakeCredentialRef{refs[n-1], refs[rng.IntN(accounts)]}
			require.NoError(t, store.RenewAccountExpirations(renewed, epoch, nil))
			name = fmt.Sprintf("renewed to %d", epoch)
		case 2:
			delegate(n, true, pools[rng.IntN(3)])
			name = fmt.Sprintf("account %d re-delegated", n)
		case 3:
			require.NoError(t, store.withWriteTransaction(nil,
				func(db queryer, ctx context.Context) error {
					return store.refreshRewardLiveStakeAggregateDelta(
						ctx, db, refs[n-1], certSlot, int64(rng.IntN(500)),
					)
				}))
			name = fmt.Sprintf("account %d stake moved", n)
		case 4:
			certSlot++
			name = fmt.Sprintf("account %d credited", n)
			// A rollback or deregistration can have removed the account.
			acct, err := store.GetAccountByCredential(0, powerKey(n), true, nil)
			require.NoError(t, err)
			if acct == nil || !acct.Active {
				name = fmt.Sprintf("account %d inactive, not credited", n)
				break
			}
			require.NoError(t, store.AddAccountRewardByCredential(
				0, powerKey(n), uint64(1+rng.IntN(50)), certSlot,
				[]byte(fmt.Sprintf("credit-%d", step)), nil,
			))
		case 5:
			epoch := uint64(2 + rng.IntN(10))
			_, err := store.StampAllActiveAccountExpirations(epoch, nil)
			require.NoError(t, err)
			name = fmt.Sprintf("activation stamp to %d", epoch)
		case 6:
			_, err := store.ResetAccountExpirationActivation(nil)
			require.NoError(t, err)
			name = "activation reset"
		case 7:
			delegate(n, false, nil)
			name = fmt.Sprintf("account %d deregistered", n)
		case 8:
			require.NoError(t, store.FoldPendingRewardAccountOutputs(0, powerKey(n), nil))
			name = fmt.Sprintf("account %d folded", n)
		default:
			slot := 100 + uint64(rng.IntN(int(certSlot-99)))
			require.NoError(t, store.RestoreAccountStateAtSlot(slot, nil))
			name = fmt.Sprintf("accounts rolled back to slot %d", slot)
		}
		check(fmt.Sprintf("step %d: %s", step, name))
	}
	require.NoError(t, store.RebuildRewardLiveStake(certSlot, nil))
	check("live stake rebuilt")
}

// A write inside a bracket can reach credentials the bracket does not name:
// a read barrier flushes the queued stake of every credential. Each of them
// is accounted for by a bracket of its own, so pool_expiring_stake and
// drep_expiring_power still equal a rebuild.
func TestNestedBracketAccountsForCredentialsOutsideTheOuterSet(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	pool := bytes.Repeat([]byte{0x71}, 28)
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	refs := []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, powerKey(1)),
		models.NewStakeCredentialRef(0, powerKey(2)),
	}
	for n := 1; n <= 2; n++ {
		slot := uint64(100 + n)
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: powerKey(n), Pool: pool, Drep: drep, Active: true,
			AddedSlot: slot, ExpirationEpoch: 4,
		}))
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO stake_registration (staking_key, credential_tag, added_slot) VALUES (?, 0, ?)`),
			powerKey(n), slot)
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			store.dialect.Rebind(`INSERT INTO stake_delegation (staking_key, credential_tag, pool_key_hash, added_slot) VALUES (?, 0, ?, ?)`),
			powerKey(n), pool, slot)
		require.NoError(t, err)
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(
					ctx, db, refs[n-1], slot+10, int64(1000*n),
				)
			}))
	}
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.trackDRepPower(ctx, db, refs[:1],
				func(ctx context.Context) error {
					return store.trackDRepPower(ctx, db, refs,
						func(ctx context.Context) error {
							return store.refreshRewardLiveStakeAggregateDelta(
								ctx, db, refs[1], 200, 500,
							)
						})
				})
		}))
	got := poolExpiringRows(t, store, "nested bracket")
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return migrations.RebuildPoolExpiringStake(ctx, db, store.dialect.Rebind)
		}))
	require.Equal(t, poolExpiringRows(t, store, "rebuilt"), got)
	expiringTablesMatchRebuild(t, store, "nested bracket")
}
