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
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// gatedDRepPowerScan is the CIP-0163 gated voting power summed over each
// DRep's delegators: every active account delegating to it whose
// expiration_epoch is unset or not before expiryEpoch, its reward plus its
// current reward_live_stake UTxO total. A DRep with such a delegator lacking a
// live row is in incomplete, keyed as drepVotingPowerFromLiveStake keys it.
func gatedDRepPowerScan(
	t testing.TB,
	store *Store,
	filterCol string,
	values []any,
	expiryEpoch uint64,
) (*drepLiveStakeTotals, map[string]struct{}) {
	t.Helper()
	totals := &drepLiveStakeTotals{
		byCredential: map[string]uint64{},
		byType:       map[uint64]uint64{},
	}
	incomplete := map[string]struct{}{}
	args := append([]any{models.RewardStakeCalculationVersion}, values...)
	args = append(args, expiryEpoch)
	cast := store.pendingCreditCastType()
	rows, err := store.writeDB.Query(store.dialect.Rebind(`
SELECT a.drep, a.drep_type,
       COALESCE(SUM(COALESCE(CAST(rls.utxo_stake AS `+cast+`), 0)
           + COALESCE(CAST(a.reward AS `+cast+`), 0)), 0),
       SUM(CASE WHEN rls.id IS NULL THEN 1 ELSE 0 END)
FROM account a
LEFT JOIN reward_live_stake rls
  ON rls.credential_tag = a.credential_tag
 AND rls.staking_key = a.staking_key
 AND rls.calculation_version = ?
WHERE a.`+filterCol+` IN (`+bindPlaceholders(len(values))+`)
  AND a.active = TRUE
  AND (a.expiration_epoch = 0 OR a.expiration_epoch >= ?)
GROUP BY a.drep, a.drep_type`), args...)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var drep []byte
		var drepType, stake, missing int64
		require.NoError(t, rows.Scan(&drep, &drepType, &stake, &missing))
		if missing > 0 {
			if filterCol == "drep_type" {
				incomplete[strconv.FormatInt(drepType, 10)] = struct{}{}
			} else {
				incomplete[string(drep)] = struct{}{}
			}
			continue
		}
		if drepType <= 1 {
			totals.byCredential[models.NewStakeCredentialRef(
				uint8(drepType), drep, //nolint:gosec
			).MapKey()] += uint64(stake) //nolint:gosec
		}
		totals.byType[uint64(drepType)] += uint64(stake) //nolint:gosec
	}
	require.NoError(t, rows.Err())
	return totals, incomplete
}

func dropZeroValues[K comparable](m map[K]uint64) map[K]uint64 {
	out := make(map[K]uint64, len(m))
	for k, v := range m {
		if v != 0 {
			out[k] = v
		}
	}
	return out
}

// expiringTablesMatchRebuild requires the maintained drep_expiring_power and
// drep_expiring_pending_credit rows to equal what a rebuild from the account,
// live stake and reward output rows makes of them. Rows that sum to zero carry
// nothing for a read and are ignored.
func expiringTablesMatchRebuild(t *testing.T, store *Store, step string) {
	t.Helper()
	read := func() (map[string]string, map[string]int64) {
		power := map[string]string{}
		rows, err := store.writeDB.Query(`SELECT drep_type, drep, expiration_epoch, power, missing FROM drep_expiring_power`)
		require.NoError(t, err, step)
		for rows.Next() {
			var typ, exp, p, m int64
			var drep []byte
			require.NoError(t, rows.Scan(&typ, &drep, &exp, &p, &m), step)
			if p != 0 || m != 0 {
				power[fmt.Sprintf("%d/%x/%d", typ, drep, exp)] = fmt.Sprintf("%d/%d", p, m)
			}
		}
		require.NoError(t, rows.Close(), step)
		pending := map[string]int64{}
		rows, err = store.writeDB.Query(`SELECT epoch, drep_type, drep, expiration_epoch, amount FROM drep_expiring_pending_credit`)
		require.NoError(t, err, step)
		for rows.Next() {
			var epoch, typ, exp, amount int64
			var drep []byte
			require.NoError(t, rows.Scan(&epoch, &typ, &drep, &exp, &amount), step)
			if amount != 0 {
				pending[fmt.Sprintf("%d/%d/%x/%d", epoch, typ, drep, exp)] = amount
			}
		}
		require.NoError(t, rows.Close(), step)
		return power, pending
	}
	gotPower, gotPending := read()
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			name := store.dialect.Name()
			statements := append(
				migrations.DRepExpiringPowerRebuildSQL(name),
				migrations.DRepExpiringPendingRebuildSQL(name, 0)...,
			)
			for _, statement := range statements {
				if _, err := db.ExecContext(ctx, store.dialect.Rebind(statement)); err != nil {
					return err
				}
			}
			return nil
		}), step)
	wantPower, wantPending := read()
	require.Equal(t, wantPower, gotPower, step+": drep_expiring_power")
	require.Equal(t, wantPending, gotPending, step+": drep_expiring_pending_credit")
}

// TestGatedDRepVotingPowerMatchesTheDelegatorScan drives a random history of
// delegations, stake moves, reward credits and withdrawals, unfolded reward
// outputs and their rounds, witness renewals, the one-time activation stamp
// and its reset, deregistrations and account rollbacks through the store's
// writers, and after every step requires the gated voting-power read, for
// gates before, inside and after the accounts' expirations, to equal the sum
// over each DRep's unexpired delegators.
func TestGatedDRepVotingPowerMatchesTheDelegatorScan(t *testing.T) {
	t.Parallel()
	testGatedDRepVotingPowerScenario(t, newMigratedSQLiteStore(t), 1)
}

func testGatedDRepVotingPowerScenario(t *testing.T, store *Store, seed uint64) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(seed, 7041)) //nolint:gosec // deterministic test history
	dreps := [][]byte{
		[]byte("drep-a-credential-28-bytes-aaaa"),
		[]byte("drep-b-credential-28-bytes-bbbb"),
		[]byte("drep-c-credential-28-bytes-cccc"),
	}
	const accounts = 24
	gates := []uint64{1, 3, 5, 7, 9, 11, 30}
	ref := func(n int) models.StakeCredentialRef {
		return models.NewStakeCredentialRef(0, powerKey(n))
	}
	randomDRep := func() ([]byte, uint64) {
		switch k := rng.IntN(6); k {
		case 0, 1, 2:
			return dreps[k], uint64(k % 2)
		case 3:
			return nil, models.DrepTypeAlwaysAbstain
		case 4:
			return nil, models.DrepTypeAlwaysNoConfidence
		default:
			return nil, 0
		}
	}
	credValues := []any{dreps[0], dreps[1], dreps[2]}
	typeValues := []any{
		uint64(models.DrepTypeAlwaysAbstain),
		uint64(models.DrepTypeAlwaysNoConfidence),
	}
	credRefs := []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, dreps[0]),
		models.NewStakeCredentialRef(1, dreps[1]),
		models.NewStakeCredentialRef(0, dreps[2]),
	}
	check := func(step string) {
		t.Helper()
		expiringTablesMatchRebuild(t, store, step)
		for _, gate := range gates {
			name := fmt.Sprintf("%s, gate %d", step, gate)
			for _, tc := range []struct {
				col    string
				values []any
			}{{"drep", credValues}, {"drep_type", typeValues}} {
				want, wantIncomplete := gatedDRepPowerScan(t, store, tc.col, tc.values, gate)
				got, gotIncomplete, err := store.drepVotingPowerFromLiveStake(
					ctx, store.writeDB, tc.col, tc.values, gate,
				)
				require.NoError(t, err, name)
				require.Equal(t, wantIncomplete, gotIncomplete, name+" incomplete by "+tc.col)
				if tc.col == "drep" {
					require.Equal(t, dropZeroValues(want.byCredential),
						dropZeroValues(got.byCredential), name+" by credential")
				} else {
					require.Equal(t, dropZeroValues(want.byType),
						dropZeroValues(got.byType), name+" by type")
				}
				wantCred, wantType := gatedPendingDRepCreditScan(
					t, store, gate, tc.col, tc.values,
				)
				gotCred, gotType, err := store.pendingDRepCreditsFor(
					ctx, store.writeDB, gate, tc.col, tc.values,
				)
				require.NoError(t, err, name)
				require.Equal(t, dropZeroValues(wantCred), dropZeroValues(gotCred),
					name+" pending by credential")
				require.Equal(t, dropZeroValues(wantType), dropZeroValues(gotType),
					name+" pending by type")
			}
			// The public reads add the pending credits to the base power.
			gotBatch, err := store.GetDRepVotingPowerBatch(credRefs, gate, nil)
			require.NoError(t, err, name)
			gotByType, err := store.GetDRepVotingPowerByType(
				[]uint64{models.DrepTypeAlwaysAbstain, models.DrepTypeAlwaysNoConfidence},
				gate, nil,
			)
			require.NoError(t, err, name)
			wantBatch := map[string]uint64{}
			wantByType := map[uint64]uint64{}
			for _, tc := range []struct {
				col    string
				values []any
			}{{"drep", credValues}, {"drep_type", typeValues}} {
				base, incomplete := gatedDRepPowerScan(t, store, tc.col, tc.values, gate)
				cred, byType := gatedPendingDRepCreditScan(t, store, gate, tc.col, tc.values)
				if tc.col == "drep" {
					for _, ref := range credRefs {
						if _, ok := incomplete[string(ref.Key)]; ok {
							continue
						}
						wantBatch[ref.MapKey()] = base.byCredential[ref.MapKey()] + cred[ref.MapKey()]
					}
					continue
				}
				for _, typ := range []uint64{
					models.DrepTypeAlwaysAbstain, models.DrepTypeAlwaysNoConfidence,
				} {
					if _, ok := incomplete[strconv.FormatUint(typ, 10)]; ok {
						continue
					}
					wantByType[typ] = base.byType[typ] + byType[typ]
				}
			}
			require.Equal(t, dropZeroValues(wantBatch), dropZeroValues(gotBatch),
				name+" public batch read")
			require.Equal(t, dropZeroValues(wantByType), dropZeroValues(gotByType),
				name+" public by-type read")
		}
	}
	certSlot := uint64(100)
	delegate := func(n int, active bool, drep []byte, drepType uint64) {
		t.Helper()
		certSlot++
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(n), certSlot,
					certificateAccountState{active: active, drep: drep, drepType: drepType})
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
				store.dialect.Rebind(`INSERT INTO vote_delegation (staking_key, credential_tag, drep, drep_type, added_slot) VALUES (?, 0, ?, ?, ?)`),
				powerKey(n), drep, drepType, certSlot)
			require.NoError(t, err)
		}
	}

	for n := 1; n <= accounts; n++ {
		drep, drepType := randomDRep()
		acct := models.Account{
			StakingKey: powerKey(n), Drep: drep, DrepType: drepType,
			Active: true, AddedSlot: uint64(10 + n),
			ExpirationEpoch: uint64(rng.IntN(4)) * uint64(rng.IntN(10)),
		}
		require.NoError(t, store.CreateAccount(nil, &acct))
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(
					ctx, db, ref(n), uint64(20+n), int64(1000*n),
				)
			}))
	}
	check("accounts created")

	var outputs []*models.RewardAccountOutput
	for n := 1; n <= accounts; n++ {
		outputs = append(outputs,
			pendingOutput(n, 5, uint64(100*n), true, 500),
			pendingOutput(n, 6, uint64(7*n), n%3 != 0, 600),
		)
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))
	check("unfolded outputs and a credited round")

	randomRefs := func() []models.StakeCredentialRef {
		var refs []models.StakeCredentialRef
		for range 1 + rng.IntN(6) {
			refs = append(refs, ref(1+rng.IntN(accounts)))
		}
		return refs
	}
	for step := range 40 {
		n := 1 + rng.IntN(accounts)
		var name string
		switch op := rng.IntN(10); op {
		case 0, 1:
			epoch := uint64(1 + rng.IntN(12))
			refs := randomRefs()
			require.NoError(t, store.RenewAccountExpirations(refs, epoch, nil))
			name = fmt.Sprintf("renewed %d credentials to %d", len(refs), epoch)
		case 2:
			drep, drepType := randomDRep()
			delegate(n, true, drep, drepType)
			name = fmt.Sprintf("account %d re-delegated", n)
		case 3:
			require.NoError(t, store.withWriteTransaction(nil,
				func(db queryer, ctx context.Context) error {
					return store.refreshRewardLiveStakeAggregateDelta(
						ctx, db, ref(n), certSlot, int64(rng.IntN(500)),
					)
				}))
			name = fmt.Sprintf("account %d stake moved", n)
		case 4:
			certSlot++
			require.NoError(t, store.AddAccountRewardByCredential(
				0, powerKey(n), uint64(1+rng.IntN(50)), certSlot,
				[]byte(fmt.Sprintf("credit-%d", step)), nil,
			))
			name = fmt.Sprintf("account %d credited", n)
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
			delegate(n, false, nil, 0)
			name = fmt.Sprintf("account %d deregistered", n)
		case 8:
			require.NoError(t, store.AddAppliedRewardCreditRound(
				models.RewardCreditRound{SnapshotEpoch: 6, BoundarySlot: 600}, nil,
			))
			require.NoError(t, store.FoldPendingRewardAccountOutputs(0, powerKey(n), nil))
			name = fmt.Sprintf("second round credited, account %d folded", n)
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

// TestGatedDRepVotingPowerReadsMaintainedTotals requires the gated
// voting-power read to answer from drep_voting_power less the
// drep_expiring_power rows expired before the gate, not from the delegators'
// rows.
func TestGatedDRepVotingPowerReadsMaintainedTotals(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	for n, acct := range map[int]models.Account{
		1: {StakingKey: powerKey(1), Drep: drep, DrepType: 0, Active: true, Reward: 5},
		2: {StakingKey: powerKey(2), Drep: drep, DrepType: 0, Active: true, Reward: 7, ExpirationEpoch: 4},
		3: {StakingKey: powerKey(3), DrepType: models.DrepTypeAlwaysAbstain, Active: true, Reward: 3, ExpirationEpoch: 2},
		4: {StakingKey: powerKey(4), DrepType: models.DrepTypeAlwaysAbstain, Active: true, Reward: 11, ExpirationEpoch: 9},
	} {
		require.NoError(t, store.CreateAccount(nil, &acct))
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(ctx, db,
					models.NewStakeCredentialRef(0, powerKey(n)), 5, int64(100*n))
			}))
	}
	ref := models.NewStakeCredentialRef(0, drep)
	read := func(gate uint64) (uint64, uint64) {
		t.Helper()
		got, err := store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, gate, nil)
		require.NoError(t, err)
		byType, err := store.GetDRepVotingPowerByType([]uint64{models.DrepTypeAlwaysAbstain}, gate, nil)
		require.NoError(t, err)
		return got[ref.MapKey()], byType[models.DrepTypeAlwaysAbstain]
	}
	cred, abstain := read(5)
	require.Equal(t, uint64(105), cred, "account 2 expired before epoch 5")
	require.Equal(t, uint64(411), abstain, "account 3 expired before epoch 5")
	cred, abstain = read(2)
	require.Equal(t, uint64(105+207), cred)
	require.Equal(t, uint64(303+411), abstain)

	// Only the maintained rows change: an answer that follows them came from
	// the tables, not from re-summing the delegators.
	_, err := store.writeDB.Exec(`UPDATE drep_voting_power SET power = power + 1000`)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`UPDATE drep_expiring_power SET power = power + 10 WHERE expiration_epoch = 4`)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(`UPDATE drep_expiring_power SET power = power + 20 WHERE expiration_epoch = 2`)
	require.NoError(t, err)
	cred, abstain = read(5)
	require.Equal(t, uint64(105+1000-10), cred)
	require.Equal(t, uint64(411+1000-20), abstain)
	cred, abstain = read(2)
	require.Equal(t, uint64(105+207+1000), cred, "nothing expired before epoch 2")
	require.Equal(t, uint64(303+411+1000), abstain)
}

// gatedPendingDRepCreditScan is the gated pending credit total joined from
// each DRep's unexpired delegators' outputs.
func gatedPendingDRepCreditScan(
	t *testing.T,
	store *Store,
	expiryEpoch uint64,
	filterCol string,
	values []any,
) (map[string]uint64, map[uint64]uint64) {
	t.Helper()
	byCred, byType, err := store.pendingDRepCreditJoin(
		context.Background(), store.writeDB, expiryEpoch, filterCol, values,
	)
	require.NoError(t, err)
	return byCred, byType
}

// pendingDRepCreditJoin totals the pending rounds' spendable, unguarded outputs
// by the credited account's DRep delegation, for accounts whose filterCol
// (drep or drep_type) is one of values.
func (s *Store) pendingDRepCreditJoin(
	ctx context.Context,
	db queryer,
	expiryEpoch uint64,
	filterCol string,
	values []any,
) (map[string]uint64, map[uint64]uint64, error) {
	byCredential := make(map[string]uint64)
	byType := make(map[uint64]uint64)
	if len(values) == 0 {
		return byCredential, byType, nil
	}
	hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
	if err != nil {
		return nil, nil, fmt.Errorf("check pending reward credit outputs for DRep power: %w", err)
	}
	if !hasPending {
		return byCredential, byType, nil
	}
	fixedArgs := 0
	if expiryEpoch > 0 {
		fixedArgs++
	}
	chunkSize := s.dialect.ParameterLimit() - fixedArgs
	if chunkSize <= 0 {
		return nil, nil, fmt.Errorf("dialect parameter limit %d cannot fit pending DRep filters", s.dialect.ParameterLimit())
	}
	for start := 0; start < len(values); start += chunkSize {
		end := min(start+chunkSize, len(values))
		pendingExpr := s.pendingRewardCreditSubquery(
			"a.credential_tag", "a.staking_key",
		)
		args := make([]any, 0, end-start+1)
		args = append(args, values[start:end]...)
		expiry := ""
		if expiryEpoch > 0 {
			expiry = " AND (a.expiration_epoch = 0 OR a.expiration_epoch >= ?)"
			args = append(args, expiryEpoch)
		}
		// Driven from the DRep's delegators, with one indexed lookup of
		// each delegator's outputs, like the base voting-power query.
		query := `
SELECT a.drep, a.drep_type, SUM(` + pendingExpr + `)
FROM account a
WHERE a.` + filterCol + ` IN (` + bindPlaceholders(end-start) + `)
  AND a.active = TRUE` + expiry + `
GROUP BY a.drep, a.drep_type`
		if err := func() error {
			rows, err := db.QueryContext(
				ctx, s.dialect.Rebind(query), args...,
			)
			if err != nil {
				return fmt.Errorf("get pending drep credits: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var drep []byte
				var drepType, amount int64
				if err := rows.Scan(&drep, &drepType, &amount); err != nil {
					return err
				}
				if drepType < 0 || amount < 0 {
					return fmt.Errorf(
						"invalid pending drep credit type %d amount %d",
						drepType, amount,
					)
				}
				if drepType <= 1 {
					key := models.NewStakeCredentialRef(
						uint8(drepType), drep, //nolint:gosec
					).MapKey()
					byCredential[key] += uint64(amount)
				}
				byType[uint64(drepType)] += uint64(amount)
			}
			return rows.Err()
		}(); err != nil {
			return nil, nil, err
		}
	}
	return byCredential, byType, nil
}

// TestDeleteRewardOutputsForEpochClearsExpiringPendingCredit requires a
// clear-and-recompute of an epoch's reward outputs to leave the epoch's
// drep_expiring_pending_credit rows equal to its drep_pending_credit split, so
// a gated read of the credited round subtracts the expired part once.
func TestDeleteRewardOutputsForEpochClearsExpiringPendingCredit(t *testing.T) {
	t.Parallel()
	testDeleteRewardOutputsForEpochExpiring(t, newMigratedSQLiteStore(t))
}

func testDeleteRewardOutputsForEpochExpiring(t *testing.T, store *Store) {
	t.Helper()
	drep := []byte("drep-a-credential-28-bytes-aaaa")
	for n, acct := range map[int]models.Account{
		1: {StakingKey: powerKey(1), Drep: drep, Active: true, AddedSlot: 11},
		2: {StakingKey: powerKey(2), Drep: drep, Active: true, AddedSlot: 12, ExpirationEpoch: 3},
	} {
		require.NoError(t, store.CreateAccount(nil, &acct))
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.refreshRewardLiveStakeAggregateDelta(ctx, db,
					models.NewStakeCredentialRef(0, powerKey(n)), 20, 0)
			}))
	}
	outputs := []*models.RewardAccountOutput{
		pendingOutput(1, 5, 50, true, 500),
		pendingOutput(2, 5, 300, true, 500),
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.DeleteRewardOutputsForEpoch(5, nil))
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))
	ref := models.NewStakeCredentialRef(0, drep)
	got, err := store.GetDRepVotingPowerBatch([]models.StakeCredentialRef{ref}, 6, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(50), got[ref.MapKey()], "account 2 expired before epoch 6")
	// Compared last: the comparison rebuilds the tables it reads.
	expiringTablesMatchRebuild(t, store, "epoch 5 recomputed")
}
