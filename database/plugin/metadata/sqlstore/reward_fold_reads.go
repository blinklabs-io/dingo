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
	"database/sql"
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// A fold is a claim of unfolded reward credits followed by the credit of the
// same credentials. The claim reads each credential's account row and
// reward_live_stake row; the credit reads the same rows again. Claiming writes
// neither table, so the credit may use the claim's reads, provided nothing ran
// on the transaction in between. foldReads carries them across that gap.

// creditedAccount is the part of an active account row a reward credit reads.
// The reward balance stays text until the credit parses it, so a claim does
// not fail on a row only the credit would reject.
type creditedAccount struct {
	id        int64
	reward    sql.NullString
	pool      []byte
	addedSlot sql.NullInt64
	exp       int64
	// drep names the DRep row the account's delegation counts toward when
	// counts is set.
	drep   drepPowerKey
	counts bool
}

// foldPrior is a credential's reward_live_stake row as a claim read it. pool
// is the pool the row delegates to, as derived without parsing the amounts;
// err is the amounts' parse error, reported only to a credit that uses prior.
type foldPrior struct {
	prior liveStakePrior
	pool  []byte
	err   error
}

// foldReads holds the account and reward_live_stake rows a claim read, by
// credential MapKey. A nil entry records a credential read and found to have
// no row, which the credit must not read again either.
type foldReads struct {
	accounts map[string]*creditedAccount
	priors   map[string]*foldPrior
}

func newFoldReads() *foldReads {
	return &foldReads{
		accounts: make(map[string]*creditedAccount),
		priors:   make(map[string]*foldPrior),
	}
}

// takeAccount returns the account read for key and forgets it: the credit
// that uses it changes the row. read is false when key was not read.
func (r *foldReads) takeAccount(key string) (account *creditedAccount, read bool) {
	if r == nil {
		return nil, false
	}
	account, read = r.accounts[key]
	delete(r.accounts, key)
	return account, read
}

// takePrior is takeAccount for the reward_live_stake row.
func (r *foldReads) takePrior(key string) (prior *foldPrior, read bool) {
	if r == nil {
		return nil, false
	}
	prior, read = r.priors[key]
	delete(r.priors, key)
	return prior, read
}

// stashFoldReads keeps reads on txn for the next store call on it. A claim
// stashes what it read; takeFoldReads hands it to a credit only when that
// credit is the very next call, because any other call may have written the
// rows reads describes. A transaction that is not a store transaction keeps
// nothing.
//
// The guard is sqlTxn.calls, so the stash is sound only while every way of
// changing what txn reads is counted there: dbFromTxn, execSavepoint and
// bindBatch, which every installation of an overlay accumulator follows. A
// rollback to a savepoint, a queued accumulator write that a later read
// barrier flushes, and a write from any other store method all pass through
// one of them. Writes by another
// transaction are outside the guard: neither the claim's reads nor the
// credit's take a row lock on account or reward_live_stake.
func (s *Store) stashFoldReads(txn types.Txn, reads *foldReads) {
	t, ok := txn.(*sqlTxn)
	if !ok || t.owner != s {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.foldReads = reads
	t.foldReadsAt = t.calls
}

// takeFoldReads returns the reads stashed by the call right before the
// current one, nil if another call intervened or none was stashed. It always
// clears the stash: reads are used once.
func (s *Store) takeFoldReads(txn types.Txn) *foldReads {
	t, ok := txn.(*sqlTxn)
	if !ok || t.owner != s {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	reads := t.foldReads
	t.foldReads = nil
	if reads == nil || t.calls != t.foldReadsAt+1 {
		return nil
	}
	return reads
}

// foldAccountKeys is the account read of a claim's DRep pending tracking. It
// reads the whole active account row of each credential not read yet, where
// the tracking itself needs only the delegation, and returns the delegations.
func (s *Store) foldAccountKeys(
	reads *foldReads,
) func(context.Context, queryer, []models.StakeCredentialRef, map[string]drepPowerKey) error {
	return func(
		ctx context.Context,
		db queryer,
		refs []models.StakeCredentialRef,
		keys map[string]drepPowerKey,
	) error {
		var fresh []models.StakeCredentialRef
		for _, ref := range refs {
			if _, read := reads.accounts[ref.MapKey()]; !read {
				fresh = append(fresh, ref)
			}
		}
		if len(fresh) > 0 {
			if err := s.readFoldAccounts(ctx, db, fresh, reads); err != nil {
				return err
			}
		}
		for _, ref := range refs {
			if account := reads.accounts[ref.MapKey()]; account != nil &&
				account.counts {
				keys[ref.MapKey()] = account.drep
			}
		}
		return nil
	}
}

// readFoldAccounts reads the active accounts of refs, which share a
// credential tag, into reads.
func (s *Store) readFoldAccounts(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	reads *foldReads,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, s.credentialChunk(),
	)
	rows, err := s.queryBatch(ctx, db, s.dialect.Rebind(`
SELECT id, staking_key, reward, pool, added_slot, drep, drep_type, expiration_epoch
FROM account
WHERE `+predicate+` AND active = TRUE`), args...)
	if err != nil {
		return fmt.Errorf("read claimed accounts: %w", err)
	}
	defer rows.Close()
	for _, ref := range refs {
		reads.accounts[ref.MapKey()] = nil
	}
	for rows.Next() {
		var (
			id         int64
			key, pool  []byte
			reward     sql.NullString
			addedSlot  sql.NullInt64
			drep       []byte
			drepType   sql.NullInt64
			expiration sql.NullInt64
		)
		if err := rows.Scan(
			&id, &key, &reward, &pool, &addedSlot, &drep, &drepType,
			&expiration,
		); err != nil {
			return fmt.Errorf("scan claimed account: %w", err)
		}
		account := &creditedAccount{
			id: id, reward: reward, pool: pool, addedSlot: addedSlot,
			exp: expirationOf(expiration),
		}
		account.drep, account.counts = drepPowerKeyOf(
			sql.NullBool{Bool: true, Valid: true}, drepType, drep, expiration,
		)
		reads.accounts[models.NewStakeCredentialRef(refs[0].Tag, key).MapKey()] = account
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read claimed accounts: %w", err)
	}
	return rows.Close()
}

// foldPools returns the pool each of refs' reward_live_stake rows delegates
// to, reading the rows not in reads yet one query per chunk of credentials. A
// credential with no row, an unregistered one, or one that delegates to none
// has no entry.
func (s *Store) foldPools(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	reads *foldReads,
) (map[string][]byte, error) {
	var fresh []models.StakeCredentialRef
	for _, ref := range refs {
		if _, read := reads.priors[ref.MapKey()]; !read {
			fresh = append(fresh, ref)
		}
	}
	size := s.credentialChunk()
	for _, part := range chunkByTag(fresh, size) {
		if err := s.readFoldPriors(ctx, db, part, size, reads); err != nil {
			return nil, err
		}
	}
	pools := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		if prior := reads.priors[ref.MapKey()]; prior != nil && prior.pool != nil {
			pools[ref.MapKey()] = prior.pool
		}
	}
	return pools, nil
}

// readFoldPriors reads the reward_live_stake rows of refs, which share a
// credential tag, into reads.
func (s *Store) readFoldPriors(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	size int,
	reads *foldReads,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, size,
	)
	rows, err := s.queryBatch(ctx, db, s.dialect.Rebind(`-- name: GetRewardLiveStakePriors :many
SELECT `+priorLiveStakeColumns+`
FROM reward_live_stake
WHERE `+predicate), args...)
	if err != nil {
		return fmt.Errorf("read live stake pools: %w", err)
	}
	defer rows.Close()
	for _, ref := range refs {
		reads.priors[ref.MapKey()] = nil
	}
	if err := scanPriorLiveStakeRows(rows, func(
		ref models.StakeCredentialRef, prior liveStakePrior, pool []byte, err error,
	) {
		reads.priors[ref.MapKey()] = &foldPrior{prior: prior, pool: pool, err: err}
	}); err != nil {
		return err
	}
	return rows.Close()
}
