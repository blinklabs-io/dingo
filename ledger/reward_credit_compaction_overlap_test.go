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
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// compactionOverlapWait is how long a test lets the side that must wait try
// to run beside the transaction it must not overlap. Only the absence of an
// event is timed, so load makes the bound safer.
const compactionOverlapWait = 200 * time.Millisecond

// compactionOverlapAccount returns a fixture whose credited round is due for
// compaction, one credential that round credited, and the reward balance the
// credential holds once the credit counts.
func compactionOverlapAccount(
	t *testing.T,
) (*epochBoundaryBenchFixture, string, uint64) {
	t.Helper()
	f := agedCreditedRound(t)
	credits := rewardedCredentials(t, f)
	keys := make([]string, 0, len(credits))
	for k := range credits {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	key := keys[0]
	require.Positive(t, credits[key])
	balance := accountRewards(t, f, credits)[key] + credits[key]
	require.Equal(t, balance, compactionOverlapBalance(t, f, key),
		"control: the pending credit counts before anything runs")
	return f, key, balance
}

// compactionOverlapRedelegation re-delegates key to the pool it already
// delegates to, so the certificate rewrites the account row and leaves the
// reward balance unchanged.
func compactionOverlapRedelegation(
	t *testing.T,
	f *epochBoundaryBenchFixture,
	key string,
) *conway.ConwayTransaction {
	t.Helper()
	account, err := seedDB(t, f.db).GetAccountByCredential(
		context.Background(), 0, []byte(key), true, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, account)
	require.Len(t, account.Pool, 28, "the rewarded account must delegate")
	var hash lcommon.Blake2b224
	copy(hash[:], key)
	var pool lcommon.Blake2b224
	copy(pool[:], account.Pool)
	cred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash(hash),
	}
	cert := &lcommon.StakeDelegationCertificate{
		StakeCredential: &cred,
		PoolKeyHash:     lcommon.PoolKeyHash(pool),
	}
	return &conway.ConwayTransaction{
		TxIsValid: true,
		Body: conway.ConwayTransactionBody{
			TxCertificates: []lcommon.CertificateWrapper{{
				Type:        cert.Type(),
				Certificate: cert,
			}},
		},
	}
}

// compactionOverlapWithdrawal withdraws amount from key's reward account.
func compactionOverlapWithdrawal(
	t *testing.T,
	key string,
	amount uint64,
) *conway.ConwayTransaction {
	t.Helper()
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkMainnet,
		nil, []byte(key),
	)
	require.NoError(t, err)
	return &conway.ConwayTransaction{
		TxIsValid: true,
		Body: conway.ConwayTransactionBody{
			TxWithdrawals: map[*lcommon.Address]uint64{&address: amount},
		},
	}
}

func compactionOverlapBalance(
	t *testing.T,
	f *epochBoundaryBenchFixture,
	key string,
) uint64 {
	t.Helper()
	var hash lcommon.Blake2b224
	copy(hash[:], key)
	var got uint64
	readTxn := f.db.Transaction(context.Background(), false)
	require.NoError(t, readTxn.Do(func(txn *database.Txn) error {
		view := &LedgerView{ls: f.ls, txn: txn}
		b, err := view.RewardAccountBalance(lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: lcommon.CredentialHash(hash),
		})
		require.NoError(t, err)
		require.NotNil(t, b)
		got = *b
		return nil
	}))
	return got
}

// requireCompactionOverlapBalance checks key's balance, read and stored, once
// every due credit is folded.
func requireCompactionOverlapBalance(
	t *testing.T,
	f *epochBoundaryBenchFixture,
	key string,
	want uint64,
) {
	t.Helper()
	require.False(t, f.ls.utxoSetFailed.Load(),
		"the set must still follow the ledger")
	require.Zero(t, unfoldedCreditCount(t, f),
		"compaction folded every due credit")
	settleRewardCredits(t, f.ls)
	require.Equal(t, want, compactionOverlapBalance(t, f, key),
		"balance after the block and compaction")
	require.Equal(t, want,
		accountRewards(t, f, map[string]uint64{key: 0})[key],
		"account row after the block and compaction")
}

// claimedRewardCreditStore parks a compaction transaction once it has claimed
// its credits and before it writes them.
type claimedRewardCreditStore struct {
	ledgerdb.LedgerDB
	afterClaim func()
}

func (s claimedRewardCreditStore) ClaimUnfoldedRewardCredits(
	snapshotEpoch uint64,
	limit int,
	txn ledgerdb.Txn,
) ([]*models.RewardAccountOutput, error) {
	outputs, err := s.LedgerDB.ClaimUnfoldedRewardCredits(
		snapshotEpoch, limit, txn,
	)
	s.afterClaim()
	return outputs, err
}

// A block's transaction and a compaction fold both stage whole account rows
// from their own view, and the set applies them after commit with no conflict
// check. A block that read an account before a fold committed, and commits
// after it, would write the account back without the credit while the credit
// stays marked folded.
//
// The block's transaction is held as submitBlockApplyDBTxn holds it: under
// transactionEventMutex, on the ledger's database.
func TestRewardCreditCompactionWaitsForAnOpenBlockTransaction(t *testing.T) {
	t.Parallel()
	f, key, balance := compactionOverlapAccount(t)
	ls := f.ls
	ctx := context.Background()
	slot := epochBoundaryBenchStart(epochBoundaryBenchEndedEpoch+1) + 5
	tx := compactionOverlapRedelegation(t, f, key)

	var (
		blockTxn   ledgerdb.Txn
		unlockOnce sync.Once
		compacting bool
	)
	compacted := make(chan error, 1)
	finished := make(chan struct{})
	unlock := func() { unlockOnce.Do(ls.transactionEventMutex.Unlock) }
	// A failing test must let compaction end before the fixture closes the
	// database under it.
	defer func() {
		if blockTxn != nil {
			blockTxn.Release()
		}
		unlock()
		if compacting {
			<-finished
		}
	}()

	ls.transactionEventMutex.Lock()
	blockTxn = dbadapter.New(f.db).Begin(ctx, true)
	require.NoError(t, ls.stageAccountTransaction(
		blockTxn, tx, slot, 0, make([]byte, 32),
		database.BatchedTxIngestOpts{}, nil,
	))

	// Compaction's first read follows the locks it takes.
	entered := make(chan struct{})
	var enteredOnce sync.Once
	store := ls.ldb
	ls.ldb = observedRewardCreditStore{
		LedgerDB: ls.ledgerDB(),
		beforeRead: func() error {
			enteredOnce.Do(func() { close(entered) })
			return nil
		},
	}
	compacting = true
	go func() {
		defer close(finished)
		compacted <- ls.compactRewardCreditRounds(ctx)
	}()
	overlapped := false
	select {
	case <-entered:
		// Let the fold commit first, the order that loses the credit.
		overlapped = true
		require.NoError(t, testutil.RequireReceive(
			t, compacted, testutil.AsyncWait,
			"compaction beside the block transaction did not end",
		))
	case <-time.After(compactionOverlapWait):
	}

	require.NoError(t, blockTxn.Commit())
	unlock()
	if !overlapped {
		require.NoError(t, testutil.RequireReceive(
			t, compacted, testutil.AsyncWait,
			"compaction did not run once the block transaction ended",
		))
	}
	ls.ldb = store

	requireCompactionOverlapBalance(t, f, key, balance)
	require.False(t, overlapped,
		"compaction read the ledger while a block transaction was open")
}

// The other order: a fold that has claimed a credit and not yet written it
// must hold off a block whose withdrawal folds the same credit. Otherwise the
// block empties the account and the fold, committing last, credits it again.
//
// The block takes transactionEventMutex before it opens its transaction, as
// submitBlockApplyDBTxn does.
func TestBlockWithdrawalWaitsForARewardCreditCompactionTransaction(
	t *testing.T,
) {
	t.Parallel()
	f, key, balance := compactionOverlapAccount(t)
	ls := f.ls
	ctx := context.Background()
	slot := epochBoundaryBenchStart(epochBoundaryBenchEndedEpoch+1) + 5
	tx := compactionOverlapWithdrawal(t, key, balance)

	claimed := make(chan struct{})
	proceed := make(chan struct{})
	var claimedOnce, proceedOnce sync.Once
	resume := func() { proceedOnce.Do(func() { close(proceed) }) }
	store := ls.ldb
	ls.ldb = claimedRewardCreditStore{
		LedgerDB: ls.ledgerDB(),
		afterClaim: func() {
			claimedOnce.Do(func() {
				close(claimed)
				<-proceed
			})
		},
	}
	compacted := make(chan error, 1)
	finished := make(chan struct{})
	locked := make(chan struct{})
	locking := false
	var unlockOnce sync.Once
	unlockBlock := func() {
		<-locked
		unlockOnce.Do(ls.transactionEventMutex.Unlock)
	}
	// A failing test must let compaction and the block's lock end before the
	// fixture closes the database under them. The block lets its lock go
	// first: a fold after the one it waited for waits for the block.
	defer func() {
		resume()
		if locking {
			unlockBlock()
		}
		<-finished
	}()
	go func() {
		defer close(finished)
		compacted <- ls.compactRewardCreditRounds(ctx)
	}()
	testutil.RequireReceive(t, claimed, testutil.AsyncWait,
		"compaction did not claim the due credits")
	// The parked job reads ls.ldb again only after proceed closes.
	ls.ldb = store

	locking = true
	go func() {
		ls.transactionEventMutex.Lock()
		close(locked)
	}()
	overlapped := false
	select {
	case <-locked:
		overlapped = true
	case <-time.After(compactionOverlapWait):
		resume()
		testutil.RequireReceive(t, locked, testutil.AsyncWait,
			"the block did not get its lock once the fold transaction ended")
	}

	blockTxn := dbadapter.New(f.db).Begin(ctx, true)
	defer blockTxn.Release()
	require.NoError(t, ls.foldRewardCreditsForWithdrawals(
		ctx, tx, slot, blockTxn,
	))
	require.NoError(t, ls.stageAccountTransaction(
		blockTxn, tx, slot, 0, make([]byte, 32),
		database.BatchedTxIngestOpts{}, nil,
	))
	require.NoError(t, blockTxn.Commit())
	// The block lets its lock go after its commit, as block apply does, and
	// compaction goes on to its end.
	resume()
	unlockBlock()
	require.NoError(t, testutil.RequireReceive(
		t, compacted, testutil.AsyncWait,
		"compaction did not end once the block let its lock go",
	))

	requireCompactionOverlapBalance(t, f, key, 0)
	require.False(t, overlapped,
		"a block transaction opened while a compaction transaction was open")
}

// Close waits for the compaction job after a bounded wait for block apply. A
// fold that waited on a block's transaction without regard to the ledger
// closing would make Close wait for a block that outlived that bound.
func TestClosingTheLedgerEndsACompactionWaitingForBlockApply(t *testing.T) {
	// Not t.Parallel: it reads the stacks of every goroutine in the process.
	f := agedCreditedRound(t)
	ls := f.ls
	due := unfoldedCreditCount(t, f)
	require.Positive(t, due, "control: the fixture has credits to fold")
	ls.publishCtx, ls.publishCancel = context.WithCancel(context.Background())

	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(ls.transactionEventMutex.Unlock) }
	closed := make(chan error, 1)
	finished := make(chan struct{})
	closing := false
	// A failing test must let the fold and Close end before the fixture
	// closes the database under them, and waits for Close only if it began.
	defer func() {
		unlock()
		if closing {
			<-finished
		}
		ls.rewardCreditCompactionWG.Wait()
	}()

	// A block's transaction that stays open through Close.
	ls.transactionEventMutex.Lock()
	// The fold is tracked as queueRewardCreditCompaction tracks its job,
	// without the job's check of the closed flag before its first fold.
	ls.rewardCreditCompactionWG.Go(func() {
		_, _ = ls.compactRewardCreditChunk(
			context.Background(), rewardCreditCompactionChunk,
		)
	})
	// Close starts only once the fold is waiting for the block's lock.
	waitForGoroutine(t, "the fold to wait for the block's lock",
		func(g string) bool {
			return strings.Contains(g, "lockTransactionEventsUntilClosed") &&
				strings.Contains(g, "[select")
		})
	closing = true
	go func() {
		defer close(finished)
		closed <- ls.Close()
	}()
	require.NoError(t, testutil.RequireReceive(
		t, closed, testutil.AsyncWait,
		"Close waited for a fold that was waiting for an open block transaction",
	))
	// The block still holds its lock: nothing may still be waiting for it.
	require.Zero(t, countGoroutines(func(g string) bool {
		return strings.Contains(g, "lockTransactionEventsUntilClosed")
	}), "a wait for the block's lock outlived Close")
	unlock()
	require.Equal(t, due, unfoldedCreditCount(t, f),
		"a fold that gave up its wait wrote nothing")
}

// A reward or ratification writer holds rewardPrecomputeWriteMu across its
// transaction. A fold waiting for it must not hold block apply off meanwhile.
func TestBlockApplyRunsWhileCompactionWaitsForARewardWriter(t *testing.T) {
	t.Parallel()
	f := agedCreditedRound(t)
	ls := f.ls
	ctx := context.Background()

	var writerOnce, blockOnce sync.Once
	writerDone := func() { writerOnce.Do(ls.rewardPrecomputeWriteMu.Unlock) }
	compacted := make(chan error, 1)
	finished := make(chan struct{})
	locked := make(chan struct{})
	locking := false
	// A failing test must let compaction and the block's lock end before the
	// fixture closes the database under them.
	// The block lets its lock go before the join: compaction cannot end
	// while the block holds it.
	defer func() {
		writerDone()
		if locking {
			<-locked
			blockOnce.Do(ls.transactionEventMutex.Unlock)
		}
		<-finished
	}()

	ls.rewardPrecomputeWriteMu.Lock()
	go func() {
		defer close(finished)
		compacted <- ls.compactRewardCreditRounds(ctx)
	}()
	testutil.RequireNoReceive(t, compacted, compactionOverlapWait,
		"compaction ran beside a reward writer")

	locking = true
	go func() {
		ls.transactionEventMutex.Lock()
		close(locked)
	}()
	testutil.RequireReceive(t, locked, testutil.AsyncWait,
		"a block queued behind a fold waiting for a reward writer")
	require.Positive(t, unfoldedCreditCount(t, f),
		"nothing folded while the writer and then the block ran")

	// The fold still runs once both are done, whichever ends first.
	writerDone()
	blockOnce.Do(ls.transactionEventMutex.Unlock)
	require.NoError(t, testutil.RequireReceive(
		t, compacted, testutil.AsyncWait,
		"compaction did not run once the writer and the block ended",
	))
	require.Zero(t, unfoldedCreditCount(t, f),
		"compaction folded every due credit")
}

// A fold that waited for a reward writer while the ledger began to close does
// not start a transaction once it gets its locks: Close waits for the job, and
// the job checks the closed flag only between folds.
func TestFoldAfterAWriterDoesNotStartOnceTheLedgerCloses(t *testing.T) {
	// Not t.Parallel: it reads the stacks of every goroutine in the process.
	f := agedCreditedRound(t)
	ls := f.ls
	due := unfoldedCreditCount(t, f)
	require.Positive(t, due, "control: the fixture has credits to fold")
	ls.publishCtx, ls.publishCancel = context.WithCancel(context.Background())

	var writerOnce sync.Once
	writerDone := func() { writerOnce.Do(ls.rewardPrecomputeWriteMu.Unlock) }
	closed := make(chan error, 1)
	finished := make(chan struct{})
	closing := false
	defer func() {
		writerDone()
		if closing {
			<-finished
		}
		ls.rewardCreditCompactionWG.Wait()
	}()

	// A reward writer's transaction that is open when Close begins.
	ls.rewardPrecomputeWriteMu.Lock()
	ls.rewardCreditCompactionWG.Go(func() {
		_, _ = ls.compactRewardCreditChunk(
			context.Background(), rewardCreditCompactionChunk,
		)
	})
	waitForGoroutine(t, "the fold to wait for the reward writer",
		func(g string) bool {
			return strings.Contains(g, "lockRewardCreditFold") &&
				strings.Contains(g, "[sync.Mutex.Lock")
		})
	closing = true
	go func() {
		defer close(finished)
		closed <- ls.Close()
	}()
	require.Eventually(t, ls.closed.Load, testutil.AsyncWait, 5*time.Millisecond,
		"the ledger did not begin to close")
	writerDone()
	require.NoError(t, testutil.RequireReceive(
		t, closed, testutil.AsyncWait, "Close did not end",
	))
	require.Equal(t, due, unfoldedCreditCount(t, f),
		"a fold that got its locks after Close began wrote credits")
}

// waitForGoroutine waits until the stack of some goroutine satisfies match.
func waitForGoroutine(t *testing.T, what string, match func(string) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		return countGoroutines(match) > 0
	}, testutil.AsyncWait, 5*time.Millisecond, "waiting for %s", what)
}
