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

package koiosparity

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestObserverAutomaticallyRecoversErrorEpochWithoutNewEvent(t *testing.T) {
	t.Parallel()
	for _, accounts := range []bool{false, true} {
		t.Run(map[bool]string{false: "aggregate", true: "accounts"}[accounts], func(t *testing.T) {
			t.Parallel()
			source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
			require.NoError(t, err)
			srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
				5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30", endTimeUnix: time.Now().Add(-time.Hour).Unix()},
			})
			feed := newResultFeed()
			results := feed.ch
			o, err := NewObserver(ObserverConfig{Network: "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"), Source: source, BaseURL: srv.URL, AllowInsecureHTTP: true, AllowPrivateAddresses: true, Strict: true, GraceHours: 24, AccountsEnabled: accounts, ErrorRetryDelay: 100 * time.Millisecond, OnResult: feed.onResult})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })
			require.NoError(t, o.Start(context.Background()))
			eb := event.NewEventBus(nil, nil)
			t.Cleanup(eb.Stop)
			eb.SubscribeFunc(event.EpochTransitionEventType, o.HandleEpochTransitionEvent)
			publishEpochTransition(eb, 5)
			first := testutil.RequireReceive(t, results, testutil.AsyncWait, "initial reference lag")
			require.Equal(t, StatusError, first.Status)
			require.True(t, referenceLagOnly(first.Mismatches))
			require.False(t, o.stopping())
			if !accounts {
				statuses, e := o.cache.GetStatusSummary("preview")
				require.NoError(t, e)
				require.Len(t, statuses, 1)
				require.Equal(t, CountSignificant(first.Mismatches), statuses[0].SignificantMismatchCount)
			}

			seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
			if accounts {
				feed.awaitStatuses(t, o, "error must recover without another event or reference refresh", func(statuses []CheckEpochStatus) bool {
					return len(statuses) == 1 && statuses[0].Status == StatusPass && statuses[0].AccountStatus == StatusPass
				})
			} else {
				// The result is emitted after its row commits, so the row is
				// already PASS once the result is received; draining up to it
				// also means its retry entry is already cleared.
				feed.await(t, "automatic successful recheck", func(r *EpochCompareResult) bool { return r.Status == StatusPass })
				statuses, e := o.cache.GetStatusSummary("preview")
				require.NoError(t, e)
				require.Len(t, statuses, 1)
				require.Equal(t, StatusPass, statuses[0].Status)
				// scheduleErrorRetry runs before the result is emitted, so a
				// PASS result means no retry entry can ever re-queue the epoch.
				o.mu.Lock()
				_, queued := o.retry[5]
				_, pendingEpoch := o.pending[5]
				o.mu.Unlock()
				require.False(t, queued, "a settled epoch must not stay scheduled for retry")
				require.False(t, pendingEpoch, "a settled epoch must not be queued again")
			}
			require.NoError(t, o.Stop(context.Background()))
		})
	}
}

// TestObserverSchedulesErrorRetryAfterMinimumDelay pins the due time directly:
// asserting that no retry result arrives early would need a window of silence
// that a slow host can overrun.
func TestObserverSchedulesErrorRetryAfterMinimumDelay(t *testing.T) {
	t.Parallel()

	source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
	require.NoError(t, err)
	o, err := NewObserver(ObserverConfig{
		Network:         "preview",
		CachePath:       filepath.Join(t.TempDir(), "cache.db"),
		Source:          source,
		ErrorRetryDelay: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })

	for _, accounts := range []bool{false, true} {
		retry := o.retry
		if accounts {
			retry = o.retryAccounts
		}
		before := time.Now()
		o.scheduleErrorRetry(5, accounts, StatusError)
		o.mu.Lock()
		due, queued := retry[5]
		o.mu.Unlock()
		require.True(t, queued, "an ERROR result must schedule a retry (accounts=%t)", accounts)
		require.GreaterOrEqual(t, due.Sub(before), o.cfg.ErrorRetryDelay)

		o.scheduleErrorRetry(5, accounts, StatusPass)
		o.mu.Lock()
		_, queued = retry[5]
		o.mu.Unlock()
		require.False(t, queued, "a settled epoch must not stay scheduled (accounts=%t)", accounts)
	}
}

// TestRunQueueRetriesOnlyDueEntries drives runQueue's tick gate: of two
// retry entries, only the one whose due time has passed may be processed.
// Both are evaluated under one lock hold and processed in one sorted batch,
// so a future-due epoch wrongly promoted would run before runQueue next
// blocks. Sending on wake returns only once it has blocked again.
func TestRunQueueRetriesOnlyDueEntries(t *testing.T) {
	t.Parallel()

	source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
	require.NoError(t, err)
	o, err := NewObserver(ObserverConfig{
		Network:         "preview",
		CachePath:       filepath.Join(t.TempDir(), "cache.db"),
		Source:          source,
		ErrorRetryDelay: time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })

	const dueEpoch, futureEpoch = 1, 2
	retry := map[uint64]time.Time{
		dueEpoch:    time.Now().Add(-time.Hour),
		futureEpoch: time.Now().Add(time.Hour),
	}
	pending := map[uint64]struct{}{}
	wake := make(chan struct{})
	processed := make(chan uint64, 8)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.runQueue(ctx, pending, retry, wake, func(_ context.Context, epoch uint64) {
			processed <- epoch
		})
	}()
	defer func() {
		cancel()
		<-done
	}()

	select {
	case epoch := <-processed:
		require.Equal(t, uint64(dueEpoch), epoch)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("the overdue retry was never processed")
	}
	select {
	case wake <- struct{}{}:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("runQueue did not return to its wait after the batch")
	}
	select {
	case epoch := <-processed:
		t.Fatalf("epoch %d was processed before its retry was due", epoch)
	default:
	}
	o.mu.Lock()
	_, queued := retry[futureEpoch]
	o.mu.Unlock()
	require.True(t, queued, "a not-yet-due retry must stay scheduled")
}

func TestSignificantCountsSurviveIndependentPhaseWrites(t *testing.T) {
	t.Parallel()
	cache, err := openTestCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cache.Close()) })
	write := func(s CheckEpochStatus) {
		s.Network = "preview"
		s.Epoch = 9
		s.LastCheckedAt = time.Now()
		require.NoError(t, cache.UpsertCheckEpochStatus(s))
	}
	write(CheckEpochStatus{AggregateStatus: StatusFail, AggregateMismatchCount: 10, AggregateSignificantMismatchCount: 2, AccountStatus: StatusError, AccountMismatchCount: 4, AccountSignificantMismatchCount: 1})
	write(CheckEpochStatus{AggregateStatus: StatusPass, AggregateMismatchCount: 7, AggregateSignificantMismatchCount: 0})
	statuses, err := cache.GetStatusSummary("preview")
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	require.Equal(t, 11, statuses[0].MismatchCount)
	require.Equal(t, 1, statuses[0].SignificantMismatchCount)
	require.Equal(t, StatusError, statuses[0].Status)
	write(CheckEpochStatus{AggregateStatus: StatusFail, AggregateMismatchCount: 7, AggregateSignificantMismatchCount: 2, AccountStatus: StatusPass})
	statuses, err = cache.GetStatusSummary("preview")
	require.NoError(t, err)
	require.Equal(t, 7, statuses[0].MismatchCount)
	require.Equal(t, 2, statuses[0].SignificantMismatchCount)
}

func TestErrorEpochsAreSelectedAfterReferenceBecomesUnchanged(t *testing.T) {
	t.Parallel()
	cache, err := openTestCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cache.Close()) })
	now := time.Now().UTC()
	for epoch, status := range map[uint64]string{5: StatusError, 6: StatusPass, 7: StatusFail} {
		require.NoError(t, cache.UpsertEpochInfo(KoiosEpochInfo{Network: "preview", Epoch: epoch, FetchedAt: now.Add(-time.Hour)}))
		require.NoError(t, cache.UpsertCheckEpochStatus(CheckEpochStatus{Network: "preview", Epoch: epoch, LastCheckedAt: now, Status: status}))
	}
	fresh, err := cache.GetEpochsNeedingCheck("preview", false)
	require.NoError(t, err)
	require.Empty(t, fresh)
	epochs, err := cache.GetEpochsNeedingRetry("preview", false)
	require.NoError(t, err)
	require.Equal(t, []uint64{5}, epochs)
	accounts, err := cache.GetEpochsNeedingRetry("preview", true)
	require.NoError(t, err)
	require.Empty(t, accounts)
}

func TestReportedErrorRemainsRetryableAfterCacheReopen(t *testing.T) {
	t.Parallel()
	for _, accounts := range []bool{false, true} {
		t.Run(
			map[bool]string{false: "aggregate", true: "accounts"}[accounts],
			func(t *testing.T) {
				t.Parallel()
				path := filepath.Join(t.TempDir(), "cache.db")
				cache, err := openTestCache(path, nil)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, cache.Close()) })
				now := time.Now().UTC()
				require.NoError(
					t,
					cache.UpsertEpochInfo(
						KoiosEpochInfo{
							Network:   "preview",
							Epoch:     5,
							FetchedAt: now.Add(-time.Hour),
						},
					),
				)
				require.NoError(
					t,
					cache.UpsertCheckEpochStatus(CheckEpochStatus{
						Network: "preview", Epoch: 5, LastCheckedAt: now,
						AggregateStatus: StatusPass, AccountStatus: StatusPass,
						DingoPoolCount: 11, KoiosPoolCount: 12,
					}),
				)
				o := &Observer{
					cache: cache,
					cfg: ObserverConfig{
						Network:         "preview",
						Logger:          slog.New(slog.DiscardHandler),
						ErrorRetryDelay: time.Hour,
					},
					retry:         make(map[uint64]time.Time),
					retryAccounts: make(map[uint64]time.Time),
				}
				o.reportError(
					5,
					accounts,
					errors.New("temporary source failure"),
				)
				require.NoError(t, cache.Close())
				cache, err = openTestCache(path, nil)
				require.NoError(t, err)
				fresh, err := cache.GetEpochsNeedingCheck("preview", false)
				require.NoError(t, err)
				require.Empty(t, fresh, "reference timestamps remain fresh")
				retrying, err := cache.GetEpochsNeedingRetry(
					"preview",
					accounts,
				)
				require.NoError(t, err)
				require.Equal(t, []uint64{5}, retrying)
				other, err := cache.GetEpochsNeedingRetry("preview", !accounts)
				require.NoError(t, err)
				require.Empty(t, other)
				reference, err := cache.GetEpochInfo("preview", 5)
				require.NoError(t, err)
				require.NotNil(t, reference)
				require.True(t, now.Add(-time.Hour).Equal(reference.FetchedAt))
				statuses, err := cache.GetStatusSummary("preview")
				require.NoError(t, err)
				require.Len(t, statuses, 1)
				require.True(t, now.Equal(statuses[0].LastCheckedAt))
				require.Equal(t, 11, statuses[0].DingoPoolCount)
				require.Equal(t, 12, statuses[0].KoiosPoolCount)
			},
		)
	}
}

func TestRecordObserverErrorPreservesOtherQueueFailure(t *testing.T) {
	t.Parallel()
	for _, accounts := range []bool{false, true} {
		t.Run(
			map[bool]string{false: "aggregate", true: "accounts"}[accounts],
			func(t *testing.T) {
				t.Parallel()
				cache, err := openTestCache(
					filepath.Join(t.TempDir(), "cache.db"),
					nil,
				)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, cache.Close()) })
				require.NoError(
					t,
					cache.UpsertEpochInfo(
						KoiosEpochInfo{
							Network:   "preview",
							Epoch:     4,
							FetchedAt: time.Now().Add(-time.Hour),
						},
					),
				)
				require.NoError(
					t,
					cache.RecordObserverError("preview", 4, accounts),
				)
				fresh, err := cache.GetEpochsNeedingCheck("preview", false)
				require.NoError(t, err)
				require.Equal(
					t,
					[]uint64{4},
					fresh,
					"a fetch error must not mark an unrun aggregate comparison as fresh",
				)
				aggregate, account := StatusPass, StatusFail
				if accounts {
					aggregate, account = account, aggregate
				}
				require.NoError(
					t,
					cache.UpsertCheckEpochStatus(CheckEpochStatus{
						Network: "preview", Epoch: 5, LastCheckedAt: time.Now(),
						AggregateStatus: aggregate, AccountStatus: account,
						AggregateMismatchCount: 2, AccountMismatchCount: 3,
						AggregateSignificantMismatchCount: 1, AccountSignificantMismatchCount: 2,
					}),
				)
				require.NoError(
					t,
					cache.RecordObserverError("preview", 5, accounts),
				)
				statuses, err := cache.GetStatusSummary("preview")
				require.NoError(t, err)
				require.Len(t, statuses, 2)
				require.Equal(t, StatusError, statuses[0].Status)
				require.Equal(t, StatusFail, statuses[1].Status)
				require.Equal(t, 5, statuses[1].MismatchCount)
				require.Equal(t, 3, statuses[1].SignificantMismatchCount)
				if accounts {
					require.Equal(t, StatusFail, statuses[1].AggregateStatus)
					require.Equal(t, StatusError, statuses[1].AccountStatus)
				} else {
					require.Equal(t, StatusError, statuses[1].AggregateStatus)
					require.Equal(t, StatusFail, statuses[1].AccountStatus)
				}
			},
		)
	}
}

func TestSignificantCountMigrationUsesStoredCategoryAndScope(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "cache.db")
	cache, err := openTestCache(path, nil)
	require.NoError(t, err)
	categories := []string{CategoryPoolDeparted, CategoryPoolZeroStake, CategoryAcctZeroReward, CategoryAcctZeroRewardRow, CategoryAcctNewlyRegistered, CategoryAcctDeregistered, CategoryCostModelSynthetic, CategoryDBError, CategoryReferenceLag, CategoryValueMismatch, "unknown_category"}
	mismatches := make([]CheckMismatch, 0, len(categories))
	for i, category := range categories {
		scope := ScopeAggregate
		if i%2 == 0 {
			scope = ScopeAccount
		}
		mismatches = append(mismatches, CheckMismatch{Network: "preview", Epoch: 9, Field: category, Category: category, Scope: scope, CheckedAt: time.Now()})
	}
	require.NoError(t, cache.CommitEpochMismatches("preview", 9, mismatches, ScopeAggregate, ScopeAccount))
	require.NoError(t, cache.UpsertCheckEpochStatus(CheckEpochStatus{Network: "preview", Epoch: 9, LastCheckedAt: time.Now(), AggregateStatus: StatusFail, AggregateMismatchCount: 5, AccountStatus: StatusFail, AccountMismatchCount: 6}))
	require.NoError(t, cache.Close())
	db, err := sql.Open("sqlite", path+"?"+legacySeedPragmas)
	require.NoError(t, err)
	for _, column := range []string{"significant_mismatch_count", "aggregate_significant_mismatch_count", "account_significant_mismatch_count"} {
		_, err = db.Exec("ALTER TABLE check_epoch_status DROP COLUMN " + column)
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())
	for range 2 {
		cache, err = openTestCache(path, nil)
		require.NoError(t, err)
		statuses, err := cache.GetStatusSummary("preview")
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.Equal(t, len(categories), statuses[0].MismatchCount)
		require.Equal(t, CountSignificant(mismatches), statuses[0].SignificantMismatchCount)
		require.Equal(t, 2, statuses[0].AggregateSignificantMismatchCount)
		require.Equal(t, 2, statuses[0].AccountSignificantMismatchCount)
		require.NoError(t, cache.Close())
	}
}

func TestObserverSeedsErrorRetriesForTheOwningPhase(t *testing.T) {
	t.Parallel()
	for _, accountError := range []bool{false, true} {
		t.Run(map[bool]string{false: "aggregate", true: "account"}[accountError], func(t *testing.T) {
			db := newTestDatabaseSourceDB(t)
			source, err := NewDatabaseSource(db)
			require.NoError(t, err)
			require.NoError(t, db.SetEpoch(1000, 4, nil, nil, nil, nil, 5, 20, 432000, nil))
			require.NoError(t, db.SetChainState("mithril_ledger_slot", "1000", nil))
			require.NoError(t, sourceSQLDB(t, db).Create(&models.EpochSummary{Epoch: 6, SnapshotReady: true}).Error)
			o, err := NewObserver(ObserverConfig{Network: "preview", Source: source, CachePath: filepath.Join(t.TempDir(), "cache.db"), AccountsEnabled: true})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })
			fetched := time.Now().Add(-time.Hour)
			require.NoError(t, o.cache.CommitEpochData(KoiosEpochInfo{Network: "preview", Epoch: 5, ActiveStake: "1", FetchedAt: fetched}, nil, &KoiosTotals{Treasury: "1", Reserves: "1", Fees: "1", FetchedAt: fetched}))
			require.NoError(t, o.cache.CommitAccountRewardsForEpoch("preview", 5, nil, 0, true, fetched))
			seedKoiosBabbageProtocolParams(t, o.cache, "preview", 5)
			aggregate, account := StatusError, StatusPass
			if accountError {
				aggregate, account = StatusPass, StatusError
			}
			require.NoError(t, o.cache.UpsertCheckEpochStatus(CheckEpochStatus{Network: "preview", Epoch: 5, LastCheckedAt: time.Now(), AggregateStatus: aggregate, AccountStatus: account}))
			require.NoError(t, o.seedBacklog(context.Background()))
			if accountError {
				require.Empty(t, o.pending)
				require.Equal(t, map[uint64]struct{}{5: {}}, o.pendingAccounts)
			} else {
				require.Equal(t, map[uint64]struct{}{5: {}}, o.pending)
				require.Empty(t, o.pendingAccounts)
			}
		})
	}
}

func TestAccountRetryUsesItsOwnCompletedPhase(t *testing.T) {
	t.Parallel()
	for _, accountError := range []bool{false, true} {
		t.Run(map[bool]string{false: "aggregate error account pass", true: "aggregate fail account error"}[accountError], func(t *testing.T) {
			source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
			require.NoError(t, err)
			seedDingoEpochAggregate(t, source, 5, 2_000_000, 10, 20, 30)
			db := sourceSQLDB(t, source.db)
			if accountError {
				require.NoError(t, db.Create(&models.RewardAccountOutput{
					Epoch: 4, StakingKey: []byte{1}, PoolKeyHash: testPoolKeyHash(t, 0x66),
					RewardType: "member", Amount: types.Uint64(1), Spendable: true,
				}).Error)
			} else {
				require.NoError(t, db.Exec("DELETE FROM epoch_summary WHERE epoch = ?", 4).Error)
			}
			srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
				5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30", endTimeUnix: time.Now().Add(-time.Hour).Unix()},
			})
			var result *EpochCompareResult
			o, err := NewObserver(ObserverConfig{
				Network: "preview", Source: source, CachePath: filepath.Join(t.TempDir(), "cache.db"),
				BaseURL: srv.URL, AllowInsecureHTTP: true, AllowPrivateAddresses: true,
				AccountsEnabled: true, GraceHours: 24,
				OnResult: func(r *EpochCompareResult) { result = r },
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })
			o.retryAccounts[5] = time.Now()
			o.processAccountEpoch(context.Background(), 5)
			require.NotNil(t, result)
			require.True(t, result.CoversScope(ScopeAccount))
			statuses, err := o.cache.GetStatusSummary("preview")
			require.NoError(t, err)
			require.Len(t, statuses, 1)
			if accountError {
				require.Equal(t, StatusFail, result.Status)
				require.Equal(t, StatusFail, statuses[0].AggregateStatus)
				require.Equal(t, StatusError, statuses[0].AccountStatus)
				require.Contains(t, o.retryAccounts, uint64(5))
				require.True(t, o.retryAccounts[5].After(time.Now()))
			} else {
				require.Equal(t, StatusError, result.Status)
				require.Equal(t, StatusError, statuses[0].AggregateStatus)
				require.Equal(t, StatusPass, statuses[0].AccountStatus)
				require.NotContains(t, o.retryAccounts, uint64(5))
			}
		})
	}
}

func TestAccountQueueHandsAggregateErrorToAggregateRetry(t *testing.T) {
	t.Parallel()
	source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
	require.NoError(t, err)
	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30", endTimeUnix: time.Now().Add(-time.Hour).Unix()},
	})
	o, err := NewObserver(ObserverConfig{Network: "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"), Source: source, BaseURL: srv.URL, AllowInsecureHTTP: true, AllowPrivateAddresses: true, GraceHours: 24, AccountsEnabled: true, ErrorRetryDelay: 100 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Stop(context.Background())) })

	o.processAccountEpoch(context.Background(), 5)

	statuses, err := o.cache.GetStatusSummary("preview")
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	require.Equal(t, StatusError, statuses[0].AggregateStatus)
	o.mu.Lock()
	_, scheduled := o.retry[5]
	o.mu.Unlock()
	require.True(t, scheduled, "aggregate queue must retry the aggregate ERROR the account queue wrote")
}
