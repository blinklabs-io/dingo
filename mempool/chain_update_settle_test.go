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

package mempool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// transitionValidator models a ledger applying a block: while a transition is
// under way no validation session is current, and ending it wakes the waiters
// of TxValidationSettledChan, as LedgerState does.
type transitionValidator struct {
	*mockValidator
	inTransition atomic.Bool
	sessions     atomic.Int64
	afterSession func(int64)
	// staleSessions counts sessions that finished after seeing the
	// transition, so a test can tell a rejected attempt from one still
	// running.
	staleSessions atomic.Int64
	settledMu     sync.Mutex
	settled       chan struct{}
}

func newTransitionValidator() *transitionValidator {
	return &transitionValidator{
		mockValidator: newMockValidator(),
		settled:       make(chan struct{}),
	}
}

func (v *transitionValidator) TxValidationSettledChan() <-chan struct{} {
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	return v.settled
}

func (v *transitionValidator) endTransition() {
	v.inTransition.Store(false)
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	close(v.settled)
	v.settled = make(chan struct{})
}

func (v *transitionValidator) WithTxValidationSession(
	_ context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	n := v.sessions.Add(1)
	var sawStale atomic.Bool
	stillCurrent := func() bool {
		if v.inTransition.Load() {
			sawStale.Store(true)
			return false
		}
		return true
	}
	err := fn(
		v.ValidateTxWithOverlay,
		stillCurrent,
		func(commit func() error) (bool, error) {
			if !stillCurrent() {
				return false, nil
			}
			return true, commit()
		},
	)
	if sawStale.Load() {
		v.staleSessions.Add(1)
	}
	if v.afterSession != nil {
		v.afterSession(n)
	}
	return err
}

// A chain update is announced before the ledger applies its block, so its
// revalidation can overlap the ledger's transition and find no current
// session. The transaction that update makes invalid (an expired validity
// interval, say) must leave the pool once the ledger settles, not after a
// failure cooldown or the next block.
func TestChainUpdateRebuildRetriesWhenLedgerSettles(t *testing.T) {
	t.Parallel()
	v := newTransitionValidator()
	m := newTestMempoolWithValidator(t, v)
	t.Cleanup(func() {
		require.NoError(t, m.Stop(context.Background()))
		m.eventBus.Close()
	})
	testutil.WaitForCondition(t, func() bool {
		return m.eventBus.HasSubscribers(chain.ChainUpdateEventType)
	}, 2*time.Second, "chain worker subscribes")
	removed := make(chan string, 1)
	m.eventBus.SubscribeFunc(RemoveTransactionEventType, func(evt event.Event) {
		if data, ok := evt.Data.(RemoveTransactionEvent); ok {
			removed <- data.Hash
		}
	})

	require.NoError(t, m.AddTransaction(
		t.Context(), uint(conway.EraIdConway), getTestTxBytes(t),
	))
	txs := m.Transactions()
	require.Len(t, txs, 1)
	hash := txs[0].Hash

	v.mu.Lock()
	v.failHashes[hash] = true
	v.mu.Unlock()
	v.inTransition.Store(true)
	before := v.staleSessions.Load()
	m.eventBus.Publish(chain.ChainUpdateEventType, event.Event{})
	// The rebuild tries twice; both attempts must have finished stale before
	// the transition ends, or a late attempt could commit and hide whether
	// the worker retries.
	testutil.WaitForCondition(t, func() bool {
		return v.staleSessions.Load() >= before+2
	}, 2*time.Second, "chain-update rebuild is superseded during the transition")
	require.Len(t, m.Transactions(), 1,
		"no rebuild commits while the ledger is in transition")

	v.endTransition()
	got := testutil.RequireReceive(t, removed, 2*time.Second,
		"settled ledger retries the deferred rebuild")
	require.Equal(t, hash, got)
	require.Empty(t, m.Transactions())
}

// An API client takes an error for the answer to its transaction, so a ledger
// that applies a block during the admission delays the answer instead.
func TestAPISubmissionWaitsForLedgerToSettle(t *testing.T) {
	t.Parallel()
	v := newTransitionValidator()
	m := newTestMempoolWithValidator(t, v)
	t.Cleanup(func() {
		require.NoError(t, m.Stop(context.Background()))
		m.eventBus.Close()
	})
	txBytes := getTestTxBytes(t)
	ctx := WithAPISubmission(t.Context())
	v.inTransition.Store(true)
	admitted := make(chan error, 1)
	go func() {
		admitted <- m.AddTransaction(ctx, uint(conway.EraIdConway), txBytes)
	}()
	// The admission and both attempts of its rebuild must have finished
	// stale before the transition ends, or one of them could succeed without
	// a wait.
	testutil.WaitForCondition(t, func() bool {
		return v.staleSessions.Load() >= 3
	}, 2*time.Second, "admission is superseded during the transition")

	v.endTransition()
	require.NoError(t, testutil.RequireReceive(t, admitted, 2*time.Second,
		"settled ledger admits the submission"))
	require.Len(t, m.Transactions(), 1)
}

// Only a client submission waits for the ledger, and only for
// clientSettleWait.
func TestSubmissionWaitForLedgerIsBounded(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		mark func(context.Context) context.Context
		wait time.Duration
	}{
		"api": {mark: WithAPISubmission, wait: clientSettleWait},
		"node-to-client": {
			mark: WithClientSubmission, wait: clientSettleWait,
		},
		"peer": {mark: WithPeerSubmission},
		"local": {mark: func(ctx context.Context) context.Context {
			return ctx
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			txBytes := getTestTxBytes(t)
			synctest.Test(t, func(t *testing.T) {
				v := newTransitionValidator()
				m := newTestMempoolWithValidator(t, v)
				t.Cleanup(func() {
					require.NoError(t, m.Stop(context.Background()))
					m.eventBus.Close()
				})
				v.inTransition.Store(true)

				start := time.Now()
				err := m.AddTransaction(
					tc.mark(t.Context()), uint(conway.EraIdConway), txBytes,
				)
				require.ErrorIs(t, err, ErrPendingStateMoved)
				require.Equal(t, tc.wait, time.Since(start))
				require.Empty(t, m.Transactions())
			})
		})
	}
}

// A submission that stops waiting for another reason reports that reason.
func TestAPISubmissionWaitReportsItsEnd(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		end  func(*Mempool, context.CancelFunc) error
		want error
	}{
		"cancelled": {
			end: func(_ *Mempool, cancel context.CancelFunc) error {
				cancel()
				return nil
			},
			want: context.Canceled,
		},
		"stopped": {
			end: func(m *Mempool, _ context.CancelFunc) error {
				return m.Stop(context.Background())
			},
			want: ErrMempoolStopped,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			txBytes := getTestTxBytes(t)
			synctest.Test(t, func(t *testing.T) {
				v := newTransitionValidator()
				m := newTestMempoolWithValidator(t, v)
				t.Cleanup(func() {
					require.NoError(t, m.Stop(context.Background()))
					m.eventBus.Close()
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				v.inTransition.Store(true)
				admitted := make(chan error, 1)
				go func() {
					admitted <- m.AddTransaction(
						WithAPISubmission(ctx),
						uint(conway.EraIdConway),
						txBytes,
					)
				}()
				synctest.Wait()
				require.NoError(t, tc.end(m, cancel))
				err := <-admitted
				require.ErrorIs(t, err, tc.want)
				require.NotErrorIs(t, err, ErrPendingStateMoved)
			})
		})
	}
}

// overtakingValidator models a ledger that publishes a new state right after
// each of the first two rebuilds, so that the admission after each of them
// finds the rebuilt pool behind the ledger.
type overtakingValidator struct {
	*transitionValidator
}

func (v overtakingValidator) WithTxValidationSession(
	_ context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	// Sessions 1, 3 and 5 are admissions, 2 and 4 are rebuilds.
	n := v.sessions.Add(1)
	current := n%2 == 0 || n > 5
	err := fn(
		v.ValidateTxWithOverlay,
		func() bool { return current },
		func(commit func() error) (bool, error) {
			if !current {
				return false, nil
			}
			return true, commit()
		},
	)
	if n == 2 || n == 4 {
		v.endTransition()
	}
	return err
}

// The publication that overtakes the last rebuild has already happened when
// the submission runs out of reconcile attempts, so there is nothing to wait
// for.
func TestAPISubmissionDoesNotWaitForAPastPublication(t *testing.T) {
	t.Parallel()
	txBytes := getTestTxBytes(t)
	synctest.Test(t, func(t *testing.T) {
		v := overtakingValidator{newTransitionValidator()}
		m := newTestMempoolWithValidator(t, v)
		t.Cleanup(func() {
			require.NoError(t, m.Stop(context.Background()))
			m.eventBus.Close()
		})
		start := time.Now()
		require.NoError(t, m.AddTransaction(
			WithAPISubmission(t.Context()), uint(conway.EraIdConway), txBytes,
		))
		require.Zero(t, time.Since(start))
		require.EqualValues(t, 6, v.sessions.Load())
	})
}

// A stale admission and its rebuild share one retry deadline. Once the
// ledger settles, the next attempt would admit the transaction.
func TestAPISubmissionStopsRetryingAtSettleLimit(t *testing.T) {
	t.Parallel()
	for name, slow := range map[string]int64{"admission": 1, "rebuild": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			txBytes := getTestTxBytes(t)
			synctest.Test(t, func(t *testing.T) {
				v := newTransitionValidator()
				v.inTransition.Store(true)
				v.afterSession = func(n int64) {
					if n == slow {
						<-time.After(clientSettleWait)
					}
					if n == 1 {
						v.endTransition()
					}
				}
				m := newTestMempoolWithValidator(t, v)
				t.Cleanup(func() {
					require.NoError(t, m.Stop(context.Background()))
					m.eventBus.Close()
				})

				err := m.AddTransaction(
					WithAPISubmission(t.Context()),
					uint(conway.EraIdConway),
					txBytes,
				)
				require.ErrorIs(t, err, ErrPendingStateMoved)
				require.Equal(t, slow, v.sessions.Load())
				require.Empty(t, m.Transactions())
			})
		})
	}
}

// A fired limit ends the wait even when the ledger has settled as well.
func TestWaitLedgerSettledPrefersTheLimit(t *testing.T) {
	t.Parallel()
	m := newTestMempoolWithValidator(t, newTransitionValidator())
	t.Cleanup(func() {
		require.NoError(t, m.Stop(context.Background()))
		m.eventBus.Close()
	})
	settled := make(chan struct{})
	close(settled)
	require.ErrorIs(t, m.waitLedgerSettled(
		t.Context(), settled, time.Now(), ErrPendingStateMoved,
	), ErrPendingStateMoved)
}

// Only a rebuild the ledger superseded waits for it to settle; any other
// failure keeps the cooldown, however often the ledger publishes.
func TestChainUpdateWorkerSettleRetryOnlyForSupersededRebuild(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	updates := make(chan event.Event, 1)
	attempts := make(chan struct{}, 4)
	settled := make(chan struct{})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		runChainUpdateWorker(
			ctx,
			nil,
			updates,
			time.Hour,
			func() <-chan struct{} { return settled },
			nil,
			func() error {
				attempts <- struct{}{}
				return errors.New("storage fault")
			},
			func(error) {},
		)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})
	updates <- event.Event{}
	testutil.RequireReceive(t, attempts, 2*time.Second, "first rebuild")
	close(settled)
	testutil.RequireNoReceive(t, attempts, 100*time.Millisecond,
		"a failed rebuild is not retried on ledger publication")
}

// Either way the ledger can supersede a rebuild retries it when the ledger
// settles.
func TestChainUpdateWorkerRetriesSupersededRebuildOnSettle(t *testing.T) {
	t.Parallel()
	for name, superseded := range map[string]error{
		"snapshot changed":    errValidationSnapshotChanged,
		"pending state moved": ErrPendingStateMoved,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			updates := make(chan event.Event, 1)
			attempts := make(chan struct{}, 4)
			settled := make(chan struct{})
			var calls atomic.Int64
			workerDone := make(chan struct{})
			go func() {
				defer close(workerDone)
				runChainUpdateWorker(
					ctx,
					nil,
					updates,
					time.Hour,
					func() <-chan struct{} { return settled },
					nil,
					func() error {
						attempts <- struct{}{}
						if calls.Add(1) == 1 {
							return superseded
						}
						return nil
					},
					func(error) {},
				)
			}()
			t.Cleanup(func() {
				cancel()
				<-workerDone
			})
			updates <- event.Event{}
			testutil.RequireReceive(t, attempts, 2*time.Second,
				"first rebuild")
			close(settled)
			testutil.RequireReceive(t, attempts, 2*time.Second,
				"superseded rebuild retried on ledger publication")
		})
	}
}

// A settle retry gives way to queued chain updates, as a chain update does:
// the last of them rebuilds, so the retry would only repeat its work.
func TestChainUpdateWorkerSettleRetryYieldsToQueuedUpdates(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	updates := make(chan event.Event, 2)
	attempts := make(chan struct{}, 8)
	settled := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		runChainUpdateWorker(
			ctx,
			nil,
			updates,
			time.Hour,
			func() <-chan struct{} { return settled },
			nil,
			func() error {
				attempts <- struct{}{}
				if calls.Add(1) == 1 {
					<-release
					return errValidationSnapshotChanged
				}
				return nil
			},
			func(error) {},
		)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})
	updates <- event.Event{}
	testutil.RequireReceive(t, attempts, 2*time.Second, "first rebuild")
	// While the first rebuild runs, the ledger publishes and two more
	// updates queue behind it.
	updates <- event.Event{}
	updates <- event.Event{}
	close(settled)
	close(release)
	testutil.RequireReceive(t, attempts, 2*time.Second,
		"the last queued update rebuilds")
	testutil.RequireNoReceive(t, attempts, 200*time.Millisecond,
		"no extra rebuild from the settle retry")
}

// A rebuild whose validation was superseded by the ledger, as a Leios
// announcement whose parent went stale, is retried on ledger publication.
func TestChainUpdateWorkerRetriesValidationSupersededOnSettle(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	updates := make(chan event.Event, 1)
	attempts := make(chan struct{}, 4)
	settled := make(chan struct{})
	var calls atomic.Int64
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		runChainUpdateWorker(
			ctx,
			nil,
			updates,
			time.Hour,
			func() <-chan struct{} { return settled },
			nil,
			func() error {
				attempts <- struct{}{}
				if calls.Add(1) == 1 {
					return fmt.Errorf("rebuild: %w", supersededErr{})
				}
				return nil
			},
			func(error) {},
		)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})
	updates <- event.Event{}
	testutil.RequireReceive(t, attempts, 2*time.Second, "first rebuild")
	close(settled)
	testutil.RequireReceive(t, attempts, 2*time.Second,
		"superseded validation retried on ledger publication")
}
