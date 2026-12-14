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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The two tests here pin the hop from a config's BaseURL to the client the
// caller actually queries. The other base-URL tests construct a KoiosClient
// directly, so nothing else covers NewObserver passing cfg.BaseURL
// through: dropping that argument would leave a configured host accepted while
// every request still went to the network default.
//
// The negative — that the network default is not the host contacted — is
// asserted against koiosBaseURLs rather than by pointing the default at a
// local server. Redirecting the default means writing to that process-wide
// map, which every concurrently constructed client reads, and that is what
// kept this package's tests from running in parallel. Reading it is safe, so
// these tests are parallel like the rest of the package.

// TestObserverSendsRequestsToTheConfiguredBaseURL covers NewObserver.
func TestObserverSendsRequestsToTheConfiguredBaseURL(t *testing.T) {
	t.Parallel()

	var overrideHits atomic.Int32
	overrideSrv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			overrideHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"epoch_no":42}]`))
		}),
	)
	defer overrideSrv.Close()

	source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
	require.NoError(t, err)

	o, err := NewObserver(ObserverConfig{
		Network:   "preview",
		CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source:    source,
		// httptest serves plain HTTP, so the override needs the same escape
		// hatch an operator would use for a local deployment. That keeps the
		// transport guard in the path rather than bypassing it.
		BaseURL:               overrideSrv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Logger:                slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	// Both assertions abort the test, so a dropped pass-through is caught
	// here and no request is made to the real public host below.
	require.Equal(
		t, overrideSrv.URL, o.koios.ResolvedBaseURL(),
		"the observer's client must resolve to the configured BaseURL",
	)
	require.NotEqual(
		t,
		koiosBaseURLs["preview"],
		o.koios.ResolvedBaseURL(),
		"the observer's client resolved to the network default despite a configured BaseURL",
	)

	epoch, err := o.koios.GetTipEpoch(context.Background())
	require.NoError(
		t,
		err,
		"the request must reach the override, not the default",
	)
	require.Equal(t, uint64(42), epoch)

	require.Positive(
		t, overrideHits.Load(),
		"the configured BaseURL received no request",
	)
}

// TestNewObserverWiresPromRegistryIntoMetrics proves NewObserver actually
// constructs and stores a live *metrics from ObserverConfig.PromRegistry --
// not just that newMetrics itself works (metrics_test.go covers that in
// isolation) -- and that emitResult, the single choke point every OnResult
// call goes through (processEpoch's and processAccountEpoch's success paths,
// and reportError's synthesized ERROR path), records into it.
func TestNewObserverWiresPromRegistryIntoMetrics(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	reg := prometheus.NewRegistry()
	o, err := NewObserver(ObserverConfig{
		Network:      "preview",
		CachePath:    t.TempDir() + "/cache.db",
		Source:       source,
		PromRegistry: reg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(t.Context()) })
	require.NotNil(
		t,
		o.metrics,
		"NewObserver must construct a *metrics from a non-nil PromRegistry",
	)

	o.emitResult(&EpochCompareResult{
		Network: "preview",
		Epoch:   42,
		Status:  StatusFail,
		Mismatches: []CheckMismatch{
			{Category: CategoryValueMismatch},
		},
	})

	assert.Equal(
		t,
		1.0,
		promtestutil.ToFloat64(
			o.metrics.epochResultTotal.WithLabelValues(
				ScopeAggregate,
				"fail",
			),
		),
		"emitResult must record into the Observer's own metrics",
	)
	assert.Equal(
		t,
		42.0,
		promtestutil.ToFloat64(
			o.metrics.lastFailEpoch.WithLabelValues(ScopeAggregate),
		),
	)
}

// fakeEpochRef is one koios reporting epoch's fake /epoch_info + /totals
// reference data for the fake Koios server below. Zero pools are ever
// served (empty /pool_list, /pool_updates), so every test in this file
// exercises only the epoch-level aggregate comparisons
// (CompareEpochAggregates/CompareEpochTotals) — sufficient to drive the
// observer's full fetch -> check -> pass/fail pipeline without needing
// /pool_history fixtures.
type fakeEpochRef struct {
	activeStake, treasury, reserves, fees string
	// notYetClosedFor, if > 0, makes the first N /epoch_info requests for
	// this epoch report end_time=0 ("not fully closed on Koios yet" —
	// fetchEpoch's real, retryable rejection), then a normal response
	// after that — exercising the observer's fetch retry loop.
	notYetClosedFor int32
	attempts        atomic.Int32
	// endTimeUnix, if nonzero, overrides the fake /epoch_info response's
	// end_time (default: the fixed historical timestamp 2000, decades
	// outside any graceHours window every other fixture in this file
	// relies on). Set this to place an epoch's Koios close time inside a
	// grace window deliberately, e.g. to drive CompareEpochAggregates'
	// reference_lag (StatusError) path instead of dingo_db_missing.
	endTimeUnix int64
}

// fakeKoiosAccountFixtures optionally extends newFakeKoiosServer with
// the /account_list and /account_reward_history endpoints. Zero value
// (the default for every existing caller passing no options) serves an empty
// address list and empty reward history for every epoch — indistinguishable
// from the pre-account-parity fake server for every test that never enables
// ObserverConfig.AccountsEnabled, since those tests never issue a request to
// either endpoint at all.
type fakeKoiosAccountFixtures struct {
	addresses      []string
	rewardsByEpoch map[uint64][]KoiosAccountRewardHistoryItem
}

type countingNotFoundTransport struct {
	requests *atomic.Int32
}

func (t countingNotFoundTransport) RoundTrip(
	req *http.Request,
) (*http.Response, error) {
	t.requests.Add(1)
	return &http.Response{
		StatusCode: http.StatusNotFound,
		Header:     make(http.Header),
		Body:       http.NoBody,
		Request:    req,
	}, nil
}

// newFakeKoiosServer serves a minimal, epoch-keyed Koios API: /pool_list and
// /pool_updates always report zero pools; /epoch_info and /totals serve
// exactly the epochs present in epochs (any other epoch number 404s, which
// the real client classifies as a permanent, non-retryable error).
// accounts is optional (pass nothing for the pre-account-parity behavior every
// existing caller relies on).
func newFakeKoiosServer(
	t *testing.T,
	epochs map[uint64]*fakeEpochRef,
	accounts ...fakeKoiosAccountFixtures,
) *httptest.Server {
	t.Helper()
	var acct fakeKoiosAccountFixtures
	if len(accounts) > 0 {
		acct = accounts[0]
	}
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/tip":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[{"epoch_no":999999}]`))
			case "/pool_list", "/pool_updates":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
			case "/account_list":
				w.WriteHeader(http.StatusOK)
				type listItem struct {
					StakeAddress string `json:"stake_address"`
				}
				items := make([]listItem, len(acct.addresses))
				for i, a := range acct.addresses {
					items[i] = listItem{StakeAddress: a}
				}
				b, _ := json.Marshal(items)
				_, _ = w.Write(b)
			case "/account_reward_history":
				var body struct {
					StakeAddresses []string `json:"_stake_addresses"`
					EpochNo        uint64   `json:"_epoch_no"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				requested := make(map[string]bool, len(body.StakeAddresses))
				for _, a := range body.StakeAddresses {
					requested[a] = true
				}
				// Filter to exactly the requested addresses rather than
				// always returning every configured address's rewards —
				// otherwise this fixture could never catch a client bug
				// that posts the wrong stake-address subset.
				var items []KoiosAccountRewardHistoryItem
				for _, item := range acct.rewardsByEpoch[body.EpochNo] {
					if requested[item.StakeAddress] {
						items = append(items, item)
					}
				}
				b, _ := json.Marshal(items)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(b)
			case "/epoch_info":
				epoch, ref, ok := lookupFakeEpoch(r, epochs)
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				endTime := int64(2000)
				if ref.endTimeUnix != 0 {
					endTime = ref.endTimeUnix
				}
				if attempt := ref.attempts.Add(1); attempt <= ref.notYetClosedFor {
					endTime = 0
				}
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%d,"era":"conway","out_sum":"100","fees":"10",`+
						`"tx_count":1,"blk_count":1,"start_time":1000,"end_time":%d,`+
						`"first_block_time":1000,"last_block_time":1999,"active_stake":"%s",`+
						`"total_rewards":"100","avg_blk_reward":"1"}]`,
					epoch,
					endTime,
					ref.activeStake,
				)
			case "/epoch_params":
				epoch, _, ok := lookupFakeEpoch(r, epochs)
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(
					w,
					previewBabbageEpochParamsTmpl,
					strconv.FormatUint(epoch, 10),
				)
			case "/totals":
				epoch, ref, ok := lookupFakeEpoch(r, epochs)
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%d,"treasury":"%s","reserves":"%s","fees":"%s","reward":"1"}]`,
					epoch,
					ref.treasury,
					ref.reserves,
					ref.fees,
				)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}),
	)
	t.Cleanup(srv.Close)
	return srv
}

func lookupFakeEpoch(
	r *http.Request,
	epochs map[uint64]*fakeEpochRef,
) (uint64, *fakeEpochRef, bool) {
	epoch, err := strconv.ParseUint(r.URL.Query().Get("_epoch_no"), 10, 64)
	if err != nil {
		return 0, nil, false
	}
	ref, ok := epochs[epoch]
	return epoch, ref, ok
}

func TestFetchAccountsIfNeededSkipsPreStakingEpoch(t *testing.T) {
	t.Parallel()

	cache, err := openTestCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
		Network:      "preview",
		Epoch:        0,
		PreStaking:   true,
		EpochEndTime: time.Now().Add(-time.Hour),
		FetchedAt:    time.Now(),
	}, nil, nil))

	var requests atomic.Int32
	o := &Observer{
		cfg:   ObserverConfig{Network: "preview"},
		cache: cache,
		koios: &KoiosClient{
			baseURL: "https://koios.invalid",
			http: &http.Client{Transport: countingNotFoundTransport{
				requests: &requests,
			}},
			limiter: newBurstLimiter(1, time.Second),
		},
	}

	require.NoError(t, o.fetchAccountsIfNeeded(context.Background(), 0))
	require.Zero(
		t,
		requests.Load(),
		"pre-staking account parity is empty by construction and must not call Koios",
	)
}

// seedDingoEpochAggregate writes epoch_summary at koiosEpoch-1 (the "stake
// epoch" CompareEpochAggregates reads total_active_stake from) and
// reward_ada_pots at koiosEpoch itself (unshifted), matching a fakeEpochRef
// with the same values so the pair compares as a clean PASS. It also seeds
// the epoch/pparams rows CompareEpochProtocolParams reads, matching the
// parameter set fakeKoiosServer serves — without them a clean-PASS epoch
// would report protocol parameters as missing, which is the correct finding
// for a node that has none but not what these tests are about.
func seedDingoEpochAggregate(
	t *testing.T,
	source *DatabaseSource,
	koiosEpoch, activeStake, treasury, reserves, fees uint64,
) {
	t.Helper()
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.EpochSummary{
		Epoch:            koiosEpoch - 1,
		TotalActiveStake: types.Uint64(activeStake),
		SnapshotReady:    true,
	}).Error)
	require.NoError(t, sqlDB.Create(&models.RewardAdaPots{
		Epoch:    koiosEpoch,
		Treasury: types.Uint64(treasury),
		Reserves: types.Uint64(reserves),
		Fees:     types.Uint64(fees),
	}).Error)
	seedDingoBabbageProtocolParams(t, sqlDB, koiosEpoch)
}

// setDingoActiveStake overwrites the stake-epoch active-stake row for
// koiosEpoch, simulating a rollback+replay that changes Dingo's committed
// reward state for an epoch that was already validated.
func setDingoActiveStake(
	t *testing.T,
	source *DatabaseSource,
	koiosEpoch, activeStake uint64,
) {
	t.Helper()
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Exec(
		`UPDATE epoch_summary SET total_active_stake = ? WHERE epoch = ?`,
		types.Uint64(activeStake), koiosEpoch-1,
	).Error)
}

func newTestObserver(
	t *testing.T,
	baseURL string,
	source *DatabaseSource,
	strict bool,
	onResult func(*EpochCompareResult),
) *Observer {
	t.Helper()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               baseURL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		Strict:                strict,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    3,
		FetchRetryDelay:       5 * time.Millisecond,
		OnResult:              onResult,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = o.Stop(context.Background())
	})
	return o
}

func publishEpochTransition(eb *event.EventBus, previousEpoch uint64) {
	eb.Publish(
		event.EpochTransitionEventType,
		event.NewEvent(
			event.EpochTransitionEventType,
			event.EpochTransitionEvent{
				PreviousEpoch: previousEpoch,
				NewEpoch:      previousEpoch + 1,
			},
		),
	)
}

// resultFeed collects the observer's OnResult emissions. OnResult runs after
// the result's check has committed, so receiving it is the event that says the
// state a test goes on to read is settled; the wait bound below only decides
// when a missing event becomes a failure, never whether a present one is seen.
// The buffer far exceeds any scenario here so the observer never blocks on a
// slow test goroutine.
type resultFeed struct {
	ch chan *EpochCompareResult
}

func newResultFeed() *resultFeed {
	return &resultFeed{ch: make(chan *EpochCompareResult, 256)}
}

func (f *resultFeed) onResult(r *EpochCompareResult) { f.ch <- r }

// await blocks until a result satisfying match arrives, discarding earlier
// ones.
func (f *resultFeed) await(
	t *testing.T,
	msg string,
	match func(*EpochCompareResult) bool,
) *EpochCompareResult {
	t.Helper()
	deadline := time.After(testutil.AsyncWait)
	for {
		select {
		case r := <-f.ch:
			if match(r) {
				return r
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s", msg)
		}
	}
}

// awaitStatuses evaluates done against the cached status summary now and again
// after every further result, which is every point at which the summary can
// change, so it blocks on observer events rather than polling.
func (f *resultFeed) awaitStatuses(
	t *testing.T,
	o *Observer,
	msg string,
	done func([]CheckEpochStatus) bool,
) {
	t.Helper()
	deadline := time.After(testutil.AsyncWait)
	for {
		statuses, err := o.cache.GetStatusSummary("preview")
		require.NoError(t, err)
		if done(statuses) {
			return
		}
		select {
		case <-f.ch:
		case <-deadline:
			t.Fatalf("timed out waiting for %s", msg)
		}
	}
}

// fatalSignal records FatalFunc calls and lets a test block on the first one.
type fatalSignal struct {
	count atomic.Int32
	ch    chan error
}

func newFatalSignal() *fatalSignal {
	return &fatalSignal{ch: make(chan error, 8)}
}

func (f *fatalSignal) fire(err error) {
	f.count.Add(1)
	f.ch <- err
}

func (f *fatalSignal) await(t *testing.T, msg string) error {
	t.Helper()
	return testutil.RequireReceive(t, f.ch, testutil.AsyncWait, msg)
}

// awaitQuotaRetryThenPass drives the quota-outage scenario shared by the
// strict-mode quota tests: the observer must issue a second quota-rejected
// request on its own (the scheduled retry) without firing FatalFunc, and must
// then validate the epoch once the quota is released. Each step blocks on an
// observer or server event.
func awaitQuotaRetryThenPass(
	t *testing.T,
	o *Observer,
	feed *resultFeed,
	fatal *fatalSignal,
	quotaHits <-chan struct{},
	quotaExhausted *atomic.Bool,
	epoch uint64,
	retryMsg string,
) {
	t.Helper()
	deadline := time.After(testutil.AsyncWait)
	for range 2 {
		select {
		case <-quotaHits:
		case err := <-fatal.ch:
			t.Fatalf("quota exhaustion must not call FatalFunc in strict mode: %v", err)
		case <-deadline:
			t.Fatalf("timed out waiting: %s", retryMsg)
		}
	}

	quotaExhausted.Store(false)
	feed.awaitStatuses(
		t, o, "epoch must validate once the quota is released",
		func(statuses []CheckEpochStatus) bool {
			for _, s := range statuses {
				if s.Epoch == epoch && s.Status == StatusPass {
					return true
				}
			}
			return false
		},
	)
	require.Equal(t, int32(0), fatal.count.Load())
}

func TestNewObserverRejectsNilSourceAndBadNetwork(t *testing.T) {
	t.Parallel()

	_, err := NewObserver(ObserverConfig{Network: "preview"})
	require.Error(t, err)

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)
	_, err = NewObserver(ObserverConfig{Network: "sanchonet", Source: source})
	require.Error(t, err)
}

// TestObserverCommitVisibilityAndEventOrdering drives the observer through
// its real EventBus subscription path (matching how node.go wires it) for
// two epochs published in order, and confirms both are validated in that
// same order — proving both commit visibility (the source sees exactly what
// was committed to the shared *database.Database before the event fired)
// and in-order event processing.
func TestObserverCommitVisibilityAndEventOrdering(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30"},
		6: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})

	results := make(chan *EpochCompareResult, 8)
	o := newTestObserver(
		t,
		srv.URL,
		source,
		true,
		func(r *EpochCompareResult) { results <- r },
	)

	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	// Start() runs before any reward state is committed, so its own
	// GetLatestEpoch()-driven historical backfill (see Start's doc comment)
	// has nothing to seed yet — this test is exercising the live event path
	// specifically, not that backfill.
	require.NoError(t, o.Start(context.Background()))

	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
	seedDingoEpochAggregate(t, source, 6, 2_000_000, 11, 21, 31)
	publishEpochTransition(eb, 5)
	publishEpochTransition(eb, 6)

	first := testutil.RequireReceive(
		t,
		results,
		testutil.AsyncWait,
		"epoch 5 result",
	)
	second := testutil.RequireReceive(
		t,
		results,
		testutil.AsyncWait,
		"epoch 6 result",
	)
	require.Equal(t, uint64(5), first.Epoch)
	require.Equal(t, StatusPass, first.Status)
	require.Equal(t, uint64(6), second.Epoch)
	require.Equal(t, StatusPass, second.Status)
}

// TestObserverDuplicateEventsAreIdempotent simulates dingo's documented
// double emission of an epoch.transition event for the same boundary
// (slot-clock-driven and block-driven) and confirms the epoch is still left
// in a single, consistent PASS state rather than duplicated/corrupted.
func TestObserverDuplicateEventsAreIdempotent(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30"},
		6: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})

	feed := newResultFeed()
	o := newTestObserver(t, srv.URL, source, true, feed.onResult)

	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	// See TestObserverCommitVisibilityAndEventOrdering: Start() before any
	// reward state exists means its own historical backfill has nothing to
	// do, so only the two (duplicate) live events below drive processing.
	require.NoError(t, o.Start(context.Background()))
	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
	seedDingoEpochAggregate(t, source, 6, 2_000_000, 11, 21, 31)
	publishEpochTransition(eb, 5)
	publishEpochTransition(eb, 5)
	// The bus delivers in publish order, so both duplicates are queued before
	// epoch 6's event. A batch drains in epoch order, so epoch 6's result can
	// only arrive after every pass over epoch 5: receiving it means the
	// duplicates are fully processed.
	publishEpochTransition(eb, 6)
	sentinel := feed.await(t, "epoch 6 result after the duplicates",
		func(r *EpochCompareResult) bool { return r.Epoch == 6 })
	require.Equal(t, StatusPass, sentinel.Status)

	statuses, err := o.cache.GetStatusSummary("preview")
	require.NoError(t, err)
	require.Len(
		t,
		statuses,
		2,
		"duplicate events for the same epoch must not create duplicate status rows",
	)
	for _, s := range statuses {
		require.Equal(t, StatusPass, s.Status, "epoch %d", s.Epoch)
	}
}

// TestObserverRestartResumesBacklogWithoutReprocessingOrSkipping verifies
// the cache.db-as-checkpoint design: a fresh Observer started against the
// same cache and the same (still-open, live) database picks up exactly the
// backlog it needs — the newly closed epoch — without redoing already-PASS
// work and without skipping it either.
func TestObserverRestartResumesBacklogWithoutReprocessingOrSkipping(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30"},
		6: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})

	cachePath := filepath.Join(t.TempDir(), "cache.db")

	feed1 := newResultFeed()
	first, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: cachePath, Source: source, Strict: false,
		Logger:   slog.New(slog.DiscardHandler),
		OnResult: feed1.onResult,
	})
	require.NoError(t, err)
	eb1 := event.NewEventBus(nil, nil)
	defer eb1.Stop()
	eb1.SubscribeFunc(
		event.EpochTransitionEventType,
		first.HandleEpochTransitionEvent,
	)
	// Start() before any reward state exists: its own historical backfill
	// (see Start's doc comment) has nothing to seed, so only the live event
	// below drives this first run.
	require.NoError(t, first.Start(context.Background()))
	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
	publishEpochTransition(eb1, 5)
	pass5 := feed1.await(t, "epoch 5 result before restart",
		func(r *EpochCompareResult) bool { return r.Epoch == 5 })
	require.Equal(t, StatusPass, pass5.Status)
	info, err := first.cache.GetEpochInfo("preview", 5)
	require.NoError(t, err)
	require.NotNil(t, info, "epoch 5's koios reference should be cached before restart")
	require.NoError(t, first.Stop(context.Background()))

	// "Restart": epoch 6 is now closed on Dingo's side too. A second Observer
	// attaches to the same cache.db (the sole persisted checkpoint) and the
	// same live database, then receives a fresh live event for the new
	// epoch — modeling a node restart where the observer resubscribes and
	// picks up exactly where it left off, neither re-validating epoch 5 nor
	// missing epoch 6. (Start's own historical-backfill seeding, covered by
	// the dedicated fetch/check unit tests, is deliberately not what this
	// test exercises — see its doc comment on the Dingo/Koios epoch-number
	// offset that makes it an approximate floor, not exact per-epoch
	// tracking.)
	seedDingoEpochAggregate(t, source, 6, 2_000_000, 11, 21, 31)
	feed2 := newResultFeed()
	second, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: cachePath, Source: source, Strict: false,
		Logger:   slog.New(slog.DiscardHandler),
		OnResult: feed2.onResult,
	})
	require.NoError(t, err)
	defer func() { _ = second.Stop(context.Background()) }()
	eb2 := event.NewEventBus(nil, nil)
	defer eb2.Stop()
	eb2.SubscribeFunc(
		event.EpochTransitionEventType,
		second.HandleEpochTransitionEvent,
	)
	require.NoError(t, second.Start(context.Background()))
	publishEpochTransition(eb2, 6)

	feed2.awaitStatuses(
		t,
		second,
		"restart should validate epoch 6 without losing epoch 5's result",
		func(statuses []CheckEpochStatus) bool {
			byEpoch := map[uint64]string{}
			for _, s := range statuses {
				byEpoch[s.Epoch] = s.Status
			}
			return byEpoch[5] == StatusPass && byEpoch[6] == StatusPass
		},
	)
}

// TestObserverRollbackReChecksSameEpoch simulates a rollback+replay that
// changes Dingo's committed reward state for an already-validated epoch: a
// fresh event.EpochTransitionEvent for the same PreviousEpoch must be
// re-validated against the corrected state (here, deliberately made wrong),
// not silently left at its stale PASS.
func TestObserverRollbackReChecksSameEpoch(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {activeStake: "1000000", treasury: "10", reserves: "20", fees: "30"},
	})

	results := make(chan *EpochCompareResult, 8)
	o := newTestObserver(
		t,
		srv.URL,
		source,
		false,
		func(r *EpochCompareResult) { results <- r },
	)
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	// Start() before any reward state is committed, so its own
	// GetLatestEpoch()-driven historical backfill (see Start's doc comment)
	// has nothing to seed -- matching TestObserverCommitVisibilityAndEvent
	// Ordering's identical reasoning. Otherwise Start would also enqueue
	// epochs 0..3 (this fake Koios server has no reference for them) as
	// backlog, and since processEpoch now reports every outcome via
	// OnResult (including genuine fetch/check errors -- see reportError),
	// those unrelated results could arrive on the same results channel
	// ahead of the epoch-5 result this test actually asserts on.
	require.NoError(t, o.Start(context.Background()))
	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)

	publishEpochTransition(eb, 5)
	first := testutil.RequireReceive(
		t,
		results,
		testutil.AsyncWait,
		"first pass result",
	)
	require.Equal(t, StatusPass, first.Status)

	// Simulate a rollback that replays epoch 5's boundary with different
	// committed reward state (Koios's cached reference is unchanged).
	setDingoActiveStake(t, source, 5, 999)
	publishEpochTransition(eb, 5)
	second := testutil.RequireReceive(
		t,
		results,
		testutil.AsyncWait,
		"re-check after rollback",
	)
	require.Equal(
		t,
		StatusFail,
		second.Status,
		"a re-signaled epoch must be revalidated against corrected state, not trusted from its stale PASS",
	)
}

// TestObserverStrictModeCancelsOnFirstMismatch confirms strict mode fires
// FatalFunc exactly once on the first failure and does not go on to process
// a second, later-sorted epoch queued in the same batch.
func TestObserverStrictModeCancelsOnFirstMismatch(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)
	// Epoch 5: Dingo disagrees with Koios (mismatch). Epoch 6: would pass,
	// but strict mode must never reach it once 5 fails. Seeded after Start
	// below (see TestObserverCommitVisibilityAndEventOrdering) so Start's own
	// historical backfill has nothing to do yet.

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {
			activeStake: "999999999",
			treasury:    "10",
			reserves:    "20",
			fees:        "30",
		}, // mismatch
		6: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})

	fatal := newFatalSignal()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source: source, Strict: true, Logger: slog.New(slog.DiscardHandler),
		FatalFunc: fatal.fire,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)
	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
	seedDingoEpochAggregate(t, source, 6, 2_000_000, 11, 21, 31)
	// Publish both in the same tick (before run() drains) so they land in
	// one sorted batch — proving strict mode stops the batch, not just the
	// individual epoch.
	publishEpochTransition(eb, 5)
	publishEpochTransition(eb, 6)

	require.Error(t, fatal.await(
		t, "strict mode must call FatalFunc on the first mismatch"))

	// run() checks stopping() right after processEpoch returns and exits
	// instead of moving to epoch 6. Waiting for that exit makes the absence
	// check below final; reading earlier would only see epoch 6 missing
	// because it had not run yet.
	runExited := make(chan struct{})
	go func() {
		o.wg.Wait()
		close(runExited)
	}()
	testutil.RequireReceive(
		t, runExited, testutil.AsyncWait,
		"strict mode must stop the run loop after the first fatal mismatch",
	)
	statuses, err := o.cache.GetStatusSummary("preview")
	require.NoError(t, err)
	require.Len(
		t,
		statuses,
		1,
		"epoch 6 must never be checked once strict mode stopped on epoch 5",
	)
	require.Equal(t, uint64(5), statuses[0].Epoch)
	require.Equal(
		t,
		int32(1),
		fatal.count.Load(),
		"FatalFunc must fire at most once",
	)
}

// TestObserverStrictModeCancelsOnAccountMismatch is the observer-level
// proof: with ObserverConfig.AccountsEnabled, a per-account exact-parity
// mismatch (not merely a pool/aggregate one, as
// TestObserverStrictModeCancelsOnFirstMismatch already covers) fires
// FatalFunc in strict mode exactly the same way. Epoch-level aggregates
// match cleanly here, isolating the failure to the account phase alone.
func TestObserverStrictModeCancelsOnAccountMismatch(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	const koiosEpoch = uint64(5)
	const stakeEpoch = koiosEpoch - 1

	stakingKey := testPoolKeyHash(t, 0x55)
	addr, err := StakeAddressFromCredential(
		"preview", stakingKey, 0)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		koiosEpoch: {
			activeStake: "1000000",
			treasury:    "10",
			reserves:    "20",
			fees:        "30",
		},
	}, fakeKoiosAccountFixtures{
		addresses: []string{addr},
		rewardsByEpoch: map[uint64][]KoiosAccountRewardHistoryItem{
			koiosEpoch: {{
				StakeAddress: addr,
				EarnedEpoch:  koiosEpoch,
				Amount:       "9999999", // deliberately wrong
				Type:         "member",
			}},
		},
	})

	fatal := newFatalSignal()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		Strict:                true,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		FatalFunc:             fatal.fire,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	seedDingoEpochAggregate(t, source, koiosEpoch, 1_000_000, 10, 20, 30)
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.RewardAccountOutput{
		Epoch:       stakeEpoch,
		StakingKey:  stakingKey,
		PoolKeyHash: testPoolKeyHash(t, 0x66),
		RewardType:  "member",
		Amount: types.Uint64(
			1_000_000,
		), // matches epoch aggregate above, differs from koios's 9999999
		Spendable: true,
	}).Error)

	publishEpochTransition(eb, koiosEpoch)

	require.Error(t, fatal.await(
		t, "strict mode must call FatalFunc on an account-level mismatch"))
}

// TestObserverNonStrictModeContinuesAfterFailure confirms non-strict mode
// records a failure but keeps validating subsequent epochs, and never calls
// FatalFunc.
func TestObserverNonStrictModeContinuesAfterFailure(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {
			activeStake: "999999999",
			treasury:    "10",
			reserves:    "20",
			fees:        "30",
		}, // mismatch
		6: {
			activeStake: "2000000",
			treasury:    "11",
			reserves:    "21",
			fees:        "31",
		}, // passes
	})

	var fatalCount atomic.Int32
	feed := newResultFeed()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source: source, Strict: false, Logger: slog.New(slog.DiscardHandler),
		FatalFunc: func(error) { fatalCount.Add(1) },
		OnResult:  feed.onResult,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()
	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)
	seedDingoEpochAggregate(t, source, 5, 1_000_000, 10, 20, 30)
	seedDingoEpochAggregate(t, source, 6, 2_000_000, 11, 21, 31)
	publishEpochTransition(eb, 5)
	publishEpochTransition(eb, 6)

	feed.awaitStatuses(
		t, o, "non-strict mode must still validate both epochs",
		func(statuses []CheckEpochStatus) bool { return len(statuses) == 2 },
	)

	statuses, err := o.cache.GetStatusSummary("preview")
	require.NoError(t, err)
	byEpoch := map[uint64]string{}
	for _, s := range statuses {
		byEpoch[s.Epoch] = s.Status
	}
	require.Equal(t, StatusFail, byEpoch[5])
	require.Equal(t, StatusPass, byEpoch[6])
	require.Equal(
		t,
		int32(0),
		fatalCount.Load(),
		"non-strict mode must never call FatalFunc",
	)
}

// TestObserverStrictModeDoesNotFatalOnReferenceLagOnly guards against fatal
// shutdown on reference lag: an epoch whose only significant mismatches are
// reference_lag (Koios's data had not caught up, so the comparison could not be
// trusted yet) must never fire FatalFunc in strict mode. Epoch 5 is left
// unseeded on the Dingo side while its fake Koios epoch_info reports a recent
// end_time inside the configured grace window, so the comparison emits only
// reference_lag mismatches. Epoch 7 is seeded normally and passes; both are
// published in the same batch (as in
// TestObserverStrictModeCancelsOnFirstMismatch) so epoch 7 being checked at all
// proves strict mode did not stop on epoch 5.
//
// It runs once per queue: processEpoch and processAccountEpoch each call fail
// on their own result, so each call site needs its own proof.
//
// 7 rather than 6 because seedDingoEpochAggregate writes the epoch_summary
// row at koiosEpoch-1: seeding epoch 6 would also create epoch 5's summary,
// leaving epoch 5 half-present and yielding a dingo_db_missing
// reward_ada_pots row instead of the reference_lag the incident reported.
func TestObserverStrictModeDoesNotFatalOnReferenceLagOnly(t *testing.T) {
	t.Parallel()

	for _, accounts := range []bool{false, true} {
		t.Run(fmt.Sprintf("accounts=%t", accounts), func(t *testing.T) {
			t.Parallel()
			run := runStrictUnseededEpoch5(
				t,
				time.Now().Add(-time.Hour).Unix(),
				accounts,
			)
			fatalCount, o := run.fatalCount, run.o
			// Each queue reports epochs 5 and 7 once, and processes them in
			// that order, so receiving both of a queue's results proves it
			// did not stop on epoch 5. The account queue is the second
			// reporter only when accounts are enabled. Results are emitted
			// after the check's commit, so the cache reads below need no
			// polling.
			wantResults := []uint64{5, 7}
			if accounts {
				wantResults = []uint64{5, 5, 7, 7}
			}
			gotResults := make([]uint64, 0, len(wantResults))
			for range wantResults {
				gotResults = append(gotResults, run.awaitResult(t).Epoch)
			}
			require.ElementsMatch(t, wantResults, gotResults)
			if accounts {
				statuses, err := o.cache.GetStatusSummary("preview")
				require.NoError(t, err)
				var accountPhase7 bool
				for _, s := range statuses {
					if s.Epoch == 7 && s.AccountStatus != "" {
						accountPhase7 = true
					}
				}
				require.True(
					t,
					accountPhase7,
					"account queue must still validate epoch 7",
				)
			}

			statuses, err := o.cache.GetStatusSummary("preview")
			require.NoError(t, err)
			byEpoch := map[uint64]string{}
			for _, s := range statuses {
				byEpoch[s.Epoch] = s.Status
			}
			require.Equal(t, StatusError, byEpoch[5])
			require.Equal(t, StatusPass, byEpoch[7])
			// Pin the ERROR to the exact category: dingo_db_missing is
			// also ERROR-severity but stays fatal (see
			// TestObserverStrictModeFatalsOnDBMissingPastGrace).
			mismatches, err := o.cache.GetMismatches("preview", 5, "")
			require.NoError(t, err)
			require.NotEmpty(t, mismatches)
			for _, m := range mismatches {
				require.Equal(
					t,
					CategoryReferenceLag,
					m.Category,
					"field %s",
					m.Field,
				)
			}
			require.Equal(
				t,
				int32(0),
				fatalCount.Load(),
				"strict mode must never call FatalFunc on a reference_lag-only result",
			)
		})
	}
}

// TestObserverStrictModeFatalsOnDBMissingPastGrace is the negative control for
// TestObserverStrictModeDoesNotFatalOnReferenceLagOnly: the same unseeded
// epoch 5, but with Koios's end_time far outside the grace window, reads as
// dingo_db_missing. That shares reference_lag's ERROR severity but means Dingo
// never wrote a row it should have, so strict mode must still stop.
func TestObserverStrictModeFatalsOnDBMissingPastGrace(t *testing.T) {
	t.Parallel()

	run := runStrictUnseededEpoch5(t, 0, false)
	o, fatalCount := run.o, run.fatalCount
	// No result is awaited because the fatal call is the event under test.
	testutil.RequireReceive(
		t,
		run.fatal,
		testutil.AsyncWait,
		"strict mode must call FatalFunc on dingo_db_missing past the "+
			"grace window",
	)
	require.Equal(
		t,
		int32(1),
		fatalCount.Load(),
		"strict mode must call FatalFunc on dingo_db_missing past the "+
			"grace window",
	)

	mismatches, err := o.cache.GetMismatches("preview", 5, "")
	require.NoError(t, err)
	require.NotEmpty(t, mismatches)
	for _, m := range mismatches {
		require.Equal(t, CategoryDBMissing, m.Category, "field %s", m.Field)
	}
}

// strictRun is a started strict observer from runStrictUnseededEpoch5 together
// with the events it reports, so a test can block on them rather than poll the
// cache against a deadline.
type strictRun struct {
	o          *Observer
	fatalCount *atomic.Int32
	// results receives every result the observer emits.
	results chan *EpochCompareResult
	// fatal receives once per FatalFunc call.
	fatal chan error
}

// awaitResult blocks for the next emitted result. A FatalFunc call fails the
// test at once, since the queues stop after it and no further result would
// ever arrive. testutil.AsyncWait only turns a stuck observer into a named
// failure; the receive is what makes the test pass.
func (r *strictRun) awaitResult(t *testing.T) *EpochCompareResult {
	t.Helper()
	select {
	case res := <-r.results:
		return res
	case err := <-r.fatal:
		require.FailNow(t, "FatalFunc called", "%v", err)
		return nil
	case <-time.After(testutil.AsyncWait):
		require.FailNow(t, "timeout waiting for an observer result")
		return nil
	}
}

// runStrictUnseededEpoch5 starts a strict observer (GraceHours 24) against a
// fake Koios serving epochs 5 and 7, seeds only epoch 7 on the Dingo side, and
// publishes both transitions in one batch. endTimeUnix overrides epoch 5's
// Koios end_time; 0 keeps the fixture default, far outside the grace window.
func runStrictUnseededEpoch5(
	t *testing.T,
	endTimeUnix int64,
	accountsEnabled bool,
) *strictRun {
	t.Helper()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {
			activeStake: "1000000",
			treasury:    "10",
			reserves:    "20",
			fees:        "30",
			endTimeUnix: endTimeUnix,
		},
		7: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})

	fatalCount := &atomic.Int32{}
	results := make(chan *EpochCompareResult, 8)
	fatal := make(chan error, 8)
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source: source, Strict: true, GraceHours: 24,
		AccountsEnabled: accountsEnabled,
		Logger:          slog.New(slog.DiscardHandler),
		OnResult:        func(r *EpochCompareResult) { results <- r },
		FatalFunc: func(err error) {
			fatalCount.Add(1)
			fatal <- err
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	t.Cleanup(eb.Stop)
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)
	seedDingoEpochAggregate(t, source, 7, 2_000_000, 11, 21, 31)
	publishEpochTransition(eb, 5)
	publishEpochTransition(eb, 7)
	return &strictRun{o: o, fatalCount: fatalCount, results: results, fatal: fatal}
}

// TestObserverCancellationStopsPromptly confirms cancelling the context
// passed to Start makes the background goroutine exit promptly, and that
// Stop does not hang waiting for it.
func TestObserverCancellationStopsPromptly(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	o, err := NewObserver(ObserverConfig{
		Network:   "preview",
		CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source:    source,
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, o.Start(ctx))
	cancel()

	done := make(chan struct{})
	go func() {
		o.wg.Wait()
		close(done)
	}()
	testutil.RequireReceive(
		t,
		done,
		testutil.AsyncWait,
		"run() must exit promptly after ctx cancellation",
	)

	stopCtx, stopCancel := context.WithTimeout(
		context.Background(),
		testutil.AsyncWait,
	)
	defer stopCancel()
	require.NoError(t, o.Stop(stopCtx))
}

// TestObserverConcurrentStopCallsDoNotPanic exercises the same double
// invocation but from two goroutines racing each other, matching the actual
// shape of the regression: node.go's started-stack cleanup (on a startup
// failure) and node_shutdown.go's shutdown() path can both end up calling
// Stop() on the same Observer with no ordering guarantee between them.
func TestObserverConcurrentStopCallsDoNotPanic(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	o, err := NewObserver(ObserverConfig{
		Network:   "preview",
		CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source:    source,
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	require.NoError(t, o.Start(context.Background()))

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = o.Stop(context.Background())
		}(i)
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
}

// TestObserverStartSeedsBacklogForMissingAccountCoverage is the
// observer-backlog-seeding regression test for the account-coverage-blind
// epoch-selection bug found in the per-account phase: an epoch whose pool data
// and check status are already fine (fresh koios_epoch_info, a fresh persisted
// PASS) but whose koios_account_coverage row is entirely absent — the realistic
// state a Dingo deployment upgrading from a pre-account-parity koios-parity
// attach would be in — must still be added to Start's seeded backlog purely
// because its account coverage is missing, independent of whatever
// GetEpochsNeedingCheck/GetUncachedEpochs already decided about it.
//
// Before the fix, Start's backlog seeding only consulted
// GetEpochsNeedingCheck (pool/aggregate staleness) and GetUncachedEpochs
// (pool presence); neither would ever select this epoch, so
// o.pending would stay empty for it and it would never be (re)checked —
// the stale pool-only PASS would persist forever with zero per-account
// validation ever attempted, even with ObserverConfig.AccountsEnabled true.
func TestObserverStartSeedsBacklogForMissingAccountCoverage(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	const koiosEpoch = uint64(5)
	const stakeEpoch = koiosEpoch - 1

	stakingKey := testPoolKeyHash(t, 0x77)
	addr, err := StakeAddressFromCredential(
		"preview", stakingKey, 0)
	require.NoError(t, err)

	// The cached epoch lets fetchPoolsIfNeeded skip pool and epoch reference
	// requests. This fixture serves the account reference data.
	srv := newFakeKoiosServer(
		t,
		map[uint64]*fakeEpochRef{},
		fakeKoiosAccountFixtures{
			addresses: []string{addr},
			rewardsByEpoch: map[uint64][]KoiosAccountRewardHistoryItem{
				koiosEpoch: {{
					StakeAddress: addr,
					EarnedEpoch:  koiosEpoch,
					Amount:       "1000000",
					Type:         "member",
				}},
			},
		},
	)

	cachePath := filepath.Join(t.TempDir(), "cache.db")
	cache, err := openTestCache(cachePath, nil)
	require.NoError(t, err)
	seedKoiosSource(t, cache, "preview", srv.URL)

	fetchedAt := time.Now().Add(-time.Hour).UTC()
	require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
		Network:      "preview",
		Epoch:        koiosEpoch,
		ActiveStake:  "1000000",
		EpochEndTime: fetchedAt,
		FetchedAt:    fetchedAt,
	}, nil, &KoiosTotals{
		Treasury:  "10",
		Reserves:  "20",
		Fees:      "30",
		Reward:    "1",
		FetchedAt: fetchedAt,
	}))
	// This cache is built directly rather than fetched, so it also needs the
	// /epoch_params reference row a fetch would have written; without it the
	// epoch correctly reports incomplete protocol-parameter reference data.
	seedKoiosBabbageProtocolParams(t, cache, "preview", koiosEpoch)
	require.NoError(t, cache.UpsertCheckEpochStatus(CheckEpochStatus{
		Network:       "preview",
		Epoch:         koiosEpoch,
		LastCheckedAt: fetchedAt.Add(time.Minute),
		Status:        StatusPass,
	}))
	// Epochs 0..koiosEpoch-1 must look fully settled (fetched, checked PASS,
	// AND complete account coverage) so Start's OTHER backlog sources
	// (GetUncachedEpochs' full-range scan, GetEpochsNeedingCheck's ordinary
	// staleness check) don't also enqueue them — this test isolates the one
	// new seeding path under test (missing account coverage alone) from the
	// pre-existing "epoch never fetched at all" backlog case, which every
	// other Observer test already covers.
	for e := range koiosEpoch {
		require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
			Network:      "preview",
			Epoch:        e,
			ActiveStake:  "1",
			EpochEndTime: fetchedAt,
			FetchedAt:    fetchedAt,
		}, nil, &KoiosTotals{
			Treasury:  "1",
			Reserves:  "1",
			Fees:      "1",
			Reward:    "1",
			FetchedAt: fetchedAt,
		}))
		seedKoiosBabbageProtocolParams(t, cache, "preview", e)
		require.NoError(t, cache.UpsertCheckEpochStatus(CheckEpochStatus{
			Network:       "preview",
			Epoch:         e,
			LastCheckedAt: fetchedAt.Add(time.Minute),
			Status:        StatusPass,
		}))
		require.NoError(
			t,
			cache.CommitAccountRewardsForEpoch(
				"preview",
				e,
				nil,
				0,
				true,
				fetchedAt,
			),
		)
	}
	require.NoError(t, cache.Close())

	// Dingo-side committed state matching the fake Koios fixtures above, so
	// a genuine re-check (not just an acct_coverage_incomplete error) can
	// pass -- proof this is a real re-validation, not merely detecting the
	// absence of coverage.
	seedDingoEpochAggregate(t, source, koiosEpoch, 1_000_000, 10, 20, 30)
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.RewardAccountOutput{
		Epoch:       stakeEpoch,
		StakingKey:  stakingKey,
		PoolKeyHash: testPoolKeyHash(t, 0x88),
		RewardType:  "member",
		Amount:      types.Uint64(1_000_000),
		Spendable:   true,
	}).Error)
	// Push Dingo's own "current epoch" past koiosEpoch so Start's
	// GetLatestEpoch-derived throughEpoch bound (latest-1) includes it.
	require.NoError(
		t,
		sqlDB.Create(
			&models.EpochSummary{Epoch: koiosEpoch + 1, SnapshotReady: true},
		).Error,
	)

	results := make(chan *EpochCompareResult, 4)
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             cachePath,
		Source:                source,
		Strict:                false,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    3,
		FetchRetryDelay:       5 * time.Millisecond,
		OnResult:              func(r *EpochCompareResult) { results <- r },
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	require.NoError(t, o.Start(context.Background()))

	// The aggregate queue checks the same epoch and reports first in the
	// common case; only the account queue's result speaks for the coverage
	// this test is about, so skip past anything that does not carry it.
	var result *EpochCompareResult
	for {
		result = testutil.RequireReceive(
			t,
			results,
			testutil.AsyncWait,
			"epoch 5 should be picked up from Start's backlog purely due to missing account coverage",
		)
		if result.CoversScope(ScopeAccount) {
			break
		}
	}
	require.Equal(t, koiosEpoch, result.Epoch)
	require.Equal(
		t,
		StatusPass,
		result.Status,
		"a genuine re-validation (not the stale pool-only PASS) should now include a real per-account comparison and pass",
	)

	cov, err := o.cache.GetAccountCoverage("preview", koiosEpoch)
	require.NoError(t, err)
	require.True(
		t,
		cov.Complete,
		"the account backfill triggered by Start's backlog seeding must have completed",
	)
}

// TestObserverFetchIfNeededRetriesTransientThenSucceeds is a focused unit
// test of the bounded fetch-retry policy fetchIfNeeded uses to ride out
// Koios not having fully closed an epoch out yet (fetchEpoch's real,
// retryable end_time==0 rejection) — a transient condition expected mainly
// near live tip, distinct from a permanent (ErrKoiosPermanent) failure.
func TestObserverFetchIfNeededRetriesTransientThenSucceeds(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		5: {
			activeStake:     "1000000",
			treasury:        "10",
			reserves:        "20",
			fees:            "30",
			notYetClosedFor: 2,
		},
	})

	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source: source, Logger: slog.New(slog.DiscardHandler),
		FetchRetryAttempts: 5, FetchRetryDelay: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	require.NoError(t, o.fetchIfNeeded(context.Background(), 5))
	uncached, err := o.cache.GetUncachedEpochs("preview", 5, 5)
	require.NoError(t, err)
	require.Empty(
		t,
		uncached,
		"epoch 5 should be cached after the retry loop succeeds",
	)
}

// TestObserverFetchAccountsIfNeededPropagatesCoverageDBError guards against
// fetchAccountsIfNeeded conflating a genuine koios_account_coverage query
// failure with "no fetch attempted yet" (sql.ErrNoRows), which used to fall
// through silently into the fetch retry loop. Replacing the coverage table
// with one missing the "complete" column produces a real, non-ErrNoRows
// error from the SELECT; fetchAccountsIfNeeded must propagate it directly
// rather than treating it as "needs fetching".
func TestObserverFetchAccountsIfNeededPropagatesCoverageDBError(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	// No epochs configured — if this ever fell through to the fetch retry
	// loop instead of propagating the coverage error, every request would
	// permanently fail Koios-side and produce a different error message.
	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{})

	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    5,
		FetchRetryDelay:       5 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	_, err = o.cache.db.Exec("DROP TABLE koios_account_coverage")
	require.NoError(t, err)
	_, err = o.cache.db.Exec(`CREATE TABLE koios_account_coverage (
		id INTEGER PRIMARY KEY AUTOINCREMENT, network TEXT NOT NULL, epoch INTEGER NOT NULL,
		requested_count INTEGER NOT NULL DEFAULT 0, fetched_count INTEGER NOT NULL DEFAULT 0,
		fetched_at DATETIME NOT NULL)`)
	require.NoError(t, err)

	err = o.fetchAccountsIfNeeded(context.Background(), 5)
	require.Error(t, err)
	require.Contains(t, err.Error(), "get account coverage")
}

// TestObserverFetchIfNeededSurfacesPermanentErrorImmediately confirms a
// permanent Koios error (here, an epoch never present in the fake server's
// map, which 404s and the real client classifies as permanent) is not
// retried FetchRetryAttempts times before failing.
func TestObserverFetchIfNeededSurfacesPermanentErrorImmediately(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{})

	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview", CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source: source, Logger: slog.New(slog.DiscardHandler),
		FetchRetryAttempts: 5, FetchRetryDelay: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	err = o.fetchIfNeeded(context.Background(), 9)
	require.Error(t, err)
}

// TestObserverBackfillsParamsForAPreExistingCache pins that the in-process
// observer gains a parameter row for an epoch cached before parameter
// comparison existed.
//
// The test drives Start, not fetchIfNeeded, because the gap is a queuing
// decision and not a fetching one. GetUncachedEpochs reports such an epoch as
// cached — it has a koios_epoch_info row — and a prior PASS keeps
// GetEpochsNeedingCheck from returning it, so nothing puts it in the backlog
// and fetchIfNeeded is never called for it at all. Calling fetchIfNeeded
// directly would exercise the gate while skipping the decision that has to
// reach it.
//
// Every epoch in range is therefore already cached and already PASSed here:
// the parameter row is the only thing missing, so the epoch is queued for
// that reason or not at all.
func TestObserverBackfillsParamsForAPreExistingCache(t *testing.T) {
	t.Parallel()

	const network = "preview"
	// Epochs 0 and 1 are pre-staking; 2 is the upgraded-cache epoch under
	// test. Dingo's latest epoch is 3, so the observer's safely-closed bound
	// is exactly 2.
	const epoch = uint64(2)

	var paramsCalls, epochInfoCalls atomic.Int32
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/tip":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[{"epoch_no":999999}]`))
			case "/pool_list", "/pool_updates":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
			case "/epoch_info":
				epochInfoCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(w, validEpochInfoTmpl,
					r.URL.Query().Get("_epoch_no"))
			case "/epoch_params":
				paramsCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(w, validEpochParamsTmpl,
					r.URL.Query().Get("_epoch_no"))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
			}
		}),
	)
	defer srv.Close()

	cachePath := filepath.Join(t.TempDir(), "cache.db")
	cache, err := openTestCache(cachePath, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	seedKoiosSource(t, cache, network, srv.URL)
	fetchedAt := time.Now().UTC().Add(-time.Hour)
	for e := uint64(0); e <= epoch; e++ {
		// The upgraded-cache shape: pool-level data present, no parameter
		// row. Epochs 0 and 1 carry the pre-staking marker, which is why
		// they never gain a parameter row and must not be queued for one.
		info := KoiosEpochInfo{
			Network:      network,
			Epoch:        e,
			ActiveStake:  "12345",
			EpochEndTime: fetchedAt,
			FetchedAt:    fetchedAt,
			PreStaking:   e < epoch,
		}
		require.NoError(t, cache.CommitEpochData(info, nil, &KoiosTotals{
			Treasury: "1", Reserves: "1", Fees: "1", Reward: "1",
			FetchedAt: fetchedAt,
		}))
		// A stored PASS newer than fetched_at removes the only other reason
		// Start would queue the epoch.
		require.NoError(t, cache.UpsertCheckEpochStatus(CheckEpochStatus{
			Network:       network,
			Epoch:         e,
			LastCheckedAt: fetchedAt.Add(time.Minute),
			Status:        StatusPass,
		}))
	}
	require.NoError(t, cache.Close())

	feed := newResultFeed()
	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)
	// Puts an epoch_summary row at epoch 3, so GetLatestEpoch is 3 and the
	// observer's safely-closed bound is 2.
	seedDingoEpochAggregate(t, source, 4, 1_000_000, 10, 20, 30)

	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               network,
		CachePath:             cachePath,
		Source:                source,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    2,
		FetchRetryDelay:       time.Millisecond,
		OnResult:              feed.onResult,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.Start(context.Background()))

	feed.await(t, "Start must queue the epoch whose parameter row is missing",
		func(r *EpochCompareResult) bool { return r.Epoch == epoch })
	got, err := o.cache.GetEpochParams(network, epoch)
	require.NoError(t, err)
	require.NotNil(t, got, "the backfilled epoch must gain a parameter row")

	require.Equal(t, int32(1), paramsCalls.Load(),
		"exactly the one epoch missing a parameter row is backfilled; the "+
			"pre-staking epochs have no Koios parameter row to fetch")
	require.Equal(t, int32(0), epochInfoCalls.Load(),
		"pool-level data was already cached; the parameter backfill must "+
			"not re-request /epoch_info")
}

// TestObserverAggregateCheckDoesNotWaitForSlowAccountFetch is the queue-split
// regression test: a slow per-account Koios fetch for one epoch must never
// hold up the fast pool/aggregate check for a later epoch, since the fast
// check alone is what can catch a reward-round defect in strict mode before
// an unbounded per-account backlog develops.
//
// Epoch 5's /account_reward_history request blocks until the test releases
// it, simulating the live-observed ~17-minutes-per-epoch account-fetch
// bottleneck. Epoch 6 carries a genuine Koios/Dingo aggregate mismatch.
// Before the fix, Observer.run processed epochs strictly in order through one
// fetchIfNeeded call that fetched pools+params+accounts before ever invoking
// CheckEpoch, so epoch 6 was never even fetched — let alone checked — while
// epoch 5's account fetch was blocked, and FatalFunc never fired. After the
// fix, the fast aggregate queue never calls the account endpoint at all and
// reaches epoch 6 independently of the slow account queue's own progress.
func TestObserverAggregateCheckDoesNotWaitForSlowAccountFetch(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	const slowEpoch = uint64(5)
	const mismatchEpoch = uint64(6)

	stakingKey := testPoolKeyHash(t, 0x99)
	addr, err := StakeAddressFromCredential(
		"preview", stakingKey, 0)
	require.NoError(t, err)

	blockAccountFetch := make(chan struct{})
	accountFetchStarted := make(chan struct{})
	var accountFetchStartedOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/tip":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[{"epoch_no":999999}]`))
			case "/pool_list", "/pool_updates":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
			case "/account_list":
				w.WriteHeader(http.StatusOK)
				b, _ := json.Marshal(
					[]map[string]string{{"stake_address": addr}},
				)
				_, _ = w.Write(b)
			case "/account_reward_history":
				var body struct {
					StakeAddresses []string `json:"_stake_addresses"`
					EpochNo        uint64   `json:"_epoch_no"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body.EpochNo == slowEpoch {
					accountFetchStartedOnce.Do(
						func() { close(accountFetchStarted) },
					)
					select {
					case <-blockAccountFetch:
					case <-r.Context().Done():
					}
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
			case "/epoch_info":
				epoch, perr := strconv.ParseUint(
					r.URL.Query().Get("_epoch_no"), 10, 64,
				)
				require.NoError(t, perr)
				activeStake := "1000000"
				if epoch == mismatchEpoch {
					activeStake = "999999999" // deliberately mismatched
				}
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%d,"era":"conway","out_sum":"100","fees":"10",`+
						`"tx_count":1,"blk_count":1,"start_time":1000,"end_time":2000,`+
						`"first_block_time":1000,"last_block_time":1999,"active_stake":"%s",`+
						`"total_rewards":"100","avg_blk_reward":"1"}]`,
					epoch,
					activeStake,
				)
			case "/epoch_params":
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(
					w,
					previewBabbageEpochParamsTmpl,
					r.URL.Query().Get("_epoch_no"),
				)
			case "/totals":
				epoch, perr := strconv.ParseUint(
					r.URL.Query().Get("_epoch_no"), 10, 64,
				)
				require.NoError(t, perr)
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%d,"treasury":"10","reserves":"20","fees":"30","reward":"1"}]`,
					epoch,
				)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		},
	))
	t.Cleanup(srv.Close)
	// Registered after srv's own t.Cleanup (LIFO: runs first), so the blocked
	// account-fetch handler is released before httptest.Server.Close waits
	// for in-flight handlers to return.
	t.Cleanup(func() { close(blockAccountFetch) })

	fatal := newFatalSignal()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		Strict:                true,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    3,
		FetchRetryDelay:       5 * time.Millisecond,
		FatalFunc:             fatal.fire,
	})
	require.NoError(t, err)
	// Registered last (LIFO: runs before both cleanups above), which is safe
	// regardless of ordering: Stop cancels the context Start derived, which
	// aborts the in-flight account-fetch HTTP request client-side and
	// releases the blocked handler via r.Context().Done() even if this runs
	// before blockAccountFetch is explicitly closed.
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	seedDingoEpochAggregate(t, source, slowEpoch, 1_000_000, 10, 20, 30)
	seedDingoEpochAggregate(t, source, mismatchEpoch, 2_000_000, 10, 20, 30)
	// Publish both in the same tick so they land in one sorted batch: epoch 5
	// (whose account fetch will block) sorts before epoch 6 (the mismatch) in
	// both the aggregate and account queues.
	publishEpochTransition(eb, slowEpoch)
	publishEpochTransition(eb, mismatchEpoch)

	testutil.RequireReceive(
		t, accountFetchStarted, testutil.AsyncWait,
		"epoch 5's account fetch should have started and blocked",
	)

	require.Error(t, fatal.await(
		t,
		"the fast aggregate check must detect epoch 6's mismatch and fire "+
			"FatalFunc without waiting for epoch 5's still-blocked account fetch",
	))
}

// TestObserverSeedBacklogQueuesUncachedEpochsForAccountCheck pins the half of
// the queue split that the split itself can silently drop: an epoch whose
// Koios reference has never been fetched at all.
//
// Every other backlog-seed query reads FROM koios_epoch_info
// (GetEpochsNeedingCheck) or requires a row in it
// (GetEpochsMissingAccountCoverage), so a never-fetched epoch is visible only
// to GetUncachedEpochs. Queuing that result into the aggregate queue alone
// would leave per-account exact parity unrun for the entire seeded
// backlog until the next restart — precisely the bulk-sync case
// where the whole backlog is uncached.
func TestObserverSeedBacklogQueuesUncachedEpochsForAccountCheck(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.EpochSummary{
		Epoch:            12,
		TotalActiveStake: types.Uint64(1),
		SnapshotReady:    true,
	}).Error)

	o, err := NewObserver(ObserverConfig{
		Network:         "preview",
		CachePath:       filepath.Join(t.TempDir(), "cache.db"),
		Source:          source,
		AccountsEnabled: true,
		Logger:          slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.seedBacklog(context.Background()))

	o.mu.Lock()
	_, aggregateQueued := o.pending[11]
	_, accountQueued := o.pendingAccounts[11]
	o.mu.Unlock()

	require.True(t, aggregateQueued,
		"epoch 11 has no cached Koios reference and must be queued for the "+
			"aggregate check")
	require.True(t, accountQueued,
		"an epoch with no cached Koios reference at all must also be queued "+
			"for the per-account check, which no other seed query can select "+
			"it for")
}

// queueEntrySource closes bothEntered once, after armed, two queues have each
// finished their retention read for an epoch. That read is the last source
// access before a queue calls fetchIfNeeded, so the window between the signal
// and joining the shared fetch is a few instructions wide.
type queueEntrySource struct {
	*DatabaseSource
	armed       atomic.Bool
	calls       atomic.Int32
	bothEntered chan struct{}
}

func (s *queueEntrySource) RewardStateRetainedFrom(
	ctx context.Context,
) (uint64, bool, error) {
	epoch, bounded, err := s.DatabaseSource.RewardStateRetainedFrom(ctx)
	if s.armed.Load() && s.calls.Add(1) == 2 {
		close(s.bothEntered)
	}
	return epoch, bounded, err
}

// TestObserverFetchesAggregateReferenceOncePerEpochAcrossQueues pins the
// Koios request cost of the queue split. Both queues need the same
// pool/epoch-aggregate reference rows for an epoch, and both are woken by the
// same epoch transition, so an ungated split issues the whole aggregate fetch
// — pool universe resolution, /epoch_info, /epoch_params, /totals and every
// chunked /pool_history request — twice for every epoch whenever accounts are
// enabled. Koios quota is a bounded daily budget this observer is explicitly
// designed around, so the second fetch must collapse into the first.
//
// /pool_list and /pool_updates are held open until both queues have entered
// the epoch (each starts it with one retention read, see prunedEpochResult),
// so the second queue is at the shared fetch while the first is still inside
// it. Releasing on that event, not after a delay, keeps
// the doubled-cost failure from depending on how fast either queue runs.
func TestObserverFetchesAggregateReferenceOncePerEpochAcrossQueues(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	base, err := NewDatabaseSource(db)
	require.NoError(t, err)
	source := &queueEntrySource{
		DatabaseSource: base,
		bothEntered:    make(chan struct{}),
	}

	var mu sync.Mutex
	counts := map[string]int{}
	countPath := func(path string) {
		mu.Lock()
		counts[path]++
		mu.Unlock()
	}
	countOf := func(path string) int {
		mu.Lock()
		defer mu.Unlock()
		return counts[path]
	}

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			countPath(r.URL.Path)
			switch r.URL.Path {
			case "/tip":
				_, _ = w.Write([]byte(`[{"epoch_no":999999}]`))
			case "/pool_list", "/pool_updates":
				select {
				case <-source.bothEntered:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write([]byte(`[]`))
			case "/account_list", "/account_reward_history":
				_, _ = w.Write([]byte(`[]`))
			case "/epoch_info":
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%s,"era":"conway","out_sum":"100","fees":"10",`+
						`"tx_count":1,"blk_count":1,"start_time":1000,"end_time":2000,`+
						`"first_block_time":1000,"last_block_time":1999,`+
						`"active_stake":"1000000","total_rewards":"100",`+
						`"avg_blk_reward":"1"}]`,
					r.URL.Query().Get("_epoch_no"),
				)
			case "/epoch_params":
				_, _ = fmt.Fprintf(
					w,
					previewBabbageEpochParamsTmpl,
					r.URL.Query().Get("_epoch_no"),
				)
			case "/totals":
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%s,"treasury":"10","reserves":"20","fees":"30",`+
						`"reward":"1"}]`,
					r.URL.Query().Get("_epoch_no"),
				)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		},
	))
	t.Cleanup(srv.Close)

	feed := newResultFeed()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		FetchRetryAttempts:    3,
		FetchRetryDelay:       5 * time.Millisecond,
		OnResult:              feed.onResult,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	// Started against a source with no committed epoch data, so seedBacklog
	// queues nothing and the counts below describe exactly one epoch.
	require.NoError(t, o.Start(context.Background()))

	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)
	seedDingoEpochAggregate(t, base, 5, 1_000_000, 10, 20, 30)
	source.armed.Store(true)
	publishEpochTransition(eb, 5)

	// One result from each queue: both have finished the epoch, so no further
	// fetch can arrive after this point.
	for range 2 {
		feed.await(t, "both queues should report a result for epoch 5",
			func(*EpochCompareResult) bool { return true })
	}

	require.Equal(t, 1, countOf("/epoch_info"),
		"the aggregate reference fetch must be issued once per epoch, not "+
			"once per queue")
	require.Equal(t, 1, countOf("/pool_list"),
		"the pool universe must be resolved once per epoch, not once per queue")
	require.Equal(t, 1, countOf("/epoch_params"),
		"the protocol-parameter reference must be fetched once per epoch, "+
			"not once per queue")
}

// TestObserverFailureReportsSignificantMismatchCount is the user-visible half
// of the fix: the number an operator reads in the strict-mode fatal error and
// in the observer's "epoch validation failed" log line.
//
// CountSignificant's own unit tests pin the arithmetic but not what
// processEpoch does with it, and processEpoch is the only place the number
// ever reaches a human. The epoch below holds one account value mismatch --
// the reason it fails -- and one acct_newly_registered row, which
// DetermineStatus ignores by design, so a message quoting len(Mismatches)
// reports twice the count that caused the failure.
func TestObserverFailureReportsSignificantMismatchCount(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	const koiosEpoch = uint64(5)
	const stakeEpoch = koiosEpoch - 1

	stakingKey := testPoolKeyHash(t, 0x55)
	addr, err := StakeAddressFromCredential(
		"preview", stakingKey, 0)
	require.NoError(t, err)
	// A second address in the requested universe that neither side ever pays.
	// It becomes an acct_zero_reward row: descriptive state, never a reason
	// for the failure, and exactly the kind of row that inflated the count.
	quietAddr, err := StakeAddressFromCredential(
		"preview", testPoolKeyHash(t, 0x77), 0)
	require.NoError(t, err)

	srv := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		koiosEpoch: {
			activeStake: "1000000",
			treasury:    "10",
			reserves:    "20",
			fees:        "30",
		},
	}, fakeKoiosAccountFixtures{
		addresses: []string{addr, quietAddr},
		rewardsByEpoch: map[uint64][]KoiosAccountRewardHistoryItem{
			koiosEpoch: {{
				StakeAddress: addr,
				EarnedEpoch:  koiosEpoch,
				Amount:       "9999999", // deliberately wrong
				Type:         "member",
			}},
		},
	})

	var mu sync.Mutex
	var results []EpochCompareResult
	fatal := newFatalSignal()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source:                source,
		Strict:                true,
		AccountsEnabled:       true,
		Logger:                slog.New(slog.DiscardHandler),
		OnResult: func(r *EpochCompareResult) {
			mu.Lock()
			results = append(results, *r)
			mu.Unlock()
		},
		FatalFunc: fatal.fire,
	})
	require.NoError(t, err)
	defer func() { _ = o.Stop(context.Background()) }()

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	defer eb.Stop()
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)

	seedDingoEpochAggregate(t, source, koiosEpoch, 1_000_000, 10, 20, 30)
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.RewardAccountOutput{
		Epoch:       stakeEpoch,
		StakingKey:  stakingKey,
		PoolKeyHash: testPoolKeyHash(t, 0x66),
		RewardType:  "member",
		Amount:      types.Uint64(1_000_000),
		Spendable:   true,
	}).Error)

	publishEpochTransition(eb, koiosEpoch)

	err = fatal.await(t, "strict mode must report the epoch failure")

	mu.Lock()
	got := slices.Clone(results)
	mu.Unlock()

	// The failing verdict is the account queue's. The aggregate queue checks
	// the same epoch independently and passes it, so selecting by arrival
	// order would read whichever queue happened to finish last.
	var result EpochCompareResult
	var found int
	for i := range got {
		if got[i].CoversScope(ScopeAccount) {
			result = got[i]
			found++
		}
	}
	require.Equal(t, 1, found,
		"exactly one result should carry the account phase's verdict")

	// The scenario has to actually contain an informational mismatch, or the
	// two numbers coincide and the assertion below proves nothing.
	require.Equal(t, StatusFail, result.Status)
	require.Greater(
		t,
		len(result.Mismatches),
		CountSignificant(result.Mismatches),
		"scenario must hold at least one informational mismatch",
	)

	require.ErrorContains(t, err, fmt.Sprintf(
		"parity FAIL at epoch %d (%d significant of %d mismatch(es))",
		koiosEpoch,
		CountSignificant(result.Mismatches),
		len(result.Mismatches),
	))
}

// TestObserverSeedBacklogExcludesEpochsBeforeEarliestAvailableEpoch guards
// the case where a fresh Mithril-bootstrapped node has no local ledger
// history before its own bootstrap boundary, so seeding the backlog from
// epoch 0 (as before this fix) queues a Koios fetch+check for every historical
// epoch the node can never have local data for -- on preview/preprod that can
// be well over a thousand epochs, and checkEpoch would fatal-FAIL the first
// one Koios has genuine (non-pre-staking) reference data for.
//
// This drives seedBacklog directly (rather than Start, which immediately
// launches the draining goroutine and would race a direct read of
// o.pending) with a Mithril boundary recorded at epoch 10 and Dingo's own
// latest committed epoch at 12, so the "safely closed" floor (latest-1 = 11)
// overlaps the earliest-available floor (boundary+1 = 11) at exactly one
// epoch.
func TestObserverSeedBacklogExcludesEpochsBeforeEarliestAvailableEpoch(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)

	// Mithril bootstrap boundary: slot 1_000 falls inside epoch 10, so this
	// node's earliest available Koios reporting epoch is 11.
	require.NoError(t, db.SetEpoch(
		1_000, 10, nil, nil, nil, nil, 5, 20, 432_000, nil,
	))
	require.NoError(t, db.SetChainState("mithril_ledger_slot", "1000", nil))

	// This node has itself computed one local epoch transition past the
	// boundary (epoch_summary at epoch 12), so GetLatestEpoch is 12 and
	// Start's own "safely closed" floor (latest-1) is 11.
	sqlDB := sourceSQLDB(t, source.db)
	require.NoError(t, sqlDB.Create(&models.EpochSummary{
		Epoch:            12,
		TotalActiveStake: types.Uint64(1),
		SnapshotReady:    true,
	}).Error)

	o, err := NewObserver(ObserverConfig{
		Network:   "preview",
		CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source:    source,
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.seedBacklog(context.Background()))

	o.mu.Lock()
	_, hasEpoch2 := o.pending[2]
	_, hasEpoch11 := o.pending[11]
	o.mu.Unlock()

	require.False(t, hasEpoch2,
		"epoch 2 predates this node's Mithril bootstrap boundary (epoch 10) "+
			"and must never be queued for a Koios fetch/check")
	require.True(t, hasEpoch11,
		"epoch 11 is this node's earliest available epoch and should still "+
			"be queued")
}

// earliestAvailableEpochErrStub wraps a RewardParitySource and fails every
// GetEarliestAvailableEpoch call, standing in for a boundary that is
// recorded but cannot be resolved (an empty or unparseable
// mithril_ledger_slot value, or a failed sync_state read).
type earliestAvailableEpochErrStub struct {
	RewardParitySource
}

func (s *earliestAvailableEpochErrStub) GetEarliestAvailableEpoch(
	context.Context,
) (uint64, bool, error) {
	return 0, false, errors.New("parse mithril trust boundary: empty value")
}

// TestObserverSeedBacklogFailsClosedOnUnresolvableBoundary pins the consumer
// half of the bound's fail-closed contract: an unresolvable boundary must
// abort seeding, not be absorbed as "no boundary recorded". Absorbed, the
// backlog would silently revert to the unbounded epoch-0 seed this fix
// exists to remove, on exactly the node whose boundary could not be
// confirmed.
func TestObserverSeedBacklogFailsClosedOnUnresolvableBoundary(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	base, err := NewDatabaseSource(db)
	require.NoError(t, err)

	sqlDB := sourceSQLDB(t, base.db)
	require.NoError(t, sqlDB.Create(&models.EpochSummary{
		Epoch:            12,
		TotalActiveStake: types.Uint64(1),
		SnapshotReady:    true,
	}).Error)

	o, err := NewObserver(ObserverConfig{
		Network:   "preview",
		CachePath: filepath.Join(t.TempDir(), "cache.db"),
		Source:    &earliestAvailableEpochErrStub{RewardParitySource: base},
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.ErrorContains(
		t,
		o.seedBacklog(context.Background()),
		"resolve earliest available epoch",
	)

	o.mu.Lock()
	pending := len(o.pending)
	o.mu.Unlock()
	require.Zero(
		t,
		pending,
		"no epoch may be queued when the bootstrap boundary could not be "+
			"resolved",
	)
}

// poolHistoryRefetchFixture serves one pool whose /pool_history is empty
// until publish is set, and counts /pool_history requests. The cache is
// seeded the way a fetch of an unpublished epoch leaves it: an epoch_info
// row, no pool rows, and (when withLagMismatch) the pool_history
// reference_lag mismatch the check records for that state.
func poolHistoryRefetchFixture(
	t *testing.T,
	refetchDelay time.Duration,
	withLagMismatch bool,
) (o *Observer, publish *atomic.Bool, historyCalls *atomic.Int32) {
	t.Helper()

	const network = "preview"
	const epoch = uint64(5)
	publish = &atomic.Bool{}
	historyCalls = &atomic.Int32{}
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch r.URL.Path {
			case "/pool_list":
				_, _ = w.Write([]byte(`[{"pool_id_bech32":"pool1fake"}]`))
			case "/pool_updates":
				_, _ = w.Write([]byte(`[]`))
			case "/epoch_info":
				_, _ = fmt.Fprintf(w, validEpochInfoTmpl, q.Get("_epoch_no"))
			case "/epoch_params":
				_, _ = fmt.Fprintf(w, validEpochParamsTmpl, q.Get("_epoch_no"))
			case "/totals":
				_, _ = fmt.Fprintf(w, validTotalsTmpl, q.Get("_epoch_no"))
			case "/pool_history":
				historyCalls.Add(1)
				if !publish.Load() {
					_, _ = w.Write([]byte(`[]`))
					return
				}
				_, _ = fmt.Fprintf(
					w,
					`[{"epoch_no":%s,"active_stake":"5000000","block_cnt":1,`+
						`"delegator_cnt":1,"fixed_cost":"340000000",`+
						`"pool_fees":"0","deleg_rewards":"0"}]`,
					q.Get("_epoch_no"),
				)
			default:
				_, _ = w.Write([]byte(`[]`))
			}
		}),
	)
	t.Cleanup(srv.Close)

	db := newTestDatabaseSourceDB(t)
	source, err := NewDatabaseSource(db)
	require.NoError(t, err)
	cachePath := filepath.Join(t.TempDir(), "cache.db")
	cache, err := openTestCache(cachePath, nil)
	require.NoError(t, err)
	seedKoiosSource(t, cache, network, srv.URL)
	fetchedAt := time.Now().UTC().Add(-time.Hour)
	require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
		Network:      network,
		Epoch:        epoch,
		ActiveStake:  "12345",
		EpochEndTime: fetchedAt,
		FetchedAt:    fetchedAt,
	}, nil, &KoiosTotals{
		Treasury: "1", Reserves: "1", Fees: "1", Reward: "1",
		FetchedAt: fetchedAt,
	}))
	if withLagMismatch {
		require.NoError(t, cache.CommitEpochMismatches(network, epoch,
			[]CheckMismatch{{
				Network:    network,
				Epoch:      epoch,
				Field:      "pool_history",
				DingoValue: "present",
				Category:   CategoryReferenceLag,
				CheckedAt:  fetchedAt,
			}}))
	}
	require.NoError(t, cache.Close())

	o, err = NewObserver(ObserverConfig{
		BaseURL:                 srv.URL,
		AllowInsecureHTTP:       true,
		AllowPrivateAddresses:   true,
		Network:                 network,
		CachePath:               cachePath,
		Source:                  source,
		Logger:                  slog.New(slog.DiscardHandler),
		FetchRetryAttempts:      2,
		FetchRetryDelay:         5 * time.Millisecond,
		PoolHistoryRefetchDelay: refetchDelay,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })
	return o, publish, historyCalls
}

// An epoch cached with an empty pool set and a recorded pool_history
// reference_lag must be fetched again, or Koios publishing pool_history later
// never reaches the comparison.
func TestObserverRefetchesEpochCachedWithUnpublishedPoolHistory(t *testing.T) {
	t.Parallel()

	o, publish, _ := poolHistoryRefetchFixture(t, time.Nanosecond, true)
	ctx := context.Background()

	require.NoError(t, o.fetchIfNeeded(ctx, 5))
	pools, err := o.cache.GetAllPoolsForEpoch("preview", 5)
	require.NoError(t, err)
	require.Empty(t, pools, "Koios has not published pool_history yet")

	publish.Store(true)
	require.NoError(t, o.fetchIfNeeded(ctx, 5))
	pools, err = o.cache.GetAllPoolsForEpoch("preview", 5)
	require.NoError(t, err)
	require.Len(t, pools, 1, "published pool_history must be cached")
}

// The refetch costs one /pool_history request per pool, so it is rate
// limited per epoch.
func TestObserverPoolHistoryRefetchIsRateLimited(t *testing.T) {
	t.Parallel()

	o, _, calls := poolHistoryRefetchFixture(t, time.Hour, true)
	ctx := context.Background()

	require.NoError(t, o.fetchIfNeeded(ctx, 5))
	first := calls.Load()
	require.Positive(t, first, "first attempt must refetch")
	require.NoError(t, o.fetchIfNeeded(ctx, 5))
	require.Equal(t, first, calls.Load(), "second attempt is inside the delay")
}

// An empty pool set with no recorded pool_history lag is a cached result, not
// something to refetch.
func TestObserverDoesNotRefetchEmptyPoolSetWithoutLagMismatch(t *testing.T) {
	t.Parallel()

	o, _, calls := poolHistoryRefetchFixture(t, time.Nanosecond, false)

	require.NoError(t, o.fetchIfNeeded(context.Background(), 5))
	require.Zero(t, calls.Load())
}

// TestObserverStrictModeSurvivesDailyQuotaExhaustion drives the observer
// against a Koios that answers every request with the daily tier quota error
// until it is released. Quota exhaustion says nothing about the chain data, so
// strict mode must not call FatalFunc; the epoch stays ERROR and is validated
// by the scheduled retry once the quota window passes.
func TestObserverStrictModeSurvivesDailyQuotaExhaustion(t *testing.T) {
	t.Parallel()

	for _, accounts := range []bool{false, true} {
		t.Run(fmt.Sprintf("accounts=%t", accounts), func(t *testing.T) {
			t.Parallel()

			db := newTestDatabaseSourceDB(t)
			source, err := NewDatabaseSource(db)
			require.NoError(t, err)

			fake := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
				7: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
			})
			fakeURL, err := url.Parse(fake.URL)
			require.NoError(t, err)
			proxy := httputil.NewSingleHostReverseProxy(fakeURL)

			var quotaExhausted atomic.Bool
			quotaExhausted.Store(true)
			quotaHits := make(chan struct{}, 64)
			srv := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					if quotaExhausted.Load() && r.URL.Path != "/tip" {
						select {
						case quotaHits <- struct{}{}:
						default:
						}
						w.WriteHeader(http.StatusTooManyRequests)
						_, _ = w.Write([]byte(
							`{"message":"Exceeded Tier Limit, count was 5021"}`,
						))
						return
					}
					proxy.ServeHTTP(w, r)
				},
			))
			t.Cleanup(srv.Close)

			fatal := newFatalSignal()
			feed := newResultFeed()
			o, err := NewObserver(ObserverConfig{
				BaseURL:               srv.URL,
				AllowInsecureHTTP:     true,
				AllowPrivateAddresses: true,
				Network:               "preview",
				CachePath:             filepath.Join(t.TempDir(), "cache.db"),
				Source:                source,
				Strict:                true,
				AccountsEnabled:       accounts,
				Logger:                slog.New(slog.DiscardHandler),
				FetchRetryAttempts:    1,
				FetchRetryDelay:       5 * time.Millisecond,
				ErrorRetryDelay:       20 * time.Millisecond,
				FatalFunc:             fatal.fire,
				OnResult:              feed.onResult,
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = o.Stop(context.Background()) })

			require.NoError(t, o.Start(context.Background()))
			eb := event.NewEventBus(nil, nil)
			t.Cleanup(eb.Stop)
			eb.SubscribeFunc(
				event.EpochTransitionEventType,
				o.HandleEpochTransitionEvent,
			)
			seedDingoEpochAggregate(t, source, 7, 2_000_000, 11, 21, 31)
			publishEpochTransition(eb, 7)

			awaitQuotaRetryThenPass(
				t, o, feed, fatal, quotaHits, &quotaExhausted, 7,
				"observer must retry after the quota error",
			)
		})
	}
}

// TestObserverStrictModeSurvivesTxInfoQuotaExhaustion covers the quota running
// out on /tx_info after the epoch's aggregate rows are cached. The
// transaction fetch swallows other failures and lets the check report each
// uncached transaction as missing, which strict mode treats as fatal; a quota
// error must instead leave the epoch ERROR for the scheduled retry.
func TestObserverStrictModeSurvivesTxInfoQuotaExhaustion(t *testing.T) {
	t.Parallel()

	db := newTestDatabaseSourceDB(t)
	base, err := NewDatabaseSource(db)
	require.NoError(t, err)

	fake := newFakeKoiosServer(t, map[uint64]*fakeEpochRef{
		7: {activeStake: "2000000", treasury: "11", reserves: "21", fees: "31"},
	})
	fakeURL, err := url.Parse(fake.URL)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(fakeURL)

	var quotaExhausted atomic.Bool
	quotaExhausted.Store(true)
	quotaHits := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/tx_info" {
				proxy.ServeHTTP(w, r)
				return
			}
			if quotaExhausted.Load() {
				select {
				case quotaHits <- struct{}{}:
				default:
				}
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(
					`{"message":"Exceeded Tier Limit, count was 5021"}`,
				))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]KoiosTxInfoItem{koiosTx()})
		},
	))
	t.Cleanup(srv.Close)

	fatal := newFatalSignal()
	feed := newResultFeed()
	o, err := NewObserver(ObserverConfig{
		BaseURL:               srv.URL,
		AllowInsecureHTTP:     true,
		AllowPrivateAddresses: true,
		Network:               "preview",
		CachePath:             filepath.Join(t.TempDir(), "cache.db"),
		Source: &txSampleStub{
			RewardParitySource: base,
			sample:             []DingoTransaction{dingoTx()},
		},
		Strict:             true,
		Logger:             slog.New(slog.DiscardHandler),
		FetchRetryAttempts: 1,
		FetchRetryDelay:    5 * time.Millisecond,
		ErrorRetryDelay:    20 * time.Millisecond,
		FatalFunc:          fatal.fire,
		OnResult:           feed.onResult,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Stop(context.Background()) })

	require.NoError(t, o.Start(context.Background()))
	eb := event.NewEventBus(nil, nil)
	t.Cleanup(eb.Stop)
	eb.SubscribeFunc(
		event.EpochTransitionEventType,
		o.HandleEpochTransitionEvent,
	)
	seedDingoEpochAggregate(t, base, 7, 2_000_000, 11, 21, 31)
	publishEpochTransition(eb, 7)

	awaitQuotaRetryThenPass(
		t, o, feed, fatal, quotaHits, &quotaExhausted, 7,
		"observer must retry after the tx_info quota error",
	)
}

// TestObserverReportErrorQuotaStaysFatalWhenPersistFails pins that the quota
// exemption covers only the Koios outage itself. When the epoch's ERROR row
// cannot be written, a restart would not retry the epoch, so strict mode must
// still stop even though the joined error also matches ErrKoiosQuotaExceeded.
func TestObserverReportErrorQuotaStaysFatalWhenPersistFails(t *testing.T) {
	t.Parallel()

	for _, persistFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("persistFails=%t", persistFails), func(t *testing.T) {
			t.Parallel()

			source, err := NewDatabaseSource(newTestDatabaseSourceDB(t))
			require.NoError(t, err)
			fatalCount := &atomic.Int32{}
			o, err := NewObserver(ObserverConfig{
				BaseURL:               "http://127.0.0.1:1",
				Source:                source,
				AllowInsecureHTTP:     true,
				AllowPrivateAddresses: true,
				Network:               "preview",
				CachePath:             filepath.Join(t.TempDir(), "cache.db"),
				Strict:                true,
				Logger:                slog.New(slog.DiscardHandler),
				FatalFunc:             func(error) { fatalCount.Add(1) },
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = o.Stop(context.Background()) })
			if persistFails {
				require.NoError(t, o.cache.Close())
			}

			o.reportError(7, false, fmt.Errorf(
				"fetch koios reference: %w", ErrKoiosQuotaExceeded,
			))

			want := int32(0)
			if persistFails {
				want = 1
			}
			require.Equal(t, want, fatalCount.Load())
		})
	}
}
