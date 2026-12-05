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
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// decodeAccountRewardHistoryRequest decodes one /account_reward_history POST
// body the same way the production endpoint does. Runs inside the
// httptest.Server's own per-connection goroutine, never the test's own
// goroutine, so it uses assert (records a failure, keeps going) rather than
// require (which calls t.FailNow()/runtime.Goexit — only valid from the
// goroutine that started the test; from here it would just exit this one
// handler goroutine, potentially hiding the failure's real location). A
// decode failure here also naturally surfaces to the caller anyway: the
// handler goes on to build a response from a zero-value/partial body, which
// the outer test-goroutine assertions (on FetchAccountRewardsForEpoch's own
// return value) already catch.
func decodeAccountRewardHistoryRequest(
	t *testing.T,
	r *http.Request,
) (addrs []string, epoch uint64) {
	t.Helper()
	var body struct {
		StakeAddresses []string `json:"_stake_addresses"`
		EpochNo        uint64   `json:"_epoch_no"`
	}
	assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
	return body.StakeAddresses, body.EpochNo
}

func writeAccountRewardHistoryRows(w http.ResponseWriter, addrs []string) {
	items := make([]KoiosAccountRewardHistoryItem, len(addrs))
	for i, a := range addrs {
		items[i] = KoiosAccountRewardHistoryItem{
			StakeAddress: a,
			EarnedEpoch:  100,
			Amount:       "1000",
			Type:         "member",
		}
	}
	body, err := json.Marshal(items)
	if err != nil {
		panic(err)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// The failing response must wait for durable checkpoints, not merely the
// successful HTTP responses: cancellation can otherwise interrupt their decoding.
func fetchWithCheckpointedPrefixFailure(
	t *testing.T,
	koios *KoiosClient,
	cache *Cache,
	epoch uint64,
	addresses []string,
	releaseFailure chan struct{},
) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var release sync.Once
	allowFailure := func() { release.Do(func() { close(releaseFailure) }) }
	result := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, err := FetchAccountRewardsForEpoch(
			ctx, koios, cache, "preview", epoch, addresses, time.Time{}, 0, nil,
		)
		result <- err
	}()
	defer func() {
		cancel()
		allowFailure()
		testutil.RequireReceive(
			t,
			finished,
			testutil.AsyncWait,
			"failed fetch must exit before cache cleanup",
		)
	}()
	checkpointResult := make(chan error, 1)
	testutil.WaitForCondition(t, func() bool {
		select {
		case err := <-result:
			checkpointResult <- fmt.Errorf("fetch exited before two durable chunk checkpoints: %v", err)
			return true
		default:
		}
		done, err := cache.GetDoneAccountChunkHashes("preview", epoch)
		if err != nil {
			checkpointResult <- fmt.Errorf("read durable chunk checkpoints: %w", err)
			return true
		}
		if len(done) != 2 {
			return false
		}
		checkpointResult <- nil
		return true
	}, testutil.AsyncWait, "successful chunks must checkpoint before the other chunk fails")
	require.NoError(t, <-checkpointResult)
	allowFailure()
	return testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"poisoned chunk must fail",
	)
}

// TestFetchAccountRewardsForEpochResumesOnlyUndoneChunksAfterRestart proves
// checkpointing: a chunk that already committed to
// koios_account_checked/koios_account_fetch_staged_rows on a prior,
// interrupted call is never re-requested on a resumed call — only the
// chunk(s) that never succeeded are retried.
func TestFetchAccountRewardsForEpochResumesOnlyUndoneChunksAfterRestart(
	t *testing.T,
) {
	t.Parallel()

	const poisonAddr = "stake9POISON" // sorts after every "stake1addrNNN"

	var recovered atomic.Bool
	var requestCount atomic.Int32
	releaseFailure := make(chan struct{})

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCount.Add(1)
			addrs, epoch := decodeAccountRewardHistoryRequest(t, r)
			assert.Equal(
				t,
				uint64(100),
				epoch,
			) // handler goroutine — see decodeAccountRewardHistoryRequest's doc comment

			if slices.Contains(addrs, poisonAddr) && !recovered.Load() {
				select {
				case <-releaseFailure:
				case <-r.Context().Done():
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("unavailable"))
				return
			}
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: testutil.AsyncWait},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	const numNormal = 249
	addrs := make([]string, numNormal+1)
	for i := range numNormal {
		addrs[i] = fmt.Sprintf("stake1addr%03d", i)
	}
	addrs[numNormal] = poisonAddr

	err = fetchWithCheckpointedPrefixFailure(
		t, k, cache, 100, addrs, releaseFailure,
	)
	require.Error(
		t,
		err,
		"the poisoned chunk's 503 must surface as a real, uncommitted failure",
	)
	require.False(t, errors.Is(err, ErrKoiosPermanent))

	_, covErr := cache.GetAccountCoverage("preview", 100)
	require.Error(t, covErr, "nothing may commit while any chunk is unresolved")

	afterFirstRun := requestCount.Load()
	// 2 successful chunks (1 request each) + the poisoned chunk retried
	// koiosMaxRetries times before post() gives up (5xx is retried
	// internally) = 5.
	require.EqualValues(
		t,
		5,
		afterFirstRun,
		"2 successful chunks + 3 retries on the poisoned chunk",
	)

	// "Restart": Koios recovers, caller retries with the identical universe.
	recovered.Store(true)
	fetched, err := FetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", 100, addrs, time.Time{}, 0, nil,
	)
	require.NoError(t, err)

	afterSecondRun := requestCount.Load()
	require.EqualValues(
		t,
		afterFirstRun+1,
		afterSecondRun,
		"only the previously-failed chunk is re-requested; the other two chunks' "+
			"checkpointed progress must be reused, not re-fetched",
	)
	// Only the resumed chunk's addresses are freshly checkpointed by this
	// call — fetched is per-call, not cumulative (mirrors original
	// per-call semantics, preserved by this rewrite).
	require.Equal(t, len(addrs)-200, fetched)

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(t, len(addrs), cov.RequestedCount)
	require.Equal(t, len(addrs), cov.FetchedCount)
}

// TestFetchAccountRewardsForEpochInvalidatesOnlyChangedChunksOnUniverseChange
// proves content-addressed chunk hashing: when the requested universe
// changes between an interrupted attempt and a resumed one, only the chunk(s)
// whose exact address grouping changed are invalidated and refetched — an
// unaffected chunk's checkpointed progress survives.
func TestFetchAccountRewardsForEpochInvalidatesOnlyChangedChunksOnUniverseChange(
	t *testing.T,
) {
	t.Parallel()

	const poisonAddr = "stake9POISON"

	var recovered atomic.Bool
	var requestCount atomic.Int32
	releaseFailure := make(chan struct{})

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCount.Add(1)
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			if slices.Contains(addrs, poisonAddr) && !recovered.Load() {
				select {
				case <-releaseFailure:
				case <-r.Context().Done():
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("unavailable"))
				return
			}
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: testutil.AsyncWait},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	buildAddrs := func(chunk1Marker string) []string {
		addrs := make([]string, 250)
		for i := range 100 {
			addrs[i] = fmt.Sprintf("stake1addr%03d", i) // chunk 0: [000,100)
		}
		for i := 100; i < 200; i++ {
			addrs[i] = fmt.Sprintf("stake1addr%03d", i) // chunk 1: [100,200)
		}
		addrs[150] = chunk1Marker // perturb chunk 1's content only
		for i := 200; i < 249; i++ {
			addrs[i] = fmt.Sprintf(
				"stake1addr%03d",
				i,
			) // chunk 2: [200,249)+poison
		}
		addrs[249] = poisonAddr
		return addrs
	}

	firstUniverse := buildAddrs("stake1addr150")
	// The replacement must sort into the exact same position (between
	// "stake1addr149" and "stake1addr151") as a prefix-extension of the
	// original — anything sorting differently (e.g. an unrelated string)
	// would shift every later chunk's boundary too, since sorting is global
	// across the whole universe, not scoped per labeled "chunk".
	err = fetchWithCheckpointedPrefixFailure(
		t, k, cache, 200, firstUniverse, releaseFailure,
	)
	require.Error(t, err, "the poisoned chunk 2 must abort the first attempt")

	afterFirstRun := requestCount.Load()
	// 2 successful chunks (1 request each) + the poisoned chunk retried
	// koiosMaxRetries times before post() gives up = 5.
	require.EqualValues(t, 5, afterFirstRun)

	// Resume with chunk 1's content changed (a different address swapped in
	// at the same position) and chunk 2's poison now recovered.
	recovered.Store(true)
	secondUniverse := buildAddrs("stake1addr150X")
	fetched, err := FetchAccountRewardsForEpoch(
		t.Context(),
		k,
		cache,
		"preview",
		200,
		secondUniverse,
		time.Time{},
		0,
		nil,
	)
	require.NoError(t, err)

	afterSecondRun := requestCount.Load()
	require.EqualValues(
		t,
		afterFirstRun+2,
		afterSecondRun,
		"chunk 0 is untouched by the universe change and must be skipped; "+
			"only changed chunk 1 and previously-failed chunk 2 are re-requested",
	)
	require.Equal(t, len(secondUniverse)-100, fetched)

	cov, err := cache.GetAccountCoverage("preview", 200)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(t, len(secondUniverse), cov.RequestedCount)
}

// TestFetchAccountRewardsForEpochDoesNotTrustEmptyCheckpointWithinGraceWindow
// proves a real bug fix: a chunk that checkpointed with zero rows while
// still within the grace window must be re-dispatched on a later retry
// (still within the window), not skipped as "already done" — otherwise a
// retry could never notice that Koios has since published real data, and
// the epoch would eventually commit complete=true with a stale, empty
// result once graceHours elapses, silently losing rewards Koios published
// in the meantime.
func TestFetchAccountRewardsForEpochDoesNotTrustEmptyCheckpointWithinGraceWindow(
	t *testing.T,
) {
	t.Parallel()

	var hasData atomic.Bool
	var requestCount atomic.Int32

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCount.Add(1)
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			if !hasData.Load() {
				// Koios hasn't published yet: a legitimate empty response, not
				// an error.
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
				return
			}
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	addrs := []string{"stake1a", "stake1b", "stake1c"}
	epochEndTime := time.Now()
	const graceHours = 24

	// First attempt: Koios hasn't published yet — the chunk succeeds with
	// zero rows, checkpoints, but the epoch correctly stays incomplete
	// because we're still within the grace window.
	_, err = FetchAccountRewardsForEpoch(
		t.Context(),
		k,
		cache,
		"preview",
		700,
		addrs,
		epochEndTime,
		graceHours,
		nil,
	)
	require.NoError(t, err)
	require.EqualValues(t, 1, requestCount.Load())

	cov, err := cache.GetAccountCoverage("preview", 700)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.False(
		t,
		cov.Complete,
		"a zero-row result within the grace window must leave the epoch incomplete",
	)

	// Koios has since published real data. Retry, still within the grace
	// window (epochEndTime unchanged, no real time has meaningfully passed).
	hasData.Store(true)
	_, err = FetchAccountRewardsForEpoch(
		t.Context(),
		k,
		cache,
		"preview",
		700,
		addrs,
		epochEndTime,
		graceHours,
		nil,
	)
	require.NoError(t, err)
	require.EqualValues(
		t,
		2,
		requestCount.Load(),
		"the previously-empty, still-within-grace chunk must be re-dispatched, "+
			"not trusted as already done",
	)

	cov, err = cache.GetAccountCoverage("preview", 700)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(
		t,
		len(addrs),
		cov.FetchedCount,
		"the real data Koios published in the meantime must actually be captured",
	)
}

// TestFetchAccountRewardsForEpochRequiresEveryChunkCurrentBeforeComplete
// proves the fix for a mixed-chunk variant of the grace-window trust bug:
// one chunk has genuinely non-empty rows while another, in the very same
// call, is still empty-and-lagging. Naively checking only "did the aggregate
// staged-row total end up non-zero" would let the non-empty chunk alone
// satisfy that check and mark the whole epoch complete=true — permanently
// missing whatever the still-lagging chunk's real answer turns out to be
// later, since a completed epoch is never re-fetched. complete must instead
// require every planned chunk to have a currently-real result before
// treating grace-window completion as valid.
func TestFetchAccountRewardsForEpochRequiresEveryChunkCurrentBeforeComplete(
	t *testing.T,
) {
	t.Parallel()

	const hasDataAddr = "stake1has-data"
	const noDataAddr = "stake1no-data"

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			if slices.Contains(addrs, noDataAddr) {
				// Koios hasn't published this address's reward yet — a
				// legitimate empty response, not an error, and never recovers
				// within this test.
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`[]`))
				return
			}
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	// FetchEpochAccountsWithAddrs looks up EpochEndTime from koios_epoch_info
	// (see its own doc comment) — commit one so the grace-hours gate is
	// actually active rather than disabled by an unknown end time.
	require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
		Network:      "preview",
		Epoch:        800,
		ActiveStake:  "1",
		EpochEndTime: time.Now().Add(-time.Hour), // just closed
		FetchedAt:    time.Now(),
	}, nil, nil))

	// chunkSize=1 forces each address into its own chunk, so one chunk gets
	// real rows and the other stays empty within the same call.
	_, err = FetchEpochAccountsWithAddrs(
		t.Context(), k, cache, "preview", 800, nil,
		[]string{hasDataAddr, noDataAddr}, 24, 1, 0, nil,
	)
	require.NoError(t, err)

	cov, err := cache.GetAccountCoverage("preview", 800)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.False(
		t,
		cov.Complete,
		"one chunk having real rows must not let the epoch look complete "+
			"while another chunk is still empty-and-lagging within the grace window",
	)

	// Partial rows are still recorded (matching original "record
	// progress, gate trust via the separate coverage flag" design) — what
	// matters is that cov.Complete above stays false, so a future check
	// never mistakes this for a fully verified reference set.
	rewards, err := getAccountRewardsForEpoch(cache.db, "preview", 800)
	require.NoError(t, err)
	require.Len(t, rewards, 1)
	require.Equal(t, hasDataAddr, rewards[0].StakeAddress)
}

// TestFetchAccountRewardsForEpochEmptyUniverseInvalidatesPriorCheckpointData
// proves a universe that shrinks to empty (e.g. Dingo's reward_account_output
// rows for this stake epoch were pruned/rolled back between attempts) does
// not leave stale checkpoint data behind. Without invalidating it, a later
// accountLifecycleMismatches call would read koios_account_checked as if
// those addresses were still part of this epoch's current, correctly-empty
// universe — reporting phantom zero-reward/lifecycle findings for addresses
// that no longer belong to this epoch at all.
func TestFetchAccountRewardsForEpochEmptyUniverseInvalidatesPriorCheckpointData(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	// First attempt: a real, non-empty universe fully succeeds and
	// checkpoints.
	_, err = FetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", 850,
		[]string{"stake1old1", "stake1old2"}, time.Time{}, 0, nil,
	)
	require.NoError(t, err)
	done, err := cache.GetDoneAccountChunkHashes("preview", 850)
	require.NoError(t, err)
	require.NotEmpty(
		t,
		done,
		"test setup sanity check: the first attempt must have checkpointed",
	)

	// Second attempt: the universe has shrunk to empty.
	_, err = FetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", 850, nil, time.Time{}, 0, nil,
	)
	require.NoError(t, err)

	cov, err := cache.GetAccountCoverage("preview", 850)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(t, 0, cov.RequestedCount)

	universe, err := cache.GetAccountUniverseForEpoch("preview", 850)
	require.NoError(t, err)
	require.Empty(
		t,
		universe,
		"the old universe's checked markers must not survive once the universe is empty",
	)
	zeroReward, err := cache.GetZeroRewardAccountsForEpoch("preview", 850)
	require.NoError(t, err)
	require.Empty(t, zeroReward)
}

// A completed epoch can reuse every retained checkpoint when the address
// universe is unchanged.
func TestFetchAccountRewardsForEpochReusesRetainedCheckpoints(
	t *testing.T,
) {
	t.Parallel()

	var requestCount atomic.Int32

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCount.Add(1)
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	addrs := []string{"stake1addr000", "stake1addr001", "stake1addr002"}

	_, err = fetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", 950, addrs, time.Time{}, 0,
		1, 0, nil, // chunkSize 1 -> 3 chunks, 3 requests
	)
	require.NoError(t, err)
	afterFirstRun := requestCount.Load()
	require.EqualValues(t, 3, afterFirstRun)

	_, err = fetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", 950, addrs, time.Time{}, 0,
		1, 0, nil,
	)
	require.NoError(t, err)
	require.EqualValues(
		t,
		afterFirstRun,
		requestCount.Load(),
		"an unchanged universe must reuse every retained checkpoint",
	)

	cov, err := cache.GetAccountCoverage("preview", 950)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(t, len(addrs), cov.RequestedCount)
}

func TestFetchAccountRewardsForEpochCommitFailurePreservesReferenceAndCheckpoints(
	t *testing.T,
) {
	t.Parallel()

	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		addrs, _ := decodeAccountRewardHistoryRequest(t, r)
		writeAccountRewardHistoryRows(w, addrs)
	}))
	defer srv.Close()
	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	const epoch = 980
	addrs := []string{"stake1addrPD0", "stake1addrPD1"}
	_, err = fetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", epoch, addrs, time.Time{}, 0, 1, 0, nil,
	)
	require.NoError(t, err)
	before, rowsBefore, err := cache.GetAccountReference("preview", epoch)
	require.NoError(t, err)
	require.True(t, before.Complete)
	require.Len(t, rowsBefore, 2)
	require.EqualValues(t, 2, requests.Load())

	// Fail after the final commit has replaced the reward rows but before
	// it can finish writing the matching coverage record.
	_, err = cache.db.Exec(`CREATE TRIGGER refuse_account_coverage
		BEFORE INSERT ON koios_account_coverage BEGIN
		SELECT RAISE(ABORT, 'coverage insert refused');
		END`)
	require.NoError(t, err)

	addrs = append(addrs, "stake1addrPD2")
	_, err = fetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", epoch, addrs, time.Time{}, 0, 1, 0, nil,
	)
	require.ErrorContains(t, err, "commit account rewards")
	require.ErrorContains(t, err, "coverage insert refused")
	require.EqualValues(t, 3, requests.Load())

	after, rowsAfter, err := cache.GetAccountReference("preview", epoch)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, rowsBefore, rowsAfter)
	done, err := cache.GetDoneAccountChunkHashes("preview", epoch)
	require.NoError(t, err)
	require.Len(t, done, len(addrs))

	_, err = cache.db.Exec("DROP TRIGGER refuse_account_coverage")
	require.NoError(t, err)
	_, err = fetchAccountRewardsForEpoch(
		t.Context(), k, cache, "preview", epoch, addrs, time.Time{}, 0, 1, 0, nil,
	)
	require.NoError(t, err)
	require.EqualValues(t, 3, requests.Load(), "retry reuses all staged chunks")
	after, rowsAfter, err = cache.GetAccountReference("preview", epoch)
	require.NoError(t, err)
	require.True(t, after.Complete)
	require.Equal(t, len(addrs), after.RequestedCount)
	require.Len(t, rowsAfter, len(addrs))
}

// TestFetchAccountRewardsForEpochMegaScenario is the combined exercise the
// issue asks for directly: large synthetic snapshot plus injected timeout,
// rate-limit, truncated-response, duplicate-page, and restart failures, all
// layered onto one run/resume cycle against checkpointed
// rewrite of fetchAccountRewardsForEpoch — rather than each failure
// mode tested only in isolation.
//
// Roles are assigned by chunk content (each chunk's first address), not
// server-arrival order: fetchAccountRewardsForEpoch cancels every in-flight
// chunk the instant any one errors, so a fast-failing chunk racing among the
// very first dispatched batch could otherwise starve slower, otherwise-
// healthy chunks of a chance to complete at all. Placing all five injected
// failures in the last chunks (indices numAccounts/chunkSize-5 and up) lets
// earlier, ordinary chunks complete and checkpoint before dispatch reaches
// the failing ones.
func TestFetchAccountRewardsForEpochMegaScenario(t *testing.T) {
	t.Parallel()

	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	const numAccounts = 240 // chunk size 10 -> 24 chunks
	const chunkSize = 10
	addrs := make([]string, numAccounts)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("stake1addr%04d", i)
	}

	const (
		roleTimeout = iota
		roleRateLimit
		roleTruncated
		roleDuplicate
		roleOutage
		roleNormal
	)

	// The last 5 chunks (indices 19-23) get the special roles, by content —
	// deterministic regardless of dispatch/arrival timing.
	roleForFirstAddr := make(map[string]int, 5)
	specialRoles := []int{
		roleTimeout,
		roleRateLimit,
		roleTruncated,
		roleDuplicate,
		roleOutage,
	}
	firstSpecialChunk := numAccounts/chunkSize - len(specialRoles)
	for i, role := range specialRoles {
		chunkIdx := firstSpecialChunk + i
		roleForFirstAddr[addrs[chunkIdx*chunkSize]] = role
	}

	var mu sync.Mutex
	attempts := map[string]int{}
	var phaseRecovered atomic.Bool

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			key := addrs[0]

			role, special := roleForFirstAddr[key]
			if !special {
				role = roleNormal
			}
			mu.Lock()
			attempts[key]++
			attempt := attempts[key]
			mu.Unlock()

			recovered := phaseRecovered.Load()

			switch role {
			case roleTimeout:
				if !recovered {
					time.Sleep(300 * time.Millisecond)
				}
			case roleRateLimit:
				if attempt == 1 {
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte("rate limited"))
					return
				}
			case roleTruncated:
				if !recovered {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(
						[]byte(
							`[{"stake_address":"` + key + `","earned_epoch":`,
						),
					)
					return
				}
			case roleDuplicate:
				// One genuine, isolated duplicate for the chunk's first address
				// only, with the SAME amount as the primary row (a true
				// duplicate, not a conflicting value) — never an error; must be
				// preserved, not retried or rejected.
				items := make([]KoiosAccountRewardHistoryItem, 0, len(addrs)+1)
				for i, a := range addrs {
					items = append(items, KoiosAccountRewardHistoryItem{
						StakeAddress: a, EarnedEpoch: 100, Amount: "1000", Type: "member",
					})
					if i == 0 {
						items = append(items, KoiosAccountRewardHistoryItem{
							StakeAddress: a, EarnedEpoch: 100, Amount: "1000", Type: "member",
						})
					}
				}
				body, marshalErr := json.Marshal(items)
				assert.NoError(
					t,
					marshalErr,
				) // handler goroutine — see decodeAccountRewardHistoryRequest's doc comment
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(body)
				return
			case roleOutage:
				if !recovered {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte("unavailable"))
					return
				}
			}
			writeAccountRewardHistoryRows(w, addrs)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 100 * time.Millisecond},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}

	// First run: timeout/truncated/outage chunks fail; rate-limit recovers
	// via retry; duplicate-page and every normal chunk succeed and
	// checkpoint.
	_, err = fetchAccountRewardsForEpoch(
		t.Context(),
		k,
		cache,
		"preview",
		300,
		addrs,
		time.Time{},
		0,
		10,
		0,
		nil,
	)
	require.Error(
		t,
		err,
		"timeout/truncated/outage chunks must surface as a real error",
	)

	_, covErr := cache.GetAccountCoverage("preview", 300)
	require.Error(
		t,
		covErr,
		"must never be falsely complete after a partial failure",
	)

	doneAfterRun1, err := cache.GetDoneAccountChunkHashes("preview", 300)
	require.NoError(t, err)
	// The ordinary chunks dispatch before the 5 special-role chunks, but a
	// few can still be saving their checkpoints when a special chunk fails
	// and cancels the fetch. The exact count is scheduler-dependent.
	require.NotEmpty(
		t,
		doneAfterRun1,
		"ordinary chunks completed before the failure must remain checkpointed",
	)
	require.Less(
		t,
		len(doneAfterRun1),
		24,
		"at least one chunk must still be outstanding after a real failure",
	)

	// "Restart": Koios recovers, rerun resumes.
	phaseRecovered.Store(true)
	checked, err := fetchAccountRewardsForEpoch(
		t.Context(),
		k,
		cache,
		"preview",
		300,
		addrs,
		time.Time{},
		0,
		10,
		0,
		nil,
	)
	require.NoError(t, err)
	require.Greater(
		t,
		checked,
		0,
		"the resume call must freshly fetch at least the previously-failed chunks",
	)

	cov, err := cache.GetAccountCoverage("preview", 300)
	require.NoError(t, err)
	require.NotNil(t, cov)
	require.True(t, cov.Complete)
	require.Equal(t, numAccounts, cov.RequestedCount)

	rewards, err := getAccountRewardsForEpoch(cache.db, "preview", 300)
	require.NoError(t, err)

	counts := make(map[string]int, len(rewards))
	for _, r := range rewards {
		counts[r.StakeAddress+"|"+r.RewardType]++
	}
	var duplicateKeys int
	for _, c := range counts {
		if c > 1 {
			duplicateKeys++
			require.Equal(
				t,
				2,
				c,
				"the injected duplicate must survive as exactly two rows",
			)
		}
	}
	require.Equal(
		t,
		1,
		duplicateKeys,
		"exactly one (address, reward_type) key must show the injected duplicate",
	)
}

// TestFetchAccountRewardsForEpochRequestBodyNeverExceedsConfiguredMaxBytes
// proves chunkAddressesByCountAndSize's byte budget accounts for the fixed
// {"_stake_addresses":[...],"_epoch_no":N} JSON envelope, not just the
// address array itself — without reserving that overhead, the real request
// body could exceed a small configured --account-chunk-max-bytes by a fixed
// amount on every single chunk.
func TestFetchAccountRewardsForEpochRequestBodyNeverExceedsConfiguredMaxBytes(
	t *testing.T,
) {
	t.Parallel()

	const chunkMaxBytes = 100 // deliberately tiny, to make the envelope's
	// fixed overhead a large fraction of the budget rather than negligible.

	// Chunks dispatch concurrently (accountFetchConcurrency workers), so the
	// handler runs on multiple goroutines at once — guard the shared max
	// with a mutex rather than a plain int.
	var mu sync.Mutex
	var maxBodyLen int
	// Both checks below run inside the httptest.Server's own per-connection
	// goroutine (see decodeAccountRewardHistoryRequest's doc comment for why
	// that means assert, not require: FailNow/Goexit is only valid from the
	// goroutine that started the test). A failure here still surfaces via
	// the outer FetchEpochAccountsWithAddrs assertion below, since a broken
	// decode leaves decoded.StakeAddresses empty/zero-valued rather than
	// panicking.
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			mu.Lock()
			if len(body) > maxBodyLen {
				maxBodyLen = len(body)
			}
			mu.Unlock()
			var decoded struct {
				StakeAddresses []string `json:"_stake_addresses"`
			}
			assert.NoError(t, json.Unmarshal(body, &decoded))
			writeAccountRewardHistoryRows(w, decoded.StakeAddresses)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	addrs := make([]string, 50)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("stake1addr%03d", i)
	}

	_, err = FetchEpochAccountsWithAddrs(
		t.Context(), k, cache, "preview", 900, nil, addrs, 0,
		1_000_000, chunkMaxBytes, nil,
	)
	require.NoError(t, err)
	mu.Lock()
	got := maxBodyLen
	mu.Unlock()
	require.Greater(t, got, 0, "at least one request must have been sent")
	require.LessOrEqual(
		t,
		got,
		chunkMaxBytes,
		"the real encoded request body, envelope included, must never exceed --account-chunk-max-bytes",
	)
}

// TestGetAccountRewardHistoryRejectsSuspiciouslyFullResponse proves the
// page-safety guard: /account_reward_history is not Range-paginated in any
// working sense (verified live against preview — repeated requests with
// different Range values return the same first-window rows rather than
// paging further), so a response landing at the koiosPageSize row ceiling
// must hard-error rather than be accepted as a complete, trustworthy answer.
func TestGetAccountRewardHistoryRejectsSuspiciouslyFullResponse(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addrs, _ := decodeAccountRewardHistoryRequest(t, r)
			n := koiosPageSize
			if len(addrs) > 0 && addrs[0] == "few" {
				n = koiosPageSize - 1
			}
			items := make([]KoiosAccountRewardHistoryItem, n)
			for i := range items {
				items[i] = KoiosAccountRewardHistoryItem{
					StakeAddress: fmt.Sprintf(
						"stake1x%d",
						i,
					), EarnedEpoch: 100, Amount: "1", Type: "member",
				}
			}
			body, err := json.Marshal(items)
			assert.NoError(
				t,
				err,
			) // handler goroutine — see decodeAccountRewardHistoryRequest's doc comment
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}),
	)
	defer srv.Close()

	k := &KoiosClient{
		baseURL: srv.URL,
		http:    &http.Client{Timeout: 2 * time.Second},
		limiter: newBurstLimiter(0, koiosBurstWindow),
	}

	_, err := k.GetAccountRewardHistory(t.Context(), []string{"many"}, 100)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrKoiosPermanent))

	items, err := k.GetAccountRewardHistory(t.Context(), []string{"few"}, 100)
	require.NoError(t, err)
	require.Len(t, items, koiosPageSize-1)
}

// TestFetchAccountRewardsForEpochChunksAndCommits proves the address universe
// is split into koiosAccountChunkSize-sized requests and every returned row
// is committed atomically, with coverage marked complete.
func TestFetchAccountRewardsForEpochChunksAndCommits(t *testing.T) {
	t.Parallel()

	var reqCount atomic.Int32
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqCount.Add(1)
			var body struct {
				StakeAddresses []string `json:"_stake_addresses"`
				EpochNo        uint64   `json:"_epoch_no"`
			}
			// require.* must never run inside an HTTP handler goroutine: a
			// failure calls t.FailNow, which is only valid on the goroutine
			// running the test function itself — here it would abort the
			// handler without writing a response, hanging the client until
			// timeout instead of failing cleanly. Use t.Errorf plus an
			// explicit error response instead.
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode request body: %v", err)
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if body.EpochNo != 100 {
				t.Errorf("unexpected epoch_no: got %d, want 100", body.EpochNo)
				http.Error(w, "unexpected epoch_no", http.StatusBadRequest)
				return
			}
			var sb strings.Builder
			sb.WriteByte('[')
			for i, addr := range body.StakeAddresses {
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(
					&sb,
					`{"stake_address":%q,"earned_epoch":100,"amount":"1000000","type":"member"}`,
					addr,
				)
			}
			sb.WriteByte(']')
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(sb.String()))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	// koiosAccountChunkSize addresses + 1 extra to force two chunks/requests.
	addrs := make([]string, koiosAccountChunkSize+1)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("stake1addr%d", i)
	}

	fetched, err := FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		addrs,
		time.Time{},
		0,
		nil,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		len(addrs),
		fetched,
	) // one reward row per requested address
	require.EqualValues(t, 2, reqCount.Load())

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.True(t, cov.Complete)
	require.Equal(t, len(addrs), cov.RequestedCount)
	require.Equal(t, len(addrs), cov.FetchedCount)
}

// TestFetchAccountRewardsForEpochEmptyUniverseCommitsComplete proves an empty
// address universe still commits a complete coverage record rather than
// leaving the epoch perpetually "not fetched".
func TestFetchAccountRewardsForEpochEmptyUniverseCommitsComplete(t *testing.T) {
	t.Parallel()

	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	k := newTestKoiosClient("http://unused.invalid")
	fetched, err := FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		nil,
		time.Time{},
		0,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, 0, fetched)

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.True(t, cov.Complete)
	require.Equal(t, 0, cov.RequestedCount)
}

// TestFetchAccountRewardsForEpochTransientChunkFailureCommitsNothing proves a
// single failed chunk aborts the whole fetch (nothing committed, coverage
// left absent) rather than committing a partial, silently-"complete" result.
func TestFetchAccountRewardsForEpochTransientChunkFailureCommitsNothing(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("no server available"))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	_, err = FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		[]string{"stake1a"},
		time.Time{},
		0,
		nil,
	)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrKoiosPermanent))

	_, covErr := cache.GetAccountCoverage("preview", 100)
	require.Error(t, covErr) // no coverage row committed at all
}

// TestFetchAccountRewardsForEpochPermanentErrorAbortsImmediately proves a
// permanent Koios error (daily quota/auth) is returned unwrapped (still
// classified permanent) so callers abort rather than retry.
func TestFetchAccountRewardsForEpochPermanentErrorAbortsImmediately(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthorized"))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	_, err = FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		[]string{"stake1a"},
		time.Time{},
		0,
		nil,
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrKoiosPermanent))
}

// TestFetchAccountRewardsForEpochZeroRowsWithinGraceLeavesIncomplete proves a
// just-closed epoch (EpochEndTime within graceHours of now) whose
// account fetch returns zero rows across the whole address universe is left
// with coverage incomplete rather than permanently accepted as "zero
// accounts earned rewards" — Koios's own /account_reward_history publishing
// lag is far more likely, and GetEpochsMissingAccountCoverage never
// re-selects an epoch whose coverage row already reports complete=1 (see
// FetchAccountRewardsForEpoch's doc comment).
func TestFetchAccountRewardsForEpochZeroRowsWithinGraceLeavesIncomplete(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	fetched, err := FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		[]string{"stake1a"},
		time.Now().Add(-time.Hour), // closed 1h ago
		24,                         // graceHours
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, 0, fetched)

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.False(
		t,
		cov.Complete,
		"a zero-row result within the grace window must not be accepted as final",
	)
	require.Equal(t, 0, cov.FetchedCount)
}

// TestFetchAccountRewardsForEpochZeroRowsPastGraceMarksComplete proves a
// zero-row result is accepted as final (complete=true) once the grace window
// has elapsed, so a genuinely empty epoch is not retried forever.
func TestFetchAccountRewardsForEpochZeroRowsPastGraceMarksComplete(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	fetched, err := FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		[]string{"stake1a"},
		time.Now().Add(-100*time.Hour), // closed long ago
		24,                             // graceHours
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, 0, fetched)

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.True(
		t,
		cov.Complete,
		"a zero-row result past the grace window must be accepted as final",
	)
}

// TestFetchAccountRewardsForEpochZeroRowsGraceDisabledMarksComplete proves
// graceHours=0 disables the lag gate entirely (immediate complete=true on a
// zero-row result, matching this function's pre-grace-gate behavior), for
// any caller that explicitly passes 0.
func TestFetchAccountRewardsForEpochZeroRowsGraceDisabledMarksComplete(
	t *testing.T,
) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	_, err = FetchAccountRewardsForEpoch(
		context.Background(),
		k,
		cache,
		"preview",
		100,
		[]string{"stake1a"},
		time.Now().Add(-time.Hour),
		0, // graceHours disabled
		nil,
	)
	require.NoError(t, err)

	cov, err := cache.GetAccountCoverage("preview", 100)
	require.NoError(t, err)
	require.True(t, cov.Complete)
}

// TestFetchEpochAccountsWithAddrsLooksUpEpochEndTimeFromCache proves
// FetchEpochAccountsWithAddrs resolves epochEndTime from the epoch's
// already-committed koios_epoch_info row (rather than requiring the caller
// to pass it explicitly), so the grace-window gate above actually applies
// end-to-end through the caller every real Fetch/Observer path uses.
func TestFetchEpochAccountsWithAddrsLooksUpEpochEndTimeFromCache(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}),
	)
	defer srv.Close()

	k := newTestKoiosClient(srv.URL)
	cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
	require.NoError(t, err)
	defer cache.Close() //nolint:errcheck

	const network = "preview"
	const epoch = uint64(100)
	require.NoError(t, cache.CommitEpochData(KoiosEpochInfo{
		Network:      network,
		Epoch:        epoch,
		ActiveStake:  "1",
		EpochEndTime: time.Now().Add(-time.Hour), // just closed
		FetchedAt:    time.Now(),
	}, nil, nil))

	_, err = FetchEpochAccountsWithAddrs(
		context.Background(),
		k,
		cache,
		network,
		epoch,
		nil,
		[]string{"stake1a"},
		24, // graceHours
		0,  // chunkSize (default)
		0,  // chunkMaxBytes (default)
		nil,
	)
	require.NoError(t, err)

	cov, err := cache.GetAccountCoverage(network, epoch)
	require.NoError(t, err)
	require.False(
		t,
		cov.Complete,
		"the epoch's cached EpochEndTime must be looked up and used to gate the zero-row result",
	)
}

// TestBuildAccountAddressUniverseUnionsKoiosAndDingo proves the address
// universe is the union of Koios's list and Dingo's own committed
// reward_account_output addresses, not either alone — using a real DingoDB
// (RewardParitySource) against the same sqlite fixture schema
// dingo_db_test.go/check_test.go use, per this tool's "no local mocks"
// testing convention.
func TestBuildAccountAddressUniverseUnionsKoiosAndDingo(t *testing.T) {
	t.Parallel()

	dingo, gdb := openTestDingoDB(t)
	defer dingo.Close() //nolint:errcheck

	stakingKey := testPoolKeyHash(t, 0x33)
	require.NoError(t, gdb.Create(&models.RewardAccountOutput{
		Epoch:         99,
		StakingKey:    stakingKey,
		PoolKeyHash:   testPoolKeyHash(t, 0x22),
		RewardType:    "member",
		CredentialTag: 0,
		Amount:        types.Uint64(1000000),
		Spendable:     true,
	}).Error)

	wantAddr, err := StakeAddressFromCredential(
		"preview", stakingKey, 0)
	require.NoError(t, err)

	koiosAddrs := []string{"stake1koiosonly"}
	universe, err := BuildAccountAddressUniverse(
		context.Background(),
		"preview",
		dingo,
		99,
		koiosAddrs,
	)
	require.NoError(t, err)
	require.Len(t, universe, 2)
	require.Contains(t, universe, "stake1koiosonly")
	require.Contains(t, universe, wantAddr)
}

// TestBuildAccountAddressUniverseNilSourceIsKoiosOnly proves a nil source
// (no Dingo DB access configured) still returns Koios's list alone rather
// than erroring.
func TestBuildAccountAddressUniverseNilSourceIsKoiosOnly(t *testing.T) {
	t.Parallel()

	universe, err := BuildAccountAddressUniverse(
		context.Background(),
		"preview",
		nil,
		99,
		[]string{"stake1a", "stake1b"},
	)
	require.NoError(t, err)
	require.Len(t, universe, 2)
}

// An unrecoverable chunk failure cancels the other in-flight requests.
// It must not dispatch another chunk using the capacity they free.
func TestFetchAccountRewardsForEpochStopsDispatchingAfterFirstChunkError(
	t *testing.T,
) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			totalChunks = 30
			poisonAddr  = "stake0poison" // sorts into the first chunk
		)

		started := make(chan struct{}, totalChunks)
		failPoison := make(chan struct{})
		var requests, cancelled atomic.Int32
		k := newTestKoiosClient("http://unused.invalid")
		k.http = &http.Client{Transport: roundTripFunc(
			func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				requests.Add(1)
				started <- struct{}{}
				if strings.Contains(string(body), poisonAddr) {
					select {
					case <-failPoison:
						return &http.Response{
							StatusCode: http.StatusUnauthorized,
							Body:       io.NopCloser(strings.NewReader("invalid API key")),
						}, nil
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}

				<-req.Context().Done()
				cancelled.Add(1)
				return nil, req.Context().Err()
			},
		)}

		cache, err := OpenCache(filepath.Join(t.TempDir(), "cache.db"), nil)
		require.NoError(t, err)
		defer cache.Close() //nolint:errcheck

		addrs := make([]string, totalChunks*koiosAccountChunkSize)
		for i := range addrs {
			addrs[i] = fmt.Sprintf("stake1addr%d", i)
		}
		addrs[0] = poisonAddr

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		finished := make(chan error, 1)
		go func() {
			_, err := FetchAccountRewardsForEpoch(
				ctx, k, cache, "preview", 100, addrs, time.Time{}, 0, nil,
			)
			finished <- err
		}()

		synctest.Wait()
		require.Len(t, started, accountFetchConcurrency, "initial requests")
		close(failPoison)
		synctest.Wait()

		require.Equal(t, int32(accountFetchConcurrency-1), cancelled.Load(),
			"the other in-flight requests must be cancelled")
		require.Len(t, finished, 1, "fetch returns after cancellation")
		require.ErrorIs(t, <-finished, ErrKoiosPermanent)
		require.NoError(t, ctx.Err(), "the caller's context stays live")
		require.Equal(t, int32(accountFetchConcurrency), requests.Load(),
			"no request starts after the initial batch is cancelled")
	})
}
