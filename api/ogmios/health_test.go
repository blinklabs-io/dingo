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

package ogmios

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

var healthStarted = time.Date(2026, time.December, 1, 8, 30, 0, 500_000_000, time.UTC)

// testTip is at slot 10, 6 slots into the fake ledger's second era, which
// starts at slot 4 and 1.5s after the system start with 1s slots: 7.5s,
// which rounds half to even to 8s.
var testTip = ChainTip{Slot: 10, ID: "ab", Height: 100}

// testClock is a settable clock for a health.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

func newTestHealth(source LedgerStateSource, clock *testClock) *health {
	return &health{
		source:  source,
		network: "preview",
		started: healthStarted,
		now:     clock.Now,
	}
}

// arriveAt records tip as arriving at the given time since the fake ledger's
// system start.
func arriveAt(h *health, clock *testClock, tip ChainTip, at time.Duration) {
	clock.Set(fakeStartTime.Add(at))
	h.arrive(tip)
}

// getHealth answers GET /health and returns the status and the report with
// the runtime figures, which vary from run to run, checked and removed.
func getHealth(t *testing.T, h *health) (int, map[string]any) {
	t.Helper()
	// The live heap is measured at the end of a collection, so it reads 0
	// until the first one.
	runtime.GC()
	recorder := httptest.NewRecorder()
	h.serve(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))
	require.Equal(
		t, "application/json; charset=utf-8",
		recorder.Header().Get("Content-Type"),
	)
	var report map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &report))
	metrics := report["metrics"].(map[string]any)
	runtime := metrics["runtimeStats"].(map[string]any)
	require.ElementsMatch(
		t,
		[]string{"maxHeapSize", "currentHeapSize", "cpuTime", "gcCpuTime"},
		keysOf(runtime),
	)
	require.Positive(t, runtime["currentHeapSize"])
	require.GreaterOrEqual(t, runtime["maxHeapSize"], runtime["currentHeapSize"])
	delete(metrics, "runtimeStats")
	return recorder.Code, report
}

func keysOf(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}

func TestHealthReportsTheTipAsItArrived(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	source := &fakeLedger{}
	h := newTestHealth(source, clock)
	arriveAt(h, clock, testTip, 8*time.Second)
	status, report := getHealth(t, h)

	require.Equal(t, http.StatusOK, status)
	require.Equal(t, map[string]any{
		"startTime":              "2026-12-01T08:30:00.5Z",
		"lastKnownTip":           map[string]any{"slot": 10.0, "id": "ab", "height": 100.0},
		"lastTipUpdate":          "2022-10-25T00:00:08Z",
		"networkSynchronization": 1.0,
		"currentEra":             "shelley",
		"metrics": map[string]any{
			"activeConnections": 0.0,
			"totalConnections":  0.0,
			"sessionDurations":  map[string]any{"mean": 0.0, "min": 0.0, "max": 0.0},
			"totalMessages":     0.0,
			"totalUnrouted":     0.0,
		},
		"connectionStatus": "connected",
		"currentEpoch":     1.0,
		"slotInEpoch":      6.0,
		"version":          version.GetVersionString(),
		"network":          "preview",
	}, report)
	require.Equal(t, []*ChainPoint{nil}, source.acquired)
}

func TestHealthWritesTheSynchronizationWithFiveDecimals(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	h := newTestHealth(&fakeLedger{}, clock)
	arriveAt(h, clock, testTip, 1000*time.Second)
	recorder := httptest.NewRecorder()
	h.serve(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))
	require.Equal(t, http.StatusAccepted, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"networkSynchronization":0.00800,`)
}

func TestHealthCountsATipWithinAMinuteAsSynchronized(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		behind time.Duration
		status int
		sync   float64
	}{
		{behind: 60 * time.Second, status: http.StatusOK, sync: 1},
		{behind: 61 * time.Second, status: http.StatusAccepted, sync: 0.11594},
	} {
		clock := &testClock{}
		h := newTestHealth(&fakeLedger{}, clock)
		arriveAt(h, clock, testTip, 8*time.Second+tc.behind)
		status, report := getHealth(t, h)
		require.Equal(t, tc.status, status, tc.behind)
		require.Equal(t, tc.sync, report["networkSynchronization"], tc.behind)
	}
}

func TestHealthAtTheOriginIsTheFirstEra(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	h := newTestHealth(&fakeLedger{}, clock)
	arriveAt(h, clock, ChainTip{Origin: true}, 30*time.Second)
	status, report := getHealth(t, h)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "origin", report["lastKnownTip"])
	require.Equal(t, "byron", report["currentEra"])
	require.Equal(t, 0.0, report["currentEpoch"])
	require.Equal(t, 0.0, report["slotInEpoch"])
}

func TestHealthBeforeAnyTipIsDisconnected(t *testing.T) {
	t.Parallel()
	status, report := getHealth(t, newTestHealth(&fakeLedger{}, &testClock{}))
	require.Equal(t, http.StatusInternalServerError, status)
	require.Equal(t, "disconnected", report["connectionStatus"])
	require.Equal(t, "origin", report["lastKnownTip"])
	for _, field := range []string{
		"lastTipUpdate", "networkSynchronization", "currentEra",
		"currentEpoch", "slotInEpoch", "network",
	} {
		require.Contains(t, report, field)
		require.Nil(t, report[field], field)
	}
}

func TestHealthKeepsTheLastTipWhenTheLedgerFails(t *testing.T) {
	t.Parallel()
	for name, failing := range map[string]func(*fakeLedger, *health){
		"acquire": func(l *fakeLedger, _ *health) {
			l.mu.Lock()
			l.fail = errors.New("closed")
			l.mu.Unlock()
		},
		"query": func(_ *fakeLedger, h *health) {
			h.source = &failingLedger{err: errors.New("closed")}
		},
		"none": func(_ *fakeLedger, h *health) { h.source = nil },
		"lost chain": func(_ *fakeLedger, h *health) {
			h.mu.Lock()
			h.following = false
			h.mu.Unlock()
		},
		// A tip that arrives but cannot be placed is not reported: the
		// report gives the last tip placed, with its own epoch and slot.
		"new tip unplaced": func(l *fakeLedger, h *health) {
			h.arrive(ChainTip{Slot: 432010, ID: "cd", Height: 200})
			l.mu.Lock()
			l.fail = errors.New("closed")
			l.mu.Unlock()
		},
	} {
		clock := &testClock{}
		source := &fakeLedger{}
		h := newTestHealth(source, clock)
		arriveAt(h, clock, testTip, 8*time.Second)
		status, connected := getHealth(t, h)
		require.Equal(t, http.StatusOK, status, name)

		failing(source, h)
		status, report := getHealth(t, h)
		require.Equal(t, http.StatusInternalServerError, status, name)
		require.Equal(t, "disconnected", report["connectionStatus"], name)
		for _, field := range []string{"networkSynchronization", "currentEra"} {
			require.Contains(t, report, field, name)
			require.Nil(t, report[field], name+" "+field)
		}
		for _, field := range []string{
			"lastKnownTip", "lastTipUpdate", "currentEpoch", "slotInEpoch",
			"network",
		} {
			require.Equal(t, connected[field], report[field], name+" "+field)
		}
	}
}

func TestHealthMeasuresSynchronizationWhenTheTipArrives(t *testing.T) {
	t.Parallel()
	// The tip arrives 8s after the system start, synchronized, but is first
	// asked about an hour later: it stays synchronized, stamped at arrival.
	clock := &testClock{}
	h := newTestHealth(&fakeLedger{}, clock)
	arriveAt(h, clock, testTip, 8*time.Second)
	clock.Set(fakeStartTime.Add(time.Hour))

	status, report := getHealth(t, h)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 1.0, report["networkSynchronization"])
	require.Equal(t, "2022-10-25T00:00:08Z", report["lastTipUpdate"])

	// A tip that arrives late is measured then: slot 11 is 8.5s, which
	// rounds half to even to 8s, against 3608s.
	arriveAt(h, clock, ChainTip{Slot: 11, ID: "cd", Height: 101}, time.Hour+8*time.Second)
	status, report = getHealth(t, h)
	require.Equal(t, http.StatusAccepted, status)
	require.Equal(t, "2022-10-25T01:00:08Z", report["lastTipUpdate"])
	require.Equal(t, 0.00221, report["networkSynchronization"])
}

// gatedLedger holds its first Acquire until open is closed.
type gatedLedger struct {
	LedgerStateSource
	entered chan struct{}
	open    chan struct{}
	once    sync.Once
}

func (g *gatedLedger) Acquire(
	ctx context.Context,
	point *ChainPoint,
) (LedgerState, error) {
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.entered)
		<-g.open
	}
	return g.LedgerStateSource.Acquire(ctx, point)
}

func TestHealthKeepsTheLaterTipWhenAnEarlierReportFinishesLast(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	source := &fakeLedger{}
	gate := &gatedLedger{
		LedgerStateSource: source,
		entered:           make(chan struct{}),
		open:              make(chan struct{}),
	}
	h := newTestHealth(gate, clock)
	arriveAt(h, clock, testTip, 8*time.Second)
	slow := make(chan struct{})
	slowReply := httptest.NewRecorder()
	go func() {
		defer close(slow)
		h.serve(slowReply, httptest.NewRequest(http.MethodGet, "/health", nil))
	}()
	testutil.RequireReceive(t, gate.entered, testutil.AsyncWait, "slow report")

	// Slot 432010 is in epoch 2 of the second era.
	arriveAt(h, clock, ChainTip{Slot: 432010, ID: "cd", Height: 200}, 432008*time.Second)
	status, _ := getHealth(t, h)
	require.Equal(t, http.StatusOK, status)
	close(gate.open)
	testutil.RequireReceive(t, slow, testutil.AsyncWait, "slow report")
	// The slow report answers for its own tip throughout.
	var slowReport map[string]any
	require.NoError(t, json.Unmarshal(slowReply.Body.Bytes(), &slowReport))
	require.Equal(t, 10.0, slowReport["lastKnownTip"].(map[string]any)["slot"])
	require.Equal(t, 1.0, slowReport["currentEpoch"])
	require.Equal(t, 6.0, slowReport["slotInEpoch"])
	require.Equal(t, "2022-10-25T00:00:08Z", slowReport["lastTipUpdate"])

	source.mu.Lock()
	source.fail = errors.New("closed")
	source.mu.Unlock()
	status, report := getHealth(t, h)
	require.Equal(t, http.StatusInternalServerError, status)
	require.Equal(t, 432010.0, report["lastKnownTip"].(map[string]any)["slot"])
	require.Equal(t, 2.0, report["currentEpoch"])
	require.Equal(t, 6.0, report["slotInEpoch"])
}

func TestHealthWatcherRecordsEachTipAsItArrives(t *testing.T) {
	t.Parallel()
	start := ChainTip{Slot: 10, ID: hashA, Height: 100}
	chain := &fakeChain{
		tip:   start,
		known: map[ChainPoint]struct{}{{Slot: 10, ID: hashA}: {}},
	}
	clock := &testClock{now: fakeStartTime.Add(8 * time.Second)}
	h := newTestHealth(&fakeLedger{}, clock)
	h.chain = chain
	ctx, cancel := context.WithCancel(t.Context())
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		h.watch(ctx)
	}()
	defer func() {
		cancel()
		testutil.RequireReceive(t, watched, testutil.AsyncWait, "watcher")
	}()
	arrived := func(tip ChainTip, at time.Time) func() bool {
		return func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.following && h.tip == tip && h.arrived.Equal(at)
		}
	}
	testutil.WaitForCondition(
		t, arrived(start, clock.Now()), testutil.AsyncWait, "first tip",
	)

	next := ChainTip{Slot: 11, ID: hashB, Height: 101}
	clock.Set(fakeStartTime.Add(9 * time.Second))
	chain.cursor(0).events <- ChainEvent{Tip: next}
	testutil.WaitForCondition(
		t, arrived(next, clock.Now()), testutil.AsyncWait, "next tip",
	)
	// The same tip arriving again keeps its first arrival time.
	clock.Set(fakeStartTime.Add(time.Hour))
	chain.cursor(0).events <- ChainEvent{Tip: next}
	testutil.WaitForCondition(t, func() bool {
		return chain.cursor(0).hasWaited() && len(chain.cursor(0).events) == 0
	}, testutil.AsyncWait, "repeat delivered")
	require.True(t, arrived(next, fakeStartTime.Add(9*time.Second))())
}

func TestHealthWatcherFollowsAgainAfterLosingTheChain(t *testing.T) {
	t.Parallel()
	chain := &fakeChain{
		tip:   ChainTip{Slot: 10, ID: hashA, Height: 100},
		known: map[ChainPoint]struct{}{{Slot: 10, ID: hashA}: {}},
	}
	h := newTestHealth(&fakeLedger{}, &testClock{})
	h.chain = chain
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go h.watch(ctx)
	testutil.WaitForCondition(t, func() bool {
		return chain.cursorCount() == 1
	}, testutil.AsyncWait, "first cursor")

	chain.cursor(0).Close()
	testutil.WaitForCondition(t, func() bool {
		return chain.cursorCount() == 2
	}, testutil.AsyncWait, "second cursor")
	testutil.WaitForCondition(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.following
	}, testutil.AsyncWait, "following again")
}

func TestHealthWatcherFollowsFromTheOrigin(t *testing.T) {
	t.Parallel()
	chain := &fakeChain{tip: ChainTip{Origin: true}}
	h := newTestHealth(&fakeLedger{}, &testClock{})
	h.chain = chain
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go h.watch(ctx)
	testutil.WaitForCondition(t, func() bool {
		chain.mu.Lock()
		defer chain.mu.Unlock()
		return chain.origins == 1
	}, testutil.AsyncWait, "cursor from the origin")
}

func TestHealthWatcherStopsWithTheServer(t *testing.T) {
	t.Parallel()
	chain := &fakeChain{
		tip:   ChainTip{Slot: 10, ID: hashA, Height: 100},
		known: map[ChainPoint]struct{}{{Slot: 10, ID: hashA}: {}},
	}
	h := newTestHealth(&fakeLedger{}, &testClock{})
	h.chain = chain
	server, _ := startHealthServer(t, h)
	testutil.WaitForCondition(t, func() bool {
		return chain.cursorCount() == 1
	}, testutil.AsyncWait, "watcher cursor")
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	require.NoError(t, server.Stop(ctx))
	require.True(t, chain.cursor(0).isClosed())
}

func TestHealthNamesTheNetworkAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	for magic, name := range map[uint32]string{
		764824073:  "mainnet",
		0:          "mainnet",
		1097911063: "catastrophically-broken-testnet",
		1:          "preprod",
		2:          "preview",
		4:          "sanchonet",
		42:         "unknown (42)",
	} {
		require.Equal(t, name, healthNetworkName(magic), magic)
	}
}

func TestHealthSessionDurationsAreMeanMinAndMax(t *testing.T) {
	t.Parallel()
	clock := &testClock{now: healthStarted}
	h := newTestHealth(nil, clock)
	for _, length := range []time.Duration{10, 30, 20} {
		done := h.sessionStarted()
		clock.Set(clock.Now().Add(length * time.Millisecond))
		done()
	}
	metrics := h.metrics()
	require.Equal(
		t, healthDistribution{Mean: 20, Min: 10, Max: 30}, metrics.SessionDurations,
	)
	require.Equal(t, int64(3), metrics.TotalConnections)
	require.Zero(t, metrics.ActiveConnections)
}

func TestHealthCountsConnectionsAndMessages(t *testing.T) {
	t.Parallel()
	h := newTestHealth(&fakeLedger{}, &testClock{now: healthStarted})
	url := startTestServerWithHealth(t, h)

	conn := dialWebSocket(t, url)
	for _, request := range []string{
		`{"jsonrpc":"2.0","method":"queryLedgerState/tip"}`,
		`{"jsonrpc":"2.0","method":"noSuchMethod"}`,
		`not json`,
	} {
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(request)))
		_, _, err := conn.ReadMessage()
		require.NoError(t, err)
	}
	response, err := http.Post(
		strings.Replace(url, "ws://", "http://", 1), "application/json",
		strings.NewReader(`{"jsonrpc":"2.0","method":"queryNetwork/tip"}`),
	)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())

	metrics := h.metrics()
	require.Equal(t, int64(1), metrics.ActiveConnections)
	require.Equal(t, int64(2), metrics.TotalConnections)
	// Each session counts one more message than it receives, as in Ogmios.
	require.Equal(t, int64(6), metrics.TotalMessages)
	require.Equal(t, int64(2), metrics.TotalUnrouted)

	require.NoError(t, conn.Close())
	testutil.WaitForCondition(t, func() bool {
		return h.metrics().ActiveConnections == 0
	}, testutil.AsyncWait, "WebSocket session never ended")
}

func TestHealthIsServedBesideTheRPCPath(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	h := newTestHealth(&fakeLedger{}, clock)
	arriveAt(h, clock, testTip, 8*time.Second)
	url := startTestServerWithHealth(t, h)
	base := strings.Replace(url, "ws://", "http://", 1)

	response, err := http.Get(base + "health")
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)

	response, err = http.Post(base+"health", "application/json", nil)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusMethodNotAllowed, response.StatusCode)

	response, err = http.Get(base + "metrics")
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusNotFound, response.StatusCode)
}

// startTestServerWithHealth serves h beside sessions that answer from h's
// ledger until the test ends, and returns the WebSocket URL.
func startTestServerWithHealth(t *testing.T, h *health) string {
	t.Helper()
	server, url := startHealthServer(t, h)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(
			context.Background(), testutil.AsyncWait,
		)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
	})
	return url
}

// startHealthServer serves h beside sessions that answer from h's ledger;
// the caller stops the server.
func startHealthServer(t *testing.T, h *health) (*Server, string) {
	t.Helper()
	var address string
	server := &Server{
		listener: apilistener.NewWithListenerFactory(
			"Ogmios API", nil,
			func(network, addr string) (net.Listener, error) {
				ln, err := net.Listen(network, addr)
				if err == nil {
					address = ln.Addr().String()
				}
				return ln, err
			},
		),
		address: "127.0.0.1:0",
		origins: []string{"*"},
		newSession: newSessionFactory(
			&txSubmission{}, nil, nil, h.source, nil,
		),
		health: h,
	}
	require.NoError(t, server.Start(t.Context()))
	return server, "ws://" + address + "/"
}

func TestHealthWritesKeysInOgmiosOrder(t *testing.T) {
	t.Parallel()
	clock := &testClock{}
	h := newTestHealth(&fakeLedger{}, clock)
	arriveAt(h, clock, testTip, 8*time.Second)
	recorder := httptest.NewRecorder()
	h.serve(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))
	body := recorder.Body.String()
	for _, ordered := range []string{
		`"lastKnownTip":{"slot":10,"id":"ab","height":100},`,
		`"metrics":{"activeConnections":0,"runtimeStats":{"cpuTime":`,
		`,"sessionDurations":{"max":0,"mean":0,"min":0},"totalConnections":0,` +
			`"totalMessages":0,"totalUnrouted":0},`,
	} {
		require.Contains(t, body, ordered)
	}
}

// tipCountingChain counts calls of Tip, which a watcher makes first, and
// parks each call until its context ends, so a watcher cannot go on to call
// Tip again while the test holds it there.
type tipCountingChain struct {
	*fakeChain
	calls atomic.Int64
	// first closes when Tip is first called.
	first     chan struct{}
	firstOnce sync.Once
}

func newTipCountingChain() *tipCountingChain {
	return &tipCountingChain{
		fakeChain: &fakeChain{
			tip:   ChainTip{Slot: 10, ID: hashA, Height: 100},
			known: map[ChainPoint]struct{}{{Slot: 10, ID: hashA}: {}},
		},
		first: make(chan struct{}),
	}
}

func (c *tipCountingChain) Tip(ctx context.Context) ChainTip {
	c.calls.Add(1)
	c.firstOnce.Do(func() { close(c.first) })
	<-ctx.Done()
	return c.fakeChain.Tip(ctx)
}

func TestHealthWatcherIsNotStartedByARejectedStart(t *testing.T) {
	t.Parallel()
	chain := newTipCountingChain()
	h := newTestHealth(&fakeLedger{}, &testClock{})
	h.chain = chain
	server, _ := startHealthServer(t, h)
	defer func() {
		ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
	}()
	// The first watcher is parked inside its first Tip call, so it cannot
	// call Tip again.
	testutil.RequireReceive(t, chain.first, testutil.AsyncWait, "first watcher")
	require.Equal(t, int64(1), chain.calls.Load())

	// A goroutine started in the bubble that Start spawns is waited for by
	// synctest.Wait once it blocks on its context, so a watcher started by
	// the rejected Start has called Tip by the time Wait returns.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.Error(t, server.Start(ctx))
		synctest.Wait()
		require.Equal(
			t, int64(1), chain.calls.Load(),
			"a rejected Start started a health watcher",
		)
	})
}

func TestHealthWatchStopsOnCancelledContextAfterRepeatedTips(t *testing.T) {
	t.Parallel()
	chain := newTipCountingChain()
	h := newTestHealth(&fakeLedger{}, &testClock{})
	h.chain = chain
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 8 {
			h.follow(ctx)
		}
	}()
	testutil.RequireReceive(t, done, testutil.AsyncWait, "follow retries")
	require.Equal(t, int64(8), chain.calls.Load())
}
