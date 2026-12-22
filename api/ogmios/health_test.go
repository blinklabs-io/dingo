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
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

var healthStarted = time.Date(2026, time.December, 1, 8, 30, 0, 500_000_000, time.UTC)

func newTestHealth(source LedgerStateSource, now time.Time) *health {
	return &health{
		source:  source,
		network: "preview",
		started: healthStarted,
		now:     func() time.Time { return now },
	}
}

// getHealth answers GET /health and returns the status and the report with
// the runtime figures, which vary from run to run, checked and removed.
func getHealth(t *testing.T, h *health) (int, map[string]any) {
	t.Helper()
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

func TestHealthReportsTheTipFromTheLedger(t *testing.T) {
	t.Parallel()
	// Slot 10 is 6 slots into the second era, which starts at slot 4 and 1.5s
	// after the system start with 1s slots: 7.5s, rounded half to even to 8s.
	source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
	now := fakeStartTime.Add(8 * time.Second)
	status, report := getHealth(t, newTestHealth(source, now))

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
	source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
	h := newTestHealth(source, fakeStartTime.Add(1000*time.Second))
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
		source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
		now := fakeStartTime.Add(8*time.Second + tc.behind)
		status, report := getHealth(t, newTestHealth(source, now))
		require.Equal(t, tc.status, status, tc.behind)
		require.Equal(t, tc.sync, report["networkSynchronization"], tc.behind)
	}
}

func TestHealthAtTheOriginIsTheFirstEra(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Origin: true}}
	status, report := getHealth(
		t, newTestHealth(source, fakeStartTime.Add(30*time.Second)),
	)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "origin", report["lastKnownTip"])
	require.Equal(t, "byron", report["currentEra"])
	require.Equal(t, 0.0, report["currentEpoch"])
	require.Equal(t, 0.0, report["slotInEpoch"])
}

func TestHealthIsDisconnectedWhenTheLedgerFails(t *testing.T) {
	t.Parallel()
	for name, source := range map[string]LedgerStateSource{
		"acquire": &fakeLedger{fail: errors.New("closed")},
		"query":   &failingLedger{err: errors.New("closed")},
		"none":    nil,
	} {
		status, report := getHealth(
			t, newTestHealth(source, fakeStartTime.Add(time.Hour)),
		)
		require.Equal(t, http.StatusInternalServerError, status, name)
		require.Equal(t, "disconnected", report["connectionStatus"], name)
		require.Equal(t, "origin", report["lastKnownTip"], name)
		for _, field := range []string{
			"lastTipUpdate", "networkSynchronization", "currentEra",
			"currentEpoch", "slotInEpoch", "network",
		} {
			require.Contains(t, report, field, name)
			require.Nil(t, report[field], name+" "+field)
		}
	}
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
	clock := healthStarted
	h := newTestHealth(nil, clock)
	h.now = func() time.Time { return clock }
	for _, length := range []time.Duration{10, 30, 20} {
		done := h.sessionStarted()
		clock = clock.Add(length * time.Millisecond)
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
	h := newTestHealth(&fakeLedger{}, healthStarted)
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
	h := newTestHealth(
		&fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}},
		fakeStartTime.Add(8*time.Second),
	)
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
// ledger, and returns the WebSocket URL.
func startTestServerWithHealth(t *testing.T, h *health) string {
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
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(
			context.Background(), testutil.AsyncWait,
		)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
	})
	return "ws://" + address + "/"
}

func TestHealthWritesKeysInOgmiosOrder(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
	h := newTestHealth(source, fakeStartTime.Add(8*time.Second))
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

func TestHealthMeasuresSynchronizationWhenTheTipArrives(t *testing.T) {
	t.Parallel()
	// The tip at slot 10 is 8s after the system start. Seen at 8s it is
	// synchronized, and stays so while no new tip arrives, however late the
	// report; a new tip found late is measured then: slot 11 is 8.5s, which
	// rounds half to even to 8s, against 3608s.
	source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
	clock := fakeStartTime.Add(8 * time.Second)
	h := newTestHealth(source, clock)
	h.now = func() time.Time { return clock }

	status, report := getHealth(t, h)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "2022-10-25T00:00:08Z", report["lastTipUpdate"])

	clock = clock.Add(time.Hour)
	status, report = getHealth(t, h)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 1.0, report["networkSynchronization"])
	require.Equal(t, "2022-10-25T00:00:08Z", report["lastTipUpdate"])

	source.mu.Lock()
	source.tip = ChainPoint{Slot: 11, ID: "cd"}
	source.mu.Unlock()
	status, report = getHealth(t, h)
	require.Equal(t, http.StatusAccepted, status)
	require.Equal(t, "2022-10-25T01:00:08Z", report["lastTipUpdate"])
	require.Equal(t, 0.00221, report["networkSynchronization"])
}

func TestHealthKeepsTheLastTipWhenTheLedgerFails(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 10, ID: "ab"}}
	h := newTestHealth(source, fakeStartTime.Add(8*time.Second))
	status, connected := getHealth(t, h)
	require.Equal(t, http.StatusOK, status)

	source.mu.Lock()
	source.fail = errors.New("closed")
	source.mu.Unlock()
	status, report := getHealth(t, h)
	require.Equal(t, http.StatusInternalServerError, status)
	require.Equal(t, "disconnected", report["connectionStatus"])
	for _, field := range []string{"networkSynchronization", "currentEra"} {
		require.Contains(t, report, field)
		require.Nil(t, report[field], field)
	}
	for _, field := range []string{
		"lastKnownTip", "lastTipUpdate", "currentEpoch", "slotInEpoch", "network",
	} {
		require.Equal(t, connected[field], report[field], field)
	}
}
