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
	"fmt"
	"math/big"
	"net/http"
	"runtime/metrics"
	"strconv"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/version"
)

// healthSyncTolerance is how many seconds the tip may trail the wall clock
// and still count as fully synchronized, as in Ogmios.
const healthSyncTolerance = 60

// healthSyncScale is the precision of the synchronization ratio: Ogmios
// writes it with exactly five decimals.
const healthSyncScale = 100000

// healthEraNames are the eras in hard-fork order, so an era summary's index
// names its era.
var healthEraNames = []string{
	"byron", "shelley", "allegra", "mary", "alonzo", "babbage", "conway",
	"dijkstra",
}

// health answers GET /health and keeps the connection metrics it reports.
type health struct {
	source  LedgerStateSource
	network string
	started time.Time
	now     func() time.Time

	mu              sync.Mutex
	active          int64
	connections     int64
	messages        int64
	unrouted        int64
	sessions        int64
	sessionTotalMs  float64
	sessionMinMs    float64
	sessionMaxMs    float64
	maxLiveHeapByte uint64
	// lastTip and lastTipSeen are the tip the previous report found and
	// when a report first found it. Ogmios measures synchronization when
	// a new tip arrives, so a chain that stops growing keeps the
	// synchronization it had rather than falling behind the clock.
	lastTip     ChainPoint
	lastTipSeen time.Time
	// last is the most recent report that read the ledger.
	last *healthTip
}

func newHealth(source LedgerStateSource, networkMagic uint32) *health {
	return &health{
		source:  source,
		network: healthNetworkName(networkMagic),
		started: time.Now(),
		now:     time.Now,
	}
}

// healthNetworkName names the network the way Ogmios does.
func healthNetworkName(magic uint32) string {
	switch magic {
	case 764824073, 0:
		return "mainnet"
	case 1097911063:
		return "catastrophically-broken-testnet"
	case 1:
		return "preprod"
	case 2:
		return "preview"
	case 4:
		return "sanchonet"
	default:
		return "unknown (" + strconv.FormatUint(uint64(magic), 10) + ")"
	}
}

// sessionStarted counts a connection, a WebSocket or an HTTP request, which
// Ogmios serves through a WebSocket of its own. The returned function ends
// it. Ogmios counts a message each time a session waits for one, so a
// session's count is one more than the messages it receives.
func (h *health) sessionStarted() func() {
	if h == nil {
		return func() {}
	}
	start := h.now()
	h.mu.Lock()
	h.active++
	h.connections++
	h.messages++
	h.mu.Unlock()
	return func() {
		// Ogmios records whole milliseconds.
		ms := float64(h.now().Sub(start).Milliseconds())
		h.mu.Lock()
		defer h.mu.Unlock()
		h.active--
		if h.sessions == 0 || ms < h.sessionMinMs {
			h.sessionMinMs = ms
		}
		if h.sessions == 0 || ms > h.sessionMaxMs {
			h.sessionMaxMs = ms
		}
		h.sessions++
		h.sessionTotalMs += ms
	}
}

func (h *health) messageReceived() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.messages++
	h.mu.Unlock()
}

func (h *health) messageUnrouted() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.unrouted++
	h.mu.Unlock()
}

type healthReport struct {
	StartTime              string          `json:"startTime"`
	LastKnownTip           any             `json:"lastKnownTip"`
	LastTipUpdate          *string         `json:"lastTipUpdate"`
	NetworkSynchronization json.RawMessage `json:"networkSynchronization"`
	CurrentEra             *string         `json:"currentEra"`
	Metrics                healthMetrics   `json:"metrics"`
	ConnectionStatus       string          `json:"connectionStatus"`
	CurrentEpoch           *uint64         `json:"currentEpoch"`
	SlotInEpoch            *uint64         `json:"slotInEpoch"`
	Version                string          `json:"version"`
	Network                *string         `json:"network"`
}

// healthMetrics and the types inside it keep their keys in alphabetical
// order, the order Ogmios writes them in.
type healthMetrics struct {
	ActiveConnections int64              `json:"activeConnections"`
	RuntimeStats      healthRuntimeStats `json:"runtimeStats"`
	SessionDurations  healthDistribution `json:"sessionDurations"`
	TotalConnections  int64              `json:"totalConnections"`
	TotalMessages     int64              `json:"totalMessages"`
	TotalUnrouted     int64              `json:"totalUnrouted"`
}

// healthRuntimeStats carries the Go runtime's figures in the units Ogmios
// reports the GHC runtime's: heap sizes in KB, CPU times in nanoseconds.
type healthRuntimeStats struct {
	CPUTime         uint64 `json:"cpuTime"`
	CurrentHeapSize uint64 `json:"currentHeapSize"`
	GCCPUTime       uint64 `json:"gcCpuTime"`
	MaxHeapSize     uint64 `json:"maxHeapSize"`
}

type healthDistribution struct {
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
	Min  float64 `json:"min"`
}

// healthLastTip is a tip in the key order Ogmios writes.
type healthLastTip struct {
	Slot   uint64 `json:"slot"`
	ID     string `json:"id"`
	Height uint64 `json:"height"`
}

// healthTip is what the report says about the chain's tip.
type healthTip struct {
	tip          ChainTip
	era          string
	epoch        uint64
	slotInEpoch  uint64
	synchronized int64
	// seen is when a report first found this tip.
	seen time.Time
}

var errHealthSlotOutsideEras = errors.New(
	"tip slot is outside every known era",
)

func (h *health) serve(w http.ResponseWriter, r *http.Request) {
	report := healthReport{
		StartTime:              encodeUTCTime(h.started),
		LastKnownTip:           "origin",
		NetworkSynchronization: json.RawMessage("null"),
		Metrics:                h.metrics(),
		ConnectionStatus:       "disconnected",
		Version:                version.GetVersionString(),
	}
	status := http.StatusInternalServerError
	tip, err := h.observe(r.Context())
	if err == nil {
		report.NetworkSynchronization = json.RawMessage(
			formatHealthSync(tip.synchronized),
		)
		report.CurrentEra = &tip.era
		report.ConnectionStatus = "connected"
		status = http.StatusAccepted
		if tip.synchronized == healthSyncScale {
			status = http.StatusOK
		}
	}
	// Like Ogmios, a report that cannot read the ledger still names the
	// last tip it knew, clearing only the era and the synchronization.
	h.mu.Lock()
	if err == nil {
		h.last = &tip
	}
	last := h.last
	h.mu.Unlock()
	if last != nil {
		seen := encodeUTCTime(last.seen)
		if !last.tip.Origin {
			report.LastKnownTip = healthLastTip{
				Slot: last.tip.Slot, ID: last.tip.ID, Height: last.tip.Height,
			}
		}
		report.LastTipUpdate = &seen
		report.CurrentEpoch = &last.epoch
		report.SlotInEpoch = &last.slotInEpoch
		report.Network = &h.network
	}
	body, err := json.Marshal(report)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// observe reads the tip and its place in the era history from one ledger
// state, so every field describes the same point.
func (h *health) observe(ctx context.Context) (healthTip, error) {
	if h.source == nil {
		return healthTip{}, errors.New("no ledger state source")
	}
	state, err := h.source.Acquire(ctx, nil)
	if err != nil {
		return healthTip{}, err
	}
	defer state.Close()
	point, err := state.Point(ctx)
	if err != nil {
		return healthTip{}, err
	}
	height, _, err := state.BlockHeight(ctx)
	if err != nil {
		return healthTip{}, err
	}
	systemStart, err := state.StartTime(ctx)
	if err != nil {
		return healthTip{}, err
	}
	summaries, err := state.EraSummaries(ctx)
	if err != nil {
		return healthTip{}, err
	}
	// Ogmios places the origin at slot 0.
	slot := point.Slot
	if point.Origin {
		slot = 0
	}
	index, summary, ok := healthEraAt(summaries, slot)
	if !ok || index >= len(healthEraNames) ||
		summary.Parameters.EpochLength == 0 {
		return healthTip{}, errHealthSlotOutsideEras
	}
	sinceEraStart := slot - summary.Start.Slot
	seen := h.tipSeen(point)
	return healthTip{
		tip: ChainTip{
			Origin: point.Origin,
			Slot:   point.Slot,
			ID:     point.ID,
			Height: height,
		},
		era: healthEraNames[index],
		epoch: summary.Start.Epoch +
			sinceEraStart/summary.Parameters.EpochLength,
		slotInEpoch: sinceEraStart % summary.Parameters.EpochLength,
		synchronized: healthSynchronization(
			healthSlotSeconds(summary, sinceEraStart),
			roundHalfEvenSeconds(
				big.NewInt(seen.Sub(systemStart).Nanoseconds()),
				big.NewInt(int64(time.Second)),
			),
		),
		seen: seen,
	}, nil
}

// tipSeen returns when a report first found point as the tip.
func (h *health) tipSeen(point ChainPoint) time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lastTipSeen.IsZero() || point != h.lastTip {
		h.lastTip = point
		h.lastTipSeen = h.now()
	}
	return h.lastTipSeen
}

// healthEraAt finds the era whose slots include slot.
func healthEraAt(
	summaries []EraSummary,
	slot uint64,
) (int, EraSummary, bool) {
	for i, summary := range summaries {
		if slot < summary.Start.Slot {
			continue
		}
		if summary.End != nil && slot >= summary.End.Slot {
			continue
		}
		return i, summary, true
	}
	return 0, EraSummary{}, false
}

// healthSlotSeconds is the time of the slot sinceEraStart slots into the
// era, in whole seconds since the system start, rounded as Haskell's round
// does.
func healthSlotSeconds(summary EraSummary, sinceEraStart uint64) int64 {
	picoseconds := new(big.Int)
	if summary.Start.Picoseconds != nil {
		picoseconds.Set(summary.Start.Picoseconds)
	}
	elapsed := new(big.Int).Mul(
		new(big.Int).SetUint64(sinceEraStart),
		new(big.Int).SetUint64(summary.Parameters.SlotLengthMilliseconds),
	)
	picoseconds.Add(picoseconds, elapsed.Mul(elapsed, big.NewInt(1_000_000_000)))
	return roundHalfEvenSeconds(picoseconds, big.NewInt(1_000_000_000_000))
}

func roundHalfEvenSeconds(num, den *big.Int) int64 {
	return roundHalfEven(num, den).Int64()
}

// healthSynchronization is how far the tip has come towards the wall clock,
// in units of 1/healthSyncScale, as Ogmios computes it: complete within the
// tolerance, otherwise the floored ratio, capped at complete.
func healthSynchronization(tipSeconds, nowSeconds int64) int64 {
	if diff := tipSeconds - nowSeconds; diff >= -healthSyncTolerance &&
		diff <= healthSyncTolerance {
		return healthSyncScale
	}
	// Ogmios fails on a zero divisor; a tip that far ahead of a system start
	// that is now has nothing left to catch up.
	if nowSeconds == 0 {
		return healthSyncScale
	}
	num := new(big.Int).Mul(big.NewInt(tipSeconds), big.NewInt(healthSyncScale))
	den := big.NewInt(nowSeconds)
	// big.Int.Div floors only for a positive divisor, and Haskell's div
	// floors for either sign.
	if den.Sign() < 0 {
		num.Neg(num)
		den.Neg(den)
	}
	return min(new(big.Int).Div(num, den).Int64(), healthSyncScale)
}

// formatHealthSync writes a synchronization with the five fixed decimals
// Ogmios uses.
func formatHealthSync(units int64) string {
	sign := ""
	if units < 0 {
		sign = "-"
		units = -units
	}
	return fmt.Sprintf(
		"%s%d.%05d", sign, units/healthSyncScale, units%healthSyncScale,
	)
}

var healthRuntimeSamples = []string{
	"/gc/heap/live:bytes",
	"/cpu/classes/total:cpu-seconds",
	"/cpu/classes/gc/total:cpu-seconds",
}

func (h *health) metrics() healthMetrics {
	samples := make([]metrics.Sample, len(healthRuntimeSamples))
	for i, name := range healthRuntimeSamples {
		samples[i].Name = name
	}
	metrics.Read(samples)
	live := healthSampleUint(samples[0])
	h.mu.Lock()
	defer h.mu.Unlock()
	h.maxLiveHeapByte = max(h.maxLiveHeapByte, live)
	result := healthMetrics{
		RuntimeStats: healthRuntimeStats{
			MaxHeapSize:     h.maxLiveHeapByte / 1024,
			CurrentHeapSize: live / 1024,
			CPUTime:         healthSampleNanoseconds(samples[1]),
			GCCPUTime:       healthSampleNanoseconds(samples[2]),
		},
		ActiveConnections: h.active,
		TotalConnections:  h.connections,
		TotalMessages:     h.messages,
		TotalUnrouted:     h.unrouted,
	}
	if h.sessions > 0 {
		result.SessionDurations = healthDistribution{
			Mean: h.sessionTotalMs / float64(h.sessions),
			Min:  h.sessionMinMs,
			Max:  h.sessionMaxMs,
		}
	}
	return result
}

func healthSampleUint(sample metrics.Sample) uint64 {
	if sample.Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample.Value.Uint64()
}

func healthSampleNanoseconds(sample metrics.Sample) uint64 {
	if sample.Value.Kind() != metrics.KindFloat64 {
		return 0
	}
	return uint64(sample.Value.Float64() * float64(time.Second))
}
