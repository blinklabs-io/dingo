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

package event

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const handlerProgressTestType EventType = "test.handler_progress"

// A subscriber whose handler has stopped returning is invisible until its
// buffer fills, because the only stall report the bus has is raised by a
// publisher that had to wait for capacity. In one Preview run the
// chainselection.peer_activity handler stopped returning at 18:02 and the
// first "event delivery stalled" line appeared 12h31m later, once 1024
// keepalive events had piled up behind it. The handler being stuck is the
// fact worth reporting, and it is knowable immediately.
func TestSubscriberHandlerStuckIsReportedBeforeBufferFills(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var buf lockedBuffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		}))
		bus := NewEventBus(nil, logger)

		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(bus.Close)
		t.Cleanup(unblock)

		// A buffer far larger than the number of events published: nothing here
		// ever waits for capacity, so the existing full-buffer stall warning
		// cannot fire.
		bus.SubscribeFuncWithBuffer(
			handlerProgressTestType,
			1024,
			func(Event) { <-release },
		)

		bus.Publish(
			handlerProgressTestType,
			NewEvent(handlerProgressTestType, "stuck"),
		)

		synctest.Wait()
		<-time.After(handlerProgressWarnInterval * 3 / 2)
		synctest.Wait()
		require.Contains(t, buf.String(), "event subscriber handler not making progress")
		require.NotContains(t, buf.String(), "event delivery stalled",
			"the buffer never filled, so this must be the handler report",
		)
		require.Contains(t, buf.String(),
			"type="+string(handlerProgressTestType),
			"the report must name the subscriber's event type",
		)

		unblock()

		synctest.Wait()
		require.Zero(t, bus.StuckHandlerCount())
		settled := buf.String()
		<-time.After(2 * handlerProgressWarnInterval)
		synctest.Wait()
		require.Equal(t, settled, buf.String(),
			"the report must stop once the handler is making progress again")
	})
}

// The report has to say which subscriber is stuck and for how long, or an
// operator cannot tell a wedged internal consumer from ordinary slow work.
func TestStuckHandlerReportIdentifiesSubscriber(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var buf lockedBuffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		}))
		bus := NewEventBus(nil, logger)

		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(bus.Close)
		t.Cleanup(unblock)

		bus.SubscribeFuncWithBufferPolicy(
			handlerProgressTestType,
			8,
			SubscriberBackpressureBlock,
			func(Event) { <-release },
		)
		bus.Publish(
			handlerProgressTestType,
			NewEvent(handlerProgressTestType, "stuck"),
		)

		synctest.Wait()
		<-time.After(handlerProgressWarnInterval * 3 / 2)
		synctest.Wait()
		require.Equal(t, 1, bus.StuckHandlerCount())
		logs := buf.String()
		require.Contains(t, logs, "stuck_for=")
		require.Contains(t, logs, "queued=")
		require.Contains(t, logs, "buffer=8")
	})
}

// A watchdog tick that races the handler's return must not silence the report
// for the invocation that follows it.
//
// handlerStuckFor can load the running invocation's start time and then, before
// the tick writes its rate-limit stamp, have that handler return and the
// dispatch loop begin the next event. The stamp then lands while a different
// invocation is running. Keying it to the invocation it actually described is
// what keeps it from suppressing that invocation's own first report — a stamp
// cleared on each begin cannot, because the racing write happens after the
// clear.
func TestStuckHandlerRateLimitIsPerInvocation(t *testing.T) {
	t.Parallel()

	const interval = time.Second

	var buf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	c := newChannelSubscriber(handlerProgressTestType, 1, logger)

	first := time.Now()
	c.beginHandler(first)
	firstWarn := first.Add(interval)
	stalled, reported := c.warnStuckHandler(firstWarn, interval)
	require.True(t, stalled)
	require.True(t, reported)
	require.Equal(t, 1, stuckHandlerWarnings(&buf))

	// Replay the losing interleaving. The tick above sampled `first`; the
	// handler returned and the dispatch loop began the next event before the
	// tick's stamp was written, so the stamp is applied here, after
	// beginHandler.
	second := first.Add(interval / 2)
	c.endHandler()
	c.beginHandler(second)
	c.handlerWarnedAt.Store(firstWarn.UnixNano())
	c.handlerWarnedFor.Store(first.UnixNano())

	// The second invocation has now been stuck for a full interval of its
	// own and must be reported, even though the stale stamp is younger than
	// one interval.
	stalled, reported = c.warnStuckHandler(second.Add(interval), interval)
	require.True(t, stalled)
	require.True(t, reported)
	require.Equal(t, 2, stuckHandlerWarnings(&buf),
		"a report stamped for an invocation that already returned must not "+
			"suppress the first report for the one running now",
	)

	// The rate limit still holds within one invocation.
	stalled, reported = c.warnStuckHandler(
		second.Add(interval+interval/2),
		interval,
	)
	require.True(t, stalled, "the handler is still stuck")
	require.False(
		t,
		reported,
		"a suppressed sample must not count as a report; the counter is "+
			"driven off this and handlerProgressTick samples twice per "+
			"interval",
	)
	require.Equal(t, 2, stuckHandlerWarnings(&buf),
		"repeat reports for the same invocation stay rate-limited",
	)
}

func stuckHandlerWarnings(buf *lockedBuffer) int {
	return strings.Count(
		buf.String(),
		"event subscriber handler not making progress",
	)
}

// event_subscriber_handler_stalled_total only ever moves on a stall, so a
// healthy bus would export no series for it at all and a query could not tell
// "nothing here has stalled" from "this subscription does not exist" — which
// is the distinction an operator watching for a wedged internal consumer
// needs. Registering a SubscribeFunc subscription materializes its zero.
func TestHandlerStallSeriesExistsBeforeAnyStall(t *testing.T) {
	t.Parallel()

	const funcType EventType = "test.handler_stall.func"
	const chanType EventType = "test.handler_stall.chan"

	registry := prometheus.NewRegistry()
	eb := NewEventBus(registry, nil)
	t.Cleanup(eb.Close)

	require.Equal(
		t,
		0,
		promtestutil.CollectAndCount(eb.metrics.handlerStalls),
		"nothing is subscribed yet",
	)

	eb.SubscribeFunc(funcType, func(Event) {})
	require.Equal(
		t,
		1,
		promtestutil.CollectAndCount(eb.metrics.handlerStalls),
		"a SubscribeFunc subscription must publish its zero",
	)

	// A Subscribe channel's read loop is not owned by the bus, so the
	// watchdog never reports it. A series for it would be permanently zero
	// and would misrepresent the subscription as observed.
	_, _ = eb.Subscribe(chanType)
	require.Equal(
		t,
		1,
		promtestutil.CollectAndCount(eb.metrics.handlerStalls),
		"a channel subscription is not observable and gets no series",
	)

	require.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(
			eb.metrics.handlerStalls.WithLabelValues(string(funcType)),
		),
	)
}

// The watchdog samples on a ticker, and warnStuckHandler needs a full interval
// to have elapsed, so the first report lands on the first sample at least one
// interval after the handler stopped returning. Sampling once per interval
// therefore puts it anywhere in (interval, 2*interval] -- 30s to 60s at the
// production value, against the "within one and a half intervals" the
// watchdog and event/doc.go state. Sampling at most twice per
// interval is what makes that bound hold.
func TestHandlerProgressSamplesTwicePerInterval(t *testing.T) {
	t.Parallel()

	for _, interval := range []time.Duration{
		time.Millisecond,
		20 * time.Millisecond,
		handlerProgressWarnInterval,
	} {
		tick := handlerProgressTick(interval)
		require.Positive(
			t,
			tick,
			"time.NewTicker panics on a non-positive period",
		)
		require.LessOrEqual(t, tick, interval/2,
			"first report is bounded by interval+tick, so tick must not "+
				"exceed half the interval for the documented 1.5*interval "+
				"bound to hold (interval=%s)", interval,
		)
	}
}

// TestHandlerStallCounterMatchesWarnRate pins the counter to the report rate
// rather than the sample rate. handlerProgressTick samples twice per interval,
// so counting every stalled sample moved
// event_subscriber_handler_stalled_total at twice the rate event/doc.go
// documents for it, and twice the rate of the warning it is meant
// to accompany.
func TestHandlerStallCounterMatchesWarnRate(t *testing.T) {
	t.Parallel()

	const interval = time.Second

	var buf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	c := newChannelSubscriber(handlerProgressTestType, 1, logger)

	start := time.Now()
	c.beginHandler(start)

	reports := 0
	// Ten intervals sampled at the real tick rate (interval/2).
	for i := 1; i <= 20; i++ {
		now := start.Add(time.Duration(i) * interval / 2)
		if _, reported := c.warnStuckHandler(now, interval); reported {
			reports++
		}
	}

	warnings := stuckHandlerWarnings(&buf)
	require.Equal(t, warnings, reports,
		"every report must correspond to exactly one warning",
	)
	require.LessOrEqual(t, reports, 11,
		"a handler wedged for ten intervals must not report more than "+
			"once per interval, however often it is sampled",
	)
}
