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

	"github.com/stretchr/testify/require"
)

// Stall warnings are rate-limited per subscriber, independent of how many
// publishers are parked on it.
func TestDeliverStallWarningIsRateLimitedPerSubscriber(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const intervals = 3
		for _, publishers := range []int{4, 40} {
			got := stallWarningsForPublishers(t, publishers, intervals)
			require.Equal(t, intervals, got, "warnings with %d publishers", publishers)
		}
	})
}

func stallWarningsForPublishers(t *testing.T, publishers, intervals int) int {
	t.Helper()
	var buf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	sub := newChannelSubscriber("test", 1, logger, SubscriberBackpressureBlock)
	defer sub.Close()
	require.NoError(t, sub.Deliver(NewEvent("test.stalled", "fill")))

	var wg sync.WaitGroup
	for i := range publishers {
		wg.Go(func() {
			_ = sub.Deliver(NewEvent("test.stalled", i))
		})
	}
	synctest.Wait()
	require.Equal(t, int64(publishers), sub.stallWaiters.Load())

	<-time.After(time.Duration(intervals) * deliveryStallWarnInterval)
	synctest.Wait()
	got := strings.Count(buf.String(), "event delivery stalled")

	sub.Close()
	requirePublishersUnpark(t, &wg)
	return got
}
