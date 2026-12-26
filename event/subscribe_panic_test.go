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
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// An event type that is not valid UTF-8 makes the subscriber gauge panic on
// its label while the bus is mid-subscribe.
func TestStopReturnsAfterRecoveredSubscribePanic(t *testing.T) {
	t.Parallel()

	const badType = EventType("\xff")
	handler := func(Event) {}
	cases := map[string]func(*EventBus){
		"Subscribe": func(eb *EventBus) { eb.Subscribe(badType) },
		"SubscribeFunc": func(eb *EventBus) {
			eb.SubscribeFunc(badType, handler)
		},
		"SubscribeFuncStrict": func(eb *EventBus) {
			eb.SubscribeFuncStrict(
				badType, 1, SubscriberBackpressureDetach, handler, nil,
			)
		},
		"RegisterSubscriber": func(eb *EventBus) {
			eb.RegisterSubscriber(badType, newChannelSubscriber(
				badType, 1, eb.Logger, SubscriberBackpressureDetach,
			))
		},
	}
	for name, subscribe := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// Not closed on failure: Close would block behind the leaked lock.
			eb := NewEventBus(prometheus.NewRegistry(), nil)
			require.Panics(t, func() { subscribe(eb) })

			stopped := make(chan any, 1)
			go func() {
				defer func() { stopped <- recover() }()
				eb.Stop()
			}()
			require.Nil(t, testutil.RequireReceive(
				t, stopped, testutil.AsyncWait,
				"Stop blocked after a recovered subscribe panic",
			), "Stop panicked after a recovered subscribe panic")
			eb.Close()
		})
	}
}
