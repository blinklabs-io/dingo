// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bark

import (
	"fmt"
	"testing"

	eventv1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/event"
	"github.com/stretchr/testify/require"
)

func TestJoinPositionsBoundedWhileQuiet(t *testing.T) {
	t.Parallel()
	const ringSize = 8
	hub := newEventHub(BarkConfig{EventBufferSize: ringSize})

	// No events are appended, so no recorded position ever leaves the ring.
	for i := range ringSize * 4 {
		hub.mu.Lock()
		hub.joinPositionLocked(
			fmt.Sprintf("sub-%d", i), hub.last, hub.oldestLocked(),
		)
		size := len(hub.joinedAt)
		hub.mu.Unlock()
		require.Equal(t, min(i+1, ringSize), size)
	}
}

func TestJoinPositionsEvictLowestServablePosition(t *testing.T) {
	t.Parallel()
	const ringSize = 8
	hub := newEventHub(BarkConfig{EventBufferSize: ringSize})
	hub.mu.Lock()
	defer hub.mu.Unlock()

	// Every recorded position stays inside the ring, so only the size bound
	// can remove an entry.
	for i := range ringSize {
		pos := hub.joinPositionLocked(
			fmt.Sprintf("sub-%d", i), hub.last, hub.oldestLocked(),
		)
		require.Equal(t, uint64(i), pos)
		hub.appendLocked(&eventv1alpha1.Event{})
	}
	require.Len(t, hub.joinedAt, ringSize)

	head := hub.last
	require.Equal(t, head, hub.joinPositionLocked(
		"newcomer", head, hub.oldestLocked(),
	))
	require.Len(t, hub.joinedAt, ringSize)
	require.NotContains(t, hub.joinedAt, "sub-0")
	for i := 1; i < ringSize; i++ {
		require.Equal(t, uint64(i), hub.joinedAt[fmt.Sprintf("sub-%d", i)])
	}

	// The evicted id lost its recorded start and rejoins at the head.
	require.Equal(t, head, hub.joinPositionLocked(
		"sub-0", head, hub.oldestLocked(),
	))
	require.NotContains(t, hub.joinedAt, "sub-1")
	require.Len(t, hub.joinedAt, ringSize)
}
