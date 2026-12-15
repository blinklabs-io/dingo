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
		require.LessOrEqual(t, size, ringSize)
	}
}
