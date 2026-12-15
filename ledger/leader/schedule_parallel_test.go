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

package leader

import (
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/consensus"
	"github.com/stretchr/testify/require"
)

func TestProveSlotsParallelRunsConcurrentlyAndKeepsSlotOrder(t *testing.T) {
	t.Parallel()
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("needs at least two CPUs to prove in parallel")
	}
	var (
		mu      sync.Mutex
		waiting int
		meet    = make(chan struct{})
	)
	prove := func(input []byte) ([]byte, []byte, error) {
		// Two calls must be in flight at once for either to return.
		mu.Lock()
		waiting++
		if waiting == 2 {
			close(meet)
		}
		mu.Unlock()
		select {
		case <-meet:
		case <-time.After(30 * time.Second):
			return nil, nil, errNotConcurrent
		}
		return append([]byte{0xAA}, input...), input, nil
	}
	nonce := make([]byte, 32)
	outputs, proofs, inputs, err := proveSlotsParallel(
		prove, consensus.ConsensusModeCPraos, 10, 14, nonce,
	)
	require.NoError(t, err)
	require.Len(t, outputs, 4)
	for slot := uint64(10); slot < 14; slot++ {
		want, err := vrfInputForMode(consensus.ConsensusModeCPraos, slot, nonce)
		require.NoError(t, err)
		require.Equal(t, want, outputs[slot-10], "slot %d output", slot)
		require.Equal(t, want, inputs[slot-10], "slot %d input", slot)
		require.Equal(t, append([]byte{0xAA}, want...), proofs[slot-10])
	}
}

var errNotConcurrent = errors.New("prove calls did not overlap")
