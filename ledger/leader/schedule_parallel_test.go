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
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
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
	got := make(map[uint64]PrecomputedVRF)
	err := proveSlotsParallel(
		context.Background(), prove, consensus.ConsensusModeCPraos,
		slotRange(10, 14), nonce,
		func(slot uint64, p PrecomputedVRF) error {
			mu.Lock()
			defer mu.Unlock()
			got[slot] = p
			return nil
		},
	)
	require.NoError(t, err)
	require.Len(t, got, 4)
	for slot := uint64(10); slot < 14; slot++ {
		want, err := vrfInputForMode(consensus.ConsensusModeCPraos, slot, nonce)
		require.NoError(t, err)
		require.Equal(t, want, got[slot].Output, "slot %d output", slot)
		require.Equal(t, want, got[slot].Input, "slot %d input", slot)
		require.Equal(t, append([]byte{0xAA}, want...), got[slot].Proof)
	}
}

// Cancellation starts no further proofs and returns only once the ones in
// flight have finished.
func TestProveSlotsParallelStopsOnCancel(t *testing.T) {
	t.Parallel()
	limit := runtime.GOMAXPROCS(0)
	started := make(chan struct{}, limit+1)
	release := make(chan struct{})
	var calls, finished atomic.Int64
	prove := func(input []byte) ([]byte, []byte, error) {
		calls.Add(1)
		started <- struct{}{}
		<-release
		finished.Add(1)
		return input, input, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- proveSlotsParallel(
			ctx, prove, consensus.ConsensusModeCPraos,
			slotRange(0, uint64(limit)*4), make([]byte, 32),
			func(uint64, PrecomputedVRF) error { return nil },
		)
	}()
	for range limit {
		testutil.RequireReceive(
			t,
			started,
			testutil.AsyncWait,
			"proof not started",
		)
	}
	cancel()
	testutil.RequireNoReceive(
		t, done, 100*time.Millisecond, "returned with proofs still in flight",
	)
	close(release)
	require.ErrorIs(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "did not return after cancel",
	), context.Canceled)
	require.Equal(t, int64(limit), calls.Load(), "no proof starts after cancel")
	require.Equal(t, int64(limit), finished.Load())
}

var errNotConcurrent = errors.New("prove calls did not overlap")
