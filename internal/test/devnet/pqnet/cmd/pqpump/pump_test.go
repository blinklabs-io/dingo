//go:build linux

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDistributeLanesKeepsUnchainedOutputsOnTheFirstNode(t *testing.T) {
	t.Parallel()
	us := make([]utxo, 5)
	for i := range us {
		us[i] = utxo{index: uint32(i), value: 1}
	}
	lanes := distributeLanes(us, 4, false)
	if len(lanes) != 4 || len(lanes[0]) != 5 {
		t.Fatalf("unchained: want all 5 outputs on lane 0 of 4, got %v", lanes)
	}
	lanes = distributeLanes(us, 4, true)
	for i, want := range []int{2, 1, 1, 1} {
		if len(lanes[i]) != want {
			t.Fatalf("chained: lane %d holds %d outputs, want %d", i, len(lanes[i]), want)
		}
	}
}

func TestNodeEndpointDialsTheSocketOrTheGivenAddress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		spec, name, network, address string
	}{
		{"pool1", "pool1", "unix", "/run/x/sock/pool1.socket"},
		{"pool2=192.0.2.7:6222", "pool2", "tcp", "192.0.2.7:6222"},
	} {
		name, conn := nodeEndpoint("/run/x", tc.spec, 42)
		if name != tc.name || conn.network != tc.network ||
			conn.address != tc.address || conn.magic != 42 {
			t.Errorf(
				"%s: got %s %s %s magic %d",
				tc.spec, name, conn.network, conn.address, conn.magic,
			)
		}
	}
}

func TestResyncRecoversFromALedgerReadThatNeverAnswers(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var reads atomic.Int32
	p := &pump{
		lanes:         make([][]utxo, 1),
		samples:       map[string]bool{},
		resyncEvery:   5 * time.Millisecond,
		resyncTimeout: 50 * time.Millisecond,
		readLedger: func(ctx context.Context) ([]utxo, error) {
			if reads.Add(1) == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []utxo{{index: 7, value: 1}}, nil
		},
	}
	p.resync.Store(true)
	go p.resyncLoop(ctx)
	// Each refused input sets the flag again; a resync that hangs must not
	// keep the lanes empty for good.
	require.Eventually(t, func() bool {
		p.resync.Store(true)
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.lanes[0]) == 1
	}, 5*time.Second, 5*time.Millisecond, "lanes still empty after %d ledger reads", reads.Load())
}

func TestPlanLedgerStartSplitsTheLargestOutputOrReusesEnoughLanes(t *testing.T) {
	t.Parallel()
	_, _, err := planLedgerStart(nil, 4)
	require.Error(t, err, "no outputs at the address means no funds")

	// A faucet payment and some change: split the largest, keep the rest.
	us := []utxo{{index: 0, value: 5}, {index: 1, value: 900}, {index: 2, value: 7}}
	split, keep, err := planLedgerStart(us, 4)
	require.NoError(t, err)
	require.NotNil(t, split)
	require.Equal(t, uint64(900), split.value)
	require.ElementsMatch(t, []utxo{us[0], us[2]}, keep)

	// A restart finds the lanes it split before: reuse them as they are.
	lanes := []utxo{{index: 0, value: 1}, {index: 1, value: 1}, {index: 2, value: 1}, {index: 3, value: 1}}
	split, keep, err = planLedgerStart(lanes, 4)
	require.NoError(t, err)
	require.Nil(t, split)
	require.Equal(t, lanes, keep)
}

func TestAnOutputTooSmallToSpendAloneIsSpentWithALaneOutput(t *testing.T) {
	t.Parallel()
	small := utxo{index: 0, value: 1_136_683}
	big := utxo{index: 1, value: 993_348_339_202}
	p := &pump{lanes: [][]utxo{{small, big}}}

	in, extra, ok := p.take(0)
	require.True(t, ok)
	require.Equal(t, small, in)
	require.Empty(t, extra)
	// Refused because its change would be under the minimum: it must not
	// go back on the lane, where it would be refused forever.
	p.giveBack(0, in, extra, true)
	require.Equal(t, [][]utxo{{big}}, p.lanes)

	in, extra, ok = p.take(0)
	require.True(t, ok)
	require.Equal(t, big, in)
	require.Equal(t, []utxo{small}, extra, "the next spend absorbs it")

	// Any other refusal puts both back where they came from.
	p.giveBack(0, in, extra, false)
	require.Equal(t, [][]utxo{{big}}, p.lanes)
	_, extra, _ = p.take(0)
	require.Equal(t, []utxo{small}, extra)
}
