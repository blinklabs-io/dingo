//go:build linux && devnet && !devnet_conformance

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

package scenarios

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/stretchr/testify/require"
)

// combinedForkSoakEnv selects how long TestDijkstraLeiosCombinedFork keeps
// observing the network after the post-fork checks pass, as a Go duration.
const combinedForkSoakEnv = "DEVNET_COMBINED_FORK_SOAK"

const defaultCombinedForkSoak = 2 * time.Minute

// combinedForkMinTxBlocks is how many Dijkstra blocks carrying transactions
// every node must have accepted before the soak starts.
const combinedForkMinTxBlocks = 3

// TestDijkstraLeiosCombinedFork verifies one hard-fork boundary at which the
// Dijkstra era and Leios are active together. Every node must change era at
// the scheduled epoch, accept Dijkstra blocks that carry transactions, and
// adopt Dijkstra blocks that announce and certify endorser blocks, and the
// nodes must stay on one chain through a bounded post-fork soak.
func TestDijkstraLeiosCombinedFork(t *testing.T) {
	if os.Getenv("DEVNET_LEIOS_ENABLED") != "1" {
		t.Skip("requires run-tests.sh --leios")
	}
	soak := defaultCombinedForkSoak
	if v := os.Getenv(combinedForkSoakEnv); v != "" {
		parsed, err := time.ParseDuration(v)
		require.NoErrorf(t, err, "%s must be a Go duration", combinedForkSoakEnv)
		require.Positivef(t, parsed, "%s must be positive", combinedForkSoakEnv)
		soak = parsed
	}

	cfg, err := devnet.LoadDevNetConfig()
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	require.NotNil(t, cfg.DijkstraHardForkAtEpoch,
		"Leios spec must activate Dijkstra")
	require.NotZero(t, *cfg.DijkstraHardForkAtEpoch,
		"the combined fork needs a Conway epoch before the boundary")
	forkSlot := cfg.EpochLength * *cfg.DijkstraHardForkAtEpoch

	endpoints := devnet.LoadEndpoints()
	require.GreaterOrEqual(t, len(endpoints), 2)

	ctl, err := devnet.NewNodeControl(t.Logf)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(
		context.Background(), 15*time.Minute+soak,
	)
	defer cancel()
	observers := devnet.StartObservers(
		ctx, endpoints, cfg.NetworkMagic, t.Logf,
	)
	defer observers.Stop()
	group := observers.Group()

	services := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Container != "" {
			services = append(services, endpoint.Container)
		}
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		captureCtx, captureCancel := context.WithTimeout(
			context.Background(), time.Minute,
		)
		defer captureCancel()
		ctl.CaptureFailureArtifacts(
			captureCtx, "dijkstra-leios-combined-fork",
			group.Snapshots(), services,
		)
	})

	// assess runs the era-boundary check over every node and reports the
	// first violation, so a premature or missing era change fails the run
	// instead of waiting for the deadline.
	var violation error
	assess := func(snaps []devnet.ChainSnapshot) (
		[]devnet.CombinedForkAssessment, bool,
	) {
		out := make([]devnet.CombinedForkAssessment, 0, len(snaps))
		for _, snap := range snaps {
			a, err := devnet.AssessCombinedFork(snap, forkSlot)
			if err != nil {
				violation = err
				return nil, true
			}
			out = append(out, a)
		}
		return out, false
	}

	var last []devnet.CombinedForkAssessment
	err = group.Await(
		ctx,
		"every node crosses the hard fork and accepts Dijkstra blocks "+
			"carrying transactions, announcements and certifications",
		func(snaps []devnet.ChainSnapshot) bool {
			assessments, stop := assess(snaps)
			if stop {
				return true
			}
			last = assessments
			for i, a := range assessments {
				if !snaps[i].Connected ||
					a.ConwayBlocks == 0 ||
					a.DijkstraBlocksWithBody < combinedForkMinTxBlocks ||
					a.Announcements == 0 ||
					a.Certifications == 0 {
					return false
				}
			}
			return true
		},
	)
	require.NoError(t, violation, "era change did not follow the schedule")
	require.NoError(t, err,
		"nodes did not reach Dijkstra blocks with transactions and "+
			"certified endorser blocks after the hard fork")
	for i, a := range last {
		t.Logf(
			"%s: first Dijkstra slot %d (fork slot %d), %d Dijkstra blocks "+
				"(%d with transactions), %d announcements, %d certifications",
			endpoints[i].Name, a.FirstDijkstraSlot, forkSlot,
			a.DijkstraBlocks, a.DijkstraBlocksWithBody,
			a.Announcements, a.Certifications,
		)
	}

	soakStartTip := devnet.MaxServerTipSlot(group.Snapshots())
	soakCtx, cancelSoak := context.WithTimeout(ctx, soak)
	defer cancelSoak()
	err = group.Await(
		soakCtx,
		"the soak window elapses without an era-boundary violation",
		func(snaps []devnet.ChainSnapshot) bool {
			_, stop := assess(snaps)
			return stop
		},
	)
	require.NoError(t, violation, "era boundary broke during the soak")
	require.ErrorIs(t, err, context.DeadlineExceeded,
		"soak ended before its window")
	require.False(t, errors.Is(ctx.Err(), context.DeadlineExceeded),
		"scenario deadline expired during the soak")

	agreed, err := group.AwaitAgreementAbove(
		ctx, "all nodes agree on a block produced during the soak",
		soakStartTip,
	)
	require.NoError(t, err)
	snaps := group.Snapshots()
	for _, snap := range snaps {
		require.Truef(t, snap.Connected, "%s disconnected", snap.Node)
		require.LessOrEqualf(t, snap.MaxRollbackDepth, cfg.SecurityParam,
			"%s rolled back deeper than k", snap.Node)
	}
	t.Logf(
		"soak of %s advanced the agreed chain past slot %d (header %x at slot %d)",
		soak, soakStartTip, agreed.Hash, agreed.Slot,
	)
}
