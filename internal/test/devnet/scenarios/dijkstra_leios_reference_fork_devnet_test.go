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
	"os"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

// TestDijkstraLeiosCombinedForkReference verifies the combined Dijkstra and
// Leios hard fork against cardano-node 11.3.0. The reference node forges
// nothing; it follows the Dingo producers, so the blocks it serves are the
// Dingo-forged blocks it validated. It must report the Dijkstra era from the
// scheduled epoch, hold the same chain as Dingo, and have accepted
// Dingo-forged Dijkstra blocks that certify endorser blocks.
func TestDijkstraLeiosCombinedForkReference(t *testing.T) {
	reference, ok := devnet.LoadLeiosReferenceEndpoint()
	if os.Getenv("DEVNET_LEIOS_ENABLED") != "1" || !ok {
		t.Skip("requires run-tests.sh --leios --conformance")
	}

	cfg, err := devnet.LoadDevNetConfig()
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	require.NotNil(t, cfg.DijkstraHardForkAtEpoch,
		"Leios spec must activate Dijkstra")
	require.NotZero(t, *cfg.DijkstraHardForkAtEpoch,
		"the combined fork needs a Conway epoch before the boundary")
	forkEpoch := *cfg.DijkstraHardForkAtEpoch
	forkSlot := cfg.EpochLength * forkEpoch

	endpoints := append(devnet.LoadEndpoints(), reference)
	referenceIndex := len(endpoints) - 1

	ctl, err := devnet.NewNodeControl(t.Logf)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	observers := devnet.StartObservers(
		ctx, endpoints, cfg.NetworkMagic, t.Logf,
	)
	defer observers.Stop()
	group := observers.Group()

	services := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		services = append(services, endpoint.Container)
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
			captureCtx, "dijkstra-leios-reference-fork",
			group.Snapshots(), services,
		)
	})

	var violation error
	var last []devnet.CombinedForkAssessment
	err = group.Await(
		ctx,
		"every node, the reference node included, crosses the hard fork and "+
			"holds Dijkstra blocks with transactions, announcements and "+
			"certifications",
		func(snaps []devnet.ChainSnapshot) bool {
			assessments := make([]devnet.CombinedForkAssessment, 0, len(snaps))
			for _, snap := range snaps {
				a, err := devnet.AssessCombinedFork(snap, forkSlot)
				if err != nil {
					violation = err
					return true
				}
				assessments = append(assessments, a)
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
			_, agreed := devnet.AgreedCertifyingHeader(
				snaps[referenceIndex], snaps[:referenceIndex],
			)
			return agreed
		},
	)
	require.NoError(t, violation, "era change did not follow the schedule")
	require.NoError(t, err,
		"the reference node did not accept the Dingo-forged Dijkstra "+
			"blocks that certify endorser blocks")
	for i, a := range last {
		t.Logf(
			"%s: first Dijkstra slot %d (fork slot %d), %d Dijkstra blocks "+
				"(%d with transactions), %d announcements, %d certifications",
			endpoints[i].Name, a.FirstDijkstraSlot, forkSlot,
			a.DijkstraBlocks, a.DijkstraBlocksWithBody,
			a.Announcements, a.Certifications,
		)
	}

	snaps := group.Snapshots()
	certified, ok := devnet.AgreedCertifyingHeader(
		snaps[referenceIndex], snaps[:referenceIndex],
	)
	require.True(t, ok)
	t.Logf(
		"reference and every Dingo node hold the certifying block %x at slot %d",
		certified.Hash, certified.Slot,
	)

	era, epoch, err := devnet.CurrentEraByNtc(
		devnet.LeiosReferenceNtcAddr(), cfg.NetworkMagic,
	)
	require.NoError(t, err)
	require.Equal(t, int(ledger.EraIdDijkstra), era,
		"reference node reports the wrong era")
	require.GreaterOrEqual(t, uint64(epoch), forkEpoch,
		"reference node reports an epoch before the fork")
	t.Logf("reference node reports era %d at epoch %d", era, epoch)

	baseline := devnet.MaxServerTipSlot(group.Snapshots())
	agreed, err := group.AwaitAgreementAbove(
		ctx, "Dingo and the reference node agree on a block forged after the fork checks",
		baseline,
	)
	require.NoError(t, err)
	for _, snap := range group.Snapshots() {
		require.Truef(t, snap.Connected, "%s disconnected", snap.Node)
		require.LessOrEqualf(t, snap.MaxRollbackDepth, cfg.SecurityParam,
			"%s rolled back deeper than k", snap.Node)
	}
	t.Logf(
		"all nodes agree on header %x at slot %d",
		agreed.Hash, agreed.Slot,
	)
}
