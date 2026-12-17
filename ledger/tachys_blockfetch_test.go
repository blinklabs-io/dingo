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

package ledger

import (
	"testing"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/database/models"
	gconsensus "github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

const tachysBlockfetchStake = uint64(1_000_000_000)

// tachysBlockfetchFixture seeds the issuer and one other pool with equal
// stake, ordering the other pool so that it holds the scheduled slot when
// otherLeads is set and the issuer holds it otherwise.
func tachysBlockfetchFixture(
	t *testing.T,
	seed byte,
	otherLeads bool,
) (*LedgerState, *testBlockResult) {
	t.Helper()
	tb := createTestBlock(t, [32]byte{seed}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.config.Consensus = nodeconsensus.NewTachysProvider()
	seedBlockPoolRegistration(t, db, tb.block)

	sample, err := gconsensus.TachysSample(tb.epochNonce, tb.block.SlotNumber())
	require.NoError(t, err)
	// Equal stakes split [0, 2^256) at its midpoint; the lower pool ID holds
	// the lower half.
	lowerHalf := sample[0] < 0x80
	var otherID lcommon.PoolKeyHash
	if otherLeads == lowerHalf {
		// Sorts before every issuer hash a test seed can produce.
		otherID[0] = 0x00
	} else {
		for i := range otherID {
			otherID[i] = 0xff
		}
	}
	issuerID := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, issuerID[:], tachysBlockfetchStake)
	seedPoolStakeSnapshot(t, db, 4, otherID[:], tachysBlockfetchStake)

	selector, err := gconsensus.NewTachysLeaderSelector(
		[]gconsensus.TachysPool{
			{ID: lcommon.PoolKeyHash(issuerID), Stake: tachysBlockfetchStake},
			{ID: otherID, Stake: tachysBlockfetchStake},
		},
		2*tachysBlockfetchStake,
	)
	require.NoError(t, err)
	issuerLeads, err := selector.IsLeader(
		tb.epochNonce,
		tb.block.SlotNumber(),
		lcommon.PoolKeyHash(issuerID),
	)
	require.NoError(t, err)
	require.Equal(t, !otherLeads, issuerLeads, "fixture schedule")
	return ls, tb
}

// The blockfetch re-check must apply the Tachys schedule when the Tachys
// provider is selected, not the Praos VRF threshold.
func TestVerifyBlockHeaderStateWithCacheTachysSchedule(t *testing.T) {
	t.Parallel()

	t.Run("rejects an unscheduled staked pool", func(t *testing.T) {
		t.Parallel()
		ls, tb := tachysBlockfetchFixture(t, 91, true)
		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
		)
		require.ErrorContains(t, err, "not the scheduled Tachys leader")
	})

	t.Run("accepts the scheduled leader", func(t *testing.T) {
		t.Parallel()
		ls, tb := tachysBlockfetchFixture(t, 91, false)
		require.NoError(t, ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
		))
	})

	t.Run("defers without an epoch nonce", func(t *testing.T) {
		t.Parallel()
		ls, tb := tachysBlockfetchFixture(t, 91, false)
		cache := ls.epochCacheSnapshot()
		noNonce := make([]models.Epoch, len(cache))
		copy(noNonce, cache)
		for i := range noNonce {
			noNonce[i].Nonce = nil
		}
		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, noNonce, false,
		)
		require.Error(t, err)
		require.True(t, IsHeaderVerificationDeferred(err), err)
	})

	t.Run("defers without the epoch in the cache", func(t *testing.T) {
		t.Parallel()
		ls, tb := tachysBlockfetchFixture(t, 91, true)
		var withoutEpoch []models.Epoch
		for _, epoch := range ls.epochCacheSnapshot() {
			if epoch.EpochId != 5 {
				withoutEpoch = append(withoutEpoch, epoch)
			}
		}
		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, withoutEpoch, false,
		)
		require.Error(t, err)
		require.True(t, IsHeaderVerificationDeferred(err), err)
	})

	t.Run("ValidatePraosHeader stays Praos", func(t *testing.T) {
		t.Parallel()
		// The issuer is not the scheduled Tachys leader, but the Praos entry
		// point authorizes by the VRF threshold whatever provider is selected.
		ls, tb := tachysBlockfetchFixture(t, 91, true)
		require.NoError(t, ls.ValidatePraosHeader(
			t.Context(), tb.block, false, false,
		))
	})

	t.Run("praos selection accepts an eligible issuer", func(t *testing.T) {
		t.Parallel()
		// Default Praos selection authorizes by the VRF threshold, and no
		// epoch-nonce lookup applies.
		tb := createTestBlock(t, [32]byte{92}, 0, tamperNone)
		ls, db := newEligibilityTestLedger(t, tb.epochNonce)
		seedBlockPoolRegistration(t, db, tb.block)
		issuerID := tb.block.IssuerVkey().Hash()
		seedPoolStakeSnapshot(t, db, 4, issuerID[:], tachysBlockfetchStake)
		require.NoError(t, ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
		))
	})

	t.Run("praos selection rejects below the VRF threshold", func(t *testing.T) {
		t.Parallel()
		// The issuer is registered and staked, but holds a share of about
		// 1e-12 of the active stake, so its VRF threshold is effectively zero
		// and no leader value can satisfy it.
		tb := createTestBlock(t, [32]byte{92}, 0, tamperNone)
		ls, db := newEligibilityTestLedger(t, tb.epochNonce)
		seedBlockPoolRegistration(t, db, tb.block)
		issuerID := tb.block.IssuerVkey().Hash()
		var otherID lcommon.PoolKeyHash
		otherID[0] = 0x01
		seedPoolStakeSnapshot(t, db, 4, issuerID[:], 1_000)
		seedPoolStakeSnapshot(t, db, 4, otherID[:], 1_000_000_000_000_000)
		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
		)
		require.ErrorContains(
			t, err, "does not satisfy leader eligibility",
		)
		require.False(t, IsHeaderVerificationDeferred(err), err)
	})
}
