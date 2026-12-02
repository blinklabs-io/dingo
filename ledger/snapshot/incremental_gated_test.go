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

package snapshot

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// With the CIP-0163 gate on, every capture after the first, except the one
// after a rewrite of every expiration (the activation stamp and its reset) or
// a rollback, is incremental and equals the gated read of every credential,
// through a random history of UTxO
// moves, delegation moves, reward credits, accounts created with an
// expiration, witness renewals, gate epochs passing expirations, a rollback
// across the captures, and the one-time activation stamp and its reset. The
// boundary check fails the test on any difference.
func TestGatedIncrementalCaptureMatchesFullCapture(t *testing.T) {
	t.Parallel()
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			testGatedIncrementalCapture(t, seed)
		})
	}
}

func testGatedIncrementalCapture(t *testing.T, seed uint64) {
	s := newIncrementalScenario(t)
	require.NoError(t, s.mgr.SetDelegatorInactivity(true, 3))
	rng := rand.New(rand.NewPCG(seed, 7041)) //nolint:gosec // deterministic test history
	const creds = 20
	for i := range 4 {
		s.registerPool(i, 10, i)
	}
	for i := range creds {
		require.NoError(t, s.db.Metadata().ImportAccount(&models.Account{
			StakingKey: s.cred(i), AddedSlot: 20, Active: true,
			Pool:            s.pools[i%4],
			ExpirationEpoch: uint64(rng.IntN(4)) * uint64(1+rng.IntN(8)),
		}, nil))
		s.addUtxo(i, 30, 1_000_000*uint64(i+1))
	}
	ref := func(i int) models.StakeCredentialRef {
		return models.NewStakeCredentialRef(0, s.cred(i))
	}
	// rewrites counts the captures expected to read every credential: the
	// first, and the one after each rewrite of every expiration or rollback.
	rewrites := uint64(1)
	s.boundary(1, nil)
	stamped, rolledBack := false, false
	for epoch := uint64(2); epoch <= 16; epoch++ {
		slot := (epoch-1)*incrementalEpochLength + 100
		for range 1 + rng.IntN(4) {
			i := rng.IntN(creds)
			slot++
			switch rng.IntN(7) {
			case 0:
				s.addUtxo(i, slot, uint64(1+rng.IntN(5_000_000)))
			case 1:
				s.spendUtxo(i, slot)
			case 2:
				require.NoError(t, s.db.Metadata().ImportAccount(&models.Account{
					StakingKey: s.cred(i), AddedSlot: slot, Active: true,
					Pool: s.pools[rng.IntN(4)],
				}, nil))
			case 3:
				require.NoError(t, s.db.Metadata().AddAccountRewardByCredential(
					0, s.cred(i), uint64(1+rng.IntN(900_000)), slot,
					bytes.Repeat([]byte{byte(slot)}, 8), nil,
				))
			default:
				renewed := []models.StakeCredentialRef{ref(i), ref(rng.IntN(creds))}
				require.NoError(t, s.db.Metadata().RenewAccountExpirations(
					renewed, epoch+uint64(rng.IntN(4)), nil,
				))
			}
		}
		switch {
		case epoch == 7 && !stamped:
			_, err := s.db.Metadata().StampAllActiveAccountExpirations(epoch+2, nil)
			require.NoError(t, err)
			stamped = true
			rewrites++
		case epoch == 12:
			_, err := s.db.Metadata().ResetAccountExpirationActivation(nil)
			require.NoError(t, err)
			rewrites++
		case epoch == 10 && !rolledBack:
			// Roll back the captures of epochs 8 and 9.
			require.NoError(t, s.db.DeleteRewardStateAfterSlot(
				7*incrementalEpochLength, nil,
			))
			epoch = 8
			rolledBack = true
			rewrites++
		}
		s.boundary(epoch, nil)
		require.Equal(t, rewrites, s.fullReads,
			"epoch %d: only the first capture and those after a rewrite read every credential",
			epoch)
	}
}
