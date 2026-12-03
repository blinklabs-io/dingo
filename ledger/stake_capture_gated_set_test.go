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
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// With the CIP-0163 gate on, the set's captures after the first are
// incremental and store what the gated read of every credential stores,
// through a random history of UTxO moves, delegation moves, accounts with an
// expiration, witness renewals, gate epochs passing expirations, the
// one-time activation stamp and a rollback across the captures. The set
// audits its derived rows on every write.
func TestSetGatedStakeCaptureEqualsTheFullRead(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		for _, seed := range []uint64{1, 2} {
			t.Run(fmt.Sprintf("deferred=%t/seed=%d", deferred, seed), func(t *testing.T) {
				t.Parallel()
				testSetGatedStakeCapture(t, deferred, seed)
			})
		}
	}
}

func testSetGatedStakeCapture(t *testing.T, deferred bool, seed uint64) {
	const window = 3
	h := newStakeCaptureHarness(t, deferred)
	require.NoError(t, h.mgr.SetDelegatorInactivity(true, window))
	require.NoError(t, h.full.SetDelegatorInactivity(true, window))
	h.ls.config.DelegatorInactivityEnabled = true
	h.ls.config.DelegatorInactivity = window
	rng := rand.New(rand.NewPCG(seed, 7041)) //nolint:gosec // deterministic test history
	ctx := context.Background()
	const creds = 12
	names := make([]string, creds)
	for i := range names {
		names[i] = fmt.Sprintf("g%d", i)
		h.keys[names[i]] = bytes.Repeat([]byte{byte(0x80 + i)}, 28)
	}
	pools := [][]byte{h.poolA, h.poolB}
	accounts := map[string]models.Account{}
	for i, name := range names {
		a := h.account(name, pools[i%2], 0, true)
		a.ExpirationEpoch = uint64(rng.IntN(3)) * uint64(1+rng.IntN(6))
		require.NoError(t, seedCreateAccount(t, h.db, ctx, nil, &a))
		accounts[name] = a
	}
	seed0 := stakeCapturePoint(5)
	var outputs []UtxoEvent
	for i, name := range names {
		outputs = append(outputs, h.output(seed0, name, name, 1_000_000*uint64(i+1)))
	}
	require.NoError(t, h.ls.config.UtxoSet.ApplyUtxoChanges(nil, outputs))
	ref := func(name string) models.StakeCredentialRef {
		return models.NewStakeCredentialRef(0, h.keys[name])
	}
	// resync takes the expiration and pool the store holds back into the
	// model, after a write the model did not make: the activation stamp, a
	// rollback and the boundary's staged changes. Later whole-account writes
	// start from the model, so a stale one would undo them.
	resync := func() {
		t.Helper()
		for _, name := range names {
			stored, err := h.ls.ledgerDB().GetAccountByCredential(
				ctx, 0, h.keys[name], true, nil,
			)
			require.NoError(t, err)
			require.NotNil(t, stored, name)
			a := accounts[name]
			a.ExpirationEpoch, a.Pool = stored.ExpirationEpoch, stored.Pool
			accounts[name] = a
		}
	}

	// capture runs the boundary; a deferred one reads the mark after the
	// boundary commits exactly when its capture has no base.
	capture := func(epoch uint64, full bool, beforeSnap func(*database.Txn)) {
		t.Helper()
		if !deferred {
			h.boundary(epoch, beforeSnap, nil)
			return
		}
		require.Equal(t, full, h.deferredBoundary(epoch, beforeSnap, nil),
			"epoch %d: the mark was read after the boundary commits", epoch)
	}
	capture(1, true, nil)
	fullReads := uint64(1)
	require.Equal(t, fullReads, uint64(h.spy.full))
	for epoch := uint64(2); epoch <= 10; epoch++ {
		base := (epoch-1)*stakeCaptureEpochSlots + 10
		for step := range uint64(1 + rng.IntN(3)) {
			slot := base + step*10
			name := names[rng.IntN(creds)]
			switch rng.IntN(4) {
			case 0:
				h.block(slot, nil, func(p ocommon.Point) []UtxoEvent {
					return []UtxoEvent{h.output(p, name+fmt.Sprint(slot), name,
						uint64(1+rng.IntN(3_000_000)))}
				})
			case 1:
				a := accounts[name]
				a.Pool = pools[rng.IntN(2)]
				h.block(slot, []models.Account{a}, nil)
				accounts[name] = a
			default:
				renewed := []models.StakeCredentialRef{
					ref(name), ref(names[rng.IntN(creds)]),
				}
				expiryRollbackBlock(t, h.ls, h.db, slot, func(txn *database.Txn) error {
					h.ls.stageAccountExpirations(txn, renewed, epoch+window, slot)
					return nil
				})
				for _, r := range renewed {
					for n, a := range accounts {
						if bytes.Equal(h.keys[n], r.Key) {
							a.ExpirationEpoch = epoch + window
							accounts[n] = a
						}
					}
				}
			}
		}
		switch epoch {
		case 4:
			expiryRollbackActivate(t, h.ls, h.db, base+50, epoch)
			resync()
		case 7:
			// Undo this epoch's later steps; the first stays as the block
			// rolled back to.
			runRollbackRecompute(t, h.ls, h.db, base)
			fullReads++
			resync()
		}
		// The boundary transaction stages, ahead of the SNAP read, a renewal
		// of an expired account, an expiration that has passed, and a move of
		// an expired account to the other pool.
		renewed, lapsed, moved := names[rng.IntN(creds)], names[rng.IntN(creds)],
			names[rng.IntN(creds)]
		slot := epoch*stakeCaptureEpochSlots - 1
		other := pools[0]
		if bytes.Equal(accounts[moved].Pool, pools[0]) {
			other = pools[1]
		}
		capture(epoch, epoch == 7, func(txn *database.Txn) {
			var changes []AccountChange
			for _, c := range []struct {
				name string
				exp  uint64
				pool []byte
			}{
				{renewed, epoch + window, accounts[renewed].Pool},
				{lapsed, 1, accounts[lapsed].Pool},
				{moved, 1, other},
			} {
				a := accounts[c.name]
				a.ExpirationEpoch, a.Pool = c.exp, c.pool
				changes = append(changes, AccountChange{Slot: slot, Account: a})
			}
			h.ls.stageLedgerChanges(txn, LedgerChanges{Accounts: changes})
		})
		require.Equal(t, fullReads, uint64(h.spy.full),
			"epoch %d: only the first capture and the one after a rollback read every credential",
			epoch)
		resync()
	}
}
