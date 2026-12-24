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
	"context"
	"fmt"
	"math/big"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

// everyCredential hides the stake capture of the LedgerDB it wraps, so the
// manager reads every credential.
type everyCredential struct{ ledgerdb.LedgerDB }

// BenchmarkBoundaryCapture times one epoch-boundary capture, SNAP read and
// persist, over a store of credentials of which a fixed number, and 1%, change
// each epoch. The incremental capture's cost follows the changes; the full
// read's follows the credentials. With the CIP-0163 gate on ("gated") the
// i-th account first expires at epoch i%40, and each epoch renews the cohort
// that expires, so the gate passes most accounts however long the run is.
func BenchmarkBoundaryCapture(b *testing.B) {
	for _, credentials := range []int{10_000, 100_000} {
		for _, gated := range []bool{false, true} {
			for _, mode := range []string{"incremental", "full"} {
				name := fmt.Sprintf("%s/credentials=%d", mode, credentials)
				if gated {
					name = "gated-" + name
				}
				b.Run(name, func(b *testing.B) {
					benchmarkBoundaryCapture(b, credentials, mode == "full", gated)
				})
			}
		}
	}
}

func benchmarkBoundaryCapture(b *testing.B, credentials int, full, gated bool) {
	// Not t.Parallel: a benchmark measures wall time and runs alone.
	db := setupTestDB(b)
	ctx := context.Background()
	mgr := NewManager(dbadapter.New(db), event.NewEventBus(nil, nil), nil)
	if full {
		mgr.db = everyCredential{mgr.db}
	}
	if gated {
		require.NoError(b, mgr.SetDelegatorInactivity(true, 20))
	}
	pools := make([][]byte, 20)
	txn := db.Transaction(ctx, true)
	for i := range pools {
		pools[i] = bytes.Repeat([]byte{0x70 + byte(i)}, 28)
		reg := &models.PoolRegistration{
			PoolKeyHash: pools[i], AddedSlot: 10, Pledge: 1, Cost: 340000000,
			Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
			VrfKeyHash:    make([]byte, 32),
			RewardAccount: bytes.Repeat([]byte{0xee}, 28),
		}
		pool := &models.Pool{
			PoolKeyHash: pools[i], VrfKeyHash: make([]byte, 32), Pledge: 1,
			Cost: 340000000, Margin: reg.Margin, RewardAccount: reg.RewardAccount,
		}
		require.NoError(b, db.ImportPool(ctx, txn, pool, reg))
	}
	key := func(i int) []byte {
		out := make([]byte, 28)
		out[0], out[1], out[2], out[3] = byte(i), byte(i>>8), byte(i>>16), 0xaa
		return out
	}
	txID := func(i int, slot uint64) []byte {
		out := make([]byte, 32)
		out[0], out[1], out[2] = byte(i), byte(i>>8), byte(i>>16)
		out[3], out[4], out[5] = byte(slot), byte(slot>>8), byte(slot>>16)
		return out
	}
	for i := range credentials {
		account := &models.Account{
			StakingKey: key(i), Pool: pools[i%len(pools)], AddedSlot: 20, Active: true,
		}
		if gated {
			account.ExpirationEpoch = uint64(i % 40)
		}
		require.NoError(b, db.CreateAccount(ctx, txn, account))
		require.NoError(b, db.CreateUtxo(ctx, txn, &models.Utxo{
			TxId: txID(i, 30), StakingKey: key(i), Amount: 2_000_000, AddedSlot: 30,
		}))
	}
	require.NoError(b, txn.Commit())
	nextEpoch := uint64(1)
	capture := func() {
		epoch := nextEpoch
		nextEpoch++
		require.NoError(b, db.SetEpoch(
			epoch*1000, epoch, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 1000, nil,
		))
		slot := epoch * 1000
		evt := event.EpochTransitionEvent{
			PreviousEpoch: epoch - 1, NewEpoch: epoch, BoundarySlot: slot,
			EpochNonce: []byte{0x01}, ProtocolVersion: 9, SnapshotSlot: slot - 1,
		}
		txn := db.Transaction(ctx, true)
		require.NoError(b, mgr.ComputeEpochBoundarySnapshot(ctx, txn, evt))
		require.NoError(b, mgr.CaptureEpochBoundarySnapshot(ctx, txn, evt))
		require.NoError(b, txn.Commit())
	}
	require.NoError(b, db.SetEpoch(0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 1000, nil))
	capture()
	// The cost follows the credentials that changed, so the changes are held
	// at a fixed count as well as at 1% of the credentials.
	for _, changed := range slices.Compact([]int{100, credentials / 100}) {
		b.Run(fmt.Sprintf("changed=%d", changed), func(b *testing.B) {
			for n := range b.N {
				b.StopTimer()
				slot := 100 + nextEpoch
				txn := db.Transaction(ctx, true)
				for j := range changed {
					i := (n*changed + j) % credentials
					require.NoError(b, db.CreateUtxo(ctx, txn, &models.Utxo{
						TxId: txID(i, slot), StakingKey: key(i), Amount: 1_000_000,
						AddedSlot: slot,
					}))
				}
				if gated {
					// The accounts of one cohort expire each epoch and renew,
					// so the gate keeps passing most accounts however long
					// the run is.
					var renewed []models.StakeCredentialRef
					for i := int(nextEpoch % 40); i < credentials; i += 40 {
						renewed = append(renewed, models.NewStakeCredentialRef(0, key(i)))
					}
					require.NoError(b, db.RenewAccountExpirations(
						ctx, renewed, nextEpoch+40, txn,
					))
				}
				require.NoError(b, txn.Commit())
				b.StartTimer()
				capture()
			}
		})
	}
}
