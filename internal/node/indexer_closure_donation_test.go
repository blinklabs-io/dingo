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

package node

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/leiosclosurefixture"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// donatingClosure is the closure scenario with one transaction that spends
// the seeded output and donates donation to the treasury.
func donatingClosure(
	t *testing.T,
	donation uint64,
) *leiosclosurefixture.Scenario {
	t.Helper()
	seed := bytes.Repeat([]byte{0x71}, 32)
	address := append([]byte{0x60}, bytes.Repeat([]byte{0x11}, 28)...)
	body, err := cbor.Encode(map[uint]any{
		0:  cbor.Tag{Number: 258, Content: []any{[]any{seed, uint64(0)}}},
		1:  []any{map[uint]any{0: address, 1: uint64(4_000_000)}},
		2:  uint64(200_000),
		22: donation,
	})
	require.NoError(t, err)
	raw, err := cbor.Encode(
		[]any{cbor.RawMessage(body), map[uint]any{}, nil, true},
	)
	require.NoError(t, err)
	scenario, err := leiosclosurefixture.NewWithTransactions(
		[]cbor.RawMessage{raw},
	)
	require.NoError(t, err)
	scenario.SeedTxID = seed
	return scenario
}

func networkDonations(
	t *testing.T,
	db *database.Database,
) []models.NetworkDonation {
	t.Helper()
	var donations []models.NetworkDonation
	require.NoError(t, db.Transaction(context.Background(), false).Do(
		func(txn *database.Txn) error {
			var err error
			donations, err = db.Metadata().ListNetworkDonations(txn.Metadata())
			return err
		}))
	return donations
}

// The ledger records a closure's donation at the certifying block, in the
// epoch it applies the closure in: the certifying block's own epoch mid-epoch,
// and the ending epoch when the certifying block opens a new one.
func TestIndexBlocksRecordsCertifiedClosureDonation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		boundary bool
		epoch    uint64
	}{
		{"mid_epoch", false, 0},
		{"boundary", true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scenario := donatingClosure(t, 800_000)
			bf, idx, _ := closureTestBackfill(t, scenario, tc.boundary)
			blocks := []models.Block{
				leiosclosurefixture.Model(scenario.Announcing),
				leiosclosurefixture.Model(scenario.Certifying),
			}
			require.NoError(t, idx.Transaction(context.Background(), true).Do(
				func(txn *database.Txn) error {
					return indexPrepared(context.Background(), bf, txn, blocks)
				}))
			require.Equal(t, []models.NetworkDonation{{
				Slot:   leiosclosurefixture.CertifyingSlot,
				Epoch:  tc.epoch,
				Amount: 800_000,
			}}, networkDonations(t, idx))
		})
	}
}

// Before the writer derives the boundary an epoch-opening certifying block
// opens, the closure's donation is already recorded in the ending epoch, so
// that boundary credits it to the treasury.
func TestRecordBoundaryDonationsRecordsTheClosureBeforeIndexing(t *testing.T) {
	t.Parallel()
	scenario := donatingClosure(t, 800_000)
	bf, idx, _ := closureTestBackfill(t, scenario, true)
	require.NoError(t, idx.Transaction(context.Background(), true).Do(
		func(txn *database.Txn) error {
			return bf.RecordBoundaryDonations(
				context.Background(), txn,
				leiosclosurefixture.Model(scenario.Certifying), 0,
			)
		}))
	require.Equal(t, []models.NetworkDonation{{
		Slot:   leiosclosurefixture.CertifyingSlot,
		Epoch:  0,
		Amount: 800_000,
	}}, networkDonations(t, idx))

	// A block that certifies nothing records nothing.
	other := donatingClosure(t, 800_000)
	bf2, idx2, _ := closureTestBackfill(t, other, true)
	require.NoError(t, idx2.Transaction(context.Background(), true).Do(
		func(txn *database.Txn) error {
			return bf2.RecordBoundaryDonations(
				context.Background(), txn,
				leiosclosurefixture.Model(other.Announcing), 0,
			)
		}))
	require.Empty(t, networkDonations(t, idx2))
}
