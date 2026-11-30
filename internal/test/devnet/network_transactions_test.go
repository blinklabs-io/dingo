//go:build linux && devnet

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

package devnet

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

func TestLedgerSnapshotRecordingPreservesExactStake(t *testing.T) {
	t.Parallel()
	pool := lcommon.PoolId{1}
	vrf := lcommon.Blake2b256{2}
	snapshot := &nodeparity.Snapshot{
		ProtocolParams: &cardano.PParams{},
		StakeDistribution: map[lcommon.PoolId]nodeparity.StakeDistributionEntry{
			pool: {StakeFraction: big.NewRat(1, 3), VrfHash: vrf},
		},
		UTxOEntries: map[string]string{"full-hash#0": "exact output"},
	}
	wire, err := recordLedgerSnapshot(snapshot)
	require.NoError(t, err)
	var raw bytes.Buffer
	journal := experiment.NewJournal(&raw)
	require.NoError(
		t,
		journal.Append("reference", 1, "ledger.snapshot", time.Now(), wire),
	)
	require.NoError(t, journal.Finish(nil))
	var records int
	require.NoError(
		t,
		experiment.ReadJournal(&raw, func(row experiment.Record) error {
			if row.Kind != "ledger.snapshot" {
				return nil
			}
			var got recordedLedgerSnapshot
			if err := json.Unmarshal(row.Data, &got); err != nil {
				return err
			}
			require.Equal(
				t,
				recordedStake{Fraction: "1/3", VRFHash: vrf.String()},
				got.StakeDistribution[pool.String()],
			)
			require.Equal(t, snapshot.UTxOEntries, got.UTxOEntries)
			records++
			return nil
		}),
	)
	require.Equal(t, 1, records)
}

func TestQueuedTransactionsAreNotNodeAnnouncements(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	tracker := trialTransactions{
		plan: NetworkExperiment{
			Peer: &experiment.PeerPlan{
				Process: experiment.ProcessSpec{Name: "mock", Generation: 1},
				Roles:   []experiment.PeerRole{{ID: "txpeer", Target: "node"}},
			},
		},
	}
	for i := 1; i <= 2; i++ {
		header := experiment.HeaderFact{
			Hash:   hash(i),
			Parent: hash(i - 1),
			Slot:   uint64(i),
			Number: uint64(i),
		}
		require.NoError(t, tracker.state.Header("node", header))
		var txs []experiment.BodyTransaction
		if i == 1 {
			txs = []experiment.BodyTransaction{
				{Hash: hash(100), DeclaredValid: true},
			}
		}
		require.NoError(t, tracker.state.Body("node", header.Hash, txs))
	}
	record := func(kind string, sequence uint64) experiment.PeerRecord {
		var row experiment.PeerRecord
		raw := fmt.Sprintf(
			`{"kind":%q,"sequence":%d,"session":1,"role":"txpeer","at":"2026-11-29T00:00:00Z","count":1,"transaction_refs":[{"era":6,"hash":%q}]}`,
			kind,
			sequence,
			hash(100),
		)
		require.NoError(t, json.Unmarshal([]byte(raw), &row))
		return row
	}
	require.NoError(t, tracker.peer(record("txs_offered", 1), nil))
	rows, err := tracker.state.Outcomes("node", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Empty(t, rows, "queued work has not yet been announced to the node")
	require.NoError(t, tracker.peer(record("tx_ids_requested", 2), nil))
	require.NoError(t, tracker.peer(record("txs_requested", 3), nil))
	rows, err = tracker.state.Outcomes("node", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "confirmed", rows[0].State)
	require.EqualValues(t, 1, rows[0].Pulls)
	require.Len(t, rows[0].Offers, 1)
	require.Equal(t, "publication:2", rows[0].Offers[0].RecordID)
	require.EqualValues(t, 6, *rows[0].Offers[0].Era)
}

func TestValidWorkloadCannotPassWithOnlyServingOrCollateralInclusion(
	t *testing.T,
) {
	t.Parallel()
	want := OutcomeExpectation{Confirmed: 1, ConfirmedValid: 1}
	require.Error(
		t,
		verifyExpectedOutcomes(
			[]experiment.TransactionOutcome{{State: "outstanding"}},
			want,
		),
	)
	require.Error(
		t,
		verifyExpectedOutcomes(
			[]experiment.TransactionOutcome{{State: "rejected"}},
			want,
		),
	)
	require.Error(
		t,
		verifyExpectedOutcomes(
			[]experiment.TransactionOutcome{
				{
					State: "confirmed",
					Inclusions: []experiment.InclusionFact{
						{Stable: true, Applied: true, DeclaredValid: false},
					},
				},
			},
			want,
		),
	)
	require.NoError(
		t,
		verifyExpectedOutcomes(
			[]experiment.TransactionOutcome{
				{
					State: "confirmed",
					Inclusions: []experiment.InclusionFact{
						{Stable: true, Applied: true, DeclaredValid: true},
					},
				},
			},
			want,
		),
	)
}
