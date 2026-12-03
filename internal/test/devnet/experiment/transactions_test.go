//go:build linux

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

package experiment

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTransactionOutcomesRetainOrphansAndReinclusion(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	var a TransactionAccounting
	root := HeaderFact{Hash: hash(1), Parent: hash(100), Slot: 10, Number: 1}
	loser := HeaderFact{Hash: hash(2), Parent: root.Hash, Slot: 20, Number: 2}
	winner := HeaderFact{Hash: hash(3), Parent: root.Hash, Slot: 20, Number: 2}
	reincluded := HeaderFact{
		Hash:   hash(4),
		Parent: winner.Hash,
		Slot:   30,
		Number: 3,
	}
	tip := HeaderFact{
		Hash:   hash(5),
		Parent: reincluded.Hash,
		Slot:   40,
		Number: 4,
	}
	x, rejected, pending := hash(201), hash(202), hash(203)
	era := uint16(6)
	for i, id := range []string{x, rejected, pending, x} {
		require.NoError(
			t,
			a.Offer(
				"node",
				OfferIdentity{
					Source:   "peer",
					RecordID: fmt.Sprint(i),
					Hash:     id,
					Era:      &era,
					At:       time.Now(),
				},
			),
		)
	}
	era = 7
	appendBlock := func(h HeaderFact, txs []BodyTransaction) {
		require.NoError(t, a.Header("node", h))
		require.NoError(t, a.Body("node", h.Hash, txs))
	}
	appendBlock(root, nil)
	appendBlock(loser, []BodyTransaction{{Hash: x, DeclaredValid: true}})
	require.NoError(t, a.Pull("node", x))
	require.NoError(t, a.Pull("node", x))
	require.NoError(t, a.Rewind("node", root.Hash, root.Slot))
	appendBlock(winner, nil)
	appendBlock(reincluded, []BodyTransaction{{Hash: x, DeclaredValid: false}})
	appendBlock(tip, nil)
	require.NoError(
		t,
		a.Admission(
			"node",
			AdmissionFact{
				Source:     "native",
				Submission: 1,
				Hash:       rejected,
				Outcome:    "invalid",
			},
		),
	)
	require.NoError(
		t,
		a.Admission(
			"node",
			AdmissionFact{
				Source:     "native",
				Submission: 2,
				Hash:       pending,
				Outcome:    "cancelled",
			},
		),
	)
	rows, err := a.Outcomes("node", reincluded.Hash, tip.Hash, 1)
	require.NoError(t, err)
	require.Len(
		t,
		rows,
		3,
		"repeated wire offers cannot inflate distinct ledger transaction outcomes",
	)
	byHash := map[string]TransactionOutcome{}
	for _, r := range rows {
		byHash[r.Hash] = r
	}
	require.Equal(t, "confirmed", byHash[x].State)
	require.EqualValues(t, 2, byHash[x].Pulls)
	require.Len(t, byHash[x].Offers, 2)
	require.EqualValues(
		t,
		6,
		*byHash[x].Offers[0].Era,
		"caller mutation cannot change captured wire identity",
	)
	require.Len(t, byHash[x].Inclusions, 2)
	stable, orphan := 0, 0
	for _, i := range byHash[x].Inclusions {
		if i.Stable {
			stable++
			require.False(
				t,
				i.DeclaredValid,
				"collateral-only inclusion is not a successful transaction",
			)
		}
		if !i.Canonical {
			orphan++
			require.False(t, i.Stable)
			require.False(t, i.Applied)
		}
	}
	require.Equal(t, 1, stable)
	require.Equal(t, 1, orphan)
	require.Equal(t, "rejected", byHash[rejected].State)
	require.Equal(
		t,
		"outstanding",
		byHash[pending].State,
		"cancellation is not a semantic ledger rejection",
	)
	*byHash[x].Offers[0].Era = 99
	rows, err = a.Outcomes("node", reincluded.Hash, tip.Hash, 1)
	require.NoError(t, err)
	require.EqualValues(t, 6, *rows[0].Offers[0].Era)
	_, err = a.Outcomes("node", reincluded.Hash, winner.Hash, 1)
	require.ErrorContains(
		t,
		err,
		"applied ledger",
		"header progress alone cannot establish ledger confirmation depth",
	)
}

func TestTransactionAccountingRejectsMissingAncestryAndBodies(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	var a TransactionAccounting
	root := HeaderFact{Hash: hash(1), Parent: hash(100), Slot: 10, Number: 1}
	tip := HeaderFact{Hash: hash(2), Parent: root.Hash, Slot: 20, Number: 2}
	require.NoError(t, a.Header("node", root))
	require.NoError(t, a.Header("node", tip))
	require.Error(
		t,
		a.Rewind("node", root.Hash, 999),
		"matching hash with a different slot is not the full point",
	)
	require.Error(
		t,
		a.Header(
			"node",
			HeaderFact{Hash: hash(3), Parent: root.Hash, Slot: 30, Number: 3},
		),
		"a fork without its rollback/intersection is missing evidence",
	)
	_, err := a.Outcomes("node", root.Hash, tip.Hash, 1)
	require.ErrorContains(t, err, "missing body")
	require.NoError(t, a.Body("node", root.Hash, nil))
	require.NoError(t, a.Body("node", tip.Hash, nil))
	require.NoError(
		t,
		a.Admission(
			"node",
			AdmissionFact{Source: "native", Submission: 1, Outcome: "invalid"},
		),
	)
	require.Len(
		t,
		a.Unattributed("node"),
		1,
		"a missing decoded ID must not be invented from an offer",
	)
	require.Error(
		t,
		a.Admission(
			"node",
			AdmissionFact{Source: "native", Submission: 1, Outcome: "invalid"},
		),
	)
	require.Error(
		t,
		a.Admission(
			"node",
			AdmissionFact{
				Source:     "native",
				Submission: 2,
				Outcome:    "unclassified",
			},
		),
	)
}

func TestOfferedCohortTracksRelayAdoptionWithoutInventingDirectTraffic(
	t *testing.T,
) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	var accounting TransactionAccounting
	offer := OfferIdentity{
		Source:   "generator",
		RecordID: "reply:1",
		Hash:     hash(100),
		At:       time.Now(),
	}
	require.NoError(t, accounting.Offer("ingress", offer))
	for i := 1; i <= 2; i++ {
		header := HeaderFact{
			Hash:   hash(i),
			Parent: hash(i - 1),
			Slot:   uint64(i),
			Number: uint64(i),
		}
		require.NoError(t, accounting.Header("relay", header))
		var txs []BodyTransaction
		if i == 1 {
			txs = []BodyTransaction{{Hash: hash(100), DeclaredValid: true}}
		}
		require.NoError(t, accounting.Body("relay", header.Hash, txs))
	}
	rows, err := accounting.Outcomes("relay", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "confirmed", rows[0].State)
	require.Equal(
		t,
		[]CohortOffer{{Target: "ingress", Offer: offer}},
		rows[0].Cohort,
	)
	require.Empty(
		t,
		rows[0].Offers,
		"relay propagation is not a direct source announcement",
	)
	require.Zero(
		t,
		rows[0].Pulls,
		"no direct body pull was observed at the relay",
	)
}

func TestCandidateOfferPreservesExactTargetsWithoutInventingNodeIngress(
	t *testing.T,
) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	offer := OfferIdentity{
		Source: "generator/1/worker", RecordID: "frame:1", Hash: hash(100),
		At: time.Now(),
	}
	var accounting TransactionAccounting
	require.NoError(
		t,
		accounting.CandidateOffer([]string{"node-0", "node-1"}, offer),
	)
	for i := 1; i <= 2; i++ {
		header := HeaderFact{
			Hash: hash(i), Parent: hash(i - 1), Slot: uint64(i), Number: uint64(i),
		}
		require.NoError(t, accounting.Header("observer", header))
		var body []BodyTransaction
		if i == 1 {
			body = []BodyTransaction{{Hash: hash(100), DeclaredValid: true}}
		}
		require.NoError(t, accounting.Body("observer", header.Hash, body))
	}
	rows, err := accounting.Outcomes("observer", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Equal(
		t,
		[]CohortOffer{{Candidates: []string{"node-0", "node-1"}, Offer: offer}},
		rows[0].Cohort,
	)
	require.Empty(t, rows[0].Offers)
	require.Zero(t, rows[0].Pulls)
	require.ErrorContains(
		t,
		accounting.CandidateOffer([]string{"node-0", "node-0"}, offer),
		"duplicate",
	)
}

func TestCorpusTargetCannotPassAtAnEarlierOrOrphanedPoint(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	var a TransactionAccounting
	first := HeaderFact{Hash: hash(1), Parent: hash(0), Slot: 1, Number: 1}
	last := HeaderFact{Hash: hash(2), Parent: first.Hash, Slot: 2, Number: 2}
	require.NoError(t, a.Header("node", first))
	require.Error(t, a.VerifyRequiredPoint("node", last, first.Hash))
	require.NoError(t, a.Header("node", last))
	require.Error(
		t,
		a.VerifyRequiredPoint("node", last, first.Hash),
		"a header is not proof of application",
	)
	require.NoError(t, a.VerifyRequiredPoint("node", last, last.Hash))
	require.NoError(t, a.Rewind("node", first.Hash, first.Slot))
	require.Error(
		t,
		a.VerifyRequiredPoint("node", last, last.Hash),
		"a losing branch cannot satisfy the declared final point",
	)
}
