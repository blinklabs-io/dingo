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
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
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

func TestClassifyActualGeneratorOutcomesUsesExactAnnouncedCohort(
	t *testing.T,
) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	rows := []experiment.TransactionOutcome{
		{
			Hash:  hash(1),
			State: "confirmed",
			Inclusions: []experiment.InclusionFact{{
				Stable: true, Applied: true, DeclaredValid: true,
			}},
		},
		{Hash: hash(2), State: "rejected"},
		{Hash: hash(3), State: "outstanding"},
	}
	got, err := classifyActualGeneratorOutcomes(
		rows,
		[]string{hash(1), hash(2), hash(3)},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, OutcomeExpectation{
		Population: OutcomePopulationActualGeneratorOffers,
		Confirmed:  1, ConfirmedValid: 1, Rejected: 1, Outstanding: 1,
	}, got)
}

func TestClassifyActualGeneratorOutcomesFailsClosed(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	validRows := func() []experiment.TransactionOutcome {
		return []experiment.TransactionOutcome{
			{
				Hash:  hash(1),
				State: "confirmed",
				Inclusions: []experiment.InclusionFact{{
					Stable: true, Applied: true, DeclaredValid: true,
				}},
			},
			{Hash: hash(2), State: "outstanding"},
		}
	}
	tests := map[string]struct {
		rows         func() []experiment.TransactionOutcome
		offers       []string
		unattributed []experiment.AdmissionFact
		want         string
	}{
		"empty cohort": {
			rows: validRows, want: "no announced identities",
		},
		"noncanonical cohort identity": {
			rows: validRows, offers: []string{"not-a-hash"},
			want: "noncanonical identity",
		},
		"unsorted cohort": {
			rows: validRows, offers: []string{hash(2), hash(1)},
			want: "not sorted and unique",
		},
		"duplicate cohort identity": {
			rows: validRows, offers: []string{hash(1), hash(1)},
			want: "not sorted and unique",
		},
		"unattributed admission": {
			rows: validRows, offers: []string{hash(1), hash(2)},
			unattributed: []experiment.AdmissionFact{{
				Source: "node", Submission: 1, Outcome: "rejected",
			}},
			want: "unattributed admissions",
		},
		"noncanonical row identity": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[0].Hash = "not-a-hash"
				return rows
			},
			offers: []string{hash(1), hash(2)}, want: "noncanonical identity",
		},
		"duplicate outcome identity": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[1].Hash = rows[0].Hash
				return rows
			},
			offers: []string{hash(1), hash(2)}, want: "duplicate identity",
		},
		"undeclared outcome identity": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[1].Hash = hash(3)
				return rows
			},
			offers: []string{hash(1), hash(2)}, want: "undeclared identity",
		},
		"missing outcome identity": {
			rows: func() []experiment.TransactionOutcome {
				return validRows()[:1]
			},
			offers: []string{hash(1), hash(2)}, want: "cover every announced identity",
		},
		"unknown outcome": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[1].State = "lost"
				return rows
			},
			offers: []string{hash(1), hash(2)}, want: "unknown actual generator outcome",
		},
		"confirmed without stable inclusion": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[0].Inclusions[0].Stable = false
				return rows
			},
			offers: []string{hash(1), hash(2)},
			want:   "lacks a stable applied valid inclusion",
		},
		"confirmed without applied inclusion": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[0].Inclusions[0].Applied = false
				return rows
			},
			offers: []string{hash(1), hash(2)},
			want:   "lacks a stable applied valid inclusion",
		},
		"confirmed without declared-valid inclusion": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[0].Inclusions[0].DeclaredValid = false
				return rows
			},
			offers: []string{hash(1), hash(2)},
			want:   "lacks a stable applied valid inclusion",
		},
		"unknown admission outcome": {
			rows: func() []experiment.TransactionOutcome {
				rows := validRows()
				rows[1].Admissions = []experiment.AdmissionFact{{
					Source: "node", Submission: 1, Outcome: "unknown",
				}}
				return rows
			},
			offers: []string{hash(1), hash(2)},
			want:   "unknown admission outcome",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := classifyActualGeneratorOutcomes(
				test.rows(),
				test.offers,
				test.unattributed,
			)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestClassifyActualGeneratorOutcomesRejectsTerminalAdmissionFailures(
	t *testing.T,
) {
	t.Parallel()
	hash := fmt.Sprintf("%064x", 1)
	for _, outcome := range []string{
		"invalid",
		"capacity",
		"rejected",
		"transient",
		"infrastructure",
		"cancelled",
	} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			_, err := classifyActualGeneratorOutcomes(
				[]experiment.TransactionOutcome{{
					Hash:  hash,
					State: "outstanding",
					Admissions: []experiment.AdmissionFact{{
						Source: "node", Submission: 1, Outcome: outcome,
					}},
				}},
				[]string{hash},
				nil,
			)
			require.ErrorContains(t, err, "terminal admission failure "+outcome)
		})
	}
}

func TestClassifyActualGeneratorOutcomesAcceptsSuccessfulAdmissions(
	t *testing.T,
) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	rows := make([]experiment.TransactionOutcome, 3)
	for i, outcome := range []string{"admitted", "duplicate", "already_applied"} {
		rows[i] = experiment.TransactionOutcome{
			Hash:  hash(i + 1),
			State: "confirmed",
			Admissions: []experiment.AdmissionFact{{
				Source: "node", Submission: uint64(i + 1), Outcome: outcome,
			}},
			Inclusions: []experiment.InclusionFact{{
				Stable: true, Applied: true, DeclaredValid: true,
			}},
		}
	}
	got, err := classifyActualGeneratorOutcomes(
		rows,
		[]string{hash(1), hash(2), hash(3)},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, OutcomeExpectation{
		Population: OutcomePopulationActualGeneratorOffers,
		Confirmed:  3, ConfirmedValid: 3,
	}, got)
}

func TestReferenceAdmissionsReplaySealedManagedSourceIntoOutcomes(
	t *testing.T,
) {
	t.Parallel()
	directory := t.TempDir()
	config := []byte(
		`{"TxSubmissionInitDelay":0,"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Debug","backends":["Stdout MachineFormat"]}}}`,
	)
	digest := sha256.Sum256(config)
	configPath := filepath.Join(directory, "reference.json")
	tracker := trialTransactions{
		plan: NetworkExperiment{
			ArtifactDirectory: directory,
			Nodes: []ExperimentNode{{
				Process: experiment.ProcessSpec{
					Name:       "oracle",
					Generation: 2,
					Arguments:  []string{"--config", configPath},
					InputFiles: map[string]string{
						configPath: hex.EncodeToString(digest[:]),
					},
				},
				Mode: "managed", ReferenceTxConfiguration: &experiment.ReferenceTxConfiguration{Path: configPath, JSON: config},
			}},
		},
	}
	tx := strings.Repeat("a", 64)
	id := `[HardForkGenTxId {getHardForkGenTxId = Z (WrapGenTxId {unwrapGenTxId = txid: TxId {unTxId = SafeHash "` + tx + `"}})}]`
	path := filepath.Join(directory, "oracle.2.stdout.raw.gz")
	writeSource := func(torn bool) map[string]experiment.RawArtifact {
		t.Helper()
		file, err := os.Create(path)
		require.NoError(t, err)
		stream := gzip.NewWriter(file)
		for i, suffix := range []string{"Collected", "RejectedFromMempool", "Processed"} {
			data := map[string]any{
				"peer": map[string]string{
					"connectionId": "127.0.0.1:1 127.0.0.1:2",
				},
			}
			if i < 2 {
				data["count"] = 1
				data["txIds"] = id
			}
			if i == 1 {
				data["dt"] = 0.01
			}
			if i == 2 {
				data["accepted"] = 0
				data["rejected"] = 1
				data["kind"] = "TraceTxSubmissionProcessed"
			}
			raw, err := json.Marshal(
				map[string]any{
					"ns":     "TxSubmission.TxInbound." + suffix,
					"at":     "2026-11-29T00:00:00Z",
					"thread": "17",
					"data":   data,
				},
			)
			require.NoError(t, err)
			_, err = stream.Write(append(raw, '\n'))
			require.NoError(t, err)
		}
		if torn {
			_, err = stream.Write([]byte(`{"ns":`))
			require.NoError(t, err)
		}
		require.NoError(t, stream.Close())
		require.NoError(t, file.Close())
		return referenceAdmissionArtifactFixture(t, path)
	}
	require.Error(t, tracker.referenceAdmissions(writeSource(true)))
	manifests := writeSource(false)
	stored, err := os.ReadFile(path)
	require.NoError(t, err)
	stored[9] ^= 1 // A gzip OS-header change preserves every valid admission record.
	require.NoError(t, os.WriteFile(path, stored, 0o600))
	freshTampered := trialTransactions{plan: tracker.plan}
	require.ErrorContains(
		t,
		freshTampered.referenceAdmissions(manifests),
		"finalized source manifest",
	)
	manifests = writeSource(false)
	require.NoError(t, tracker.referenceAdmissions(manifests))
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	require.NoError(
		t,
		tracker.state.Offer(
			"oracle",
			experiment.OfferIdentity{
				Source:   "generator",
				RecordID: "1",
				Hash:     tx,
				At:       time.Now(),
			},
		),
	)
	for n := 1; n <= 2; n++ {
		require.NoError(
			t,
			tracker.state.Header(
				"oracle",
				experiment.HeaderFact{
					Hash:   hash(n),
					Parent: hash(n - 1),
					Slot:   uint64(n),
					Number: uint64(n),
				},
			),
		)
		require.NoError(t, tracker.state.Body("oracle", hash(n), nil))
	}
	rows, err := tracker.state.Outcomes("oracle", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "rejected", rows[0].State)
	require.Equal(t, "rejected", rows[0].Admissions[0].Outcome)
	require.Contains(
		t,
		rows[0].Admissions[0].Source,
		"oracle.stdout/2/17/frame:",
	)
	require.NoError(
		t,
		verifyExpectedOutcomes(rows, OutcomeExpectation{Rejected: 1}),
	)
	require.Error(t, tracker.referenceAdmissions(manifests))
	corrupted, err := os.ReadFile(path)
	require.NoError(t, err)
	corrupted[len(corrupted)-8] ^= 1
	require.NoError(t, os.WriteFile(path, corrupted, 0o600))
	fresh := trialTransactions{plan: tracker.plan}
	require.ErrorContains(
		t,
		fresh.referenceAdmissions(manifests),
		"invalid checksum",
	)
	tracker.plan.Nodes[0].ReferenceTxConfiguration.JSON = []byte(`{}`)
	require.Error(t, tracker.referenceAdmissions(manifests))
}

func referenceAdmissionArtifactFixture(
	t *testing.T,
	path string,
) map[string]experiment.RawArtifact {
	t.Helper()
	stored, err := os.ReadFile(path)
	require.NoError(t, err)
	stream, err := gzip.NewReader(bytes.NewReader(stored))
	require.NoError(t, err)
	raw, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	rawHash := sha256.Sum256(raw)
	storedHash := sha256.Sum256(stored)
	return map[string]experiment.RawArtifact{"oracle": {
		Artifact: filepath.Base(path), Compression: "gzip", Complete: true,
		Bytes: int64(len(raw)), StoredBytes: int64(len(stored)),
		SHA256: hex.EncodeToString(
			rawHash[:],
		), StoredSHA256: hex.EncodeToString(storedHash[:]),
	}}
}
