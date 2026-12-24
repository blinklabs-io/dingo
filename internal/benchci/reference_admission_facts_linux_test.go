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

package benchci

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func admissionReplayStream(t *testing.T, rows []ReferenceObservation) string {
	t.Helper()
	var stream strings.Builder
	stream.WriteString("ordinary startup text\n")
	for _, row := range rows {
		raw, err := json.Marshal(
			map[string]any{
				"ns":     row.Namespace,
				"at":     row.UTC.Format(time.RFC3339Nano),
				"thread": row.Thread,
				"data":   row.Fields,
			},
		)
		require.NoError(t, err)
		stream.Write(raw)
		stream.WriteByte('\n')
	}
	return stream.String()
}

func TestReferenceAdmissionFactsPreserveNativeVerdictsAndDistinctAttempts(t *testing.T) {
	t.Parallel()
	raw := admissionReplayStream(t, referenceBufferedAdmissionRows(t))
	facts, err := ReadReferenceAdmissionFactsV1(strings.NewReader(raw), "oracle.stdout", 2)
	require.NoError(t, err)
	require.Len(t, facts, 4)
	for i, fact := range facts {
		require.Equal(t, strings.Repeat(string(rune('a'+i)), 64), fact.Hash)
		require.Contains(t, fact.Source, "oracle.stdout/2/17/frame:")
		require.Equal(t, uint64(i%2+1), fact.Submission)
	}
	require.Equal(t, "admitted", facts[0].Outcome)
	require.Equal(t, "admitted", facts[1].Outcome)
	require.Equal(t, "rejected", facts[2].Outcome)
	require.Equal(t, "rejected", facts[3].Outcome)
	require.NotEqual(t, facts[0].Source, facts[2].Source)
	other, err := ReadReferenceAdmissionFactsV1(strings.NewReader(raw), "oracle.stdout", 3)
	require.NoError(t, err)
	require.NotEqual(t, facts[0].Source, other[0].Source)

	var accounting experiment.TransactionAccounting
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	for n := 1; n <= 2; n++ {
		require.NoError(
			t,
			accounting.Header(
				"oracle",
				experiment.HeaderFact{
					Hash:   hash(n),
					Parent: hash(n - 1),
					Slot:   uint64(n),
					Number: uint64(n),
				},
			),
		)
		require.NoError(t, accounting.Body("oracle", hash(n), nil))
	}
	for i, fact := range facts {
		require.NoError(
			t,
			accounting.Offer(
				"oracle",
				experiment.OfferIdentity{
					Source:   "generator",
					RecordID: fmt.Sprint(i),
					Hash:     fact.Hash,
					At:       time.Now(),
				},
			),
		)
		require.NoError(t, accounting.Admission("oracle", fact))
	}
	outcomes, err := accounting.Outcomes("oracle", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Len(t, outcomes, 4)
	for i, outcome := range outcomes {
		if i < 2 {
			require.Equal(t, "outstanding", outcome.State)
		} else {
			require.Equal(t, "rejected", outcome.State)
		}
	}
}

func TestReferenceAdmissionFactsRejectIncompleteOrTornSources(t *testing.T) {
	t.Parallel()
	rows := referenceBufferedAdmissionRows(t)
	raw := admissionReplayStream(t, rows)
	for name, source := range map[string]string{
		"missing processed": admissionReplayStream(t, rows[:5]),
		"torn JSON":         raw + `{"ns":`,
		"malformed JSON":    raw + `{"ns":notJSON}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			facts, err := ReadReferenceAdmissionFactsV1(strings.NewReader(source), "oracle", 1)
			require.Error(t, err)
			require.Empty(t, facts)
		})
	}
	_, err := ReadReferenceAdmissionFactsV1(strings.NewReader(raw), "", 1)
	require.Error(t, err)
	_, err = ReadReferenceAdmissionFactsV1(strings.NewReader(raw), "oracle", 0)
	require.Error(t, err)
}

func TestReferenceAdmissionFactsDoNotTurnBufferedResidualIntoRejection(t *testing.T) {
	t.Parallel()
	rows := referenceBufferedAdmissionRows(t)
	facts, err := ReadReferenceAdmissionFactsV1(
		strings.NewReader(admissionReplayStream(t, rows[:2])),
		"oracle",
		1,
	)
	require.NoError(t, err)
	require.Empty(t, facts)
}

func TestReferenceAdmissionFactsKeepRepeatedFullIDsAsDistinctNativeAttempts(t *testing.T) {
	t.Parallel()
	id := strings.Repeat("a", 64)
	rows := []ReferenceObservation{
		referenceAdmissionRow(t, 1, "Collected", map[string]any{}, id, id),
		referenceAdmissionRow(t, 2, "AddedToMempool", map[string]any{"dt": 0}, id),
		referenceAdmissionRow(t, 3, "RejectedFromMempool", map[string]any{"dt": 0}, id),
		referenceAdmissionRow(t, 4, "Processed", map[string]any{"accepted": 1, "rejected": 1}),
	}
	facts, err := ReadReferenceAdmissionFactsV1(
		strings.NewReader(admissionReplayStream(t, rows)),
		"oracle",
		1,
	)
	require.NoError(t, err)
	require.Len(t, facts, 2)
	require.Equal(t, facts[0].Hash, facts[1].Hash)
	require.NotEqual(t, facts[0].Source, facts[1].Source)
	var accounting experiment.TransactionAccounting
	require.NoError(
		t,
		accounting.Offer(
			"oracle",
			experiment.OfferIdentity{Source: "generator", RecordID: "1", Hash: id, At: time.Now()},
		),
	)
	for _, fact := range facts {
		require.NoError(t, accounting.Admission("oracle", fact))
	}
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	for n := 1; n <= 2; n++ {
		require.NoError(
			t,
			accounting.Header(
				"oracle",
				experiment.HeaderFact{
					Hash:   hash(n),
					Parent: hash(n - 1),
					Slot:   uint64(n),
					Number: uint64(n),
				},
			),
		)
		require.NoError(t, accounting.Body("oracle", hash(n), nil))
	}
	outcomes, err := accounting.Outcomes("oracle", hash(1), hash(2), 1)
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.Equal(t, "outstanding", outcomes[0].State)
	require.Len(t, outcomes[0].Admissions, 2)
}
