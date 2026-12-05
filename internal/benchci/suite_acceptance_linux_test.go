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
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func TestSuiteRepetitionsRequireIndependentMeasuredPopulations(t *testing.T) {
	trials := make([]SuiteTrialEvidence, 10)
	for i := range trials {
		trials[i] = SuiteTrialEvidence{
			JournalSHA256: fmt.Sprintf(
				"journal-%d",
				i,
			), ProfileSHA256: "same-measured-profile",
			ProcessLifetimes: []string{
				fmt.Sprintf("boot/%d/1/dingo", i*2),
				fmt.Sprintf("boot/%d/1/reference", i*2+1),
			},
			CollectorCPU: &WholeNodeCPUWindow{
				Window:       MeasurementWindow{StartNS: 1, EndNS: 11},
				LowerSeconds: 1,
				UpperSeconds: 2,
			},
		}
	}
	if err := verifySuiteRepetitions(trials); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, want string
		change     func([]SuiteTrialEvidence)
	}{
		{
			"copied source",
			"source identity",
			func(v []SuiteTrialEvidence) { v[9].JournalSHA256 = v[0].JournalSHA256 },
		},
		{
			"reused process",
			"process lifetime",
			func(v []SuiteTrialEvidence) { v[9].ProcessLifetimes = v[0].ProcessLifetimes },
		},
		{
			"changed parameters",
			"profiles",
			func(v []SuiteTrialEvidence) { v[9].ProfileSHA256 = "other" },
		},
		{
			"unmeasured overhead",
			"collector overhead",
			func(v []SuiteTrialEvidence) { v[9].CollectorCPU = nil },
		},
		{
			"invalid overhead window",
			"collector overhead",
			func(v []SuiteTrialEvidence) { v[9].CollectorCPU = &WholeNodeCPUWindow{} },
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := slices.Clone(trials)
			c.change(v)
			err := verifySuiteRepetitions(v)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want %s", err, c.want)
			}
		})
	}
	if err := verifySuiteRepetitions(trials[:9]); err == nil {
		t.Fatal("nine trials accepted")
	}
}

func TestSuiteGeneratorEvidenceBindsExactCompletionAndPartitions(t *testing.T) {
	t.Parallel()
	hash := func(n int) string { return fmt.Sprintf("%064x", n) }
	completion := experiment.GeneratorCompletion{
		Interrupted: true,
		OfferIDs:    []string{hash(1), hash(2)},
		Pulls:       2,
		Prepared:    2,
	}
	if err := validateSuiteGeneratorCompletion(completion); err != nil {
		t.Fatal(err)
	}
	evidence, err := suiteGeneratorCompletionEvidence(
		completion,
		time.Unix(100, 0).UTC(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if evidence.ActualOffers != 2 || evidence.OfferIDsSHA256 == "" ||
		!evidence.Interrupted {
		t.Fatalf("incomplete generator completion evidence: %+v", evidence)
	}
	rows := []experiment.TransactionOutcome{
		{
			Hash:  hash(1),
			State: "confirmed",
			Admissions: []experiment.AdmissionFact{{
				Outcome: "admitted",
			}},
			Inclusions: []experiment.InclusionFact{{
				Stable: true, Applied: true, DeclaredValid: true,
			}},
		},
		{Hash: hash(2), State: "outstanding"},
	}
	partition, err := suiteActualGeneratorPartition(
		rows,
		completion.OfferIDs,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	want := SuiteOutcomePartition{
		Population:     "actual-generator-offers",
		Confirmed:      1,
		ConfirmedValid: 1,
		Outstanding:    1,
	}
	if partition != want {
		t.Fatalf("got %+v, want %+v", partition, want)
	}

	badCompletion := completion
	badCompletion.OfferIDs = []string{hash(2), hash(1)}
	if err = validateSuiteGeneratorCompletion(badCompletion); err == nil {
		t.Fatal("unsorted completion population accepted")
	}
	if _, err = suiteActualGeneratorPartition(
		rows[:1],
		completion.OfferIDs,
		nil,
	); err == nil {
		t.Fatal("incomplete node partition accepted")
	}
	if _, err = suiteActualGeneratorPartition(
		rows,
		completion.OfferIDs,
		[]experiment.AdmissionFact{{Outcome: "admitted"}},
	); err == nil {
		t.Fatal("unattributed admission accepted")
	}
}

func TestSuiteGeneratorEvidenceJSONIsAdditive(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(SuiteTrialEvidence{})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(`"generator"`)) {
		t.Fatalf("non-generator result acquired generator evidence: %s", raw)
	}
	raw, err = json.Marshal(SuiteTrialEvidence{
		OfferedTransactions: 1,
		Generator: &SuiteGeneratorEvidence{
			DeclaredOffers: 2,
			Completion: SuiteGeneratorCompletionEvidence{
				Interrupted:  true,
				ActualOffers: 1,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range [][]byte{
		[]byte(`"offered_transactions":1`),
		[]byte(`"generator"`),
		[]byte(`"declared_offers":2`),
		[]byte(`"actual_offers":1`),
	} {
		if !bytes.Contains(raw, field) {
			t.Fatalf("suite result lacks %s: %s", field, raw)
		}
	}
}

func TestSuiteIOAnalysisConsumesOnlyDeclaredVerifiedArtifact(t *testing.T) {
	t.Parallel()
	directory, _, recording := ioAnalysisArtifactReaderFixture(t)

	evidence, err := readSuiteIOAnalysis(directory, "", recording)
	if err != nil {
		t.Fatal(err)
	}
	if evidence == nil || evidence.Comparison.Compatible ||
		evidence.SourceRevision != experiment.IOProfileSourceRevision ||
		evidence.ReferenceInput.SHA256 == "" {
		t.Fatalf("incomplete incompatible IO analysis evidence: %+v", evidence)
	}
	trial := SuiteTrialEvidence{
		JournalSHA256: "journal",
		IOAnalysis:    evidence,
	}
	if got, want := suiteIOAnalysisMissing(trial),
		"io_analysis:cluster_performance/journal:incompatible"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	mutateIOAnalysisRecordingPlan(t, recording, func(plan *resourcePlan) {
		plan.IOAnalysis = nil
	})
	undeclared, err := readSuiteIOAnalysis(directory, "", recording)
	if err != nil {
		t.Fatal(err)
	}
	if undeclared != nil {
		t.Fatalf("undeclared artifact contributed suite evidence: %+v", undeclared)
	}
}

func TestSuiteIOAnalysisFailsClosedOnMissingOrTamperedArtifact(t *testing.T) {
	t.Parallel()
	t.Run("missing", func(t *testing.T) {
		directory, _, recording := ioAnalysisArtifactReaderFixture(t)
		if err := os.Remove(
			filepath.Join(directory, ioAnalysisArtifactName),
		); err != nil {
			t.Fatal(err)
		}
		if _, err := readSuiteIOAnalysis(
			directory,
			"",
			recording,
		); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing declared artifact did not fail closed: %v", err)
		}
	})
	t.Run("tampered", func(t *testing.T) {
		directory, _, recording := ioAnalysisArtifactReaderFixture(t)
		artifact := readIOAnalysisArtifact(t, directory)
		artifact.Comparison.Compatible = true
		artifact.Comparison.Differences = nil
		rewriteIOAnalysisArtifact(t, directory, artifact)
		if _, err := readSuiteIOAnalysis(
			directory,
			"",
			recording,
		); err == nil || !strings.Contains(err.Error(), "comparison mismatch") {
			t.Fatalf("tampered declared artifact did not fail closed: %v", err)
		}
	})
}

func TestSuiteIOAnalysisUsesRelocatedDeclaredInput(t *testing.T) {
	t.Parallel()
	directory, analysis, recording := ioAnalysisArtifactReaderFixture(t)
	original, err := os.ReadFile(analysis.ReferenceReport)
	if err != nil {
		t.Fatal(err)
	}
	originalRoot := filepath.Dir(analysis.ReferenceReport)
	mutateIOAnalysisRecordingPlan(t, recording, func(plan *resourcePlan) {
		for _, process := range resourcePlanProcesses(plan) {
			if _, ok := process.InputFiles[analysis.ReferenceReport]; !ok {
				continue
			}
			process.Directory = originalRoot
		}
	})
	relocatedRoot := t.TempDir()
	relocated := filepath.Join(
		relocatedRoot,
		filepath.Base(analysis.ReferenceReport),
	)
	if err = os.WriteFile(relocated, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(analysis.ReferenceReport); err != nil {
		t.Fatal(err)
	}

	evidence, err := readSuiteIOAnalysis(
		directory,
		relocatedRoot,
		recording,
	)
	if err != nil {
		t.Fatal(err)
	}
	if evidence == nil ||
		evidence.ReferenceInput.SHA256 != analysis.ReferenceReportSHA256 {
		t.Fatalf("relocated analysis evidence lost: %+v", evidence)
	}
}

func TestSuiteIOAnalysisCompatibleEvidenceHasNoGap(t *testing.T) {
	t.Parallel()
	trial := SuiteTrialEvidence{
		JournalSHA256: "journal",
		IOAnalysis: &SuiteIOAnalysisEvidence{
			ReportKind: IOReportKindClusterPerformance,
			Comparison: IOReportComparison{Compatible: true},
		},
	}
	if got := suiteIOAnalysisMissing(trial); got != "" {
		t.Fatalf("compatible IO analysis retained a gap: %q", got)
	}
}

func TestSuiteAcceptanceWithoutEvidenceRetainsEveryRequiredGap(t *testing.T) {
	result, err := ReadSuiteAcceptance(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Accepted {
		t.Fatal("empty suite accepted")
	}
	if !slices.Contains(result.Missing, "observation:dingo_native") {
		t.Fatal("missing Dingo native observation waived")
	}
	for _, name := range suiteObservableNames {
		if !slices.Contains(result.Missing, "observable:"+name) {
			t.Fatalf("missing namespace %s waived", name)
		}
	}
	for i := 1; i <= 23; i++ {
		if !slices.Contains(
			result.Missing,
			fmt.Sprintf("metric_family:%d", i),
		) {
			t.Fatalf("family %d waived", i)
		}
	}
	for _, name := range suiteCatalogueNames {
		if !slices.Contains(result.Missing, "catalogue:"+name) {
			t.Fatalf("catalogue %s waived", name)
		}
	}
}

func TestSuiteReferenceNamespacesDoNotReplaceDingoNativeObservation(
	t *testing.T,
) {
	t.Parallel()
	result := &SuiteAcceptance{
		ObservableTrials:   map[string][]string{},
		FamilyTrials:       map[int][]string{},
		DistributionTrials: map[string][]string{},
		CatalogueTrials:    map[string][]string{},
	}
	for _, name := range suiteObservableNames {
		result.ObservableTrials[name] = []string{"reference-journal"}
	}
	suiteCoverageGaps(result)
	if !slices.Contains(result.Missing, "observation:dingo_native") {
		t.Fatal("reference namespace coverage replaced Dingo native observation")
	}
	for _, name := range suiteObservableNames {
		if slices.Contains(result.Missing, "observable:"+name) {
			t.Fatalf("reference namespace %s lost", name)
		}
	}

	result.Missing = nil
	result.DingoNativeTrials = []string{"dingo-journal"}
	suiteCoverageGaps(result)
	if slices.Contains(result.Missing, "observation:dingo_native") {
		t.Fatal("eligible Dingo native observation was not credited")
	}
}

func TestSuiteDingoNativeCoverageRequiresHomogeneousEligibleRecording(
	t *testing.T,
) {
	t.Parallel()
	declared := map[string]bool{
		"dingo":     true,
		"reference": false,
	}
	recorded := []NodeResources{
		{Name: "dingo", Eligible: true, Implementation: "dingo"},
		{Name: "reference", Eligible: true, Implementation: "reference"},
	}
	if suiteDingoNativePopulation(recorded, declared) {
		t.Fatal("mixed eligible population contributed Dingo native coverage")
	}

	declared["reference"] = true
	if suiteDingoNativePopulation(recorded, declared) {
		t.Fatal("recorded reference implementation contributed native coverage")
	}
	recorded[1].Implementation = "dingo"
	if !suiteDingoNativePopulation(recorded, declared) {
		t.Fatal("homogeneous eligible Dingo population lost native coverage")
	}

	declared["reference"] = false
	if suiteDingoNativePopulation(recorded, declared) {
		t.Fatal("partially captured Dingo population contributed native coverage")
	}
}

func TestSuiteNegativeControlsVerifyOriginalJournalAndFailure(t *testing.T) {
	makeControl := func(t *testing.T, kind, failure string, stats map[string]any) SuiteRejectedControl {
		t.Helper()
		directory := t.TempDir()
		j, file, err := experiment.OpenJournal(
			filepath.Join(directory, "execution.jsonl"),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err = j.Append("controller", 0, "trial.preparation", time.Now(), map[string]any{"peer": map[string]any{"process": map[string]any{"name": "peer", "generation": 1}}}); err != nil {
			t.Fatal(err)
		}
		if err = j.Append("body-collector", 0, "collector.roles", time.Now(), map[string]any{"kind": "separate-body-fetch", "queue_capacity": 1}); err != nil {
			t.Fatal(err)
		}
		if stats != nil {
			raw, err := json.Marshal(
				map[string]any{
					"version": 1,
					"kind":    "source_final",
					"stats":   stats,
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			var stored bytes.Buffer
			gz := gzip.NewWriter(&stored)
			if err = experiment.CaptureStream(bytes.NewReader(append(raw, '\n')), gz, j, "peer.stdout", 1, nil); err != nil {
				t.Fatal(err)
			}
			if err = gz.Close(); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(directory, "peer.1.stdout.raw.gz"), stored.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err = experiment.FinishRecording(j, file, directory, errors.New(failure), nil); err == nil {
			t.Fatal("failed source published completion")
		}
		return SuiteRejectedControl{Kind: kind, Directory: directory}
	}
	t.Run("overflow", func(t *testing.T) {
		c := makeControl(
			t,
			"collector_overload_rejected",
			"body-fetch collector overflow invalidates outcome coverage",
			nil,
		)
		if _, err := VerifySuiteRejectedControl(c); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(c.Directory, "execution.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		raw = bytes.Replace(
			raw,
			[]byte("queue_capacity\":1"),
			[]byte("queue_capacity\":2"),
			1,
		)
		if err = os.WriteFile(filepath.Join(c.Directory, "execution.jsonl"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err = VerifySuiteRejectedControl(c); err == nil {
			t.Fatal("tampered failed journal accepted")
		}
	})
	t.Run("planned outage is not overflow", func(t *testing.T) {
		c := makeControl(
			t,
			"collector_overload_rejected",
			"mempool snapshot dial unix: no such file",
			nil,
		)
		if _, err := VerifySuiteRejectedControl(c); err == nil {
			t.Fatal("socket outage counted as overflow")
		}
	})
	t.Run("loss source bytes", func(t *testing.T) {
		stats := map[string]any{
			"produced":  257,
			"delivered": 256,
			"dropped":   1,
			"discarded": 0,
			"finalized": true,
		}
		c := makeControl(
			t,
			"observer_loss_rejected",
			"external peer source finalization is incomplete",
			stats,
		)
		if _, err := VerifySuiteRejectedControl(c); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c.Directory, "peer.1.stdout.raw.gz"), []byte("changed"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifySuiteRejectedControl(c); err == nil {
			t.Fatal("missing original lost source accepted")
		}
	})
	t.Run("failure text alone is insufficient", func(t *testing.T) {
		c := makeControl(
			t,
			"observer_loss_rejected",
			"external peer source finalization is incomplete",
			nil,
		)
		if _, err := VerifySuiteRejectedControl(c); err == nil {
			t.Fatal("loss assertion accepted without dropped frame")
		}
	})
	t.Run("zero loss is insufficient", func(t *testing.T) {
		stats := map[string]any{
			"produced":  257,
			"delivered": 257,
			"dropped":   0,
			"discarded": 0,
			"finalized": true,
		}
		c := makeControl(
			t,
			"observer_loss_rejected",
			"external peer source finalization is incomplete",
			stats,
		)
		if _, err := VerifySuiteRejectedControl(c); err == nil {
			t.Fatal("complete source counted as loss control")
		}
	})
}

func TestSuiteIntervalCoverageRequiresMeasuredEndpoint(t *testing.T) {
	low := int64(1)
	samples := []WindowIntervalSample{
		{Item: "finite", Membership: "inside", LowerNS: &low, UpperNS: &low},
		{
			Item:        "censored",
			Membership:  "unqualified",
			UpperNS:     &low,
			Unavailable: "lower endpoint unknown",
		},
		{
			Item:        "no source reception",
			Membership:  "unqualified",
			Unavailable: "no reception recorded",
		},
		{Item: "before", Membership: "before", LowerNS: &low, UpperNS: &low},
	}
	if got := suiteIntervalPopulation(samples); got != 2 {
		t.Fatalf("population %d, want2", got)
	}
}

func TestSuiteCoverageRejectsEachRemovedScalarOutput(t *testing.T) {
	complete := func() *SuiteAcceptance {
		r := &SuiteAcceptance{
			ObservableTrials:   map[string][]string{},
			DingoNativeTrials:  []string{"dingo-source"},
			FamilyTrials:       map[int][]string{},
			CatalogueTrials:    map[string][]string{},
			DistributionTrials: map[string][]string{},
		}
		for _, name := range suiteObservableNames {
			r.ObservableTrials[name] = []string{"source"}
		}
		for i := 1; i <= 23; i++ {
			r.FamilyTrials[i] = []string{"source"}
		}
		for _, name := range suiteCatalogueNames {
			r.CatalogueTrials[name] = []string{"source"}
		}
		for _, name := range suiteResourceMetrics {
			r.DistributionTrials[name] = []string{"source"}
		}
		return r
	}
	valid := complete()
	suiteCoverageGaps(valid)
	if len(valid.Missing) != 0 {
		t.Fatal(valid.Missing)
	}
	for _, metric := range suiteResourceMetrics {
		t.Run(metric, func(t *testing.T) {
			result := complete()
			delete(result.DistributionTrials, metric)
			suiteCoverageGaps(result)
			if !slices.Equal(
				result.Missing,
				[]string{"distribution:" + metric},
			) {
				t.Fatalf(
					"removed scalar output did not preserve exactgap: %v",
					result.Missing,
				)
			}
		})
	}
}

func TestSuiteScalarCoverageRequiresActualInsideBounds(t *testing.T) {
	zero := "0"
	samples := []map[string]any{
		{"membership": "inside", "lower": &zero, "upper": &zero},
		{"membership": "before", "lower": &zero, "upper": &zero},
		{"membership": "inside", "lower": nil, "upper": nil},
	}
	raw, err := json.Marshal(samples)
	if err != nil {
		t.Fatal(err)
	}
	var values []any
	if err = json.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	if got := suiteScalarPopulation(values); got != 1 {
		t.Fatalf("actual scalar population %d,want1", got)
	}
	if got := suiteScalarPopulation(values[1:]); got != 0 {
		t.Fatalf("excluded/unknown samples manufactured coverage: %d", got)
	}
}

func TestSuiteEraContextRequiresMeasuredMatchingNativeEra(t *testing.T) {
	epochs := map[string]uint64{"dingo": 1, "reference": 1}
	if !suiteMatchingEraContext(
		map[string]uint64{"dingo": 0, "reference": 0},
		epochs,
	) {
		t.Fatal("known Byron context confused with missing field")
	}
	if !suiteMatchingEraContext(
		map[string]uint64{"dingo": 6, "reference": 6},
		epochs,
	) {
		t.Fatal("actual Conway context not recognized")
	}
	for _, values := range []map[string]uint64{{"dingo": 8, "reference": 8}, {"dingo": 6}, {"dingo": 6, "reference": 7}, {"a": 6, "b": 6}} {
		if suiteMatchingEraContext(values, epochs) {
			t.Fatalf("unmatched/absent era context accepted: %v", values)
		}
	}
}

func TestSuiteProcessNormalizationPreservesBehavior(t *testing.T) {
	a := suiteArguments(
		[]string{
			"--config",
			"/run/a/dingo.yaml",
			"--database",
			"/ssd/data",
			"+RTS",
			"-N2",
		},
		"/run/a",
	)
	b := suiteArguments(
		[]string{
			"--config",
			"/run/b/dingo.yaml",
			"--database",
			"/ssd/data",
			"+RTS",
			"-N2",
		},
		"/run/b",
	)
	if !slices.Equal(a, b) {
		t.Fatal("trialroot altered runtime profile")
	}
	changed := suiteArguments(
		[]string{
			"--config",
			"/run/b/dingo.yaml",
			"--database",
			"/other/data",
			"+RTS",
			"-N2",
		},
		"/run/b",
	)
	if slices.Equal(a, changed) {
		t.Fatal("different storage placement erased")
	}
	first := suiteEnvironment(
		[]string{"HOME=/run/a", "GOMAXPROCS=2", "DINGO_BACKEND=sqlite"},
		"/run/a",
	)
	second := suiteEnvironment(
		[]string{"HOME=/run/b", "GOMAXPROCS=2", "DINGO_BACKEND=sqlite"},
		"/run/b",
	)
	if !slices.Equal(first, second) {
		t.Fatal("trialhome altered measuredprofile")
	}
	changedEnv := suiteEnvironment(
		[]string{"HOME=/run/b", "GOMAXPROCS=2", "DINGO_BACKEND=other"},
		"/run/b",
	)
	if slices.Equal(first, changedEnv) {
		t.Fatal("behavior-bearing environment erased")
	}
}

func TestSuiteOverloadRetainsBodyCapacityAcrossCollectorDeclarations(
	t *testing.T,
) {
	for _, resourceFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(resourceFirst), func(t *testing.T) {
			directory := t.TempDir()
			journal, file, err := experiment.OpenJournal(
				filepath.Join(directory, "execution.jsonl"),
			)
			if err != nil {
				t.Fatal(err)
			}
			roles := []struct {
				source string
				data   map[string]any
			}{
				{
					"body-collector",
					map[string]any{
						"kind":           "separate-body-fetch",
						"endpoints":      []string{"node"},
						"eligible_nodes": false,
						"queue_capacity": 1,
					},
				},
				{
					"controller",
					map[string]any{
						"eligible_nodes": []string{"node"},
						"collectors":     []string{"resource", "mempool"},
					},
				},
			}
			if resourceFirst {
				slices.Reverse(roles)
			}
			for _, role := range roles {
				if err = journal.Append(role.source, 0, "collector.roles", time.Now(), role.data); err != nil {
					t.Fatal(err)
				}
			}
			failure := errors.New(
				"body-fetch collector overflow invalidates outcome coverage",
			)
			if err = experiment.FinishRecording(journal, file, directory, failure, nil); !errors.Is(
				err,
				failure,
			) {
				t.Fatal(err)
			}
			if _, err = VerifySuiteRejectedControl(SuiteRejectedControl{Kind: "collector_overload_rejected", Directory: directory}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSuiteComparedProfileIncludesCollectorExecutable(t *testing.T) {
	collector := &NodeResources{
		Identity: experiment.ProcessIdentity{SHA256: strings.Repeat("a", 64)},
	}
	profile := map[string]any{"workload": "reference", "rate_tps": 1}
	first, err := suiteComparedProfile(profile, collector)
	if err != nil {
		t.Fatal(err)
	}
	same, err := suiteComparedProfile(profile, collector)
	if err != nil || same != first {
		t.Fatal("identical collector/profile lost stable identity")
	}
	changed := *collector
	changed.Identity.SHA256 = strings.Repeat("b", 64)
	second, err := suiteComparedProfile(profile, &changed)
	if err != nil {
		t.Fatal(err)
	}
	if second == first {
		t.Fatal("different collector build entered same comparison population")
	}
	for _, missing := range []*NodeResources{nil, {}} {
		if _, err = suiteComparedProfile(profile, missing); err == nil {
			t.Fatal("missing collector identity certified")
		}
	}
}

func TestSuiteLossBindsCountersToDeclaredPeerSource(t *testing.T) {
	for _, includeDeclared := range []bool{true, false} {
		t.Run(fmt.Sprint(includeDeclared), func(t *testing.T) {
			directory := t.TempDir()
			journal, file, err := experiment.OpenJournal(
				filepath.Join(directory, "execution.jsonl"),
			)
			if err != nil {
				t.Fatal(err)
			}
			declaration := map[string]any{
				"peer": map[string]any{
					"process": map[string]any{
						"name":       "declared-peer",
						"generation": 1,
					},
				},
			}
			if err = journal.Append("controller", 0, "trial.preparation", time.Now(), declaration); err != nil {
				t.Fatal(err)
			}
			capture := func(source string, payload []byte) {
				t.Helper()
				var stored bytes.Buffer
				zipper := gzip.NewWriter(&stored)
				if err = experiment.CaptureStream(bytes.NewReader(append(payload, '\n')), zipper, journal, source, 1, nil); err != nil {
					t.Fatal(err)
				}
				if err = zipper.Close(); err != nil {
					t.Fatal(err)
				}
				name := strings.TrimSuffix(
					source,
					".stdout",
				) + ".1.stdout.raw.gz"
				if err = os.WriteFile(filepath.Join(directory, name), stored.Bytes(), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			capture("native.stdout", []byte(`[]`))
			lost := []byte(
				`{"kind":"source_final","stats":{"produced":2,"delivered":1,"dropped":1,"discarded":0,"finalized":true}}`,
			)
			capture("unrelated.stdout", lost)
			if includeDeclared {
				capture("declared-peer.stdout", lost)
			}
			failure := errors.New(
				"external peer source finalization is incomplete",
			)
			if err = experiment.FinishRecording(journal, file, directory, failure, nil); !errors.Is(
				err,
				failure,
			) {
				t.Fatal(err)
			}
			_, err = VerifySuiteRejectedControl(
				SuiteRejectedControl{
					Kind:      "observer_loss_rejected",
					Directory: directory,
				},
			)
			if includeDeclared && err != nil {
				t.Fatal(err)
			}
			if includeDeclared {
				if err = os.WriteFile(filepath.Join(directory, "unrelated.1.stdout.raw.gz"), []byte("changed"), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err = VerifySuiteRejectedControl(SuiteRejectedControl{Kind: "observer_loss_rejected", Directory: directory}); err == nil {
					t.Fatal("unrelated source frame corruption ignored")
				}
			}
			if !includeDeclared &&
				(err == nil || !strings.Contains(err.Error(), "lacks finalized peer loss")) {
				t.Fatalf(
					"unrelated stream did not stay outside peer evidence: %v",
					err,
				)
			}
		})
	}
}

func TestSuiteDuplicateNegativeSourcesAreNotIndependentControls(t *testing.T) {
	directory := t.TempDir()
	journal, file, err := experiment.OpenJournal(
		filepath.Join(directory, "execution.jsonl"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = journal.Append("body-collector", 0, "collector.roles", time.Now(), map[string]any{"kind": "separate-body-fetch", "queue_capacity": 1}); err != nil {
		t.Fatal(err)
	}
	failure := errors.New(
		"body-fetch collector overflow invalidates outcome coverage",
	)
	if err = experiment.FinishRecording(journal, file, directory, failure, nil); !errors.Is(
		err,
		failure,
	) {
		t.Fatal(err)
	}
	control := SuiteRejectedControl{
		Kind:      "collector_overload_rejected",
		Directory: directory,
	}
	duplicate := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(directory, "execution.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(duplicate, "execution.jsonl"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{directory, duplicate} {
		_, err = ReadSuiteAcceptance(
			nil,
			nil,
			control,
			SuiteRejectedControl{Kind: control.Kind, Directory: path},
		)
		if err == nil ||
			!strings.Contains(err.Error(), "repeat a source recording") {
			t.Fatalf(
				"repeated negative source accepted as another control: %v",
				err,
			)
		}
	}
}

func TestSuiteDistributionCoverageUsesClusterReceptionAndExcludesAuxiliaryNodes(
	t *testing.T,
) {
	node := func(eligible bool) any {
		return map[string]any{
			"eligible": eligible,
			"first_reception_distributions": []any{
				map[string]any{
					"samples": []any{
						map[string]any{
							"item":       "block",
							"lower_ns":   1,
							"upper_ns":   2,
							"membership": "inside",
						},
					},
				},
			},
			"resource_distributions": map[string]any{
				"groups": []any{
					map[string]any{
						"metric": "proc_rss_bytes",
						"samples": []any{
							map[string]any{
								"lower":      "1",
								"upper":      "2",
								"membership": "inside",
							},
						},
					},
				},
			},
		}
	}
	trial := SuiteTrialEvidence{
		Families:      map[int]uint64{},
		Distributions: map[string]uint64{},
	}
	suiteNodeDistributions(&trial, []any{node(false)})
	if trial.Families[10] != 0 || trial.Families[15] != 0 ||
		trial.Distributions["proc_rss_bytes"] != 0 {
		t.Fatal("auxiliary metrics satisfied measured coverage")
	}
	suiteNodeDistributions(&trial, []any{node(true)})
	if trial.Families[10] != 0 || trial.Families[15] != 1 ||
		trial.Distributions["proc_rss_bytes"] != 1 {
		t.Fatalf("measured metrics lost: %+v", trial)
	}
	suiteClusterDistributions(&trial, map[string]any{
		"cluster_first_reception_distributions": []any{
			map[string]any{
				"samples": []any{
					map[string]any{
						"item":       "block",
						"lower_ns":   1,
						"upper_ns":   2,
						"membership": "inside",
					},
				},
			},
		},
	})
	if trial.Families[10] != 1 {
		t.Fatalf("cluster first reception lost: %+v", trial)
	}
}

func TestSuiteLoadRequiresMatchingStableValidMeasuredInclusion(t *testing.T) {
	body := experiment.RecordedBody{
		Node:   "dingo",
		Header: experiment.RecordedBodyHeader{Hash: []byte{1}},
	}
	confirmed := experiment.TransactionOutcome{
		Hash:  "tx",
		State: "confirmed",
		Inclusions: []experiment.InclusionFact{
			{
				Header:        experiment.HeaderFact{Hash: "01"},
				Canonical:     true,
				Applied:       true,
				Stable:        true,
				DeclaredValid: true,
			},
		},
	}
	if !suiteConfirmedBodyTransaction(
		body,
		"tx",
		[]experiment.TransactionOutcome{confirmed},
	) {
		t.Fatal("actual confirmed valid inclusion rejected")
	}
	for _, change := range []string{"archive", "different transaction", "outstanding", "different block", "fork", "unapplied", "unstable", "collateral"} {
		t.Run(change, func(t *testing.T) {
			b := body
			outcome := confirmed
			outcome.Inclusions = slices.Clone(confirmed.Inclusions)
			switch change {
			case "archive":
				b.Archive = &experiment.BlockArtifact{}
			case "different transaction":
				outcome.Hash = "other"
			case "outstanding":
				outcome.State = "outstanding"
			case "different block":
				outcome.Inclusions[0].Header.Hash = "02"
			case "fork":
				outcome.Inclusions[0].Canonical = false
			case "unapplied":
				outcome.Inclusions[0].Applied = false
			case "unstable":
				outcome.Inclusions[0].Stable = false
			case "collateral":
				outcome.Inclusions[0].DeclaredValid = false
			}
			if suiteConfirmedBodyTransaction(
				b,
				"tx",
				[]experiment.TransactionOutcome{outcome},
			) {
				t.Fatal("unmeasured or unsuccessful body credited as load")
			}
		})
	}
}

func TestSuiteMissingProfilesRetainRepetitionDiagnostics(t *testing.T) {
	seen := map[string]bool{}
	for range 2 {
		members := make([]SuiteTrialEvidence, 10)
		if err := suiteDistinctComparedProfile(seen, members); err != nil {
			t.Fatal(err)
		}
		if err := verifySuiteRepetitions(members); err == nil ||
			!strings.Contains(err.Error(), "lacks a source identity") {
			t.Fatalf("missing evidence waived: %v", err)
		}
	}
	members := []SuiteTrialEvidence{{ProfileSHA256: "same"}}
	if err := suiteDistinctComparedProfile(seen, members); err != nil {
		t.Fatal(err)
	}
	if err := suiteDistinctComparedProfile(seen, members); err == nil {
		t.Fatal("duplicate measured profiles accepted")
	}
}
