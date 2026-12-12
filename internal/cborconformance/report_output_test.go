// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"cmp"
	"os"
	"testing"
)

// TestWriteConformanceReport writes the Conway CBOR decoding report the
// release workflow publishes. It does nothing unless DINGO_CONFORMANCE_OUTPUT
// is set, and the report is kept even when it records failures.
// DINGO_CONFORMANCE_ERA selects which era's test writes the report; it
// defaults to conway.
func TestWriteConformanceReport(t *testing.T) {
	t.Parallel()
	writeConformanceReport(t, EraConway)
}

// TestWriteDijkstraConformanceReport writes the Dijkstra counterpart of
// TestWriteConformanceReport when DINGO_CONFORMANCE_ERA is dijkstra.
func TestWriteDijkstraConformanceReport(t *testing.T) {
	t.Parallel()
	writeConformanceReport(t, EraDijkstra)
}

func writeConformanceReport(t *testing.T, era Era) {
	t.Helper()
	output := os.Getenv("DINGO_CONFORMANCE_OUTPUT")
	if output == "" {
		t.Skip("DINGO_CONFORMANCE_OUTPUT is not set")
	}
	// One set of variables describes one corpus, so only the selected era's
	// test may read it.
	if selected := Era(
		cmp.Or(os.Getenv("DINGO_CONFORMANCE_ERA"), string(EraConway)),
	); selected != era {
		t.Skipf("DINGO_CONFORMANCE_ERA selects %s", selected)
	}
	dataset := os.Getenv("DINGO_CONFORMANCE_INPUT")
	datasetCommit := os.Getenv("DINGO_CONFORMANCE_REVISION")
	implementationCommit := os.Getenv("DINGO_CONFORMANCE_IMPLEMENTATION_COMMIT")
	if dataset == "" || datasetCommit == "" || implementationCommit == "" {
		t.Fatal(
			"DINGO_CONFORMANCE_INPUT, DINGO_CONFORMANCE_REVISION and " +
				"DINGO_CONFORMANCE_IMPLEMENTATION_COMMIT are required",
		)
	}
	report, err := GenerateReport(
		era,
		dataset,
		datasetCommit,
		implementationCommit,
	)
	if err != nil {
		t.Fatalf("generate report: %v", err)
	}
	if err := WriteReport(output, report); err != nil {
		t.Fatalf("write report: %v", err)
	}
	failures := 0
	for sample, result := range report.Results {
		if result != "" {
			failures++
			t.Logf("%s: %s", sample, result)
		}
	}
	if failures > 0 {
		t.Errorf("%d failures across %d samples", failures, len(report.Results))
	}
}
