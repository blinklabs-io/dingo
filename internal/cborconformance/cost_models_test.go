// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

const (
	// {1: [1, 2], 0: [3]} as written, and as the reference re-encodes it.
	costModelsUnsorted = "a2" + "01820102" + "008103"
	costModelsSorted   = "a2" + "008103" + "01820102"
	// A Shelley testnet reward account with an all-zero key hash.
	testRewardAccount = "581de0" +
		"00000000000000000000000000000000000000000000000000000000"
	// An anchor: ["a", 32 zero bytes].
	testAnchor = "826161" + "5820" +
		"0000000000000000000000000000000000000000000000000000000000000000"
)

func parameterUpdateHex(costModels string) string {
	return "a1" + "12" + costModels
}

func parameterChangeHex(costModels string) string {
	return "84" + "00" + "f6" + parameterUpdateHex(costModels) + "f6"
}

func proposalProcedureHex(costModels string) string {
	return "84" + "1a000f4240" + testRewardAccount +
		parameterChangeHex(costModels) + testAnchor
}

// The reference re-encodes cost_models from a Haskell Map, in ascending
// language order; Dingo re-emits the order the sample was written in. The
// report must accept both as the same value wherever a parameter update
// carries cost models.
func TestGenerateReportComparesCostModelsWithoutKeyOrder(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "dijkstra")
	samples := map[string]func(string) string{
		"protocol-param-update": parameterUpdateHex,
		"gov-action":            parameterChangeHex,
		"proposal-procedure":    proposalProcedureHex,
	}
	for rule, build := range samples {
		writeCorpusFile(
			t,
			corpus,
			rule+"/valid/valid.input.cbor",
			mustHex(t, build(costModelsUnsorted)),
		)
		writeCorpusFile(
			t,
			corpus,
			rule+"/valid/valid.expected.cbor",
			mustHex(t, build(costModelsSorted)),
		)
	}

	report := testReport(t, EraDijkstra, corpus)

	for rule := range samples {
		requireResult(t, report, rule+"/valid/valid.input.cbor", "")
	}
}

// Only the cost-model map is order-free. Key order is observable in Cardano,
// so a parameter update whose own entries are in a different order still
// differs from the expected output.
func TestGenerateReportKeepsParameterUpdateKeyOrder(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "dijkstra")
	// {1: 5, 0: 4} as written, {0: 4, 1: 5} as expected.
	writeCorpusFile(
		t,
		corpus,
		"protocol-param-update/valid/valid.input.cbor",
		mustHex(t, "a2"+"0105"+"0004"),
	)
	writeCorpusFile(
		t,
		corpus,
		"protocol-param-update/valid/valid.expected.cbor",
		mustHex(t, "a2"+"0004"+"0105"),
	)

	report := testReport(t, EraDijkstra, corpus)

	requireFailure(
		t,
		report,
		"protocol-param-update/valid/valid.input.cbor",
		encodeCategory,
		"re-encoding differs from the expected output",
	)
}

func TestOrderCostModels(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		rule  string
		input string
		want  string
	}{
		{
			name:  "parameter update",
			rule:  "protocol-param-update",
			input: parameterUpdateHex(costModelsUnsorted),
			want:  parameterUpdateHex(costModelsSorted),
		},
		{
			name:  "parameter change action",
			rule:  "gov-action",
			input: parameterChangeHex(costModelsUnsorted),
			want:  parameterChangeHex(costModelsSorted),
		},
		{
			name:  "proposal procedure",
			rule:  "proposal-procedure",
			input: proposalProcedureHex(costModelsUnsorted),
			want:  proposalProcedureHex(costModelsSorted),
		},
		{
			// Language 24 needs a two-byte key; it sorts after 23.
			name:  "multi-byte language key",
			rule:  "protocol-param-update",
			input: parameterUpdateHex("a2" + "181880" + "1780"),
			want:  parameterUpdateHex("a2" + "1780" + "181880"),
		},
		{
			name:  "rule without cost models",
			rule:  "credential",
			input: parameterUpdateHex(costModelsUnsorted),
			want:  parameterUpdateHex(costModelsUnsorted),
		},
		{
			// [6, nil] is an info action, not a parameter change.
			name:  "other governance action",
			rule:  "gov-action",
			input: "8206f6",
			want:  "8206f6",
		},
		{
			// Key 18 of a map nested elsewhere is not cost_models.
			name:  "parameter update without cost models",
			rule:  "protocol-param-update",
			input: "a2" + "0105" + "0004",
			want:  "a2" + "0105" + "0004",
		},
		{
			name:  "cost models that are not a map",
			rule:  "protocol-param-update",
			input: "a1" + "12" + "80",
			want:  "a1" + "12" + "80",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			input := mustHex(t, test.input)
			original := bytes.Clone(input)
			got := orderCostModels(test.rule, input)
			if want := mustHex(t, test.want); !bytes.Equal(got, want) {
				t.Fatalf(
					"orderCostModels(%s, %s) = %x, want %x",
					test.rule,
					test.input,
					got,
					want,
				)
			}
			if !bytes.Equal(input, original) {
				t.Fatalf("orderCostModels modified its input to %x", input)
			}
		})
	}
}

func TestOrderCostModelsKeepsDuplicateLanguages(t *testing.T) {
	t.Parallel()
	// {1: [], 0: [], 1: [1]}: duplicates are content, so both entries for
	// language 1 stay, in the order they were written.
	input := mustHex(t, parameterUpdateHex("a3"+"0180"+"0080"+"018101"))
	got := orderCostModels("protocol-param-update", input)
	want := mustHex(t, parameterUpdateHex("a3"+"0080"+"0180"+"018101"))
	if !bytes.Equal(got, want) {
		t.Fatalf("got %x, want %x", got, want)
	}
	if strings.Count(string(got), "\x01\x81\x01") != 1 {
		t.Fatalf("duplicate language entry lost: %x", got)
	}
}
