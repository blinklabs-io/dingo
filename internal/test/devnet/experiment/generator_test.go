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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func generatorTrace(
	t *testing.T,
	kind, thread string,
	ids []string,
	summary any,
) []byte {
	t.Helper()
	data := map[string]any{"kind": kind}
	if ids != nil {
		data["txIds"] = ids
	}
	if summary != nil {
		data["summary"] = summary
	}
	raw, err := json.Marshal(
		map[string]any{
			"at":     "2026-09-22T21:53:41.515994309Z",
			"ns":     "Benchmark",
			"thread": thread,
			"data":   data,
		},
	)
	require.NoError(t, err)
	return raw
}

func TestGeneratorScriptBindsEveryActualNtNDestination(t *testing.T) {
	t.Parallel()
	raw := []byte(
		`[{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],1,1]}, {}, {}]},{"WaitBenchmark":[]}]`,
	)
	require.NoError(t, verifyGeneratorScriptTarget(raw, "127.0.0.1:5101"))
	require.ErrorContains(
		t,
		verifyGeneratorScriptTarget(raw, "127.0.0.1:5102"),
		"destination",
	)
	multiple := strings.Replace(
		string(raw),
		`"port":5101}`,
		`"port":5101},{"addr":"127.0.0.1","port":5102}`,
		1,
	)
	require.ErrorContains(
		t,
		verifyGeneratorScriptTarget([]byte(multiple), "127.0.0.1:5101"),
		"destination",
	)
	require.ErrorContains(
		t,
		verifyGeneratorScriptTarget(
			[]byte(`[{"WaitBenchmark":[]}]`),
			"127.0.0.1:5101",
		),
		"no verified",
	)
}

func TestReferenceGeneratorReconcilesActiveHooksAcrossThreads(t *testing.T) {
	t.Parallel()
	a, b, c, d := fmt.Sprintf(
		"%064x",
		1,
	), fmt.Sprintf(
		"%064x",
		2,
	), fmt.Sprintf(
		"%064x",
		3,
	), fmt.Sprintf(
		"%064x",
		4,
	)
	var capture GeneratorCapture
	feed := func(kind, thread string, ids []string) *GeneratorEvent {
		e, err := capture.Observe(generatorTrace(t, kind, thread, ids, nil))
		require.NoError(t, err)
		return e
	}
	feed("SubmissionClientReplyTxIds", "worker-a", []string{a, b})
	feed("SubmissionClientReplyTxIds", "worker-b", []string{c, d})
	feed("SubmissionClientUnAcked", "worker-a", []string{a, b})
	feed("SubmissionClientUnAcked", "worker-b", []string{c})
	pulledA := feed("TraceBenchTxSubServReq", "worker-a", []string{a, b})
	pulledB := feed("TraceBenchTxSubServReq", "worker-b", []string{c, d})
	require.Equal(t, []string{a, b}, pulledA.Prepared)
	require.Equal(
		t,
		[]string{c},
		pulledB.Prepared,
		"requested unavailable IDs must not become prepared replies",
	)
	feed("TraceBenchTxSubServUnav", "worker-b", []string{d})
	summary := map[string]any{
		"ssTxSent":        3,
		"ssTxUnavailable": 1,
		"ssElapsed":       2.1,
		"ssFailures":      []string{},
	}
	e, err := capture.Observe(
		generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, summary),
	)
	require.NoError(t, err)
	require.NoError(t, capture.Verify(4, 4, 1))
	e.Summary.Sent = 9999
	require.NoError(
		t,
		capture.Verify(4, 4, 1),
		"consumer-owned events cannot mutate authoritative source accounting",
	)
	_, err = capture.Observe(
		generatorTrace(
			t,
			"SubmissionClientReplyTxIds",
			"worker-a",
			[]string{a},
			nil,
		),
	)
	require.ErrorContains(t, err, "after its summary")
}

func TestReferenceGeneratorMissingOrContradictoryEvidenceFails(t *testing.T) {
	t.Parallel()
	id := fmt.Sprintf("%064x", 1)
	for name, records := range map[string][][]byte{
		"announcement_on_different_session": {
			generatorTrace(t, "SubmissionClientReplyTxIds", "worker-a", []string{id}, nil),
			generatorTrace(t, "SubmissionClientUnAcked", "worker-b", []string{id}, nil),
			generatorTrace(t, "TraceBenchTxSubServReq", "worker-b", []string{id}, nil),
		},
		"normal_detail_omits_ids":    {generatorTrace(t, "SubmissionClientReplyTxIds", "worker", nil, nil)},
		"body_pull_without_snapshot": {generatorTrace(t, "TraceBenchTxSubServReq", "worker", []string{id}, nil)},
		"truncated_hash":             {generatorTrace(t, "SubmissionClientReplyTxIds", "worker", []string{"1234"}, nil)},
		"failed_workers":             {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": 1, "ssFailures": []string{"worker failed"}})},
		"omitted_zero_counter":       {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssElapsed": 1, "ssFailures": []string{}})},
		"negative_interval":          {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": -1, "ssFailures": []string{}})},
	} {
		t.Run(name, func(t *testing.T) {
			var c GeneratorCapture
			var err error
			for _, r := range records {
				_, err = c.Observe(r)
				if err != nil {
					break
				}
			}
			require.Error(t, err)
			require.Error(t, c.Verify(1, 1, 0))
		})
	}
	var empty GeneratorCapture
	require.Error(
		t,
		empty.Verify(1, 1, 0),
		"a clean exit with no real workload cannot establish successful setup",
	)
	var legacy GeneratorCapture
	_, err := legacy.Observe(
		generatorTrace(t, "TraceBenchTxSubStart", "worker", []string{id}, nil),
	)
	require.NoError(t, err)
	require.Error(
		t,
		legacy.Verify(1, 1, 0),
		"unused legacy stages cannot replace active announcements",
	)
	var unrelated GeneratorCapture
	e, err := unrelated.Observe(
		generatorTrace(
			t,
			"TraceBenchPlutusBudgetSummary",
			"worker",
			nil,
			map[string]any{"script": "different summary schema"},
		),
	)
	require.NoError(t, err)
	require.Nil(t, e)
}
