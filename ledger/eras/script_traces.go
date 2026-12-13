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

package eras

import (
	"context"
	"slices"
	"sync"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type scriptTracesKey struct{}

// ScriptTraces collects the messages each redeemer's Plutus script emits with
// the trace builtin during transaction evaluation. An EvaluateTxFunc records
// into the ScriptTraces its ledger state's evaluation context carries, for
// redeemers that succeed and for those that fail.
type ScriptTraces struct {
	mu   sync.Mutex
	logs map[lcommon.RedeemerKey][]string
}

// WithScriptTraces returns a context that asks the transaction evaluation run
// under it to record its scripts' trace messages, and the ScriptTraces that
// receives them.
func WithScriptTraces(
	ctx context.Context,
) (context.Context, *ScriptTraces) {
	traces := &ScriptTraces{}
	return context.WithValue(ctx, scriptTracesKey{}, traces), traces
}

// RecordScriptTraces stores logs as the trace messages of the redeemer key
// names, replacing any recorded before, when ctx came from WithScriptTraces.
// It does nothing otherwise.
func RecordScriptTraces(
	ctx context.Context,
	key lcommon.RedeemerKey,
	logs []string,
) {
	traces, ok := ctx.Value(scriptTracesKey{}).(*ScriptTraces)
	if !ok || traces == nil {
		return
	}
	traces.mu.Lock()
	defer traces.mu.Unlock()
	if len(logs) == 0 {
		delete(traces.logs, key)
		return
	}
	if traces.logs == nil {
		traces.logs = make(map[lcommon.RedeemerKey][]string)
	}
	traces.logs[key] = slices.Clone(logs)
}

// Logs returns each redeemer's trace messages in emission order. Redeemers
// whose scripts traced nothing are absent.
func (t *ScriptTraces) Logs() map[lcommon.RedeemerKey][]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	ret := make(map[lcommon.RedeemerKey][]string, len(t.logs))
	for key, logs := range t.logs {
		ret[key] = slices.Clone(logs)
	}
	return ret
}
