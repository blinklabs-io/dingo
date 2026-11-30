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
	"bytes"
	"encoding/json"
	"errors"
)

// NativeAdmissions reads terminal submission facts, retaining the node's
// outcome semantics. A failed tx.reply or body send is not a ledger rejection.
// The caller separately verifies the complete native source with NativeCapture.
func NativeAdmissions(raw []byte) ([]AdmissionFact, error) {
	var rows []json.RawMessage
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, err
		}
	} else {
		rows = []json.RawMessage{raw}
	}
	var facts []AdmissionFact
	for _, row := range rows {
		var span nativeSpan
		if err := json.Unmarshal(row, &span); err != nil {
			return nil, err
		}
		if span.Name != "tx.admission.submission" {
			continue
		}
		attrs := make(map[string]json.RawMessage, len(span.Attributes))
		for _, a := range span.Attributes {
			attrs[a.Key] = a.Value.Value
		}
		var v AdmissionFact
		if err := json.Unmarshal(attrs["observation.source"], &v.Source); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(attrs["tx.hash"], &v.Hash); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(attrs["admission.outcome"], &v.Outcome); err != nil {
			return nil, err
		}
		id, err := nativeUint(attrs, "admission.submission")
		if err != nil || id == 0 || v.Source == "" {
			return nil, errors.New(
				"terminal native submission lacks an identity",
			)
		}
		v.Submission = id
		facts = append(facts, v)
	}
	return facts, nil
}
