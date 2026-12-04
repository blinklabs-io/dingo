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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

const referenceAdmissionConfig = `{"TxSubmissionInitDelay":0,"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Info","backends":["Stdout MachineFormat"]},"TxSubmission.TxInbound":{"severity":"Debug"}}}`

func TestReferenceAdmissionConfigurationBindsActualCommandAndTracePolicy(t *testing.T) {
	t.Parallel()
	config := ReferenceTxConfiguration{
		Path: "/network/reference.json",
		JSON: []byte(referenceAdmissionConfig),
	}
	hash := sha256.Sum256(config.JSON)
	process := ProcessSpec{
		Arguments:  []string{"run", "--config", config.Path},
		InputFiles: map[string]string{config.Path: hex.EncodeToString(hash[:])},
	}
	require.NoError(t, config.Validate(process))
	process.Arguments = []string{"run", "--config", "/other.json"}
	require.Error(t, config.Validate(process))
	process.Arguments = []string{"run", "--config", config.Path}
	for _, arguments := range [][]string{
		{"run", "--config", config.Path, "--config", "/other.json"},
		{"run", "--config", config.Path, "--config=/other.json"},
		{"run", "--config", config.Path, "--config"},
	} {
		process.Arguments = arguments
		require.Error(t, config.Validate(process))
	}
	process.Arguments = []string{"run", "--config", config.Path}
	process.InputFiles[config.Path] = "wrong digest"
	require.Error(t, config.Validate(process))
}

func TestReferenceAdmissionConfigurationBindsForwarderIdentity(t *testing.T) {
	t.Parallel()
	raw := []byte(`{
  "TxSubmissionInitDelay": 0,
  "TxSubmissionLogicVersion": "TxSubmissionLogicV1",
  "UseTraceDispatcher": true,
  "TraceOptionNodeName": "reference-0",
  "TraceOptionResourceFrequency": 1000,
  "TraceOptionForwarder": {"queueSize": 192},
  "TraceOptions": {
    "": {
      "detail": "DDetailed",
      "severity": "Info",
      "backends": ["Stdout MachineFormat", "EKGBackend", "Forwarder"]
    },
    "TxSubmission.TxInbound": {"severity": "Debug"}
  }
}`)
	config := ReferenceTxConfiguration{
		Path: "/network/reference.json", JSON: raw, TraceForwarding: true,
	}
	hash := sha256.Sum256(raw)
	process := ProcessSpec{
		Name: "reference-0", Arguments: []string{"run", "--config", config.Path},
		InputFiles: map[string]string{config.Path: hex.EncodeToString(hash[:])},
	}
	require.NoError(t, config.Validate(process))

	process.Name = "reference-1"
	require.ErrorContains(t, config.Validate(process), "forwarding configuration")
}

func TestReferenceAdmissionConfigurationRejectsDifferentLogicAndFilteredVerdicts(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		`{"UseTraceDispatcher":true,"TraceOptions":{}}`,
		`{"TxSubmissionLogicVersion":"TxSubmissionLogicV2","UseTraceDispatcher":true,"TraceOptions":{}}`,
		`{"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":false,"TraceOptions":{}}`,
		`{"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Debug","backends":["Stdout MachineFormat"]},"TxSubmission.TxInbound.RejectedFromMempool":{"severity":"Error"}}}`,
		`{"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DNormal","severity":"Debug","backends":["Stdout MachineFormat"]}}}`,
		`{"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Debug","backends":["Stdout MachineFormat"],"maxFrequency":1}}}`,
	} {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			config := ReferenceTxConfiguration{Path: "/network/reference.json", JSON: []byte(raw)}
			hash := sha256.Sum256(config.JSON)
			process := ProcessSpec{
				Arguments:  []string{"run", "--config", config.Path},
				InputFiles: map[string]string{config.Path: hex.EncodeToString(hash[:])},
			}
			require.Error(t, config.Validate(process))
		})
	}
}

func TestReferenceAdmissionConfigurationRequiresZeroSubmissionInitDelay(
	t *testing.T,
) {
	t.Parallel()
	for name, value := range map[string]string{
		"missing":    "",
		"null":       `null`,
		"string":     `"0"`,
		"fractional": `0.5`,
		"negative":   `-1`,
		"positive":   `1`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var fields map[string]json.RawMessage
			require.NoError(
				t,
				json.Unmarshal([]byte(referenceAdmissionConfig), &fields),
			)
			if value == "" {
				delete(fields, "TxSubmissionInitDelay")
			} else {
				fields["TxSubmissionInitDelay"] = json.RawMessage(value)
			}
			raw, err := json.Marshal(fields)
			require.NoError(t, err)
			config := ReferenceTxConfiguration{
				Path: "/network/reference.json",
				JSON: raw,
			}
			hash := sha256.Sum256(raw)
			process := ProcessSpec{
				Arguments: []string{"run", "--config", config.Path},
				InputFiles: map[string]string{
					config.Path: hex.EncodeToString(hash[:]),
				},
			}
			require.ErrorContains(
				t,
				config.Validate(process),
				"TxSubmissionInitDelay",
			)
		})
	}
}
