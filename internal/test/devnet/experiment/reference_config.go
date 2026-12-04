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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
)

// ReferenceTxConfiguration preserves the actual configuration bytes selecting
// the reference admission logic and detailed verdict traces. The bytes must
// match the command's attested input; a caller's version label is insufficient.
type ReferenceTxConfiguration struct {
	Path            string `json:"path"`
	JSON            []byte `json:"json"`
	TraceForwarding bool   `json:"trace_forwarding,omitempty"`
}

// Validate requires explicit V1 selection and unthrottled detailed machine
// output for every admission boundary. The process verifier separately checks
// the live file against InputFiles before launching or attaching the daemon.
func (c ReferenceTxConfiguration) Validate(process ProcessSpec) error {
	hash := sha256.Sum256(c.JSON)
	if !filepath.IsAbs(c.Path) || process.InputFiles[c.Path] != hex.EncodeToString(hash[:]) {
		return errors.New("reference admission configuration is not an attested command input")
	}
	configurationArgument := false
	for i, argument := range process.Arguments {
		if strings.HasPrefix(argument, "--config=") {
			return errors.New("reference admission requires one literal --config argument")
		}
		if argument == "--config" {
			if configurationArgument || i+1 >= len(process.Arguments) ||
				process.Arguments[i+1] != c.Path {
				return errors.New("reference admission has ambiguous configuration arguments")
			}
			configurationArgument = true
		}
	}
	if !configurationArgument {
		return errors.New("reference admission configuration is not selected by the daemon")
	}
	var config struct {
		SubmissionInitDelay json.RawMessage                       `json:"TxSubmissionInitDelay"`
		Logic               string                                `json:"TxSubmissionLogicVersion"`
		Dispatcher          bool                                  `json:"UseTraceDispatcher"`
		Options             map[string]map[string]json.RawMessage `json:"TraceOptions"`
		NodeName            string                                `json:"TraceOptionNodeName"`
		ResourceFrequency   uint64                                `json:"TraceOptionResourceFrequency"`
		Forwarder           struct {
			QueueSize uint64 `json:"queueSize"`
		} `json:"TraceOptionForwarder"`
	}
	if err := json.Unmarshal(c.JSON, &config); err != nil {
		return err
	}
	var submissionInitDelay int64
	if len(config.SubmissionInitDelay) == 0 ||
		bytes.Equal(bytes.TrimSpace(config.SubmissionInitDelay), []byte("null")) ||
		json.Unmarshal(config.SubmissionInitDelay, &submissionInitDelay) != nil ||
		submissionInitDelay != 0 {
		return errors.New("reference TxSubmissionInitDelay must be numeric zero")
	}
	if config.Logic != "TxSubmissionLogicV1" || !config.Dispatcher {
		return errors.New("reference admission requires explicit V1 logic and trace dispatcher")
	}
	wantBackends := []string{"Stdout MachineFormat"}
	if c.TraceForwarding {
		wantBackends = append(wantBackends, "EKGBackend", "Forwarder")
		if config.NodeName != process.Name ||
			config.ResourceFrequency != 1000 || config.Forwarder.QueueSize != 192 {
			return errors.New(
				"reference admission forwarding configuration is incomplete",
			)
		}
	}
	for _, suffix := range []string{"Collected", "Processed", "AddedToMempool", "RejectedFromMempool", "Terminated"} {
		namespace := "TxSubmission.TxInbound." + suffix
		severity, detail := "", ""
		var backends []string
		parts := strings.Split(namespace, ".")
		for i := 0; i <= len(parts); i++ {
			prefix := strings.Join(parts[:i], ".")
			for key, raw := range config.Options[prefix] {
				switch key {
				case "severity":
					if err := json.Unmarshal(raw, &severity); err != nil {
						return err
					}
				case "detail":
					if err := json.Unmarshal(raw, &detail); err != nil {
						return err
					}
				case "backends":
					if err := json.Unmarshal(raw, &backends); err != nil {
						return err
					}
				default:
					return errors.New(
						"reference admission trace policy contains an unverified filter or limiter",
					)
				}
			}
		}
		if severity != "Debug" || detail != "DDetailed" ||
			!slices.Equal(backends, wantBackends) {
			return errors.New("reference admission does not retain every detailed machine boundary")
		}
	}
	return nil
}
