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
	"errors"
	"fmt"
	"path/filepath"
)

const IOProfileSourceRevision = "a50e4069858cdd53c5dee0d56e3c443943c0390d"

var ioProfileFamilies = map[string]bool{
	"empty":        true,
	"miniature":    true,
	"forge-stress": true,
	"plutuscall":   true,
	"k3":           true,
	"model":        true,
	"scenario":     true,
	"legacy":       true,
	"scaling":      true,
	"cloud":        true,
}

var ioProfileRequiredInputs = []string{
	"resolved-profile",
	"genesis",
	"protocol-parameters",
	"topology",
	"dataset",
	"generator",
	"filters",
	"snapshot-policy",
	"node-configuration",
}

// IOProfileInput records whether a resolved profile input applies to this
// trial. Applied inputs name byte-exact artifacts already owned by a declared
// process; a non-applicable input carries the profile-specific reason instead.
type IOProfileInput struct {
	Disposition string `json:"disposition"`
	Path        string `json:"path,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

// IOProfileNodeSettings retains effective settings that otherwise disappear
// behind preparer defaults. RuntimeOptions must be present even when empty.
type IOProfileNodeSettings struct {
	TransactionSubmissionStartupNS *int64   `json:"transaction_submission_startup_ns"`
	StorageBackend                 string   `json:"storage_backend"`
	RuntimeOptions                 []string `json:"runtime_options"`
	TracingMode                    string   `json:"tracing_mode"`
	SnapshotPolicy                 string   `json:"snapshot_policy"`
}

// IOProfileResolution binds a measured trial to one resolved profile from the
// pinned reference registry. It does not infer applicability from profile
// names or replace artifacts with preparer defaults.
type IOProfileResolution struct {
	SourceRevision    string                           `json:"source_revision"`
	Name              string                           `json:"name"`
	Family            string                           `json:"family"`
	MeasurementNS     int64                            `json:"measurement_ns"`
	Inputs            map[string]IOProfileInput        `json:"inputs"`
	ArtifactRevisions map[string]string                `json:"artifact_revisions"`
	NodeSettings      map[string]IOProfileNodeSettings `json:"node_settings"`
}

// Validate checks that a profile identity is complete, matches the measured
// window and refers only to checksummed inputs already declared by processes.
func (p IOProfileResolution) Validate(
	measurementNS int64,
	eligibleNodes []string,
	declaredInputs map[string]string,
) error {
	if p.SourceRevision != IOProfileSourceRevision || p.Name == "" ||
		!ioProfileFamilies[p.Family] {
		return errors.New("unknown or unpinned IO profile identity")
	}
	if p.MeasurementNS <= 0 || p.MeasurementNS != measurementNS {
		return errors.New("IO profile duration differs from the measured window")
	}
	if len(p.ArtifactRevisions) == 0 {
		return errors.New("IO profile lacks artifact revisions")
	}
	for name, revision := range p.ArtifactRevisions {
		if name == "" || revision == "" {
			return errors.New("IO profile contains an incomplete artifact revision")
		}
	}
	for _, name := range ioProfileRequiredInputs {
		input, ok := p.Inputs[name]
		if !ok {
			return fmt.Errorf("IO profile lacks %s applicability", name)
		}
		if err := input.validate(name, declaredInputs); err != nil {
			return err
		}
	}
	for name, input := range p.Inputs {
		if name == "" {
			return errors.New("IO profile contains an unnamed input")
		}
		if err := input.validate(name, declaredInputs); err != nil {
			return err
		}
	}
	wanted := make(map[string]bool, len(eligibleNodes))
	for _, name := range eligibleNodes {
		wanted[name] = true
		settings, ok := p.NodeSettings[name]
		if !ok {
			return fmt.Errorf("IO profile lacks effective settings for %s", name)
		}
		if err := settings.validate(); err != nil {
			return fmt.Errorf("IO profile settings for %s: %w", name, err)
		}
	}
	for name := range p.NodeSettings {
		if !wanted[name] {
			return fmt.Errorf("IO profile settings name unmeasured node %s", name)
		}
	}
	return nil
}

func (i IOProfileInput) validate(
	name string,
	declaredInputs map[string]string,
) error {
	switch i.Disposition {
	case "artifact":
		if !filepath.IsAbs(i.Path) || i.SHA256 == "" || i.Reason != "" {
			return fmt.Errorf("IO profile input %s lacks an absolute artifact identity", name)
		}
		if declaredInputs[i.Path] != i.SHA256 {
			return fmt.Errorf("IO profile input %s is not a declared process input", name)
		}
		digest, err := FileSHA256(i.Path)
		if err != nil {
			return fmt.Errorf("IO profile input %s: %w", name, err)
		}
		if digest != i.SHA256 {
			return fmt.Errorf("IO profile input %s digest mismatch", name)
		}
	case "not-applicable":
		if i.Path != "" || i.SHA256 != "" || i.Reason == "" {
			return fmt.Errorf("IO profile input %s lacks an explicit non-applicability reason", name)
		}
	default:
		return fmt.Errorf("IO profile input %s has an unknown disposition", name)
	}
	return nil
}

func (s IOProfileNodeSettings) validate() error {
	if s.TransactionSubmissionStartupNS == nil ||
		*s.TransactionSubmissionStartupNS < 0 ||
		s.StorageBackend == "" || s.RuntimeOptions == nil ||
		s.TracingMode == "" || s.SnapshotPolicy == "" {
		return errors.New("incomplete effective node settings")
	}
	return nil
}
