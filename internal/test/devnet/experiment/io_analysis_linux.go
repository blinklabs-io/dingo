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
	"path/filepath"
)

// IOAnalysisPlan binds one stock locli report to the pinned IO source revision.
// The report is a controller input, not a Dingo logging or storage format.
type IOAnalysisPlan struct {
	SourceRevision        string `json:"source_revision"`
	ReferenceReport       string `json:"reference_report"`
	ReferenceReportSHA256 string `json:"reference_report_sha256"`
}

// Validate verifies the pinned report identity and, when supplied, its
// declaration as an input owned by the trial.
func (p IOAnalysisPlan) Validate(declaredInputs map[string]string) error {
	if p.SourceRevision != IOProfileSourceRevision ||
		!filepath.IsAbs(p.ReferenceReport) ||
		p.ReferenceReportSHA256 == "" {
		return errors.New("IO analysis plan lacks a pinned reference report")
	}
	if declaredInputs != nil &&
		declaredInputs[p.ReferenceReport] != p.ReferenceReportSHA256 {
		return errors.New("IO analysis report is not a declared trial input")
	}
	digest, err := FileSHA256(p.ReferenceReport)
	if err != nil {
		return err
	}
	if digest != p.ReferenceReportSHA256 {
		return errors.New("IO analysis report digest mismatch")
	}
	return nil
}
