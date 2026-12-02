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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIOAnalysisPlanRequiresPinnedDeclaredReferenceReport(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "locli-report.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"cdfMetric":{}}`), 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	plan := IOAnalysisPlan{
		SourceRevision:        IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}

	require.NoError(t, plan.Validate(map[string]string{path: digest}))
	require.NoError(
		t,
		plan.Validate(nil),
		"the artifact writer rechecks the digest",
	)
	require.ErrorContains(
		t,
		plan.Validate(map[string]string{path: "different"}),
		"not a declared trial input",
	)
	require.NoError(t, os.WriteFile(path, []byte("changed"), 0o600))
	require.ErrorContains(t, plan.Validate(nil), "digest mismatch")
}

func TestIOAnalysisPlanRejectsIncompleteIdentity(t *testing.T) {
	t.Parallel()
	plan := IOAnalysisPlan{SourceRevision: IOProfileSourceRevision}
	require.ErrorContains(
		t,
		plan.Validate(nil),
		"lacks a pinned reference report",
	)
	plan.ReferenceReport = "relative.json"
	plan.ReferenceReportSHA256 = "digest"
	require.ErrorContains(
		t,
		plan.Validate(nil),
		"lacks a pinned reference report",
	)
	plan.SourceRevision = "main"
	require.ErrorContains(
		t,
		plan.Validate(nil),
		"lacks a pinned reference report",
	)
}
