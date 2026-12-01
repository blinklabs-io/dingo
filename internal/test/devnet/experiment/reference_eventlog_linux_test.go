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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func referenceEventLogFixture(t *testing.T) (ReferenceEventLog, ProcessSpec) {
	t.Helper()
	directory := t.TempDir()
	plan := ReferenceEventLog{
		Path: filepath.Join(directory, "reference.rts.eventlog"),
	}
	return plan, ProcessSpec{
		Name:        "reference",
		Generation:  2,
		SHA256:      strings.Repeat("a", 64),
		Environment: []string{"GHCRTS="},
		Arguments: []string{
			"run",
			"+RTS",
			"-N2",
			"-T",
			"-lg",
			"-ol" + plan.Path,
			"-RTS",
		},
	}
}

func TestReferenceEventLogRequiresExplicitNativeProfileAndOutput(t *testing.T) {
	t.Parallel()
	plan, spec := referenceEventLogFixture(t)
	require.NoError(t, plan.Validate(spec, filepath.Dir(plan.Path)))
	for _, change := range []func(*ReferenceEventLog, *ProcessSpec){
		func(p *ReferenceEventLog, _ *ProcessSpec) {
			p.Path = filepath.Join(filepath.Dir(p.Path), "other.eventlog")
		},
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Environment = nil },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Environment = []string{"GHCRTS=-l-"} },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Environment = append(s.Environment, "GHCRTS=") },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments = append(s.Arguments, "+RTS", "-lg", "-RTS") },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments = append([]string{"--RTS"}, s.Arguments...) },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments[4] = "-A1m" },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments[5] = "-l-g" },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments[6] = "-ol/other" },
		func(_ *ReferenceEventLog, s *ProcessSpec) { s.Arguments = append(s.Arguments, "-lg") },
		func(_ *ReferenceEventLog, s *ProcessSpec) {
			s.Arguments = append(s.Arguments[:7], "--nonmoving-gc", "-RTS")
		},
	} {
		p, s := plan, spec
		s.Environment = append([]string(nil), spec.Environment...)
		s.Arguments = append([]string(nil), spec.Arguments...)
		change(&p, &s)
		require.Error(t, p.Validate(s, filepath.Dir(plan.Path)))
	}
}

func TestReferenceEventLogSealsNativeBytesOnlyAfterProcessExit(t *testing.T) {
	t.Parallel()
	plan, spec := referenceEventLogFixture(t)
	require.NoError(
		t,
		os.WriteFile(plan.Path, []byte("native eventlog bytes\n"), 0o600),
	)
	process := &Process{
		Spec:     spec,
		Identity: ProcessIdentity{PID: 42, SHA256: spec.SHA256},
		cmd:      &exec.Cmd{},
		done:     make(chan struct{}),
	}
	var live bytes.Buffer
	journal := NewJournal(&live)
	require.ErrorContains(t, plan.Capture(process, journal), "still live")
	require.NoError(t, journal.Finish(nil))
	require.NoError(t, ReadJournal(&live, func(row Record) error {
		if row.Kind == "reference.eventlog.final" {
			var artifact ReferenceEventLogArtifact
			require.NoError(t, json.Unmarshal(row.Data, &artifact))
			require.False(t, artifact.File.Complete)
			require.NotEmpty(t, artifact.File.Error)
		}
		return nil
	}))
	close(process.done)
	var raw bytes.Buffer
	journal = NewJournal(&raw)
	require.NoError(t, plan.Capture(process, journal))
	require.NoError(t, journal.Finish(nil))
	count := 0
	require.NoError(t, ReadJournal(&raw, func(row Record) error {
		if row.Kind == "reference.eventlog.final" {
			count++
			var artifact ReferenceEventLogArtifact
			require.NoError(t, json.Unmarshal(row.Data, &artifact))
			require.Equal(t, "reference", row.Source)
			require.Equal(t, uint64(2), row.Session)
			require.Equal(t, process.Identity, artifact.Identity)
			require.True(t, artifact.File.Complete)
			require.Empty(t, artifact.File.Error)
			require.EqualValues(t, 22, artifact.File.Bytes)
			require.EqualValues(t, 22, artifact.File.StoredBytes)
			require.Equal(
				t,
				"e436fcd3edfb5b345cf77213140bfd5bcb03014076556329a5d30c7fac96c865",
				artifact.File.SHA256,
			)
			require.Equal(t, artifact.File.SHA256, artifact.File.StoredSHA256)
			require.Equal(t, "reference.rts.eventlog", artifact.File.Artifact)
			require.Equal(t, "none", artifact.File.Compression)
		}
		return nil
	}))
	require.Equal(t, 1, count)
	require.NoError(t, os.Remove(plan.Path))
	require.NoError(
		t,
		os.Symlink(filepath.Join(t.TempDir(), "missing"), plan.Path),
	)
	require.ErrorContains(
		t,
		plan.Capture(process, NewJournal(&bytes.Buffer{})),
		"regular",
	)
}
