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

package benchci

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func referenceEventlogRecording(t *testing.T, change string) string {
	t.Helper()
	payload := ghcNativeFixture(10)
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			var plan resourcePlan
			require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
			plan.ArtifactDirectory = "/recorded/run"
			node := &plan.Nodes[0]
			node.ReferenceEventLog = &experiment.ReferenceEventLog{
				Path: "/recorded/run/node.rts.eventlog",
			}
			node.Process.Arguments = []string{
				"+RTS",
				"-T",
				"-lg",
				"-ol" + node.ReferenceEventLog.Path,
				"-RTS",
			}
			node.Process.Environment = []string{"GHCRTS="}
			var process struct {
				Identity experiment.ProcessIdentity `json:"identity"`
				Spec     experiment.ProcessSpec     `json:"spec"`
			}
			require.NoError(t, json.Unmarshal(rows[1].Data, &process))
			process.Spec = node.Process
			process.Identity.Arguments = append(
				[]string{node.Process.Executable},
				node.Process.Arguments...)
			var err error
			rows[0].Data, err = json.Marshal(plan)
			require.NoError(t, err)
			rows[1].Data, err = json.Marshal(process)
			require.NoError(t, err)
			for i := range rows {
				if rows[i].Kind == "resource.sample" {
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(rows[i].Data, &sample))
					sample.Identity = process.Identity
					rows[i].Data, err = json.Marshal(sample)
					require.NoError(t, err)
				}
			}
			artifact := experiment.ReferenceEventLogArtifact{
				Plan:     *node.ReferenceEventLog,
				Identity: process.Identity,
				File: experiment.RawArtifact{
					Artifact:     "node.rts.eventlog",
					Bytes:        int64(len(payload)),
					StoredBytes:  int64(len(payload)),
					SHA256:       resourceFixtureHash(payload),
					StoredSHA256: resourceFixtureHash(payload),
					Compression:  "none",
					Complete:     true,
				},
			}
			switch change {
			case "missing":
				return rows
			case "identity":
				artifact.Identity.PID++
			case "path":
				artifact.File.Artifact = "../node.rts.eventlog"
			case "digest":
				artifact.File.SHA256 = strings.Repeat("0", 64)
				artifact.File.StoredSHA256 = artifact.File.SHA256
			case "incomplete":
				artifact.File.Complete = false
			case "bytes":
				artifact.File.Bytes++
			case "compression":
				artifact.File.Compression = "gzip"
			}
			data, err := json.Marshal(artifact)
			require.NoError(t, err)
			row := experiment.Record{
				Source:  "node",
				Session: 1,
				Kind:    "reference.eventlog.final",
				Data:    data,
			}
			if change == "generation" {
				row.Session++
			}
			rows = append(rows, row)
			if change == "duplicate" {
				rows = append(rows, row)
			}
			return rows
		},
	)
	if change == "file corruption" {
		payload[0] = 'X'
	}
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, "node.rts.eventlog"),
			payload,
			0o600,
		),
	)
	return directory
}

func TestRecordedReferenceEventLogVerifiesRelocatedNativeArtifact(
	t *testing.T,
) {
	t.Parallel()
	result, err := ReadResourceRecording(referenceEventlogRecording(t, ""))
	require.NoError(t, err)
	require.NotNil(t, result.Nodes[0].ReferenceEventLog)
	require.EqualValues(
		t,
		len(ghcNativeFixture(10)),
		result.Nodes[0].ReferenceEventLog.File.Bytes,
	)
	require.NotNil(t, result.Nodes[0].GHCCollections)
	require.Equal(t, uint64(1), result.Nodes[0].GHCCollections.MajorCollections)
	require.Len(t, result.Nodes[0].GHCTimings, 2)
	require.NotEmpty(t, result.Nodes[0].GHCTimings[0].Unavailable)
	require.Len(t, result.Nodes[0].GHCSnapshotLiveData, 1)
	require.EqualValues(
		t,
		4096,
		result.Nodes[0].GHCSnapshotLiveData[0].LiveBytes,
	)
	require.Equal(
		t,
		"unqualified",
		result.Nodes[0].GHCSnapshotLiveData[0].SnapshotRelation,
	)
	require.Equal(
		t,
		"/recorded/run/node.rts.eventlog",
		result.Nodes[0].ReferenceEventLog.Plan.Path,
	)
}

func TestRecordedReferenceEventLogRejectsMissingOrSubstitutedSource(
	t *testing.T,
) {
	t.Parallel()
	for _, change := range []string{"missing", "identity", "path", "digest", "incomplete", "bytes", "compression", "generation", "duplicate", "file corruption"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			_, err := ReadResourceRecording(
				referenceEventlogRecording(t, change),
			)
			require.Error(t, err)
		})
	}
}
