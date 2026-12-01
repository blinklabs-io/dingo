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
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func streamFixture(
	t *testing.T,
	j *Journal,
	directory, source string,
	session uint64,
	raw []byte,
	edit func(*[]Frame, *RawArtifact),
) {
	t.Helper()
	var index, stored bytes.Buffer
	framer := NewJournal(&index)
	require.NoError(t, CaptureStream(
		bytes.NewReader(raw), io.Discard, framer, source, session, nil,
	))
	require.NoError(t, framer.Finish(nil))
	var frames []Frame
	require.NoError(t, ReadJournal(&index, func(row Record) error {
		var frame Frame
		if err := json.Unmarshal(row.Data, &frame); err != nil {
			return err
		}
		frames = append(frames, frame)
		return nil
	}))
	z := gzip.NewWriter(&stored)
	_, err := z.Write(raw)
	require.NoError(t, err)
	require.NoError(t, z.Close())
	dot := strings.LastIndexByte(source, '.')
	require.Positive(t, dot)
	name, suffix := source[:dot], source[dot+1:]
	artifact := RawArtifact{
		Artifact: name + "." + strconv.FormatUint(
			session,
			10,
		) + "." + suffix + ".raw.gz",
		Bytes: int64(len(raw)), StoredBytes: int64(stored.Len()),
		SHA256: fixtureDigest(raw), StoredSHA256: fixtureDigest(stored.Bytes()),
		Complete: true, Compression: "gzip",
	}
	require.NoError(t, os.WriteFile(
		filepath.Join(directory, artifact.Artifact), stored.Bytes(), 0o600,
	))
	if edit != nil {
		edit(&frames, &artifact)
	}
	for _, frame := range frames {
		require.NoError(
			t,
			j.Append(source, session, "stream.frame", time.Time{}, frame),
		)
	}
	if artifact.Artifact != "" {
		require.NoError(
			t,
			j.Append(source, session, "stream.final", time.Now(), artifact),
		)
	}
}

func fixtureDigest(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func completedStreamFixture(
	t *testing.T,
	raw []byte,
	edit func(*[]Frame, *RawArtifact),
) string {
	t.Helper()
	directory := t.TempDir()
	j, file, err := OpenJournal(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	streamFixture(t, j, directory, "node.stdout", 1, raw, edit)
	streamFixture(t, j, directory, "node.stderr", 1, nil, nil)
	require.NoError(
		t,
		j.Append(
			"node",
			1,
			"resource.sample",
			time.Time{},
			map[string]int{"value": 7},
		),
	)
	require.NoError(t, FinishRecording(j, file, directory, nil, nil))
	return directory
}

func TestRecordedStreamsReplayExactNativeExports(t *testing.T) {
	t.Parallel()
	rows := capturedClockRecords(t)
	raw := []byte("ordinary text with {braces}\n")
	for _, row := range rows {
		raw = append(raw, row...)
		raw = append(raw, '\n')
	}
	raw = append(raw, []byte("last unterminated text")...)
	directory := completedStreamFixture(t, raw, nil)
	var replayed []json.RawMessage
	var native NativeCapture
	var resources, streams int
	require.NoError(
		t,
		ReadCompletedStreams(
			directory,
			func(row Record, frame *JSONRecord) error {
				switch row.Kind {
				case "resource.sample":
					resources++
				case "stream.final":
					streams++
				}
				if frame != nil {
					require.Equal(t, "node.stdout", row.Source)
					require.EqualValues(t, 1, row.Session)
					require.Equal(t, "node.1.stdout.raw.gz", frame.Artifact)
					replayed = append(replayed, bytes.Clone(frame.Raw))
					return native.Observe(frame.Raw)
				}
				return nil
			},
		),
	)
	require.Equal(
		t,
		rows,
		replayed,
		"the original pretty SDK exports survive byte for byte",
	)
	require.NoError(t, native.Verify())
	require.Equal(t, 1, resources)
	require.Equal(
		t,
		2,
		streams,
		"empty stderr still requires a complete sealed artifact",
	)
	wantErr := errors.New("reducer failure")
	require.ErrorIs(
		t,
		ReadCompletedStreams(directory, func(Record, *JSONRecord) error {
			return wantErr
		}),
		wantErr,
	)
}

func TestRecordedStreamsRejectIncompleteOrAlteredEvidence(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*[]Frame, *RawArtifact){
		"missing finalizer":     func(_ *[]Frame, a *RawArtifact) { a.Artifact = "" },
		"missing frame":         func(f *[]Frame, _ *RawArtifact) { *f = (*f)[1:] },
		"duplicate frame":       func(f *[]Frame, _ *RawArtifact) { *f = append(*f, (*f)[0]) },
		"wrong extent":          func(f *[]Frame, _ *RawArtifact) { (*f)[0].Bytes++ },
		"wrong offset":          func(f *[]Frame, _ *RawArtifact) { (*f)[0].Offset++ },
		"wrong frame digest":    func(f *[]Frame, _ *RawArtifact) { (*f)[0].SHA256 = strings.Repeat("f", 64) },
		"wrong JSON flag":       func(f *[]Frame, _ *RawArtifact) { (*f)[0].JSON = false },
		"path escape":           func(_ *[]Frame, a *RawArtifact) { a.Artifact = "../" + a.Artifact },
		"wrong source artifact": func(_ *[]Frame, a *RawArtifact) { a.Artifact = "other.1.stdout.raw.gz" },
		"incomplete":            func(_ *[]Frame, a *RawArtifact) { a.Complete = false },
		"capture failure":       func(_ *[]Frame, a *RawArtifact) { a.Error = "capture failed" },
		"wrong raw length":      func(_ *[]Frame, a *RawArtifact) { a.Bytes++ },
		"wrong stored length":   func(_ *[]Frame, a *RawArtifact) { a.StoredBytes++ },
		"wrong raw digest":      func(_ *[]Frame, a *RawArtifact) { a.SHA256 = strings.Repeat("f", 64) },
		"wrong stored digest":   func(_ *[]Frame, a *RawArtifact) { a.StoredSHA256 = strings.Repeat("f", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			directory := completedStreamFixture(
				t,
				[]byte("{\"value\":7}\ntrailing text\n"),
				edit,
			)
			require.Error(t, ReadCompletedStreams(directory, nil))
		})
	}
	for _, name := range []string{"missing receipt", "missing artifact", "truncated gzip", "changed gzip", "extra gzip tail"} {
		t.Run(name, func(t *testing.T) {
			directory := completedStreamFixture(
				t,
				[]byte("{\"value\":7}\n"),
				nil,
			)
			path := filepath.Join(directory, "node.1.stdout.raw.gz")
			switch name {
			case "missing receipt":
				require.NoError(
					t,
					os.Remove(
						filepath.Join(directory, "execution.complete.json"),
					),
				)
			case "missing artifact":
				require.NoError(t, os.Remove(path))
			default:
				raw, err := os.ReadFile(path)
				require.NoError(t, err)
				switch name {
				case "truncated gzip":
					raw = raw[:len(raw)-1]
				case "changed gzip":
					raw[4] ^= 1 // Valid gzip with a changed header and unchanged payload.
				case "extra gzip tail":
					raw = append(raw, 1)
				}
				require.NoError(t, os.WriteFile(path, raw, 0o600))
			}
			require.Error(t, ReadCompletedStreams(directory, nil))
		})
	}
}

func TestRecordedStreamsReplayActualCommandCapture(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	j, file, err := OpenJournal(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	spec := fixtureSpec(t)
	spec.Environment = append(spec.Environment, "DINGO_EXPERIMENT_FINITE=1")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	child, err := StartCommand(ctx, spec, directory, j, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(
			context.WithoutCancel(t.Context()),
			20*time.Second,
		)
		defer cancel()
		require.NoError(t, child.Stop(stop))
	})
	require.NoError(t, child.Wait(ctx))
	require.NoError(t, child.Stop(ctx))
	require.NoError(t, FinishRecording(j, file, directory, nil, nil))
	var finite int
	require.NoError(
		t,
		ReadCompletedStreams(
			directory,
			func(_ Record, frame *JSONRecord) error {
				if frame != nil {
					require.Equal(t, `{"finite":true}`, string(frame.Raw))
					finite++
				}
				return nil
			},
		),
	)
	require.Equal(t, 1, finite)
}

func TestRecordedStreamsKeepSourceGenerationsSeparate(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	j, file, err := OpenJournal(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	streamFixture(
		t,
		j,
		directory,
		"producer.a.stdout",
		1,
		[]byte(`{"generation":1}`),
		nil,
	)
	streamFixture(
		t,
		j,
		directory,
		"producer.a.stdout",
		2,
		[]byte(`{"generation":2}`),
		nil,
	)
	require.NoError(t, FinishRecording(j, file, directory, nil, nil))
	var generations []uint64
	require.NoError(
		t,
		ReadCompletedStreams(
			directory,
			func(row Record, frame *JSONRecord) error {
				if frame != nil {
					generations = append(generations, row.Session)
					require.Equal(
						t,
						`{"generation":`+strconv.FormatUint(
							row.Session,
							10,
						)+`}`,
						string(frame.Raw),
					)
				}
				return nil
			},
		),
	)
	require.Equal(t, []uint64{1, 2}, generations)
}

func TestRecordedStreamsRejectRepeatedFinalizationAndLateFrames(t *testing.T) {
	t.Parallel()
	for _, lateFrame := range []bool{false, true} {
		t.Run(strconv.FormatBool(lateFrame), func(t *testing.T) {
			directory := t.TempDir()
			j, file, err := OpenJournal(
				filepath.Join(directory, "execution.jsonl"),
			)
			require.NoError(t, err)
			raw := []byte(`{"value":7}`)
			var artifact RawArtifact
			streamFixture(
				t,
				j,
				directory,
				"node.stdout",
				1,
				raw,
				func(_ *[]Frame, a *RawArtifact) {
					artifact = *a
				},
			)
			if lateFrame {
				require.NoError(
					t,
					j.Append(
						"node.stdout",
						1,
						"stream.frame",
						time.Time{},
						Frame{
							Offset: 0, Bytes: int64(len(raw)), SHA256: fixtureDigest(raw), JSON: true,
						},
					),
				)
			} else {
				require.NoError(t, j.Append("node.stdout", 1, "stream.final", time.Now(), artifact))
			}
			require.NoError(t, FinishRecording(j, file, directory, nil, nil))
			require.Error(t, ReadCompletedStreams(directory, nil))
		})
	}
}

func TestRecordedStreamsPreserveNonJSONControlCharacterPrefixes(t *testing.T) {
	t.Parallel()
	raw := []byte("\f{\"ordinary\":true}\n\v[1]\n \t\r{\"value\":7}\n")
	directory := completedStreamFixture(t, raw, nil)
	var got []json.RawMessage
	require.NoError(
		t,
		ReadCompletedStreams(
			directory,
			func(_ Record, frame *JSONRecord) error {
				if frame != nil {
					got = append(got, bytes.Clone(frame.Raw))
				}
				return nil
			},
		),
	)
	require.Equal(
		t,
		[]json.RawMessage{json.RawMessage(" \t\r{\"value\":7}")},
		got,
	)
}
