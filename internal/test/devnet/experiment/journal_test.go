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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestJournalRetainsConcurrentSourcesAndLosingHistory(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	j := NewJournal(&out)
	var wg sync.WaitGroup
	errorsOut := make(chan error, 2)
	for _, source := range []string{"producer", "follower"} {
		wg.Go(func() {
			for i := range 5000 {
				if err := j.Append(source, 1, "chain.roll_forward", time.Now(), map[string]any{"hash": strings.Repeat("a", 64), "height": i}); err != nil {
					errorsOut <- err
					return
				}
			}
			errorsOut <- j.Append(source, 1, "chain.roll_backward", time.Now(), map[string]int{"height": 1})
		})
	}
	wg.Wait()
	for range 2 {
		require.NoError(t, <-errorsOut)
	}
	require.NoError(t, j.Finish(nil))
	counts := map[string]int{}
	require.NoError(
		t,
		ReadJournal(
			bytes.NewReader(out.Bytes()),
			func(r Record) error { counts[r.Kind]++; return nil },
		),
	)
	require.Equal(
		t,
		10000,
		counts["chain.roll_forward"],
		"history is durable beyond the observer's bounded 4096-header window",
	)
	require.Equal(t, 2, counts["chain.roll_backward"])
	for name, raw := range map[string][]byte{
		"missing_footer":  out.Bytes()[:bytes.LastIndex(out.Bytes()[:out.Len()-1], []byte{'\n'})+1],
		"corrupt_history": bytes.Replace(out.Bytes(), []byte(`"height":0`), []byte(`"height":9`), 1),
		"unexpected_tail": append(bytes.Clone(out.Bytes()), []byte("{}\n")...),
	} {
		t.Run(
			name,
			func(t *testing.T) { require.Error(t, ReadJournal(bytes.NewReader(raw), nil)) },
		)
	}
}

type shortWriter struct{}

type eofWriter struct{}

func (eofWriter) Write([]byte) (int, error) { return 0, io.EOF }

type failedSyncFile struct {
	*os.File
	failure error
}

func (f failedSyncFile) Sync() error {
	if f.failure != nil {
		return f.failure
	}
	return f.File.Sync()
}

func TestJournalRequiresExactFramingAndFinalizerIdentity(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	j := NewJournal(&out)
	require.NoError(t, j.Append("node", 1, "boundary", time.Time{}, nil))
	require.NoError(t, j.Finish(nil))
	require.NoError(t, ReadJournal(bytes.NewReader(out.Bytes()), nil))
	for name, raw := range map[string][]byte{
		"missing_separators":      bytes.ReplaceAll(out.Bytes(), []byte{'\n'}, nil),
		"missing_final_separator": bytes.TrimSuffix(out.Bytes(), []byte{'\n'}),
		"noncanonical_footer":     bytes.Replace(out.Bytes(), []byte(`"kind":"journal.final"`), []byte(`"kind": "journal.final"`), 1),
		"wrong_finalizer":         bytes.Replace(out.Bytes(), []byte(`"source":"collector"`), []byte(`"source":"node"`), 1),
		"wrong_finalizer_session": bytes.Replace(out.Bytes(), []byte(`"source":"collector","session":0`), []byte(`"source":"collector","session":1`), 1),
		"unknown_finalizer_field": bytes.Replace(out.Bytes(), []byte(`"complete":true`), []byte(`"complete":true,"unknown":true`), 1),
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, ReadJournal(bytes.NewReader(raw), nil))
		})
	}
}

func (shortWriter) Write(p []byte) (int, error) { return len(p) / 2, nil }

func TestJournalFailuresCannotCertifyCompleteness(t *testing.T) {
	t.Parallel()
	j := NewJournal(shortWriter{})
	require.ErrorIs(
		t,
		j.Append("node", 1, "boundary", time.Time{}, nil),
		io.ErrShortWrite,
	)
	require.ErrorIs(t, j.Finish(nil), io.ErrShortWrite)
	var out bytes.Buffer
	j = NewJournal(&out)
	require.NoError(t, j.Append("node", 1, "boundary", time.Time{}, nil))
	require.Error(t, j.Finish(errors.New("child failed")))
	require.Error(t, ReadJournal(&out, nil))
}

func TestStreamPreservesMultilineNativeRecordsWithoutTokenLimit(t *testing.T) {
	t.Parallel()
	large := strings.Repeat("x", 256*1024) + ` quote: " brace: } and slash: \`
	object, err := json.MarshalIndent(
		map[string]any{
			"Name":       "chain.receive",
			"Attributes": []any{map[string]any{"Key": "large", "Value": large}},
		},
		"",
		"  ",
	)
	require.NoError(t, err)
	input := append([]byte("ordinary log { braces }\n"), object...)
	input = append(
		input,
		[]byte("\n{\"event\":\"final\"}\nlast log without newline")...)
	var raw, index bytes.Buffer
	j := NewJournal(&index)
	var objects []json.RawMessage
	require.NoError(
		t,
		CaptureStream(
			bytes.NewReader(input),
			&raw,
			j,
			"node.stdout",
			1,
			func(r JSONRecord) error { objects = append(objects, bytes.Clone(r.Raw)); return nil },
		),
	)
	require.Equal(t, input, raw.Bytes())
	require.Len(t, objects, 2)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(objects[0], &decoded))
	require.Equal(t, "chain.receive", decoded["Name"])
	require.NoError(t, j.Finish(nil))
	var frames []Frame
	require.NoError(t, ReadJournal(&index, func(r Record) error {
		var f Frame
		if err := json.Unmarshal(r.Data, &f); err != nil {
			return err
		}
		frames = append(frames, f)
		return nil
	}))
	require.Len(t, frames, 6)
	var bytesRecorded int64
	for _, f := range frames {
		require.Equal(t, bytesRecorded, f.Offset)
		bytesRecorded += f.Bytes
	}
	require.EqualValues(t, len(input), bytesRecorded)
}

func TestStreamRejectsCorruptionAndWriterFailure(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"{\n\"Name\":\"torn\"", "{\"broken\":no}\n", "{\"one\":1]\n"} {
		j := NewJournal(io.Discard)
		require.Error(
			t,
			CaptureStream(
				strings.NewReader(input),
				io.Discard,
				j,
				"node.stdout",
				1,
				nil,
			),
		)
	}
	j := NewJournal(io.Discard)
	require.Error(
		t,
		CaptureStream(
			strings.NewReader("{\"valid\":true}\n"),
			shortWriter{},
			j,
			"node.stdout",
			1,
			nil,
		),
	)
}

func TestStreamFailureRetainsTheUnparsedRawTail(t *testing.T) {
	t.Parallel()
	for name, input := range map[string]string{
		"parser":   `{"broken":no}` + "\n" + strings.Repeat("diagnostic tail\n", 20000),
		"callback": `{"valid":true}` + "\n" + strings.Repeat("diagnostic tail\n", 20000),
	} {
		t.Run(name, func(t *testing.T) {
			var raw bytes.Buffer
			err := CaptureStream(
				strings.NewReader(input),
				&raw,
				NewJournal(io.Discard),
				"node",
				1,
				func(JSONRecord) error {
					return errors.New("consumer failed")
				},
			)
			require.Error(t, err)
			require.Equal(t, input, raw.String())
		})
	}
}

func TestRawSinkEOFCannotCertifyEmptyCapture(t *testing.T) {
	t.Parallel()
	require.ErrorIs(
		t,
		CaptureStream(
			strings.NewReader(`{"present":true}`),
			eofWriter{},
			NewJournal(io.Discard),
			"node",
			1,
			nil,
		),
		io.EOF,
	)
	require.NoError(
		t,
		CaptureStream(
			strings.NewReader(""),
			eofWriter{},
			NewJournal(io.Discard),
			"node",
			1,
			nil,
		),
	)
}

func TestJournalIdentitiesMustRoundTripWithoutReplacement(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	j := NewJournal(&out)
	require.NoError(t, j.Append("節点", 1, "境界", time.Time{}, nil))
	require.NoError(t, j.Finish(nil))
	require.NoError(t, ReadJournal(&out, func(r Record) error {
		require.Equal(t, "節点", r.Source)
		require.Equal(t, "境界", r.Kind)
		return nil
	}))
	for _, source := range []string{string([]byte{0xff}), string([]byte{0xfe})} {
		j := NewJournal(io.Discard)
		require.Error(t, j.Append(source, 1, "event", time.Time{}, nil))
		require.Error(t, j.Finish(nil))
	}
}

func TestTrialReceiptRequiresSuccessfulSyncAndExactJournal(t *testing.T) {
	t.Parallel()
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			directory := t.TempDir()
			path := filepath.Join(directory, "execution.jsonl")
			j, file, err := OpenJournal(path)
			require.NoError(t, err)
			defer file.Close() //nolint:errcheck
			require.NoError(
				t,
				j.Append(
					"node",
					1,
					"event",
					time.Time{},
					map[string]int{"value": 1},
				),
			)
			var syncErr error
			if fail {
				syncErr = errors.New("sync failed")
			}
			cleaned := false
			err = FinishRecording(
				j,
				failedSyncFile{file, syncErr},
				directory,
				nil,
				func() error { cleaned = true; return nil },
			)
			if fail {
				require.ErrorIs(t, err, syncErr)
				require.False(t, cleaned)
				require.ErrorIs(
					t,
					ReadCompletedTrial(directory, nil),
					os.ErrNotExist,
				)
				return
			}
			require.NoError(t, err)
			require.True(t, cleaned)
			require.NoError(t, ReadCompletedTrial(directory, nil))
			replacement, err := os.Create(path)
			require.NoError(t, err)
			defer replacement.Close() //nolint:errcheck
			changed := NewJournal(replacement)
			require.NoError(
				t,
				changed.Append(
					"node",
					1,
					"event",
					time.Time{},
					map[string]int{"value": 2},
				),
			)
			require.NoError(t, changed.Finish(nil))
			require.NoError(t, replacement.Sync())
			require.NoError(t, replacement.Close())
			require.ErrorContains(
				t,
				ReadCompletedTrial(directory, nil),
				"receipt",
			)
		})
	}
}
