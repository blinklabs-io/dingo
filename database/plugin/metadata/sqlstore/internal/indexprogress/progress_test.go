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

package indexprogress

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// recordingHandler delivers every record to a channel. onBuilt, if set, runs
// before the completion record is delivered.
type recordingHandler struct {
	records chan slog.Record
	attrs   []slog.Attr
	onBuilt func()
}

func (h recordingHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "built index" && h.onBuilt != nil {
		h.onBuilt()
	}
	r = r.Clone()
	r.AddAttrs(h.attrs...)
	h.records <- r
	return nil
}

func (h recordingHandler) WithAttrs(added []slog.Attr) slog.Handler {
	h.attrs = append(slices.Clip(h.attrs), added...)
	return h
}

func (h recordingHandler) WithGroup(string) slog.Handler { return h }

func attrs(r slog.Record) map[string]any {
	values := map[string]any{}
	r.Attrs(func(a slog.Attr) bool {
		values[a.Key] = a.Value.Any()
		return true
	})
	return values
}

func receive(t *testing.T, records <-chan slog.Record) slog.Record {
	t.Helper()
	select {
	case r := <-records:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no progress record")
		return slog.Record{}
	}
}

func requireIndex(t *testing.T, r slog.Record) map[string]any {
	t.Helper()
	values := attrs(r)
	require.Equal(t, "idx_utxo_added_slot", values["index"])
	require.Equal(t, "utxo", values["table"])
	require.EqualValues(t, 3, values["position"])
	require.EqualValues(t, 12, values["total"])
	return values
}

var testIndex = Index{
	Name: "idx_utxo_added_slot", Table: "utxo", Position: 3, Total: 12,
}

func TestBuildReportsStartHeartbeatAndCompletion(t *testing.T) {
	t.Parallel()
	records := make(chan slog.Record, 1024)
	logger := slog.New(recordingHandler{records: records})
	const interval = 5 * time.Millisecond

	require.NoError(t, buildWithHeartbeat(
		t.Context(), logger, interval, testIndex,
		func() error {
			started := receive(t, records)
			require.Equal(t, "building index", started.Message)
			requireIndex(t, started)
			for range 2 {
				beat := receive(t, records)
				require.Equal(t, "index build still running", beat.Message)
				require.IsType(
					t, time.Duration(0), requireIndex(t, beat)["elapsed"],
				)
			}
			return nil
		},
	))

	// Heartbeats may have queued before build returned; completion is last.
	var last slog.Record
	for len(records) > 0 {
		last = <-records
	}
	require.Equal(t, "built index", last.Message)
	require.IsType(t, time.Duration(0), requireIndex(t, last)["duration"])
	require.Never(
		t, func() bool { return len(records) > 0 },
		20*interval, interval, "heartbeat outlived the build",
	)
}

func TestBuildStopsHeartbeatWhenBuildFails(t *testing.T) {
	t.Parallel()
	records := make(chan slog.Record, 1024)
	logger := slog.New(recordingHandler{records: records})
	const interval = 5 * time.Millisecond
	failure := errors.New("disk full")

	err := buildWithHeartbeat(
		t.Context(), logger, interval, testIndex,
		func() error {
			require.Equal(t, "building index", receive(t, records).Message)
			require.Equal(
				t, "index build still running", receive(t, records).Message,
			)
			return failure
		},
	)
	require.ErrorIs(t, err, failure)
	for len(records) > 0 {
		r := <-records
		require.Equal(t, "index build still running", r.Message)
	}
	require.Never(
		t, func() bool { return len(records) > 0 },
		20*interval, interval, "heartbeat outlived the build",
	)
}

func TestBuildStopsHeartbeatBeforeReportingCompletion(t *testing.T) {
	t.Parallel()
	records := make(chan slog.Record, 1024)
	const interval = time.Millisecond
	var completing atomic.Bool
	handler := recordingHandler{records: records}
	// While completion is being logged, a running heartbeat would tick many
	// times; any record arriving in this window came from the heartbeat.
	handler.onBuilt = func() {
		completing.Store(true)
		queued := len(records)
		require.Never(
			t, func() bool { return len(records) > queued },
			50*interval, interval, "heartbeat logged during completion",
		)
	}
	require.NoError(t, buildWithHeartbeat(
		t.Context(), slog.New(handler), interval, testIndex,
		func() error {
			require.Equal(t, "building index", receive(t, records).Message)
			require.Equal(
				t, "index build still running", receive(t, records).Message,
			)
			return nil
		},
	))
	require.True(t, completing.Load())
}
