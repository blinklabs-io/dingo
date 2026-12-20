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

package mithril

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// messageLogHandler records the message of every log record; Sync logs from
// more than one goroutine.
type messageLogHandler struct {
	mu       sync.Mutex
	messages *[]string
}

func (h *messageLogHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *messageLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.messages = append(*h.messages, r.Message)
	return nil
}

func (h *messageLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *messageLogHandler) WithGroup(string) slog.Handler { return h }

// The immutable phase must name the operation it performs: adopting chunk
// files when they are kept, copying block bodies otherwise.
func TestSyncLogsSelectedImmutableOperation(t *testing.T) {
	t.Parallel()
	db := newSyncableDB(t)
	layoutPrimaryIndex(t, db, "preprod", 0)
	_, key := newSigningKey(t)
	store, _ := newLocalStore(t)
	_, err := CreateSnapshot(
		t.Context(), newSnapshotConfig(t, db, store, key),
	)
	require.NoError(t, err)
	srv := newMithrilTestServer(t, ServerConfig{Store: store})

	const (
		copying  = "loading ImmutableDB blocks into blob store"
		adopting = "adopting ImmutableDB chunks"
	)
	run := func(keep bool) []string {
		var messages []string
		_, err := Sync(t.Context(), SyncConfig{
			UtxoSet:           newSyncTestSet(t),
			Network:           "preprod",
			DataDir:           t.TempDir(),
			Backend:           BackendV2,
			AggregatorURL:     srv.URL,
			AllowInsecureHTTP: true,
			CleanupAfterLoad:  true,
			KeepChunks:        keep,
			Logger: slog.New(&messageLogHandler{
				messages: &messages,
			}),
		})
		require.NoError(t, err)
		return messages
	}

	kept := run(true)
	require.Contains(t, kept, adopting)
	require.NotContains(t, kept, copying,
		"adopting chunk files copies no block bodies")

	copied := run(false)
	require.Contains(t, copied, copying)
	require.NotContains(t, copied, adopting)
}
