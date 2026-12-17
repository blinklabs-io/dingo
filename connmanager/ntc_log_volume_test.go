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

package connmanager

import (
	"bytes"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func acceptedNtCLog(t *testing.T, level slog.Level) string {
	t.Helper()
	out := &syncBuffer{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	manager := startNtCAdmissionManager(t, ConnectionManagerConfig{
		Logger: slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{
			Level: level,
		})),
	}, listener)
	connectNtCAdmissionClient(t, listener)
	// The connection is registered after the accepted-connection line is
	// logged, so its presence means that line has been written or skipped.
	require.Eventually(t, func() bool {
		manager.connectionsMutex.Lock()
		defer manager.connectionsMutex.Unlock()
		return len(manager.connections) == 1
	}, testutil.AsyncWait, time.Millisecond)
	return out.String()
}

// A node-to-client connection is opened per request by local tools, so an
// accepted connection is routine and belongs at debug level: at info level a
// transaction generator alone produced thousands of lines a minute.
func TestAcceptedNtCConnectionIsNotLoggedAtInfo(t *testing.T) {
	t.Parallel()
	const msg = "listener: accepted NtC connection"
	require.NotContains(t, acceptedNtCLog(t, slog.LevelInfo), msg)
	require.True(
		t,
		strings.Contains(acceptedNtCLog(t, slog.LevelDebug), msg),
		"the accepted connection must still be logged at debug level",
	)
}

// A client that connects and closes before the handshake, such as a TCP
// reachability check, is routine and must not be logged at error level.
func TestNtCClientClosingBeforeHandshakeIsNotLoggedAsError(t *testing.T) {
	t.Parallel()
	out := &syncBuffer{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	startNtCAdmissionManager(t, ConnectionManagerConfig{
		Logger: slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{
			Level: slog.LevelInfo,
		})),
	}, listener)
	conn := dialNtCAdmissionClient(t, listener)
	require.NoError(t, conn.Close())
	const msg = `"msg":"listener: failed to setup NtC connection"`
	require.Eventually(t, func() bool {
		return strings.Contains(out.String(), msg)
	}, testutil.AsyncWait, time.Millisecond)
	require.NotContains(t, out.String(), `"level":"ERROR"`)
	require.Contains(t, out.String(), `"level":"INFO","msg":"listener: failed to setup NtC connection"`)
}
