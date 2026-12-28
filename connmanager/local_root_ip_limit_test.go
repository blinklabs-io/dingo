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
	"context"
	"log/slog"
	"net"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// recordingHandler forwards every log message to a channel so a test can
// block on the listener's verdict for each connection.
type recordingHandler struct {
	msgs chan string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	select {
	case h.msgs <- r.Message:
	default:
	}
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func TestIPLimitExemptsLocalRoots(t *testing.T) {
	// Not t.Parallel: goleak.VerifyNone inspects process-wide goroutines.
	defer goleak.VerifyNone(t)

	const (
		maxPerIP     = 2
		rejectedMsg  = "listener: inbound connection rejected by per-IP limit"
		attemptedMsg = "listener: inbound connection failed"
		localRoot    = "192.168.7.10"
		unknown      = "192.168.7.11"
	)
	handler := &recordingHandler{msgs: make(chan string, 64)}
	mockLn := newRateLimitMockListener()
	cm := NewConnectionManager(ConnectionManagerConfig{
		Logger:              slog.New(handler),
		PromRegistry:        prometheus.NewRegistry(),
		MaxConnectionsPerIP: maxPerIP,
		IsLocalRootAddr: func(addr net.Addr) bool {
			tcp, ok := addr.(*net.TCPAddr)
			return ok && tcp.IP.Equal(net.ParseIP(localRoot))
		},
		Listeners: []ListenerConfig{{Listener: mockLn}},
	})
	require.NoError(t, cm.Start(context.Background()))
	// Registered after goleak's defer so it runs first, including when an
	// assertion below fails.
	defer func() {
		ctx, cancel := context.WithTimeout(
			context.Background(), testutil.AsyncWait,
		)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	}()

	// Both addresses already hold their whole per-IP budget.
	for _, ip := range []string{localRoot, unknown} {
		for range maxPerIP {
			require.True(t, cm.acquireIPSlot(ip))
		}
	}

	// waitVerdict blocks until the listener logs a verdict for the one
	// connection it was just given.
	waitVerdict := func(ip string, port int) string {
		mockLn.ProvideConnection(newMockConnWithAddr(ip, port))
		for {
			msg := testutil.RequireReceive(
				t, handler.msgs, testutil.AsyncWait, "listener verdict",
			)
			if msg == rejectedMsg || msg == attemptedMsg {
				return msg
			}
		}
	}

	require.Equal(t, attemptedMsg, waitVerdict(localRoot, 50000),
		"a local root over the per-IP budget must reach the handshake")
	require.Equal(t, rejectedMsg, waitVerdict(unknown, 50001),
		"an unknown peer over the budget must still be rejected")
	require.Equal(t, maxPerIP, cm.ipConnCount(localRoot),
		"a local root must not take or release a per-IP slot")
	require.Equal(t, maxPerIP, cm.ipConnCount(unknown))

	for _, ip := range []string{localRoot, unknown} {
		for range maxPerIP {
			cm.releaseIPSlot(ip)
		}
	}
}
