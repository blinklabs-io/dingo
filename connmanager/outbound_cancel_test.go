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
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// outboundCancelBound is below the 10s handshake timeout so a pass cannot be
// the timeout firing.
const outboundCancelBound = 5 * time.Second

func TestCreateOutboundConnCancelInterruptsHandshake(t *testing.T) {
	t.Parallel()
	managedWire, peerWire := net.Pipe()
	// The peer accepts the connection, reads the handshake proposal, and
	// never answers.
	go func() { _, _ = io.Copy(io.Discard, peerWire) }()
	dialed := make(chan struct{})
	cm := NewConnectionManager(ConnectionManagerConfig{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		OutboundConnOpts: []ouroboros.ConnectionOptionFunc{
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
		},
		OutboundDialer: func(context.Context, string) (net.Conn, error) {
			close(dialed)
			return managedWire, nil
		},
	})
	t.Cleanup(func() {
		_ = managedWire.Close()
		_ = peerWire.Close()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := cm.CreateOutboundConn(ctx, "peer:3001")
		result <- err
	}()
	testutil.RequireReceive(t, dialed, testutil.AsyncWait, "dial")
	cancel()
	err := testutil.RequireReceive(
		t, result, outboundCancelBound,
		"CreateOutboundConn did not return after context cancel",
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled), "got %v", err)
}
