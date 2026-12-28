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

package plugin

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"net"
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// legacyControl is a protocol v0 plugin that predates Configure: it
// negotiates, answers pings and stops, and leaves Configure unimplemented.
type legacyControl struct {
	pluginrpc.UnimplementedControlServer
	token []byte
}

func (l *legacyControl) Negotiate(
	_ context.Context,
	req *pluginrpc.NegotiateRequest,
) (*pluginrpc.NegotiateResponse, error) {
	mac := hmac.New(sha256.New, l.token)
	mac.Write(req.GetNonce())
	return &pluginrpc.NegotiateResponse{
		PluginName:      "legacy",
		ProtocolVersion: ExternalProtocolVersion,
		Capabilities:    []string{string(externalTestCapability)},
		Proof:           mac.Sum(nil),
	}, nil
}

func (*legacyControl) Ping(
	context.Context,
	*pluginrpc.PingRequest,
) (*pluginrpc.PingResponse, error) {
	return &pluginrpc.PingResponse{}, nil
}

func (*legacyControl) Stop(
	context.Context,
	*pluginrpc.StopRequest,
) (*pluginrpc.StopResponse, error) {
	return &pluginrpc.StopResponse{}, nil
}

// startLegacyPlugin starts an instance whose plugin process is a stand-in
// that only holds its input open while the test serves the control socket.
func startLegacyPlugin(
	t *testing.T,
	settings map[string]any,
) error {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets")
	}
	cfg := defaultExternalConfig()
	cfg.Command = "cat"
	cfg.RuntimeDir = h0(t)
	cfg.Settings = settings
	cfg.StopTimeout = 100 * time.Millisecond
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "legacy"},
		cfg,
		externalOptions{command: func(ExternalConfig) (*exec.Cmd, error) {
			return exec.Command("cat"), nil
		}},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })

	listener, err := net.Listen("unix", inst.socketPath)
	require.NoError(t, err)
	srv := grpc.NewServer()
	pluginrpc.RegisterControlServer(
		srv, &legacyControl{token: []byte(inst.token)},
	)
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		return err
	}
	stopCtx, stopCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer stopCancel()
	// The stand-in process ignores the Stop request, so Stop ends it by
	// signal and reports that; only the start is under test.
	_ = inst.Stop(stopCtx)
	return nil
}

// A plugin without Configure starts when the host has no settings or
// permissions to deliver, and is refused when it would silently drop them.
func TestExternalStartToleratesPluginWithoutConfigure(t *testing.T) {
	t.Parallel()
	t.Run("nothing to deliver", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, startLegacyPlugin(t, nil))
	})
	t.Run("settings cannot be delivered", func(t *testing.T) {
		t.Parallel()
		err := startLegacyPlugin(t, map[string]any{"greeting": "hi"})
		require.ErrorContains(t, err, "configure plugin")
		require.ErrorContains(t, err, "Unimplemented")
	})
}
