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
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/pluginfixture"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

const externalTestCapability Capability = pluginfixture.Capability

// externalHarness registers the test plugin on a fresh host and records the
// process it launches.
type externalHarness struct {
	host   *Host
	logs   *syncBuffer
	cmd    atomic.Pointer[exec.Cmd]
	dir    string
	binary string
}

func newExternalHarness(t *testing.T, binary string) *externalHarness {
	t.Helper()
	h := &externalHarness{
		host:   NewHost(),
		logs:   &syncBuffer{},
		binary: binary,
	}
	h.host.SetLogger(slog.New(slog.NewTextHandler(h.logs, nil)))
	require.NoError(t, h.host.Declare(externalTestCapability))
	// Not under t.TempDir: its path can exceed the Unix socket limit.
	dir, err := os.MkdirTemp("", "dt")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h.dir = dir
	require.NoError(t, RegisterExternal[healthpb.HealthClient, struct{}](
		h.host,
		Descriptor{Capability: externalTestCapability, Name: "testplugin"},
		func(cc grpc.ClientConnInterface) healthpb.HealthClient {
			return healthpb.NewHealthClient(cc)
		},
		WithCommand(func(cfg ExternalConfig) (*exec.Cmd, error) {
			cmd, err := defaultCommand(cfg)
			h.cmd.Store(cmd)
			return cmd, err
		}),
	))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = h.host.Stop(ctx)
	})
	return h
}

func (h *externalHarness) resolve(
	t *testing.T,
	args []string,
	extra map[string]any,
) (healthpb.HealthClient, error) {
	t.Helper()
	cfg := map[string]any{
		"command":           h.binary,
		"args":              args,
		"runtimeDir":        h.dir,
		"startTimeout":      "10s",
		"stopTimeout":       "5s",
		"keepaliveInterval": "100ms",
		"keepaliveTimeout":  "5s",
	}
	maps.Copy(cfg, extra)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	return Resolve[healthpb.HealthClient](
		ctx, h.host, externalTestCapability, "testplugin", cfg, struct{}{},
	)
}

func (h *externalHarness) exited(t *testing.T) bool {
	t.Helper()
	cmd := h.cmd.Load()
	require.NotNil(t, cmd, "plugin command was never constructed")
	return cmd.ProcessState != nil
}

func (h *externalHarness) requireRuntimeDirEmpty(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(h.dir)
	require.NoError(t, err)
	require.Empty(t, entries, "plugin runtime directory was not removed")
}

func requireFailure(t *testing.T, ch <-chan Failure) Failure {
	t.Helper()
	return testutil.RequireReceive(t, ch, 20*time.Second, "plugin failure")
}

func failureHandler(h *Host) <-chan Failure {
	ch := make(chan Failure, 4)
	h.SetFailureHandler(func(f Failure) { ch <- f })
	return ch
}

func stopContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestExternalPlugin(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	binary := pluginfixture.Build(t)

	t.Run("launch negotiate use stop", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		client, err := h.resolve(t, nil, nil)
		require.NoError(t, err)

		resp, err := client.Check(
			t.Context(),
			&healthpb.HealthCheckRequest{Service: "echo"},
		)
		require.NoError(t, err)
		require.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())

		require.NoError(t, h.host.Stop(stopContext(t)))
		require.True(t, h.exited(t))
		require.True(t, h.cmd.Load().ProcessState.Success())
		h.requireRuntimeDirEmpty(t)
	})

	t.Run("orderly stop is not a failure", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		failures := failureHandler(h.host)
		_, err := h.resolve(t, nil, map[string]any{
			"keepaliveInterval": "10ms",
		})
		require.NoError(t, err)

		require.NoError(t, h.host.Stop(stopContext(t)))
		require.True(t, h.exited(t))
		testutil.RequireNoReceive(
			t, failures, 500*time.Millisecond, "failure on orderly stop",
		)
		require.NotContains(t, h.logs.String(), "plugin failed")
	})

	t.Run("contract version mismatch", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		_, err := h.resolve(t, []string{"-capability=example.widget/v1"}, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, `"example.widget/v1"`)
		require.ErrorContains(t, err, `"example.widget/v0"`)
		require.ErrorContains(t, err, "must match exactly")
		require.True(t, h.exited(t), "mismatched plugin was left running")
		h.requireRuntimeDirEmpty(t)
	})

	t.Run("rejected plugin stops on SIGTERM without error", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		_, err := h.resolve(t, []string{"-capability=example.widget/v1"}, nil)
		require.ErrorContains(t, err, "must match exactly")
		// A plugin that fails verification is never sent Control.Stop, so
		// SIGTERM is its expected stop, not an escalation.
		require.NotContains(t, err.Error(), "ignored")
		require.True(t, h.exited(t), "rejected plugin was left running")
		h.requireRuntimeDirEmpty(t)
	})

	t.Run("crash at start", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		_, err := h.resolve(
			t,
			[]string{"-exit-at-start=3"},
			map[string]any{"startTimeout": "5s"},
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "plugin exited during startup")
		// The exit cancels negotiation instead of leaving it to run out its
		// start timeout.
		require.ErrorContains(t, err, "code = Canceled")
		require.ErrorContains(t, err, "exit status 3")
		require.ErrorContains(t, err, "refusing to start")
		h.requireRuntimeDirEmpty(t)
	})

	t.Run("missing executable", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, filepath.Join(h0(t), "absent"))
		_, err := h.resolve(t, nil, nil)
		require.ErrorContains(t, err, "launch plugin")
		h.requireRuntimeDirEmpty(t)
	})

	t.Run(
		"crash at runtime stops the host in reverse start order",
		func(t *testing.T) {
			t.Parallel()
			h := newExternalHarness(t, binary)
			const other Capability = "example.other/v0"
			require.NoError(t, h.host.Declare(other))
			var externalGoneAtOtherStop atomic.Bool
			otherStopped := make(chan struct{})
			require.NoError(t, Register(
				h.host,
				Descriptor{Capability: other, Name: "inproc"},
				nil,
				func(context.Context, struct{}, struct{}) (struct{}, Instance, error) {
					return struct{}{}, Lifecycle{
						StopFunc: func(context.Context) error {
							// The runtime directory is removed only after the
							// external plugin has stopped.
							entries, err := os.ReadDir(h.dir)
							externalGoneAtOtherStop.Store(
								err == nil && len(entries) == 0,
							)
							close(otherStopped)
							return nil
						},
					}, nil
				},
			))
			failures := make(chan Failure, 1)
			h.host.SetFailureHandler(func(f Failure) {
				failures <- f
				_ = h.host.Stop(context.Background())
			})
			require.NoError(t, ResolveProvider(
				t.Context(), h.host, other, "inproc", nil, struct{}{},
			))
			// A long interval leaves the exit watch as the only way to notice.
			client, err := h.resolve(t, nil, map[string]any{
				"keepaliveInterval": "1h",
			})
			require.NoError(t, err)

			// The process exits as it answers; the call may fail either way.
			_, _ = client.Check(
				t.Context(),
				&healthpb.HealthCheckRequest{Service: "crash"},
			)

			f := requireFailure(t, failures)
			require.Equal(t, externalTestCapability, f.Capability)
			require.Equal(t, "testplugin", f.Provider)
			require.ErrorContains(t, f.Err, "exit status 7")
			testutil.RequireReceive(
				t,
				otherStopped,
				20*time.Second,
				"in-process stop",
			)
			require.True(
				t,
				externalGoneAtOtherStop.Load(),
				"in-process provider stopped before the external plugin",
			)
			logged := h.logs.String()
			require.Contains(t, logged, "plugin failed")
			require.Contains(t, logged, "plugin=testplugin")
			require.Contains(t, logged, "exit status 7")
		},
	)

	t.Run("keepalive failure", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		failures := failureHandler(h.host)
		_, err := h.resolve(t, nil, map[string]any{
			"keepaliveTimeout": "300ms",
			"stopTimeout":      "300ms",
		})
		require.NoError(t, err)

		// A stopped process still holds its socket open but cannot answer.
		require.NoError(t, freezeProcess(h.cmd.Load().Process))

		f := requireFailure(t, failures)
		require.ErrorContains(t, f.Err, "keepalive failed")
		err = h.host.Stop(stopContext(t))
		require.ErrorContains(t, err, "was killed")
		require.True(t, h.exited(t))
		h.requireRuntimeDirEmpty(t)
	})

	// Stop and SIGTERM each get stopTimeout. The open Watch stream keeps the
	// plugin's graceful stop from finishing, so every case spends one full
	// stopTimeout before SIGTERM. A plugin that does not ignore SIGTERM dies
	// only after its Go runtime runs the signal handler, which a loaded host
	// can delay past a short budget, so the SIGTERM case gets 2s. The SIGKILL
	// case must outlast the whole budget, so it keeps it short.
	for _, tc := range []struct {
		name        string
		args        []string
		stopTimeout string
		wantErr     string
	}{
		{"stop escalates to SIGTERM", nil, "2s", "exited after SIGTERM"},
		{
			"stop escalates to SIGKILL",
			[]string{"-ignore-term"},
			"300ms",
			"ignored Stop and SIGTERM and was killed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newExternalHarness(t, binary)
			client, err := h.resolve(t, tc.args, map[string]any{
				"stopTimeout": tc.stopTimeout,
			})
			require.NoError(t, err)
			// An open stream keeps the plugin's graceful stop from finishing.
			stream, err := client.Watch(
				t.Context(),
				&healthpb.HealthCheckRequest{Service: "hang"},
			)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.NoError(t, err)

			err = h.host.Stop(stopContext(t))
			require.ErrorContains(t, err, tc.wantErr)
			require.True(t, h.exited(t))
			h.requireRuntimeDirEmpty(t)
		})
	}

	t.Run("rejects an empty command", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, "")
		_, err := h.resolve(t, nil, nil)
		require.ErrorContains(t, err, "command is empty")
	})

	t.Run("rejects an overlong socket path", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		long := filepath.Join(h.dir, strings.Repeat("d", 100))
		require.NoError(t, os.Mkdir(long, 0o700))
		_, err := h.resolve(t, nil, map[string]any{"runtimeDir": long})
		require.ErrorContains(t, err, "longer than")
	})
}

// h0 returns a short existing directory for paths the test never creates.
func h0(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "dt")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// recordingControl is a stand-in plugin that records the token metadata each
// control call arrives with.
type recordingControl struct {
	pluginrpc.UnimplementedControlServer
	mu     sync.Mutex
	tokens map[string][]string
}

func (r *recordingControl) record(ctx context.Context, method string) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens[method] = md.Get(externalTokenHeader)
}

func (r *recordingControl) Negotiate(
	ctx context.Context,
	_ *pluginrpc.NegotiateRequest,
) (*pluginrpc.NegotiateResponse, error) {
	r.record(ctx, "negotiate")
	return &pluginrpc.NegotiateResponse{}, nil
}

func (r *recordingControl) Ping(
	ctx context.Context,
	_ *pluginrpc.PingRequest,
) (*pluginrpc.PingResponse, error) {
	r.record(ctx, "ping")
	return &pluginrpc.PingResponse{}, nil
}

func (r *recordingControl) Stop(
	ctx context.Context,
	_ *pluginrpc.StopRequest,
) (*pluginrpc.StopResponse, error) {
	r.record(ctx, "stop")
	return &pluginrpc.StopResponse{}, nil
}

func serveRecorder(t *testing.T, socketPath string) *recordingControl {
	t.Helper()
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	rec := &recordingControl{tokens: map[string][]string{}}
	srv := grpc.NewServer()
	pluginrpc.RegisterControlServer(srv, rec)
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)
	return rec
}

func (r *recordingControl) tokensFor(method string) ([]string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.tokens[method]
	return v, ok
}

func TestExternalStopWithholdsTokenFromUnprovenPlugin(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep is not available")
	}
	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = h0(t)
	cfg.StopTimeout = 200 * time.Millisecond
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "impostor"},
		cfg,
		externalOptions{command: func(ExternalConfig) (*exec.Cmd, error) {
			return exec.Command(sleep, "60"), nil
		}},
	)
	require.NoError(t, err)
	// The listener answers Negotiate with an empty proof.
	rec := serveRecorder(t, inst.socketPath)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err = inst.Start(ctx)
	require.ErrorContains(t, err, "did not prove it holds the launch token")
	_ = inst.Stop(ctx)

	_, sawStop := rec.tokensFor("stop")
	require.False(
		t,
		sawStop,
		"Control.Stop reached a plugin that never proved the token",
	)
	select {
	case <-inst.exited:
	default:
		t.Fatal("unproven plugin process was left running")
	}
}

func TestExternalRelativeRuntimeDirAndSpecialCharacters(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets")
	}
	abs, err := os.MkdirTemp("", "d#")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(abs) })
	cwd, err := os.Getwd()
	require.NoError(t, err)
	rel, err := filepath.Rel(cwd, abs)
	require.NoError(t, err)
	require.False(t, filepath.IsAbs(rel))

	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = rel
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "relative"},
		cfg,
		externalOptions{command: defaultCommand},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })
	require.True(t, filepath.IsAbs(inst.socketPath), inst.socketPath)
	serveRecorder(t, inst.socketPath)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = inst.control.Negotiate(
		ctx,
		&pluginrpc.NegotiateRequest{Nonce: []byte("n")},
		grpc.WaitForReady(true),
	)
	require.NoError(t, err)
}

func TestExternalVerifyRejectsProtocolVersionMismatch(t *testing.T) {
	t.Parallel()
	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = h0(t)
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "old"},
		cfg,
		externalOptions{command: defaultCommand},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })

	nonce := []byte("nonce")
	mac := hmac.New(sha256.New, []byte(inst.token))
	mac.Write(nonce)
	err = inst.verify(&pluginrpc.NegotiateResponse{
		PluginName:      "old-plugin",
		ProtocolVersion: ExternalProtocolVersion + 1,
		Capabilities:    []string{string(externalTestCapability)},
		Proof:           mac.Sum(nil),
	}, nonce)
	require.ErrorContains(t, err, `"old-plugin"`)
	require.ErrorContains(t, err, "control protocol v1")
	require.ErrorContains(t, err, "host speaks v0")
	require.ErrorContains(t, err, "must match exactly")
}

func TestRegisterExternalRejectsDurableClose(t *testing.T) {
	t.Parallel()
	host := NewHost()
	require.NoError(t, host.Declare(externalTestCapability))
	err := RegisterExternal[healthpb.HealthClient, struct{}](
		host,
		Descriptor{
			Capability:   externalTestCapability,
			Name:         "durable",
			DurableClose: true,
		},
		healthpb.NewHealthClient,
	)
	require.ErrorContains(t, err, "DurableClose")
}

func TestExternalNegotiateWithholdsToken(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets")
	}
	dir := h0(t)
	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = dir
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "recorder"},
		cfg,
		externalOptions{command: defaultCommand},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })

	listener, err := net.Listen("unix", inst.socketPath)
	require.NoError(t, err)
	rec := &recordingControl{tokens: map[string][]string{}}
	srv := grpc.NewServer()
	pluginrpc.RegisterControlServer(srv, rec)
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err = inst.control.Negotiate(
		ctx,
		&pluginrpc.NegotiateRequest{Nonce: []byte("n")},
		grpc.WaitForReady(true),
	)
	require.NoError(t, err)
	_, err = inst.control.Ping(ctx, &pluginrpc.PingRequest{})
	require.NoError(t, err)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Empty(t, rec.tokens["negotiate"], "token sent before the proof")
	require.Equal(t, []string{inst.token}, rec.tokens["ping"])
}
