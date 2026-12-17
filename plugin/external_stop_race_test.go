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
	"io"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// stopFunc is a Control client whose Stop is the function; the other methods
// are never called by terminate.
type stopFunc struct {
	pluginrpc.ControlClient
	stop func(ctx context.Context) error
}

func (s stopFunc) Stop(
	ctx context.Context,
	_ *pluginrpc.StopRequest,
	_ ...grpc.CallOption,
) (*pluginrpc.StopResponse, error) {
	return &pluginrpc.StopResponse{}, s.stop(ctx)
}

// gatedWriter holds every write until release. As a command's standard
// error it keeps cmd.Wait copying output after the process is reaped, so the
// exit stays unrecorded for as long as the gate is closed.
type gatedWriter struct {
	wrote   chan struct{}
	gate    chan struct{}
	onWrite sync.Once
	onOpen  sync.Once
}

func newGatedWriter(t *testing.T) *gatedWriter {
	t.Helper()
	g := &gatedWriter{
		wrote: make(chan struct{}),
		gate:  make(chan struct{}),
	}
	t.Cleanup(g.release)
	return g
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.onWrite.Do(func() { close(g.wrote) })
	<-g.gate
	return len(p), nil
}

func (g *gatedWriter) release() {
	g.onOpen.Do(func() { close(g.gate) })
}

// newRaceInstance is an instance with the given process started and reaped the
// way Start does it, and nothing else running. A nil stderr is the
// instance's own.
func newRaceInstance(
	t *testing.T,
	stopTimeout time.Duration,
	cmd *exec.Cmd,
	stderr io.Writer,
) *externalInstance {
	t.Helper()
	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = h0(t)
	cfg.StopTimeout = stopTimeout
	inst, err := newExternalInstance(
		NewHost(),
		Descriptor{Capability: externalTestCapability, Name: "race"},
		cfg,
		externalOptions{},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })
	if stderr == nil {
		stderr = inst.stderr
		cmd.WaitDelay = time.Second
	}
	cmd.Stderr = stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	inst.cmd = cmd
	go func() {
		inst.exitErr = cmd.Wait()
		close(inst.exited)
	}()
	return inst
}

// releaseWhenStopping opens the gate delay after Stop begins, long after
// terminate has sent its last signal.
func releaseWhenStopping(
	inst *externalInstance,
	gate *gatedWriter,
	delay time.Duration,
) {
	done := make(chan struct{})
	close(done)
	inst.watchDone = done
	inst.watchCancel = func() { time.AfterFunc(delay, gate.release) }
}

// TestExternalWaitExitCountsARecordedExit asserts that an exit already
// recorded when the context ends is reported as an exit. With both select
// cases ready Go picks one at random, so the call is repeated.
func TestExternalWaitExitCountsARecordedExit(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	exited := &externalInstance{exited: make(chan struct{})}
	close(exited.exited)
	for range 200 {
		require.True(t, exited.waitExit(ctx))
	}

	running := &externalInstance{exited: make(chan struct{})}
	require.False(t, running.waitExit(ctx))
}

// TestExternalTerminateReportsExitAtStopDeadline stops a plugin that exits at
// the moment the Stop phase times out: the process is gone, so Stop reports
// no error and sends no signal.
func TestExternalTerminateReportsExitAtStopDeadline(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep is not available")
	}
	// Both the exit and the deadline are ready when the phase is judged, in
	// either order of arrival, so the scenario is repeated.
	for range 30 {
		inst := newRaceInstance(
			t,
			10*time.Millisecond,
			exec.Command(sleep, "60"),
			nil,
		)
		inst.verified.Store(true)
		inst.control = stopFunc{stop: func(ctx context.Context) error {
			<-ctx.Done()
			_ = inst.cmd.Process.Kill()
			<-inst.exited
			return ctx.Err()
		}}
		require.NoError(t, inst.Stop(t.Context()))
	}
}

// TestExternalTerminateReapedBeforeExitIsRecorded stops an unverified plugin
// whose process is already reaped while cmd.Wait still copies its output, so
// the exit is not yet recorded and SIGTERM fails with os.ErrProcessDone. The
// plugin exited, so Stop reports no error once the exit is recorded.
func TestExternalTerminateReapedBeforeExitIsRecorded(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh is not available")
	}
	stderr := newGatedWriter(t)
	inst := newRaceInstance(
		t,
		10*time.Second,
		exec.Command(sh, "-c", "echo exiting >&2; exit 0"),
		stderr,
	)
	testutil.WaitForCondition(t, func() bool {
		return inst.cmd.Process.Signal(syscall.Signal(0)) != nil
	}, 10*time.Second, "process was not reaped")
	select {
	case <-inst.exited:
		t.Fatal("exit was recorded while its output was held")
	default:
	}
	releaseWhenStopping(inst, stderr, 200*time.Millisecond)

	require.NoError(t, inst.Stop(t.Context()))
	select {
	case <-inst.exited:
	default:
		t.Fatal("Stop returned before the plugin exit was recorded")
	}
}

// TestExternalTerminateExitedAfterSigtermBeforeKill stops a plugin that
// SIGTERM ends but whose exit is recorded only after the SIGTERM phase timed
// out, so the kill finds the process done. The plugin exited after SIGTERM and
// was not killed: an unverified plugin stopped as asked, and a verified one
// ignored only Stop.
func TestExternalTerminateExitedAfterSigtermBeforeKill(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh is not available")
	}
	for _, tc := range []struct {
		name     string
		verified bool
		want     string
	}{
		{"unverified", false, ""},
		{"verified", true, "ignored Stop and exited after SIGTERM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stderr := newGatedWriter(t)
			inst := newRaceInstance(
				t,
				300*time.Millisecond,
				exec.Command(sh, "-c", "echo started >&2; exec sleep 60"),
				stderr,
			)
			testutil.RequireReceive(
				t, stderr.wrote, 10*time.Second, "plugin did not start",
			)
			if tc.verified {
				inst.verified.Store(true)
				inst.control = stopFunc{stop: func(ctx context.Context) error {
					<-ctx.Done()
					return ctx.Err()
				}}
			}
			releaseWhenStopping(inst, stderr, 2*time.Second)

			err := inst.Stop(t.Context())
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
				require.NotContains(t, err.Error(), "killed")
			}
		})
	}
}
