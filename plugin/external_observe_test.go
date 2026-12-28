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
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func newObservedInstance(
	t *testing.T,
) (*externalInstance, <-chan slog.Record) {
	t.Helper()
	host := NewHost()
	ch := make(chan slog.Record, 1024)
	host.SetLogger(slog.New(&recordHandler{ch: ch}))
	i := &externalInstance{
		host:       host,
		descriptor: Descriptor{Capability: externalTestCapability, Name: "obs"},
	}
	i.logs = &stderrLogger{inst: i, ctx: context.Background()}
	return i, ch
}

func TestStderrLoggerBoundsAnUnterminatedLine(t *testing.T) {
	t.Parallel()
	i, ch := newObservedInstance(t)
	chunk := []byte(strings.Repeat("x", maxStderrLine/4+1))
	for range 20 {
		n, err := i.logs.Write(chunk)
		require.NoError(t, err)
		require.Equal(t, len(chunk), n)
		require.LessOrEqual(t, i.logs.buf.Len(), maxStderrLine)
	}
	_, err := i.logs.Write([]byte("tail of the long line\nnext line\n"))
	require.NoError(t, err)

	long := awaitRecord(t, ch, func(a map[string]string) bool {
		return strings.HasPrefix(a["msg"], "xxx")
	})
	require.Len(t, long["msg"], maxStderrLine)
	next := awaitRecord(t, ch, func(map[string]string) bool { return true })
	require.Equal(t, "next line", next["msg"])
}

func TestStderrLoggerKeepsLinesWithinTheBound(t *testing.T) {
	t.Parallel()
	i, ch := newObservedInstance(t)
	exact := strings.Repeat("y", maxStderrLine)
	_, err := i.logs.Write([]byte("a\nb"))
	require.NoError(t, err)
	_, err = i.logs.Write([]byte("c\n" + exact + "\n"))
	require.NoError(t, err)
	for _, want := range []string{"a", "bc", exact} {
		got := awaitRecord(t, ch, func(map[string]string) bool { return true })
		require.Equal(t, want, got["msg"])
	}
}

type countingControl struct {
	pluginrpc.ControlClient
	metricsCalls atomic.Int32
}

func (c *countingControl) Metrics(
	context.Context,
	*pluginrpc.MetricsRequest,
	...grpc.CallOption,
) (*pluginrpc.MetricsResponse, error) {
	c.metricsCalls.Add(1)
	return &pluginrpc.MetricsResponse{}, nil
}

// A plugin that failed is no longer scraped, and its collector, which a
// registry cannot unregister, no longer holds the instance.
func TestFailedPluginIsNoLongerScrapedOrRetained(t *testing.T) {
	t.Parallel()
	i, _ := newObservedInstance(t)
	control := &countingControl{}
	i.control = control
	i.cfg.KeepaliveTimeout = testutil.AsyncWait
	reg := prometheus.NewRegistry()
	_, setErr := i.host.SetMetrics(reg)
	require.NoError(t, setErr)
	require.NoError(t, i.registerMetrics())

	_, err := reg.Gather()
	require.NoError(t, err)
	require.Equal(t, int32(1), control.metricsCalls.Load())

	i.fail(reasonExit, errors.New("plugin process exited"))
	_, err = reg.Gather()
	require.NoError(t, err)
	require.Equal(t, int32(1), control.metricsCalls.Load())
	require.Nil(t, i.scrape.inst.Load())
}
