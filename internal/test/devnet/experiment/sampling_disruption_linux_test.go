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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSamplingDisruptionRequiresExactTypedAbsentEndpoint(t *testing.T) {
	t.Parallel()
	path := "/trial/node.socket"
	missing := func(err error) *net.OpError {
		return &net.OpError{
			Op:   "dial",
			Net:  "unix",
			Addr: &net.UnixAddr{Name: path, Net: "unix"},
			Err:  err,
		}
	}
	for _, err := range []error{missing(syscall.ENOENT), missing(&os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}), fmt.Errorf("wrapped: %w", missing(syscall.ENOENT)), errors.Join(missing(syscall.ENOENT), missing(syscall.ECONNREFUSED)), &url.Error{Op: "Get", URL: "http://127.0.0.1:1/metrics", Err: missing(syscall.ECONNREFUSED)}} {
		require.True(t, absentEndpoint(err, path), "%v", err)
	}
	for _, err := range []error{nil, syscall.ENOENT, errors.New("no such file or directory"), io.EOF, context.DeadlineExceeded, missing(syscall.EACCES), errors.Join(missing(syscall.ENOENT), context.DeadlineExceeded), missing(errors.Join(syscall.ENOENT, context.DeadlineExceeded)), &net.OpError{Op: "read", Net: "unix", Addr: &net.UnixAddr{Name: path, Net: "unix"}, Err: syscall.ENOENT}} {
		require.False(t, absentEndpoint(err, path), "%v", err)
	}
	require.False(t, absentEndpoint(missing(syscall.ENOENT), "/other.socket"))
	foreign := missing(syscall.ENOENT)
	foreign.Addr = &net.UnixAddr{Name: "/other.socket", Net: "unix"}
	for _, joined := range []error{errors.Join(missing(syscall.ENOENT), foreign), errors.Join(missing(syscall.ENOENT), syscall.ENOENT)} {
		require.False(
			t,
			absentEndpoint(fmt.Errorf("wrapped: %w", joined), path),
		)
	}
}

func TestSamplingDisruptionsSeparateNodesAndCannotCloseALaterOperation(
	t *testing.T,
) {
	t.Parallel()
	var d SamplingDisruptions
	end, err := d.Begin("node", "one")
	require.NoError(t, err)
	_, err = d.Begin("node", "two")
	require.Error(t, err)
	other, err := d.Begin("other", "one")
	require.NoError(t, err)
	other()
	end()
	later, err := d.Begin("node", "two")
	require.NoError(t, err)
	defer later()
	end()
	d.mu.Lock()
	require.Equal(t, "two", d.active["node"])
	d.mu.Unlock()
	_, err = d.Begin("", "bad")
	require.Error(t, err)
	_, err = samplingDisruption([]*SamplingDisruptions{&d, &d})
	require.Error(t, err)
}

func TestSamplingDisruptionAllowsClosedStateDuringSameProcessReexec(
	t *testing.T,
) {
	t.Parallel()
	identity, err := InspectProcess(os.Getpid())
	require.NoError(t, err)
	p := &Process{
		Spec:     ProcessSpec{Name: "node", StateDirectory: t.TempDir()},
		Identity: identity,
	}
	require.NoError(t, p.Alive())
	require.ErrorContains(t, p.VerifyState(), "declared state tree is not open")
	endpoint := filepath.Join(p.Spec.StateDirectory, "node.socket")
	missing := &net.OpError{
		Op:   "dial",
		Net:  "unix",
		Addr: &net.UnixAddr{Name: endpoint, Net: "unix"},
		Err:  syscall.ENOENT,
	}
	var disruptions SamplingDisruptions
	end, err := disruptions.Begin("node", "restart")
	require.NoError(t, err)
	defer end()
	require.Equal(t, "restart", disruptions.unavailable(p, endpoint, missing))
	p.Identity.StartTicks++
	require.Empty(t, disruptions.unavailable(p, endpoint, missing))
	p.Identity = identity
	end()
	require.Empty(t, disruptions.unavailable(p, endpoint, missing))
}

func TestIPv6SamplerEndpointAbsencePreservesTypedDialFailure(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp6", "[::1]:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	identity, err := InspectProcess(os.Getpid())
	require.NoError(t, err)
	process := &Process{Identity: identity}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = process.VerifyEndpoint(ctx, address)
	require.Error(t, err)
	require.True(t, absentEndpoint(err, address), "%v", err)
}
