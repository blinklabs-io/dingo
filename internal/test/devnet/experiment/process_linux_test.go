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
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/startgate"
	"github.com/stretchr/testify/require"
)

var fixtureStartGate = flag.String(
	startgate.ArgumentName,
	"",
	"internal controller start gate",
)

func TestProcessFixture(t *testing.T) {
	if os.Getenv("DINGO_EXPERIMENT_CHILD") != "1" {
		return
	}
	if err := startgate.AwaitValue(*fixtureStartGate); err != nil {
		os.Exit(8)
	}
	if os.Getenv("DINGO_EXPERIMENT_FINITE") == "1" {
		if _, err := io.ReadAll(os.Stdin); err != nil {
			os.Exit(7)
		}
		fmt.Println(`{"finite":true}`)
		return
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer cancel()
	f, err := os.Create(
		filepath.Join(os.Getenv("DINGO_EXPERIMENT_STATE"), "database"),
	)
	if err != nil {
		os.Exit(2)
	}
	defer f.Close() //nolint:errcheck
	network, address := "tcp", "127.0.0.1:0"
	if os.Getenv("DINGO_EXPERIMENT_DUAL") == "1" {
		address = ":0"
	}
	if os.Getenv("DINGO_EXPERIMENT_V6ONLY") == "1" {
		network, address = "tcp6", "[::]:0"
	}
	listener, err := net.Listen(network, address)
	if os.Getenv("DINGO_EXPERIMENT_MAPPED") == "1" {
		if listener != nil {
			_ = listener.Close()
		}
		listener, err = mappedTCPFixtureListener()
	}
	if err != nil {
		os.Exit(3)
	}
	defer listener.Close() //nolint:errcheck
	unixPath := filepath.Join(
		os.Getenv("DINGO_EXPERIMENT_STATE"),
		"binding.socket",
	)
	unixListener, err := net.Listen("unix", unixPath)
	if err != nil {
		os.Exit(5)
	}
	defer unixListener.Close() //nolint:errcheck
	if err := os.Rename(unixPath, filepath.Join(os.Getenv("DINGO_EXPERIMENT_STATE"), "node.socket")); err != nil {
		os.Exit(6)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"endpoint": listener.Addr().String(), "large": strings.Repeat("x", 128*1024)}); err != nil {
		os.Exit(4)
	}
	if os.Getenv("DINGO_EXPERIMENT_CORRUPT") == "1" {
		fmt.Print("{\"Name\":\"interrupted")
		<-ctx.Done()
		return
	}
	accepted := make(chan net.Conn, 1)
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	select {
	case conn := <-accepted:
		if conn != nil {
			defer conn.Close() //nolint:errcheck
		}
		if os.Getenv("DINGO_EXPERIMENT_EXIT_AFTER_ACCEPT") == "1" {
			fmt.Println(`{"kind":"terminal"}`)
			return
		}
	case <-ctx.Done():
		_ = listener.Close()
	}
	<-ctx.Done()
	_ = listener.Close()
	<-acceptDone
	fmt.Println(`{"kind":"stopped"}`)
}

func TestGatedProcessHasNoStateOrNetworkEffectsBeforeRelease(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := fixtureSpec(t)
	s.StartGate = true
	ready := make(chan string, 1)
	p, err := StartProcessGated(
		ctx,
		s,
		t.TempDir(),
		NewJournal(io.Discard),
		nil,
		func(record JSONRecord) error {
			var message struct {
				Endpoint string `json:"endpoint"`
			}
			if err := json.Unmarshal(record.Raw, &message); err != nil {
				return err
			}
			if message.Endpoint != "" {
				ready <- message.Endpoint
			}
			return nil
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(
			context.WithoutCancel(t.Context()),
			5*time.Second,
		)
		defer stopCancel()
		require.NoError(t, p.Stop(stop))
	})
	require.NoError(t, p.Alive())
	now := time.Now()
	sample, err := ReadResources(p, now, now, nil)
	require.NoError(t, err)
	require.Positive(t, sample.RSSBytes)
	require.NoFileExists(t, filepath.Join(s.StateDirectory, "database"))
	require.NoFileExists(t, filepath.Join(s.StateDirectory, "node.socket"))
	select {
	case endpoint := <-ready:
		t.Fatalf("child opened endpoint %q before gate release", endpoint)
	default:
	}
	require.Error(t, p.VerifyState())

	var boundary bool
	require.NoError(t, p.ReleaseStartGate(func() error {
		boundary = true
		return nil
	}))
	require.True(t, boundary)
	require.Error(t, p.ReleaseStartGate(func() error {
		t.Fatal("a released gate must not run another boundary callback")
		return nil
	}))

	var endpoint string
	select {
	case endpoint = <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.FileExists(t, filepath.Join(s.StateDirectory, "database"))
	require.NoError(t, p.VerifyState())
	require.NoError(t, p.VerifyEndpoint(ctx, endpoint))
}

func TestGatedProcessBoundaryFailureAndAbortFailClosed(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := fixtureSpec(t)
	s.StartGate = true
	p, err := StartProcessGated(
		ctx,
		s,
		t.TempDir(),
		NewJournal(io.Discard),
		nil,
		nil,
	)
	require.NoError(t, err)
	boundaryAttempts := 0
	require.ErrorContains(
		t,
		p.ReleaseStartGate(func() error {
			boundaryAttempts++
			return errors.New("boundary")
		}),
		"boundary",
	)
	require.Error(t, p.ReleaseStartGate(func() error {
		boundaryAttempts++
		return nil
	}))
	require.Equal(t, 1, boundaryAttempts)
	require.NoFileExists(t, filepath.Join(s.StateDirectory, "database"))
	require.NoError(t, p.startGate.Abort())
	require.Error(t, p.Wait(ctx))
	require.NoFileExists(t, filepath.Join(s.StateDirectory, "database"))
	stop, stopCancel := context.WithTimeout(
		context.WithoutCancel(t.Context()),
		5*time.Second,
	)
	defer stopCancel()
	require.Error(t, p.Stop(stop))
}

func TestStartGateCannotBeBypassedThroughOrdinaryProcessAPIs(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := fixtureSpec(t)
	s.StartGate = true
	_, err := StartProcess(
		ctx, s, t.TempDir(), NewJournal(io.Discard), nil, nil,
	)
	require.ErrorContains(t, err, "gated")
	_, err = StartCommand(ctx, s, t.TempDir(), NewJournal(io.Discard), nil)
	require.ErrorContains(t, err, "gated")
	_, err = AttachProcess(s, os.Getpid(), NewJournal(io.Discard))
	require.ErrorContains(t, err, "gated")
}

func mappedTCPFixtureListener() (net.Listener, error) {
	fd, err := syscall.Socket(
		syscall.AF_INET6,
		syscall.SOCK_STREAM,
		syscall.IPPROTO_TCP,
	)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "mapped-listener")
	defer f.Close() //nolint:errcheck
	if err = syscall.SetsockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY, 0); err != nil {
		return nil, err
	}
	addr := &syscall.SockaddrInet6{
		Addr: [16]byte{10: 0xff, 11: 0xff, 12: 127, 15: 1},
	}
	if err = syscall.Bind(fd, addr); err != nil {
		return nil, err
	}
	if err = syscall.Listen(fd, 1); err != nil {
		return nil, err
	}
	return net.FileListener(f)
}

func fixtureSpec(t *testing.T) ProcessSpec {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	digest, err := FileSHA256(exe)
	require.NoError(t, err)
	// Filesystem Unix sockets must fit Linux's path limit even when TMPDIR
	// names a long worktree path for the surrounding devnet scripts.
	temporary, err := os.MkdirTemp("/tmp", "dingo-experiment-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(temporary)) })
	root, err := filepath.EvalSymlinks(temporary)
	require.NoError(t, err)
	return ProcessSpec{
		Name: "node", Generation: 1, Executable: exe, SHA256: digest, Arguments: []string{"-test.run=^TestProcessFixture$"}, Directory: root, StateDirectory: root,
		Environment: []string{
			"DINGO_EXPERIMENT_CHILD=1",
			"DINGO_EXPERIMENT_STATE=" + root,
		},
	}
}

func TestOwnedProcessAttachIdentityAndResourceSampling(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var raw bytes.Buffer
	j := NewJournal(&raw)
	ready := make(chan string, 1)
	s := fixtureSpec(t)
	p, err := StartProcess(
		ctx,
		s,
		t.TempDir(),
		j,
		nil,
		func(record JSONRecord) error {
			var row struct {
				Endpoint string `json:"endpoint"`
			}
			if err := json.Unmarshal(record.Raw, &row); err != nil {
				return err
			}
			if row.Endpoint != "" {
				ready <- row.Endpoint
			}
			return nil
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, p.Stop(stop))
	})
	var address string
	select {
	case address = <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, p.VerifyState())
	require.NoError(t, p.VerifyEndpoint(ctx, address))
	require.NoError(
		t,
		p.VerifyEndpoint(ctx, filepath.Join(s.StateDirectory, "node.socket")),
	)
	require.Error(t, p.VerifyEndpoint(ctx, "127.0.0.1:1"))
	_, err = p.FinalizedStreamArtifact("stdout")
	require.ErrorContains(t, err, "not finalized")
	attached, err := AttachProcess(s, p.Identity.PID, j)
	require.NoError(t, err)
	require.Error(
		t,
		attached.Stop(ctx),
		"attachments have no disruption authority",
	)
	require.NoError(
		t,
		p.Alive(),
		"rejecting an attachment stop leaves the daemon alive",
	)
	wrong := s
	wrong.Arguments = []string{"different"}
	_, err = AttachProcess(wrong, p.Identity.PID, j)
	require.Error(t, err)
	changed := &Process{Identity: attached.Identity}
	changed.Identity.StartTicks++
	require.Error(
		t,
		changed.Alive(),
		"a reused PID cannot match a different generation",
	)
	now := time.Now()
	sample, err := ReadResources(p, now, now, nil)
	require.NoError(t, err)
	require.Equal(t, p.Identity.PID, sample.Identity.PID)
	require.NotEqual(t, os.Getpid(), sample.Identity.PID)
	require.Positive(t, sample.RSSBytes)
	require.Positive(t, sample.OSThreads)
	_, err = ReadResources(p, now.Add(-200*time.Millisecond), now, nil)
	require.ErrorContains(t, err, "deadline")
	_, err = ReadResources(
		p,
		time.Now(),
		now.Add(-2*time.Second),
		&ResourceSample{},
	)
	require.ErrorContains(t, err, "interval")
	sampling, cancelSampling := context.WithCancel(ctx)
	result := make(chan error, 1)
	baseline := make(chan time.Time, 1)
	go func() {
		result <- SampleResourcesWithBaseline(
			sampling,
			p,
			j,
			false,
			0,
			baseline,
		)
	}()
	select {
	case at := <-baseline:
		require.False(t, at.IsZero())
	case err := <-result:
		require.NoError(t, err, "resource sampler stopped before its baseline")
		t.Fatal("resource sampler stopped before its baseline without an error")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	timer := time.NewTimer(2200 * time.Millisecond)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		t.Fatal(ctx.Err())
	}
	shutdownNS := time.Since(j.start).Nanoseconds()
	cancelSampling()
	require.NoError(t, <-result)
	require.NoError(t, p.Stop(ctx))
	require.Error(t, p.Alive())
	require.NoError(t, j.Finish(nil))
	var samples int
	var sealed int
	var resourceFinal int
	var samplerAnchor, lastReadStart int64
	require.NoError(t, ReadJournal(&raw, func(r Record) error {
		if r.Kind == "resource.sampler.start" {
			var anchor struct {
				ControllerNS int64 `json:"controller_elapsed_ns"`
			}
			require.NoError(t, json.Unmarshal(r.Data, &anchor))
			samplerAnchor = anchor.ControllerNS
		}
		if r.Kind == "resource.sample" {
			var sample ResourceSample
			require.NoError(t, json.Unmarshal(r.Data, &sample))
			lastReadStart = samplerAnchor + sample.CounterStartNS
			samples++
		}
		if r.Kind == "resource.sampler.final" {
			var final struct {
				Samples  int    `json:"samples"`
				Complete bool   `json:"complete"`
				Error    string `json:"error"`
			}
			require.NoError(t, json.Unmarshal(r.Data, &final))
			require.Equal(t, samples, final.Samples)
			require.True(t, final.Complete)
			require.Empty(t, final.Error)
			resourceFinal++
		}
		if r.Kind == "stream.final" {
			var artifact RawArtifact
			require.NoError(t, json.Unmarshal(r.Data, &artifact))
			stream := strings.TrimPrefix(r.Source, p.Spec.Name+".")
			owned, err := p.FinalizedStreamArtifact(stream)
			require.NoError(t, err)
			require.Equal(t, artifact, owned)
			require.True(t, artifact.Complete)
			require.Equal(t, "gzip", artifact.Compression)
			path := filepath.Join(p.directory, artifact.Artifact)
			stored, err := FileSHA256(path)
			require.NoError(t, err)
			require.Equal(t, artifact.StoredSHA256, stored)
			f, err := os.Open(path)
			require.NoError(t, err)
			z, err := gzip.NewReader(f)
			require.NoError(t, err)
			payload, err := io.ReadAll(z)
			require.NoError(t, err)
			require.NoError(t, z.Close())
			require.NoError(t, f.Close())
			digest := sha256.Sum256(payload)
			require.Equal(t, artifact.SHA256, hex.EncodeToString(digest[:]))
			require.EqualValues(t, len(payload), artifact.Bytes)
			sealed++
		}
		return nil
	}))
	require.GreaterOrEqual(
		t,
		lastReadStart,
		shutdownNS,
		"resource sampling must close the measurement window before daemon shutdown",
	)
	require.Equal(t, 1, resourceFinal)
	require.GreaterOrEqual(t, samples, 3)
	require.Equal(
		t,
		2,
		sealed,
		"both process output streams must finalize, including an empty stderr",
	)
}

func TestResourceSamplerFinalCounterDoesNotWaitForAnotherGrid(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var raw bytes.Buffer
	journal := NewJournal(&raw)
	process, err := StartProcess(
		ctx,
		fixtureSpec(t),
		t.TempDir(),
		journal,
		nil,
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer stopCancel()
		require.NoError(t, process.Stop(stop))
	})
	baseline := make(chan time.Time, 1)
	finalizer := NewResourceSamplerFinalizer()
	result := make(chan error, 1)
	go func() {
		result <- SampleResourcesWithFinalCounter(
			ctx,
			process,
			journal,
			false,
			0,
			baseline,
			finalizer,
		)
	}()
	select {
	case <-baseline:
	case err := <-result:
		require.NoError(t, err)
		t.Fatal("resource sampler stopped before its baseline")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, finalizer.Finalize(ctx))
	require.NoError(t, <-result)
	require.NoError(t, process.Stop(ctx))
	require.NoError(t, journal.Finish(nil))

	var kinds []string
	require.NoError(t, ReadJournal(&raw, func(row Record) error {
		if strings.HasPrefix(row.Kind, "resource.") {
			kinds = append(kinds, row.Kind)
		}
		return nil
	}))
	require.Equal(t, []string{
		"resource.sampler.start",
		"resource.sample",
		"resource.final_counter",
		"resource.sampler.final",
	}, kinds)
}

func TestResourceSamplerFinalCounterRetainsTerminalGenerationBeforeReap(
	t *testing.T,
) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var raw bytes.Buffer
	journal := NewJournal(&raw)
	endpoint := make(chan string, 1)
	spec := fixtureSpec(t)
	spec.WaitBeforeReap = true
	spec.Environment = append(
		spec.Environment,
		"DINGO_EXPERIMENT_EXIT_AFTER_ACCEPT=1",
	)
	process, err := StartProcess(
		ctx,
		spec,
		t.TempDir(),
		journal,
		nil,
		func(record JSONRecord) error {
			var row struct {
				Endpoint string `json:"endpoint"`
			}
			if err := json.Unmarshal(record.Raw, &row); err != nil {
				return err
			}
			if row.Endpoint != "" {
				endpoint <- row.Endpoint
			}
			return nil
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		require.NoError(t, process.Stop(stop))
	})
	baseline := make(chan time.Time, 1)
	finalizer := NewResourceSamplerFinalizer()
	result := make(chan error, 1)
	go func() {
		result <- SampleResourcesWithFinalCounter(
			ctx,
			process,
			journal,
			false,
			0,
			baseline,
			finalizer,
		)
	}()
	select {
	case <-baseline:
	case err := <-result:
		require.NoError(t, err)
		t.Fatal("resource sampler stopped before its baseline")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var address string
	select {
	case address = <-endpoint:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	connection, err := net.Dial("tcp", address)
	require.NoError(t, err)
	require.NoError(t, connection.Close())
	require.NoError(t, finalizer.Finalize(ctx))
	require.NoError(t, <-result)
	require.NoError(t, process.AwaitTerminal(ctx))
	_, completed := process.CompletionTime()
	require.False(t, completed)
	require.NoError(t, process.ReleaseReap())
	require.NoError(t, process.Wait(ctx))
	require.NoError(t, process.Stop(ctx))
	require.NoError(t, journal.Finish(nil))

	var regular, terminal ResourceSample
	var kinds []string
	require.NoError(t, ReadJournal(&raw, func(row Record) error {
		if strings.HasPrefix(row.Kind, "resource.") {
			kinds = append(kinds, row.Kind)
		}
		switch row.Kind {
		case "resource.sample":
			return json.Unmarshal(row.Data, &regular)
		case "resource.final_counter":
			return json.Unmarshal(row.Data, &terminal)
		default:
			return nil
		}
	}))
	require.Equal(t, []string{
		"resource.sampler.start",
		"resource.sample",
		"resource.final_counter",
		"resource.sampler.final",
	}, kinds)
	require.True(t, terminal.Terminal)
	require.True(t, terminal.GaugesCarried)
	require.Equal(t, regular.RSSBytes, terminal.RSSBytes)
	require.Equal(t, regular.OSThreads, terminal.OSThreads)
	require.GreaterOrEqual(t, terminal.CPUSeconds, regular.CPUSeconds)
	require.GreaterOrEqual(t, terminal.ReadBytes, regular.ReadBytes)
	require.GreaterOrEqual(t, terminal.WriteBytes, regular.WriteBytes)
	require.Greater(t, terminal.WriteChars, regular.WriteChars)
}

func TestPreReapProcessStopReleasesTerminalBoundary(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	spec := fixtureSpec(t)
	spec.WaitBeforeReap = true
	process, err := StartProcess(
		ctx,
		spec,
		t.TempDir(),
		NewJournal(io.Discard),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, process.Stop(ctx))
	require.True(t, process.OwnerStopInitiated())
	_, completed := process.CompletionTime()
	require.True(t, completed)
	require.Error(t, process.Alive())
}

func TestPreReapProcessStopPreservesNaturalTerminalExit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	endpoint := make(chan string, 1)
	spec := fixtureSpec(t)
	spec.WaitBeforeReap = true
	spec.Environment = append(
		spec.Environment,
		"DINGO_EXPERIMENT_EXIT_AFTER_ACCEPT=1",
	)
	process, err := StartProcess(
		ctx,
		spec,
		t.TempDir(),
		NewJournal(io.Discard),
		nil,
		func(record JSONRecord) error {
			var row struct {
				Endpoint string `json:"endpoint"`
			}
			if err := json.Unmarshal(record.Raw, &row); err != nil {
				return err
			}
			if row.Endpoint != "" {
				endpoint <- row.Endpoint
			}
			return nil
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		require.NoError(t, process.Stop(stop))
	})

	var address string
	select {
	case address = <-endpoint:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	connection, err := net.Dial("tcp", address)
	require.NoError(t, err)
	require.NoError(t, connection.Close())
	require.NoError(t, process.AwaitTerminal(ctx))
	require.NoError(t, process.Stop(ctx))
	require.False(t, process.OwnerStopInitiated())
	_, completed := process.CompletionTime()
	require.True(t, completed)
}

func TestResourceSamplerFinalCounterWinsReadyTick(t *testing.T) {
	t.Parallel()
	tick := make(chan time.Time, 1)
	finalizer := &ResourceSamplerFinalizer{
		requests: make(chan resourceSamplerFinalRequest, 1),
	}
	request := resourceSamplerFinalRequest{result: make(chan error, 1)}
	tick <- time.Now()
	finalizer.requests <- request

	select {
	case <-tick:
		got, ok := takeResourceSamplerFinalRequest(finalizer)
		require.True(t, ok)
		require.Equal(t, request.result, got.result)
	default:
		t.Fatal("simultaneously ready sampler tick was not ready")
	}
}

var errRejectSamplerFinal = errors.New("reject sampler final")

type rejectSamplerFinalWriter struct {
	bytes.Buffer
}

func (w *rejectSamplerFinalWriter) Write(data []byte) (int, error) {
	if bytes.Contains(data, []byte(`"kind":"resource.sampler.final"`)) {
		return 0, errRejectSamplerFinal
	}
	return w.Buffer.Write(data)
}

func TestResourceSamplerFinalCounterAcknowledgesDurableFinal(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var raw rejectSamplerFinalWriter
	journal := NewJournal(&raw)
	process, err := StartProcess(
		ctx,
		fixtureSpec(t),
		t.TempDir(),
		journal,
		nil,
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer stopCancel()
		require.ErrorIs(t, process.Stop(stop), errRejectSamplerFinal)
	})
	baseline := make(chan time.Time, 1)
	finalizer := NewResourceSamplerFinalizer()
	result := make(chan error, 1)
	go func() {
		result <- SampleResourcesWithFinalCounter(
			ctx,
			process,
			journal,
			false,
			0,
			baseline,
			finalizer,
		)
	}()
	select {
	case <-baseline:
	case err := <-result:
		require.NoError(t, err)
		t.Fatal("resource sampler stopped before its baseline")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.ErrorIs(t, finalizer.Finalize(ctx), errRejectSamplerFinal)
	require.ErrorIs(t, <-result, errRejectSamplerFinal)
	require.Contains(t, raw.String(), `"kind":"resource.final_counter"`)
}

func TestReferenceTracerSocketRejectsAnotherProcessOwner(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	journal := NewJournal(io.Discard)
	start := func(name string) (*Process, ProcessSpec) {
		t.Helper()
		spec := fixtureSpec(t)
		spec.Name = name
		ready := make(chan struct{}, 1)
		process, err := StartProcess(
			ctx,
			spec,
			t.TempDir(),
			journal,
			nil,
			func(record JSONRecord) error {
				var row struct {
					Endpoint string `json:"endpoint"`
				}
				if err := json.Unmarshal(record.Raw, &row); err != nil {
					return err
				}
				if row.Endpoint != "" {
					ready <- struct{}{}
				}
				return nil
			},
		)
		require.NoError(t, err)
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return process, spec
	}
	first, _ := start("reference-tracer")
	second, secondSpec := start("other-process")
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(
			context.WithoutCancel(t.Context()),
			5*time.Second,
		)
		defer stopCancel()
		require.NoError(t, errors.Join(
			first.Stop(stopCtx),
			second.Stop(stopCtx),
		))
	})
	require.ErrorContains(t, first.VerifyEndpoint(
		ctx,
		filepath.Join(secondSpec.StateDirectory, "node.socket"),
	), "peer credentials do not belong")
}

func TestProcessCaptureFailureInvalidatesAnOtherwiseCleanExit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := fixtureSpec(t)
	s.Environment = append(s.Environment, "DINGO_EXPERIMENT_CORRUPT=1")
	j := NewJournal(&bytes.Buffer{})
	ready := make(chan struct{}, 1)
	p, err := StartProcess(
		ctx,
		s,
		t.TempDir(),
		j,
		nil,
		func(JSONRecord) error { ready <- struct{}{}; return nil },
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(
			context.WithoutCancel(t.Context()),
			5*time.Second,
		)
		defer cancel()
		_ = p.Stop(stop)
	})
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err = p.Stop(ctx)
	require.ErrorContains(t, err, "torn JSON")
	require.Error(t, p.Alive())
}

func TestTCPListenerOwnership(t *testing.T) {
	t.Parallel()
	encode := func(ip net.IP) string {
		ip = append(net.IP(nil), ip...)
		for i := 0; i < len(ip); i += 4 {
			word := binary.NativeEndian.Uint32(ip[i : i+4])
			binary.BigEndian.PutUint32(ip[i:i+4], word)
		}
		return strings.ToUpper(hex.EncodeToString(ip))
	}
	for _, address := range []string{"127.0.0.1", "::1"} {
		t.Run(address, func(t *testing.T) {
			t.Parallel()
			ip := net.ParseIP(address)
			if v4 := ip.To4(); v4 != nil {
				ip = v4
			}
			data := []byte(
				"sl local_address rem_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode\n" +
					"0: " + encode(
					ip,
				) + ":2328 00000000:0000 0A 0:0 00:0 0 0 0 123\n",
			)
			match, err := ownsTCPListener(
				data,
				ip,
				9000,
				map[uint64]bool{123: true},
			)
			require.NoError(t, err)
			require.True(t, match)
			match, err = ownsTCPListener(
				data,
				ip,
				9000,
				map[uint64]bool{456: true},
			)
			require.NoError(t, err)
			require.False(
				t,
				match,
				"another process's socket cannot establish ownership",
			)
			match, err = ownsTCPListener(
				data,
				ip,
				9001,
				map[uint64]bool{123: true},
			)
			require.NoError(t, err)
			require.False(t, match)
		})
	}
	_, err := ownsTCPListener(
		[]byte("sl local_address\n0: torn\n"),
		net.ParseIP("127.0.0.1"),
		9000,
		nil,
	)
	require.Error(t, err)
}

// completedAt is when a waited process completed: the later of its reaper's
// exit time and its capture goroutine's drain time. CompletedBefore requires
// both, and nothing orders the two goroutines that write them.
func completedAt(p *Process) time.Time {
	if p.exitedAt.After(p.capturedAt) {
		return p.exitedAt
	}
	return p.capturedAt
}

// requireWaitAcceptsExpiredDeadlineAfterCompletion checks that a deadline
// which expired after the process completed is not reported as a timeout.
func requireWaitAcceptsExpiredDeadlineAfterCompletion(
	t *testing.T,
	p *Process,
) {
	t.Helper()
	expired, cancelExpired := context.WithDeadline(
		t.Context(),
		completedAt(p).Add(time.Millisecond),
	)
	defer cancelExpired()
	<-expired.Done()
	for range 100 {
		require.NoError(t, p.Wait(expired))
	}
}

// The reaper and capture goroutines finish in either order. A process reaped
// after its pipes drained has completed at its exit time, not its drain time.
func TestWaitAcceptsExpiredDeadlineAfterLateReap(t *testing.T) {
	t.Parallel()
	capturedAt := time.Now().Add(-time.Hour)
	p := &Process{
		cmd:         &exec.Cmd{},
		done:        make(chan struct{}),
		captureDone: make(chan struct{}),
		capturedAt:  capturedAt,
		exitedAt:    capturedAt.Add(10 * time.Millisecond),
	}
	close(p.done)
	close(p.captureDone)
	requireWaitAcceptsExpiredDeadlineAfterCompletion(t, p)
	// A deadline between drain and exit still precedes completion.
	early, cancelEarly := context.WithDeadline(
		t.Context(),
		capturedAt.Add(5*time.Millisecond),
	)
	defer cancelEarly()
	<-early.Done()
	require.ErrorIs(t, p.Wait(early), context.DeadlineExceeded)
}

func TestFiniteCommandCapturesAnImmediateExit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := fixtureSpec(t)
	s.Environment = append(s.Environment, "DINGO_EXPERIMENT_FINITE=1")
	var raw bytes.Buffer
	j := NewJournal(&raw)
	seen := make(chan struct{}, 1)
	child, err := StartCommand(
		ctx,
		s,
		t.TempDir(),
		j,
		func(record JSONRecord) error {
			if bytes.Contains(record.Raw, []byte(`"finite":true`)) {
				seen <- struct{}{}
			}
			return nil
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(
			context.WithoutCancel(t.Context()),
			5*time.Second,
		)
		defer cancel()
		_ = child.Stop(stop)
	})
	require.NoError(t, child.Wait(ctx))
	requireWaitAcceptsExpiredDeadlineAfterCompletion(t, child)
	cancelled, cancelWait := context.WithCancel(ctx)
	cancelWait()
	require.ErrorIs(t, child.Wait(cancelled), context.Canceled)
	for _, early := range []bool{false, true} {
		read, write, err := os.Pipe()
		require.NoError(t, err)
		defer read.Close() //nolint:errcheck
		start := child.exitedAt.Add(-200 * time.Millisecond)
		if early {
			start = child.exitedAt.Add(-50 * time.Millisecond)
		}
		peer := ExternalPeer{
			Process: child,
			plan: PeerPlan{
				DurationNS: int64(100 * time.Millisecond),
				Roles:      []PeerRole{{ID: "role"}},
			},
			control:  write,
			prepared: true,
			final:    true,
			finals:   map[string]bool{"role": true},
			start:    start,
		}
		err = peer.Finish(ctx)
		if early {
			require.ErrorContains(t, err, "offer window")
		} else {
			require.NoError(t, err)
		}
	}
	require.Len(t, seen, 1, "immediate-exit output must be fully drained")
	require.NoError(t, child.Stop(ctx))
	require.Equal(t, "opened-executable", child.Identity.Attestation)
	require.Equal(t, s.SHA256, child.Identity.SHA256)
	require.ErrorContains(t, child.Alive(), "cannot attest a live daemon")
	require.NoError(t, j.Finish(nil))
	require.NoError(t, ReadJournal(&raw, nil))
}

func TestFailedStartupDrainClosesOnlyItsOwnedReadEnds(t *testing.T) {
	t.Parallel()
	read, write, err := os.Pipe()
	require.NoError(t, err)
	defer write.Close() //nolint:errcheck
	defer read.Close()  //nolint:errcheck
	p := &Process{captureDone: make(chan struct{}), readers: []*os.File{read}}
	go func() {
		err := CaptureStream(
			read,
			io.Discard,
			NewJournal(io.Discard),
			"node",
			1,
			nil,
		)
		p.captureMu.Lock()
		p.captureErr = err
		p.captureMu.Unlock()
		close(p.captureDone)
	}()
	fallback, cancelFallback := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelFallback()
	var forced atomic.Bool
	stop := context.AfterFunc(
		fallback,
		func() { forced.Store(true); _ = write.Close() },
	)
	defer stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.drainFailedStartup(ctx), context.Canceled)
	require.False(
		t,
		forced.Load(),
		"capture must not wait for an unrelated writer to exit",
	)
}

func TestResourceCadenceBoundsEveryCounterObservation(t *testing.T) {
	t.Parallel()
	previous := ResourceSample{
		CounterStartNS: 0,
		CounterEndNS:   int64(100 * time.Millisecond),
	}
	current := ResourceSample{
		CounterStartNS: int64(1085 * time.Millisecond),
		CounterEndNS:   int64(1185 * time.Millisecond),
	}
	require.ErrorContains(
		t,
		resourceIntervalError(previous, current),
		"interval",
	)
	previous.CounterEndNS = int64(5 * time.Millisecond)
	current.CounterStartNS = int64(995 * time.Millisecond)
	current.CounterEndNS = int64(1005 * time.Millisecond)
	require.NoError(t, resourceIntervalError(previous, current))
}

func TestProcessDirectoryIdentityAcceptsAnAbsoluteSymlink(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	link := filepath.Join(t.TempDir(), "working-directory")
	require.NoError(t, os.Symlink(directory, link))
	spec := ProcessSpec{
		Directory: link,
		SHA256:    "image",
		Arguments: []string{"argument"},
	}
	identity := ProcessIdentity{
		WorkingDirectory: directory,
		SHA256:           "image",
		Arguments:        []string{"image", "argument"},
	}
	require.NoError(t, verifyProcess(spec, identity))
	identity.WorkingDirectory = t.TempDir()
	require.Error(t, verifyProcess(spec, identity))
}

func TestOwnedIPv4EndpointOnIPv6Listeners(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"DUAL", "MAPPED", "V6ONLY"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			spec := fixtureSpec(t)
			spec.Environment = append(
				spec.Environment,
				"DINGO_EXPERIMENT_"+kind+"=1",
			)
			ready := make(chan string, 1)
			j := NewJournal(io.Discard)
			child, err := StartProcess(
				ctx,
				spec,
				t.TempDir(),
				j,
				nil,
				func(record JSONRecord) error {
					var message struct {
						Endpoint string `json:"endpoint"`
					}
					if err := json.Unmarshal(record.Raw, &message); err != nil {
						return err
					}
					if message.Endpoint != "" {
						ready <- message.Endpoint
					}
					return nil
				},
			)
			require.NoError(t, err)
			t.Cleanup(func() {
				stop, cancel := context.WithTimeout(
					context.WithoutCancel(t.Context()),
					5*time.Second,
				)
				defer cancel()
				require.NoError(t, child.Stop(stop))
			})
			var endpoint string
			select {
			case endpoint = <-ready:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, port, err := net.SplitHostPort(endpoint)
			require.NoError(t, err)
			err = child.VerifyEndpoint(ctx, net.JoinHostPort("127.0.0.1", port))
			if kind == "V6ONLY" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
