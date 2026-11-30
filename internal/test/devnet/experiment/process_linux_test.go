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
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProcessFixture(t *testing.T) {
	if os.Getenv("DINGO_EXPERIMENT_CHILD") != "1" {
		return
	}
	if os.Getenv("DINGO_EXPERIMENT_FINITE") == "1" {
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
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
	<-ctx.Done()
	fmt.Println(`{"kind":"stopped"}`)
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
	require.NoError(t, p.VerifyEndpoint(address))
	require.NoError(
		t,
		p.VerifyEndpoint(filepath.Join(s.StateDirectory, "node.socket")),
	)
	require.Error(t, p.VerifyEndpoint("127.0.0.1:1"))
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
	sample, err := ReadResources(p, now, now, time.Time{})
	require.NoError(t, err)
	require.Equal(t, p.Identity.PID, sample.Identity.PID)
	require.NotEqual(t, os.Getpid(), sample.Identity.PID)
	require.Positive(t, sample.RSSBytes)
	require.Positive(t, sample.OSThreads)
	_, err = ReadResources(p, now.Add(-200*time.Millisecond), now, time.Time{})
	require.ErrorContains(t, err, "deadline")
	_, err = ReadResources(p, time.Now(), now, now.Add(-2*time.Second))
	require.ErrorContains(t, err, "interval")
	sampling, cancelSampling := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() { result <- SampleResources(sampling, p, j, false, 0) }()
	timer := time.NewTimer(2200 * time.Millisecond)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		t.Fatal(ctx.Err())
	}
	cancelSampling()
	require.NoError(t, <-result)
	require.NoError(t, p.Stop(ctx))
	require.Error(t, p.Alive())
	require.NoError(t, j.Finish(nil))
	var samples int
	var sealed int
	require.NoError(t, ReadJournal(&raw, func(r Record) error {
		if r.Kind == "resource.sample" {
			samples++
		}
		if r.Kind == "stream.final" {
			var artifact RawArtifact
			require.NoError(t, json.Unmarshal(r.Data, &artifact))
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
	require.GreaterOrEqual(t, samples, 3)
	require.Equal(
		t,
		2,
		sealed,
		"both process output streams must finalize, including an empty stderr",
	)
}

func TestProcessCaptureFailureInvalidatesAnOtherwiseCleanExit(t *testing.T) {
	t.Parallel()
	s := fixtureSpec(t)
	s.Environment = append(s.Environment, "DINGO_EXPERIMENT_CORRUPT=1")
	j := NewJournal(&bytes.Buffer{})
	ready := make(chan struct{}, 1)
	p, err := StartProcess(
		s,
		t.TempDir(),
		j,
		nil,
		func(JSONRecord) error { ready <- struct{}{}; return nil },
	)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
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

func TestFiniteCommandCapturesAnImmediateExit(t *testing.T) {
	t.Parallel()
	s := fixtureSpec(t)
	s.Environment = append(s.Environment, "DINGO_EXPERIMENT_FINITE=1")
	var raw bytes.Buffer
	j := NewJournal(&raw)
	seen := make(chan struct{}, 1)
	child, err := StartCommand(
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, child.Wait(ctx))
	require.Len(t, seen, 1, "immediate-exit output must be fully drained")
	require.NoError(t, child.Stop(ctx))
	require.Equal(t, "opened-executable", child.Identity.Attestation)
	require.Equal(t, s.SHA256, child.Identity.SHA256)
	require.ErrorContains(t, child.Alive(), "cannot attest a live daemon")
	require.NoError(t, j.Finish(nil))
	require.NoError(t, ReadJournal(&raw, nil))
}
