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

package startgate

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

var testGateValue = flag.String(
	"startgate-test-value",
	"",
	"internal start-gate test value",
)

var errInjectedClose = errors.New("injected close error")

func TestStartGateChildFixture(t *testing.T) {
	if os.Getenv("DINGO_START_GATE_TEST_CHILD") != "1" {
		return
	}
	if AwaitValue(*testGateValue) == nil {
		os.Exit(9)
	}
	os.Exit(0)
}

func TestControllerAttestsBoundaryAndClosesDescriptors(t *testing.T) {
	gate, err := NewController()
	require.NoError(t, err)
	readyFDs := []int{
		int(gate.readyReader.Fd()),
		int(gate.readyChild.Fd()),
		int(gate.releaseChild.Fd()),
		int(gate.releaseWriter.Fd()),
	}
	readyDuplicate, err := unix.Dup(int(gate.readyChild.Fd()))
	require.NoError(t, err)
	releaseDuplicate, err := unix.Dup(int(gate.releaseChild.Fd()))
	require.NoError(t, err)
	childReady := os.NewFile(uintptr(readyDuplicate), "child-ready")
	childRelease := os.NewFile(uintptr(releaseDuplicate), "child-release")
	childDone := make(chan error, 1)
	go func() {
		err := writeAll(childReady, gate.identity.ready)
		err = errors.Join(err, childReady.Close())
		if err == nil {
			err = readFileExact(childRelease, gate.identity.release)
		}
		childDone <- errors.Join(err, childRelease.Close())
	}()
	require.NoError(t, gate.CloseChildFiles())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, gate.AwaitReady(ctx))
	boundaries := 0
	require.NoError(t, gate.Release(func() error {
		boundaries++
		return nil
	}))
	require.NoError(t, <-childDone)
	require.Error(t, gate.Release(func() error {
		boundaries++
		return nil
	}))
	require.Equal(t, 1, boundaries)
	for _, fd := range readyFDs {
		_, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		require.ErrorIs(t, err, unix.EBADF, "descriptor %d remained open", fd)
	}
}

func TestControllerCancellationReleasesBlockedChildWithEOF(t *testing.T) {
	gate, err := NewController()
	require.NoError(t, err)
	releaseDuplicate, err := unix.Dup(int(gate.releaseChild.Fd()))
	require.NoError(t, err)
	readyDuplicate, err := unix.Dup(int(gate.readyChild.Fd()))
	require.NoError(t, err)
	release := os.NewFile(uintptr(releaseDuplicate), "child-release")
	ready := os.NewFile(uintptr(readyDuplicate), "child-ready")
	require.NoError(t, gate.CloseChildFiles())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, gate.AwaitReady(ctx), context.Canceled)
	require.NoError(t, ready.Close())
	var value [1]byte
	n, err := release.Read(value[:])
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, release.Close())
}

func inheritGateFiles(
	t *testing.T,
	gate *Controller,
) (*os.File, *os.File) {
	t.Helper()
	readyFD, err := unix.Dup(int(gate.readyChild.Fd()))
	require.NoError(t, err)
	releaseFD, err := unix.Dup(int(gate.releaseChild.Fd()))
	require.NoError(t, err)
	ready := os.NewFile(uintptr(readyFD), "test-child-ready")
	release := os.NewFile(uintptr(releaseFD), "test-child-release")
	require.NoError(t, gate.CloseChildFiles())
	return ready, release
}

func announceGateReady(
	t *testing.T,
	gate *Controller,
	ready *os.File,
) {
	t.Helper()
	require.NoError(t, writeAll(ready, gate.identity.ready))
	require.NoError(t, ready.Close())
}

func TestControllerBoundaryFailureIsTerminalAndAbortable(t *testing.T) {
	gate, err := NewController()
	require.NoError(t, err)
	ready, release := inheritGateFiles(t, gate)
	announceGateReady(t, gate, ready)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, gate.AwaitReady(ctx))

	boundaryAttempts := 0
	require.ErrorIs(t, gate.Release(func() error {
		boundaryAttempts++
		return errInjectedClose
	}), errInjectedClose)
	require.Error(t, gate.Release(func() error {
		boundaryAttempts++
		return nil
	}))
	require.Equal(t, 1, boundaryAttempts)
	require.False(t, gate.released)
	require.NoError(t, gate.Abort())
	var trailing [1]byte
	n, err := release.Read(trailing[:])
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, release.Close())
}

func TestControllerRejectsTrailingReadyByteAndAbortsRelease(t *testing.T) {
	gate, err := NewController()
	require.NoError(t, err)
	ready, release := inheritGateFiles(t, gate)
	require.NoError(t, writeAll(ready, append(gate.identity.ready, 'x')))
	require.NoError(t, ready.Close())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorContains(t, gate.AwaitReady(ctx), "exactly framed")
	var trailing [1]byte
	n, err := release.Read(trailing[:])
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, release.Close())
}

func TestControllerReadyCloseErrorRetainsReadyState(t *testing.T) {
	failingFD := -1
	gate, err := newController(func(file *os.File) error {
		fd := int(file.Fd())
		err := file.Close()
		if fd == failingFD {
			return errors.Join(err, errInjectedClose)
		}
		return err
	})
	require.NoError(t, err)
	failingFD = int(gate.readyReader.Fd())
	ready, release := inheritGateFiles(t, gate)
	announceGateReady(t, gate, ready)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorIs(t, gate.AwaitReady(ctx), errInjectedClose)
	require.True(t, gate.ready)
	require.NoError(t, gate.Release(func() error { return nil }))
	require.NoError(t, readFileExact(release, gate.identity.release))
	require.NoError(t, release.Close())
}

func TestControllerReleaseCloseErrorIsIrreversiblyReleased(t *testing.T) {
	failingFD := -1
	gate, err := newController(func(file *os.File) error {
		fd := int(file.Fd())
		err := file.Close()
		if fd == failingFD {
			return errors.Join(err, errInjectedClose)
		}
		return err
	})
	require.NoError(t, err)
	failingFD = int(gate.releaseWriter.Fd())
	ready, release := inheritGateFiles(t, gate)
	announceGateReady(t, gate, ready)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, gate.AwaitReady(ctx))

	boundaryAttempts := 0
	require.ErrorIs(t, gate.Release(func() error {
		boundaryAttempts++
		return nil
	}), errInjectedClose)
	require.True(t, gate.released)
	require.NoError(t, readFileExact(release, gate.identity.release))
	require.NoError(t, release.Close())
	require.Error(t, gate.Release(func() error {
		boundaryAttempts++
		return nil
	}))
	require.Equal(t, 1, boundaryAttempts)
	require.NoError(t, gate.Abort())
}

func TestAwaitFilesContinuesAcrossCloseCleanupErrors(t *testing.T) {
	for _, target := range []string{"ready writer", "release reader"} {
		t.Run(target, func(t *testing.T) {
			readyReader, readyWriter, err := os.Pipe()
			require.NoError(t, err)
			releaseReader, releaseWriter, err := os.Pipe()
			require.NoError(t, err)
			nonce := make([]byte, nonceBytes)
			for i := range nonce {
				nonce[i] = byte(i + 1)
			}
			id, err := newIdentity(hex.EncodeToString(nonce))
			require.NoError(t, err)
			readStarted := make(chan struct{})
			result := make(chan error, 1)
			go func() {
				result <- awaitFiles(
					readyWriter,
					releaseReader,
					id,
					awaitDependencies{
						close: func(file *os.File) error {
							err := file.Close()
							if (target == "ready writer" && file == readyWriter) ||
								(target == "release reader" && file == releaseReader) {
								return errors.Join(err, errInjectedClose)
							}
							return err
						},
						readExact: func(file *os.File, expected []byte) error {
							close(readStarted)
							return readFileExact(file, expected)
						},
					},
				)
			}()
			require.NoError(t, readFileExact(readyReader, id.ready))
			require.NoError(t, readyReader.Close())
			select {
			case <-readStarted:
			case err := <-result:
				t.Fatalf("child stopped before release: %v", err)
			}
			require.NoError(t, writeAll(releaseWriter, id.release))
			require.NoError(t, releaseWriter.Close())
			require.ErrorIs(t, <-result, errInjectedClose)
		})
	}
}

func TestAwaitValueRejectsInvalidOrSubstitutedDescriptors(t *testing.T) {
	executable, err := os.Executable()
	require.NoError(t, err)
	nonce := make([]byte, nonceBytes)
	for i := range nonce {
		nonce[i] = byte(i + 1)
	}
	id, err := newIdentity(hex.EncodeToString(nonce))
	require.NoError(t, err)
	value := fmt.Sprintf("%d,%d,%s", readyFD, releaseFD, id.nonce)
	command := func(files ...*os.File) *exec.Cmd {
		cmd := exec.Command(
			executable,
			"-test.run=^TestStartGateChildFixture$",
			"--startgate-test-value="+value,
		)
		cmd.Env = append(os.Environ(), "DINGO_START_GATE_TEST_CHILD=1")
		cmd.ExtraFiles = files
		return cmd
	}

	t.Run("regular files", func(t *testing.T) {
		file, err := os.CreateTemp(t.TempDir(), "gate")
		require.NoError(t, err)
		defer file.Close() //nolint:errcheck
		require.NoError(t, command(file, file).Run())
	})

	t.Run("swapped pipe ends", func(t *testing.T) {
		readyReader, readyWriter, err := os.Pipe()
		require.NoError(t, err)
		releaseReader, releaseWriter, err := os.Pipe()
		require.NoError(t, err)
		defer readyReader.Close()   //nolint:errcheck
		defer readyWriter.Close()   //nolint:errcheck
		defer releaseReader.Close() //nolint:errcheck
		defer releaseWriter.Close() //nolint:errcheck
		require.NoError(t, command(readyReader, releaseWriter).Run())
	})

	t.Run("substituted release identity", func(t *testing.T) {
		readyReader, readyWriter, err := os.Pipe()
		require.NoError(t, err)
		releaseReader, releaseWriter, err := os.Pipe()
		require.NoError(t, err)
		cmd := command(readyWriter, releaseReader)
		require.NoError(t, cmd.Start())
		require.NoError(t, readyWriter.Close())
		require.NoError(t, releaseReader.Close())
		require.NoError(t, readFileExact(readyReader, id.ready))
		require.NoError(t, readyReader.Close())
		otherNonce := make([]byte, nonceBytes)
		for i := range otherNonce {
			otherNonce[i] = byte(i + 2)
		}
		other, err := newIdentity(hex.EncodeToString(otherNonce))
		require.NoError(t, err)
		require.NoError(t, writeAll(releaseWriter, other.release))
		require.NoError(t, releaseWriter.Close())
		require.NoError(t, cmd.Wait())
	})

	t.Run("trailing release byte", func(t *testing.T) {
		readyReader, readyWriter, err := os.Pipe()
		require.NoError(t, err)
		releaseReader, releaseWriter, err := os.Pipe()
		require.NoError(t, err)
		cmd := command(readyWriter, releaseReader)
		require.NoError(t, cmd.Start())
		require.NoError(t, readyWriter.Close())
		require.NoError(t, releaseReader.Close())
		require.NoError(t, readFileExact(readyReader, id.ready))
		require.NoError(t, readyReader.Close())
		require.NoError(
			t,
			writeAll(releaseWriter, append(id.release, 'x')),
		)
		require.NoError(t, releaseWriter.Close())
		require.NoError(t, cmd.Wait())
	})
}
