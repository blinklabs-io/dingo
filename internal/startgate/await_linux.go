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
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

type awaitDependencies struct {
	close     func(*os.File) error
	readExact func(*os.File, []byte) error
}

// AwaitValue performs the child half of the gate. An empty value means the
// child was launched normally. A declared gate always fails closed.
func AwaitValue(value string) error {
	return awaitValue(value, awaitDependencies{
		close:     (*os.File).Close,
		readExact: readFileExact,
	})
}

func awaitValue(
	value string,
	deps awaitDependencies,
) (resultErr error) {
	if value == "" {
		return nil
	}
	id, err := parseValue(value)
	if err != nil {
		return err
	}
	ready := os.NewFile(readyFD, "controller-start-gate-ready")
	release := os.NewFile(releaseFD, "controller-start-gate-release")
	if ready == nil || release == nil {
		if ready != nil {
			resultErr = errors.Join(resultErr, deps.close(ready))
		}
		if release != nil {
			resultErr = errors.Join(resultErr, deps.close(release))
		}
		return errors.Join(
			errors.New("controller start-gate descriptor is unavailable"),
			resultErr,
		)
	}
	if err = validatePipe(ready, unix.O_WRONLY); err != nil {
		return errors.Join(
			fmt.Errorf("ready descriptor: %w", err),
			deps.close(ready),
			deps.close(release),
		)
	}
	if err = validatePipe(release, unix.O_RDONLY); err != nil {
		return errors.Join(
			fmt.Errorf("release descriptor: %w", err),
			deps.close(ready),
			deps.close(release),
		)
	}
	readyInfo, err := ready.Stat()
	if err != nil {
		return errors.Join(err, deps.close(ready), deps.close(release))
	}
	releaseInfo, err := release.Stat()
	if err != nil {
		return errors.Join(err, deps.close(ready), deps.close(release))
	}
	if os.SameFile(readyInfo, releaseInfo) {
		return errors.Join(
			errors.New(
				"controller start-gate descriptors are not distinct",
			),
			deps.close(ready),
			deps.close(release),
		)
	}
	return awaitFiles(ready, release, id, deps)
}

func awaitFiles(
	ready *os.File,
	release *os.File,
	id identity,
	deps awaitDependencies,
) error {
	if err := writeAll(ready, id.ready); err != nil {
		return errors.Join(
			fmt.Errorf(
				"announcing controller start-gate readiness: %w",
				err,
			),
			deps.close(ready),
			deps.close(release),
		)
	}
	readyCloseErr := deps.close(ready)
	releaseErr := deps.readExact(release, id.release)
	releaseCloseErr := deps.close(release)
	if releaseErr != nil {
		releaseErr = fmt.Errorf(
			"awaiting controller start-gate release: %w",
			releaseErr,
		)
	}
	return errors.Join(readyCloseErr, releaseErr, releaseCloseErr)
}

func validatePipe(file *os.File, access int) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeNamedPipe == 0 {
		return errors.New("descriptor is not a pipe")
	}
	flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFL, 0)
	if err != nil {
		return err
	}
	if flags&unix.O_ACCMODE != access {
		return errors.New("descriptor has the wrong access mode")
	}
	return nil
}

func writeAll(file *os.File, payload []byte) error {
	for len(payload) > 0 {
		n, err := file.Write(payload)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		payload = payload[n:]
	}
	return nil
}

func readFileExact(file *os.File, expected []byte) error {
	actual := make([]byte, len(expected))
	if _, err := io.ReadFull(file, actual); err != nil {
		return err
	}
	if string(actual) != string(expected) {
		return errors.New("controller start-gate identity mismatch")
	}
	var trailing [1]byte
	n, err := file.Read(trailing[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		return errors.New("controller start-gate release is not exactly framed")
	}
	return nil
}
