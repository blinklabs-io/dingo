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

package check_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/internal/check"
)

const (
	// fatalChildEnv marks the child process that calls check.Fatal.
	fatalChildEnv = "DINGO_CHECK_FATAL_CHILD"

	// fatalMarker is the report the child passes to check.Fatal.
	fatalMarker = "fatal marker report 7f3a"

	// fatalExitCode is the status that Fatal ends the process with.
	fatalExitCode = 2

	// fatalParked is the number of goroutines the child parks. Their stacks
	// take more than 1 MiB, so a dump into a fixed buffer of that size would
	// lose some of them.
	fatalParked = 10_000

	// fatalShown bounds how much of the child's stderr a failure prints.
	fatalShown = 4096
)

// parkedFatalGoroutine is one of the goroutines the child parks. Each one's
// frame must appear in the dump, which pins that Fatal dumps every goroutine.
func parkedFatalGoroutine(ready *sync.WaitGroup) {
	ready.Done()
	select {}
}

// TestFatalExitsWithReport runs this test binary as a child that calls
// check.Fatal, then checks the exit status, the report and the stack dump on
// stderr. Fatal does nothing in release builds, so the test is skipped there.
func TestFatalExitsWithReport(t *testing.T) {
	t.Parallel()

	if !check.Enabled {
		t.Skip("check.Fatal does nothing in release builds")
	}

	if os.Getenv(fatalChildEnv) == "1" {
		var ready sync.WaitGroup
		ready.Add(fatalParked)
		for range fatalParked {
			go parkedFatalGoroutine(&ready)
		}
		ready.Wait()
		check.Fatal("test", fatalMarker)
		return
	}

	cmd := exec.Command(
		os.Args[0],
		"-test.run=^TestFatalExitsWithReport$",
		"-test.count=1",
	)
	cmd.Env = append(os.Environ(), fatalChildEnv+"=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()

	code := 0
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		code = exitErr.ExitCode()
	} else if err != nil {
		t.Fatalf("run child: %v", err)
	}

	if code != fatalExitCode {
		t.Fatalf("child exit status %d, want %d; stderr:\n%s",
			code, fatalExitCode, shown(stderr.String()))
	}

	if stdout.Len() != 0 {
		t.Fatalf("child wrote to stdout, want stderr only:\n%s", stdout.String())
	}

	report := stderr.String()
	for _, want := range []string{
		"check: fatal: test: " + fatalMarker,
		"goroutine ",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("child stderr does not contain %q:\n%s", want, shown(report))
		}
	}

	if got := strings.Count(report, "parkedFatalGoroutine("); got != fatalParked {
		t.Fatalf("dump has %d of %d parked goroutines", got, fatalParked)
	}
}

// shown returns the start of the child's stderr, for a failure message.
func shown(stderr string) string {
	return stderr[:min(len(stderr), fatalShown)]
}
