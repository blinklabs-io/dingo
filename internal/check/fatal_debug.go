//go:build dingo_debug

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

package check

import (
	"fmt"
	"os"
	"runtime"
)

const (
	// fatalStackBytes bounds the dump of the goroutine stacks in a fatal
	// report, so that a process with many goroutines still exits promptly.
	fatalStackBytes = 1 << 20

	// fatalExitCode is the status a fatal check ends the process with.
	fatalExitCode = 2
)

// Fatal writes the report and the goroutine stacks to stderr, then ends the
// process with status 2. A dump longer than fatalStackBytes is cut off. It
// never unwinds, so that no recover can swallow the violation and no lock
// stays held behind one.
func Fatal(what, report string) {
	stacks := make([]byte, fatalStackBytes)
	stacks = stacks[:runtime.Stack(stacks, true)]

	fmt.Fprintf(os.Stderr, "check: fatal: %s: %s\n\n%s\n", what, report, stacks)
	os.Exit(fatalExitCode)
}
