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
	"runtime/pprof"
)

// fatalExitCode is the status a fatal check ends the process with.
const fatalExitCode = 2

// Fatal writes the report and every goroutine's stack to stderr, then ends the
// process with status 2. It never unwinds, so that no recover can swallow the
// violation and no lock stays held behind one.
func Fatal(what, report string) {
	fmt.Fprintf(os.Stderr, "check: fatal: %s: %s\n\n", what, report)

	// Level 2 prints the stacks as an unrecovered panic does. The profile
	// grows its own buffer, and cuts the dump off only past 64 MiB.
	_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)

	os.Exit(fatalExitCode)
}
