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

// Command pqcompare reads pqnet run directories and prints Markdown tables
// comparing them, one column per run. It uses only what the runs recorded:
// the trace spans and JSON log lines in logs/NODE.out, the Prometheus
// scrapes, resources.csv and run.json.
package main

import (
	"fmt"
	"os"
	"path/filepath"
)

func main() {
	dirs := os.Args[1:]
	if len(dirs) == 0 {
		fmt.Fprintln(os.Stderr, "usage: pqcompare RUN_DIR...")
		os.Exit(2)
	}
	runs := make([]*run, 0, len(dirs))
	for _, dir := range dirs {
		r, err := loadRun(filepath.Clean(dir))
		if err != nil {
			fmt.Fprintf(os.Stderr, "pqcompare: %s: %v\n", dir, err)
			os.Exit(1)
		}
		runs = append(runs, r)
	}
	writeReport(os.Stdout, runs)
}
