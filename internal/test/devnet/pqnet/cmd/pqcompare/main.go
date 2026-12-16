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
//
// With -summary, each argument is a scenario, LABEL=DIR[,DIR...], and the
// report gives the mean and range of every headline figure over that
// scenario's valid runs, after a table saying which runs are valid and why
// not. -json FILE also writes every run's figures there.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	summaryMode := flag.Bool("summary", false, "average LABEL=DIR[,DIR...] scenarios")
	jsonPath := flag.String("json", "", "with -summary, also write every run's figures to this file")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: pqcompare RUN_DIR... | pqcompare -summary [-json FILE] LABEL=DIR[,DIR...]...")
		os.Exit(2)
	}
	load := func(dir string) *run {
		r, err := loadRun(filepath.Clean(dir))
		if err != nil {
			fmt.Fprintf(os.Stderr, "pqcompare: %s: %v\n", dir, err)
			os.Exit(1)
		}
		return r
	}
	if !*summaryMode {
		runs := make([]*run, 0, len(args))
		for _, dir := range args {
			runs = append(runs, load(dir))
		}
		writeReport(os.Stdout, runs)
		return
	}
	groups := make([]group, 0, len(args))
	for _, arg := range args {
		label, dirs, ok := strings.Cut(arg, "=")
		if !ok || label == "" || dirs == "" {
			fmt.Fprintf(os.Stderr, "pqcompare: %q is not LABEL=DIR[,DIR...]\n", arg)
			os.Exit(2)
		}
		g := group{label: label}
		for dir := range strings.SplitSeq(dirs, ",") {
			g.runs = append(g.runs, load(dir))
		}
		groups = append(groups, g)
	}
	var jsonOut *os.File
	if *jsonPath != "" {
		f, err := os.Create(*jsonPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pqcompare: %v\n", err)
			os.Exit(1)
		}
		defer f.Close()
		jsonOut = f
	}
	var err error
	if jsonOut != nil {
		err = writeSummary(os.Stdout, groups, jsonOut)
	} else {
		err = writeSummary(os.Stdout, groups, nil)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "pqcompare: %v\n", err)
		os.Exit(1)
	}
}
