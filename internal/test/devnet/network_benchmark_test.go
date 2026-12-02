//go:build linux && devnet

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

package devnet

import (
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/benchci"
)

func BenchmarkControlledNetwork(b *testing.B) {
	b.StopTimer()
	path := os.Getenv("DEVNET_BENCHMARK_PLAN")
	if path == "" {
		b.Skip("set DEVNET_BENCHMARK_PLAN to an isolated network experiment")
	}
	if flag.Lookup("test.benchtime").Value.String() != "1x" ||
		flag.Lookup("test.count").Value.String() != "1" ||
		strings.Contains(flag.Lookup("test.cpu").Value.String(), ",") ||
		b.N != 1 {
		b.Fatal(
			"network trials require -benchtime=1x -count=1; independent trials restore state and use distinct artifacts",
		)
	}
	p, err := LoadNetworkExperiment(path)
	if err != nil {
		b.Fatal(err)
	}
	if err = RunNetworkExperiment(b, b.Context(), p); err != nil {
		b.Fatal(err)
	}
	if err = benchci.WriteTrialArtifacts(
		p.ArtifactDirectory,
		p.IOAnalysis,
	); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(p.MeasurementNS), "declared-window-ns/op")
}
