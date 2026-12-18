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

package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestMain isolates the package from any Dingo config on the host. Default
// discovery in resolveConfigFile falls back to $HOME/.dingo/dingo.yaml and
// then systemConfigPath, so tests that call LoadConfig("") would otherwise
// load an operator's real config. HOME and the system path are set once,
// before any test runs, so parallel tests need no per-test t.Setenv.
func TestMain(m *testing.M) {
	home, err := os.MkdirTemp("", "dingo-config-test-home-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "create isolated home:", err)
		os.Exit(1)
	}
	for _, key := range []string{"HOME", "USERPROFILE"} {
		if err := os.Setenv(key, home); err != nil {
			fmt.Fprintln(os.Stderr, "isolate", key+":", err)
			os.Exit(1)
		}
	}
	systemConfigPath = filepath.Join(home, "no-system-config", "dingo.yaml")
	code := m.Run()
	_ = os.RemoveAll(home)
	os.Exit(code)
}

// TestDefaultConfigDiscoveryIgnoresHost proves the TestMain isolation holds:
// with no explicit file, discovery finds nothing.
func TestDefaultConfigDiscoveryIgnoresHost(t *testing.T) {
	t.Parallel()
	if got := resolveConfigFile(""); got != "" {
		t.Fatalf("default config discovery reached host file %q", got)
	}
}

// TestDefaultConfigDiscoveryReadsSystemPath proves discovery reads
// systemConfigPath, so repointing it in TestMain hides the system file. Not
// t.Parallel: it repoints systemConfigPath, which parallel tests read.
func TestDefaultConfigDiscoveryReadsSystemPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dingo.yaml")
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	previous := systemConfigPath
	systemConfigPath = path
	t.Cleanup(func() { systemConfigPath = previous })
	if got := resolveConfigFile(""); got != path {
		t.Fatalf("default config discovery = %q, want %q", got, path)
	}
}
