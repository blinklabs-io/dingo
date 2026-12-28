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
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// Not t.Parallel: LoadConfig merges into the package-global configuration.
func TestLeaderScheduleEndpointPrecedence(t *testing.T) {
	resetGlobalConfig()
	t.Cleanup(resetGlobalConfig)
	t.Setenv("HOME", t.TempDir())
	configFile := filepath.Join(t.TempDir(), "dingo.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte("{}\n"), 0o600))
	cfg, err := LoadConfig(configFile)
	require.NoError(t, err)
	require.False(t, cfg.LeaderScheduleEndpoint, "default")

	require.NoError(t, os.WriteFile(
		configFile, []byte("leaderScheduleEndpoint: true\n"), 0o600,
	))
	cfg, err = LoadConfig(configFile)
	require.NoError(t, err)
	require.True(t, cfg.LeaderScheduleEndpoint, "YAML")

	t.Setenv("DINGO_LEADER_SCHEDULE_ENDPOINT", "false")
	cfg, err = LoadConfig(configFile)
	require.NoError(t, err)
	require.False(t, cfg.LeaderScheduleEndpoint, "env over YAML")

	cmd := &cobra.Command{Use: "dingo"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{"--leader-schedule-endpoint"}))
	require.NoError(t, ApplyFlags(cmd, cfg))
	require.True(t, cfg.LeaderScheduleEndpoint, "CLI over env")
}
