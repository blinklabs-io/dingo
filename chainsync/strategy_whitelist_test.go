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

package chainsync

import (
	"maps"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/require"
)

func TestChainsyncStrategyWhitelistParity(t *testing.T) {
	t.Parallel()

	// Check the config list against the parser table in both directions,
	// including aliases.
	require.ElementsMatch(
		t,
		slices.Collect(maps.Keys(headerSyncStrategyNames)),
		config.AcceptedChainsyncStrategies,
	)
	for _, name := range config.AcceptedChainsyncStrategies {
		_, err := ParseHeaderSyncStrategy(name)
		require.NoError(t, err, "configuration accepts %q", name)
	}
}
