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

package mithril

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseStakeDistribution(t *testing.T) {
	t.Parallel()
	dist, err := ParseStakeDistribution(
		strings.NewReader(`{"pool1a": 100, "pool1b": 250}`),
	)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"pool1a": 100, "pool1b": 250}, dist)

	for name, input := range map[string]string{
		"empty":            `{}`,
		"not an object":    `[1, 2]`,
		"zero stake":       `{"pool1a": 0}`,
		"negative stake":   `{"pool1a": -1}`,
		"invalid party":    `{"../x": 1}`,
		"total overflows":  `{"pool1a": 18446744073709551615, "pool1b": 1}`,
		"trailing content": `{"pool1a": 1} {}`,
		"repeated party":   `{"pool1a": 1, "pool1a": 2}`,
		"unclosed object":  `{"pool1a": 1`,
	} {
		_, err := ParseStakeDistribution(strings.NewReader(input))
		require.Error(t, err, name)
	}
}
