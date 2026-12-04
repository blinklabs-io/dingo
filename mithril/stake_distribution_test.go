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
	"bytes"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseStakeDistribution(t *testing.T) {
	t.Parallel()
	vkA := bytes.Repeat([]byte{0xa}, stmVerificationKeyBytes)
	vkB := bytes.Repeat([]byte{0xb}, stmVerificationKeyBytes)
	entry := func(stake string, vk []byte) string {
		return `{"stake": ` + stake + `, "verification_key": "` +
			hex.EncodeToString(vk) + `"}`
	}
	dist, err := ParseStakeDistribution(strings.NewReader(
		`{"pool1a": ` + entry("100", vkA) + `, "pool1b": ` +
			entry("250", vkB) + `}`,
	))
	require.NoError(t, err)
	require.Equal(t, map[string]TrustedSigner{
		"pool1a": {Stake: 100, VerificationKey: vkA},
		"pool1b": {Stake: 250, VerificationKey: vkB},
	}, dist)

	for name, input := range map[string]string{
		"empty":         `{}`,
		"not an object": `[1, 2]`,
		"bare stake":    `{"pool1a": 100}`,
		"zero stake":    `{"pool1a": ` + entry("0", vkA) + `}`,
		"missing stake": `{"pool1a": {"verification_key": "` +
			hex.EncodeToString(vkA) + `"}}`,
		"negative stake":   `{"pool1a": ` + entry("-1", vkA) + `}`,
		"missing key":      `{"pool1a": {"stake": 1}}`,
		"short key":        `{"pool1a": ` + entry("1", vkA[1:]) + `}`,
		"key not hex":      `{"pool1a": {"stake": 1, "verification_key": "zz"}}`,
		"unknown field":    `{"pool1a": {"stake": 1, "verification_key": "` + hex.EncodeToString(vkA) + `", "x": 1}}`,
		"invalid party":    `{"../x": ` + entry("1", vkA) + `}`,
		"total overflows":  `{"pool1a": ` + entry("18446744073709551615", vkA) + `, "pool1b": ` + entry("1", vkB) + `}`,
		"trailing content": `{"pool1a": ` + entry("1", vkA) + `} {}`,
		"repeated party":   `{"pool1a": ` + entry("1", vkA) + `, "pool1a": ` + entry("2", vkA) + `}`,
		"unclosed object":  `{"pool1a": ` + entry("1", vkA),
	} {
		_, err := ParseStakeDistribution(strings.NewReader(input))
		require.Error(t, err, name)
	}
}
