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

package forging

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSplitTxCborViewsDoNotOverwriteAdjacentParts(t *testing.T) {
	t.Parallel()
	input := []byte{0x83, 0x41, 0x11, 0x41, 0x22, 0xf6}
	body, witnesses, err := splitTxCbor(input)
	require.NoError(t, err)
	require.Equal(t, []byte{0x41, 0x11}, []byte(body))
	require.Equal(t, []byte{0x41, 0x22}, []byte(witnesses))
	require.Equal(t, len(body), cap(body))
	appended := append(body, 0x33)
	require.Equal(t, []byte{0x41, 0x11, 0x33}, []byte(appended))
	require.Equal(t, []byte{0x41, 0x22}, []byte(witnesses))
}

func TestDijkstraBlockTransactionCborPreservesComponents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input, want string
	}{
		{"three parts", "83a0a0f6", "84a0a0f6f5"},
		{"mempool order", "84a0a0f5f6", "84a0a0f6f5"},
		{"indefinite input", "9fa0a0f5f6ff", "84a0a0f6f5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, err := hex.DecodeString(tc.input)
			require.NoError(t, err)
			want, err := hex.DecodeString(tc.want)
			require.NoError(t, err)
			got, err := dijkstraBlockTransactionCbor(input)
			require.NoError(t, err)
			require.Equal(t, want, []byte(got))
		})
	}
}
