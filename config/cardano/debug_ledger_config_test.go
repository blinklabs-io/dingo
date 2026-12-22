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

package cardano

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The fixture is the result of a Debug Ledger Config query answered by
// cardano-node 11.2.1 on Preview at node-to-client version 23, with the
// MsgResult framing removed.
func TestDebugLedgerConfigCBORPreview(t *testing.T) {
	t.Parallel()
	want, err := os.ReadFile("testdata-lsq/debug_ledger_config_preview.cbor")
	require.NoError(t, err)
	cfg, err := NewCardanoNodeConfigFromEmbedFS(
		EmbeddedConfigFS,
		"preview/config.json",
	)
	require.NoError(t, err)
	got, err := cfg.DebugLedgerConfigCBOR()
	require.NoError(t, err)
	if !bytes.Equal(want, got) {
		i := 0
		for i < len(want) && i < len(got) && want[i] == got[i] {
			i++
		}
		t.Fatalf(
			"reply differs from cardano-node at byte %d "+
				"(want %d bytes, got %d)\nwant: %x\ngot:  %x",
			i,
			len(want),
			len(got),
			want[i:min(len(want), i+32)],
			got[i:min(len(got), i+32)],
		)
	}
}

func TestDebugLedgerConfigCBORRejectsMissingGenesis(t *testing.T) {
	t.Parallel()
	_, err := (&CardanoNodeConfig{}).DebugLedgerConfigCBOR()
	require.Error(t, err)
}
