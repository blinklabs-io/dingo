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

package blockfrost

import (
	"encoding/json"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// genesisDelegateNodeConfig is the preview configuration with one Shelley
// genesis delegate, delegateHex.
func genesisDelegateNodeConfig(
	t *testing.T,
	delegateHex string,
) *cardano.CardanoNodeConfig {
	t.Helper()
	src := path.Dir(cardano.EmbeddedConfigPath("preview"))
	dir := t.TempDir()
	require.NoError(t, fs.WalkDir(
		cardano.EmbeddedConfigFS, src,
		func(name string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := cardano.EmbeddedConfigFS.ReadFile(name)
			if err != nil {
				return err
			}
			return os.WriteFile(
				filepath.Join(dir, path.Base(name)), data, 0o600,
			)
		},
	))
	rewriteJSON(t, filepath.Join(dir, "shelley-genesis.json"),
		func(doc map[string]any) {
			doc["genDelegs"] = map[string]any{
				strings.Repeat("11", 28): map[string]string{
					"delegate": delegateHex,
					"vrf":      strings.Repeat("22", 32),
				},
			}
		})
	rewriteJSON(t, filepath.Join(dir, "config.json"),
		func(doc map[string]any) {
			// The hash sits under Configuration.Protocol in the
			// Version 5 layout the preview config uses.
			delete(doc, "ShelleyGenesisHash")
			if cfg, ok := doc["Configuration"].(map[string]any); ok {
				if proto, ok := cfg["Protocol"].(map[string]any); ok {
					delete(proto, "ShelleyGenesisHash")
				}
			}
		})
	cfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(dir, "config.json"),
	)
	require.NoError(t, err)
	return cfg
}

func rewriteJSON(t *testing.T, file string, edit func(map[string]any)) {
	t.Helper()
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(data, &doc))
	edit(doc)
	data, err = json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
}

// A Shelley-Alonzo block issued by a genesis delegate is named after the
// delegate, a later block is named by its issuer's pool id even when that
// key is a delegate, and a failed delegate lookup is returned.
func TestBlockInfoSlotLeaderForGenesisDelegate(t *testing.T) {
	t.Parallel()
	root, err := fixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		block    string
		delegate func(gledger.Block) string
		want     func(gledger.Block) string
		wantErr  bool
	}{
		"shelley block by a genesis delegate": {
			block: "Block_Shelley",
			delegate: func(b gledger.Block) string {
				return b.IssuerVkey().Hash().String()
			},
			want: func(b gledger.Block) string {
				return "ShelleyGenesis-" + b.IssuerVkey().Hash().String()[:16]
			},
		},
		"babbage block skips the lookup": {
			block: "Block_Babbage",
			delegate: func(b gledger.Block) string {
				return b.IssuerVkey().Hash().String()
			},
			want: func(b gledger.Block) string {
				return b.IssuerVkey().PoolId()
			},
		},
		"failed lookup": {
			block:    "Block_Shelley",
			delegate: func(gledger.Block) string { return "abcd" },
			wantErr:  true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			block := goldenBlock(t, root, tc.block)
			adapter, raw, _ := newDBBackedAdapter(
				t, genesisDelegateNodeConfig(t, tc.delegate(block)),
			)
			seedBlockInfoFixture(t, adapter, raw, block)

			info, err := adapter.BlockByHashOrNumber(
				t.Context(), block.Hash().String(),
			)
			if tc.wantErr {
				require.ErrorContains(t, err, "genesis delegates")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want(block), info.SlotLeader)
		})
	}
}
