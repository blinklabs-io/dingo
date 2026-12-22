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
	"encoding/hex"
	"encoding/json"
	"math/big"
	"os"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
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

// Every bundled network configuration encodes, including genesis files with
// extraConfig.
func TestDebugLedgerConfigCBORBundledNetworks(t *testing.T) {
	t.Parallel()
	for _, network := range []string{
		"preview", "mainnet", "preprod", "devnet", "musashi",
		"prime-testnet", "prime-mainnet", "dijkstra",
	} {
		t.Run(network, func(t *testing.T) {
			t.Parallel()
			cfg, err := NewCardanoNodeConfigFromEmbedFS(
				EmbeddedConfigFS,
				EmbeddedConfigPath(network),
			)
			require.NoError(t, err)
			_, err = cfg.DebugLedgerConfigCBOR()
			require.NoError(t, err)
		})
	}
}

// agExtraConfig is a StrictMaybe of a one-field record holding a nullable
// CostModels map, whose parameter lists past 23 entries are
// indefinite-length.
func TestWriteAlonzoExtraConfig(t *testing.T) {
	t.Parallel()
	long := make([]int64, 24)
	long[23] = -1
	cases := []struct {
		name string
		ec   *alonzo.AlonzoGenesisExtraConfig
		want string
	}{
		{"absent", nil, "80"},
		{"no cost models", &alonzo.AlonzoGenesisExtraConfig{}, "8181f6"},
		{
			"cost models",
			&alonzo.AlonzoGenesisExtraConfig{
				CostModels: alonzo.AlonzoGenesisCostModels{
					"PlutusV3": long,
					"PlutusV1": {1, 24},
				},
			},
			"8181a2" + "00" + "82011818" + "02" + "9f" +
				strings.Repeat("00", 23) + "20" + "ff",
		},
	}
	for _, tc := range cases {
		var w cborWriter
		writeAlonzoExtraConfig(&w, tc.ec)
		require.NoError(t, w.err, tc.name)
		require.Equal(t, tc.want, hex.EncodeToString(w.Bytes()), tc.name)
	}
}

// cgExtraConfig is a StrictMaybe of the record of two InjectionData values.
func TestWriteConwayExtraConfig(t *testing.T) {
	t.Parallel()
	hash := strings.Repeat("ab", 32)
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"absent", "", "80"},
		{"null", "null", "80"},
		{
			"empty embedded data",
			`{"delegs": {"data": {}}, "initialDReps": {"data": {}}}`,
			"8182" + "8202a0" + "8202a0",
		},
		{
			"missing keys and empty objects",
			`{"delegs": {}}`,
			"8182" + "8100" + "8100",
		},
		{
			"file",
			`{"initialDReps": {"file": ["a", "b.json"], "hash": "` + hash +
				`"}}`,
			"8182" + "8100" + "8301" + "82616166622e6a736f6e" + "5820" + hash,
		},
	}
	for _, tc := range cases {
		var w cborWriter
		require.NoError(
			t, writeConwayExtraConfig(&w, json.RawMessage(tc.raw)), tc.name,
		)
		require.Equal(t, tc.want, hex.EncodeToString(w.Bytes()), tc.name)
	}
	var w cborWriter
	require.Error(t, writeConwayExtraConfig(&w, json.RawMessage(
		`{"delegs": {"data": {"keyHash-00": {}}}}`,
	)))
}

// maxPledgeLeverage is a nullable NonNegativeInterval, the fifth field.
func TestWriteDijkstraGenesisMaxPledgeLeverage(t *testing.T) {
	t.Parallel()
	encode := func(g *dijkstra.DijkstraGenesis) []byte {
		var w cborWriter
		require.NoError(t, writeDijkstraGenesis(&w, g))
		require.NoError(t, w.err)
		return w.Bytes()
	}
	g := &dijkstra.DijkstraGenesis{}
	unset := encode(g)
	g.MaxPledgeLeverage = &lcommon.GenesisRat{Rat: big.NewRat(3, 2)}
	set := encode(g)
	// [ [ 0, 0, 0, tag 30 [0, 1], maxPledgeLeverage, ...
	prefix := "8198180000" + "00" + "d81e820001"
	require.Equal(t, prefix+"f6", hex.EncodeToString(unset[:len(prefix)/2+1]))
	require.Equal(
		t,
		prefix+"d81e820302",
		hex.EncodeToString(set[:len(prefix)/2+5]),
	)
	require.Equal(t, unset[len(prefix)/2+1:], set[len(prefix)/2+5:])
}
