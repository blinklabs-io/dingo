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
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// The fixtures are results of a Debug Ledger Config query answered on Preview,
// with the MsgResult framing removed.

// cardano-node 12.0.1 at node-to-client version 24, running the embedded
// Preview configuration, which names a Dijkstra genesis file.
func TestDebugLedgerConfigCBORPreview(t *testing.T) {
	t.Parallel()
	want, err := os.ReadFile(
		"testdata-lsq/debug_ledger_config_preview_12_0_1.cbor",
	)
	require.NoError(t, err)
	cfg, err := NewCardanoNodeConfigFromEmbedFS(
		EmbeddedConfigFS,
		"preview/config.json",
	)
	require.NoError(t, err)
	require.NotNil(t, cfg.DijkstraGenesis())
	got, err := cfg.DebugLedgerConfigCBOR()
	require.NoError(t, err)
	requireDebugLedgerConfigReply(t, want, got)
}

// cardano-node 11.2.1 at node-to-client version 23, running the Preview
// configuration kept in testdata-lsq/preview_config_11_2_1.json. It names no
// Dijkstra genesis file, so the node answered with its built-in empty
// Dijkstra genesis.
func TestDebugLedgerConfigCBORPreviewWithoutDijkstraGenesis(t *testing.T) {
	t.Parallel()
	want, err := os.ReadFile(
		"testdata-lsq/debug_ledger_config_preview_11_2_1.cbor",
	)
	require.NoError(t, err)
	dir := t.TempDir()
	for _, name := range []string{
		"byron", "shelley", "alonzo", "conway",
	} {
		data, err := os.ReadFile("preview/" + name + "-genesis.json")
		require.NoError(t, err)
		require.NoError(
			t,
			os.WriteFile(dir+"/"+name+"-genesis.json", data, 0o644),
		)
	}
	data, err := os.ReadFile("preview/checkpoints.json")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dir+"/checkpoints.json", data, 0o644))
	data, err = os.ReadFile("testdata-lsq/preview_config_11_2_1.json")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dir+"/config.json", data, 0o644))
	cfg, err := NewCardanoNodeConfigFromFile(dir + "/config.json")
	require.NoError(t, err)
	require.Nil(t, cfg.DijkstraGenesis())
	got, err := cfg.DebugLedgerConfigCBOR()
	require.NoError(t, err)
	requireDebugLedgerConfigReply(t, want, got)
}

func requireDebugLedgerConfigReply(t *testing.T, want, got []byte) {
	t.Helper()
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

// GenesisAvvmBalances is a one-element array around a map keyed by
// CompactRedeemVerificationKey, whose EncCBOR is the four Word64s that
// getWord64le reads from the 32 key bytes (Cardano.Crypto.Signing.Redeem.
// Compact). Its Ord compares the key bytes, so the map is in key byte order,
// not in the order of the words or of the base64 keys. The entries are from
// the mainnet Byron genesis.
func TestWriteByronAvvmBalances(t *testing.T) {
	t.Parallel()
	distr := map[string]string{
		"-0BJDi-gauylk4LptQTgjMeo7kY9lTCbZv12vwOSTZk=": "9999300000000",
		"-0Np4pyTOWF26iXWVIvu6fhz9QupwWRS2hcCaOEYlw0=": "3760024000000",
		"-Adr_ZFBQfWsPiNyhBhMFoz1rdj5UcDPyj59xKNkymg=": "469310000000",
	}
	want := "81a3" +
		// f8076bfd914141f5 ac3e237284184c16 8cf5add8f951c0cf ca3e7dc4a364ca68
		"84" + "1bf5414191fd6b07f8" + "1b164c188472233eac" +
		"1bcfc051f9d8adf58c" + "1b68ca64a3c47d3eca" + "1b0000006d450e4b80" +
		// fb40490e2fa06aec a59382e9b504e08c c7a8ee463d95309b 66fd76bf03924d99
		"84" + "1bec6aa02f0e4940fb" + "1b8ce004b5e98293a5" +
		"1b9b30953d46eea8c7" + "1b994d9203bf76fd66" + "1b0000091824b97900" +
		// fb4369e29c933961 76ea25d6548beee9 f873f50ba9c16452 da170268e118970d
		"84" + "1b6139939ce26943fb" + "1be9ee8b54d625ea76" +
		"1b5264c1a90bf573f8" + "1b0d9718e1680217da" + "1b0000036b72e51600"
	var w cborWriter
	require.NoError(t, writeByronAvvmBalances(&w, distr))
	require.NoError(t, w.err)
	require.Equal(t, want, hex.EncodeToString(w.Bytes()))
}

// The Byron Config is [GenesisData, GenesisHash, RequiresNetworkMagic,
// UTxOConfiguration], RequiresNetworkMagic being the Word8 0 for
// RequiresNoMagic and 1 for RequiresMagic (Cardano.Crypto.ProtocolMagic).
// Byron's toCBOR encodes at version 1, where every map has a definite length
// (encodeMap in Cardano.Ledger.Binary.Encoding.Encoder), including mainnet's
// AVVM balances.
func TestWriteByronPartialLedgerConfigMainnet(t *testing.T) {
	t.Parallel()
	encode := func(requiresMagic string) ([]cbor.RawMessage, error) {
		cfg, err := NewCardanoNodeConfigFromEmbedFS(
			EmbeddedConfigFS,
			"mainnet/config.json",
		)
		require.NoError(t, err)
		require.Equal(t, "RequiresNoMagic", cfg.RequiresNetworkMagic)
		cfg.RequiresNetworkMagic = requiresMagic
		var w cborWriter
		if err := cfg.writeByronPartialLedgerConfig(&w); err != nil {
			return nil, err
		}
		require.NoError(t, w.err)
		var outer []cbor.RawMessage
		_, err = cbor.Decode(w.Bytes(), &outer)
		require.NoError(t, err)
		require.Len(t, outer, 2)
		var config []cbor.RawMessage
		_, err = cbor.Decode(outer[0], &config)
		require.NoError(t, err)
		require.Len(t, config, 4)
		return config, nil
	}
	for requiresMagic, want := range map[string]string{
		"RequiresNoMagic": "00",
		"":                "00",
		"RequiresMagic":   "01",
	} {
		config, err := encode(requiresMagic)
		require.NoError(t, err, requiresMagic)
		require.Equal(
			t, want, hex.EncodeToString(config[2]), requiresMagic,
		)
	}
	_, err := encode("NMMustBeJust")
	require.Error(t, err)

	config, err := encode("RequiresNoMagic")
	require.NoError(t, err)
	var data []cbor.RawMessage
	_, err = cbor.Decode(config[0], &data)
	require.NoError(t, err)
	require.Len(t, data, 8)
	var avvm []cbor.RawMessage
	_, err = cbor.Decode(data[7], &avvm)
	require.NoError(t, err)
	require.Len(t, avvm, 1)
	// A definite map of 14,505 entries: major type 5 with a two-byte length.
	require.Equal(t, "b938a9", hex.EncodeToString(avvm[0][:3]))
	keys := make([][]byte, 0, 14505)
	rest := []byte(avvm[0][3:])
	for len(rest) > 0 {
		var words []uint64
		n, err := cbor.Decode(rest, &words)
		require.NoError(t, err)
		require.Len(t, words, 4)
		key := make([]byte, 0, 32)
		for _, word := range words {
			key = binary.LittleEndian.AppendUint64(key, word)
		}
		keys = append(keys, key)
		var amount uint64
		m, err := cbor.Decode(rest[n:], &amount)
		require.NoError(t, err)
		rest = rest[n+m:]
	}
	require.Len(t, keys, 14505)
	require.True(t, slices.IsSortedFunc(keys, bytes.Compare))
}
