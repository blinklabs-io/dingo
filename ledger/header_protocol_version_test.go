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

package ledger

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// shelleyGenesisJSON returns a minimal Shelley genesis JSON document
// carrying the network identity fields used by tests. Both networkId
// ("Mainnet" or "Testnet") and networkMagic are populated so tests can
// independently exercise either selector.
func shelleyGenesisJSON(networkId string, magic uint32) string {
	return fmt.Sprintf(`{
		"activeSlotsCoeff": 0.05,
		"securityParam": 432,
		"systemStart": "2022-10-25T00:00:00Z",
		"networkId": %q,
		"networkMagic": %d
	}`, networkId, magic)
}

func newLedgerStateForNetwork(
	t *testing.T,
	networkId string,
	magic uint32,
) *LedgerState {
	t.Helper()
	return newLedgerStateForNetworkNamed(t, networkId, magic, "")
}

// newLedgerStateForNetworkNamed is newLedgerStateForNetwork with control
// over the network selector dingo was started with (LedgerStateConfig.
// Network), for cases where genesis identity alone is ambiguous — see
// TestLedgerStateIsMainnet_PrimeMainnetNotRealMainnet.
func newLedgerStateForNetworkNamed(
	t *testing.T,
	networkId string,
	magic uint32,
	network string,
) *LedgerState {
	t.Helper()
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(t, completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(
		strings.NewReader(shelleyGenesisJSON(networkId, magic)),
	))
	return &LedgerState{
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Network:           network,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
}

// shelleyHeaderWithMajor builds a Shelley-family header (covers Shelley,
// Allegra, Mary, Alonzo) with the given protocol major version.
func shelleyHeaderWithMajor(
	t *testing.T,
	major uint64,
) *shelley.ShelleyBlockHeader {
	t.Helper()
	return &shelley.ShelleyBlockHeader{
		Body: shelley.ShelleyBlockHeaderBody{
			ProtoMajorVersion: major,
		},
	}
}

// babbageHeaderWithMajor builds a Babbage-family header (covers Babbage,
// Conway) with the given protocol major version.
func babbageHeaderWithMajor(
	t *testing.T,
	major uint64,
) *babbage.BabbageBlockHeader {
	t.Helper()
	return &babbage.BabbageBlockHeader{
		Body: babbage.BabbageBlockHeaderBody{
			ProtoVersion: babbage.BabbageProtoVersion{
				Major: major,
			},
		},
	}
}

// dijkstraHeaderWithMajor builds a Dijkstra header (a distinct concrete
// type that embeds a Babbage header) with the given protocol major
// version.
func dijkstraHeaderWithMajor(
	t *testing.T,
	major uint64,
) *dijkstra.DijkstraBlockHeader {
	t.Helper()
	return &dijkstra.DijkstraBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, major),
	}
}

func TestHeaderProtocolMajor_Shelley(t *testing.T) {
	t.Parallel()

	got, ok := HeaderProtocolMajor(shelleyHeaderWithMajor(t, 2))
	require.True(t, ok)
	assert.Equal(t, uint(2), got)
}

func TestHeaderProtocolMajor_Allegra(t *testing.T) {
	t.Parallel()

	h := &allegra.AllegraBlockHeader{
		ShelleyBlockHeader: *shelleyHeaderWithMajor(t, 3),
	}
	got, ok := HeaderProtocolMajor(h)
	require.True(t, ok)
	assert.Equal(t, uint(3), got)
}

func TestHeaderProtocolMajor_Mary(t *testing.T) {
	t.Parallel()

	h := &mary.MaryBlockHeader{
		ShelleyBlockHeader: *shelleyHeaderWithMajor(t, 4),
	}
	got, ok := HeaderProtocolMajor(h)
	require.True(t, ok)
	assert.Equal(t, uint(4), got)
}

func TestHeaderProtocolMajor_Alonzo(t *testing.T) {
	t.Parallel()

	h := &alonzo.AlonzoBlockHeader{
		ShelleyBlockHeader: *shelleyHeaderWithMajor(t, 6),
	}
	got, ok := HeaderProtocolMajor(h)
	require.True(t, ok)
	assert.Equal(t, uint(6), got)
}

func TestHeaderProtocolMajor_Babbage(t *testing.T) {
	t.Parallel()

	got, ok := HeaderProtocolMajor(babbageHeaderWithMajor(t, 8))
	require.True(t, ok)
	assert.Equal(t, uint(8), got)
}

func TestHeaderProtocolMajor_Conway(t *testing.T) {
	t.Parallel()

	h := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, 10),
	}
	got, ok := HeaderProtocolMajor(h)
	require.True(t, ok)
	assert.Equal(t, uint(10), got)
}

func TestHeaderProtocolMajor_Dijkstra(t *testing.T) {
	t.Parallel()

	// Dijkstra headers are a distinct concrete type from Babbage/Conway.
	// Without an explicit case the type switch falls through to default
	// (ok=false), which disables the "too high" check for Dijkstra blocks.
	got, ok := HeaderProtocolMajor(dijkstraHeaderWithMajor(t, 12))
	require.True(t, ok)
	assert.Equal(t, uint(12), got)
}

func TestHeaderProtocolMajor_Byron(t *testing.T) {
	t.Parallel()

	// Byron headers do not carry a ProtVer in the Praos sense, so the
	// extractor reports the absence rather than fabricating a value.
	h := &byron.ByronMainBlockHeader{}
	_, ok := HeaderProtocolMajor(h)
	assert.False(t, ok)
}

func TestValidateHeaderProtocolVersion_MainnetOneAhead(t *testing.T) {
	t.Parallel()

	// Header pvMajor == current pvMajor + 1 is accepted (block producer
	// is one version ahead, ready to hard fork).
	err := ValidateHeaderProtocolVersion(
		babbageHeaderWithMajor(t, 11),
		10,
		true,
	)
	require.NoError(t, err)
}

func TestValidateHeaderProtocolVersion_MainnetTooHigh(t *testing.T) {
	t.Parallel()

	// Header pvMajor more than one ahead of current is rejected on mainnet.
	err := ValidateHeaderProtocolVersion(
		babbageHeaderWithMajor(t, 12),
		10,
		true,
	)
	require.Error(t, err)
	var typed *HeaderProtocolVersionTooHighError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, uint(12), typed.Supplied)
	assert.Equal(t, uint(11), typed.Expected)
}

func TestValidateHeaderProtocolVersion_TestnetTooHighPreDijkstra(t *testing.T) {
	t.Parallel()

	// On testnets, while pre-Dijkstra (current major < 12), the BBODY rule
	// accepts an arbitrarily high pvMajor. The LedgerState-bound consensus
	// envelope applies the configured node maximum separately.
	err := ValidateHeaderProtocolVersion(
		babbageHeaderWithMajor(t, 99),
		10,
		false,
	)
	require.NoError(t, err)
}

func TestValidateHeaderProtocolVersion_TestnetTooHighAtDijkstra(t *testing.T) {
	t.Parallel()

	// On testnets, once current pvMajor reaches Dijkstra (12), the check
	// becomes mainnet-equivalent: header more than one ahead is rejected.
	err := ValidateHeaderProtocolVersion(
		babbageHeaderWithMajor(t, 14),
		12,
		false,
	)
	require.Error(t, err)
	var typed *HeaderProtocolVersionTooHighError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, uint(14), typed.Supplied)
	assert.Equal(t, uint(13), typed.Expected)
}

func TestValidateHeaderProtocolVersion_TestnetOneAheadAtDijkstra(t *testing.T) {
	t.Parallel()

	// At Dijkstra on a testnet, header == current+1 is still accepted.
	err := ValidateHeaderProtocolVersion(
		babbageHeaderWithMajor(t, 13),
		12,
		false,
	)
	require.NoError(t, err)
}

func TestValidateHeaderProtocolVersion_DijkstraTooHigh(t *testing.T) {
	t.Parallel()

	// Regression: a Dijkstra-era header more than one ahead of current
	// pparams must be rejected. Before HeaderProtocolMajor had an explicit
	// Dijkstra case, this header fell through to default (ok=false) and the
	// BBODY "HeaderProtVerTooHigh" check was silently skipped, letting a
	// malicious peer's header with an arbitrarily high protocol major
	// version pass on a node running the Dijkstra era.
	err := ValidateHeaderProtocolVersion(
		dijkstraHeaderWithMajor(t, 99),
		12,
		true,
	)
	require.Error(t, err)
	var typed *HeaderProtocolVersionTooHighError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, uint(99), typed.Supplied)
	assert.Equal(t, uint(13), typed.Expected)
}

func TestValidateHeaderProtocolVersion_DijkstraOneAhead(t *testing.T) {
	t.Parallel()

	// A Dijkstra header exactly one ahead of current is still accepted.
	err := ValidateHeaderProtocolVersion(
		dijkstraHeaderWithMajor(t, 13),
		12,
		true,
	)
	require.NoError(t, err)
}

func TestValidateHeaderProtocolVersion_Byron(t *testing.T) {
	t.Parallel()

	// Byron headers are skipped entirely - they do not carry a ProtVer
	// in the Praos sense.
	err := ValidateHeaderProtocolVersion(
		&byron.ByronMainBlockHeader{},
		10,
		true,
	)
	require.NoError(t, err)
}

func TestLedgerStateIsMainnet_True(t *testing.T) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Mainnet", byron.MainnetProtocolMagic)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.True(t, got)
}

func TestLedgerStateIsMainnet_FalseOnPreprod(t *testing.T) {
	t.Parallel()

	// Preprod genesis uses networkId=Testnet, magic=1.
	ls := newLedgerStateForNetwork(t, "Testnet", 1)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.False(t, got)
}

func TestLedgerStateIsMainnet_FalseOnDevnet(t *testing.T) {
	t.Parallel()

	// Devnet genesis uses networkId=Testnet, magic=42.
	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.False(t, got)
}

// TestLedgerStateIsMainnet_FailClosedWhenConfigMissing pins the
// fail-closed contract: when CardanoNodeConfig is absent, isMainnet
// must return an error rather than silently picking a default. The
// caller is expected to surface this as a validation failure so blocks
// don't slip past the header-version check on a partially initialized
// state.
func TestLedgerStateIsMainnet_FailClosedWhenConfigMissing(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	_, err := ls.isMainnet()
	require.Error(t, err)
}

// TestLedgerStateIsMainnet_FailClosedWhenGenesisMissing is the same
// fail-closed guarantee for the case where CardanoNodeConfig is
// present but Shelley genesis has not been loaded.
func TestLedgerStateIsMainnet_FailClosedWhenGenesisMissing(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		config: LedgerStateConfig{
			CardanoNodeConfig: &cardano.CardanoNodeConfig{},
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	_, err := ls.isMainnet()
	require.Error(t, err)
}

// TestLedgerStateIsMainnet_FailClosedOnUnknownNetworkId guards against
// a Shelley genesis with a networkId field that's neither "Mainnet"
// nor "Testnet" (typo, future enum value, corrupted file). We refuse
// to guess in either direction.
func TestLedgerStateIsMainnet_FailClosedOnUnknownNetworkId(t *testing.T) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	ls.config.CardanoNodeConfig.ShelleyGenesis().NetworkId = "Bogus"
	_, err := ls.isMainnet()
	require.Error(t, err)
}

// TestLedgerStateIsMainnet_NetworkIdNotMagic pins the discriminator to
// shelley-genesis networkId rather than networkMagic. A configuration
// claiming networkId=Testnet must be treated as testnet even if it
// happens to share mainnet's magic value, and a Mainnet-tagged genesis
// must be honored even with a non-canonical magic. This is the literal
// port of cardano-ledger's `netId == Mainnet` predicate.
func TestLedgerStateIsMainnet_NetworkIdNotMagic(t *testing.T) {
	t.Parallel()

	t.Run("Testnet wins over mainnet magic", func(t *testing.T) {
		ls := newLedgerStateForNetwork(
			t, "Testnet", byron.MainnetProtocolMagic,
		)
		got, err := ls.isMainnet()
		require.NoError(t, err)
		assert.False(t, got)
	})
	t.Run("Mainnet wins over non-canonical magic", func(t *testing.T) {
		ls := newLedgerStateForNetwork(t, "Mainnet", 999)
		got, err := ls.isMainnet()
		require.NoError(t, err)
		assert.True(t, got)
	})
}

// TestLedgerStateIsMainnet_PrimeMainnetNotRealMainnet pins the fix for a
// deterministic sync wedge on prime-mainnet: Apex Fusion's prime-mainnet
// genesis declares networkId=Mainnet and network magic 764824073 —
// byte-identical to real Cardano mainnet's genesis identity — but runs its
// own independent hard-fork schedule. Enforcing cardano-ledger's
// mainnet-only BBODY header-protocol-version strictness there rejected
// headers prime-mainnet's own nodes had already built on top of. The
// network dingo was started with is the one signal that still
// disambiguates the two chains.
func TestLedgerStateIsMainnet_PrimeMainnetNotRealMainnet(t *testing.T) {
	t.Parallel()

	ls := newLedgerStateForNetworkNamed(
		t, "Mainnet", byron.MainnetProtocolMagic, "prime-mainnet",
	)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.False(t, got)
}

// TestLedgerStateIsMainnet_VectorNotRealMainnet pins the fix for the same
// wedge on Apex Fusion's Vector networks. Their first Shelley block carries
// protocol version 9.1 while the protocol parameters are at 2.0. gouroboros
// registers neither network, so the Shelley genesis hash decides and the
// configured name does not.
func TestLedgerStateIsMainnet_VectorNotRealMainnet(t *testing.T) {
	t.Parallel()

	const (
		vectorMainnet  = "2dc036ec7f13994762414806fd83efe6e04086b8b978d0f8093cfa33e5668eea"
		vectorTestnet  = "e0cee684c016ea3bb360b48878f48c2cc5961939bca0943be9e5162b186c039c"
		cardanoMainnet = "1a3be38bcbb7911969283716ad7aa550250226b76a61fc51cc9a9a35d9276d81"
	)
	for _, tc := range []struct {
		name        string
		genesisHash string
		network     string
		mainnet     bool
	}{
		{"vector mainnet", vectorMainnet, "vector-mainnet", false},
		{"vector testnet", vectorTestnet, "vector-testnet", false},
		{"vector mainnet by magic only", vectorMainnet, "", false},
		{"name on the Cardano genesis", cardanoMainnet, "vector-mainnet", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls := newLedgerStateForNetworkNamed(
				t, "Mainnet", byron.MainnetProtocolMagic, tc.network,
			)
			ls.config.CardanoNodeConfig.ShelleyGenesisHash = tc.genesisHash
			got, err := ls.isMainnet()
			require.NoError(t, err)
			assert.Equal(t, tc.mainnet, got)

			err = ls.validateBlockHeaderProtocolVersion(
				shelleyHeaderWithMajor(t, 9),
				&shelley.ShelleyProtocolParameters{ProtocolMajor: 2},
			)
			if !tc.mainnet {
				require.NoError(t, err)
				return
			}
			var tooHigh *HeaderProtocolVersionTooHighError
			require.ErrorAs(t, err, &tooHigh)
		})
	}
}

// TestLedgerStateIsMainnet_NamedMainnetStillTrue confirms the Network
// selector doesn't just default to relaxing the check: an explicit
// Network="mainnet" alongside a Mainnet-identity genesis must still
// resolve to real mainnet.
func TestLedgerStateIsMainnet_NamedMainnetStillTrue(t *testing.T) {
	t.Parallel()

	ls := newLedgerStateForNetworkNamed(
		t, "Mainnet", byron.MainnetProtocolMagic, "mainnet",
	)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.True(t, got)
}

// TestLedgerStateIsMainnet_UnknownNetworkNameFallsBackToGenesis confirms
// that a Network value gouroboros doesn't recognize (e.g. a config built
// without the CLI network selector reaching LedgerStateConfig) falls back
// to the pre-existing genesis-only check rather than failing or silently
// relaxing the rule.
func TestLedgerStateIsMainnet_UnknownNetworkNameFallsBackToGenesis(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetworkNamed(
		t, "Mainnet", byron.MainnetProtocolMagic, "some-custom-devnet",
	)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.True(t, got)
}

// TestLedgerStateIsMainnet_NamedNetworkMagicMismatchStaysMainnet pins that
// the override must be restricted to a network gouroboros itself registers as
// sharing mainnet's magic (currently only prime-mainnet), not any registered
// name that simply isn't "mainnet". A node started with Network="preview"
// against a genesis that (incorrectly, e.g. from a misconfiguration) declares
// Mainnet must still enforce mainnet's BBODY strictness rather than have it
// silently relaxed just because "preview" isn't literally "mainnet" — preview's
// own magic doesn't match real mainnet's, so this is a configuration mismatch,
// not the known prime-mainnet identity-reuse case.
func TestLedgerStateIsMainnet_NamedNetworkMagicMismatchStaysMainnet(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetworkNamed(
		t, "Mainnet", byron.MainnetProtocolMagic, "preview",
	)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.True(t, got)
}

// TestLedgerStateIsMainnet_PrimeMainnetNameWithMismatchedGenesisMagicStaysMainnet
// pins that
// the override must not check only the registry's canonical magic for the
// configured name, never the magic actually present in the loaded genesis.
// Network="prime-mainnet" paired with a genesis whose own magic matches neither
// real mainnet's nor prime-mainnet's (a corrupted or misconfigured genesis
// file) must not disable the BBODY check — that combination isn't the known
// identity-reuse case, just a broken config, and must stay mainnet-strict.
func TestLedgerStateIsMainnet_PrimeMainnetNameWithMismatchedGenesisMagicStaysMainnet(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetworkNamed(
		t, "Mainnet", 999, "prime-mainnet",
	)
	got, err := ls.isMainnet()
	require.NoError(t, err)
	assert.True(t, got)
}

// TestLedgerStateValidateBlockHeaderProtocolVersion_FailClosedOnMissingConfig
// confirms the fail-closed contract reaches the wiring layer:
// validateBlockHeaderProtocolVersion must return an error rather than
// validating against an undeterminable network identity.
func TestLedgerStateValidateBlockHeaderProtocolVersion_FailClosedOnMissingConfig(
	t *testing.T,
) {
	t.Parallel()

	ls := &LedgerState{
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 10,
		},
	}
	header := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, 10),
	}
	err := ls.validateBlockHeaderProtocolVersion(header, pp)
	require.Error(t, err)
}

func TestLedgerStateValidateBlockHeaderProtocolVersion_MainnetRejects(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Mainnet", byron.MainnetProtocolMagic)
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: eras.ConwayEraDesc.MaxMajorVersion - 2,
			Minor: 0,
		},
	}
	header := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(
			t,
			uint64(eras.ConwayEraDesc.MaxMajorVersion),
		),
	}
	err := ls.validateBlockHeaderProtocolVersion(header, pp)
	require.Error(t, err)
	var typed *HeaderProtocolVersionTooHighError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, eras.ConwayEraDesc.MaxMajorVersion-1, typed.Expected)
}

func TestLedgerStateValidateBlockHeaderProtocolVersion_DijkstraRejects(
	t *testing.T,
) {
	t.Parallel()

	// End-to-end: a node in the Dijkstra era (pparams major 12) on mainnet
	// must reject a Dijkstra header whose protocol major is more than one
	// ahead, exercising the GetProtocolVersion Dijkstra case, isMainnet,
	// and the HeaderProtocolMajor Dijkstra case together.
	ls := newLedgerStateForNetwork(t, "Mainnet", byron.MainnetProtocolMagic)
	ls.activeEras = eras.ErasWithDijkstra
	pp := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: 12,
				Minor: 0,
			},
		},
	}
	header := dijkstraHeaderWithMajor(t, 99)
	err := ls.validateBlockHeaderProtocolVersion(header, pp)
	require.Error(t, err)
	var typed *UnsupportedHeaderProtocolVersionError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, eras.DijkstraEraDesc.MaxMajorVersion, typed.Maximum)
}

func TestLedgerStateValidateBlockHeaderProtocolVersion_ConfiguredMaximum(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		networkId string
		magic     uint32
	}{
		{
			name:      "mainnet",
			networkId: "Mainnet",
			magic:     byron.MainnetProtocolMagic,
		},
		{
			name:      "testnet",
			networkId: "Testnet",
			magic:     42,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls := newLedgerStateForNetwork(t, tc.networkId, tc.magic)
			ls.activeEras = eras.Eras
			maxMajor := eras.ConwayEraDesc.MaxMajorVersion
			pp := &conway.ConwayProtocolParameters{
				ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
					Major: maxMajor - 1,
					Minor: 0,
				},
			}
			supportedHeader := &conway.ConwayBlockHeader{
				BabbageBlockHeader: *babbageHeaderWithMajor(
					t, uint64(maxMajor),
				),
			}
			require.NoError(t, ls.validateBlockHeaderProtocolVersion(
				supportedHeader, pp,
			))

			unsupportedHeader := &conway.ConwayBlockHeader{
				BabbageBlockHeader: *babbageHeaderWithMajor(
					t, uint64(maxMajor+1),
				),
			}
			err := ls.validateBlockHeaderProtocolVersion(unsupportedHeader, pp)
			require.Error(t, err)
			var typed *UnsupportedHeaderProtocolVersionError
			require.True(t, errors.As(err, &typed))
			assert.Equal(t, maxMajor+1, typed.Supplied)
			assert.Equal(t, maxMajor, typed.Maximum)
		})
	}
}

func TestLedgerStateValidateBlockHeaderProtocolVersion_DijkstraMaximum(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	ls.activeEras = eras.ErasWithDijkstra
	maxMajor := eras.DijkstraEraDesc.MaxMajorVersion
	pp := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: eras.DijkstraEraDesc.MinMajorVersion,
				Minor: 0,
			},
		},
	}
	require.NoError(t, ls.validateBlockHeaderProtocolVersion(
		dijkstraHeaderWithMajor(t, uint64(maxMajor)), pp,
	))

	err := ls.validateBlockHeaderProtocolVersion(
		dijkstraHeaderWithMajor(t, uint64(maxMajor+1)), pp,
	)
	require.Error(t, err)
	var typed *UnsupportedHeaderProtocolVersionError
	require.True(t, errors.As(err, &typed))
	assert.Equal(t, maxMajor, typed.Maximum)
}

func TestChainsyncHeaderAdmissionEnforcesSupportedProtocolVersion(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	ls.activeEras = eras.Eras
	maxMajor := eras.ConwayEraDesc.MaxMajorVersion
	supported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, uint64(maxMajor)),
	}
	accepted, err := ls.AwaitChainsyncHeaderAdmission(
		t.Context(),
		ChainsyncEvent{BlockHeader: supported},
	)
	require.NoError(t, err)
	require.True(t, accepted)

	unsupported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(
			t,
			uint64(maxMajor+1),
		),
	}

	accepted, err = ls.AwaitChainsyncHeaderAdmission(
		t.Context(),
		ChainsyncEvent{BlockHeader: unsupported},
	)
	require.False(t, accepted)
	var typed *UnsupportedHeaderProtocolVersionError
	require.ErrorAs(t, err, &typed)
	assert.Equal(t, maxMajor, typed.Maximum)
}

func TestObserverHeaderAdmissionEnforcesSupportedProtocolVersion(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	ls.activeEras = eras.Eras
	maxMajor := eras.ConwayEraDesc.MaxMajorVersion
	supported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, uint64(maxMajor)),
	}
	require.NoError(t, ls.AwaitObserverHeaderHorizon(
		t.Context(),
		ChainsyncEvent{BlockHeader: supported},
	))

	unsupported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(
			t,
			uint64(maxMajor+1),
		),
	}

	err := ls.AwaitObserverHeaderHorizon(
		t.Context(),
		ChainsyncEvent{BlockHeader: unsupported},
	)
	var typed *UnsupportedHeaderProtocolVersionError
	require.ErrorAs(t, err, &typed)
	assert.Equal(t, maxMajor, typed.Maximum)
}

func TestChainSelectionEnforcesSupportedProtocolVersion(
	t *testing.T,
) {
	t.Parallel()

	ls := newLedgerStateForNetwork(t, "Testnet", 42)
	ls.activeEras = eras.Eras
	maxMajor := eras.ConwayEraDesc.MaxMajorVersion
	supported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(t, uint64(maxMajor)),
	}
	supportedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		supported,
	)
	require.ErrorIs(t, supportedErr, errHeaderVerificationContextUnavailable)

	unsupported := &conway.ConwayBlockHeader{
		BabbageBlockHeader: *babbageHeaderWithMajor(
			t,
			uint64(maxMajor+1),
		),
	}

	err := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		unsupported,
	)
	var typed *UnsupportedHeaderProtocolVersionError
	require.ErrorAs(t, err, &typed)
	assert.Equal(t, maxMajor, typed.Maximum)
}
