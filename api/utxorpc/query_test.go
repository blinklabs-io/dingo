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

package utxorpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// byronLedgerStub implements only what ReadParams reaches. The
// interface is embedded rather than implemented in full so that a method
// ReadParams should not be calling panics instead of returning a zero value.
//
// GetCurrentPParams returns nil, which is what LedgerState genuinely reports
// during a Byron prefix: Byron carries no protocol-parameter CBOR, so there is
// nothing to return and nothing Shelley-shaped may be substituted.
type byronLedgerStub struct {
	UtxorpcLedgerState

	tip ochainsync.Tip
	// pparamsCalls proves ReadParams consults the ledger rather than
	// answering from a cached or fabricated value.
	pparamsCalls int
	// tipCalls proves the Byron path short-circuits before the tip lookup;
	// there is no useful ledger tip to report alongside an absent parameter
	// set, and the lookup is not free.
	tipCalls int
}

func (s *byronLedgerStub) SlotToTime(slot uint64) (time.Time, error) {
	return time.Unix(int64(slot), 0), nil
}

func (s *byronLedgerStub) GetCurrentPParams() lcommon.ProtocolParameters {
	s.pparamsCalls++
	return nil
}

func (s *byronLedgerStub) CurrentPParamsForReportingAndTip() (
	lcommon.ProtocolParameters,
	ochainsync.Tip,
) {
	s.pparamsCalls++
	return nil, s.tip
}

func (s *byronLedgerStub) Tip() ochainsync.Tip {
	s.tipCalls++
	return s.tip
}

func newByronQueryServer(
	t *testing.T,
	ls UtxorpcLedgerState,
) *queryServiceServer {
	t.Helper()
	u := NewUtxorpc(UtxorpcConfig{
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		LedgerState:   ls,
		QueryDatabase: stubQueryDB(ls),
	})
	return &queryServiceServer{utxorpc: u}
}

// TestReadParams_ByronEraFailedPrecondition locks in the defined Byron-era
// behavior for utxorpc.v1alpha.query.QueryService/ReadParams. A Byron prefix
// is an expected state during from-genesis synchronization, not a server
// fault, so the reply must carry a precondition code the caller can branch on
// rather than an untyped error that connect reports as CodeUnknown.
//
// v1beta ReadParams is served by rewriting the path onto this same alpha
// handler (see betaVersionedQueryHandler), so this covers both versions.
func TestReadParams_ByronEraFailedPrecondition(t *testing.T) {
	t.Parallel()

	stub := &byronLedgerStub{
		tip: ochainsync.Tip{
			Point: ocommon.NewPoint(42, []byte{0xab, 0xcd}),
		},
	}
	srv := newByronQueryServer(t, stub)

	out, err := srv.ReadParams(
		context.Background(),
		connect.NewRequest(&query.ReadParamsRequest{}),
	)

	require.Error(t, err)
	require.Nil(t, out, "no partial response alongside an error")
	assert.Equal(
		t,
		connect.CodeFailedPrecondition,
		connect.CodeOf(err),
		"Byron-era unavailability is a precondition, not an unknown error",
	)
	assert.ErrorIs(t, err, ErrByronProtocolParams)
	assert.Equal(t, 1, stub.pparamsCalls)
	assert.Zero(
		t,
		stub.tipCalls,
		"Byron path should short-circuit before the tip lookup",
	)
}

// TestReadParams_ShelleyStateUnaffected keeps the Byron guard from
// over-triggering. The nil check sits ahead of every other step in the
// handler, so a state that does hold protocol parameters must still take the
// normal path and answer with them.
func TestReadParams_ShelleyStateUnaffected(t *testing.T) {
	t.Parallel()

	stub := &shelleyLedgerStub{
		byronLedgerStub: byronLedgerStub{
			tip: ochainsync.Tip{
				Point: ocommon.NewPoint(42, []byte{0xab, 0xcd}),
			},
		},
		pparams: testShelleyPParams(),
	}
	srv := newByronQueryServer(t, stub)

	out, err := srv.ReadParams(
		context.Background(),
		connect.NewRequest(&query.ReadParamsRequest{}),
	)

	require.NoError(t, err)
	require.NotNil(t, out)
	require.NotNil(t, out.Msg.GetValues())
	require.NotNil(t, out.Msg.GetValues().GetCardano())
	assert.Equal(
		t,
		int64(44),
		out.Msg.GetValues().GetCardano().
			GetMinFeeCoefficient().GetInt(),
	)
	assert.Equal(t, uint64(42), out.Msg.GetLedgerTip().GetSlot())
}

// shelleyLedgerStub answers with real protocol parameters, overriding
// the Byron stub's nil.
type shelleyLedgerStub struct {
	byronLedgerStub

	pparams lcommon.ProtocolParameters
}

func (s *shelleyLedgerStub) GetCurrentPParams() lcommon.ProtocolParameters {
	s.pparamsCalls++
	return s.pparams
}

func (s *shelleyLedgerStub) CurrentPParamsForReportingAndTip() (
	lcommon.ProtocolParameters,
	ochainsync.Tip,
) {
	s.pparamsCalls++
	return s.pparams, s.tip
}

func (s *shelleyLedgerStub) GetBlock(
	ocommon.Point,
) (models.Block, error) {
	// Force the height fallback rather than carrying a block fixture; the
	// tip slot and hash are what this test checks.
	return models.Block{}, errors.New("no block")
}

func testShelleyPParams() *shelley.ShelleyProtocolParameters {
	rat := func(num, denom int64) *cbor.Rat {
		return &cbor.Rat{Rat: big.NewRat(num, denom)}
	}
	return &shelley.ShelleyProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   65536,
		MaxTxSize:          16384,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               500,
		A0:                 rat(3, 10),
		Rho:                rat(3, 1000),
		Tau:                rat(2, 10),
	}
}

func TestCaip2FromNetworkMagic_KnownNetworks(t *testing.T) {
	t.Parallel()

	mainnet, ok := ouroboros.NetworkByName("mainnet")
	require.True(t, ok, "expected mainnet network to exist")
	preprod, ok := ouroboros.NetworkByName("preprod")
	require.True(t, ok, "expected preprod network to exist")
	preview, ok := ouroboros.NetworkByName("preview")
	require.True(t, ok, "expected preview network to exist")

	tests := []struct {
		name  string
		magic uint32
		caip2 string
	}{
		{
			name:  "mainnet",
			magic: mainnet.NetworkMagic,
			caip2: "cardano:mainnet",
		},
		{
			name:  "preprod",
			magic: preprod.NetworkMagic,
			caip2: "cardano:preprod",
		},
		{
			name:  "preview",
			magic: preview.NetworkMagic,
			caip2: "cardano:preview",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := caip2FromNetworkMagic(tc.magic)
			require.Equal(t, tc.caip2, got)
		})
	}
}

// TestCaip2FromNetworkMagic_OtherNamedNetworksUseMagic checks that, as in
// cardano-node, only mainnet, preprod and preview are named and every other
// network, including the testnets gouroboros knows by name, is its magic.
func TestCaip2FromNetworkMagic_OtherNamedNetworksUseMagic(t *testing.T) {
	t.Parallel()

	for _, magic := range []uint32{
		ouroboros.NetworkSancho.NetworkMagic,
		ouroboros.NetworkCardanoDijkstra.NetworkMagic,
		ouroboros.NetworkCardanoMusashi.NetworkMagic,
		ouroboros.NetworkDevnet.NetworkMagic,
	} {
		require.Equal(t,
			fmt.Sprintf("cardano:%d", magic), caip2FromNetworkMagic(magic),
		)
	}
}

func TestCaip2FromNetworkMagic_CustomNetwork(t *testing.T) {
	t.Parallel()

	const customMagic uint32 = math.MaxUint32
	got := caip2FromNetworkMagic(customMagic)
	require.Equal(t, "cardano:4294967295", got)
}

func TestEffectiveSearchUtxosMaxItems(t *testing.T) {
	t.Parallel()

	require.Equal(t, int32(100), effectiveSearchUtxosMaxItems(100, 10_000))
	require.Equal(t, int32(10_000), effectiveSearchUtxosMaxItems(0, 10_000))
}

func TestParseSearchUtxosStartToken_Valid(t *testing.T) {
	t.Parallel()
	txId := bytes.Repeat([]byte{0xab}, 32)
	cur, err := parseSearchUtxosStartToken(
		"1:2:3:abababababababababababababababababababababababababababababababab",
	)
	require.NoError(t, err)
	require.NotNil(t, cur)
	require.Equal(t, uint64(1), cur.Slot)
	require.Equal(t, uint32(2), cur.BlockIndex)
	require.Equal(t, uint32(3), cur.OutputIdx)
	require.Equal(t, txId, cur.TxId)
}

func TestParseSearchUtxosStartToken_NotFourParts(t *testing.T) {
	t.Parallel()
	_, err := parseSearchUtxosStartToken("1:2:3")
	require.Error(t, err)
}

func TestParseSearchUtxosStartToken_InvalidTxId(t *testing.T) {
	t.Parallel()
	_, err := parseSearchUtxosStartToken("10:20:30:42")
	require.Error(t, err)
}

func TestSearchUtxosMatchAllAddresses(t *testing.T) {
	t.Parallel()
	policy := []byte{0xaa, 0xbb}
	assetOnly := &query.UtxoPredicate{
		Match: &query.AnyUtxoPattern{
			UtxoPattern: &query.AnyUtxoPattern_Cardano{
				Cardano: &utxorpcCardano.TxOutputPattern{
					Asset: &utxorpcCardano.AssetPattern{
						PolicyId: policy,
					},
				},
			},
		},
	}
	addr := &utxorpcCardano.AddressPattern{ExactAddress: []byte{0x01}}
	asset := &utxorpcCardano.AssetPattern{PolicyId: policy}
	addrAndAsset := &query.UtxoPredicate{
		Match: &query.AnyUtxoPattern{
			UtxoPattern: &query.AnyUtxoPattern_Cardano{
				Cardano: &utxorpcCardano.TxOutputPattern{
					Address: addr,
					Asset:   asset,
				},
			},
		},
	}

	apAsset, assetP := extractSearchPredicatePatterns(assetOnly)
	require.Nil(t, apAsset)
	require.NotNil(t, assetP)
	require.True(t, searchUtxosMatchAllAddresses(apAsset))

	apBoth, assetBoth := extractSearchPredicatePatterns(addrAndAsset)
	require.NotNil(t, apBoth)
	require.NotNil(t, assetBoth)
	require.False(t, searchUtxosMatchAllAddresses(apBoth))

	require.True(t, searchUtxosMatchAllAddresses(nil))
	require.True(
		t,
		searchUtxosMatchAllAddresses(&utxorpcCardano.AddressPattern{}),
	)
}

func TestSearchUtxoAddressPatternsPreservesMatchIntent(t *testing.T) {
	t.Parallel()

	payment := bytes.Repeat([]byte{0xab}, lcommon.AddressHashSize)
	stake := bytes.Repeat([]byte{0xcd}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		payment,
		stake,
	)
	require.NoError(t, err)
	addrBytes, err := addr.Bytes()
	require.NoError(t, err)

	got := searchUtxoAddressPatterns(&utxorpcCardano.AddressPattern{
		ExactAddress:   addrBytes,
		PaymentPart:    payment,
		DelegationPart: stake,
	})
	require.Equal(t, []models.UtxoAddressPattern{{
		ExactAddress:   addrBytes,
		PaymentPart:    payment,
		DelegationPart: stake,
	}}, got)
}

// A pattern no address can satisfy has no query form: the search reads no
// candidates for it instead of failing the request.
func TestSearchUtxoAddressPatternsUnsatisfiableMatchesNothing(t *testing.T) {
	t.Parallel()

	tests := map[string]*utxorpcCardano.AddressPattern{
		"exact address": {ExactAddress: []byte{0x01}},
		"payment part":  {PaymentPart: []byte{0x01}},
		"delegation part": {
			DelegationPart: bytes.Repeat([]byte{0x01}, 29),
		},
	}
	for name, pattern := range tests {
		t.Run(name, func(t *testing.T) {
			require.True(t, addressPatternHasConstraint(pattern))
			require.Empty(t, searchUtxoAddressPatterns(pattern))
		})
	}
}

func TestExtractSearchPredicatePatterns_NilPredicate(t *testing.T) {
	t.Parallel()

	addressPattern, assetPattern := extractSearchPredicatePatterns(nil)
	require.Nil(t, addressPattern)
	require.Nil(t, assetPattern)
}

func TestExtractSearchPredicatePatterns_WithCardanoMatch(t *testing.T) {
	t.Parallel()

	address := &utxorpcCardano.AddressPattern{
		ExactAddress: []byte{0x01, 0x02},
	}
	asset := &utxorpcCardano.AssetPattern{
		PolicyId:  []byte{0xaa},
		AssetName: []byte{0xbb},
	}
	predicate := &query.UtxoPredicate{
		Match: &query.AnyUtxoPattern{
			UtxoPattern: &query.AnyUtxoPattern_Cardano{
				Cardano: &utxorpcCardano.TxOutputPattern{
					Address: address,
					Asset:   asset,
				},
			},
		},
	}

	addressPattern, assetPattern := extractSearchPredicatePatterns(predicate)
	require.Equal(t, address, addressPattern)
	require.Equal(t, asset, assetPattern)
}
