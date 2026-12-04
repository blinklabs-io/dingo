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
	"fmt"
	"math/big"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

func predicateTestAddress(t *testing.T, payment byte) lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{payment}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	return addr
}

// predicateTestOutput encodes an output to addr holding one asset under each
// of policies.
func predicateTestOutput(
	t *testing.T,
	addr lcommon.Address,
	policies ...byte,
) []byte {
	t.Helper()
	value := mary.MaryTransactionOutputValue{Amount: 2_000_000}
	if len(policies) > 0 {
		assets := map[lcommon.Blake2b224]map[cbor.ByteString]*big.Int{}
		for _, p := range policies {
			policy := lcommon.NewBlake2b224(
				bytes.Repeat([]byte{p}, lcommon.Blake2b224Size),
			)
			assets[policy] = map[cbor.ByteString]*big.Int{
				cbor.NewByteString([]byte("token")): big.NewInt(1),
			}
		}
		multi := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](assets)
		value.Assets = &multi
	}
	raw, err := cbor.Encode(&mary.MaryTransactionOutput{
		OutputAddress: addr, OutputAmount: value,
	})
	require.NoError(t, err)
	return raw
}

func exactAddressPredicate(t *testing.T, addr lcommon.Address) *query.UtxoPredicate {
	t.Helper()
	b, err := addr.Bytes()
	require.NoError(t, err)
	return addressPredicate(&utxorpcCardano.AddressPattern{ExactAddress: b})
}

func policyPredicate(policy byte) *query.UtxoPredicate {
	return &query.UtxoPredicate{Match: &query.AnyUtxoPattern{
		UtxoPattern: &query.AnyUtxoPattern_Cardano{
			Cardano: &utxorpcCardano.TxOutputPattern{
				Asset: &utxorpcCardano.AssetPattern{
					PolicyId: bytes.Repeat([]byte{policy}, lcommon.Blake2b224Size),
				},
			},
		},
	}}
}

// TestSearchUtxosEvaluatesCompositePredicates covers not, all_of and any_of,
// alone and next to a match, over live-set outputs of three addresses. Pages
// of one item make the scan resume from its cursor between matches.
func TestSearchUtxosEvaluatesCompositePredicates(t *testing.T) {
	t.Parallel()
	const (
		policyP = 0x50
		policyQ = 0x51
	)
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: 3,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			cfg.QueryDatabase = NewLedgerQueryDatabase(ledger)
		},
	})
	cli := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	addrA := predicateTestAddress(t, 0xA1)
	addrB := predicateTestAddress(t, 0xB1)
	addrC := predicateTestAddress(t, 0xC1)
	txid := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	key := func(b byte, idx uint32) string { return fmt.Sprintf("%x#%d", txid(b)[:1], idx) }
	added := []ledger.UtxoOutput{
		{Ref: models.UtxoId{Hash: txid(0x10), Idx: 0}, Cbor: predicateTestOutput(t, addrA, policyP)},
		{Ref: models.UtxoId{Hash: txid(0x10), Idx: 1}, Cbor: predicateTestOutput(t, addrA, policyP, policyQ)},
		{Ref: models.UtxoId{Hash: txid(0x11), Idx: 0}, Cbor: predicateTestOutput(t, addrA)},
		{Ref: models.UtxoId{Hash: txid(0x12), Idx: 0}, Cbor: predicateTestOutput(t, addrB, policyQ)},
		{Ref: models.UtxoId{Hash: txid(0x13), Idx: 0}, Cbor: predicateTestOutput(t, addrC)},
		{Ref: models.UtxoId{Hash: txid(0x13), Idx: 1}, Cbor: predicateTestOutput(t, addrC, policyP)},
	}
	set := livesettest.OpenLedgerDB(t, core.DB)
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point: core.LS.Tip().Point, Added: added,
	}}))
	ours := map[string]bool{}
	for _, a := range added {
		ours[fmt.Sprintf("%x#%d", a.Ref.Hash[:1], a.Ref.Idx)] = true
	}

	search := func(pred *query.UtxoPredicate) []string {
		var got []string
		token := ""
		for pages := 0; ; pages++ {
			require.Less(t, pages, 200, "paging did not end")
			res, err := cli.SearchUtxos(ctx, connect.NewRequest(
				&query.SearchUtxosRequest{
					Predicate: pred, MaxItems: 1, StartToken: token,
				},
			))
			require.NoError(t, err)
			require.LessOrEqual(t, len(res.Msg.GetItems()), 1)
			for _, item := range res.Msg.GetItems() {
				k := fmt.Sprintf(
					"%x#%d",
					item.GetTxoRef().GetHash()[:1],
					item.GetTxoRef().GetIndex(),
				)
				if ours[k] {
					got = append(got, k)
				}
			}
			token = res.Msg.GetNextToken()
			if token == "" {
				return got
			}
		}
	}

	for name, tc := range map[string]struct {
		pred *query.UtxoPredicate
		want []string
	}{
		"any of two addresses": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA), exactAddressPredicate(t, addrB),
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0), key(0x12, 0)},
		},
		"all of address and policy": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA), policyPredicate(policyP),
			}},
			want: []string{key(0x10, 0), key(0x10, 1)},
		},
		"match address and not policy": {
			pred: &query.UtxoPredicate{
				Match: exactAddressPredicate(t, addrA).GetMatch(),
				Not:   []*query.UtxoPredicate{policyPredicate(policyP)},
			},
			want: []string{key(0x11, 0)},
		},
		"all of address and not absent policy": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA),
				{Not: []*query.UtxoPredicate{policyPredicate(0x52)}},
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0)},
		},
		"not alone scans every output": {
			pred: &query.UtxoPredicate{Not: []*query.UtxoPredicate{
				policyPredicate(policyP),
			}},
			want: []string{key(0x11, 0), key(0x12, 0), key(0x13, 0)},
		},
		"any of under all of": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				{AnyOf: []*query.UtxoPredicate{
					exactAddressPredicate(t, addrB), exactAddressPredicate(t, addrC),
				}},
				policyPredicate(policyQ),
			}},
			want: []string{key(0x12, 0)},
		},
		"empty predicate matches nothing": {
			pred: &query.UtxoPredicate{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, search(tc.pred))
		})
	}

	malformed := addressPredicate(
		&utxorpcCardano.AddressPattern{PaymentPart: []byte{1, 2, 3}},
	)
	for name, pred := range map[string]*query.UtxoPredicate{
		"under not": {AnyOf: []*query.UtxoPredicate{
			exactAddressPredicate(t, addrA),
			{Not: []*query.UtxoPredicate{malformed}},
		}},
		"under a match for another chain": {
			Match: &query.AnyUtxoPattern{},
			AllOf: []*query.UtxoPredicate{malformed},
		},
	} {
		t.Run("malformed pattern "+name, func(t *testing.T) {
			_, err := cli.SearchUtxos(ctx, connect.NewRequest(
				&query.SearchUtxosRequest{Predicate: pred},
			))
			require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
		})
	}
}

// An asset pattern without a policy id matches its name under any policy, and
// an empty one any output holding a native asset. A lone match with one has
// no index to use, so the search scans the outputs of its address, or every
// live output, and pages across the rejected ones.
func TestSearchUtxosAssetPatternWithoutPolicy(t *testing.T) {
	t.Parallel()
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: 3,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			cfg.QueryDatabase = NewLedgerQueryDatabase(ledger)
		},
	})
	cli := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	addrA := predicateTestAddress(t, 0xA2)
	addrB := predicateTestAddress(t, 0xB2)
	txid := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	key := func(b byte, idx uint32) string { return fmt.Sprintf("%x#%d", txid(b)[:1], idx) }
	added := []ledger.UtxoOutput{
		{Ref: models.UtxoId{Hash: txid(0x20), Idx: 0}, Cbor: predicateTestOutput(t, addrA)},
		{Ref: models.UtxoId{Hash: txid(0x20), Idx: 1}, Cbor: predicateTestOutput(t, addrA, 0x60)},
		{Ref: models.UtxoId{Hash: txid(0x21), Idx: 0}, Cbor: predicateTestOutput(t, addrB)},
		{Ref: models.UtxoId{Hash: txid(0x21), Idx: 1}, Cbor: predicateTestOutput(t, addrB, 0x61)},
	}
	set := livesettest.OpenLedgerDB(t, core.DB)
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point: core.LS.Tip().Point, Added: added,
	}}))
	ours := map[string]bool{}
	for _, a := range added {
		ours[fmt.Sprintf("%x#%d", a.Ref.Hash[:1], a.Ref.Idx)] = true
	}
	addrABytes, err := addrA.Bytes()
	require.NoError(t, err)

	match := func(pat *utxorpcCardano.TxOutputPattern) *query.UtxoPredicate {
		return &query.UtxoPredicate{Match: &query.AnyUtxoPattern{
			UtxoPattern: &query.AnyUtxoPattern_Cardano{Cardano: pat},
		}}
	}
	nameOnly := func(name string) *utxorpcCardano.TxOutputPattern {
		return &utxorpcCardano.TxOutputPattern{
			Asset: &utxorpcCardano.AssetPattern{AssetName: []byte(name)},
		}
	}
	addrAPattern := &utxorpcCardano.AddressPattern{ExactAddress: addrABytes}
	search := func(pred *query.UtxoPredicate) []string {
		var got []string
		token := ""
		for pages := 0; ; pages++ {
			require.Less(t, pages, 200, "paging did not end")
			res, err := cli.SearchUtxos(ctx, connect.NewRequest(
				&query.SearchUtxosRequest{
					Predicate: pred, MaxItems: 1, StartToken: token,
				},
			))
			require.NoError(t, err)
			require.LessOrEqual(t, len(res.Msg.GetItems()), 1)
			for _, item := range res.Msg.GetItems() {
				k := fmt.Sprintf(
					"%x#%d",
					item.GetTxoRef().GetHash()[:1],
					item.GetTxoRef().GetIndex(),
				)
				if ours[k] {
					got = append(got, k)
				}
			}
			token = res.Msg.GetNextToken()
			if token == "" {
				return got
			}
		}
	}

	for name, tc := range map[string]struct {
		pred *query.UtxoPredicate
		want []string
	}{
		"exact address and name": {
			pred: match(&utxorpcCardano.TxOutputPattern{
				Address: addrAPattern,
				Asset:   nameOnly("token").GetAsset(),
			}),
			want: []string{key(0x20, 1)},
		},
		"name alone": {
			pred: match(nameOnly("token")),
			want: []string{key(0x20, 1), key(0x21, 1)},
		},
		"exact address and other name": {
			pred: match(&utxorpcCardano.TxOutputPattern{
				Address: addrAPattern,
				Asset:   nameOnly("other").GetAsset(),
			}),
		},
		"empty pattern": {
			pred: match(&utxorpcCardano.TxOutputPattern{
				Asset: &utxorpcCardano.AssetPattern{},
			}),
			want: []string{key(0x20, 1), key(0x21, 1)},
		},
		"exact address and empty pattern": {
			pred: match(&utxorpcCardano.TxOutputPattern{
				Address: addrAPattern,
				Asset:   &utxorpcCardano.AssetPattern{},
			}),
			want: []string{key(0x20, 1)},
		},
		"all of address and name": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				match(&utxorpcCardano.TxOutputPattern{Address: addrAPattern}),
				match(nameOnly("token")),
			}},
			want: []string{key(0x20, 1)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, search(tc.pred))
		})
	}
}
