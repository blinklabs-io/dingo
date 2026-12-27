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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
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

// fullScanCountingDB counts the pages asked for with no address or asset
// bound, which an IndexerDB can answer only by reading every live output.
type fullScanCountingDB struct {
	QueryDatabase
	fullScans atomic.Int64
}

func (d *fullScanCountingDB) UtxosByAddressBoundedPage(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	if q.MatchAllAddresses && !q.FilterByAsset && len(q.AnyAsset) == 0 {
		d.fullScans.Add(1)
	}
	return d.QueryDatabase.UtxosByAddressBoundedPage(
		ctx, q, maxCandidates, maxBytes,
	)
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
	counting := &fullScanCountingDB{}
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: 3,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			counting.QueryDatabase = NewLedgerQueryDatabase(ledger)
			cfg.QueryDatabase = counting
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

	// A part of the wrong length, or an exact address that does not decode,
	// equals no address component: it matches nothing rather than failing
	// the request, so not() of it matches every output.
	shortPaymentPart := addressPredicate(
		&utxorpcCardano.AddressPattern{PaymentPart: []byte{1, 2, 3}},
	)
	addrABytes, err := addrA.Bytes()
	require.NoError(t, err)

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
		// fullScan is whether the predicate leaves the query no address
		// or asset to read candidates by.
		fullScan bool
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
		"all of policy alone": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				policyPredicate(policyP),
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x13, 1)},
		},
		"any of two policies": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				policyPredicate(policyP), policyPredicate(policyQ),
			}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x12, 0), key(0x13, 1),
			},
		},
		"all of policy and any of addresses": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				policyPredicate(policyP),
				{AnyOf: []*query.UtxoPredicate{
					exactAddressPredicate(t, addrB), exactAddressPredicate(t, addrC),
				}},
			}},
			want: []string{key(0x13, 1)},
		},
		"any of address and policy scans every output": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrB), policyPredicate(policyP),
			}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x12, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"not policy under all of policy": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				policyPredicate(policyQ),
				{Not: []*query.UtxoPredicate{policyPredicate(policyP)}},
			}},
			want: []string{key(0x12, 0)},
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
			want:     []string{key(0x11, 0), key(0x12, 0), key(0x13, 0)},
			fullScan: true,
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
		"empty predicate matches every output": {
			pred: &query.UtxoPredicate{},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"all of address and empty": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA), {},
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0)},
		},
		"match address and all of empty": {
			pred: &query.UtxoPredicate{
				Match: exactAddressPredicate(t, addrA).GetMatch(),
				AllOf: []*query.UtxoPredicate{{}},
			},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0)},
		},
		"any of empty matches every output": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{{}}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"match without a chain matches every output": {
			pred: &query.UtxoPredicate{Match: &query.AnyUtxoPattern{}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"match an empty output pattern matches every output": {
			pred: &query.UtxoPredicate{Match: &query.AnyUtxoPattern{
				UtxoPattern: &query.AnyUtxoPattern_Cardano{
					Cardano: &utxorpcCardano.TxOutputPattern{},
				},
			}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"match an empty address pattern matches every output": {
			pred: addressPredicate(&utxorpcCardano.AddressPattern{}),
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"match an empty address pattern and a policy": {
			pred: &query.UtxoPredicate{Match: &query.AnyUtxoPattern{
				UtxoPattern: &query.AnyUtxoPattern_Cardano{
					Cardano: &utxorpcCardano.TxOutputPattern{
						Address: &utxorpcCardano.AddressPattern{},
						Asset: policyPredicate(policyP).
							GetMatch().GetCardano().GetAsset(),
					},
				},
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x13, 1)},
		},
		"all of address and an empty address pattern": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA),
				addressPredicate(&utxorpcCardano.AddressPattern{}),
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0)},
		},
		"all of address and not empty": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA),
				{Not: []*query.UtxoPredicate{{}}},
			}},
		},
		"short payment part matches nothing": {
			pred: shortPaymentPart,
		},
		"short payment part beside an exact address matches nothing": {
			pred: addressPredicate(&utxorpcCardano.AddressPattern{
				ExactAddress: addrABytes,
				PaymentPart:  addrABytes[1:lcommon.AddressHashSize],
			}),
		},
		"short delegation part matches nothing": {
			pred: addressPredicate(&utxorpcCardano.AddressPattern{
				DelegationPart: []byte{1, 2, 3},
			}),
		},
		"undecodable exact address matches nothing": {
			pred: addressPredicate(&utxorpcCardano.AddressPattern{
				ExactAddress: []byte{0x01},
			}),
		},
		"all of address and short payment part": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA), shortPaymentPart,
			}},
		},
		"any of address and short payment part": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA), shortPaymentPart,
			}},
			want: []string{key(0x10, 0), key(0x10, 1), key(0x11, 0)},
		},
		"not short payment part matches every output": {
			pred: &query.UtxoPredicate{Not: []*query.UtxoPredicate{
				shortPaymentPart,
			}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"any of address and not short payment part": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				exactAddressPredicate(t, addrA),
				{Not: []*query.UtxoPredicate{shortPaymentPart}},
			}},
			want: []string{
				key(0x10, 0), key(0x10, 1), key(0x11, 0),
				key(0x12, 0), key(0x13, 0), key(0x13, 1),
			},
			fullScan: true,
		},
		"match without a chain and all of short payment part": {
			pred: &query.UtxoPredicate{
				Match: &query.AnyUtxoPattern{},
				AllOf: []*query.UtxoPredicate{shortPaymentPart},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			counting.fullScans.Store(0)
			require.Equal(t, tc.want, search(tc.pred))
			require.Equal(
				t, tc.fullScan, counting.fullScans.Load() > 0,
				"full scan of the live set",
			)
		})
	}
}

// An asset pattern without a policy id matches its name under any policy, and
// an empty one any output holding a native asset. Alone, as a lone match or
// in a composite predicate, it still bounds the read by asset rather than
// asking for every live output, and the search pages across the rejected
// ones.
func TestSearchUtxosAssetPatternWithoutPolicy(t *testing.T) {
	t.Parallel()
	counting := &fullScanCountingDB{}
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: 3,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			counting.QueryDatabase = NewLedgerQueryDatabase(ledger)
			cfg.QueryDatabase = counting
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
		pred     *query.UtxoPredicate
		want     []string
		fullScan bool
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
		"all of name alone": {
			pred: &query.UtxoPredicate{AllOf: []*query.UtxoPredicate{
				match(nameOnly("token")),
			}},
			want: []string{key(0x20, 1), key(0x21, 1)},
		},
		"any of name and policy": {
			pred: &query.UtxoPredicate{AnyOf: []*query.UtxoPredicate{
				match(nameOnly("token")), policyPredicate(0x61),
			}},
			want: []string{key(0x20, 1), key(0x21, 1)},
		},
		"empty pattern and not policy": {
			pred: &query.UtxoPredicate{
				Match: match(&utxorpcCardano.TxOutputPattern{
					Asset: &utxorpcCardano.AssetPattern{},
				}).GetMatch(),
				Not: []*query.UtxoPredicate{policyPredicate(0x60)},
			},
			want: []string{key(0x21, 1)},
		},
		"not name scans every output": {
			pred: &query.UtxoPredicate{Not: []*query.UtxoPredicate{
				match(nameOnly("token")),
			}},
			want:     []string{key(0x20, 0), key(0x21, 0)},
			fullScan: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			counting.fullScans.Store(0)
			require.Equal(t, tc.want, search(tc.pred))
			require.Equal(
				t, tc.fullScan, counting.fullScans.Load() > 0,
				"full scan of the live set",
			)
		})
	}
}
