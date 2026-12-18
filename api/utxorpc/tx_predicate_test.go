// Copyright 2025 Blink Labs Software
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
	"io"
	"log/slog"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	submit "github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	watch "github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
)

type predicateLookupLedgerStub struct {
	UtxorpcLedgerState
	utxo    *models.Utxo
	err     error
	lookups int
}

func (s *predicateLookupLedgerStub) UtxoByRefIncludingSpent(
	context.Context,
	[]byte,
	uint32,
) (*models.Utxo, error) {
	s.lookups++
	return s.utxo, s.err
}

// stubLeaf returns predMatch only when the pattern pointer equals pMatch.
func stubLeaf(pMatch *cardano.TxPattern) txPatternLeaf {
	return func(_ gledger.Transaction, p *cardano.TxPattern) predOutcome {
		if p == pMatch {
			return predMatch
		}
		return predNoMatch
	}
}

func matchSubmit(p *cardano.TxPattern) *submit.TxPredicate {
	return &submit.TxPredicate{
		Match: &submit.AnyChainTxPattern{
			Chain: &submit.AnyChainTxPattern_Cardano{Cardano: p},
		},
	}
}

func matchWatch(p *cardano.TxPattern) *watch.TxPredicate {
	return &watch.TxPredicate{
		Match: &watch.AnyChainTxPattern{
			Chain: &watch.AnyChainTxPattern_Cardano{Cardano: p},
		},
	}
}

func evalSubmit(
	tx gledger.Transaction,
	p *submit.TxPredicate,
	leaf txPatternLeaf,
) bool {
	return evalTxPredicateOutcome(
		tx,
		txPredicateFromSubmit(p),
		leaf,
	) == predMatch
}

func TestEvalTxPredicate_Match(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	leaf := stubLeaf(pA)

	require.True(t, evalSubmit(nil, matchSubmit(pA), leaf))
	require.False(t, evalSubmit(nil, matchSubmit(pB), leaf))
}

func TestEvalTxPredicate_Not(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	leaf := stubLeaf(pA)

	t.Run("single_inverts", func(t *testing.T) {
		pred := &submit.TxPredicate{Not: []*submit.TxPredicate{matchSubmit(pA)}}
		require.False(t, evalSubmit(nil, pred, leaf))

		pred2 := &submit.TxPredicate{
			Not: []*submit.TxPredicate{matchSubmit(pB)},
		}
		require.True(t, evalSubmit(nil, pred2, leaf))
	})

	t.Run("multiple_not_and_combined", func(t *testing.T) {
		// Inner matches pA: both ¬match(pA) and ¬match(pB) must hold.
		pred := &submit.TxPredicate{
			Not: []*submit.TxPredicate{
				matchSubmit(pA),
				matchSubmit(pB),
			},
		}
		require.False(t, evalSubmit(nil, pred, leaf))

		// Leaf never matches: each ¬inner is true, so the full not is true.
		leafNever := func(_ gledger.Transaction, _ *cardano.TxPattern) predOutcome {
			return predNoMatch
		}
		require.True(t, evalSubmit(nil, pred, leafNever))
	})
}

func TestEvalTxPredicate_AllOf(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	leaf := func(_ gledger.Transaction, p *cardano.TxPattern) predOutcome {
		if p == pA || p == pB {
			return predMatch
		}
		return predNoMatch
	}

	t.Run("all_must_hold", func(t *testing.T) {
		pred := &submit.TxPredicate{
			AllOf: []*submit.TxPredicate{
				matchSubmit(pA),
				matchSubmit(pB),
			},
		}
		require.True(t, evalSubmit(nil, pred, leaf))
	})

	t.Run("one_fails", func(t *testing.T) {
		pC := &cardano.TxPattern{}
		pred := &submit.TxPredicate{
			AllOf: []*submit.TxPredicate{
				matchSubmit(pA),
				matchSubmit(pC),
			},
		}
		require.False(t, evalSubmit(nil, pred, leaf))
	})

	// Definite miss must dominate unevaluable under AND so not(all_of(...))
	// can negate a definite false inner predicate.
	t.Run("definite_miss_dominates_unevaluable", func(t *testing.T) {
		pA := &cardano.TxPattern{}
		leafMiss := func(_ gledger.Transaction, _ *cardano.TxPattern) predOutcome {
			return predNoMatch
		}
		pred := &submit.TxPredicate{
			AllOf: []*submit.TxPredicate{
				{Match: &submit.AnyChainTxPattern{}},
				matchSubmit(pA),
			},
		}
		require.Equal(
			t,
			predNoMatch,
			evalTxPredicateOutcome(
				nil,
				txPredicateFromSubmit(pred),
				leafMiss,
			),
		)

		notPred := &submit.TxPredicate{
			Not: []*submit.TxPredicate{pred},
		}
		require.True(
			t,
			evalSubmit(nil, notPred, leafMiss),
			"not(all_of(unevaluable, miss)) should be true",
		)
	})
}

func TestEvalTxPredicate_AnyOf(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	pC := &cardano.TxPattern{}
	leaf := stubLeaf(pA)

	pred := &submit.TxPredicate{
		AnyOf: []*submit.TxPredicate{
			matchSubmit(pB),
			matchSubmit(pA),
			matchSubmit(pC),
		},
	}
	require.True(t, evalSubmit(nil, pred, leaf))

	predNone := &submit.TxPredicate{
		AnyOf: []*submit.TxPredicate{
			matchSubmit(pB),
			matchSubmit(pC),
		},
	}
	require.False(t, evalSubmit(nil, predNone, leaf))
}

func TestEvalTxPredicate_Nested(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	leaf := stubLeaf(pA)

	// all_of( any_of(match pB, match pA), not(match pA) )
	// any_of -> true (pA); not(match pA) -> false -> whole false
	pred := &submit.TxPredicate{
		AllOf: []*submit.TxPredicate{
			{
				AnyOf: []*submit.TxPredicate{
					matchSubmit(pB),
					matchSubmit(pA),
				},
			},
			{Not: []*submit.TxPredicate{matchSubmit(pA)}},
		},
	}
	require.False(t, evalSubmit(nil, pred, leaf))

	// all_of( not(match pB), any_of(match pB, match pA) )
	// not(pB) true, any_of true -> true
	pred2 := &submit.TxPredicate{
		AllOf: []*submit.TxPredicate{
			{Not: []*submit.TxPredicate{matchSubmit(pB)}},
			{
				AnyOf: []*submit.TxPredicate{
					matchSubmit(pB),
					matchSubmit(pA),
				},
			},
		},
	}
	require.True(t, evalSubmit(nil, pred2, leaf))
}

func TestEvalTxPredicate_WatchParity(t *testing.T) {
	t.Parallel()

	pA := &cardano.TxPattern{}
	pB := &cardano.TxPattern{}
	leaf := stubLeaf(pA)

	s := &submit.TxPredicate{
		AnyOf: []*submit.TxPredicate{
			matchSubmit(pB),
			matchSubmit(pA),
		},
	}
	w := &watch.TxPredicate{
		AnyOf: []*watch.TxPredicate{
			matchWatch(pB),
			matchWatch(pA),
		},
	}
	require.Equal(
		t,
		evalTxPredicateOutcome(nil, txPredicateFromSubmit(s), leaf),
		evalTxPredicateOutcome(nil, txPredicateFromWatch(w), leaf),
	)
}

// An empty predicate holds, as in the cardano-node and Dolos matchers: every
// absent field holds.
func TestEvalTxPredicate_EmptyNode(t *testing.T) {
	t.Parallel()

	leaf := stubLeaf(&cardano.TxPattern{})
	empty := func() *submit.TxPredicate { return &submit.TxPredicate{} }
	for name, tc := range map[string]struct {
		pred *submit.TxPredicate
		want bool
	}{
		"empty":            {pred: empty(), want: true},
		"all of empty":     {pred: &submit.TxPredicate{AllOf: []*submit.TxPredicate{empty()}}, want: true},
		"any of empty":     {pred: &submit.TxPredicate{AnyOf: []*submit.TxPredicate{empty()}}, want: true},
		"not empty":        {pred: &submit.TxPredicate{Not: []*submit.TxPredicate{empty()}}, want: false},
		"not of not empty": {pred: &submit.TxPredicate{Not: []*submit.TxPredicate{{Not: []*submit.TxPredicate{empty()}}}}, want: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, evalSubmit(nil, tc.pred, leaf))
		})
	}
}

func TestEvalTxPredicate_NilTree(t *testing.T) {
	t.Parallel()

	require.Equal(
		t,
		predNoMatch,
		evalTxPredicateOutcome(nil, nil, stubLeaf(&cardano.TxPattern{})),
	)
}

func TestTxPredicateFromSubmit_nonCardanoMatchSetsUnevaluable(t *testing.T) {
	t.Parallel()

	node := txPredicateFromSubmit(&submit.TxPredicate{
		Match: &submit.AnyChainTxPattern{},
	})
	require.NotNil(t, node)
	require.True(t, node.matchNonCardano)
	require.Nil(t, node.match)
}

// Regression: not(unsupported chain) must not match every transaction.
func TestMatchTxPredicateNode_Not_nonCardanoInner(t *testing.T) {
	t.Parallel()

	u := NewUtxorpc(UtxorpcConfig{
		Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus: event.NewEventBus(nil, nil),
	})
	pred := &submit.TxPredicate{
		Not: []*submit.TxPredicate{
			{Match: &submit.AnyChainTxPattern{}},
		},
	}
	require.False(t, u.matchTxPredicateNode(
		nil,
		txPredicateFromSubmit(pred),
		u.newTxInputSource(t.Context(), nil),
	))
}

// Regression: not(address-less Cardano pattern) must not match every tx.
func TestMatchTxPredicateNode_Not_addresslessCardanoLeaf(t *testing.T) {
	t.Parallel()

	u := NewUtxorpc(UtxorpcConfig{
		Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus: event.NewEventBus(nil, nil),
	})
	emptyAddr := &cardano.TxPattern{}
	pred := &submit.TxPredicate{
		Not: []*submit.TxPredicate{matchSubmit(emptyAddr)},
	}
	require.False(t, u.matchTxPredicateNode(
		nil,
		txPredicateFromSubmit(pred),
		u.newTxInputSource(t.Context(), nil),
	))
}

func TestEvalTxPredicate_MaxDepthExceeded(t *testing.T) {
	t.Parallel()

	pred := matchSubmit(&cardano.TxPattern{})
	for range maxTxPredicateDepth {
		pred = &submit.TxPredicate{
			Not: []*submit.TxPredicate{pred},
		}
	}
	require.Equal(
		t,
		predUnevaluable,
		evalTxPredicateOutcome(nil, txPredicateFromSubmit(pred), stubLeaf(nil)),
	)
}

func TestEvalTxPredicate_CycleBecomesUnevaluable(t *testing.T) {
	t.Parallel()

	node := &txPredicateNode{}
	node.not = []*txPredicateNode{node}
	require.Equal(
		t,
		predUnevaluable,
		evalTxPredicateOutcome(nil, node, stubLeaf(nil)),
	)
}

func TestMatchTxPredicateNode_CachesRepeatedInputLookups(t *testing.T) {
	t.Parallel()

	address := txPatternMustAddr(t, txPatternAddrA)
	output, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
		OutputAddress: address,
		OutputAmount:  1_000_000,
	})
	require.NoError(t, err)
	pattern := &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{
				ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			},
		},
	}
	predicate := &submit.TxPredicate{
		AllOf: []*submit.TxPredicate{
			matchSubmit(pattern),
			matchSubmit(pattern),
		},
	}
	tests := []struct {
		name      string
		ledger    *predicateLookupLedgerStub
		wantMatch bool
	}{
		{
			name:   "lookup_error",
			ledger: &predicateLookupLedgerStub{err: errors.New("utxo unavailable")},
		},
		{
			name:      "successful_lookup",
			ledger:    &predicateLookupLedgerStub{utxo: &models.Utxo{Cbor: output}},
			wantMatch: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			u := txPatternTestUtxorpc(t)
			u.config.LedgerState = test.ledger
			input := &txPatternTestInput{id: lcommon.Blake2b256{0x42}, idx: 3}
			tx := &txPatternTestTx{consumed: []lcommon.TransactionInput{input}}

			require.Equal(
				t,
				test.wantMatch,
				u.matchTxPredicateNode(
					tx,
					txPredicateFromSubmit(predicate),
					u.newTxInputSource(t.Context(), nil),
				),
			)
			if test.ledger.lookups != 1 {
				t.Fatalf(
					"repeated predicate leaves performed %d input lookups; want 1",
					test.ledger.lookups,
				)
			}
		})
	}
}

// spentInputLedgerStub models a ledger whose live set no longer holds the
// outputs a transaction spends, while their producers are still on chain.
type spentInputLedgerStub struct {
	UtxorpcLedgerState
	spent map[spentOutputRef][]byte
}

func (s *spentInputLedgerStub) UtxoByRefIncludingSpent(
	_ context.Context,
	txId []byte,
	outputIdx uint32,
) (*models.Utxo, error) {
	ref := spentOutputRef{id: lcommon.NewBlake2b256(txId), index: outputIdx}
	if c, ok := s.spent[ref]; ok {
		return &models.Utxo{TxId: txId, OutputIdx: outputIdx, Cbor: c}, nil
	}
	return nil, database.ErrUtxoNotFound
}

func spentInputTestOutput(
	t *testing.T,
	address lcommon.Address,
	policy lcommon.Blake2b224,
) []byte {
	t.Helper()
	assets := lcommon.NewMultiAsset(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
			policy: {cbor.NewByteString([]byte("tok")): big.NewInt(1)},
		},
	)
	out, err := cbor.Encode(&mary.MaryTransactionOutput{
		OutputAddress: address,
		OutputAmount: mary.MaryTransactionOutputValue{
			Amount: 2_000_000,
			Assets: &assets,
		},
	})
	require.NoError(t, err)
	return out
}

// Replaying history evaluates transactions whose inputs a later block has
// already spent; input-side patterns must still see those inputs.
func TestMatchesTxPattern_ResolvesAlreadySpentInputs(t *testing.T) {
	t.Parallel()

	addrA := txPatternMustAddr(t, txPatternAddrA)
	addrB := txPatternMustAddr(t, txPatternAddrB)
	var policy lcommon.Blake2b224
	copy(policy[:], "spent-input-policy-0123456789")
	input := &txPatternTestInput{id: lcommon.Blake2b256{0x51}, idx: 1}
	ledgerState := &spentInputLedgerStub{spent: map[spentOutputRef][]byte{
		{id: input.id, index: input.idx}: spentInputTestOutput(
			t,
			addrA,
			policy,
		),
	}}
	tx := &txPatternTestTx{
		inputs:   []lcommon.TransactionInput{input},
		consumed: []lcommon.TransactionInput{input},
		outs: []lcommon.TransactionOutput{
			&txPatternTestOutput{addr: addrB},
		},
	}
	tests := map[string]*cardano.TxPattern{
		"consumes": {
			Consumes: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{
					ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
				},
			},
		},
		"has_address": {
			HasAddress: &cardano.AddressPattern{
				ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			},
		},
		"moves_asset": {
			MovesAsset: &cardano.AssetPattern{PolicyId: policy.Bytes()},
		},
	}
	for name, pattern := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			u := txPatternTestUtxorpc(t)
			u.config.LedgerState = ledgerState
			require.Equal(t, predMatch, u.matchesTxPattern(tx, pattern))
		})
	}
}

// spentQueryDB is a query database holding spent outputs that the ledger
// has no producer for.
type spentQueryDB struct {
	QueryDatabase
	spent   map[spentOutputRef][]byte
	lookups int
}

func (d *spentQueryDB) UtxoByRefIncludingSpent(
	_ context.Context,
	txId []byte,
	outputIdx uint32,
) (*models.Utxo, error) {
	d.lookups++
	ref := spentOutputRef{id: lcommon.NewBlake2b256(txId), index: outputIdx}
	if c, ok := d.spent[ref]; ok {
		return &models.Utxo{TxId: txId, OutputIdx: outputIdx, Cbor: c}, nil
	}
	return nil, database.ErrUtxoNotFound
}

// A node bootstrapped from a Mithril snapshot has no ledger record of a
// transaction from before the snapshot, so a spent output it produced is
// rebuilt from nothing there. The IndexerDB, which replays history from
// genesis, still holds the output, and input-side patterns resolve it from
// there, once per input of a transaction.
func TestMatchesTxPattern_ResolvesPreSnapshotSpentInputs(t *testing.T) {
	t.Parallel()

	addrA := txPatternMustAddr(t, txPatternAddrA)
	addrB := txPatternMustAddr(t, txPatternAddrB)
	var policy lcommon.Blake2b224
	copy(policy[:], "pre-snapshot-policy-012345678")
	input := &txPatternTestInput{id: lcommon.Blake2b256{0x52}, idx: 0}
	spent := map[spentOutputRef][]byte{
		{id: input.id, index: input.idx}: spentInputTestOutput(t, addrA, policy),
	}
	tx := &txPatternTestTx{
		inputs:   []lcommon.TransactionInput{input},
		consumed: []lcommon.TransactionInput{input},
		outs: []lcommon.TransactionOutput{
			&txPatternTestOutput{addr: addrB},
		},
	}
	consumes := &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{
				ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			},
		},
	}
	tests := map[string]struct {
		pred *submit.TxPredicate
		want bool
	}{
		"consumes": {pred: matchSubmit(consumes), want: true},
		"not consumes": {
			pred: &submit.TxPredicate{
				Not: []*submit.TxPredicate{matchSubmit(consumes)},
			},
		},
		"consumes twice": {
			pred: &submit.TxPredicate{AllOf: []*submit.TxPredicate{
				matchSubmit(consumes), matchSubmit(consumes),
			}},
			want: true,
		},
		"has_address": {
			pred: matchSubmit(&cardano.TxPattern{
				HasAddress: &cardano.AddressPattern{
					ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
				},
			}),
			want: true,
		},
		"moves_asset": {
			pred: matchSubmit(&cardano.TxPattern{
				MovesAsset: &cardano.AssetPattern{PolicyId: policy.Bytes()},
			}),
			want: true,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queryDB := &spentQueryDB{spent: spent}
			u := txPatternTestUtxorpc(t)
			u.config.LedgerState = &spentInputLedgerStub{}
			u.config.QueryDatabase = queryDB
			require.Equal(
				t,
				test.want,
				u.matchTxPredicateNode(
					tx,
					txPredicateFromSubmit(test.pred),
					u.newTxInputSource(t.Context(), nil),
				),
			)
			require.Equal(t, 1, queryDB.lookups)
		})
	}
}

// The IndexerDB keeps the row of a spent output, so an input the ledger
// cannot resolve resolves from it.
func TestTxInputSourceResolvesSpentOutputsFromIndexerDB(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 20})
	history := func(status models.UtxoHistoryStatus) []models.UtxoWithHistory {
		rows, err := h.IndexerDB.UtxosWithHistory(&models.UtxoHistoryQuery{
			MatchAllAddresses: true, Status: status, Limit: 1,
		}, nil)
		require.NoError(t, err)
		return rows
	}
	live := history(models.UtxoHistoryStatusUnspent)
	require.NotEmpty(t, live)
	require.NoError(t, h.IndexerDB.MarkUtxosDeletedAtSlot(
		t.Context(), nil,
		[]types.UtxoKey{{TxId: live[0].TxId, OutputIdx: live[0].OutputIdx}},
		h.LS.Tip().Point.Slot,
	))
	spent := history(models.UtxoHistoryStatusSpent)
	require.Len(t, spent, 1)
	out, err := spent[0].Decode()
	require.NoError(t, err)
	addr, err := out.Address().Bytes()
	require.NoError(t, err)

	input := &txPatternTestInput{
		id:  lcommon.NewBlake2b256(spent[0].TxId),
		idx: spent[0].OutputIdx,
	}
	tx := &txPatternTestTx{
		inputs:   []lcommon.TransactionInput{input},
		consumed: []lcommon.TransactionInput{input},
	}
	u := txPatternTestUtxorpc(t)
	u.config.LedgerState = &spentInputLedgerStub{}
	u.config.QueryDatabase = NewIndexerQueryDatabase(h.IndexerDB, nil, nil)
	require.Equal(t, predMatch, u.matchesTxPattern(tx, &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: addr},
		},
	}))
}

// A transaction spending an output of an earlier transaction in the same
// block matches on that output even when the ledger has not applied the block.
func TestWatchTxFilter_ResolvesSameBlockParent(t *testing.T) {
	t.Parallel()

	addrA := txPatternMustAddr(t, txPatternAddrA)
	parentOut := &txPatternTestOutput{addr: addrA}
	parentHash := lcommon.Blake2b256{0x61}
	parent := &txPatternTestTx{
		hash: parentHash,
		outs: []lcommon.TransactionOutput{parentOut},
		produced: []lcommon.Utxo{{
			Id:     &txPatternTestInput{id: parentHash, idx: 0},
			Output: parentOut,
		}},
	}
	childIn := &txPatternTestInput{id: parentHash, idx: 0}
	child := &txPatternTestTx{
		hash:     lcommon.Blake2b256{0x62},
		inputs:   []lcommon.TransactionInput{childIn},
		consumed: []lcommon.TransactionInput{childIn},
	}
	u := txPatternTestUtxorpc(t)
	u.config.LedgerState = &spentInputLedgerStub{}
	pattern := &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{
				ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			},
		},
	}
	filter := u.watchTxFilterFor(
		t.Context(),
		txPredicateFromWatch(matchWatch(pattern)),
	)
	shouldSend := filter([]gledger.Transaction{parent, child})
	require.False(t, shouldSend(parent))
	require.True(t, shouldSend(child))
}

// rolledBackRangeLedger serves a rollback undo walk over blocks the ledger
// has already rolled back: the blocks still resolve by hash, but no output
// they produced resolves through the ledger.
type rolledBackRangeLedger struct {
	spentInputLedgerStub
	byHash map[string]models.Block
	txs    map[string][]gledger.Transaction
}

func (l *rolledBackRangeLedger) SecurityParam() int { return 10 }

func (l *rolledBackRangeLedger) SlotToTime(uint64) (time.Time, error) {
	return time.Unix(1, 0), nil
}

func (l *rolledBackRangeLedger) BlockByHashIncludingRolledBack(
	_ context.Context,
	hash []byte,
) (models.Block, error) {
	blk, ok := l.byHash[string(hash)]
	if !ok {
		return models.Block{}, models.ErrBlockNotFound
	}
	return blk, nil
}

func (l *rolledBackRangeLedger) BlockTransactions(
	_ context.Context,
	block models.Block,
) ([]gledger.Transaction, error) {
	return l.txs[string(block.Hash)], nil
}

// Undoing two blocks, where a transaction in the newer one spends an output
// of a transaction in the older one, must undo the spender: it matched a
// consumes predicate on apply, and the rolled-back ledger no longer holds
// the parent output.
func TestWatchTxRollbackUndo_ResolvesParentInEarlierUndoneBlock(
	t *testing.T,
) {
	t.Parallel()

	addrA := txPatternMustAddr(t, txPatternAddrA)
	parentOut := &txPatternTestOutput{addr: addrA}
	parentHash := lcommon.Blake2b256{0x71}
	parent := &txPatternTestTx{
		hash: parentHash,
		outs: []lcommon.TransactionOutput{parentOut},
		produced: []lcommon.Utxo{{
			Id:     &txPatternTestInput{id: parentHash, idx: 0},
			Output: parentOut,
		}},
	}
	childIn := &txPatternTestInput{id: parentHash, idx: 0}
	child := &txPatternTestTx{
		hash:     lcommon.Blake2b256{0x72},
		inputs:   []lcommon.TransactionInput{childIn},
		consumed: []lcommon.TransactionInput{childIn},
	}
	rollbackPoint := models.Block{Slot: 10, Hash: bytes.Repeat([]byte{0x10}, 32)}
	blockA := models.Block{
		Slot: 20, Number: 2, Hash: bytes.Repeat([]byte{0x20}, 32),
		PrevHash: rollbackPoint.Hash,
	}
	blockB := models.Block{
		Slot: 30, Number: 3, Hash: bytes.Repeat([]byte{0x30}, 32),
		PrevHash: blockA.Hash,
	}
	ls := &rolledBackRangeLedger{
		byHash: map[string]models.Block{
			string(rollbackPoint.Hash): rollbackPoint,
			string(blockA.Hash):        blockA,
			string(blockB.Hash):        blockB,
		},
		txs: map[string][]gledger.Transaction{
			string(blockA.Hash): {parent},
			string(blockB.Hash): {child},
		},
	}
	u := txPatternTestUtxorpc(t)
	u.config.LedgerState = ls
	s := &watchServiceServer{utxorpc: u}
	pattern := &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{
				ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			},
		},
	}

	msgs, err := s.watchTxFetchRollbackUndoFromBlocks(
		t.Context(),
		blockB.Hash,
		ocommon.NewPoint(rollbackPoint.Slot, rollbackPoint.Hash),
		txPredicateFromWatch(matchWatch(pattern)),
	)

	require.NoError(t, err)
	require.Len(t, msgs, 1)
	undo := msgs[0].GetUndo()
	require.NotNil(t, undo)
	// The stub transactions carry no hash on the wire; the child is the only
	// transaction of block B.
	require.Equal(
		t,
		blockB.Hash,
		undo.GetBlock().GetCardano().GetHeader().GetHash(),
	)
}
