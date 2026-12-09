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
	"context"
	"encoding/binary"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leiosAuditAnnouncingBlockCbor builds the wire CBOR of a Dijkstra ranking
// block that announces an endorser block. The announcement lives in the Leios
// header extension, and DijkstraBlockHeader.MarshalCBOR only reproduces an
// extension it decoded, so the header body array has to be assembled by hand:
// the ten Babbage fields followed by leios_certified and leios_announcement.
func leiosAuditAnnouncingBlockCbor(
	t *testing.T,
	slot uint64,
	prevHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
	ebSize uint64,
) []byte {
	t.Helper()
	headerBody := babbage.BabbageBlockHeaderBody{
		BlockNumber: 3,
		Slot:        slot,
		PrevHash:    prevHash,
		VrfKey:      make([]byte, 32),
		VrfResult: lcommon.VrfResult{
			Output: make([]byte, 64),
			Proof:  make([]byte, 80),
		},
		OpCert: babbage.BabbageOpCert{
			HotVkey:   make([]byte, 32),
			Signature: make([]byte, 64),
		},
		ProtoVersion: babbage.BabbageProtoVersion{Major: 12},
	}
	babbageBodyCbor, err := cbor.Encode(&headerBody)
	require.NoError(t, err)
	var bodyElems []cbor.RawMessage
	_, err = cbor.Decode(babbageBodyCbor, &bodyElems)
	require.NoError(t, err)
	certified, err := cbor.Encode(false)
	require.NoError(t, err)
	announcement, err := cbor.Encode([]any{ebHash.Bytes(), ebSize})
	require.NoError(t, err)
	bodyElems = append(
		bodyElems,
		cbor.RawMessage(certified),
		cbor.RawMessage(announcement),
	)
	extendedBody, err := cbor.Encode(bodyElems)
	require.NoError(t, err)
	headerCbor, err := cbor.Encode([]any{
		cbor.RawMessage(extendedBody),
		make([]byte, 448),
	})
	require.NoError(t, err)
	emptyBody, err := cbor.Encode(dijkstra.DijkstraBlockBody{})
	require.NoError(t, err)
	blockCbor, err := cbor.Encode([]any{
		cbor.RawMessage(headerCbor),
		cbor.RawMessage(emptyBody),
	})
	require.NoError(t, err)
	return blockCbor
}

// leiosAuditCertifyingBlock builds the 71-byte-body shape the Musashi
// prototype produces: a ranking block whose header certifies the endorser
// block its parent announced and whose own body carries no transactions.
func leiosAuditCertifyingBlock(
	t *testing.T,
	slot uint64,
	prevHash lcommon.Blake2b256,
) *dijkstra.DijkstraBlock {
	t.Helper()
	certified, err := cbor.Encode(true)
	require.NoError(t, err)
	return &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: 4,
					Slot:        slot,
					PrevHash:    prevHash,
				},
			},
			LeiosHeaderExtension: []cbor.RawMessage{certified, {0xf6}},
		},
	}
}

// leiosAuditFixture wires the fleet's cert-driven Leios shape onto the shared
// rollback fixture: an announcing ranking block on the chain, a certifying
// ranking block with an empty body, and an endorser-block provider holding the
// certified closure.
type leiosAuditFixture struct {
	*chainsyncRollbackFixture
	certRB        *dijkstra.DijkstraBlock
	certPoint     ocommon.Point
	announceHash  lcommon.Blake2b256
	ebHash        lcommon.Blake2b256
	ebTx          lcommon.Transaction
	ebRepeatTx    lcommon.Transaction
	providerOK    *bool
	providerCalls *int
	logs          *strings.Builder
	// announceRaw is the ranking block whose announcement the certifying
	// block certifies, as it would be stored. Tests that exercise a parent
	// the block store cannot resolve yet add it partway through.
	announceRaw chain.RawBlock
}

func (f *leiosAuditFixture) addAnnouncingBlock(t *testing.T) {
	t.Helper()
	require.NoError(t, f.ls.chain.AddRawBlocks(
		context.Background(),
		[]chain.RawBlock{f.announceRaw},
	))
}

func newLeiosAuditFixture(t *testing.T) *leiosAuditFixture {
	t.Helper()
	return newLeiosAuditFixtureOpts(t, true)
}

// newLeiosAuditFixtureOpts optionally withholds the announcing ranking block
// from the block store, which is how a test reproduces a certifying block whose
// parent the audit cannot resolve at the moment it first tries.
func newLeiosAuditFixtureOpts(
	t *testing.T,
	insertAnnouncingBlock bool,
) *leiosAuditFixture {
	t.Helper()
	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	logs := &strings.Builder{}
	// Debug level: the inconclusive verdict is deliberately quiet.
	ls.config.Logger = slog.New(slog.NewJSONHandler(
		logs,
		&slog.HandlerOptions{Level: slog.LevelDebug},
	))

	ebHash := lcommon.NewBlake2b256(testHashBytes("leios-audit-eb"))
	const announceSlot = 30
	announceCbor := leiosAuditAnnouncingBlockCbor(
		t,
		announceSlot,
		lcommon.NewBlake2b256(fixture.currentTip.Point.Hash),
		ebHash,
		4096,
	)
	var announcing dijkstra.DijkstraBlock
	_, err := cbor.Decode(announceCbor, &announcing)
	require.NoError(t, err)
	// The announcement must survive the round trip, otherwise the fixture
	// would prove nothing about the certified closure.
	gotHash, _, ok := announcing.BlockHeader.LeiosAnnouncement()
	require.True(t, ok, "fixture parent must announce an endorser block")
	require.Equal(t, ebHash, gotHash)

	announceRaw := chain.RawBlock{
		Slot:        announceSlot,
		Hash:        announcing.Hash().Bytes(),
		BlockNumber: 3,
		Type:        dijkstra.BlockTypeDijkstra,
		PrevHash:    fixture.currentTip.Point.Hash,
		Cbor:        announceCbor,
	}
	if insertAnnouncingBlock {
		require.NoError(
			t,
			ls.chain.AddRawBlocks(
				context.Background(),
				[]chain.RawBlock{announceRaw},
			),
		)
	}

	certRB := leiosAuditCertifyingBlock(t, 40, announcing.Hash())
	require.Empty(
		t,
		certRB.Transactions(),
		"a certifying ranking block carries no transactions of its own",
	)

	// Two transactions, so a cap test can offer the window one id it already
	// holds alongside one it does not.
	rawTx, _, ebTx := leiosApplyTestTx(t, 0x5A)
	rawRepeatTx, _, ebRepeatTx := leiosApplyTestTx(t, 0x5B)
	providerOK := true
	providerCalls := 0
	ls.config.EndorserBlockProvider = func(
		hash []byte,
		slot uint64,
	) ([]cbor.RawMessage, bool) {
		providerCalls++
		if !providerOK {
			return nil, false
		}
		if string(hash) != string(ebHash.Bytes()) || slot != announceSlot {
			return nil, false
		}
		return []cbor.RawMessage{rawTx, rawRepeatTx}, true
	}

	attachTestLiveSet(t, ls)
	return &leiosAuditFixture{
		chainsyncRollbackFixture: fixture,
		certRB:                   certRB,
		certPoint: ocommon.NewPoint(
			certRB.SlotNumber(),
			certRB.Hash().Bytes(),
		),
		announceHash:  announcing.Hash(),
		ebHash:        ebHash,
		ebTx:          ebTx,
		ebRepeatTx:    ebRepeatTx,
		providerOK:    &providerOK,
		providerCalls: &providerCalls,
		logs:          logs,
		announceRaw:   announceRaw,
	}
}

// spenderBlockFor builds an ordinary ranking block that spends the first
// output of the endorser-block transaction.
func (f *leiosAuditFixture) spenderBlock(t *testing.T) BlockfetchEvent {
	t.Helper()
	return f.spenderBlockAt(t, 50, "leios-audit-spender")
}

func (f *leiosAuditFixture) spenderBlockAt(
	t *testing.T,
	slot uint64,
	seed string,
) BlockfetchEvent {
	t.Helper()
	body := &spliceAuditBlock{
		slot: slot,
		hash: lcommon.NewBlake2b256(testHashBytes(seed)),
		prevHash: lcommon.NewBlake2b256(
			testHashBytes(seed + "-parent"),
		),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes(seed+"-tx"),
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 0),
				},
			),
		},
	}
	return BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        body,
		Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
	}
}

// TestContinuationAuditAcceptsEndorserBlockProducer is the regression for the
// false positive this package reported on every Leios cert-driven fork window.
//
// The transactions a certifying ranking block certifies are not in its body:
// they live in the endorser block it certifies, which
// LedgerState.applyEndorserBlock applies at ledger-apply time, long after
// blockfetch time when the audit runs. Building the in-window producer set
// from e.Block.Transactions() alone therefore never records an endorser-block
// transaction, and the ledger fallbacks miss too because the endorser block
// has not been applied yet. Every later ranking
// block spending an endorser-resident output was reported as having no
// producer on the local applied chain, on a node whose UTxO set was correct.
func TestContinuationAuditAcceptsEndorserBlockProducer(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
		"an endorser-block-resident producer certified in this window must not be reported",
	)
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	assert.Equal(t, 2, window.blocksSeen)
	// The input must resolve because the producer was recorded, not because
	// the window gave up: an audit that silently declares itself inconclusive
	// is also silent about a real splice.
	assert.False(
		t,
		window.endorserProducersIncomplete(),
		"the certified endorser block was cached, so the producer set is complete",
	)
	assert.Contains(
		t,
		window.producedTxs,
		string(f.ebTx.Hash().Bytes()),
		"the certified endorser block's transaction must be an in-window producer",
	)
}

// TestContinuationAuditTreatsPendingEndorserBlockAsInconclusive covers the
// other half: when the certified endorser block has not been fetched yet the
// audit cannot know the producer set, so it must say so at Debug rather than
// assert ledger corruption at Error.
func TestContinuationAuditTreatsPendingEndorserBlockAsInconclusive(
	t *testing.T,
) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	*f.providerOK = false
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
		"an unresolvable producer set must not be reported as a missing producer",
	)
	record := findLogRecord(
		t,
		f.logs.String(),
		"cross-fork continuation audit inconclusive: certified endorser block not fetched yet",
	)
	assert.Equal(t, float64(50), record["block_slot"])
}

// TestContinuationAuditStillReportsMissingProducerOnLeios guards against the
// fix muting the diagnostic it was written for: with the certified closure
// resolved, an input whose producer is in neither the ranking block bodies,
// the endorser block, nor the ledger is still reported at Error.
func TestContinuationAuditStillReportsMissingProducerOnLeios(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)

	missing := mustSpliceAuditInput(
		t,
		testHashBytes("leios-absent-producer"),
		0,
	)
	body := &spliceAuditBlock{
		slot: 50,
		hash: lcommon.NewBlake2b256(testHashBytes("leios-audit-splice")),
		prevHash: lcommon.NewBlake2b256(
			testHashBytes("leios-audit-splice-parent"),
		),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes("leios-audit-splice-tx"),
				[]lcommon.TransactionInput{missing},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        body,
		Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
	}, true)

	report := findLogRecord(
		t,
		f.logs.String(),
		"continuation block spends an input with no producer on the local applied chain",
	)
	assert.Equal(t, missing.String(), report["input"])
}

// TestEndorserBlockTxIdsMatchDecodedTransactionHashes pins the audit's cheap
// producer-id derivation to the one the apply path produces. The audit hashes
// the transaction body straight out of the envelope instead of decoding every
// endorser transaction, which is only correct while a transaction id is
// blake2b-256 over its body CBOR. If that ever diverges, the audit would stop
// recognising endorser producers and the false positive would return, so the
// two derivations are compared directly.
func TestEndorserBlockTxIdsMatchDecodedTransactionHashes(t *testing.T) {
	t.Parallel()

	rawTxs := make([]cbor.RawMessage, 0, 3)
	want := make([][]byte, 0, 3)
	for _, seed := range []byte{0x01, 0x02, 0x03} {
		raw, _, tx := leiosApplyTestTx(t, seed)
		rawTxs = append(rawTxs, raw)
		want = append(want, tx.Hash().Bytes())
	}
	got, err := endorserBlockTxIds(rawTxs)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// TestContinuationAuditOutcomesAreCounted covers the observability the
// diagnostic was missing: each audited input lands in exactly one labelled
// bucket, so "this node is not being audited" (inconclusive) is distinguishable
// from "this node is clean" and from "this node is spending unknown inputs".
func TestContinuationAuditOutcomesAreCounted(t *testing.T) {
	t.Parallel()

	outcome := func(ls *LedgerState, result string) float64 {
		t.Helper()
		return promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(result),
		)
	}

	t.Run("clean", func(t *testing.T) {
		f := newLeiosAuditFixture(t)
		ls := f.ls
		ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
		ls.auditContinuationBlock(BlockfetchEvent{
			ConnectionId: f.connId,
			Block:        f.certRB,
			Point:        f.certPoint,
		}, true)
		ls.auditContinuationBlock(f.spenderBlock(t), true)
		assert.Equal(t, float64(1), outcome(ls, "clean"))
		assert.Equal(t, float64(0), outcome(ls, "missing_producer"))
		assert.Equal(t, float64(0), outcome(ls, "inconclusive_eb_pending"))
	})

	t.Run("inconclusive", func(t *testing.T) {
		f := newLeiosAuditFixture(t)
		ls := f.ls
		*f.providerOK = false
		ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
		ls.auditContinuationBlock(BlockfetchEvent{
			ConnectionId: f.connId,
			Block:        f.certRB,
			Point:        f.certPoint,
		}, true)
		ls.auditContinuationBlock(f.spenderBlock(t), true)
		assert.Equal(
			t,
			float64(1),
			outcome(ls, "inconclusive_eb_pending"),
		)
		assert.Equal(t, float64(0), outcome(ls, "missing_producer"))
		assert.Equal(
			t,
			float64(0),
			promtestutil.ToFloat64(ls.metrics.continuationInputUnresolved),
		)
	})

	t.Run("missing_producer", func(t *testing.T) {
		f := newLeiosAuditFixture(t)
		ls := f.ls
		ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
		missing := mustSpliceAuditInput(
			t,
			testHashBytes("counted-absent-producer"),
			0,
		)
		body := &spliceAuditBlock{
			slot: 50,
			hash: lcommon.NewBlake2b256(testHashBytes("counted-splice")),
			txs: []lcommon.Transaction{
				mustSpliceAuditTx(
					t,
					testHashBytes("counted-splice-tx"),
					[]lcommon.TransactionInput{missing},
				),
			},
		}
		ls.auditContinuationBlock(BlockfetchEvent{
			ConnectionId: f.connId,
			Block:        body,
			Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
		}, true)
		assert.Equal(t, float64(1), outcome(ls, "missing_producer"))
		assert.Equal(
			t,
			float64(1),
			promtestutil.ToFloat64(ls.metrics.continuationInputUnresolved),
		)
	})
}

// continuationAuditFillProducers seeds the window's producer set with n
// synthetic ids, so a cap test does not have to audit a quarter of a million
// real transactions to reach the boundary.
func continuationAuditFillProducers(
	window *continuationAuditWindow,
	n int,
) {
	filler := make([]byte, 8)
	for i := range n {
		binary.BigEndian.PutUint64(filler, uint64(i))
		window.producedTxs[string(filler)] = 0
	}
}

// TestContinuationAuditCapDisarmIsExplicit covers the other half of the cap
// review: including endorser-block transactions in the producer set makes a
// busy Leios window reach continuationAuditMaxProducedTxs, so the disarm must
// be visible — a Warn line and a counted outcome — instead of the audit going
// quiet with no way to tell it apart from a clean node.
//
// The window is seeded one short of the cap so the spending body's own
// transaction fits and its input probe reaches the endorser-block drain; the
// endorser transaction is then the id that runs the set into the cap, which is
// the path a real Leios window disarms on.
func TestContinuationAuditCapDisarmIsExplicit(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	continuationAuditFillProducers(
		window,
		continuationAuditMaxProducedTxs-1,
	)

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.Equal(t, 0, window.remaining, "the window must disarm at the cap")
	record := findLogRecord(
		t,
		f.logs.String(),
		"disarming cross-fork continuation audit: producer set at capacity",
	)
	assert.Equal(t, "WARN", record["level"])
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(
				"disarmed_cap",
			),
		),
	)
}

// TestContinuationAuditCapCountsOnlyNewProducers is the regression for the
// cap check: it compared the producer set's size plus every id the block
// offered, so an id the set already held was charged against the cap a second
// time and a window whose producer set never grew could disarm itself.
//
// That is not hypothetical on the Leios path. The same transaction can appear
// in more than one endorser block — applyEndorserBlock carries
// deduplicateEndorserBlockTransactionIndexes for exactly that — and an endorser
// block is content-addressed, so the same closure can be referenced from more
// than one ranking block inside a window. The cap bounds the size of the set,
// so only ids the set does not already hold may count toward it.
//
// Same seeding as the disarm test above, one id short of the cap, except that
// the endorser block's transaction is already recorded. The drain therefore
// offers a repeat, the set cannot grow, and the window must stay armed.
func TestContinuationAuditCapCountsOnlyNewProducers(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	// One of the endorser block's two transactions is already a producer.
	// Seeded two short of the cap, the window has room for exactly the two
	// ids it is about to be offered that it does not already hold: the
	// spending body's own transaction and the endorser block's other one.
	window.producedTxs[string(f.ebRepeatTx.Hash().Bytes())] = 0
	continuationAuditFillProducers(
		window,
		continuationAuditMaxProducedTxs-3,
	)
	require.Len(t, window.producedTxs, continuationAuditMaxProducedTxs-2)

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.Positive(
		t,
		window.remaining,
		"a repeated endorser transaction must not disarm the window",
	)
	assert.Equal(t, 2, window.blocksSeen)
	assert.Len(
		t,
		window.producedTxs,
		continuationAuditMaxProducedTxs,
		"only the two ids the set did not already hold may have been added",
	)
	assert.Contains(t, window.producedTxs, string(f.ebTx.Hash().Bytes()))
	require.Positive(
		t,
		window.endorserResolutions,
		"the endorser block must actually have been drained, or this test proves nothing",
	)
	assert.NotContains(
		t,
		f.logs.String(),
		"disarming cross-fork continuation audit",
	)
	assert.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(
				"disarmed_cap",
			),
		),
	)
}

// TestContinuationAuditResolvesEachEndorserBlockOnce is the cost regression for
// the audit resolving a block's endorser block for every
// referencing ranking block, inside auditContinuationBlock while
// chainsyncBlockfetchMutex is held.
//
// A certified endorser block is content-addressed and can be certified from
// more than one ranking block in a window; resolving it costs a parent-block
// read plus a hash of every one of its transactions. Three certifying blocks
// over the same closure must cost exactly one resolution, not three.
func TestContinuationAuditResolvesEachEndorserBlockOnce(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	for _, slot := range []uint64{40, 41, 42} {
		certRB := leiosAuditCertifyingBlock(t, slot, f.announceHash)
		ls.auditContinuationBlock(BlockfetchEvent{
			ConnectionId: f.connId,
			Block:        certRB,
			Point: ocommon.NewPoint(
				certRB.SlotNumber(),
				certRB.Hash().Bytes(),
			),
		}, true)
	}
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	require.Len(
		t,
		window.pendingEndorserRefs,
		1,
		"three blocks certifying the same closure must queue one reference",
	)

	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.Equal(
		t,
		1,
		window.endorserResolutions,
		"the shared endorser block must be resolved exactly once per window",
	)
	assert.Equal(t, 1, *f.providerCalls)
	assert.Contains(t, window.producedTxs, string(f.ebTx.Hash().Bytes()))
	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
	)
}

// TestContinuationAuditSkipsEndorserResolutionWithoutEndorserSpends is the
// other half of that finding: the resolution ran even when nothing in the
// window spent an endorser-resident output, so a node in a dense endorser-block
// backlog — exactly when the audit is armed — paid for it on every body for no
// diagnostic value.
//
// Here the spending body's producer is an ordinary in-window ranking-block
// transaction, so the audit must never touch the queued endorser block.
func TestContinuationAuditSkipsEndorserResolutionWithoutEndorserSpends(
	t *testing.T,
) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)

	producerTxId := testHashBytes("ordinary-in-window-producer")
	producerBlock := &spliceAuditBlock{
		slot: 45,
		hash: lcommon.NewBlake2b256(testHashBytes("ordinary-producer-block")),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				producerTxId,
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(t, producerTxId, 9),
				},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        producerBlock,
		Point: ocommon.NewPoint(
			producerBlock.slot,
			producerBlock.hash.Bytes(),
		),
	}, true)

	spender := &spliceAuditBlock{
		slot: 50,
		hash: lcommon.NewBlake2b256(testHashBytes("ordinary-spender-block")),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes("ordinary-spender-tx"),
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(t, producerTxId, 0),
				},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        spender,
		Point:        ocommon.NewPoint(spender.slot, spender.hash.Bytes()),
	}, true)

	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	assert.Equal(
		t,
		0,
		window.endorserResolutions,
		"a window that spends nothing endorser-resident must not resolve any endorser block",
	)
	assert.Equal(t, 0, *f.providerCalls)
	assert.Len(
		t,
		window.pendingEndorserRefs,
		1,
		"the reference must stay queued, classified but unresolved",
	)
	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
	)
}

// queueContinuationAuditTestRefs queues n synthetic deferred certified
// references whose parents are absent from the block store, so each one costs a
// resolution attempt that resolves to "not stored yet".
func queueContinuationAuditTestRefs(
	window *continuationAuditWindow,
	seed string,
	n int,
) {
	for i := range n {
		ref := continuationAuditEndorserRef{
			certParentHash: testHashBytes(seed + strconv.Itoa(i)),
			blockSlot:      uint64(60 + i),
		}
		window.pendingEndorserRefs = append(window.pendingEndorserRefs, ref)
		window.pendingEndorserSeen[ref.key()] = struct{}{}
	}
}

// TestContinuationAuditEndorserResolutionIsBudgeted pins the per-block bound on
// endorser-block resolution, the analogue of continuationAuditMaxInputsPerBlock
// for the endorser path: one audited body may not resolve an unbounded number
// of endorser blocks under the blockfetch mutex. The overflow stays queued for
// a later body, the window reports inconclusive rather than missing while it is
// short, and the stop is counted.
func TestContinuationAuditEndorserResolutionIsBudgeted(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)

	// Queue three more distinct certified closures than a single body may
	// resolve. Their parents are absent from the chain, so each resolution
	// attempt is spent and accounted without needing a provider entry. The
	// overflow is deliberately longer than one: with a single leftover the
	// requeue-the-remainder path cannot show whether it requeues the tail
	// once or once per remaining reference.
	queued := continuationAuditMaxEndorserBlocksPerBlock + 3
	queueContinuationAuditTestRefs(window, "budget-parent-", queued)

	ls.auditContinuationBlock(f.spenderBlock(t), true)

	assert.Equal(
		t,
		continuationAuditMaxEndorserBlocksPerBlock,
		window.endorserResolutions,
		"one body must not resolve more endorser blocks than its budget",
	)
	assert.Len(
		t,
		window.pendingEndorserRefs,
		queued,
		"nothing may be lost and nothing may be duplicated: the overflow "+
			"is requeued once, and the probed references are requeued "+
			"because their parents are not resolvable yet",
	)
	assert.True(t, window.endorserProducersIncomplete())
	assert.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(
				"ref_unresolvable",
			),
		),
		"a parent that is merely absent is retryable, not unresolvable",
	)
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(
				"skipped_budget",
			),
		),
	)
	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
	)
}

// TestContinuationAuditRetriesUnresolvedCertifyingParent is the regression for
// a transient parent lookup failure being permanent.
//
// A certifying ranking block names its certified closure only through its
// parent's announcement, so resolving it needs the parent out of the block
// store. When that lookup missed, the reference was dropped for the rest of the
// window: no later body retried it, so the window stayed inconclusive forever
// and could neither recognise the endorser-resident producer nor diagnose a
// genuine missing one. A miss is a transient state, not a verdict — the parent
// arrives — so the reference must be requeued and retried.
func TestContinuationAuditRetriesUnresolvedCertifyingParent(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixtureOpts(t, false)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	// First attempt: the parent is not in the block store, so the closure
	// cannot be named yet.
	ls.auditContinuationBlock(
		f.spenderBlockAt(t, 50, "retry-spender-before"),
		true,
	)
	require.Equal(t, 0, *f.providerCalls)
	require.True(
		t,
		window.endorserProducersIncomplete(),
		"an unresolvable parent leaves the producer set knowingly short",
	)
	require.Len(
		t,
		window.pendingEndorserRefs,
		1,
		"the reference must stay queued for a later attempt",
	)
	require.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
	)

	// A second certifying block over the same parent must not queue the
	// reference a second time: the drain took the dedupe entry when it tried,
	// and requeueing has to put it back.
	dupCertRB := leiosAuditCertifyingBlock(t, 41, f.announceHash)
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        dupCertRB,
		Point: ocommon.NewPoint(
			dupCertRB.SlotNumber(),
			dupCertRB.Hash().Bytes(),
		),
	}, true)
	require.Len(
		t,
		window.pendingEndorserRefs,
		1,
		"a requeued reference must still suppress its duplicates",
	)

	// The parent lands. The next audited body must retry and resolve.
	f.addAnnouncingBlock(t)
	ls.auditContinuationBlock(
		f.spenderBlockAt(t, 51, "retry-spender-after"),
		true,
	)

	assert.Equal(t, 1, *f.providerCalls)
	assert.Contains(
		t,
		window.producedTxs,
		string(f.ebTx.Hash().Bytes()),
		"the retried closure's transaction must become an in-window producer",
	)
	assert.False(
		t,
		window.endorserProducersIncomplete(),
		"with every reference resolved the producer set is complete again",
	)
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues("clean"),
		),
	)
	assert.NotContains(
		t,
		f.logs.String(),
		"no producer on the local applied chain",
	)
}

// TestContinuationAuditRetriesParentAtMostOncePerBlock bounds the retry: a
// reference that cannot be resolved must not be re-probed for every unresolved
// input of the same body, only once per audited body, so a permanently absent
// parent costs one index miss per block rather than one per input.
func TestContinuationAuditRetriesParentAtMostOncePerBlock(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixtureOpts(t, false)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)

	// A body with three unresolvable inputs: three drains, one lookup.
	body := &spliceAuditBlock{
		slot: 50,
		hash: lcommon.NewBlake2b256(testHashBytes("retry-multi-input")),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes("retry-multi-input-tx"),
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 0),
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 1),
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 2),
				},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        body,
		Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
	}, true)

	assert.Equal(
		t,
		1,
		window.endorserResolutions,
		"one body must probe an unresolvable parent once, not once per input",
	)
	assert.Len(t, window.pendingEndorserRefs, 1)
}

// TestContinuationAuditDedupesConvergingEndorserRefs is the regression for
// requeueing bypassing the dedupe.
//
// Two certifying ranking blocks with *different* parents can certify the same
// endorser block: the reference is (announced hash, announcing slot), so two
// blocks at one slot on either side of a fork — which is exactly the state a
// window is armed in — announce the same occurrence. Those two references are
// distinct while they are still deferred parent hashes, and converge only once
// resolved. Requeueing appended without checking, so a still-unfetched endorser
// block ended up queued twice and was probed twice on every later body, burning
// budget that other references needed.
func TestContinuationAuditDedupesConvergingEndorserRefs(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls

	// A second announcing block, at the same slot and over the same endorser
	// block as the fixture's, but a distinct block.
	siblingCbor := leiosAuditAnnouncingBlockCbor(
		t,
		30,
		lcommon.NewBlake2b256(testHashBytes("converging-sibling-parent")),
		f.ebHash,
		4096,
	)
	var sibling dijkstra.DijkstraBlock
	_, err := cbor.Decode(siblingCbor, &sibling)
	require.NoError(t, err)
	require.NotEqual(t, f.announceHash, sibling.Hash())
	require.NoError(t, ls.db.BlockCreate(models.Block{
		Hash:     sibling.Hash().Bytes(),
		PrevHash: testHashBytes("converging-sibling-parent"),
		Cbor:     siblingCbor,
		Slot:     30,
		Number:   3,
		Type:     dijkstra.BlockTypeDijkstra,
	}, nil))

	*f.providerOK = false
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)

	for i, parent := range []lcommon.Blake2b256{
		f.announceHash,
		sibling.Hash(),
	} {
		certRB := leiosAuditCertifyingBlock(t, uint64(40+i), parent)
		ls.auditContinuationBlock(BlockfetchEvent{
			ConnectionId: f.connId,
			Block:        certRB,
			Point: ocommon.NewPoint(
				certRB.SlotNumber(),
				certRB.Hash().Bytes(),
			),
		}, true)
	}
	require.Len(
		t,
		window.pendingEndorserRefs,
		2,
		"two distinct parents must queue two deferred references",
	)

	// Resolving both converges them on one occurrence. The endorser block is
	// still unfetched, so both are requeued -- as one reference, not two.
	ls.auditContinuationBlock(
		f.spenderBlockAt(t, 50, "converging-spender-one"),
		true,
	)
	assert.Equal(t, 2, window.endorserResolutions)
	require.Len(
		t,
		window.pendingEndorserRefs,
		1,
		"references that converge on one endorser block must queue once",
	)

	// And the next body probes that occurrence once, not once per reference.
	before := *f.providerCalls
	ls.auditContinuationBlock(
		f.spenderBlockAt(t, 51, "converging-spender-two"),
		true,
	)
	assert.Equal(
		t,
		1,
		*f.providerCalls-before,
		"one queued occurrence must cost one provider probe per body",
	)
}

// TestContinuationAuditBudgetStopIsCountedOncePerBody is the regression for
// `skipped_budget` counting per unresolved input rather than per audited body,
// which is what its Help string promises.
//
// The budget is a per-body allowance shared by every drain that body triggers,
// one per unresolved input. The exhaustion sentinel was reset at the end of
// each drain, so the next input's drain re-entered the budget-limited branch
// and counted again — a body with thirty unresolvable inputs reported thirty
// budget stops for one exhausted budget.
func TestContinuationAuditBudgetStopIsCountedOncePerBody(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	queueContinuationAuditTestRefs(
		window,
		"once-per-body-parent-",
		continuationAuditMaxEndorserBlocksPerBlock+3,
	)

	// One body, four unresolvable inputs: four drains against one budget.
	body := &spliceAuditBlock{
		slot: 50,
		hash: lcommon.NewBlake2b256(testHashBytes("once-per-body-spender")),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes("once-per-body-spender-tx"),
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 0),
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 1),
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 2),
					mustSpliceAuditInput(t, f.ebTx.Hash().Bytes(), 3),
				},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        body,
		Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
	}, true)

	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			ls.metrics.continuationAuditOutcomes.WithLabelValues(
				"skipped_budget",
			),
		),
		"one body with one exhausted budget is one budget stop",
	)
	assert.Equal(
		t,
		continuationAuditMaxEndorserBlocksPerBlock,
		window.endorserResolutions,
		"the budget must not be replenished between inputs of one body",
	)
}

// TestContinuationAuditReusesAnAlreadyMergedEndorserBlock pins the second half
// of the once-per-window cost bound. The queue dedupe only covers references
// still waiting: the drain takes a reference's dedupe entry with it, so a
// ranking block that certifies a closure already merged is queued again — and
// on a Leios fork window, where a closure is certified by many ranking blocks
// arriving over the length of the window, that is the ordinary case rather
// than an edge one.
//
// Only the memo of merged (hash, slot) occurrences keeps that requeue from
// costing a second provider lookup and a second hashing pass over every
// transaction of a thousand-transaction endorser block, once per later audited
// body, all under chainsyncBlockfetchMutex. Deduplicating on insert alone
// cannot do it, because there is nothing left to deduplicate against.
func TestContinuationAuditReusesAnAlreadyMergedEndorserBlock(t *testing.T) {
	t.Parallel()

	f := newLeiosAuditFixture(t)
	ls := f.ls
	ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "test rollback")

	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        f.certRB,
		Point:        f.certPoint,
	}, true)
	// An endorser-resident spend drains the queued reference and merges the
	// closure: one parent read, one provider lookup, one hashing pass.
	ls.auditContinuationBlock(f.spenderBlock(t), true)
	window := ls.continuationAudit.Load()
	require.NotNil(t, window)
	require.Equal(t, 1, *f.providerCalls)
	require.Equal(t, 1, window.endorserResolutions)
	require.Empty(t, window.pendingEndorserRefs)

	// A later ranking block certifying the same closure. Its reference is
	// queued again — the entry that would have deduplicated it went with the
	// drain.
	later := leiosAuditCertifyingBlock(t, 43, f.announceHash)
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        later,
		Point: ocommon.NewPoint(
			later.SlotNumber(),
			later.Hash().Bytes(),
		),
	}, true)
	require.Len(t, window.pendingEndorserRefs, 1)

	// A body whose input nothing can explain forces a second drain, which is
	// where an unmemoized occurrence would be fetched and hashed again.
	body := &spliceAuditBlock{
		slot: 60,
		hash: lcommon.NewBlake2b256(testHashBytes("remerge-spender")),
		prevHash: lcommon.NewBlake2b256(
			testHashBytes("remerge-spender-parent"),
		),
		txs: []lcommon.Transaction{
			mustSpliceAuditTx(
				t,
				testHashBytes("remerge-spender-tx"),
				[]lcommon.TransactionInput{
					mustSpliceAuditInput(
						t,
						testHashBytes("remerge-absent-producer"),
						0,
					),
				},
			),
		},
	}
	ls.auditContinuationBlock(BlockfetchEvent{
		ConnectionId: f.connId,
		Block:        body,
		Point:        ocommon.NewPoint(body.slot, body.hash.Bytes()),
	}, true)

	assert.Equal(
		t,
		2,
		window.endorserResolutions,
		"the requeued reference is probed, so the drain did run",
	)
	assert.Equal(
		t,
		1,
		*f.providerCalls,
		"an occurrence already merged must not be fetched or hashed again",
	)
	assert.Empty(
		t,
		window.pendingEndorserRefs,
		"a reference resolved onto a merged occurrence is finished, not requeued",
	)
}

// TestContinuationAuditCarriesAPermanentEndorserHole covers the one thing a
// window knows about an endorser block that never becomes a queued reference.
//
// A reference the drain gives up on for good -- the parent lookup failed for a
// reason retrying cannot fix, or the endorser block's transactions would not
// decode -- leaves the producer set permanently short, and only
// endorserRefsDropped records that. Nothing re-queues it, so a rearm that does
// not carry the record hands the next window a producer set with a hole it
// does not know about, and the next spend of an endorser-resident output is
// reported as a splice on a chain that never diverged.
//
// It travels on the same rule as a producer and a queued reference: kept when
// the rollback left the ranking block that carried it on the chain, dropped
// when the rollback truncated that block, because the peer re-delivers it and
// the reference is queued again.
func TestContinuationAuditCarriesAPermanentEndorserHole(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		rearmSlot  uint64
		wantReport bool
	}{
		{
			// Above the certifying block at slot 40: the rollback left it
			// on the chain, so the hole it left never closes.
			name:       "a rearm above the dropped reference keeps the hole",
			rearmSlot:  45,
			wantReport: false,
		},
		{
			// Below it: that block is gone and will be re-delivered, so
			// the new window has no hole and must still diagnose.
			name:       "a rearm below it drops the hole",
			rearmSlot:  35,
			wantReport: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newLeiosAuditFixture(t)
			ls := f.ls
			// The closure resolves and then refuses to decode, which is
			// what makes the drain give up on it for good rather than
			// queue it for a later body.
			ls.config.EndorserBlockProvider = func(
				[]byte,
				uint64,
			) ([]cbor.RawMessage, bool) {
				return []cbor.RawMessage{{0xff}}, true
			}
			ls.armContinuationAudit(context.Background(), f.ancestorTip.Point, "first rollback")

			ls.auditContinuationBlock(BlockfetchEvent{
				ConnectionId: f.connId,
				Block:        f.certRB,
				Point:        f.certPoint,
			}, true)
			ls.auditContinuationBlock(f.spenderBlock(t), true)
			prior := ls.continuationAudit.Load()
			require.NotNil(t, prior)
			require.Equal(
				t,
				1,
				prior.endorserRefsDropped,
				"the fixture must have produced a permanent hole",
			)
			require.Empty(
				t,
				prior.pendingEndorserRefs,
				"a dropped reference is not queued, which is why only the "+
					"drop record carries the hole",
			)

			ls.armContinuationAudit(context.Background(),
				ocommon.NewPoint(
					tc.rearmSlot,
					testHashBytes("permanent-hole-rearm"),
				),
				"second rollback",
			)
			before := f.logs.Len()

			ls.auditContinuationBlock(
				f.spenderBlockAt(t, 60, "permanent-hole-spender"),
				true,
			)

			logged := f.logs.String()[before:]
			if tc.wantReport {
				record := findLogRecord(
					t,
					logged,
					"continuation block spends an input with no producer on the local applied chain",
				)
				assert.Equal(t, float64(60), record["block_slot"])
				return
			}
			assert.NotContains(
				t,
				logged,
				"no producer on the local applied chain",
				"a window that inherited a hole it cannot close must not "+
					"assert a missing producer",
			)
			record := findLogRecord(
				t,
				logged,
				"cross-fork continuation audit inconclusive: certified endorser block not fetched yet",
			)
			assert.Equal(t, float64(60), record["block_slot"])
		})
	}
}

// stageAuditTxIndex indexes the transaction with hash as applied in the block
// at point, as the block loop does once the block's transaction commits.
func stageAuditTxIndex(
	t *testing.T,
	ls *LedgerState,
	point ocommon.Point,
	hash []byte,
) {
	t.Helper()
	require.NoError(t, ls.db.Transaction(context.Background(), true).Do(
		func(txn *database.Txn) error {
			ls.stageTxIndex(dbadapter.Txn(txn), hash, point, 0, 6, true)
			ls.stageUtxoSet(dbadapter.Txn(txn), &point)
			return nil
		},
	))
}

// TestContinuationAuditIgnoresInputsOfAppliedTransactions covers a block the
// ledger applies between its insertion into the chain, which wakes the ledger's
// chain iterator, and the audit that runs right after. By then the ledger has
// consumed the spent output and the transaction index holds the spender, but not
// the producer when it predates a Mithril snapshot. The audit must not report
// that input. The same input is still a missing producer when the spender was
// not applied, was applied in another block, or was applied while strict UTxO
// validation was off, which lets the ledger skip an input it cannot find.
func TestContinuationAuditIgnoresInputsOfAppliedTransactions(t *testing.T) {
	t.Parallel()

	const (
		notApplied = iota
		appliedInBlock
		appliedElsewhere
	)
	tests := []struct {
		name    string
		applied int
		strict  bool
		missing float64
	}{
		{name: "applied spender", applied: appliedInBlock, strict: true},
		{
			name:    "unapplied spender",
			applied: notApplied,
			strict:  true,
			missing: 1,
		},
		{
			name:    "spender applied in another block",
			applied: appliedElsewhere,
			strict:  true,
			missing: 1,
		},
		{
			name:    "spender applied without strict UTxO validation",
			applied: appliedInBlock,
			strict:  false,
			missing: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newLeiosAuditFixture(t)
			f.ls.db.Config().StrictUtxoValidation = tc.strict
			f.ls.armContinuationAudit(
				context.Background(), f.ancestorTip.Point, "test rollback",
			)
			input := mustSpliceAuditInput(
				t, testHashBytes(tc.name+"-pre-snapshot-producer"), 0,
			)
			tx := mustSpliceAuditTx(
				t,
				testHashBytes(tc.name+"-tx"),
				[]lcommon.TransactionInput{input},
			)
			body := &spliceAuditBlock{
				slot: 50,
				hash: lcommon.NewBlake2b256(testHashBytes(tc.name + "-block")),
				txs:  []lcommon.Transaction{tx},
			}
			point := ocommon.NewPoint(body.slot, body.hash.Bytes())
			switch tc.applied {
			case appliedInBlock:
				stageAuditTxIndex(t, f.ls, point, tx.Hash().Bytes())
			case appliedElsewhere:
				stageAuditTxIndex(
					t,
					f.ls,
					ocommon.NewPoint(
						body.slot,
						testHashBytes(tc.name+"-other-block"),
					),
					tx.Hash().Bytes(),
				)
			}
			f.ls.auditContinuationBlock(BlockfetchEvent{
				ConnectionId: f.connId,
				Block:        body,
				Point:        point,
			}, true)
			assert.Equal(
				t,
				tc.missing,
				promtestutil.ToFloat64(
					f.ls.metrics.continuationAuditOutcomes.WithLabelValues(
						continuationAuditResultMissingProducer,
					),
				),
			)
			assert.Equal(
				t,
				tc.missing,
				promtestutil.ToFloat64(f.ls.metrics.continuationInputUnresolved),
			)
			assert.Equal(
				t,
				1-tc.missing,
				promtestutil.ToFloat64(
					f.ls.metrics.continuationAuditOutcomes.WithLabelValues(
						continuationAuditResultClean,
					),
				),
			)
		})
	}
}
