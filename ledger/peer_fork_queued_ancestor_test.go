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
	"bytes"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// queuedAncestryScenario applies two blocks and offers the next three as a
// peer's unapplied path, as a catch-up peer delivers them. The two older
// headers carry current verdicts and optionally sit on the ledger's header
// queue. Verifying the middle header caches the candidate path, after which
// the connection's retained record of the oldest header is dropped while its
// descendants remain.
func queuedAncestryScenario(
	t *testing.T,
	tamper tamperOption,
	queuedAncestors bool,
) verifiedAncestryFixture {
	t.Helper()
	f := newVerifiedAncestryFixtureAt(t, tamper, 2, nil, 2)
	for _, block := range f.blocks[2:4] {
		if queuedAncestors {
			require.NoError(
				t,
				f.ls.chain.AddBlockHeader(t.Context(), block.Header()),
			)
		}
		f.stamps[string(block.Hash().Bytes())] =
			f.ls.CurrentHeaderCryptoVerificationGeneration()
	}
	require.NoError(
		t,
		f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		),
	)
	delete(f.raw, string(f.blocks[2].Hash().Bytes()))
	return f
}

// TestPeerForkAncestorLostFromHistoryResolvesThroughQueue covers a candidate
// whose oldest unapplied ancestor is no longer retained for the connection
// but is still held by the ledger's header queue: the header must verify
// instead of being deferred and then withheld.
func TestPeerForkAncestorLostFromHistoryResolvesThroughQueue(t *testing.T) {
	t.Parallel()
	f := queuedAncestryScenario(t, tamperNone, true)
	err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		f.blocks[4].Header(),
	)
	require.NoError(t, err)
}

// TestPeerForkQueuedAncestorLostFromHistoryStaysAuthenticated proves the
// queue stands in only for the retained record: the ancestor's crypto is
// still verified, so a bad signature is rejected rather than inherited.
func TestPeerForkQueuedAncestorLostFromHistoryStaysAuthenticated(
	t *testing.T,
) {
	t.Parallel()
	f := queuedAncestryScenario(t, tamperKESSig, true)
	err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		f.blocks[4].Header(),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "signature")
	require.NotErrorIs(t, err, ErrHeaderAncestryUnavailable)
}

// TestPeerForkUnqueuedAncestorLostFromHistoryIsUnavailable keeps the
// deferral for an ancestor that neither the connection nor the queue holds.
func TestPeerForkUnqueuedAncestorLostFromHistoryIsUnavailable(t *testing.T) {
	t.Parallel()
	f := queuedAncestryScenario(t, tamperNone, false)
	err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		f.blocks[4].Header(),
	)
	require.ErrorIs(t, err, ErrHeaderAncestryUnavailable)
	require.True(t, IsHeaderVerificationDeferred(err))
}

// queuedChildOpCertFixture applies two blocks, queues the third header, and
// drops the connection's record of it, so the fourth header is a queued child
// with no retained peer ancestry. The child carries childCounter and the
// issuer has no recorded counter.
func queuedChildOpCertFixture(
	t *testing.T,
	parentCounter uint64,
	childCounter uint64,
) verifiedAncestryFixture {
	t.Helper()
	f := newVerifiedAncestryFixtureAt(
		t,
		tamperNone,
		-1,
		[]uint64{parentCounter, parentCounter, parentCounter, childCounter},
		2,
	)
	require.NoError(
		t,
		f.ls.chain.AddBlockHeader(t.Context(), f.blocks[2].Header()),
	)
	delete(f.raw, string(f.blocks[2].Hash().Bytes()))
	return f
}

// queuedChildOpCertScenario is queuedChildOpCertFixture with the issuer's
// counter of 5 recorded at the applied tip.
func queuedChildOpCertScenario(
	t *testing.T,
	childCounter uint64,
) verifiedAncestryFixture {
	t.Helper()
	f := queuedChildOpCertFixture(t, 5, childCounter)
	pool := lcommon.PoolKeyHash(f.blocks[0].IssuerVkey().Hash())
	require.NoError(
		t,
		seedDB(t, f.ls.db).UpdatePoolOpCertSequence(
			t.Context(),
			pool,
			5,
			f.blocks[1].SlotNumber(),
			nil,
		),
	)
	return f
}

// TestPeerForkQueuedChildOpCertCounterIsChecked covers a queued child whose
// retained ancestry is gone: its opcert counter is still checked against the
// applied state rather than waved through until block application.
func TestPeerForkQueuedChildOpCertCounterIsChecked(t *testing.T) {
	t.Parallel()
	t.Run("stale counter is rejected", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertScenario(t, 4)
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "stale")
		require.False(t, IsHeaderVerificationDeferred(err))
	})
	t.Run("gapped counter is not accepted", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertScenario(t, 7)
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "skips ahead of last seen")
	})
	for _, counter := range []uint64{5, 6} {
		t.Run(
			fmt.Sprintf("counter %d is accepted", counter),
			func(t *testing.T) {
				t.Parallel()
				f := queuedChildOpCertScenario(t, counter)
				require.NoError(
					t,
					f.ls.ValidatePeerChainSelectionHeaderCrypto(
						ouroboros.ConnectionId{},
						f.blocks[3].Header(),
					),
				)
			},
		)
	}
}

// TestPeerForkQueuedChildOpCertCounterWithoutRecordedCounter covers an issuer
// with no recorded counter. Block application uses zero as the baseline, so a
// Praos child more than one above it is not accepted for selection.
func TestPeerForkQueuedChildOpCertCounterWithoutRecordedCounter(t *testing.T) {
	t.Parallel()
	t.Run("gapped counter is not accepted", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertFixture(t, 0, 7)
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "skips ahead of last seen")
	})
	for _, counter := range []uint64{0, 1} {
		t.Run(
			fmt.Sprintf("counter %d is accepted", counter),
			func(t *testing.T) {
				t.Parallel()
				f := queuedChildOpCertFixture(t, 0, counter)
				require.NoError(
					t,
					f.ls.ValidatePeerChainSelectionHeaderCrypto(
						ouroboros.ConnectionId{},
						f.blocks[3].Header(),
					),
				)
			},
		)
	}
}

// TestPeerForkQueuedChildOpCertCounterFollowsQueuedAncestor covers a queued
// parent of the same pool that raised the counter above the applied state:
// the child is checked against the parent's counter, as the reference node
// checks it against the counters along the candidate chain.
func TestPeerForkQueuedChildOpCertCounterFollowsQueuedAncestor(t *testing.T) {
	t.Parallel()
	t.Run("stale against queued parent is rejected", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertFixture(t, 1, 0)
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "below last seen 1")
		require.False(t, IsHeaderVerificationDeferred(err))
	})
	t.Run("gap over queued parent is rejected", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertFixture(t, 1, 3)
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "skips ahead of last seen 1")
	})
	for _, counter := range []uint64{1, 2} {
		t.Run(
			fmt.Sprintf("counter %d is accepted", counter),
			func(t *testing.T) {
				t.Parallel()
				f := queuedChildOpCertFixture(t, 1, counter)
				require.NoError(
					t,
					f.ls.ValidatePeerChainSelectionHeaderCrypto(
						ouroboros.ConnectionId{},
						f.blocks[3].Header(),
					),
				)
			},
		)
	}
}

// encodedBabbageBlock carries the CBOR of a body-less Babbage block around a
// test header, so the chain can return it for decoding.
type encodedBabbageBlock struct {
	*realBabbageBlock
	cbor []byte
}

func (b *encodedBabbageBlock) Cbor() []byte { return b.cbor }

func withBlockCbor(t *testing.T, block gledger.Block) gledger.Block {
	t.Helper()
	real, ok := block.(*realBabbageBlock)
	require.True(t, ok)
	encoded, err := cbor.Encode(&babbage.BabbageBlock{
		BlockHeader:            real.header,
		TransactionBodies:      []babbage.BabbageTransactionBody{},
		TransactionWitnessSets: []babbage.BabbageTransactionWitnessSet{},
		InvalidTransactions:    []uint{},
	})
	require.NoError(t, err)
	return &encodedBabbageBlock{realBabbageBlock: real, cbor: encoded}
}

// laggingLedgerQueuedChildFixture applies the first block, at which the
// issuer's counter is recorded as 5, and adds the next two to the chain
// without applying them. The fourth header is queued with no retained peer
// record, so the fifth header is a queued child whose counter baseline runs
// through two unapplied chain blocks and the queued parent.
func laggingLedgerQueuedChildFixture(
	t *testing.T,
	counters []uint64,
) verifiedAncestryFixture {
	t.Helper()
	f := newVerifiedAncestryFixtureAt(t, tamperNone, -1, counters, 1)
	for _, block := range f.blocks[1:3] {
		require.NoError(
			t,
			f.ls.chain.AddLocalBlock(t.Context(), withBlockCbor(t, block)),
		)
	}
	require.NoError(
		t,
		f.ls.chain.AddBlockHeader(t.Context(), f.blocks[3].Header()),
	)
	delete(f.raw, string(f.blocks[3].Hash().Bytes()))
	pool := lcommon.PoolKeyHash(f.blocks[0].IssuerVkey().Hash())
	require.NoError(
		t,
		seedDB(t, f.ls.db).UpdatePoolOpCertSequence(
			t.Context(),
			pool,
			5,
			f.blocks[0].SlotNumber(),
			nil,
		),
	)
	return f
}

// TestPeerForkQueuedChildOpCertCounterFollowsUnappliedChainBlocks covers a
// ledger trailing the chain tip: the counters of chain blocks it has not
// applied are part of the queued child's baseline, and any doubt about that
// stretch defers the header instead of judging it.
func TestPeerForkQueuedChildOpCertCounterFollowsUnappliedChainBlocks(
	t *testing.T,
) {
	t.Parallel()
	t.Run("unapplied blocks advance the baseline", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 6, 6, 7, 7})
		require.NoError(
			t,
			f.ls.ValidatePeerChainSelectionHeaderCrypto(
				ouroboros.ConnectionId{},
				f.blocks[4].Header(),
			),
		)
	})
	t.Run("gap among unapplied blocks defers", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 8, 8, 8, 8})
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[4].Header(),
		)
		require.ErrorContains(t, err, "ancestor header")
		require.True(t, IsHeaderVerificationDeferred(err))
	})
	t.Run("lag beyond the limit defers", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 6, 6, 7, 7})
		previous := f.blocks[2].Hash().Bytes()
		nonce := bytes.Repeat([]byte{0x51}, 32)
		var tip gledger.Block
		for i := range queuedChildUnappliedBlockLimit {
			number := uint64(4 + i)
			tip = createTestBlockWithNonceAtSlotsAndBlockNumber(
				t, [32]byte{122}, nonce, uint64(1000+i*10), uint64(1020+i*10),
				previous, &number, tamperNone, 7,
			).block
			require.NoError(
				t,
				f.ls.chain.AddLocalBlock(t.Context(), withBlockCbor(t, tip)),
			)
			previous = tip.Hash().Bytes()
		}
		_, err := f.ls.unappliedChainHeaders(
			t.Context(),
			ancestryTip(tip).Point,
			ancestryTip(f.blocks[0]).Point,
		)
		require.ErrorContains(t, err, "trails the chain tip")
		require.True(t, IsHeaderVerificationDeferred(err))
	})
	t.Run("ledger tip off the chain defers", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 6, 6, 7, 7})
		offChain := ancestryTip(f.blocks[0])
		offChain.Point.Hash = make([]byte, len(offChain.Point.Hash))
		f.ls.currentTip = offChain
		f.ls.publishSnapshotsLocked()
		err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[4].Header(),
		)
		require.ErrorContains(t, err, "ledger tip is not on the chain")
		require.True(t, IsHeaderVerificationDeferred(err))
	})
}

// TestPeerForkQueuedChildOpCertRejectionNeedsStableContext covers a check
// that runs while a validation transition is in progress: a counter that
// looks stale against that state is retried, not rejected.
func TestPeerForkQueuedChildOpCertRejectionNeedsStableContext(t *testing.T) {
	t.Parallel()
	f := queuedChildOpCertScenario(t, 4)
	f.ls.txValidationTransitions.Add(1)
	err := f.ls.validatePeerForkOpCertCounters(
		t.Context(),
		ouroboros.ConnectionId{},
		f.blocks[3].Header(),
	)
	require.ErrorIs(t, err, errHeaderVerificationContextChanged)
}

// rollBackAppliedTip moves the chain and the published ledger tip back to
// block, which leaves the consensus context unchanged.
func rollBackAppliedTip(t *testing.T, f verifiedAncestryFixture, block gledger.Block) {
	t.Helper()
	require.NoError(
		t,
		f.ls.chain.RollbackUnbounded(t.Context(), ancestryTip(block).Point),
	)
	f.ls.currentTip = ancestryTip(block)
	f.ls.publishSnapshotsLocked()
}

// TestPeerForkQueuedChildOpCertRejectionNeedsCurrentBaseline covers a
// rollback past the applied tip during the check, which keeps the consensus
// context: the counter baseline read at that tip no longer holds, so the
// rejection is retried. A publication that keeps the applied tip on the chain
// still rejects.
func TestPeerForkQueuedChildOpCertRejectionNeedsCurrentBaseline(t *testing.T) {
	t.Parallel()
	t.Run("rollback past the applied tip retries", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertScenario(t, 4)
		f.ls.ldb = observingPeerForkOpCertDB{
			LedgerDB: f.ls.ledgerDB(),
			afterRead: func(lcommon.PoolKeyHash, uint64, uint64, bool) {
				rollBackAppliedTip(t, f, f.blocks[0])
			},
		}
		err := f.ls.validatePeerForkOpCertCounters(
			t.Context(),
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorIs(t, err, errHeaderVerificationContextChanged)
	})
	t.Run("publication keeping the applied tip rejects", func(t *testing.T) {
		t.Parallel()
		f := queuedChildOpCertScenario(t, 4)
		published := 0
		f.ls.ldb = observingPeerForkOpCertDB{
			LedgerDB: f.ls.ledgerDB(),
			afterRead: func(lcommon.PoolKeyHash, uint64, uint64, bool) {
				published++
				f.ls.publishSnapshotsLocked()
			},
		}
		err := f.ls.validatePeerForkOpCertCounters(
			t.Context(),
			ouroboros.ConnectionId{},
			f.blocks[3].Header(),
		)
		require.ErrorContains(t, err, "stale")
		require.False(t, IsHeaderVerificationDeferred(err))
		require.Equal(t, 1, published)
	})
}

// TestPeerForkOpCertRejectionNeedsCurrentAncestor covers the retained-path
// check: a rollback past the fork ancestor during the check retries the
// header instead of rejecting it against the discarded baseline.
func TestPeerForkOpCertRejectionNeedsCurrentAncestor(t *testing.T) {
	t.Parallel()
	f := newVerifiedAncestryFixtureAt(
		t, tamperNone, -1, []uint64{5, 5, 5, 9}, 2,
	)
	f.stamps[string(f.blocks[2].Hash().Bytes())] =
		f.ls.CurrentHeaderCryptoVerificationGeneration()
	pool := lcommon.PoolKeyHash(f.blocks[0].IssuerVkey().Hash())
	require.NoError(
		t,
		seedDB(t, f.ls.db).UpdatePoolOpCertSequence(
			t.Context(),
			pool,
			5,
			f.blocks[1].SlotNumber(),
			nil,
		),
	)
	f.ls.ldb = observingPeerForkOpCertDB{
		LedgerDB: f.ls.ledgerDB(),
		afterRead: func(lcommon.PoolKeyHash, uint64, uint64, bool) {
			rollBackAppliedTip(t, f, f.blocks[0])
		},
	}
	err := f.ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		f.blocks[3].Header(),
	)
	require.ErrorIs(t, err, errHeaderVerificationContextChanged)
}

// TestUnappliedChainHeadersReadsEachBlockOnce covers repeated queued-child
// checks while the ledger trails the chain: the unapplied stretch is read
// once, reused while the tips hold, trimmed when the ledger advances, and
// extended by only the new blocks when the chain advances.
func TestUnappliedChainHeadersReadsEachBlockOnce(t *testing.T) {
	t.Parallel()
	walk := func(
		t *testing.T,
		f verifiedAncestryFixture,
		tip, applied gledger.Block,
	) []gledger.BlockHeader {
		t.Helper()
		headers, err := f.ls.unappliedChainHeaders(
			t.Context(),
			ancestryTip(tip).Point,
			ancestryTip(applied).Point,
		)
		require.NoError(t, err)
		return headers
	}
	hashes := func(headers []gledger.BlockHeader) []string {
		ret := make([]string, 0, len(headers))
		for _, header := range headers {
			ret = append(ret, header.Hash().String())
		}
		return ret
	}
	// deleteStored removes the stored block, so any later read of it fails.
	deleteStored := func(t *testing.T, f verifiedAncestryFixture, block gledger.Block) {
		t.Helper()
		stored, err := f.ls.chain.BlockByHash(t.Context(), block.Hash().Bytes())
		require.NoError(t, err)
		txn := f.ls.db.BlobTxn(true)
		defer txn.Release()
		require.NoError(t, database.BlockDeleteTxn(txn, stored))
		require.NoError(t, txn.Commit())
	}
	t.Run("reused and trimmed", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 6, 6, 7, 7})
		want := hashes([]gledger.BlockHeader{
			f.blocks[1].Header(), f.blocks[2].Header(),
		})
		require.Equal(t, want, hashes(walk(t, f, f.blocks[2], f.blocks[0])))
		deleteStored(t, f, f.blocks[1])
		deleteStored(t, f, f.blocks[2])
		require.Equal(
			t,
			want,
			hashes(walk(t, f, f.blocks[2], f.blocks[0])),
			"unchanged tips must not re-read blocks",
		)
		require.Equal(
			t,
			want[1:],
			hashes(walk(t, f, f.blocks[2], f.blocks[1])),
			"an advanced ledger must not re-read blocks",
		)
	})
	t.Run("extended", func(t *testing.T) {
		t.Parallel()
		f := laggingLedgerQueuedChildFixture(t, []uint64{5, 6, 6, 7, 7})
		walk(t, f, f.blocks[1], f.blocks[0])
		deleteStored(t, f, f.blocks[1])
		require.Equal(
			t,
			hashes([]gledger.BlockHeader{
				f.blocks[1].Header(), f.blocks[2].Header(),
			}),
			hashes(walk(t, f, f.blocks[2], f.blocks[0])),
			"only the new chain block is read",
		)
	})
}
