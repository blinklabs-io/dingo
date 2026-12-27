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
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// leiosBasisFirstTxHash returns the hash of the first transaction a path
// fixture builds. Fixture transactions are deterministic, so a later fixture
// can build a transaction that spends that one's output.
func leiosBasisFirstTxHash(t *testing.T) []byte {
	t.Helper()
	return newPathFixture(t, nil, nil, pathTx{}).txs[0].Hash().Bytes()
}

// leiosBasisSpend spends output 0 of txHash. The fixture's own input is
// replaced, so the value it carries is exactly what that output holds.
func leiosBasisSpend(txHash []byte) pathTx {
	return pathTx{top: pathLevel{fields: map[uint]any{
		0: []any{[]any{txHash, uint64(0)}},
	}}}
}

// leiosBasisEndorserTx encodes tx as an endorser-block transaction, which
// carries the trailing is_valid flag.
func leiosBasisEndorserTx(
	t *testing.T,
	tx *dijkstra.DijkstraTransaction,
) []byte {
	t.Helper()
	var parts []cbor.RawMessage
	_, err := cbor.Decode(tx.Cbor(), &parts)
	require.NoError(t, err)
	raw, err := cbor.Encode(append(parts, cbor.RawMessage{0xf5}))
	require.NoError(t, err)
	return raw
}

// leiosBasisCertifier builds the block that certifies parent's endorser block,
// as leiosCertApplyFixture.certifyingChild does, but with its header CBOR set
// before anything hashes it. The fixture's blocks otherwise all hash empty
// header CBOR, so a certifier would share its parent's hash and a check of
// which of the two is the ledger tip could not tell them apart.
func leiosBasisCertifier(
	f *leiosCertApplyFixture,
	parent *dijkstra.DijkstraBlock,
) (*dijkstra.DijkstraBlock, *database.BlockIngestionResult, envelopeParent) {
	t := f.t
	t.Helper()
	block := &dijkstra.DijkstraBlock{
		BlockHeader: dijkstraTestBlockHeader(
			2,
			leiosCertApplyCertifyingSlot,
			parent.Hash(),
			lcommon.Blake2b256{},
			0,
		),
	}
	block.BlockHeader.LeiosHeaderExtension = []cbor.RawMessage{
		leiosTestRaw(t, true),
		{0xf6},
	}
	block.BlockBody.LeiosCertificate = &dijkstra.DijkstraLeiosCertificate{
		Signers:             []byte{0x80},
		AggregatedSignature: make([]byte, 48),
	}
	block.BlockHeader.Body.BlockBodyHash = block.BlockBody.Hash()
	bodyCbor, err := block.BlockBody.MarshalCBOR()
	require.NoError(t, err)
	block.BlockHeader.Body.BlockBodySize = uint64(len(bodyCbor))
	headerCbor, err := cbor.Encode(block.BlockHeader)
	require.NoError(t, err)
	block.BlockHeader.SetCbor(headerCbor)
	blockCbor, err := block.MarshalCBOR()
	require.NoError(t, err)
	block.SetCbor(blockCbor)
	require.NotEqual(t, parent.Hash(), block.Hash())
	offsets, err := database.NewBlockIndexer(
		leiosCertApplyCertifyingSlot,
		block.Hash().Bytes(),
	).ComputeOffsets(blockCbor, block)
	require.NoError(t, err)
	return block, offsets, envelopeParent{
		slot:        parent.SlotNumber(),
		blockNumber: parent.BlockNumber(),
	}
}

func leiosBasisSetTip(ls *LedgerState, block gledger.Block) {
	setTestLedgerTip(ls, ochainsync.Tip{
		Point: ocommon.Point{
			Slot: block.SlotNumber(),
			Hash: block.Hash().Bytes(),
		},
		BlockNumber: block.BlockNumber(),
	})
}

// CIP-164 makes an endorser block's transactions an extension of the ledger
// state its announcing ranking block leaves, so they may spend that block's
// own outputs. The announcing block's parent state cannot see them.
func TestLeiosEndorserBlockSpendsAnnouncingBlockOutput(t *testing.T) {
	t.Parallel()
	f := newPathFixture(
		t,
		nil,
		[]pathTx{{}},
		leiosBasisSpend(leiosBasisFirstTxHash(t)),
	)
	header := f.block.Header()
	ebTxs := [][]byte{leiosBasisEndorserTx(t, f.txs[1])}

	err := f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosValidationParentHash(header),
		ebTxs,
	)
	require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions,
		"the parent state has no output from the announcing block's body")

	f.storeOriginAndBlock(true)
	require.NoError(t, f.applyBlock())
	leiosBasisSetTip(f.ls, f.block)
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosEndorserBlockBasisHash(header),
		ebTxs,
	))
}

// A ranking block that certifies its parent's endorser block applies that
// endorser block's transactions before its own, so an endorser block it
// announces may spend their outputs.
func TestLeiosEndorserBlockSpendsCertifiedEndorserBlockOutput(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t,
		nil,
		pathSignerKey,
		[]pathTx{{}, leiosBasisSpend(leiosBasisFirstTxHash(t))},
	)
	// The certified endorser block holds only the first transaction; the
	// second belongs to the endorser block the certifier announces.
	announcedTxs := [][]byte{f.ebTxs[1]}
	f.ebTxs = f.ebTxs[:1]

	parent := f.announce()
	leiosBasisSetTip(f.ls, parent)
	certifier, offsets, envParent := leiosBasisCertifier(f, parent)
	// The validator reads only the header's slot and hash, so the
	// certifier's header stands in for the one that announces the second
	// endorser block.
	header := certifier.Header()

	err := f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosValidationParentHash(header),
		announcedTxs,
	)
	require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions,
		"the parent state has no output from the certified endorser block")

	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{certifier},
	))
	require.NoError(t, f.process(certifier, offsets, envParent))
	leiosBasisSetTip(f.ls, certifier)
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosEndorserBlockBasisHash(header),
		announcedTxs,
	))
}

// An output the announcing block itself spent is gone from the state that block
// leaves, so an endorser block spending it again is invalid and earns no vote.
func TestLeiosEndorserBlockRejectsInputAnnouncingBlockSpent(t *testing.T) {
	t.Parallel()
	produced := leiosBasisFirstTxHash(t)
	// The TTL only makes this a different transaction from the block's spend.
	respend := leiosBasisSpend(produced)
	respend.top.fields[3] = uint64(1_000_000)
	f := newPathFixture(
		t,
		nil,
		[]pathTx{{}, leiosBasisSpend(produced)},
		respend,
	)
	header := f.block.Header()

	f.storeOriginAndBlock(true)
	require.NoError(t, f.applyBlock())
	leiosBasisSetTip(f.ls, f.block)
	err := f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosEndorserBlockBasisHash(header),
		[][]byte{leiosBasisEndorserTx(t, f.txs[2])},
	)
	require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
	var badInputs shelley.BadInputsUtxoError
	require.ErrorAs(t, err, &badInputs)
}

// basisViewCountingSet counts the historical views opened on it.
// basisFullSet is the live set with every family the ledger asserts on it.
type basisFullSet interface {
	UtxoSetWriter
	UtxoSetReader
	AccountReader
	BlockNonceReader
	CertHistoryReader
	CommitteeReader
	DRepReader
	EpochStateReader
	EpochSummaryReader
	GovernanceBoundaryReader
	GovernanceReader
	ImportBaselineReader
	ImportedBlocksReader
	LedgerChangesWriter
	NetworkStateReader
	OpCertReader
	PoolHistoryLister
	PoolHistoryReader
	PoolReader
	PParamsReader
	PParamUpdateReader
	RegistrationHistoryReader
	RewardBlocksReader
	RewardDerivedReader
	RewardInputsReader
	RewardOutputReader
	RewardRowPruner
	StateMarkReader
	SyncMarkerReader
	TxIndexReader
	UtxoJournalRetainer
	UtxoSetFailureMarker
	UtxoSetHistory
	UtxoSetIndex
	UtxoSetIterator
	UtxoSetRollbacker
	UtxoSetSnapshotter
	UtxoSetSums
	UtxoSetTipReader
	WitnessReader
}

type basisViewCountingSet struct {
	basisFullSet
	opened *atomic.Int32
}

func (s basisViewCountingSet) UtxoSetAt(
	point ocommon.Point,
) (UtxoSetView, error) {
	s.opened.Add(1)
	return s.basisFullSet.UtxoSetAt(point)
}

// Each view replays every change after its slot, so an endorser block whose
// transactions spend several inputs a later block consumed must share one view
// across the validation session rather than open one per transaction.
func TestLeiosEndorserBlockValidationSharesBasisView(t *testing.T) {
	t.Parallel()

	const announcingSlot = uint64(10_100)
	ls, db := newLeiosApplyTestLedger(t)
	enableLeiosApplyBadInputsValidation(ls)
	rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xd1)
	producerHash := producerTx.Hash().Bytes()
	rawFirst, _ := leiosApplyTestSpendingTx(t, 0xd2, producerHash, 0)
	rawSecond, _ := leiosApplyTestSpendingTx(t, 0xd3, producerHash, 1)
	rawThird, _ := leiosApplyTestSpendingTx(t, 0xd4, producerHash, 0)
	rawFourth, _ := leiosApplyTestSpendingTx(t, 0xd5, producerHash, 1)

	_, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x31), 1, 920,
		leiosApplyTestEbHash(0xe4), rawProducer,
	)
	require.NoError(t, err)
	// A closure committed after the announcing block consumes both outputs.
	spendPoint := leiosApplyTestRankingPoint(0x32)
	spendPoint.Slot = announcingSlot + 1
	_, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, spendPoint, 2, 921,
		leiosApplyTestEbHash(0xe5), rawFirst, rawSecond,
	)
	require.NoError(t, err)

	header := &dijkstra.DijkstraBlockHeader{
		BabbageBlockHeader: babbage.BabbageBlockHeader{
			Body: babbage.BabbageBlockHeaderBody{
				BlockNumber: 3,
				Slot:        announcingSlot,
				PrevHash: lcommon.NewBlake2b256(
					bytes.Repeat([]byte{0xd6}, lcommon.Blake2b256Size),
				),
				ProtoVersion: babbage.BabbageProtoVersion{
					Major: dijkstra.MinProtocolVersionDijkstra,
				},
			},
		},
	}
	ls.currentTip = ochainsync.Tip{
		Point:       ocommon.NewPoint(announcingSlot, header.Hash().Bytes()),
		BlockNumber: 3,
	}
	ls.publishSnapshotsLocked()

	var opened atomic.Int32
	ls.config.UtxoSet = basisViewCountingSet{
		basisFullSet: ls.config.UtxoSet.(basisFullSet),
		opened:       &opened,
	}
	// Each transaction restores an input the previous ones did not.
	require.NoError(t, ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		header,
		LeiosEndorserBlockBasisHash(header),
		[][]byte{rawThird, rawFourth},
	))
	require.Equal(t, int32(1), opened.Load(),
		"each transaction opened its own historical view")
}
