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

package indexer

import (
	"context"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// boundaryDonor records a donation for every epoch-opening block it is asked
// about, as an indexer records the donations of a closure the block
// certifies.
type boundaryDonor struct {
	syncRowIndexer
	amount uint64
	asked  []uint64
}

func (b *boundaryDonor) RecordBoundaryDonations(
	_ context.Context,
	txn *database.Txn,
	block models.Block,
	endingEpoch uint64,
) error {
	b.asked = append(b.asked, endingEpoch)
	return txn.DB().Metadata().AddNetworkDonation(
		block.Slot, endingEpoch, b.amount, txn.Metadata(),
	)
}

// The donations the ledger applies ahead of a boundary belong to the ending
// epoch, so the writer must record them before it derives the boundary, which
// moves that epoch's donations into the treasury.
func TestWriterRecordsBoundaryDonationsBeforeDerivingTheBoundary(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	store := newTestStore(t)
	require.NoError(t, store.Database().SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 86400, nil,
	))
	rat := func(n, d int64) cbor.Rat { return cbor.Rat{Rat: big.NewRat(n, d)} }
	params := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{Major: 10},
		NOpt:            500,
		A0:              &cbor.Rat{Rat: big.NewRat(3, 10)},
		Rho:             &cbor.Rat{Rat: big.NewRat(3, 1000)},
		Tau:             &cbor.Rat{Rat: big.NewRat(1, 5)},
		DRepVotingThresholds: conway.DRepVotingThresholds{
			MotionNoConfidence: rat(67, 100), CommitteeNormal: rat(67, 100),
			CommitteeNoConfidence: rat(60, 100), UpdateToConstitution: rat(75, 100),
			HardForkInitiation: rat(60, 100), PpNetworkGroup: rat(67, 100),
			PpEconomicGroup: rat(67, 100), PpTechnicalGroup: rat(67, 100),
			PpGovGroup: rat(75, 100), TreasuryWithdrawal: rat(67, 100),
		},
		PoolVotingThresholds: conway.PoolVotingThresholds{
			MotionNoConfidence: rat(51, 100), CommitteeNormal: rat(51, 100),
			CommitteeNoConfidence: rat(51, 100), HardForkInitiation: rat(51, 100),
			PpSecurityGroup: rat(51, 100),
		},
	}
	pparams, err := cbor.Encode(params)
	require.NoError(t, err)
	require.NoError(t, store.Database().SetPParams(
		pparams, 0, 0, eras.ConwayEraDesc.Id, nil,
	))
	deriver, err := NewDeriver(store.Database(), DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	conway := func(number, slot uint64, prev lcommon.Blake2b256) models.Block {
		t.Helper()
		blk, err := fixtures.NewBlockBuilder(gledger.GetEraById(6)).
			WithBlockNumber(number).WithSlot(slot).WithPreviousHash(prev).
			Build()
		require.NoError(t, err)
		return models.Block{
			Slot: blk.SlotNumber(), Hash: blk.Hash().Bytes(),
			PrevHash: blk.PrevHash().Bytes(), Number: blk.BlockNumber(),
			Cbor: blk.Cbor(), Type: uint(blk.Type()),
		}
	}
	chain := newFakeChain(0, "a")
	first := conway(0, 10, lcommon.Blake2b256{})
	opening := conway(1, 86400+10, lcommon.NewBlake2b256(first.Hash))
	chain.canonical = []models.Block{first, opening}
	chain.stored[string(first.Hash)] = first
	chain.stored[string(opening.Hash)] = opening

	donor := &boundaryDonor{amount: 777}
	w := NewWriter(store, chain, donor, nil, 10).WithDeriver(deriver)
	require.NoError(t, w.CatchUp(t.Context()))
	require.Equal(t, []uint64{0}, donor.asked,
		"asked once, for the block opening epoch 1, with epoch 0 ending")

	txn := store.Database().Transaction(t.Context(), false)
	defer txn.Release()
	state, err := store.Database().Metadata().GetNetworkState(txn.Metadata())
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, uint64(777), uint64(state.Treasury),
		"the boundary credited the ending epoch's donation")
}
