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
	"context"
	"encoding/hex"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dijkstraForkBlock returns an empty Dijkstra block, after change is applied to
// it, as decoded from the wire.
func dijkstraForkBlock(
	t *testing.T,
	number, slot uint64,
	prevHash []byte,
	change ...func(*dijkstra.DijkstraBlock),
) gledger.Block {
	t.Helper()
	block := &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: number,
					Slot:        slot,
					PrevHash:    lcommon.NewBlake2b256(prevHash),
					VrfKey:      make([]byte, 32),
					VrfResult: lcommon.VrfResult{
						Output: make([]byte, 64),
						Proof:  make([]byte, 80),
					},
					OpCert: babbage.BabbageOpCert{
						HotVkey:   make([]byte, 32),
						Signature: make([]byte, 64),
					},
					ProtoVersion: babbage.BabbageProtoVersion{
						Major: uint64(dijkstra.MinProtocolVersionDijkstra),
					},
				},
				Signature: make([]byte, 448),
			},
		},
	}
	for _, fn := range change {
		fn(block)
	}
	body, err := block.BlockBody.MarshalCBOR()
	require.NoError(t, err)
	block.BlockHeader.Body.BlockBodySize = uint64(len(body))
	block.BlockHeader.Body.BlockBodyHash = lcommon.Blake2b256Hash(body)
	encoded, err := block.MarshalCBOR()
	require.NoError(t, err)
	decoded, err := gledger.NewBlockFromCbor(
		dijkstra.BlockTypeDijkstra, encoded,
	)
	require.NoError(t, err)
	return decoded
}

// TestForkCandidateRatifiesAtDijkstraBoundary validates a candidate that
// crosses two Dijkstra epoch boundaries. A parameter change lowering the
// header size limit is ratified at the first from the post-enactment mark
// distribution, which alone holds enough SPO stake, and enacted at the second, where the candidate's block is then
// too large. The selected chain's snapshot state is not touched.
func TestForkCandidateRatifiesAtDijkstraBoundary(t *testing.T) {
	t.Parallel()
	testForkCandidateRatifiesAtDijkstraBoundary(t, false)
}

// TestForkCandidateRatifiesAfterSelectedChainPoolChange runs the same
// candidate when the selected chain registered a pool after the boundary's
// snapshot slot. The candidate's rollback discards that registration, so the
// boundary stake is read from the candidate's own view and the validation must
// not fail on the staged rollback.
func TestForkCandidateRatifiesAfterSelectedChainPoolChange(t *testing.T) {
	t.Parallel()
	testForkCandidateRatifiesAtDijkstraBoundary(t, true)
}

func testForkCandidateRatifiesAtDijkstraBoundary(
	t *testing.T,
	selectedChainRegistersPool bool,
) {
	t.Helper()

	const (
		firstEpochLength = 100
		genesisEpoch     = 432_000
		yesPool          = "dfc-yes-pool-222222222222222"
		silentPool       = "dfc-silent-pool-111111111111"
	)
	fixture := newForkCandidateFixture(t, firstEpochLength)
	ls, db := fixture.ls, fixture.ls.db
	ls.config.EnableDijkstra = true
	ls.activeEras = eras.ActiveEras(true)
	ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	ls.config.CardanoNodeConfig.ShelleyGenesisHash = hex.EncodeToString(
		testHashBytes("shelley-genesis"),
	)

	nonce := testHashBytes("dijkstra-fork-epoch")
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nonce, nonce, nonce, nil, eras.DijkstraEraDesc.Id,
		1000, firstEpochLength, nil,
	))

	rat := func(n, d int64) cbor.Rat { return cbor.Rat{Rat: big.NewRat(n, d)} }
	pparams := &dijkstra.DijkstraProtocolParameters{}
	pparams.ConwayProtocolParameters = *donationTestConwayPParams(
		dijkstra.MinProtocolVersionDijkstra,
	)
	pparams.MinCommitteeSize = 1
	pparams.MaxBlockBodySize = 100_000
	pparams.MaxBlockHeaderSize = 100_000
	pparams.DRepVotingThresholds = conway.DRepVotingThresholds{
		MotionNoConfidence:    rat(0, 1),
		CommitteeNormal:       rat(0, 1),
		CommitteeNoConfidence: rat(0, 1),
		UpdateToConstitution:  rat(0, 1),
		HardForkInitiation:    rat(0, 1),
		PpNetworkGroup:        rat(0, 1),
		PpEconomicGroup:       rat(0, 1),
		PpTechnicalGroup:      rat(0, 1),
		PpGovGroup:            rat(0, 1),
		TreasuryWithdrawal:    rat(0, 1),
	}
	encodedPParams, err := cbor.Encode(pparams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		encodedPParams, 0, 0, eras.DijkstraEraDesc.Id, nil,
	))

	// The yes pool holds 3000 of 8000 until the withdrawal enacted at the
	// first boundary credits its delegator, after which it clears 51%.
	seedLiveDelegatedStakeAtSlot(t, db, yesPool, 3_000, 5)
	seedLiveDelegatedStakeAtSlot(t, db, silentPool, 5_000, 5)
	// Journal the delegated outputs as part of the ancestor's state, so the
	// candidate's rollback to the ancestor keeps them.
	require.NoError(t, OpenLiveSetForTest(t, db).ApplyUtxoChanges(
		&fixture.ancestorTip.Point, nil,
	))

	if selectedChainRegistersPool {
		// After the boundary's snapshot slot (99), on the chain the
		// candidate rolls back.
		seedPoolRegistrationAtSlot(
			t, db, []byte("late-pool-1111111111111111"),
			repeatByte(32, 0x55), 150,
		)
	}
	coldCredential := repeatByte(28, 0xE1)
	hotCredential := repeatByte(28, 0xE2)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SetCommitteeMembers(context.Background(), []*models.CommitteeMember{{
			ColdCredHash: coldCredential,
			ExpiresEpoch: 1000,
			AddedSlot:    1,
		}}, nil),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SetCommitteeQuorum(context.Background(), big.NewRat(1, 1), 1, nil),
	)
	committeeSeedAuthorization(
		t, db,
		lcommon.Credential{Credential: lcommon.NewBlake2b224(coldCredential)},
		lcommon.Credential{Credential: lcommon.NewBlake2b224(hotCredential)},
		1, 1,
	)

	// seedLiveDelegatedStakeAtSlot delegates the pool's own name as the
	// staking key.
	withdrawTo, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet,
		nil, []byte(yesPool),
	)
	require.NoError(t, err)
	withdrawalCbor, err := cbor.Encode(&lcommon.TreasuryWithdrawalGovAction{
		Type:        uint(lcommon.GovActionTypeTreasuryWithdrawal),
		Withdrawals: map[*lcommon.Address]uint64{&withdrawTo: 10_000},
	})
	require.NoError(t, err)
	require.NoError(
		t,
		seedDB(t, db).SetNetworkState(1_000_000, 1_000_000, 5, nil),
	)
	ratifiedEpoch, ratifiedSlot := uint64(0), uint64(5)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SetGovernanceProposal(context.Background(), &models.GovernanceProposal{
			TxHash:        repeatByte(32, 0x73),
			ActionType:    uint8(lcommon.GovActionTypeTreasuryWithdrawal),
			ProposedEpoch: 0,
			ExpiresEpoch:  30,
			ReturnAddress: append([]byte{0xe0}, repeatByte(28, 0)...),
			AnchorURL:     "https://example.invalid/dijkstra-fork-withdrawal",
			AnchorHash:    repeatByte(32, 0x74),
			GovActionCbor: withdrawalCbor,
			RatifiedEpoch: &ratifiedEpoch,
			RatifiedSlot:  &ratifiedSlot,
			AddedSlot:     1,
		}, nil),
	)

	const enactedHeaderSize = uint(10)
	headerSize := enactedHeaderSize
	action := &dijkstra.DijkstraParameterChangeGovAction{}
	action.ParamUpdate.MaxBlockHeaderSize = &headerSize
	actionCbor, err := cbor.Encode(action)
	require.NoError(t, err)
	txHash := repeatByte(32, 0x71)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SetGovernanceProposal(context.Background(), &models.GovernanceProposal{
			TxHash:        txHash,
			ActionType:    uint8(lcommon.GovActionTypeParameterChange),
			ProposedEpoch: 0,
			ExpiresEpoch:  30,
			ReturnAddress: append([]byte{0xe1}, repeatByte(28, 0)...),
			AnchorURL:     "https://example.invalid/dijkstra-fork",
			AnchorHash:    repeatByte(32, 0x72),
			GovActionCbor: actionCbor,
			AddedSlot:     1,
		}, nil),
	)
	proposal, err := seedDB(
		t,
		db,
	).GetGovernanceProposal(context.Background(), txHash, 0, nil)
	require.NoError(t, err)
	for _, vote := range []*models.GovernanceVote{
		{VoterType: models.VoterTypeCC, VoterCredential: hotCredential},
		{VoterType: models.VoterTypeSPO, VoterCredential: []byte(yesPool)},
	} {
		vote.ProposalID = proposal.ID
		vote.Vote = models.VoteYes
		vote.AddedSlot = 2
		require.NoError(
			t,
			seedDB(t, db).SetGovernanceVote(context.Background(), vote, nil),
		)
	}

	mgr := snapshot.NewManager(ls.ledgerDB(), newTestEventBus(t, nil), nil)
	liveCalls := 0
	ls.SetEpochBoundarySnapshotStakeHook(
		func(txn ledgerdb.Txn, evt event.EpochTransitionEvent) error {
			liveCalls++
			return mgr.ComputeEpochBoundarySnapshot(t.Context(), txn, evt)
		},
	)
	ls.SetEpochBoundarySnapshotHook(
		func(txn ledgerdb.Txn, evt event.EpochTransitionEvent) error {
			liveCalls++
			return mgr.CaptureEpochBoundarySnapshot(t.Context(), txn, evt)
		},
	)
	ls.SetCurrentBoundarySPOStakeHook(
		func(
			txn ledgerdb.Txn,
			evt event.EpochTransitionEvent,
			incomingEraID uint,
		) ([]*models.PoolStakeSnapshot, error) {
			liveCalls++
			return mgr.CurrentBoundarySPOStakeRows(
				t.Context(),
				txn,
				evt,
				incomingEraID,
			)
		},
	)
	var validationEpochs []uint64
	ls.SetValidationBoundarySPOStakeHook(
		func(
			txn ledgerdb.Txn,
			evt event.EpochTransitionEvent,
			incomingEraID uint,
		) ([]*models.PoolStakeSnapshot, error) {
			validationEpochs = append(validationEpochs, evt.NewEpoch)
			return mgr.ValidationBoundarySPOStakeRows(
				t.Context(),
				txn,
				evt,
				incomingEraID,
			)
		},
	)

	first := dijkstraForkBlock(
		t, fixture.ancestorTip.BlockNumber+1, firstEpochLength+1,
		fixture.ancestorTip.Point.Hash,
	)
	second := dijkstraForkBlock(
		t, first.BlockNumber()+1, firstEpochLength+genesisEpoch+1,
		first.Hash().Bytes(),
	)
	validate := func(blocks ...gledger.Block) error {
		return ls.validateForkCandidate(
			t.Context(), fixture.ancestorTip.Point, fixture.currentTip,
			blocks, nil,
		)
	}

	require.NoError(t, validate(first),
		"the limit is unchanged in the epoch that ratifies it")
	validationEpochs = nil
	err = validate(first, second)
	require.ErrorContains(t, err, "validate candidate block at slot 432101",
		"the candidate must enact what it ratified at its own boundary")
	require.ErrorContains(t, err, "header")
	assert.Equal(t, []uint64{1, 2}, validationEpochs)

	assert.Zero(t, liveCalls,
		"validation must not use the snapshot manager's shared pending state")
	after, err := seedDB(
		t,
		db,
	).GetGovernanceProposal(context.Background(), txHash, 0, nil)
	require.NoError(t, err)
	assert.Nil(t, after.RatifiedEpoch)
	for _, epoch := range []uint64{1, 2} {
		rows, err := seedDB(
			t,
			db,
		).GetPoolStakeSnapshotsByEpoch(epoch, "mark", nil)
		require.NoError(t, err)
		assert.Empty(t, rows)
	}
}

// A certifying block on a fork certifies the endorser block its parent
// announced, and the parent can be on the fork too. The candidate must validate
// although the parent is not stored and the node never held the endorser block:
// a fork that is refused once is refused on every later header.
func TestForkCandidateValidatesCertifiedEndorserBlock(t *testing.T) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432_000)
	ls, db := fixture.ls, fixture.ls.db
	ls.config.EnableDijkstra = true
	ls.activeEras = eras.ActiveEras(true)
	nonce := testHashBytes("dijkstra-certified-fork")
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nonce, nonce, nonce, nil, eras.DijkstraEraDesc.Id,
		1000, 432_000, nil,
	))
	pparams := &dijkstra.DijkstraProtocolParameters{}
	pparams.ConwayProtocolParameters = *donationTestConwayPParams(
		dijkstra.MinProtocolVersionDijkstra,
	)
	pparams.MaxBlockBodySize = 100_000
	pparams.MaxBlockHeaderSize = 100_000
	encodedPParams, err := cbor.Encode(pparams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		encodedPParams, 0, 0, eras.DijkstraEraDesc.Id, nil,
	))

	// The certification timing rule reads the live epoch and parameters.
	ls.epochCache, err = ls.ledgerDB().GetEpochs(nil)
	require.NoError(t, err)
	ls.currentEpoch = ls.epochCache[len(ls.epochCache)-1]
	ls.currentEra = eras.DijkstraEraDesc
	ls.currentPParams = pparams
	ls.publishSnapshotsLocked()

	ebHash := lcommon.NewBlake2b256(leiosTestHash(0xEB))
	announcer := dijkstraForkBlock(
		t, fixture.ancestorTip.BlockNumber+1,
		fixture.currentTip.Point.Slot+10, fixture.ancestorTip.Point.Hash,
		func(block *dijkstra.DijkstraBlock) {
			block.BlockHeader.LeiosHeaderExtension = []cbor.RawMessage{
				leiosTestRaw(t, false),
				leiosTestRaw(t, []any{ebHash.Bytes(), uint64(4096)}),
			}
		},
	)
	certifier := dijkstraForkBlock(
		t, announcer.BlockNumber()+1, announcer.SlotNumber()+20,
		announcer.Hash().Bytes(),
		func(block *dijkstra.DijkstraBlock) {
			block.BlockHeader.LeiosHeaderExtension = []cbor.RawMessage{
				leiosTestRaw(t, true), {0xf6},
			}
			block.BlockBody.LeiosCertificate = &dijkstra.DijkstraLeiosCertificate{
				Signers:             []byte{0x80},
				AggregatedSignature: make([]byte, 48),
			}
		},
	)

	var held atomic.Bool
	var fetches atomic.Int32
	ls.config.EndorserBlockProvider = func(
		hash []byte, slot uint64,
	) ([]cbor.RawMessage, bool) {
		return nil, held.Load() && bytes.Equal(hash, ebHash.Bytes()) &&
			slot == announcer.SlotNumber()
	}
	ls.config.EndorserBlockFetcher = func(
		_ context.Context, slot uint64, hash []byte,
	) error {
		assert.Equal(t, announcer.SlotNumber(), slot)
		assert.Equal(t, ebHash.Bytes(), hash)
		fetches.Add(1)
		held.Store(true)
		return nil
	}
	ls.leiosBackfill = newLeiosBackfiller(ls.config)
	var certified [][]byte
	ls.config.ValidateLeiosCertificate = func(
		_ uint64, announcingBlockHash []byte, _, _ []byte,
	) error {
		certified = append(certified, bytes.Clone(announcingBlockHash))
		return nil
	}
	validate := func(blocks ...gledger.Block) error {
		return ls.validateForkCandidate(
			t.Context(), fixture.ancestorTip.Point, fixture.currentTip,
			blocks, nil,
		)
	}

	require.NoError(t, validate(announcer, certifier))
	assert.Positive(t, fetches.Load())
	require.NotEmpty(t, certified)
	for _, hash := range certified {
		assert.Equal(t, announcer.Hash().Bytes(), hash)
	}

	// A parent on the fork that announced nothing is still a verdict.
	silent := dijkstraForkBlock(
		t, announcer.BlockNumber(), announcer.SlotNumber(),
		fixture.ancestorTip.Point.Hash,
	)
	orphan := dijkstraForkBlock(
		t, silent.BlockNumber()+1, silent.SlotNumber()+20,
		silent.Hash().Bytes(),
		func(block *dijkstra.DijkstraBlock) {
			block.BlockHeader.LeiosHeaderExtension = []cbor.RawMessage{
				leiosTestRaw(t, true), {0xf6},
			}
			block.BlockBody.LeiosCertificate = &dijkstra.DijkstraLeiosCertificate{
				Signers:             []byte{0x80},
				AggregatedSignature: make([]byte, 48),
			}
		},
	)
	require.ErrorIs(
		t, validate(silent, orphan), errLeiosCertificateWithoutAnnouncement,
	)
}
