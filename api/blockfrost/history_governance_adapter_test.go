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

package blockfrost

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"maps"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var asc = PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc}

func rewardAccount(t *testing.T, key byte) []byte {
	t.Helper()
	return append([]byte{0xe0}, bytes32of(28, key)...)
}

func mustCbor(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := cbor.Encode(value)
	require.NoError(t, err)
	return encoded
}

// treasuryActionCbor encodes a treasury withdrawal of amount to each of the
// reward accounts. A Go map cannot hold byte-string keys, so the map is
// assembled by hand.
func treasuryActionCbor(t *testing.T, amounts map[byte]uint64, keys ...byte) []byte {
	t.Helper()
	out := []byte{0x83, 0x02, 0xa0 + byte(len(keys))}
	for _, key := range keys {
		out = append(out, 0x58, 29)
		out = append(out, rewardAccount(t, key)...)
		out = append(out, mustCbor(t, amounts[key])...)
	}
	return append(out, 0xf6)
}

func (fx *epochFixture) addProposal(
	t *testing.T,
	tx byte,
	index uint32,
	actionType lcommon.GovActionType,
	actionCbor []byte,
	slot uint64,
) *models.GovernanceProposal {
	t.Helper()
	proposal := &models.GovernanceProposal{
		TxHash:        fill32(tx),
		ActionIndex:   index,
		ActionType:    uint8(actionType),
		ProposedEpoch: 1,
		ExpiresEpoch:  7,
		AnchorURL:     "https://example.com/proposal.json",
		AnchorHash:    fill32(0x5a),
		Deposit:       100_000_000,
		ReturnAddress: rewardAccount(t, 0x77),
		GovActionCbor: actionCbor,
		AddedSlot:     slot,
	}
	require.NoError(t, fx.adapter.db().Metadata().SetGovernanceProposal(proposal, nil))
	return proposal
}

func TestNodeAdapterGovernanceProposalsAndDetail(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	info := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 100)
	fx.addProposal(t, 0x02, 1, lcommon.GovActionTypeTreasuryWithdrawal,
		treasuryActionCbor(t, map[byte]uint64{0x31: 5000, 0x32: 7000}, 0x31, 0x32), 200)
	ratified, enacted, dropped := uint64(2), uint64(3), uint64(4)
	slot := uint64(900)
	info.RatifiedEpoch, info.RatifiedSlot = &ratified, &slot
	info.EnactedEpoch, info.EnactedSlot = &enacted, &slot
	info.DroppedEpoch, info.DroppedSlot = &dropped, &slot
	require.NoError(t, fx.adapter.db().Metadata().SetGovernanceProposal(info, nil))

	rows, total, err := fx.adapter.GovernanceProposals(ctx, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, rows, 2)
	assert.Equal(t, GovernanceProposalInfo{
		ID: testGovActionID(t, 0x01, 0), TxHash: hexOf(fill32(0x01)), CertIndex: 0, GovernanceType: "info_action",
	}, rows[0])
	assert.Equal(t, "treasury_withdrawals", rows[1].GovernanceType)
	assert.Equal(t, 1, rows[1].CertIndex)

	rows, total, err = fx.adapter.GovernanceProposals(ctx, PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc})
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, rows, 1)
	assert.Equal(t, hexOf(fill32(0x02)), rows[0].TxHash)

	rows, _, err = fx.adapter.GovernanceProposals(ctx, PaginationParams{Count: 1, Page: 3, Order: PaginationOrderAsc})
	require.NoError(t, err)
	assert.Empty(t, rows)

	detail, err := fx.adapter.GovernanceProposal(ctx, GovActionRef{TxHash: fill32(0x01), Index: 0})
	require.NoError(t, err)
	assert.JSONEq(t, `{"tag":"InfoAction"}`, string(detail.Description))
	assert.Equal(t, "100000000", detail.Deposit)
	returnAddress, err := lcommon.NewAddressFromBytes(rewardAccount(t, 0x77))
	require.NoError(t, err)
	assert.Equal(t, returnAddress.String(), detail.ReturnAddress)
	assert.Equal(t, uint64(8), detail.Expiration,
		"Blockfrost reports one past the ledger's last ratifiable epoch 7")
	require.NotNil(t, detail.RatifiedEpoch)
	assert.Equal(t, uint64(2), *detail.RatifiedEpoch)
	assert.Equal(t, uint64(3), *detail.EnactedEpoch)
	assert.Equal(t, uint64(4), *detail.DroppedEpoch)
	assert.Nil(t, detail.ExpiredEpoch)

	detail, err = fx.adapter.GovernanceProposal(ctx, GovActionRef{TxHash: fill32(0x02), Index: 1})
	require.NoError(t, err)
	address, err := lcommon.NewAddressFromBytes(rewardAccount(t, 0x31))
	require.NoError(t, err)
	assert.Contains(t, string(detail.Description), `"tag":"TreasuryWithdrawals"`)
	hash := address.StakeKeyHash()
	assert.Contains(
		t,
		string(detail.Description),
		`[{"credential":{"keyHash":"`+hash.String()+`"},"network":"Testnet"},5000]`,
		"a withdrawal is the ledger's [reward account, amount] pair",
	)
	assert.Nil(t, detail.RatifiedEpoch)

	_, err = fx.adapter.GovernanceProposal(ctx, GovActionRef{TxHash: fill32(0x99), Index: 0})
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound)
}

func TestNodeAdapterGovernanceProposalWithdrawals(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	fx.addProposal(t, 0x02, 1, lcommon.GovActionTypeTreasuryWithdrawal,
		treasuryActionCbor(t, map[byte]uint64{0x31: 5000, 0x32: 7000}, 0x31, 0x32), 200)
	fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 100)
	ref := GovActionRef{TxHash: fill32(0x02), Index: 1}

	first, err := lcommon.NewAddressFromBytes(rewardAccount(t, 0x31))
	require.NoError(t, err)
	second, err := lcommon.NewAddressFromBytes(rewardAccount(t, 0x32))
	require.NoError(t, err)
	want := []GovernanceWithdrawalInfo{
		{StakeAddress: first.String(), Amount: "5000"},
		{StakeAddress: second.String(), Amount: "7000"},
	}
	rows, total, err := fx.adapter.GovernanceProposalWithdrawals(ctx, ref, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, want, rows)

	rows, total, err = fx.adapter.GovernanceProposalWithdrawals(ctx, ref, PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc})
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, want[1:], rows)

	rows, total, err = fx.adapter.GovernanceProposalWithdrawals(ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc)
	require.NoError(t, err)
	assert.Equal(t, 0, total, "an info action withdraws nothing")
	assert.Empty(t, rows)

	// Blockfrost lists nothing for a proposal it does not know.
	rows, total, err = fx.adapter.GovernanceProposalWithdrawals(ctx, GovActionRef{TxHash: fill32(0x99), Index: 0}, asc)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, rows)
}

func TestNodeAdapterGovernanceProposalParameters(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	half := cbor.Rat{Rat: big.NewRat(1, 2)}
	pool := []cbor.Rat{half, half, half, half, {Rat: big.NewRat(3, 5)}}
	update := map[uint]any{0: uint(44), 5: uint(2_000_000), 25: pool, 27: uint(7)}
	fx.addProposal(t, 0x03, 0, lcommon.GovActionTypeParameterChange,
		mustCbor(t, []any{0, nil, update, nil}), 100)
	fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 50)

	info, err := fx.adapter.GovernanceProposalParameters(ctx, GovActionRef{TxHash: fill32(0x03), Index: 0})
	require.NoError(t, err)
	assert.Equal(t, testGovActionID(t, 0x03, 0), info.ID)
	params := info.Parameters
	require.NotNil(t, params.MinFeeA)
	assert.Equal(t, uint64(44), *params.MinFeeA)
	require.NotNil(t, params.KeyDeposit)
	assert.Equal(t, "2000000", *params.KeyDeposit)
	require.NotNil(t, params.CommitteeMinSize)
	assert.Equal(t, "7", *params.CommitteeMinSize)
	require.NotNil(t, params.PvtMotionNoConfidence)
	assert.InDelta(t, 0.5, *params.PvtMotionNoConfidence, 1e-9)
	require.NotNil(t, params.PvtPPSecurityGroup)
	assert.InDelta(t, 0.6, *params.PvtPPSecurityGroup, 1e-9)
	assert.Nil(t, params.MinFeeB, "a parameter the update leaves alone is null")
	assert.Nil(t, params.DvtTreasuryWithdrawal)
	assert.Nil(t, params.Epoch, "db-sync records no epoch for proposal parameters")

	detail, err := fx.adapter.GovernanceProposal(ctx, GovActionRef{TxHash: fill32(0x03), Index: 0})
	require.NoError(t, err)
	assert.Contains(t, string(detail.Description), `"tag":"ParameterChange"`)
	assert.Contains(t, string(detail.Description), `"txFeePerByte":44`)

	_, err = fx.adapter.GovernanceProposalParameters(ctx, GovActionRef{TxHash: fill32(0x01), Index: 0})
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound, "an info action has no parameters")
	_, err = fx.adapter.GovernanceProposalParameters(ctx, GovActionRef{TxHash: fill32(0x99), Index: 0})
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound)
}

// A Dijkstra parameter change may set parameters that only Dijkstra defines
// (the endorser-block limits, keys 45-48). Blockfrost has no field for them,
// so they are omitted, while the parameters it does define are still filled.
func TestNodeAdapterGovernanceProposalParametersDijkstraOnlyKeys(t *testing.T) {
	t.Parallel()
	fx := &epochFixture{adapter: newDijkstraPParamsAdapter(t)}
	ctx := context.Background()
	update := map[uint]any{
		0:  uint(44),
		45: uint(600_000),
		46: uint(5_000_000),
		47: []uint64{1_440_000_000, 400_000_000_000},
		48: uint(8_000_000),
	}
	fx.addProposal(t, 0x03, 0, lcommon.GovActionTypeParameterChange,
		mustCbor(t, []any{0, nil, update, nil}), 100)
	ref := GovActionRef{TxHash: fill32(0x03), Index: 0}

	info, err := fx.adapter.GovernanceProposalParameters(ctx, ref)
	require.NoError(t, err)
	params := info.Parameters
	require.NotNil(t, params.MinFeeA)
	assert.Equal(t, uint64(44), *params.MinFeeA)
	assert.Nil(t, params.MaxBlockExMem, "endorser-block units are not block units")
	assert.Nil(t, params.MaxBlockSize)

	detail, err := fx.adapter.GovernanceProposal(ctx, ref)
	require.NoError(t, err)
	assert.Contains(t, string(detail.Description), `"tag":"ParameterChange"`)
	assert.Contains(t, string(detail.Description), `"txFeePerByte":44`)
}

func TestNodeAdapterGovernanceProposalMetadata(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 100)
	ref := GovActionRef{TxHash: fill32(0x01), Index: 0}

	_, err := fx.adapter.GovernanceProposalMetadata(ctx, ref)
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound, "no document has been fetched")

	meta := fx.adapter.db().Metadata()
	_, err = meta.EnsureOffchainMetadataPointers(ctx, time.Now(), nil)
	require.NoError(t, err)
	_, err = fx.adapter.GovernanceProposalMetadata(ctx, ref)
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound, "a pending document is not available")

	// A failed fetch is served with null content and Blockfrost's error
	// object, not as a missing document.
	setOffchain(t, fx.raw, models.OffchainMetadataSourceGovernanceProposal,
		proposal.AnchorURL, models.OffchainMetadataStatusFailed, "http status 404", nil)
	_, err = fx.raw.Exec(
		`UPDATE offchain_metadata SET last_http_status = 404 WHERE source_type = ? AND url = ?`,
		models.OffchainMetadataSourceGovernanceProposal, proposal.AnchorURL,
	)
	require.NoError(t, err)
	failed, err := fx.adapter.GovernanceProposalMetadata(ctx, ref)
	require.NoError(t, err)
	assert.Equal(t, testGovActionID(t, 0x01, 0), failed.ID)
	assert.Equal(t, proposal.AnchorURL, failed.URL)
	assert.Equal(t, hexOf(proposal.AnchorHash), failed.Hash)
	assert.Nil(t, failed.JSONMetadata)
	assert.Nil(t, failed.Bytes)
	require.NotNil(t, failed.Error)
	assert.Equal(t, "HTTP_RESPONSE_ERROR", failed.Error.Code)
	assert.Equal(t,
		"Error Offchain Voting Anchor: HTTP Response error from "+
			proposal.AnchorURL+` resulted in HTTP status code : 404 "Not Found"`,
		failed.Error.Message,
	)

	// A document that does not match the anchor's hash is a failed fetch
	// too: Blockfrost serves it with the HASH_MISMATCH error object.
	setOffchain(t, fx.raw, models.OffchainMetadataSourceGovernanceProposal,
		proposal.AnchorURL, models.OffchainMetadataStatusFailed,
		models.OffchainFetchErrHashMismatch, nil)
	mismatch, err := fx.adapter.GovernanceProposalMetadata(ctx, ref)
	require.NoError(t, err)
	assert.Nil(t, mismatch.Bytes)
	require.NotNil(t, mismatch.Error)
	assert.Equal(t, "HASH_MISMATCH", mismatch.Error.Code)

	content := []byte(`{"title":"x"}`)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceGovernanceProposal,
		proposal.AnchorURL, models.OffchainMetadataStatusFetched, "", content)
	info, err := fx.adapter.GovernanceProposalMetadata(ctx, ref)
	require.NoError(t, err)
	assert.Equal(t, proposal.AnchorURL, info.URL)
	assert.Equal(t, hexOf(proposal.AnchorHash), info.Hash)
	assert.JSONEq(t, string(content), string(info.JSONMetadata))
	require.NotNil(t, info.Bytes)
	assert.Equal(t, "\\x"+hexOf(content), *info.Bytes)
	assert.Nil(t, info.Error)
	assert.Equal(t, testGovActionID(t, 0x01, 0), info.ID)

	_, err = fx.adapter.GovernanceProposalMetadata(ctx, GovActionRef{TxHash: fill32(0x99), Index: 0})
	assert.ErrorIs(t, err, models.ErrGovernanceProposalNotFound)
}

// setOffchain records the outcome of fetching the off-chain document behind
// an on-chain pointer, directly in the cache table. The store's own update
// is an optimistic claim-and-release that only the fetcher drives.
func setOffchain(
	t *testing.T,
	raw *sql.DB,
	source string,
	url string,
	status string,
	lastError string,
	content []byte,
) {
	t.Helper()
	result, err := raw.Exec(
		`UPDATE offchain_metadata SET status = ?, last_error = ?, content = ?, body_hash = ? WHERE source_type = ? AND url = ?`,
		status, lastError, content, fill32(0x01), source, url,
	)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected, "the pointer row exists")
}

type votingTx struct {
	id byte
	tx *conway.ConwayTransaction
}

type votingBlock struct {
	number uint64
	txs    []votingTx
}

func voter(voterType uint8, key byte) *lcommon.Voter {
	return &lcommon.Voter{Type: voterType, Hash: [28]byte(bytes32of(28, key))}
}

func govID(t *testing.T, tx byte, index uint32) *lcommon.GovActionId {
	t.Helper()
	id, err := lcommon.NewGovActionId(fill32(tx), index)
	require.NoError(t, err)
	return &id
}

func procedures(votes ...any) lcommon.VotingProcedures {
	ret := lcommon.VotingProcedures{}
	for i := 0; i < len(votes); i += 3 {
		v := votes[i].(*lcommon.Voter)
		if ret[v] == nil {
			ret[v] = map[*lcommon.GovActionId]lcommon.VotingProcedure{}
		}
		procedure, ok := votes[i+2].(lcommon.VotingProcedure)
		if !ok {
			procedure = lcommon.VotingProcedure{Vote: votes[i+2].(uint8)}
		}
		ret[v][votes[i+1].(*lcommon.GovActionId)] = procedure
	}
	return ret
}

// anchored is a procedure carrying the anchor addVote records for a
// committee vote.
func anchored(vote uint8) lcommon.VotingProcedure {
	return lcommon.VotingProcedure{Vote: vote, Anchor: &lcommon.GovAnchor{
		Url: "https://example.com/vote.json", DataHash: [32]byte(fill32(0x6b)),
	}}
}

func newTx(id byte, valid bool, p lcommon.VotingProcedures) votingTx {
	tx := depositTestConwayTx(uint64(id), nil).(*conway.ConwayTransaction)
	tx.Body.TxVotingProcedures = p
	tx.TxIsValid = valid
	return votingTx{id: id, tx: tx}
}

// serveBlocks stores the Conway blocks that recorded the fixture's votes.
func serveBlocks(
	t *testing.T,
	fx *epochFixture,
	blocks map[uint64]*votingBlock,
) map[byte]string {
	t.Helper()
	db := fx.adapter.ledgerState.Database()
	hashes := make(map[byte]string)
	for _, slot := range slices.Sorted(maps.Keys(blocks)) {
		fixture := blocks[slot]
		txs := make([]lcommon.Transaction, 0, len(fixture.txs))
		for _, vote := range fixture.txs {
			txs = append(txs, vote.tx)
		}
		block, err := mockfixtures.NewBlockBuilder(
			gledger.GetEraById(uint8(conway.EraIdConway)),
		).
			WithSlot(slot).
			WithBlockNumber(fixture.number).
			WithTransactions(txs...).
			Build()
		require.NoError(t, err)
		require.NoError(t, db.BlockCreate(models.Block{
			ID:     fixture.number + database.BlockInitialIndex,
			Slot:   slot,
			Number: fixture.number,
			Hash:   block.Hash().Bytes(),
			Type:   gledger.BlockTypeConway,
			Cbor:   block.Cbor(),
		}, nil))
		for _, vote := range fixture.txs {
			hashes[vote.id] = vote.tx.Hash().String()
		}
	}
	return hashes
}

func (fx *epochFixture) addVote(
	t *testing.T,
	proposal *models.GovernanceProposal,
	voterType uint8,
	tag uint8,
	key byte,
	vote uint8,
	slot uint64,
	deleted bool,
) {
	t.Helper()
	updated := slot
	row := &models.GovernanceVote{
		ProposalID: proposal.ID, VoterType: voterType, VoterCredentialTag: tag,
		VoterCredential: bytes32of(28, key), Vote: vote,
		AddedSlot: slot, VoteUpdatedSlot: &updated,
	}
	if voterType == models.VoterTypeCC {
		row.AnchorURL, row.AnchorHash = "https://example.com/vote.json", fill32(0x6b)
	}
	require.NoError(t, fx.adapter.db().Metadata().SetGovernanceVote(row, nil))
	if deleted {
		_, err := fx.raw.Exec(`UPDATE governance_vote SET deleted_slot = ? WHERE id = ?`, slot+1, row.ID)
		require.NoError(t, err)
	}
}

func TestNodeAdapterGovernanceProposalVotes(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 2, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	other := fx.addProposal(t, 0x02, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 11)
	target := govID(t, 0x01, 2)
	elsewhere := govID(t, 0x02, 0)

	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	spo := voter(lcommon.VoterTypeStakingPoolKeyHash, 0xa1)
	cc := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0xcc)

	// Slot 100: the DRep votes in tx 0xa1 and again, changing its vote, in
	// tx 0xa2; an invalid tx 0xa3 names the same vote and must not count.
	// Slot 200: one tx carries three voters' procedures; each voter's index
	// counts only its own actions.
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 40, txs: []votingTx{
			newTx(0xa1, true, procedures(drep, target, uint8(0))),
			newTx(0xa2, true, procedures(drep, target, uint8(1))),
			newTx(0xa3, false, procedures(drep, target, uint8(2))),
		}},
		200: {number: 41, txs: []votingTx{
			newTx(0xb1, true, procedures(
				spo, target, uint8(2),
				drep, elsewhere, uint8(1),
				cc, target, anchored(1),
			)),
		}},
	})
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 100, false)
	fx.addVote(t, other, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 200, false)
	fx.addVote(t, proposal, models.VoterTypeSPO, 0, 0xa1, models.VoteAbstain, 200, false)
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0xcc, models.VoteYes, 200, true)

	ref := GovActionRef{TxHash: fill32(0x01), Index: 2}
	rows, total, err := fx.adapter.GovernanceProposalVotes(ctx, ref, asc)
	require.NoError(t, err)
	assert.Equal(t, 3, total, "the other proposal's vote is not listed")
	drepID, spoID := drep.String(), spo.String()
	require.Len(t, rows, 3)
	assert.Equal(t, GovernanceProposalVoteInfo{
		TxHash: hashes[0xa2], CertIndex: 0, VoterRole: "drep",
		Voter: drepID, Vote: "yes", Counted: true,
	}, rows[0], "the later transaction of the block set the stored value")
	// One transaction's casts follow the ledger's voter order, committee
	// before stake pool, not the order they were written in.
	assert.Equal(t, "constitutional_committee", rows[1].VoterRole)
	assert.Equal(t, 0, rows[1].CertIndex)
	assert.False(t, rows[1].Counted, "a deleted vote is no longer counted")
	assert.Equal(t, GovernanceProposalVoteInfo{
		TxHash: hashes[0xb1], CertIndex: 0, VoterRole: "spo",
		Voter: spoID, Vote: "abstain", Counted: true,
	}, rows[2], "the pool's only action in the transaction")

	rows, _, err = fx.adapter.GovernanceProposalVotes(ctx, ref, PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xb1], rows[0].TxHash)

	rows, _, err = fx.adapter.GovernanceProposalVotes(ctx, GovActionRef{TxHash: fill32(0x99), Index: 0}, asc)
	require.NoError(t, err)
	assert.Empty(t, rows)
}

// A vote whose casting transaction cannot be located is reported, never
// answered with a made-up transaction or silently dropped.
func TestNodeAdapterVotesReportUnrecoverableTransaction(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 100, false)
	ref := GovActionRef{TxHash: fill32(0x01), Index: 0}

	// No block is served for the slot.
	_, _, err := fx.adapter.GovernanceProposalVotes(ctx, ref, asc)
	assert.ErrorIs(t, err, ErrHistoryNotRetained)

	// The block is held but no valid transaction carries the vote.
	serveBlocks(t, fx, map[uint64]*votingBlock{100: {number: 1, txs: []votingTx{
		newTx(0xa1, true, procedures(voter(lcommon.VoterTypeDRepKeyHash, 0xee), govID(t, 0x01, 0), uint8(1))),
	}}})
	_, _, err = fx.adapter.GovernanceProposalVotes(ctx, ref, asc)
	assert.ErrorIs(t, err, ErrHistoryNotRetained)

}

// Only committee votes carry a block time, so a cast slot the node cannot
// convert to a time fails that list alone.
func TestNodeAdapterVotesConvertBlockTimeOnlyForCommitteeVotes(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	const farSlot = uint64(1) << 40
	_, err := fx.adapter.ledgerState.SlotToTime(farSlot)
	require.Error(t, err, "the slot must lie past the conversion horizon")
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	target := govID(t, 0x01, 0)
	serveBlocks(t, fx, map[uint64]*votingBlock{
		farSlot: {number: 9, txs: []votingTx{newTx(0xa1, true, procedures(
			voter(lcommon.VoterTypeDRepKeyHash, 0xd1), target, uint8(1),
			voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0xcc), target, anchored(1),
		))}},
	})
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, farSlot, false)
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0xcc, models.VoteYes, farSlot, false)

	rows, total, err := fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Len(t, rows, 2)

	_, _, err = fx.adapter.CommitteeVotes(ctx, nil, false, asc)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrHistoryNotRetained)
}

func TestNodeAdapterDRepVotesAndPoolVotes(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	first := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	second := fx.addProposal(t, 0x02, 3, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 11)
	poolID := fx.addPool(t, bytes32of(28, 0xa1), nil)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	script := voter(lcommon.VoterTypeDRepScriptHash, 0xd1)
	spo := voter(lcommon.VoterTypeStakingPoolKeyHash, 0xa1)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 1, txs: []votingTx{newTx(0xa1, true, procedures(drep, govID(t, 0x01, 0), uint8(1), spo, govID(t, 0x01, 0), uint8(0)))}},
		110: {number: 2, txs: []votingTx{newTx(0xa2, true, procedures(drep, govID(t, 0x02, 3), uint8(0), script, govID(t, 0x02, 3), uint8(1)))}},
	})
	fx.addVote(t, first, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 100, false)
	fx.addVote(t, first, models.VoterTypeSPO, 0, 0xa1, models.VoteNo, 100, false)
	fx.addVote(t, second, models.VoterTypeDRep, 0, 0xd1, models.VoteNo, 110, false)
	fx.addVote(t, second, models.VoterTypeDRep, 1, 0xd1, models.VoteYes, 110, false)
	require.NoError(t, fx.adapter.db().Metadata().CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), CredentialTag: 0, Active: true, AddedSlot: 5,
	}))

	credential := DRepCredential{ID: hexOf(bytes32of(28, 0xd1)), Hash: bytes32of(28, 0xd1)}
	rows, total, err := fx.adapter.DRepVotes(ctx, credential, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total, "the script DRep with the same hash is a different voter")
	assert.Equal(t, []DRepVoteInfo{
		{TxHash: hashes[0xa1], CertIndex: 0, ProposalID: testGovActionID(t, 0x01, 0), ProposalTxHash: hexOf(fill32(0x01)), ProposalCertIndex: 0, Vote: "yes"},
		{TxHash: hashes[0xa2], CertIndex: 0, ProposalID: testGovActionID(t, 0x02, 3), ProposalTxHash: hexOf(fill32(0x02)), ProposalCertIndex: 3, Vote: "no"},
	}, rows)

	_, _, err = fx.adapter.DRepVotes(ctx, DRepCredential{ID: "x", Hash: bytes32of(28, 0x99)}, asc)
	assert.ErrorIs(t, err, ErrDRepNotFound)
	predefined := uint64(models.DrepTypeAlwaysAbstain)
	rows, total, err = fx.adapter.DRepVotes(ctx, DRepCredential{ID: "drep_always_abstain", Predefined: &predefined}, asc)
	require.NoError(t, err)
	assert.Equal(t, 0, total)
	assert.Empty(t, rows)

	votes, total, err := fx.adapter.PoolVotes(ctx, poolID, asc)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Equal(t, []PoolVoteInfo{{TxHash: hashes[0xa1], CertIndex: 0, Vote: "no"}}, votes)
	_, _, err = fx.adapter.PoolVotes(ctx, "not-a-pool", asc)
	assert.ErrorIs(t, err, ErrInvalidPoolID)
}

func (fx *epochFixture) addDRepCert(
	t *testing.T,
	table string,
	credentialColumn string,
	tx byte,
	slot uint64,
	deposit any,
) {
	t.Helper()
	cert := fx.addCert(t, fill32(tx), slot, 0, int(tx))
	query := `INSERT INTO ` + table + ` (` + credentialColumn + `, credential_tag, certificate_id, added_slot`
	args := []any{bytes32of(28, 0xd1), 0, cert, slot}
	if deposit != nil {
		query += `, deposit_amount) VALUES (?, ?, ?, ?, ?)`
		args = append(args, deposit)
	} else {
		query += `) VALUES (?, ?, ?, ?)`
	}
	_, err := fx.raw.Exec(query, args...)
	require.NoError(t, err)
}

func TestNodeAdapterDRepUpdatesDelegatorsAndMetadata(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	meta := fx.adapter.db().Metadata()
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), CredentialTag: 0, Active: true, AddedSlot: 5,
		AnchorURL: "https://example.com/drep.json", AnchorHash: fill32(0x7d),
	}))
	credential := DRepCredential{ID: "drep1test", Hash: bytes32of(28, 0xd1)}

	fx.addDRepCert(t, "registration_drep", "drep_credential", 0xe1, 100, "500000000")
	fx.addDRepCert(t, "update_drep", "credential", 0xe2, 200, nil)
	fx.addDRepCert(t, "deregistration_drep", "drep_credential", 0xe3, 300, "500000000")
	deposit := "500000000"
	want := []DRepUpdateInfo{
		{TxHash: hexOf(fill32(0xe1)), CertIndex: 0xe1, Action: "registered", Deposit: &deposit},
		{TxHash: hexOf(fill32(0xe2)), CertIndex: 0xe2, Action: "updated"},
		// Blockfrost reports no deposit for a deregistration, though it
		// refunds one.
		{TxHash: hexOf(fill32(0xe3)), CertIndex: 0xe3, Action: "deregistered"},
	}
	rows, total, err := fx.adapter.DRepUpdates(ctx, credential, asc)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Equal(t, want, rows)
	rows, _, err = fx.adapter.DRepUpdates(ctx, credential, PaginationParams{Count: 2, Page: 1, Order: PaginationOrderDesc})
	require.NoError(t, err)
	assert.Equal(t, []DRepUpdateInfo{want[2], want[1]}, rows)
	_, _, err = fx.adapter.DRepUpdates(ctx, DRepCredential{ID: "x", Hash: bytes32of(28, 0x99)}, asc)
	assert.ErrorIs(t, err, ErrDRepNotFound)

	// Delegators: two accounts delegate to the DRep, one has since left, and a
	// third delegates to nobody.
	for _, delegator := range []struct {
		key     byte
		removed any
		stake   string
	}{{0x01, nil, "700"}, {0x02, nil, "200"}, {0x03, 150, "999"}} {
		_, err := fx.raw.Exec(
			`INSERT INTO drep_delegator (drep_credential_tag, drep_credential, stake_credential_tag, stake_credential, added_slot, removed_slot) VALUES (0, ?, 0, ?, ?, ?)`,
			bytes32of(28, 0xd1), bytes32of(28, delegator.key), 100+int(delegator.key), delegator.removed,
		)
		require.NoError(t, err)
		fx.addAccount(t, delegator.key)
		_, err = fx.raw.Exec(
			`UPDATE reward_live_stake SET total_stake = ?, registered = TRUE WHERE staking_key = ?`,
			delegator.stake, bytes32of(28, delegator.key),
		)
		require.NoError(t, err)
	}
	first, err := fx.adapter.stakeAddressFromTag(0, bytes32of(28, 0x01))
	require.NoError(t, err)
	second, err := fx.adapter.stakeAddressFromTag(0, bytes32of(28, 0x02))
	require.NoError(t, err)
	delegators, total, err := fx.adapter.DRepDelegators(ctx, credential, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, []DRepDelegatorInfo{{Address: first, Amount: "700"}, {Address: second, Amount: "200"}}, delegators)
	delegators, _, err = fx.adapter.DRepDelegators(ctx, credential, PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc})
	require.NoError(t, err)
	assert.Equal(t, []DRepDelegatorInfo{{Address: second, Amount: "200"}}, delegators)

	// An always-abstain delegation has no DRep row; its delegators come from
	// the accounts.
	_, err = fx.raw.Exec(`UPDATE account SET drep_type = 2, drep = NULL WHERE staking_key = ?`, bytes32of(28, 0x02))
	require.NoError(t, err)
	predefined := uint64(models.DrepTypeAlwaysAbstain)
	delegators, total, err = fx.adapter.DRepDelegators(ctx, DRepCredential{ID: "drep_always_abstain", Predefined: &predefined}, asc)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Equal(t, []DRepDelegatorInfo{{Address: second, Amount: "200"}}, delegators)

	// Metadata: no document yet, then a failed fetch, then a fetched one.
	info, err := fx.adapter.DRepMetadata(ctx, credential)
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/drep.json", info.URL)
	assert.Equal(t, hexOf(fill32(0x7d)), info.Hash)
	assert.Nil(t, info.Bytes)
	assert.Nil(t, info.Error)
	_, err = meta.EnsureOffchainMetadataPointers(ctx, time.Now(), nil)
	require.NoError(t, err)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrep, "https://example.com/drep.json",
		models.OffchainMetadataStatusFailed, models.OffchainFetchErrHashMismatch, nil)
	info, err = fx.adapter.DRepMetadata(ctx, credential)
	require.NoError(t, err)
	require.NotNil(t, info.Error)
	assert.Equal(t, "HASH_MISMATCH", info.Error.Code)
	assert.Nil(t, info.Bytes)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrep, "https://example.com/drep.json",
		models.OffchainMetadataStatusFailed, models.OffchainFetchErrBadContentTypePrefix+"text/html; charset=utf-8", nil)
	info, err = fx.adapter.DRepMetadata(ctx, credential)
	require.NoError(t, err)
	require.NotNil(t, info.Error)
	assert.Equal(t, "HTTP_RESPONSE_ERROR", info.Error.Code)
	assert.Equal(t,
		`Error Offchain Voting Anchor: HTTP Response error from https://example.com/drep.json: expected JSON, but got : "text/html; charset=utf-8"`,
		info.Error.Message)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrep, "https://example.com/drep.json",
		models.OffchainMetadataStatusFetched, "", []byte(`{"a":1}`))
	info, err = fx.adapter.DRepMetadata(ctx, credential)
	require.NoError(t, err)
	assert.Nil(t, info.Error)
	require.NotNil(t, info.Bytes)
	assert.Equal(t, "\\x"+hexOf([]byte(`{"a":1}`)), *info.Bytes)
	assert.JSONEq(t, `{"a":1}`, string(info.JSONMetadata))

	// A DRep that never carried an anchor has no metadata.
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{Credential: bytes32of(28, 0xd2), Active: true, AddedSlot: 6}))
	_, err = fx.adapter.DRepMetadata(ctx, DRepCredential{ID: "x", Hash: bytes32of(28, 0xd2)})
	assert.ErrorIs(t, err, ErrDRepNotFound)
}

func (fx *epochFixture) authorizeHot(t *testing.T, coldTag uint8, cold byte, hotTag uint8, hot byte, slot uint64) {
	t.Helper()
	_, err := fx.raw.Exec(
		`INSERT INTO auth_committee_hot (cold_credential_tag, cold_credential, hot_credential_tag, host_credential, certificate_id, added_slot) VALUES (?, ?, ?, ?, 0, ?)`,
		coldTag, bytes32of(28, cold), hotTag, bytes32of(28, hot), slot,
	)
	require.NoError(t, err)
}

func TestNodeAdapterGovernanceCommittee(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	meta := fx.adapter.db().Metadata()
	require.NoError(t, meta.SetCommitteeMembers([]*models.CommitteeMember{
		{ColdCredentialTag: 0, ColdCredHash: bytes32of(28, 0x0a), ExpiresEpoch: 500, AddedSlot: 10},
		{ColdCredentialTag: 1, ColdCredHash: bytes32of(28, 0x0b), ExpiresEpoch: 600, AddedSlot: 10},
		{ColdCredentialTag: 0, ColdCredHash: bytes32of(28, 0x0c), ExpiresEpoch: 700, AddedSlot: 10},
	}, nil))
	fx.authorizeHot(t, 0, 0x0a, 0, 0x1a, 20)
	fx.authorizeHot(t, 0, 0x0c, 1, 0x1c, 20)
	_, err := fx.raw.Exec(
		`INSERT INTO resign_committee_cold (cold_credential_tag, cold_credential, certificate_id, added_slot) VALUES (0, ?, 0, 30)`,
		bytes32of(28, 0x0c),
	)
	require.NoError(t, err)
	quorum := &types.Rat{Rat: big.NewRat(3, 5)}
	require.NoError(t, meta.SetCommitteeQuorum(quorum, 10, nil))
	proposal := fx.addProposal(t, 0x04, 1, lcommon.GovActionTypeUpdateCommittee, mustCbor(t, []any{4, nil, []any{}, map[int]int{}, cbor.Rat{Rat: big.NewRat(3, 5)}}), 10)
	epoch, slot := uint64(2), uint64(50)
	proposal.EnactedEpoch, proposal.EnactedSlot = &epoch, &slot
	proposal.RatifiedEpoch, proposal.RatifiedSlot = &epoch, &slot
	require.NoError(t, meta.SetGovernanceProposal(proposal, nil))

	info, err := fx.adapter.GovernanceCommittee(ctx)
	require.NoError(t, err)
	assert.False(t, info.IsDissolved)
	assert.Equal(t, uint64(3), info.QuorumNum)
	assert.Equal(t, uint64(5), info.QuorumDenom)
	require.NotNil(t, info.GovActionID)
	assert.Equal(t, testGovActionID(t, 0x04, 1), *info.GovActionID)
	assert.Equal(t, hexOf(fill32(0x04)), *info.ProposalTxHash)
	assert.Equal(t, 1, *info.ProposalIndex)
	require.Len(t, info.Members, 3)

	byCold := map[string]CommitteeMemberInfo{}
	for _, member := range info.Members {
		byCold[member.ColdHex] = member
	}
	authorized := byCold[hexOf(bytes32of(28, 0x0a))]
	assert.Equal(t, "authorized", authorized.Status)
	assert.Equal(t, uint64(500), authorized.ExpirationEpoch)
	assert.False(t, authorized.ColdHasScript)
	require.NotNil(t, authorized.HotID)
	assert.Equal(t, committeeCredentialID("cc_hot", false, bytes32of(28, 0x1a), false), *authorized.HotID)
	assert.Equal(t, hexOf(bytes32of(28, 0x1a)), *authorized.HotHex)
	assert.False(t, *authorized.HotHasScript)
	assert.Equal(t, committeeCredentialID("cc_cold", true, bytes32of(28, 0x0a), false), authorized.ColdID)

	unauthorized := byCold[hexOf(bytes32of(28, 0x0b))]
	assert.Equal(t, "not_authorized", unauthorized.Status)
	assert.True(t, unauthorized.ColdHasScript)
	assert.Nil(t, unauthorized.HotID)
	assert.Nil(t, unauthorized.HotHasScript)

	resigned := byCold[hexOf(bytes32of(28, 0x0c))]
	assert.Equal(t, "resigned", resigned.Status)
	assert.Nil(t, resigned.HotID, "a resigned member reports no hot key")

	// NoConfidence soft-deletes every member: the committee is dissolved.
	_, err = fx.raw.Exec(`UPDATE committee_member SET deleted_slot = 60`)
	require.NoError(t, err)
	info, err = fx.adapter.GovernanceCommittee(ctx)
	require.NoError(t, err)
	assert.True(t, info.IsDissolved)
	assert.Empty(t, info.Members)
}

// Preview's seated committee: cc_cold_hex and cc_hot_hex carry the raw
// 28-byte credential hash, while the bech32 IDs keep the CIP-129 header byte.
func TestNodeAdapterGovernanceCommitteeCredentialHexPreview(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	cold, err := hex.DecodeString("6a0cd9563908692460413e08bef26eda0265ec23868fd1560d5cd42f")
	require.NoError(t, err)
	hot, err := hex.DecodeString("3ecd2ec198f40aeb3348cdd7b6cc4986b893e99d4098663768f92f76")
	require.NoError(t, err)
	require.NoError(t, fx.adapter.db().Metadata().SetCommitteeMembers([]*models.CommitteeMember{
		{ColdCredentialTag: 1, ColdCredHash: cold, ExpiresEpoch: 1720, AddedSlot: 10},
	}, nil))
	_, err = fx.raw.Exec(
		`INSERT INTO auth_committee_hot (cold_credential_tag, cold_credential, hot_credential_tag, host_credential, certificate_id, added_slot) VALUES (1, ?, 1, ?, 0, 20)`,
		cold, hot,
	)
	require.NoError(t, err)

	info, err := fx.adapter.GovernanceCommittee(context.Background())
	require.NoError(t, err)
	require.Len(t, info.Members, 1)
	member := info.Members[0]
	assert.Equal(t, "cc_cold1zd4qek2k8yyxjfrqgylq30hjdmdqye0vywrgl52kp4wdgtc7h4max", member.ColdID)
	assert.Equal(t, "6a0cd9563908692460413e08bef26eda0265ec23868fd1560d5cd42f", member.ColdHex)
	require.NotNil(t, member.HotID)
	assert.Equal(t, "cc_hot1qvlv6tkpnr6q46enfrxa0dkvfxrt3ylfn4qfse3hdruj7as2x8xlw", *member.HotID)
	require.NotNil(t, member.HotHex)
	assert.Equal(t, "3ecd2ec198f40aeb3348cdd7b6cc4986b893e99d4098663768f92f76", *member.HotHex)
}

func TestNodeAdapterGovernanceCommitteeBeforeAnyChange(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	info, err := fx.adapter.GovernanceCommittee(context.Background())
	require.NoError(t, err)
	assert.False(t, info.IsDissolved, "a committee that was never seated is not dissolved")
	assert.Nil(t, info.GovActionID, "no action has changed the genesis committee")
	assert.Nil(t, info.ProposalTxHash)
	assert.Nil(t, info.ProposalIndex)
	assert.Empty(t, info.Members)
	assert.Positive(t, info.QuorumDenom, "the quorum falls back to a valid threshold")
}

func TestNodeAdapterCommitteeVotes(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	second := fx.addProposal(t, 0x02, 1, lcommon.GovActionTypeNoConfidence, mustCbor(t, []any{3, nil}), 11)
	// Cold member 0x0a rotated its hot key from 0x1a to 0x1b; 0x1c belongs to
	// another member.
	fx.authorizeHot(t, 0, 0x0a, 0, 0x1a, 20)
	fx.authorizeHot(t, 0, 0x0a, 0, 0x1b, 40)
	fx.authorizeHot(t, 0, 0x0c, 0, 0x1c, 20)
	hotA := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1a)
	hotB := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1b)
	hotC := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1c)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 7, txs: []votingTx{newTx(0xa1, true, procedures(hotA, govID(t, 0x01, 0), anchored(1)))}},
		200: {number: 8, txs: []votingTx{newTx(0xa2, true, procedures(hotB, govID(t, 0x02, 1), anchored(0)))}},
		300: {number: 9, txs: []votingTx{newTx(0xa3, true, procedures(hotC, govID(t, 0x01, 0), anchored(2)))}},
	})
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0x1a, models.VoteYes, 100, false)
	fx.addVote(t, second, models.VoterTypeCC, 0, 0x1b, models.VoteNo, 200, false)
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0x1c, models.VoteAbstain, 300, false)

	all, total, err := fx.adapter.CommitteeVotes(ctx, nil, false, asc)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, all, 3)
	url := "https://example.com/vote.json"
	anchorHash := hexOf(fill32(0x6b))
	slotTime, err := fx.adapter.ledgerState.SlotToTime(100)
	require.NoError(t, err)
	assert.Equal(t, CommitteeVoteInfo{
		TxHash:         hashes[0xa1],
		VoterHotID:     committeeCredentialID("cc_hot", false, bytes32of(28, 0x1a), false),
		ProposalID:     testGovActionID(t, 0x01, 0),
		ProposalTxHash: hexOf(fill32(0x01)),
		ProposalIndex:  0,
		GovernanceType: "info_action",
		Vote:           "yes",
		MetadataURL:    &url,
		MetadataHash:   &anchorHash,
		BlockHeight:    7,
		BlockTime:      slotTime.Unix(),
	}, all[0])
	assert.Equal(t, "no_confidence", all[1].GovernanceType)
	assert.Equal(t, "abstain", all[2].Vote)

	// A hot credential selects only its own votes.
	hot := &CommitteeCredentialRef{Hash: bytes32of(28, 0x1a)}
	rows, total, err := fx.adapter.CommitteeVotes(ctx, hot, false, asc)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xa1], rows[0].TxHash)

	// A cold credential aggregates its hot keys across the rotation.
	cold := &CommitteeCredentialRef{Hash: bytes32of(28, 0x0a)}
	rows, total, err = fx.adapter.CommitteeVotes(ctx, cold, true, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total, "votes of both hot keys, not the other member's")
	require.Len(t, rows, 2)
	assert.Equal(t, hashes[0xa1], rows[0].TxHash)
	assert.Equal(t, hashes[0xa2], rows[1].TxHash)

	// A cold credential that never authorized a hot key has cast nothing.
	rows, total, err = fx.adapter.CommitteeVotes(ctx, &CommitteeCredentialRef{Hash: bytes32of(28, 0x99)}, true, asc)
	require.NoError(t, err)
	assert.Equal(t, 0, total)
	assert.Empty(t, rows)
}

// A database that pruned a superseded hot-key authorization still holds the
// votes that key cast, but no cold credential they map to. A cold-credential
// list must report that history as unavailable rather than omit them.
func TestNodeAdapterCommitteeColdVotesRefusePrunedAuthorizations(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	// Hot key 0x1a's authorization by cold 0x0a was pruned; only 0x1b's
	// remains.
	fx.authorizeHot(t, 0, 0x0a, 0, 0x1b, 40)
	hotA := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1a)
	hotB := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1b)
	serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 7, txs: []votingTx{newTx(0xa1, true, procedures(hotA, govID(t, 0x01, 0), anchored(1)))}},
		200: {number: 8, txs: []votingTx{newTx(0xa2, true, procedures(hotB, govID(t, 0x01, 0), anchored(0)))}},
	})
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0x1a, models.VoteYes, 100, false)
	fx.addVote(t, proposal, models.VoterTypeCC, 0, 0x1b, models.VoteNo, 200, false)

	cold := &CommitteeCredentialRef{Hash: bytes32of(28, 0x0a)}
	_, _, err := fx.adapter.CommitteeVotes(ctx, cold, true, asc)
	assert.ErrorIs(t, err, ErrHistoryNotRetained)

	// Hot-credential and unfiltered lists do not depend on the mapping.
	rows, total, err := fx.adapter.CommitteeVotes(ctx, &CommitteeCredentialRef{Hash: bytes32of(28, 0x1a)}, false, asc)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Len(t, rows, 1)
	_, total, err = fx.adapter.CommitteeVotes(ctx, nil, false, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)

	// Once every vote maps to an authorization the cold list is complete.
	fx.authorizeHot(t, 0, 0x0a, 0, 0x1a, 20)
	_, total, err = fx.adapter.CommitteeVotes(ctx, cold, true, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
}

// Blockfrost's vote cert_index is db-sync's voting_procedure.index: the
// position of the governance action among one voter's procedures in the
// transaction, counted from 0 for each voter (db-sync numbers each voter's
// Map.toList separately), not a position across every voter of the
// transaction.
func TestNodeAdapterVoteCertIndexCountsPerVoter(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	first := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	second := fx.addProposal(t, 0x02, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 11)
	poolID := fx.addPool(t, bytes32of(28, 0xa1), nil)
	cc := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0xcc)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	spo := voter(lcommon.VoterTypeStakingPoolKeyHash, 0xa1)
	serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 1, txs: []votingTx{newTx(0xb1, true, procedures(
			spo, govID(t, 0x01, 0), uint8(0),
			drep, govID(t, 0x02, 0), uint8(1),
			cc, govID(t, 0x02, 0), uint8(1),
			drep, govID(t, 0x01, 0), uint8(0),
			cc, govID(t, 0x01, 0), uint8(0),
		))}},
	})
	fx.addVote(t, second, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 100, false)
	fx.addVote(t, first, models.VoterTypeSPO, 0, 0xa1, models.VoteNo, 100, false)

	rows, _, err := fx.adapter.GovernanceProposalVotes(ctx, GovActionRef{TxHash: fill32(0x02), Index: 0}, asc)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, 1, rows[0].CertIndex,
		"the DRep's second action; the committee member's votes do not count")

	votes, _, err := fx.adapter.PoolVotes(ctx, poolID, asc)
	require.NoError(t, err)
	require.Len(t, votes, 1)
	assert.Equal(t, 0, votes[0].CertIndex, "the pool's only action")
}

// A committee vote reports metadata only when it carries an anchor, whatever
// the hot credential's kind.
func TestNodeAdapterCommitteeVotesReportOnlyRecordedAnchors(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	script := voter(lcommon.VoterTypeConstitutionalCommitteeHotScriptHash, 0x1d)
	key := voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x1e)
	serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 1, txs: []votingTx{newTx(0xa1, true, procedures(script, govID(t, 0x01, 0), anchored(1)))}},
		200: {number: 2, txs: []votingTx{newTx(0xa2, true, procedures(key, govID(t, 0x01, 0), uint8(0)))}},
	})
	fx.addVote(t, proposal, models.VoterTypeCC, 1, 0x1d, models.VoteYes, 100, false)
	slot := uint64(200)
	require.NoError(t, fx.adapter.db().Metadata().SetGovernanceVote(&models.GovernanceVote{
		ProposalID: proposal.ID, VoterType: models.VoterTypeCC, VoterCredentialTag: 0,
		VoterCredential: bytes32of(28, 0x1e), Vote: models.VoteNo,
		AddedSlot: slot, VoteUpdatedSlot: &slot,
	}, nil))

	rows, total, err := fx.adapter.CommitteeVotes(ctx, nil, false, asc)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, rows, 2)
	require.NotNil(t, rows[0].MetadataURL, "a script hot credential's anchored vote")
	assert.Equal(t, "https://example.com/vote.json", *rows[0].MetadataURL)
	assert.Nil(t, rows[1].MetadataURL, "a vote without an anchor")
	assert.Nil(t, rows[1].MetadataHash)
}

// An update that sets cost models to an empty map still sets them; only an
// update that leaves them alone reports null.
func TestProposalParametersKeepEmptyCostModels(t *testing.T) {
	t.Parallel()
	decode := func(update map[uint]any) *conway.ConwayProtocolParameterUpdate {
		var ret conway.ConwayProtocolParameterUpdate
		_, err := cbor.Decode(mustCbor(t, update), &ret)
		require.NoError(t, err)
		return &ret
	}
	ret, err := proposalParameters(decode(map[uint]any{18: map[uint][]int64{}}))
	require.NoError(t, err)
	encoded, err := json.Marshal(ret)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"cost_models":{}`)

	ret, err = proposalParameters(decode(map[uint]any{0: uint(44)}))
	require.NoError(t, err)
	encoded, err = json.Marshal(ret)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"cost_models":null`)
}

// A Conway update carries one UTxO cost, coinsPerUTxOByte, which db-sync
// also records as min_utxo and coins_per_utxo_word.
func TestProposalParametersCoinsPerUtxoByte(t *testing.T) {
	t.Parallel()
	var update conway.ConwayProtocolParameterUpdate
	_, err := cbor.Decode(mustCbor(t, map[uint]any{17: uint64(6500)}), &update)
	require.NoError(t, err)
	ret, err := proposalParameters(&update)
	require.NoError(t, err)
	for name, got := range map[string]*string{
		"coins_per_utxo_size": ret.CoinsPerUtxoSize,
		"coins_per_utxo_word": ret.CoinsPerUtxoWord,
		"min_utxo":            ret.MinUtxo,
	} {
		require.NotNil(t, got, name)
		assert.Equal(t, "6500", *got, name)
	}
	assert.Nil(t, ret.Epoch)
}

// A member that re-authorizes on a schedule accumulates hot credentials
// without bound in API storage mode, so the cold-credential vote filter must
// not grow with them.
func TestNodeAdapterCommitteeVotesColdWithManyHotCredentials(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	const rotations = 1500
	stmt, err := fx.raw.Prepare(
		`INSERT INTO auth_committee_hot (cold_credential_tag, cold_credential, hot_credential_tag, host_credential, certificate_id, added_slot) VALUES (0, ?, 0, ?, 0, ?)`,
	)
	require.NoError(t, err)
	defer stmt.Close()
	cold := bytes32of(28, 0x0a)
	for i := range rotations {
		hot := bytes32of(28, 0x1a)
		hot[0], hot[1] = byte(i), byte(i>>8)
		_, err := stmt.Exec(cold, hot, 20+i)
		require.NoError(t, err)
	}
	last := bytes32of(28, 0x1a)
	lastIndex := rotations - 1
	last[0], last[1] = byte(lastIndex), byte(lastIndex>>8)
	hotVoter := &lcommon.Voter{Type: lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, Hash: [28]byte(last)}
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		5000: {number: 1, txs: []votingTx{newTx(0xa1, true, procedures(hotVoter, govID(t, 0x01, 0), uint8(1)))}},
	})
	slot := uint64(5000)
	require.NoError(t, fx.adapter.db().Metadata().SetGovernanceVote(&models.GovernanceVote{
		ProposalID: proposal.ID, VoterType: models.VoterTypeCC,
		VoterCredential: last, Vote: models.VoteYes,
		AddedSlot: slot, VoteUpdatedSlot: &slot,
	}, nil))

	rows, total, err := fx.adapter.CommitteeVotes(
		context.Background(), &CommitteeCredentialRef{Hash: cold}, true, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xa1], rows[0].TxHash)
}

// A revote keeps the earlier cast: every cast is listed with its own
// transaction, including two in one block, and only the latest counts.
func TestNodeAdapterVotesListEveryCast(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	// The blocks hold no transactions: a recorded cast is located by its
	// stored position alone.
	serveBlocks(t, fx, map[uint64]*votingBlock{100: {number: 40}, 200: {number: 41}})
	cast := func(vote uint8, slot uint64, tx byte, index uint32) {
		t.Helper()
		updated := slot
		require.NoError(t, fx.adapter.db().Metadata().SetGovernanceVote(
			&models.GovernanceVote{
				ProposalID: proposal.ID, VoterType: models.VoterTypeDRep,
				VoterCredential: bytes32of(28, 0xd1), Vote: vote,
				AddedSlot: slot, VoteUpdatedSlot: &updated,
				CastTxHash: fill32(tx), CastCertIndex: index,
			}, nil))
	}
	cast(models.VoteNo, 100, 0xa1, 1)
	cast(models.VoteYes, 200, 0xb1, 0)
	cast(models.VoteYes, 200, 0xb2, 2)

	drepID := voter(lcommon.VoterTypeDRepKeyHash, 0xd1).String()
	rows, total, err := fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Equal(t, []GovernanceProposalVoteInfo{
		{TxHash: hexOf(fill32(0xa1)), CertIndex: 1, VoterRole: "drep", Voter: drepID, Vote: "no"},
		{TxHash: hexOf(fill32(0xb1)), CertIndex: 0, VoterRole: "drep", Voter: drepID, Vote: "yes"},
		{TxHash: hexOf(fill32(0xb2)), CertIndex: 2, VoterRole: "drep", Voter: drepID, Vote: "yes", Counted: true},
	}, rows)

	require.NoError(t, fx.adapter.db().Metadata().CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), CredentialTag: 0, Active: true, AddedSlot: 5,
	}))
	drepVotes, total, err := fx.adapter.DRepVotes(
		ctx,
		DRepCredential{ID: hexOf(bytes32of(28, 0xd1)), Hash: bytes32of(28, 0xd1)},
		asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, drepVotes, 3)
	assert.Equal(t, "no", drepVotes[0].Vote)
	assert.Equal(t, hexOf(fill32(0xb2)), drepVotes[2].TxHash)
}

// History recorded before casts kept their position holds one entry per
// change of value, so two casts in one block are matched to their own
// transactions, and a block's first cast repeating the earlier value is the
// one left unrecorded.
func TestNodeAdapterVotesMatchUnpositionedCastsInOneBlock(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	target := govID(t, 0x01, 0)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 40, txs: []votingTx{
			newTx(0xa1, true, procedures(drep, target, uint8(models.VoteNo))),
			newTx(0xa2, true, procedures(drep, target, uint8(models.VoteYes))),
			newTx(0xa3, true, procedures(drep, target, uint8(models.VoteYes))),
		}},
		200: {number: 41, txs: []votingTx{
			newTx(0xb1, true, procedures(drep, target, uint8(models.VoteYes))),
			newTx(0xb2, true, procedures(drep, target, uint8(models.VoteAbstain))),
		}},
	})
	for _, cast := range []struct {
		vote uint8
		slot uint64
	}{
		{models.VoteNo, 100},
		{models.VoteYes, 100},
		{models.VoteYes, 100},
		{models.VoteYes, 200},
		{models.VoteAbstain, 200},
	} {
		fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, cast.vote, cast.slot, false)
	}

	drepID := drep.String()
	rows, total, err := fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 3, total, "only changes of value were recorded")
	assert.Equal(t, []GovernanceProposalVoteInfo{
		{TxHash: hashes[0xa1], VoterRole: "drep", Voter: drepID, Vote: "no"},
		{TxHash: hashes[0xa2], VoterRole: "drep", Voter: drepID, Vote: "yes"},
		{TxHash: hashes[0xb2], VoterRole: "drep", Voter: drepID, Vote: "abstain", Counted: true},
	}, rows)

	// A page holding only part of a slot's entries still places each one.
	rows, _, err = fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0},
		PaginationParams{Count: 1, Page: 2, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xa2], rows[0].TxHash)

	// An entry its block cannot account for is not retained, not guessed.
	serveBlocks(t, fx, map[uint64]*votingBlock{
		300: {number: 42, txs: []votingTx{
			newTx(0xc1, true, procedures(
				voter(lcommon.VoterTypeDRepKeyHash, 0xee), target, uint8(models.VoteYes),
			)),
		}},
	})
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 300, false)
	_, _, err = fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	assert.ErrorIs(t, err, ErrHistoryNotRetained)
}

func TestNodeAdapterVotesListLegacySameBlockCasts(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteNo, 100, false)
	fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, models.VoteYes, 100, false)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	action := govID(t, 0x01, 0)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 40, txs: []votingTx{
			newTx(0xa1, true, procedures(drep, action, uint8(models.VoteNo))),
			newTx(0xb1, true, procedures(drep, action, uint8(models.VoteYes))),
		}},
	})

	rows, total, err := fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, rows, 2)
	assert.Equal(t, hashes[0xa1], rows[0].TxHash)
	assert.Equal(t, "no", rows[0].Vote)
	assert.Equal(t, hashes[0xb1], rows[1].TxHash)
	assert.Equal(t, "yes", rows[1].Vote)
}

// A value repeated within one block is told apart by recording order: no,
// yes, no in one block records three entries, each its own transaction.
func TestNodeAdapterVotesMatchRepeatedUnpositionedValues(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	action := govID(t, 0x01, 0)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 40, txs: []votingTx{
			newTx(0xa1, true, procedures(drep, action, uint8(models.VoteNo))),
			newTx(0xa2, true, procedures(drep, action, uint8(models.VoteYes))),
			newTx(0xa3, true, procedures(drep, action, uint8(models.VoteNo))),
		}},
	})
	for _, vote := range []uint8{models.VoteNo, models.VoteYes, models.VoteNo} {
		fx.addVote(t, proposal, models.VoterTypeDRep, 0, 0xd1, vote, 100, false)
	}
	ref := GovActionRef{TxHash: fill32(0x01), Index: 0}
	rows, total, err := fx.adapter.GovernanceProposalVotes(ctx, ref, asc)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	require.Len(t, rows, 3)
	for i, tx := range []byte{0xa1, 0xa2, 0xa3} {
		assert.Equal(t, hashes[tx], rows[i].TxHash, "row %d", i)
	}
	assert.Equal(t, "no", rows[0].Vote)
	assert.True(t, rows[2].Counted)

	rows, _, err = fx.adapter.GovernanceProposalVotes(ctx, ref, PaginationParams{
		Count: 1, Page: 1, Order: PaginationOrderAsc,
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xa1], rows[0].TxHash,
		"the first no, alone on its page")
}

// Migration v22 seeded one history entry per vote that predated it, holding
// the vote's value current at the upgrade rather than each change in its last
// block. That seed lands on the block's last run; the earlier casts it never
// recorded are not listed.
func TestNodeAdapterVotesMatchV22SeededHistory(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	action := govID(t, 0x01, 0)
	hashes := serveBlocks(t, fx, map[uint64]*votingBlock{
		100: {number: 40, txs: []votingTx{
			newTx(0xa1, true, procedures(drep, action, uint8(models.VoteNo))),
			newTx(0xa2, true, procedures(drep, action, uint8(models.VoteYes))),
			newTx(0xa3, true, procedures(drep, action, uint8(models.VoteNo))),
		}},
	})
	// The vote as a pre-v22 node left it, then the row v22's backfill
	// inserts from it.
	result, err := fx.raw.Exec(`
INSERT INTO governance_vote (
    proposal_id, voter_type, voter_credential_tag, voter_credential, vote,
    added_slot, vote_updated_slot
) VALUES (?, ?, 0, ?, ?, 100, 100)`,
		proposal.ID, models.VoterTypeDRep, bytes32of(28, 0xd1), models.VoteNo,
	)
	require.NoError(t, err)
	voteID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = fx.raw.Exec(`
INSERT INTO governance_vote_history (
    vote_id, transition_slot, vote, anchor_url, anchor_hash
)
SELECT id, COALESCE(vote_updated_slot, added_slot), vote, anchor_url,
    anchor_hash
FROM governance_vote WHERE id = ?`, voteID)
	require.NoError(t, err)

	rows, total, err := fx.adapter.GovernanceProposalVotes(
		ctx, GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	assert.Equal(t, hashes[0xa3], rows[0].TxHash)
	assert.Equal(t, "no", rows[0].Vote)
	assert.True(t, rows[0].Counted)
}

// A v22 seed copies the vote's state after its last cast, so it lands on the
// block's final cast even when that cast repeats the value before it. A seed
// is recognised by its block holding more than one run, or by sitting after
// the vote's first block; a single repeated run in the vote's first block fits
// a first-cast transition entry as well, and is not retained.
func TestNodeAdapterVotesResolveV22SeedToFinalCast(t *testing.T) {
	t.Parallel()
	drep := voter(lcommon.VoterTypeDRepKeyHash, 0xd1)
	for _, tc := range []struct {
		name      string
		votes     []uint8
		addedSlot uint64
		seed      uint8
		want      byte
	}{
		{"repeated final value", []uint8{models.VoteNo, models.VoteYes, models.VoteNo, models.VoteNo}, 100, models.VoteNo, 0xa4},
		{"cast again after its first block", []uint8{models.VoteYes, models.VoteYes}, 50, models.VoteYes, 0xa2},
		{"one run in its first block", []uint8{models.VoteYes, models.VoteYes}, 100, models.VoteYes, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := newEpochFixture(t)
			proposal := fx.addProposal(t, 0x01, 0, lcommon.GovActionTypeInfo, []byte{0x81, 0x06}, 10)
			action := govID(t, 0x01, 0)
			txs := make([]votingTx, 0, len(tc.votes))
			for i, vote := range tc.votes {
				txs = append(txs, newTx(0xa1+byte(i), true, procedures(drep, action, vote)))
			}
			hashes := serveBlocks(t, fx, map[uint64]*votingBlock{100: {number: 40, txs: txs}})
			result, err := fx.raw.Exec(`
INSERT INTO governance_vote (
    proposal_id, voter_type, voter_credential_tag, voter_credential, vote,
    added_slot, vote_updated_slot
) VALUES (?, ?, 0, ?, ?, ?, 100)`,
				proposal.ID, models.VoterTypeDRep, bytes32of(28, 0xd1), tc.seed,
				tc.addedSlot,
			)
			require.NoError(t, err)
			voteID, err := result.LastInsertId()
			require.NoError(t, err)
			_, err = fx.raw.Exec(`
INSERT INTO governance_vote_history (
    vote_id, transition_slot, vote, anchor_url, anchor_hash
)
SELECT id, COALESCE(vote_updated_slot, added_slot), vote, anchor_url,
    anchor_hash
FROM governance_vote WHERE id = ?`, voteID)
			require.NoError(t, err)

			rows, _, err := fx.adapter.GovernanceProposalVotes(
				context.Background(), GovActionRef{TxHash: fill32(0x01), Index: 0}, asc,
			)
			if tc.want == 0 {
				require.ErrorIs(t, err, ErrHistoryNotRetained)
				return
			}
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, hashes[tc.want], rows[0].TxHash)
		})
	}
}

// A credential that was delegated to but never registered has no drep row.
// It is served, as Blockfrost serves it, under the credential type the
// delegation named, but not as active: the ledger never registered it.
func TestNodeAdapterDRepDelegatedButNeverRegistered(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	hash := bytes32of(28, 0xd5)
	_, err := fx.raw.Exec(
		`INSERT INTO stake_vote_delegation (staking_key, credential_tag, drep, drep_type, added_slot) VALUES (?, 0, ?, 1, 100)`,
		bytes32of(28, 0x01), hash,
	)
	require.NoError(t, err)

	legacy := DRepCredential{ID: "drep1legacy", Hash: hash}
	info, err := fx.adapter.DRep(ctx, legacy)
	require.NoError(t, err)
	assert.Equal(t, DRepInfo{
		DRepID: "drep1legacy", Hex: hexOf(hash), Amount: "0",
		HasScript: true,
	}, info)
	info, err = fx.adapter.DRep(ctx, DRepCredential{
		ID: "drep1cip129", Hash: hash, CIP129: true,
		CredentialTagKnown: true, HasScript: true,
	})
	require.NoError(t, err)
	assert.Equal(t, "23"+hexOf(hash), info.Hex)
	_, err = fx.adapter.DRep(ctx, DRepCredential{
		ID: "x", Hash: hash, CredentialTagKnown: true,
	})
	assert.ErrorIs(t, err, ErrDRepNotFound, "the key DRep with this hash was never named")

	updates, total, err := fx.adapter.DRepUpdates(ctx, legacy, asc)
	require.NoError(t, err)
	assert.Equal(t, 0, total)
	assert.Empty(t, updates)
	votes, total, err := fx.adapter.DRepVotes(ctx, legacy, asc)
	require.NoError(t, err)
	assert.Equal(t, 0, total)
	assert.Empty(t, votes)
	_, err = fx.adapter.DRepMetadata(ctx, legacy)
	assert.ErrorIs(t, err, ErrDRepNotFound)
	delegators, total, err := fx.adapter.DRepDelegators(
		ctx, legacy, asc,
	)
	require.NoError(t, err)
	assert.Equal(t, 0, total)
	assert.Empty(t, delegators)

	keyHash := bytes32of(28, 0xd6)
	_, err = fx.raw.Exec(
		`INSERT INTO vote_delegation (staking_key, credential_tag, drep, drep_type, added_slot) VALUES (?, 0, ?, 0, 100)`,
		bytes32of(28, 0x02), keyHash,
	)
	require.NoError(t, err)
	info, err = fx.adapter.DRep(ctx, DRepCredential{ID: "drep1key", Hash: keyHash})
	require.NoError(t, err)
	assert.Equal(t, DRepInfo{
		DRepID: "drep1key", Hex: hexOf(keyHash), Amount: "0",
	}, info)
	info, err = fx.adapter.DRep(ctx, DRepCredential{
		ID: "drep1keycip129", Hash: keyHash, CIP129: true,
		CredentialTagKnown: true,
	})
	require.NoError(t, err)
	assert.Equal(t, "22"+hexOf(keyHash), info.Hex)
	assert.False(t, info.HasScript)
	_, err = fx.adapter.DRep(ctx, DRepCredential{
		ID: "x", Hash: keyHash, CredentialTagKnown: true, HasScript: true,
	})
	assert.ErrorIs(t, err, ErrDRepNotFound, "the script DRep with this hash was never named")
}

// A DRep that registered and later retired keeps its registration epoch as
// active_epoch, while last_active_epoch is the epoch it retired in.
func TestNodeAdapterDRepRetiredKeepsRegistrationEpoch(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	meta := fx.adapter.db().Metadata()
	// Registered in epoch 0 (slot 100), retired in epoch 1 (slot 100000).
	fx.addDRepCert(t, "registration_drep", "drep_credential", 0xe1, 100, "500000000")
	fx.addDRepCert(t, "deregistration_drep", "drep_credential", 0xe3, 100000, "500000000")
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), Active: false, AddedSlot: 100000,
	}))
	registration, err := fx.adapter.ledgerState.SlotToEpoch(100)
	require.NoError(t, err)
	retirement, err := fx.adapter.ledgerState.SlotToEpoch(100000)
	require.NoError(t, err)
	require.Less(t, registration.EpochId, retirement.EpochId)

	info, err := fx.adapter.DRep(ctx, DRepCredential{ID: "drep1retired", Hash: bytes32of(28, 0xd1)})
	require.NoError(t, err)
	assert.True(t, info.Retired)
	assert.False(t, info.Active)
	require.NotNil(t, info.ActiveEpoch)
	assert.Equal(t, registration.EpochId, *info.ActiveEpoch)
	require.NotNil(t, info.LastActiveEpoch)
	assert.Equal(t, retirement.EpochId, *info.LastActiveEpoch)
}

// A DRep made inactive without a deregistration certificate, as Mithril
// catch-up reconciliation does, has no retirement epoch: its drep row's
// added_slot is its last registration or update, not a retirement.
func TestNodeAdapterDRepDeactivatedWithoutCertificate(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	meta := fx.adapter.db().Metadata()
	// Registered in epoch 0 (slot 100), updated in epoch 1 (slot 100000),
	// then deactivated with no deregistration certificate.
	fx.addDRepCert(t, "registration_drep", "drep_credential", 0xe1, 100, "500000000")
	fx.addDRepCert(t, "update_drep", "credential", 0xe2, 100000, nil)
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), Active: false, AddedSlot: 100000,
	}))
	registration, err := fx.adapter.ledgerState.SlotToEpoch(100)
	require.NoError(t, err)
	update, err := fx.adapter.ledgerState.SlotToEpoch(100000)
	require.NoError(t, err)
	require.Less(t, registration.EpochId, update.EpochId)

	info, err := fx.adapter.DRep(ctx, DRepCredential{ID: "drep1inactive", Hash: bytes32of(28, 0xd1)})
	require.NoError(t, err)
	assert.True(t, info.Retired)
	require.NotNil(t, info.LastActiveEpoch)
	assert.Equal(t, registration.EpochId, *info.LastActiveEpoch,
		"the update slot is not a retirement")

	items, _, err := fx.adapter.DReps(ctx, DRepListParams{
		Pagination: PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	})
	require.NoError(t, err)
	var found bool
	for _, item := range items {
		if item.Hex != hexOf(append([]byte{cip129DRepHeader(false)}, bytes32of(28, 0xd1)...)) {
			continue
		}
		found = true
		require.NotNil(t, item.LastActiveEpoch)
		assert.Equal(t, registration.EpochId, *item.LastActiveEpoch)
	}
	assert.True(t, found)
}

// setDRepCertAnchor gives the DRep certificate at slot in table an anchor.
func setDRepCertAnchor(
	t *testing.T,
	raw *sql.DB,
	table string,
	slot uint64,
	url string,
	hash []byte,
) {
	t.Helper()
	result, err := raw.Exec(
		`UPDATE `+table+` SET anchor_url = ?, anchor_hash = ? WHERE added_slot = ?`,
		url, hash, slot,
	)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected, "the certificate row exists")
}

func TestNodeAdapterDRepMetadataFromCertificatesAndSiblingSources(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	meta := fx.adapter.db().Metadata()

	// A retired DRep: the ledger row keeps no anchor, while its update
	// certificate carried the anchor in force when it retired.
	const retiredURL = "https://example.com/retired.json"
	retiredDoc := []byte(`{"retired":true}`)
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd1), Active: false, AddedSlot: 300,
	}))
	fx.addDRepCert(t, "registration_drep", "drep_credential", 0xe1, 100, "500000000")
	setDRepCertAnchor(t, fx.raw, "registration_drep", 100,
		"https://example.com/first.json", fill32(0x71))
	fx.addDRepCert(t, "update_drep", "credential", 0xe2, 200, nil)
	setDRepCertAnchor(t, fx.raw, "update_drep", 200, retiredURL, fill32(0x72))
	fx.addDRepCert(t, "deregistration_drep", "drep_credential", 0xe3, 300, "500000000")

	// An active DRep whose document was fetched under its registration
	// certificate, while the same anchor's drep-source row failed.
	const activeURL = "https://example.com/active.json"
	activeDoc := []byte(`{"active":true}`)
	require.NoError(t, meta.CreateDrep(nil, &models.Drep{
		Credential: bytes32of(28, 0xd4), Active: true, AddedSlot: 400,
		AnchorURL: activeURL, AnchorHash: fill32(0x74),
	}))
	cert := fx.addCert(t, fill32(0xe4), 400, 0, 0xe4)
	_, err := fx.raw.Exec(
		`INSERT INTO registration_drep (drep_credential, credential_tag, certificate_id, added_slot, anchor_url, anchor_hash) VALUES (?, 0, ?, 400, ?, ?)`,
		bytes32of(28, 0xd4), cert, activeURL, fill32(0x74),
	)
	require.NoError(t, err)

	_, err = meta.EnsureOffchainMetadataPointers(ctx, time.Now(), nil)
	require.NoError(t, err)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrepUpdate, retiredURL,
		models.OffchainMetadataStatusFetched, "", retiredDoc)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrep, activeURL,
		models.OffchainMetadataStatusFailed, models.OffchainFetchErrHashMismatch, nil)
	setOffchain(t, fx.raw, models.OffchainMetadataSourceDrepRegistration, activeURL,
		models.OffchainMetadataStatusFetched, "", activeDoc)

	retired, err := fx.adapter.DRepMetadata(ctx, DRepCredential{ID: "retired", Hash: bytes32of(28, 0xd1)})
	require.NoError(t, err)
	assert.Equal(t, retiredURL, retired.URL)
	assert.Equal(t, hexOf(fill32(0x72)), retired.Hash)
	assert.Nil(t, retired.Error)
	require.NotNil(t, retired.Bytes)
	assert.Equal(t, "\\x"+hexOf(retiredDoc), *retired.Bytes)

	active, err := fx.adapter.DRepMetadata(ctx, DRepCredential{ID: "active", Hash: bytes32of(28, 0xd4)})
	require.NoError(t, err)
	assert.Nil(t, active.Error, "a fetched copy outranks the failed one")
	require.NotNil(t, active.Bytes)
	assert.Equal(t, "\\x"+hexOf(activeDoc), *active.Bytes)

	items, _, err := fx.adapter.DReps(ctx, DRepListParams{
		Pagination: PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	})
	require.NoError(t, err)
	byHex := map[string]*DRepMetadataInfo{}
	for _, item := range items {
		byHex[item.Hex] = item.Metadata
	}
	retiredItem := byHex[hexOf(append([]byte{cip129DRepHeader(false)}, bytes32of(28, 0xd1)...))]
	require.NotNil(t, retiredItem)
	assert.Equal(t, retiredURL, retiredItem.URL)
	assert.JSONEq(t, string(retiredDoc), string(retiredItem.JSONMetadata))
	activeItem := byHex[hexOf(append([]byte{cip129DRepHeader(false)}, bytes32of(28, 0xd4)...))]
	require.NotNil(t, activeItem)
	assert.Equal(t, activeURL, activeItem.URL)
	assert.JSONEq(t, string(activeDoc), string(activeItem.JSONMetadata))
}

// The voter id carries the CIP-129 header of the credential: 0x22/0x23 for a
// DRep key/script hash and 0x02/0x03 for a committee hot key/script hash. The
// script cases are Preprod voters as live Blockfrost renders them.
func TestVoterIDCIP129Header(t *testing.T) {
	t.Parallel()
	drepScript, err := hex.DecodeString("763ef75661f0cd8c8fa159a79d79bfe8f9a76878bdaaff700598ee0e")
	require.NoError(t, err)
	ccScript, err := hex.DecodeString("e3a4c41d67592a1b8d87c62e5c5d73f7e8db836171945412d13f40f8")
	require.NoError(t, err)
	row := func(voterType, tag uint8, credential []byte) models.GovernanceVoteRow {
		return models.GovernanceVoteRow{Vote: models.GovernanceVote{
			VoterType: voterType, VoterCredentialTag: tag, VoterCredential: credential,
		}}
	}
	keyID := func(hrp string, header byte, credential []byte) string {
		id, err := bech32EncodeData(hrp, append([]byte{header}, credential...))
		require.NoError(t, err)
		return id
	}
	for _, tc := range []struct {
		name string
		row  models.GovernanceVoteRow
		want string
	}{
		{"drep script", row(models.VoterTypeDRep, 1, drepScript),
			"drep1ydmraa6kv8cvmry059v608tehl50nfmg0z764lmsqkvwurs40sw2z"},
		{"cc hot script", row(models.VoterTypeCC, 1, ccScript),
			"cc_hot1q036f3qavavj5xudslrzuhzaw0m73kurv9ceg4qj6yl5p7qf4a3gz"},
		{"drep key", row(models.VoterTypeDRep, 0, drepScript), keyID("drep", 0x22, drepScript)},
		{"cc hot key", row(models.VoterTypeCC, 0, ccScript), keyID("cc_hot", 0x02, ccScript)},
	} {
		got, err := voterID(tc.row)
		require.NoError(t, err, tc.name)
		assert.Equal(t, tc.want, got, tc.name)
	}
}
