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

package sqlstore

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// TestGetGovernanceVotesPage_LedgerVoterOrder lists the casts of one slot in
// db-sync's order: by the transaction's position in its block, then by the
// ledger's voter order (committee before DRep before stake pool, a script
// credential before a key, then hash bytes), whatever order they were written
// in. A cast journaled without its transaction sorts before the located
// casts, including those of block index 0. The two DRep votes are Preview transaction 57806657…'s on proposal
// 56348457…#0, which Blockfrost lists e11ab000… first.
func TestGetGovernanceVotesPage_LedgerVoterOrder(t *testing.T) {
	t.Parallel()
	testVotesPageLedgerVoterOrder(t, newMigratedTestStore(t))
}

func testVotesPageLedgerVoterOrder(t *testing.T, store *Store) {
	t.Helper()
	mustHex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		require.NoError(t, err)
		return b
	}
	const slot = uint64(124039523)
	proposal := &models.GovernanceProposal{
		TxHash: mustHex(
			"5634845753337bc2bd7c3146c65a30940a9f2f80da84be388142fb941dec41e5",
		),
		ActionType:    6,
		ExpiresEpoch:  1000,
		AnchorHash:    bytes.Repeat([]byte{0x01}, 32),
		ReturnAddress: append([]byte{0xe0}, bytes.Repeat([]byte{0x02}, 28)...),
		GovActionCbor: []byte{0x81, 0x06},
		AddedSlot:     slot - 1000,
	}
	require.NoError(t, store.SetGovernanceProposal(proposal, nil))

	firstTx := mustHex(
		"578066572d2caf7108e35e46e0f8fa97655cf1753aaf1b19ef05abfc921f732a",
	)
	secondTx := bytes.Repeat([]byte{0x03}, 32)
	transaction := store.dialect.QuoteIdentifier("transaction")
	for blockIndex, hash := range [][]byte{firstTx, secondTx} {
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(
				"INSERT INTO "+transaction+" (hash) VALUES (?)",
			),
			hash,
		)
		require.NoError(t, err)
		var id int64
		require.NoError(t, store.writeDB.QueryRow(
			store.dialect.Rebind(
				"SELECT id FROM "+transaction+" WHERE hash = ?",
			),
			hash,
		).Scan(&id))
		_, err = store.writeDB.Exec(
			store.dialect.Rebind(
				"INSERT INTO applied_transaction (tx_id,slot,block_index,valid) VALUES (?,?,?,?)",
			),
			id, slot, blockIndex, true,
		)
		require.NoError(t, err)
	}

	drepA := mustHex("e8cfbc95aca05eb2591f0bb6a9121354e318194e6210a2c892764608")
	drepB := mustHex("e11ab0000138456d2f71e127992503df016c33b5728903956bae0d6b")
	committeeKey := bytes.Repeat([]byte{0x00}, 28)
	laterCommitteeKey := bytes.Repeat([]byte{0x01}, 28)
	committeeScript := bytes.Repeat([]byte{0xff}, 28)
	pool := bytes.Repeat([]byte{0x00}, 28)
	legacyCommitteeKey := bytes.Repeat([]byte{0x02}, 28)
	// Written in an order that matches neither the ledger nor the block.
	for _, cast := range []struct {
		voterType uint8
		tag       uint8
		cred      []byte
		tx        []byte
	}{
		{models.VoterTypeCC, 0, committeeKey, secondTx},
		{models.VoterTypeSPO, 0, pool, firstTx},
		{models.VoterTypeDRep, 0, drepA, firstTx},
		{models.VoterTypeDRep, 0, drepB, firstTx},
		{models.VoterTypeCC, 0, laterCommitteeKey, firstTx},
		{models.VoterTypeCC, 1, committeeScript, firstTx},
		{models.VoterTypeCC, 0, legacyCommitteeKey, nil},
	} {
		require.NoError(t, store.SetGovernanceVote(&models.GovernanceVote{
			ProposalID:         proposal.ID,
			VoterType:          cast.voterType,
			VoterCredentialTag: cast.tag,
			VoterCredential:    cast.cred,
			Vote:               models.VoteYes,
			AddedSlot:          slot,
			CastTxHash:         cast.tx,
		}, nil))
	}

	type voter struct {
		voterType uint8
		cred      []byte
	}
	want := []voter{
		{models.VoterTypeCC, legacyCommitteeKey},
		{models.VoterTypeCC, committeeScript},
		{models.VoterTypeCC, laterCommitteeKey},
		{models.VoterTypeDRep, drepB},
		{models.VoterTypeDRep, drepA},
		{models.VoterTypeSPO, pool},
		{models.VoterTypeCC, committeeKey},
	}
	rows, total, err := store.GetGovernanceVotesPage(
		models.GovernanceVoteFilter{ProposalID: &proposal.ID},
		10, 0, "asc", nil,
	)
	require.NoError(t, err)
	require.Equal(t, len(want), total)
	require.Len(t, rows, len(want))
	for i, row := range rows {
		require.Equal(t, want[i].voterType, row.Vote.VoterType, "asc row %d", i)
		require.Equal(t, want[i].cred, row.Vote.VoterCredential, "asc row %d", i)
	}

	rows, _, err = store.GetGovernanceVotesPage(
		models.GovernanceVoteFilter{ProposalID: &proposal.ID},
		2, 1, "desc", nil,
	)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for i, row := range rows {
		w := want[len(want)-2-i]
		require.Equal(t, w.voterType, row.Vote.VoterType, "desc row %d", i)
		require.Equal(t, w.cred, row.Vote.VoterCredential, "desc row %d", i)
	}
}
