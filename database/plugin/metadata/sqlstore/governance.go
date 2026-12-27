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

//nolint:rowserrcheck,sqlclosecheck // Cursors are explicitly closed and close errors are propagated before dependent queries.
package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

const governanceProposalColumns = `
id, tx_hash, action_index, action_type, proposed_epoch, expires_epoch,
parent_tx_hash, parent_action_idx, enacted_epoch, enacted_slot,
ratified_epoch, ratified_slot, policy_hash, anchor_url, anchor_hash, deposit,
return_address, gov_action_cbor, expired_epoch, expired_slot, added_slot,
deleted_slot, dropped_epoch, dropped_slot, tx_index`

// governanceProposalFromSQL joins in the drop-state and submission-order
// companion tables (see their migration comments for why dropped_epoch,
// dropped_slot and tx_index are not columns on governance_proposal itself).
// Apart from the two proposal_id join keys, every column name across the
// three tables is unique, so callers can keep referencing those columns and
// every governance_proposal column unqualified.
const governanceProposalFromSQL = `
FROM governance_proposal
LEFT JOIN governance_proposal_drop
  ON governance_proposal_drop.proposal_id = governance_proposal.id
LEFT JOIN governance_proposal_order
  ON governance_proposal_order.proposal_id = governance_proposal.id`

// governanceProposalSubmissionOrderSQL orders proposals within one slot the
// way Conway RATIFY walks them: block transaction position, then action
// position within the transaction. tx_hash separates two transactions only
// for rows stored without a position, which keep the hash order they had
// before positions were recorded; the CASE keeps any such rows first on
// every backend, whatever its NULL ordering.
const governanceProposalSubmissionOrderSQL = `
CASE WHEN governance_proposal_order.tx_index IS NULL THEN 0 ELSE 1 END ASC,
governance_proposal_order.tx_index ASC, tx_hash ASC, action_index ASC`

const governanceProposalOrderSQL = `
proposed_epoch ASC, added_slot ASC,` + governanceProposalSubmissionOrderSQL

const ratifiedGovernanceProposalOrderSQL = `
ratified_epoch ASC, ratified_slot ASC, proposed_epoch ASC, added_slot ASC,` +
	governanceProposalSubmissionOrderSQL

func (s *Store) GetGovernanceProposal(
	txHash []byte,
	actionIndex uint32,
	txn types.Txn,
) (*models.GovernanceProposal, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	proposal, err := scanGovernanceProposal(db.QueryRowContext(
		ctx,
		"SELECT "+governanceProposalColumns+governanceProposalFromSQL+`
 WHERE tx_hash = ? AND action_index = ? AND deleted_slot IS NULL
 LIMIT 1`,
		txHash,
		actionIndex,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return proposal, err
}

func (s *Store) GetActiveGovernanceProposals(
	epoch uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"expires_epoch >= ? AND enacted_epoch IS NULL "+
			"AND expired_epoch IS NULL AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
	)
}

func (s *Store) GetGovernanceProposalSet(
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"enacted_epoch IS NULL AND dropped_epoch IS NULL "+
			"AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
	)
}

func (s *Store) GetGovernanceProposalSetAtSlot(
	slot uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	// The predicate GetGovernanceProposalSet applies at the tip, read
	// through the lifecycle slots rollback reverts by.
	return s.queryGovernanceProposals(
		txn,
		"governance_proposal.added_slot <= ? "+
			"AND (enacted_slot IS NULL OR enacted_slot > ?) "+
			"AND (governance_proposal_drop.dropped_slot IS NULL "+
			"OR governance_proposal_drop.dropped_slot > ?) "+
			"AND (deleted_slot IS NULL OR deleted_slot > ?)",
		governanceProposalOrderSQL,
		slotValue,
		slotValue,
		slotValue,
		slotValue,
	)
}

func (s *Store) GetExpiringGovernanceProposals(
	epoch uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"expires_epoch < ? AND ratified_epoch IS NULL AND enacted_epoch IS NULL "+
			"AND expired_epoch IS NULL AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
	)
}

func (s *Store) GetExpiredGovernanceProposalsAt(
	epoch uint64,
	slot uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"expired_epoch = ? AND expired_slot = ? "+
			"AND enacted_epoch IS NULL AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
		slot,
	)
}

func (s *Store) GetExpiredAwaitingDropGovernanceProposals(
	epoch uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	// `expired_epoch < ?` is the one-epoch delay itself, not a redundant
	// guard on the caller's step ordering: a boundary that is reprocessed
	// after a commit crash reruns this query against rows the first pass
	// already marked expired at that same epoch, and an unbounded predicate
	// would refund them in the epoch they expired.
	return s.queryGovernanceProposals(
		txn,
		"expired_epoch < ? AND dropped_epoch IS NULL "+
			"AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
	)
}

func (s *Store) GetDroppedGovernanceProposalsAt(
	epoch uint64,
	slot uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"dropped_epoch = ? AND dropped_slot = ? AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
		slot,
	)
}

func (s *Store) GetGovernanceProposalsRefundedAt(
	epoch uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"((ratified_epoch IS NOT NULL AND enacted_epoch = ?) "+
			"OR dropped_epoch = ?) AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		epoch,
		epoch,
	)
}

func (s *Store) GetRatifiedGovernanceProposals(
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"ratified_epoch IS NOT NULL AND enacted_epoch IS NULL "+
			"AND deleted_slot IS NULL",
		ratifiedGovernanceProposalOrderSQL,
	)
}

func (s *Store) GetEnactedGovernanceProposalsAt(
	epoch uint64,
	slot uint64,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"ratified_epoch IS NOT NULL AND enacted_epoch = ? "+
			"AND enacted_slot = ? AND deleted_slot IS NULL",
		ratifiedGovernanceProposalOrderSQL,
		epoch,
		slot,
	)
}

func (s *Store) GetChildGovernanceProposals(
	parentTxHash []byte,
	parentActionIndex uint32,
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(
		txn,
		"parent_tx_hash = ? AND parent_action_idx = ? "+
			"AND enacted_epoch IS NULL AND expired_epoch IS NULL "+
			"AND deleted_slot IS NULL",
		governanceProposalOrderSQL,
		parentTxHash,
		parentActionIndex,
	)
}

func (s *Store) GetLastEnactedGovernanceProposal(
	actionTypes []uint8,
	txn types.Txn,
) (*models.GovernanceProposal, error) {
	if len(actionTypes) == 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	args := make([]any, len(actionTypes)*2)
	for i, actionType := range actionTypes {
		args[i] = actionType
		args[len(actionTypes)+i] = actionType
	}
	placeholders := bindPlaceholders(len(actionTypes))
	proposal, err := scanGovernanceProposal(db.QueryRowContext(
		ctx,
		"SELECT "+governanceProposalColumns+governanceProposalFromSQL+`
 WHERE action_type IN (`+placeholders+`)
   AND enacted_epoch IS NOT NULL AND deleted_slot IS NULL
   AND NOT EXISTS (
       SELECT 1 FROM governance_proposal AS child
        WHERE child.parent_tx_hash = governance_proposal.tx_hash
          AND child.parent_action_idx = governance_proposal.action_index
          AND child.action_type IN (`+placeholders+`)
          AND child.enacted_epoch = governance_proposal.enacted_epoch
          AND child.enacted_slot = governance_proposal.enacted_slot
          AND child.deleted_slot IS NULL
   )
 ORDER BY enacted_epoch DESC, enacted_slot DESC, id DESC
 LIMIT 1`,
		args...,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return proposal, err
}

func (s *Store) SetGovernanceProposal(
	proposal *models.GovernanceProposal,
	txn types.Txn,
) error {
	if proposal == nil {
		return errors.New("set governance proposal: nil proposal")
	}
	if (proposal.RatifiedEpoch == nil) != (proposal.RatifiedSlot == nil) {
		return errors.New(
			"set governance proposal: ratified epoch and slot must both be set or both be nil",
		)
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var previousEpoch, previousSlot sql.NullInt64
			previousErr := db.QueryRowContext(ctx, `-- name: GetGovernanceProposalRatification :one
SELECT ratified_epoch, ratified_slot
FROM governance_proposal
WHERE tx_hash = ? AND action_index = ?`,
				proposal.TxHash,
				proposal.ActionIndex,
			).Scan(&previousEpoch, &previousSlot)
			if previousErr != nil && !errors.Is(previousErr, sql.ErrNoRows) {
				return previousErr
			}

			var id uint
			err := db.QueryRowContext(ctx, `-- name: UpsertGovernanceProposal :one
INSERT INTO governance_proposal (
    tx_hash, action_index, action_type, proposed_epoch, expires_epoch,
    parent_tx_hash, parent_action_idx, enacted_epoch, enacted_slot,
    ratified_epoch, ratified_slot, policy_hash, anchor_url, anchor_hash,
    deposit, return_address, gov_action_cbor, expired_epoch, expired_slot,
    added_slot, deleted_slot
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (tx_hash, action_index) DO UPDATE SET
    action_type = excluded.action_type,
    proposed_epoch = excluded.proposed_epoch,
    expires_epoch = excluded.expires_epoch,
    parent_tx_hash = excluded.parent_tx_hash,
    parent_action_idx = excluded.parent_action_idx,
    policy_hash = excluded.policy_hash,
    anchor_url = excluded.anchor_url,
    anchor_hash = excluded.anchor_hash,
    deposit = excluded.deposit,
    return_address = excluded.return_address,
    gov_action_cbor = CASE
        WHEN excluded.gov_action_cbor IS NOT NULL
         AND length(excluded.gov_action_cbor) > 0
        THEN excluded.gov_action_cbor
        ELSE governance_proposal.gov_action_cbor
    END,
    enacted_epoch = COALESCE(excluded.enacted_epoch,
                             governance_proposal.enacted_epoch),
    enacted_slot = COALESCE(excluded.enacted_slot,
                            governance_proposal.enacted_slot),
    ratified_epoch = COALESCE(excluded.ratified_epoch,
                              governance_proposal.ratified_epoch),
    ratified_slot = COALESCE(excluded.ratified_slot,
                             governance_proposal.ratified_slot),
    expired_epoch = COALESCE(excluded.expired_epoch,
                             governance_proposal.expired_epoch),
    expired_slot = COALESCE(excluded.expired_slot,
                            governance_proposal.expired_slot),
    deleted_slot = COALESCE(excluded.deleted_slot,
                            governance_proposal.deleted_slot)
RETURNING id`,
				proposal.TxHash,
				proposal.ActionIndex,
				proposal.ActionType,
				proposal.ProposedEpoch,
				proposal.ExpiresEpoch,
				proposal.ParentTxHash,
				proposal.ParentActionIdx,
				proposal.EnactedEpoch,
				proposal.EnactedSlot,
				proposal.RatifiedEpoch,
				proposal.RatifiedSlot,
				proposal.PolicyHash,
				proposal.AnchorURL,
				proposal.AnchorHash,
				decimalUint64(types.Uint64(proposal.Deposit)),
				proposal.ReturnAddress,
				proposal.GovActionCbor,
				proposal.ExpiredEpoch,
				proposal.ExpiredSlot,
				proposal.AddedSlot,
				proposal.DeletedSlot,
			).Scan(&id)
			if err != nil {
				return err
			}
			proposal.ID = id

			// dropped_epoch/dropped_slot live in a companion table (see
			// governance_proposal_drop's migration comment for why), rather
			// than as columns on governance_proposal itself.
			if proposal.DroppedEpoch != nil {
				if _, err := db.ExecContext(ctx, `-- name: InsertGovernanceProposalDrop :exec
INSERT INTO governance_proposal_drop (
    proposal_id, dropped_epoch, dropped_slot
) VALUES (?, ?, ?)
ON CONFLICT (proposal_id) DO UPDATE SET
    dropped_epoch = COALESCE(excluded.dropped_epoch,
                             governance_proposal_drop.dropped_epoch),
    dropped_slot = COALESCE(excluded.dropped_slot,
                            governance_proposal_drop.dropped_slot)`,
					id,
					proposal.DroppedEpoch,
					proposal.DroppedSlot,
				); err != nil {
					return err
				}
			}

			// A nil TxIndex means the caller did not supply the position, so
			// an existing row is left in place rather than cleared.
			if proposal.TxIndex != nil {
				if _, err := db.ExecContext(ctx, `-- name: InsertGovernanceProposalOrder :exec
INSERT INTO governance_proposal_order (proposal_id, tx_index)
VALUES (?, ?)
ON CONFLICT (proposal_id) DO UPDATE SET
    tx_index = excluded.tx_index`,
					id,
					*proposal.TxIndex,
				); err != nil {
					return err
				}
			}

			if proposal.RatifiedEpoch == nil {
				return nil
			}
			if previousErr == nil && previousEpoch.Valid &&
				previousSlot.Valid &&
				previousEpoch.Int64 >= 0 &&
				previousSlot.Int64 >= 0 &&
				uint64(previousEpoch.Int64) == *proposal.RatifiedEpoch &&
				uint64(previousSlot.Int64) == *proposal.RatifiedSlot {
				return nil
			}
			_, err = db.ExecContext(ctx, `-- name: InsertGovernanceProposalRatificationHistory :exec
INSERT INTO governance_proposal_ratification_history (
    proposal_id, transition_slot, ratified_epoch, ratified_slot
) VALUES (?, ?, ?, ?)`,
				id,
				*proposal.RatifiedSlot,
				*proposal.RatifiedEpoch,
				*proposal.RatifiedSlot,
			)
			return err
		},
	)
}

func (s *Store) ClearGovernanceProposalRatification(
	txHash []byte,
	actionIndex uint32,
	transitionSlot uint64,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var (
				id            uint
				ratifiedEpoch sql.NullInt64
				ratifiedSlot  sql.NullInt64
			)
			if err := db.QueryRowContext(ctx, `
SELECT id, ratified_epoch, ratified_slot
FROM governance_proposal
WHERE tx_hash = ? AND action_index = ?`,
				txHash,
				actionIndex,
			).Scan(&id, &ratifiedEpoch, &ratifiedSlot); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return errors.New(
						"clear proposal ratification: expected 1 row, found 0",
					)
				}
				return err
			}
			if !ratifiedEpoch.Valid && !ratifiedSlot.Valid {
				return nil
			}
			if ratifiedEpoch.Valid != ratifiedSlot.Valid {
				return errors.New(
					"clear proposal ratification: inconsistent ratification marker",
				)
			}
			result, err := db.ExecContext(ctx, `
UPDATE governance_proposal
SET ratified_epoch = NULL, ratified_slot = NULL
WHERE id = ?`, id)
			if err != nil {
				return err
			}
			rows, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if rows != 1 {
				return fmt.Errorf(
					"clear proposal ratification: expected 1 row, updated %d",
					rows,
				)
			}
			_, err = db.ExecContext(ctx, `
INSERT INTO governance_proposal_ratification_history (
    proposal_id, transition_slot, ratified_epoch, ratified_slot
) VALUES (?, ?, NULL, NULL)`, id, transitionSlot)
			return err
		},
	)
}

func (s *Store) GetGovernanceVotes(
	proposalID uint,
	txn types.Txn,
) ([]*models.GovernanceVote, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
SELECT id, proposal_id, voter_type, voter_credential_tag, voter_credential,
       vote, anchor_url, anchor_hash, added_slot, vote_updated_slot,
       deleted_slot
FROM governance_vote
WHERE proposal_id = ? AND deleted_slot IS NULL`,
		proposalID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.GovernanceVote{}
	for rows.Next() {
		vote, err := scanGovernanceVote(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, vote)
	}
	return ret, rows.Err()
}

func (s *Store) GetGovernanceVotesAtSlot(
	proposalID uint,
	slot uint64,
	txn types.Txn,
) ([]*models.GovernanceVote, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// A replaced vote keeps only its latest value; the value in effect at
	// slot is the latest governance_vote_history entry at or before it,
	// which SetGovernanceVote writes on every change including the first
	// cast. A vote with no such entry predates the journal: its row is the
	// value at slot only when it took effect by then. One replaced before the
	// v22 journal after slot has no record of its value there and is left
	// out rather than reported with a later one. A deletion is a tombstone
	// entry, so a vote whose latest entry at slot is one is not in effect.
	rows, err := db.QueryContext(ctx, `
SELECT v.id, v.proposal_id, v.voter_type, v.voter_credential_tag,
       v.voter_credential,
       CASE WHEN h.id IS NULL THEN v.vote ELSE h.vote END,
       CASE WHEN h.id IS NULL THEN v.anchor_url ELSE h.anchor_url END,
       CASE WHEN h.id IS NULL THEN v.anchor_hash ELSE h.anchor_hash END,
       v.added_slot,
       CASE WHEN h.id IS NULL THEN v.vote_updated_slot
            ELSE h.transition_slot END,
       NULL
FROM governance_vote v
LEFT JOIN governance_vote_history h ON h.id = (
    SELECT h2.id FROM governance_vote_history h2
    WHERE h2.vote_id = v.id AND h2.transition_slot <= ?
    ORDER BY h2.transition_slot DESC, h2.id DESC
    LIMIT 1
)
WHERE v.proposal_id = ? AND v.added_slot <= ?
  AND (v.deleted_slot IS NULL OR v.deleted_slot > ?)
  AND (h.id IS NULL OR h.deleted = false)
  AND (h.id IS NOT NULL
       OR COALESCE(v.vote_updated_slot, v.added_slot) <= ?)`,
		slotValue,
		proposalID,
		slotValue,
		slotValue,
		slotValue,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.GovernanceVote{}
	for rows.Next() {
		vote, err := scanGovernanceVote(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, vote)
	}
	return ret, rows.Err()
}

const governanceVotePreviousQuery = `-- name: GetGovernanceVotePrevious :one
SELECT vote, anchor_url, anchor_hash, deleted_slot
FROM governance_vote
WHERE proposal_id = ? AND voter_type = ? AND voter_credential_tag = ?
    AND voter_credential = ?`

const governanceVoteUpsertQuery = `-- name: UpsertGovernanceVote :one
INSERT INTO governance_vote (
    proposal_id, voter_type, voter_credential_tag, voter_credential, vote,
    anchor_url, anchor_hash, added_slot, vote_updated_slot, deleted_slot
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (
    proposal_id, voter_type, voter_credential_tag, voter_credential
) DO UPDATE SET
    vote = excluded.vote,
    anchor_url = excluded.anchor_url,
    anchor_hash = excluded.anchor_hash,
    vote_updated_slot = excluded.vote_updated_slot,
    deleted_slot = excluded.deleted_slot
RETURNING id`

const governanceVoteHistoryInsertQuery = `-- name: InsertGovernanceVoteHistory :exec
INSERT INTO governance_vote_history (
    vote_id, transition_slot, vote, anchor_url, anchor_hash, tx_hash,
    cert_index
) VALUES (?, ?, ?, ?, ?, ?, ?)`

const governanceVoteCastExistsQuery = `-- name: GovernanceVoteCastExists :one
SELECT COUNT(*) FROM governance_vote_history
WHERE vote_id = ? AND tx_hash = ? AND cert_index = ?`

func (s *Store) SetGovernanceVote(
	vote *models.GovernanceVote,
	txn types.Txn,
) error {
	if vote == nil {
		return errors.New("set governance vote: nil vote")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var previousVote sql.NullByte
			var previousAnchorURL sql.NullString
			var previousAnchorHash []byte
			var previousDeletedSlot sql.NullInt64
			previousErr := s.queryRowCached(
				ctx,
				db,
				governanceVotePreviousQuery,
				vote.ProposalID,
				vote.VoterType,
				vote.VoterCredentialTag,
				vote.VoterCredential,
			).Scan(
				&previousVote, &previousAnchorURL, &previousAnchorHash,
				&previousDeletedSlot,
			)
			if previousErr != nil && !errors.Is(previousErr, sql.ErrNoRows) {
				return previousErr
			}

			var id uint
			err := s.queryRowCached(
				ctx,
				db,
				governanceVoteUpsertQuery,
				vote.ProposalID,
				vote.VoterType,
				vote.VoterCredentialTag,
				vote.VoterCredential,
				vote.Vote,
				vote.AnchorURL,
				vote.AnchorHash,
				vote.AddedSlot,
				vote.VoteUpdatedSlot,
				vote.DeletedSlot,
			).Scan(&id)
			if err != nil {
				return err
			}
			vote.ID = id

			// History keeps the value current at every slot, so a rollback
			// landing between two replacements restores the right one. A
			// located cast is recorded even when it repeats the value,
			// because the API lists every cast; its position makes a replay
			// of the same block a no-op. A write with no position records
			// only a change of value.
			var castTxHash []byte
			var castCertIndex any
			if len(vote.CastTxHash) > 0 {
				var existing int
				if err := s.queryRowCached(
					ctx,
					db,
					governanceVoteCastExistsQuery,
					id,
					vote.CastTxHash,
					vote.CastCertIndex,
				).Scan(&existing); err != nil {
					return err
				}
				if existing > 0 {
					return nil
				}
				castTxHash = vote.CastTxHash
				castCertIndex = vote.CastCertIndex
			} else {
				// A deleted vote cast again with the same value is a change:
				// the journal's latest entry is the deletion tombstone.
				unchanged := previousErr == nil &&
					previousVote.Valid &&
					!previousDeletedSlot.Valid &&
					previousVote.Byte == vote.Vote &&
					previousAnchorURL.String == vote.AnchorURL &&
					bytes.Equal(previousAnchorHash, vote.AnchorHash)
				if unchanged {
					return nil
				}
			}
			transitionSlot := vote.AddedSlot
			if vote.VoteUpdatedSlot != nil {
				transitionSlot = *vote.VoteUpdatedSlot
			}
			_, err = s.execCached(
				ctx,
				db,
				governanceVoteHistoryInsertQuery,
				id,
				transitionSlot,
				vote.Vote,
				vote.AnchorURL,
				vote.AnchorHash,
				castTxHash,
				castCertIndex,
			)
			return err
		},
	)
}

func (s *Store) DeleteGovernanceVotesForDrep(
	credentialTag uint8,
	credential []byte,
	epoch uint64,
	deletedSlot uint64,
	txn types.Txn,
) (int, error) {
	var affected int
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			n, err := deleteActiveVotesOfVoter(
				ctx, db, models.VoterTypeDRep, &credentialTag, credential,
				epoch, deletedSlot,
			)
			affected = n
			return err
		},
	)
	return affected, err
}

// DeleteGovernanceVotesForPools soft-deletes the votes of the given stake
// pools on proposals active in epoch.
func (s *Store) DeleteGovernanceVotesForPools(
	poolKeyHashes [][]byte,
	epoch uint64,
	deletedSlot uint64,
	txn types.Txn,
) (int, error) {
	var affected int
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			for _, pool := range poolKeyHashes {
				n, err := deleteActiveVotesOfVoter(
					ctx, db, models.VoterTypeSPO, nil, pool,
					epoch, deletedSlot,
				)
				if err != nil {
					return err
				}
				affected += n
			}
			return nil
		},
	)
	return affected, err
}

// deleteActiveVotesOfVoter soft-deletes one voter's live votes on the
// proposals still open at epoch. A nil credentialTag matches any tag: a pool
// is identified by its key hash alone.
func deleteActiveVotesOfVoter(
	ctx context.Context,
	db queryer,
	voterType uint8,
	credentialTag *uint8,
	credential []byte,
	epoch uint64,
	deletedSlot uint64,
) (int, error) {
	slot, err := checkedInt64(deletedSlot)
	if err != nil {
		return 0, err
	}
	currentEpochValue, err := checkedInt64(epoch)
	if err != nil {
		return 0, err
	}
	tagFilter := ""
	args := []any{voterType}
	if credentialTag != nil {
		tagFilter = " AND voter_credential_tag = ?"
		args = append(args, *credentialTag)
	}
	args = append(args, credential, currentEpochValue)
	where := `
WHERE voter_type = ?` + tagFilter + `
  AND voter_credential = ? AND deleted_slot IS NULL
  AND proposal_id IN (
      SELECT id FROM governance_proposal
      WHERE expires_epoch >= ? AND enacted_epoch IS NULL
        AND expired_epoch IS NULL AND deleted_slot IS NULL
  )`
	// The journal records the deletion so a read at an earlier slot
	// stays correct once a later cast clears deleted_slot.
	if _, err := db.ExecContext(ctx, `-- name: InsertGovernanceVoteTombstones :exec
INSERT INTO governance_vote_history (
    vote_id, transition_slot, vote, anchor_url, anchor_hash, deleted
)
SELECT id, ?, vote, anchor_url, anchor_hash, true
FROM governance_vote`+where,
		append([]any{slot}, args...)...,
	); err != nil {
		return 0, err
	}
	result, err := db.ExecContext(ctx, `-- name: DeleteGovernanceVotesForVoter :execrows
UPDATE governance_vote
SET deleted_slot = ?`+where,
		append([]any{slot}, args...)...,
	)
	if err != nil {
		return 0, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(rows), nil
}

func (s *Store) DeleteGovernanceProposalsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			queries := []struct {
				query string
				args  []any
			}{
				{
					// Deleted explicitly rather than through the foreign-key
					// cascade, which SQLite applies only with foreign_keys on.
					query: `DELETE FROM governance_proposal_order
				 WHERE proposal_id IN (
				     SELECT id FROM governance_proposal WHERE added_slot > ?
				 )`,
					args: []any{slot},
				},
				{
					query: "DELETE FROM governance_proposal WHERE added_slot > ?",
					args:  []any{slot},
				},
				{
					query: `UPDATE governance_proposal SET deleted_slot = NULL
				 WHERE deleted_slot > ?`,
					args: []any{slot},
				},
				{
					query: `DELETE FROM governance_proposal_ratification_history
				 WHERE transition_slot > ?`,
					args: []any{slot},
				},
				{
					query: `UPDATE governance_proposal
				 SET ratified_epoch = (
				     SELECT history.ratified_epoch
				     FROM governance_proposal_ratification_history AS history
				     WHERE history.proposal_id = governance_proposal.id
				     ORDER BY history.transition_slot DESC, history.id DESC
				     LIMIT 1
				 ), ratified_slot = (
				     SELECT history.ratified_slot
				     FROM governance_proposal_ratification_history AS history
				     WHERE history.proposal_id = governance_proposal.id
				     ORDER BY history.transition_slot DESC, history.id DESC
				     LIMIT 1
				 )`,
				},
				{
					query: `UPDATE governance_proposal
				 SET enacted_epoch = NULL, enacted_slot = NULL
				 WHERE enacted_slot > ?`,
					args: []any{slot},
				},
				{
					query: `UPDATE governance_proposal
				 SET expired_epoch = NULL, expired_slot = NULL
				 WHERE expired_slot > ?`,
					args: []any{slot},
				},
				{
					query: `DELETE FROM governance_proposal_drop
				 WHERE dropped_slot > ?`,
					args: []any{slot},
				},
			}
			for _, query := range queries {
				if _, err := db.ExecContext(
					ctx,
					query.query,
					query.args...,
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

// Materializing surviving vote IDs avoids a history scan for each vote when
// the history lookup index is absent. NULL IDs cannot represent membership.
const governanceVoteRollbackDeleteQuery = `-- name: DeleteGovernanceVotesAfterRollback :exec
DELETE FROM governance_vote
WHERE added_slot > ?
   OR id NOT IN (
       SELECT vote_id FROM governance_vote_history
       WHERE vote_id IS NOT NULL
   )`

const governanceVoteRollbackRestoreValues = `
UPDATE governance_vote
SET vote = (
SELECT history.vote
FROM governance_vote_history AS history
WHERE history.vote_id = governance_vote.id AND history.deleted = false
ORDER BY history.transition_slot DESC, history.id DESC
LIMIT 1
), anchor_url = (
SELECT history.anchor_url
FROM governance_vote_history AS history
WHERE history.vote_id = governance_vote.id AND history.deleted = false
ORDER BY history.transition_slot DESC, history.id DESC
LIMIT 1
), anchor_hash = (
SELECT history.anchor_hash
FROM governance_vote_history AS history
WHERE history.vote_id = governance_vote.id AND history.deleted = false
ORDER BY history.transition_slot DESC, history.id DESC
LIMIT 1
), vote_updated_slot = (
SELECT history.transition_slot
FROM governance_vote_history AS history
WHERE history.vote_id = governance_vote.id AND history.deleted = false
ORDER BY history.transition_slot DESC, history.id DESC
LIMIT 1
)
`

const governanceVoteRollbackRestoreQuery = `-- name: RestoreGovernanceVotesAfterRollback :exec` +
	governanceVoteRollbackRestoreValues + `WHERE EXISTS (
 SELECT 1 FROM governance_vote_history AS history
 WHERE history.vote_id = governance_vote.id AND history.deleted = false
)`

const governanceVoteRollbackRestoreSQLiteQuery = `-- name: RestoreGovernanceVotesAfterRollbackSQLite :exec` +
	governanceVoteRollbackRestoreValues + `WHERE typeof(governance_vote.anchor_hash) IN ('integer', 'real')
OR (
 governance_vote.vote, governance_vote.anchor_url,
 governance_vote.anchor_hash, governance_vote.vote_updated_slot
) IS NOT (
 SELECT history.vote, history.anchor_url, history.anchor_hash,
        history.transition_slot
 FROM governance_vote_history AS history
 WHERE history.vote_id = governance_vote.id AND history.deleted = false
 ORDER BY history.transition_slot DESC, history.id DESC
 LIMIT 1
)`

func (s *Store) DeleteGovernanceVotesAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	restoreQuery := governanceVoteRollbackRestoreQuery
	if s.dialect.Name() == "sqlite" {
		// Replay can materialize an older cast even when newer history exists.
		// Compare the complete latest value, not only its slot, and distinguish
		// NULL from empty anchors before skipping a redundant write. Numeric
		// values in the affinity-free BLOB column always restore: SQL equality
		// does not distinguish their storage classes or signed-zero bits.
		restoreQuery = governanceVoteRollbackRestoreSQLiteQuery
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// Drop history entries for transitions past the rollback point
			// before restoring from what remains, and drop votes that did
			// not exist at all before the rollback point (their history
			// goes with them via ON DELETE CASCADE).
			queries := []struct {
				query string
				args  []any
			}{
				{
					query: `-- name: DeleteGovernanceVoteHistoryAfterSlot :exec
DELETE FROM governance_vote_history
				 WHERE transition_slot > ?`,
					args: []any{slot},
				},
				{
					// A vote with no surviving history cannot be restored.
					// This is the pre-v22 fallback: a vote replaced before
					// the v22 backfill ran only got one history row for its
					// current-at-migration value (DATABASE.md's
					// governance_vote_history entry documents this data-loss
					// limit), so a rollback landing between that vote's
					// added_slot and its pre-migration replacement deletes
					// that one history row and leaves nothing to restore
					// from. Falling back to deletion here matches the
					// pre-fix behavior instead of writing NULL into the
					// NOT NULL vote column below.
					query: governanceVoteRollbackDeleteQuery,
					args:  []any{slot},
				},
				{
					// Orphan deletion above ensures every surviving vote
					// has a latest history value to restore.
					query: restoreQuery,
				},
				{
					query: `-- name: RestoreGovernanceVoteDeletionAfterSlot :exec
UPDATE governance_vote SET deleted_slot = NULL
				 WHERE deleted_slot > ?`,
					args: []any{slot},
				},
				{
					// A vote deleted and cast again after slot has had its
					// deleted_slot cleared by the cast; its surviving latest
					// entry is the tombstone that says it is deleted.
					query: `-- name: RestoreGovernanceVoteTombstonesAfterSlot :exec
UPDATE governance_vote SET deleted_slot = (
 SELECT history.transition_slot FROM governance_vote_history AS history
 WHERE history.vote_id = governance_vote.id
 ORDER BY history.transition_slot DESC, history.id DESC
 LIMIT 1
)
WHERE deleted_slot IS NULL AND (
 SELECT history.deleted FROM governance_vote_history AS history
 WHERE history.vote_id = governance_vote.id
 ORDER BY history.transition_slot DESC, history.id DESC
 LIMIT 1
) = true`,
				},
			}
			for _, query := range queries {
				if _, err := db.ExecContext(
					ctx,
					query.query,
					query.args...,
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

func (s *Store) queryGovernanceProposals(
	txn types.Txn,
	predicate string,
	order string,
	args ...any,
) ([]*models.GovernanceProposal, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		"SELECT "+governanceProposalColumns+governanceProposalFromSQL+
			" WHERE "+predicate+" ORDER BY "+order,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.GovernanceProposal{}
	for rows.Next() {
		proposal, err := scanGovernanceProposal(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, proposal)
	}
	return ret, rows.Err()
}

func scanGovernanceProposal(
	row rowScanner,
) (*models.GovernanceProposal, error) {
	var proposal models.GovernanceProposal
	var deposit sql.NullString
	err := row.Scan(
		&proposal.ID,
		&proposal.TxHash,
		&proposal.ActionIndex,
		&proposal.ActionType,
		&proposal.ProposedEpoch,
		&proposal.ExpiresEpoch,
		&proposal.ParentTxHash,
		&proposal.ParentActionIdx,
		&proposal.EnactedEpoch,
		&proposal.EnactedSlot,
		&proposal.RatifiedEpoch,
		&proposal.RatifiedSlot,
		&proposal.PolicyHash,
		&proposal.AnchorURL,
		&proposal.AnchorHash,
		&deposit,
		&proposal.ReturnAddress,
		&proposal.GovActionCbor,
		&proposal.ExpiredEpoch,
		&proposal.ExpiredSlot,
		&proposal.AddedSlot,
		&proposal.DeletedSlot,
		&proposal.DroppedEpoch,
		&proposal.DroppedSlot,
		&proposal.TxIndex,
	)
	if err != nil {
		return nil, err
	}
	proposal.Deposit, err = parseNullUint64(
		"governance proposal deposit",
		deposit,
	)
	return &proposal, err
}

func scanGovernanceVote(row rowScanner) (*models.GovernanceVote, error) {
	var vote models.GovernanceVote
	err := row.Scan(
		&vote.ID,
		&vote.ProposalID,
		&vote.VoterType,
		&vote.VoterCredentialTag,
		&vote.VoterCredential,
		&vote.Vote,
		&vote.AnchorURL,
		&vote.AnchorHash,
		&vote.AddedSlot,
		&vote.VoteUpdatedSlot,
		&vote.DeletedSlot,
	)
	return &vote, err
}

func (s *Store) GetCommitteeMember(
	coldCredentialTag uint8,
	coldKey []byte,
	termStartSlot uint64,
	txn types.Txn,
) (*models.AuthCommitteeHot, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var member models.AuthCommitteeHot
	err = db.QueryRowContext(ctx, `
SELECT cold_credential_tag, cold_credential, hot_credential_tag,
       host_credential, id, certificate_id, added_slot
FROM auth_committee_hot
WHERE cold_credential_tag = ? AND cold_credential = ? AND added_slot >= ?
ORDER BY added_slot DESC, certificate_id DESC
LIMIT 1`,
		coldCredentialTag,
		coldKey,
		termStartSlot,
	).Scan(
		&member.ColdCredentialTag,
		&member.ColdCredential,
		&member.HotCredentialTag,
		&member.HotCredential,
		&member.ID,
		&member.CertificateID,
		&member.AddedSlot,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &member, err
}

// GetCommitteeHotAuthorizationsSince filters before ranking: a cold
// credential's latest authorization is at or after minSlot exactly when its
// latest authorization among rows at or after minSlot is, so the added_slot
// index bounds the scan to the window without changing the answer.
func (s *Store) GetCommitteeHotAuthorizationsSince(
	minSlot uint64,
	txn types.Txn,
) ([]*models.AuthCommitteeHot, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
SELECT cold_credential_tag, cold_credential, hot_credential_tag,
       host_credential, id, certificate_id, added_slot
FROM (
    SELECT cold_credential_tag, cold_credential, hot_credential_tag,
           host_credential, id, certificate_id, added_slot,
           ROW_NUMBER() OVER (
               PARTITION BY cold_credential_tag, cold_credential
               ORDER BY added_slot DESC, certificate_id DESC
           ) rn
    FROM auth_committee_hot
    WHERE added_slot >= ?
) auth
WHERE auth.rn = 1`, minSlot)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.AuthCommitteeHot{}
	for rows.Next() {
		var member models.AuthCommitteeHot
		if err := rows.Scan(
			&member.ColdCredentialTag,
			&member.ColdCredential,
			&member.HotCredentialTag,
			&member.HotCredential,
			&member.ID,
			&member.CertificateID,
			&member.AddedSlot,
		); err != nil {
			return nil, err
		}
		ret = append(ret, &member)
	}
	return ret, rows.Err()
}

func (s *Store) GetActiveCommitteeMembers(
	txn types.Txn,
) ([]*models.AuthCommitteeHot, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
SELECT auth.cold_credential_tag, auth.cold_credential,
       auth.hot_credential_tag, auth.host_credential, auth.id,
       auth.certificate_id, auth.added_slot
FROM committee_member committee
JOIN (
    SELECT cold_credential_tag, cold_credential, hot_credential_tag,
           host_credential, id, certificate_id, added_slot,
           ROW_NUMBER() OVER (
               PARTITION BY cold_credential_tag, cold_credential
               ORDER BY added_slot DESC, certificate_id DESC
           ) rn
    FROM auth_committee_hot
) auth ON auth.cold_credential_tag = committee.cold_credential_tag
      AND auth.cold_credential = committee.cold_cred_hash
WHERE committee.deleted_slot IS NULL
  AND auth.rn = 1
  AND auth.added_slot >= committee.term_start_slot
  AND NOT EXISTS (
      SELECT 1 FROM resign_committee_cold resign
      WHERE resign.cold_credential_tag = auth.cold_credential_tag
        AND resign.cold_credential = auth.cold_credential
        AND resign.added_slot >= committee.term_start_slot
  )`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.AuthCommitteeHot{}
	for rows.Next() {
		var member models.AuthCommitteeHot
		if err := rows.Scan(
			&member.ColdCredentialTag,
			&member.ColdCredential,
			&member.HotCredentialTag,
			&member.HotCredential,
			&member.ID,
			&member.CertificateID,
			&member.AddedSlot,
		); err != nil {
			return nil, err
		}
		ret = append(ret, &member)
	}
	return ret, rows.Err()
}

func (s *Store) IsCommitteeMemberResigned(
	coldCredentialTag uint8,
	coldKey []byte,
	termStartSlot uint64,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	var resigned bool
	err = db.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1 FROM resign_committee_cold
    WHERE cold_credential_tag = ? AND cold_credential = ? AND added_slot >= ?
)`,
		coldCredentialTag,
		coldKey,
		termStartSlot,
	).Scan(&resigned)
	return resigned, err
}

func (s *Store) GetResignedCommitteeMembers(
	coldCredentials []models.CommitteeCredential,
	txn types.Txn,
) (map[string]bool, error) {
	ret := make(map[string]bool)
	if len(coldCredentials) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// One round trip per member turns an epoch voting-state load into a query
	// per committee seat, so fetch the latest resignation slot for the whole
	// set at once. EXISTS(added_slot >= termStart) is equivalent to
	// MAX(added_slot) >= termStart, so the term comparison still happens per
	// credential, just in Go.
	latest := make(map[string]uint64, len(coldCredentials))
	chunkSize := max(s.dialect.ParameterLimit()/2, 1)
	for start := 0; start < len(coldCredentials); start += chunkSize {
		end := min(start+chunkSize, len(coldCredentials))
		chunk := coldCredentials[start:end]
		predicates := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk)*2)
		for _, credential := range chunk {
			predicates = append(
				predicates,
				"(cold_credential_tag = ? AND cold_credential = ?)",
			)
			args = append(args, credential.CredentialTag, credential.Credential)
		}
		query := `
SELECT cold_credential_tag, cold_credential, MAX(added_slot)
FROM resign_committee_cold
WHERE (` + strings.Join(predicates, " OR ") + `)
GROUP BY cold_credential_tag, cold_credential`
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tag uint8
			var credential []byte
			var addedSlot uint64
			if err := rows.Scan(&tag, &credential, &addedSlot); err != nil {
				rows.Close()
				return nil, err
			}
			key := models.CommitteeCredential{
				CredentialTag: tag,
				Credential:    credential,
			}.Key()
			if existing, ok := latest[key]; !ok || addedSlot > existing {
				latest[key] = addedSlot
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	for _, credential := range coldCredentials {
		key := credential.Key()
		if addedSlot, ok := latest[key]; ok &&
			addedSlot >= credential.TermStartSlot {
			ret[key] = true
		}
	}
	return ret, nil
}

func (s *Store) GetCommitteeAuthorizedCount(
	txn types.Txn,
) (int, error) {
	members, err := s.GetActiveCommitteeMembers(txn)
	return len(members), err
}

func (s *Store) LatestCommitteeQuorum(
	txn types.Txn,
) (*models.CommitteeQuorum, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var quorum sql.NullString
	var addedSlot int64
	err = db.QueryRowContext(ctx, `
SELECT quorum, added_slot
FROM committee_quorum
ORDER BY added_slot DESC, id DESC
LIMIT 1`).Scan(&quorum, &addedSlot)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	row := &models.CommitteeQuorum{AddedSlot: uint64(addedSlot)} //nolint:gosec // a slot is stored as a non-negative int64
	if quorum.Valid {
		rat, ok := new(big.Rat).SetString(quorum.String)
		if !ok || rat.Sign() < 0 {
			return nil, fmt.Errorf("invalid committee quorum %q", quorum.String)
		}
		row.Quorum = &types.Rat{Rat: rat}
	}
	return row, nil
}

func (s *Store) LatestCommitteeResignations(
	txn types.Txn,
) ([]*models.ResignCommitteeCold, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// The anchor is read from the same row as the slot: a set loading these
	// rows keeps no other copy of it.
	rows, err := db.QueryContext(ctx, `
SELECT r.cold_credential_tag, r.cold_credential, r.added_slot,
       r.anchor_url, r.anchor_hash
FROM resign_committee_cold r
WHERE r.id = (
    SELECT r2.id FROM resign_committee_cold r2
    WHERE r2.cold_credential_tag = r.cold_credential_tag
      AND r2.cold_credential = r.cold_credential
    ORDER BY r2.added_slot DESC, r2.id DESC
    LIMIT 1
)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.ResignCommitteeCold{}
	for rows.Next() {
		var r models.ResignCommitteeCold
		var url sql.NullString
		if err := rows.Scan(
			&r.ColdCredentialTag, &r.ColdCredential, &r.AddedSlot,
			&url, &r.AnchorHash,
		); err != nil {
			return nil, err
		}
		r.AnchorURL = url.String
		if len(r.AnchorHash) == 0 {
			r.AnchorHash = nil
		}
		ret = append(ret, &r)
	}
	return ret, rows.Err()
}

func (s *Store) GetAllGovernanceProposals(
	txn types.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.queryGovernanceProposals(txn, "1 = 1", "governance_proposal.id")
}

func (s *Store) GetAllGovernanceVotes(
	txn types.Txn,
) ([]*models.GovernanceVoteRef, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
SELECT p.tx_hash, p.action_index, v.id, v.proposal_id, v.voter_type,
       v.voter_credential_tag, v.voter_credential, v.vote, v.anchor_url,
       v.anchor_hash, v.added_slot, v.vote_updated_slot, v.deleted_slot
FROM governance_vote v
JOIN governance_proposal p ON p.id = v.proposal_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []*models.GovernanceVoteRef{}
	for rows.Next() {
		var ref models.GovernanceVoteRef
		v := &ref.Vote
		if err := rows.Scan(
			&ref.TxHash, &ref.ActionIndex, &v.ID, &v.ProposalID, &v.VoterType,
			&v.VoterCredentialTag, &v.VoterCredential, &v.Vote, &v.AnchorURL,
			&v.AnchorHash, &v.AddedSlot, &v.VoteUpdatedSlot, &v.DeletedSlot,
		); err != nil {
			return nil, err
		}
		ret = append(ret, &ref)
	}
	return ret, rows.Err()
}
