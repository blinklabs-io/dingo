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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// GetGovernanceProposalsPage pages every stored proposal in submission
// order, along with the unpaginated count.
func (s *Store) GetGovernanceProposalsPage(
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]*models.GovernanceProposal, int, error) {
	ret := []*models.GovernanceProposal{}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	var total int
	if err := db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM governance_proposal WHERE deleted_slot IS NULL",
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count governance proposals: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	submission := governanceProposalSubmissionOrderSQL
	ordering := "added_slot ASC," + submission
	if orderDirectionFromString(order) == "DESC" {
		ordering = "added_slot DESC," +
			"CASE WHEN governance_proposal_order.tx_index IS NULL THEN 1 ELSE 0 END ASC," +
			"governance_proposal_order.tx_index DESC, tx_hash DESC, action_index DESC"
	}
	query, args := addLimitOffset(
		"SELECT "+governanceProposalColumns+governanceProposalFromSQL+
			" WHERE deleted_slot IS NULL ORDER BY "+ordering,
		nil, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("query governance proposals: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		proposal, err := scanGovernanceProposal(rows)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, proposal)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// GetGovernanceVotesPage pages every recorded cast of the votes matching
// filter, ordered by the slot that cast it then recording order, along with
// the unpaginated count. A revote keeps its earlier casts, and votes
// invalidated by a DRep deregistration keep theirs with a deleted slot.
func (s *Store) GetGovernanceVotesPage(
	filter models.GovernanceVoteFilter,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.GovernanceVoteRow, int, error) {
	ret := []models.GovernanceVoteRow{}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	// voteWhere holds the predicates on v alone, so the slot window can
	// test them in a correlated subquery.
	voteWhere := ""
	var args []any
	if filter.ProposalID != nil {
		voteWhere += " AND v.proposal_id = ?"
		args = append(args, *filter.ProposalID)
	}
	if filter.VoterType != nil {
		voteWhere += " AND v.voter_type = ?"
		args = append(args, *filter.VoterType)
	}
	if len(filter.VoterCredentials) > 0 {
		predicates := make([]string, 0, len(filter.VoterCredentials))
		for _, credential := range filter.VoterCredentials {
			predicates = append(
				predicates,
				"(v.voter_credential_tag = ? AND v.voter_credential = ?)",
			)
			args = append(args, credential.CredentialTag, credential.Credential)
		}
		voteWhere += " AND (" + strings.Join(predicates, " OR ") + ")"
	}
	if filter.AuthorizedBy != nil {
		// A subquery, not a list of the member's hot credentials: a member
		// that rotates on a schedule authorizes thousands, and an OR chain
		// that long exceeds SQLite's expression depth. An IN list lets the
		// planner probe the voter index per authorized credential; a
		// correlated EXISTS is tested against every committee vote.
		voteWhere += ` AND (v.voter_credential_tag, v.voter_credential) IN (
SELECT a.hot_credential_tag, a.host_credential FROM auth_committee_hot a
WHERE a.cold_credential_tag = ? AND a.cold_credential = ?)`
		args = append(
			args,
			filter.AuthorizedBy.CredentialTag,
			filter.AuthorizedBy.Credential,
		)
	}
	// A filter on the voter kind alone matches most casts. The planner
	// still reaches them through the voter index, one random read per
	// cast, and sorts them all for any page; listing casts by slot instead
	// reads the history table in order. CROSS JOIN fixes that join order in
	// SQLite; the join conditions go in WHERE because PostgreSQL rejects ON
	// after CROSS JOIN.
	wide := filter.ProposalID == nil && len(filter.VoterCredentials) == 0 &&
		filter.AuthorizedBy == nil
	from := ` FROM governance_vote_history h
JOIN governance_vote v ON v.id = h.vote_id
JOIN governance_proposal p ON p.id = v.proposal_id AND p.deleted_slot IS NULL`
	where := " WHERE h.deleted = false" + voteWhere
	if wide {
		from = ` FROM governance_vote_history h
CROSS JOIN governance_vote v
CROSS JOIN governance_proposal p`
		where += ` AND v.id = h.vote_id AND p.id = v.proposal_id
AND p.deleted_slot IS NULL`
	}
	// The count leaves out the joins locating each cast's transaction: a
	// transaction hash is unique and applied_transaction is keyed by it, so
	// neither changes the number of rows, and probing them per cast is most
	// of the count's cost.
	countQuery, countArgs := "SELECT COUNT(*)"+from+where, args
	if wide {
		countQuery, countArgs = wideGovernanceVoteCount(filter.VoterType)
	}
	var total int
	if err := db.QueryRowContext(
		ctx, countQuery, countArgs...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count governance votes: %w", err)
	}
	if total == 0 || offset >= total {
		return ret, total, nil
	}
	dir := orderDirectionFromString(order)
	pageWhere, pageArgs, pageOffset := where, args, offset
	if wide {
		window, err := governanceVoteSlotWindow(
			ctx, db, voteWhere, args, limit, offset, dir,
		)
		if err != nil {
			return nil, 0, err
		}
		pageWhere += window.where
		pageArgs = append(slices.Clone(args), window.args...)
		pageOffset = offset - window.before
	}
	query, queryArgs := addLimitOffset(
		`SELECT v.id, v.proposal_id, v.voter_type, v.voter_credential_tag,
v.voter_credential, h.vote, h.anchor_url, h.anchor_hash, v.added_slot,
v.vote_updated_slot,
COALESCE((SELECT MIN(tomb.transition_slot) FROM governance_vote_history tomb
 WHERE tomb.vote_id = h.vote_id AND tomb.deleted = true
   AND (tomb.transition_slot > h.transition_slot
     OR (tomb.transition_slot = h.transition_slot AND tomb.id > h.id))
   AND NOT EXISTS (
       SELECT 1 FROM governance_vote_history recast
       WHERE recast.vote_id = h.vote_id AND recast.deleted = false
         AND (recast.transition_slot > h.transition_slot
           OR (recast.transition_slot = h.transition_slot
               AND recast.id > h.id))
         AND (recast.transition_slot < tomb.transition_slot
           OR (recast.transition_slot = tomb.transition_slot
               AND recast.id < tomb.id)))), v.deleted_slot),
p.tx_hash, p.action_index, p.action_type,
h.transition_slot, h.tx_hash, h.cert_index,
(SELECT COUNT(*) FROM governance_vote_history same
 WHERE same.vote_id = h.vote_id AND same.transition_slot = h.transition_slot
   AND same.deleted = false AND same.id < h.id),
(SELECT COUNT(*) FROM governance_vote_history same
 WHERE same.vote_id = h.vote_id AND same.transition_slot = h.transition_slot
   AND same.deleted = false),
CASE WHEN EXISTS (
    SELECT 1 FROM governance_vote_history earlier
    WHERE earlier.vote_id = h.vote_id AND earlier.deleted = false
      AND earlier.transition_slot < h.transition_slot
) THEN 0 ELSE 1 END,
CASE WHEN v.deleted_slot IS NULL AND NOT EXISTS (
    SELECT 1 FROM governance_vote_history later
    WHERE later.vote_id = h.vote_id AND later.deleted = false
      AND (later.transition_slot > h.transition_slot
        OR (later.transition_slot = h.transition_slot AND later.id > h.id))
) THEN 1 ELSE 0 END`+from+`
LEFT JOIN "transaction" cast_tx ON cast_tx.hash = h.tx_hash
LEFT JOIN applied_transaction cast_at ON cast_at.tx_id = cast_tx.id`+
			pageWhere+governanceVoteCastOrder(dir),
		pageArgs, limit, pageOffset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query governance votes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.GovernanceVoteRow
		var anchorURL sql.NullString
		var certIndex sql.NullInt64
		var counted int64
		var earliest int64
		if err := rows.Scan(
			&row.Vote.ID, &row.Vote.ProposalID, &row.Vote.VoterType,
			&row.Vote.VoterCredentialTag, &row.Vote.VoterCredential,
			&row.Vote.Vote, &anchorURL, &row.Vote.AnchorHash,
			&row.Vote.AddedSlot, &row.Vote.VoteUpdatedSlot,
			&row.Vote.DeletedSlot, &row.ProposalTxHash,
			&row.ProposalActionIndex, &row.ProposalActionType, &row.CastSlot,
			&row.CastTxHash, &certIndex, &row.CastSlotRank,
			&row.CastSlotCount, &earliest, &counted,
		); err != nil {
			return nil, 0, err
		}
		row.Vote.AnchorURL = anchorURL.String
		if certIndex.Valid {
			if certIndex.Int64 < 0 || certIndex.Int64 > math.MaxUint32 {
				return nil, 0, fmt.Errorf(
					"vote cast index %d out of range", certIndex.Int64,
				)
			}
			row.CastCertIndex = uint32(certIndex.Int64)
		}
		row.Counted = counted != 0
		row.CastSlotEarliest = earliest != 0
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// wideGovernanceVoteCount counts the casts that the voter kind filter, or no
// filter, matches on live proposals by subtraction: every live cast, less
// those of the other voter kinds and those on deleted proposals. Counting
// the matches directly joins each cast to its vote, and the kind filtered
// alone holds nearly every cast, so the subtracted sets are the small ones.
// The other kinds are two index ranges rather than a <> test, which SQLite
// answers by reading the whole voter index.
//
// The subtraction is exact because no cast outlives its vote, and no vote
// outlives its proposal row: a rollback removes a proposal only together
// with the votes added after it, and history goes with its vote.
func wideGovernanceVoteCount(voterType *uint8) (string, []any) {
	query := `SELECT (SELECT COUNT(*) FROM governance_vote_history
 WHERE deleted = false)`
	var args []any
	kind := ""
	if voterType != nil {
		query += ` - (SELECT COUNT(*) FROM governance_vote v
CROSS JOIN governance_vote_history h
WHERE (v.voter_type < ? OR v.voter_type > ?)
AND h.vote_id = v.id AND h.deleted = false)`
		args = append(args, *voterType, *voterType)
		kind = " AND v.voter_type = ?"
	}
	query += ` - (SELECT COUNT(*) FROM governance_proposal p
CROSS JOIN governance_vote v
CROSS JOIN governance_vote_history h
WHERE p.deleted_slot IS NOT NULL AND v.proposal_id = p.id` + kind + `
AND h.vote_id = v.id AND h.deleted = false)`
	if voterType != nil {
		args = append(args, *voterType)
	}
	return query, args
}

// governanceVoteWindow bounds a page of casts to the slots it spans.
type governanceVoteWindow struct {
	where string
	args  []any
	// before counts the matching casts ahead of the window's first slot.
	before int
}

// governanceVoteSlotWindow finds the slots of a page's first and last casts
// in the order dir, and how many casts come before the first slot. The
// casts of a slot are ordered by their block position, which the history
// table does not hold, so the window spans whole slots and the page query
// orders within them. offset must be below the number of matching casts.
//
// Each lookup walks the slot index from the start of dir and stops at the
// cast it needs. The always-true range on transition_slot is what makes
// SQLite take the index here: without it, a LIMIT 1 or an OFFSET leads the
// planner to read every cast and sort them.
func governanceVoteSlotWindow(
	ctx context.Context,
	db queryer,
	voteWhere string,
	voteArgs []any,
	limit int,
	offset int,
	dir string,
) (governanceVoteWindow, error) {
	matching := ` FROM governance_vote_history h
WHERE h.deleted = false AND h.transition_slot >= 0 AND EXISTS (
SELECT 1 FROM governance_vote v
JOIN governance_proposal p ON p.id = v.proposal_id AND p.deleted_slot IS NULL
WHERE v.id = h.vote_id` + voteWhere + `)`
	slotAt := func(position int) (uint64, bool, error) {
		query, args := addLimitOffset(
			"SELECT h.transition_slot"+matching+
				" ORDER BY h.transition_slot "+dir,
			slices.Clone(voteArgs), 1, position,
		)
		var slot uint64
		err := db.QueryRowContext(ctx, query, args...).Scan(&slot)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		if err != nil {
			return 0, false, fmt.Errorf("locate governance vote page: %w", err)
		}
		return slot, true, nil
	}
	first, found, err := slotAt(offset)
	if err != nil {
		return governanceVoteWindow{}, err
	}
	if !found {
		return governanceVoteWindow{}, errors.New(
			"locate governance vote page: offset past the last cast",
		)
	}
	ahead, start, through := " < ?", " >= ?", " <= ?"
	if dir == "DESC" {
		ahead, start, through = " > ?", " <= ?", " >= ?"
	}
	window := governanceVoteWindow{
		where: " AND h.transition_slot" + start,
		args:  []any{first},
	}
	if limit > 0 {
		last, found, err := slotAt(offset + limit - 1)
		if err != nil {
			return governanceVoteWindow{}, err
		}
		if found {
			window.where += " AND h.transition_slot" + through
			window.args = append(window.args, last)
		}
	}
	if offset > 0 {
		if err := db.QueryRowContext(
			ctx,
			"SELECT COUNT(*)"+matching+" AND h.transition_slot"+ahead,
			append(slices.Clone(voteArgs), first)...,
		).Scan(&window.before); err != nil {
			return governanceVoteWindow{}, fmt.Errorf(
				"count governance votes before page: %w", err,
			)
		}
	}
	return window, nil
}

// governanceVoteCastOrder orders vote casts as db-sync lists its
// voting_procedure rows: by block, by the transaction's position in its
// block, then in the ledger's order of a transaction's voting procedures. The
// ledger keys them by voter, ordered by voter kind (committee, DRep, stake
// pool), then credential with a script hash before a key hash, then hash
// bytes; each voter's procedures are keyed by governance action id. The
// history row id cannot order a transaction's casts: they are written while
// ranging over a Go map, so their ids follow no ledger order. A cast journaled
// without its transaction (before v48) has no block position; the -1 sentinel
// keeps it ahead of the slot's located casts, block index 0 included.
func governanceVoteCastOrder(dir string) string {
	rev := "DESC"
	if dir == "DESC" {
		rev = "ASC"
	}
	return " ORDER BY h.transition_slot " + dir +
		", COALESCE(cast_at.block_index, -1) " + dir +
		", v.voter_type " + dir +
		", v.voter_credential_tag " + rev +
		", v.voter_credential " + dir +
		", p.tx_hash " + dir +
		", p.action_index " + dir +
		", h.id " + dir
}

const drepUpdatesQuery = `
SELECT item.added_slot AS added_slot, tx.block_index AS block_index,
       c.cert_index AS cert_index, txh.hash AS tx_hash, ? AS action,
       item.deposit_amount AS deposit
FROM registration_drep item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.credential_tag = ? AND item.drep_credential = ?
UNION ALL
SELECT item.added_slot, tx.block_index, c.cert_index, txh.hash, ?,
       item.deposit_amount
FROM deregistration_drep item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.credential_tag = ? AND item.drep_credential = ?
UNION ALL
SELECT item.added_slot, tx.block_index, c.cert_index, txh.hash, ?, NULL
FROM update_drep item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.credential_tag = ? AND item.credential = ?`

// unattributedCommitteeVotesQuery finds a committee voter no authorization
// maps to a cold credential. SQLite runs the EXCEPT as a merge of two
// covering indexes read in order, where the correlated NOT EXISTS form probes
// the authorization index once per vote. Other dialects keep the NOT EXISTS
// form: MySQL has EXCEPT only from 8.0.31, and there a NULL on the right of
// an EXCEPT removes rows from its left.
const unattributedCommitteeVotesQuery = `SELECT 1 FROM (
SELECT voter_credential_tag, voter_credential FROM governance_vote
WHERE voter_type = ?
EXCEPT
SELECT hot_credential_tag, host_credential FROM auth_committee_hot
) unattributed
LIMIT 1`

const unattributedCommitteeVotesProbeQuery = `SELECT 1 FROM governance_vote v
WHERE v.voter_type = ?
  AND NOT EXISTS (SELECT 1 FROM auth_committee_hot a
    WHERE a.hot_credential_tag = v.voter_credential_tag
      AND a.host_credential = v.voter_credential)
LIMIT 1`

func (s *Store) HasUnattributedCommitteeVotes(
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	query := unattributedCommitteeVotesProbeQuery
	if s.dialect.Name() == "sqlite" {
		query = unattributedCommitteeVotesQuery
	}
	var found int
	err = db.QueryRowContext(ctx, query, models.VoterTypeCC).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find unattributed committee votes: %w", err)
	}
	return true, nil
}

// GetDRepUpdates returns a DRep's registration, update and deregistration
// certificates in chain order, along with the unpaginated count.
func (s *Store) GetDRepUpdates(
	credentialTag uint8,
	credential []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.DRepUpdateRow, int, error) {
	ret := []models.DRepUpdateRow{}
	if len(credential) == 0 {
		return ret, 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	args := []any{
		"registered", credentialTag, credential,
		"deregistered", credentialTag, credential,
		"updated", credentialTag, credential,
	}
	var total int
	if err := db.QueryRowContext(
		ctx, "SELECT COUNT(*) FROM ("+drepUpdatesQuery+") events", args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count drep updates: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	dir := orderDirectionFromString(order)
	query, queryArgs := addLimitOffset(
		"SELECT tx_hash, cert_index, action, deposit FROM ("+drepUpdatesQuery+
			") events ORDER BY added_slot "+dir+", block_index "+dir+
			", cert_index "+dir,
		args, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query drep updates: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.DRepUpdateRow
		var deposit sql.NullString
		if err := rows.Scan(
			&row.TxHash, &row.CertIndex, &row.Action, &deposit,
		); err != nil {
			return nil, 0, err
		}
		if deposit.Valid {
			value, err := parseNullUint64("drep deposit", deposit)
			if err != nil {
				return nil, 0, err
			}
			row.Deposit = &value
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// GetDRepDelegatorStakes returns the registered credentials delegating to a
// DRep with their live stake, in delegation order, along with the
// unpaginated count. predefined selects an always-abstain or
// always-no-confidence DRep, which has no credential of its own.
func (s *Store) GetDRepDelegatorStakes(
	credentialTag uint8,
	credential []byte,
	predefined *uint64,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.PoolDelegatorRow, int, error) {
	ret := []models.PoolDelegatorRow{}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	var from, pageFrom string
	var args, pageArgs []any
	var orderBy string
	switch {
	case predefined != nil:
		// The count reads only the drep_type index. It does not test a.drep,
		// because a predefined DRep type never carries a credential, and it
		// leaves out the stake, which is unique per credential and so cannot
		// change the number of rows.
		where := `
WHERE a.drep_type = ? AND a.active = TRUE`
		stake := `
LEFT JOIN reward_live_stake rls ON rls.credential_tag = a.credential_tag
 AND rls.staking_key = a.staking_key AND rls.registered = TRUE`
		from = " FROM account a" + where
		args = []any{*predefined}
		// Delegators are listed in the chain order of the vote delegation
		// that put them on this DRep, as Blockfrost orders by
		// delegation_vote.id, not by account.added_slot, which any later
		// certificate on the account moves, nor by certificate_id, which
		// is assigned at ingestion. The account's current delegation is to
		// this DRep, so its newest certificate delegating here is that
		// delegation. An account restored from a ledger snapshot has no
		// certificate rows and sorts first.
		var delegations []string
		for _, table := range []string{
			"vote_delegation",
			"stake_vote_delegation",
			"vote_registration_delegation",
			"stake_vote_registration_delegation",
		} {
			delegations = append(delegations, `
  SELECT d.credential_tag, d.staking_key, d.added_slot,
   COALESCE(t.block_index, 0) block_index,
   COALESCE(c.cert_index, 0) cert_index
  FROM `+table+` d
  LEFT JOIN certs c ON c.id = d.certificate_id
  LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
  WHERE d.drep_type = ?`)
		}
		pageFrom = ` FROM account a
LEFT JOIN (
 SELECT credential_tag, staking_key, added_slot, block_index, cert_index,
  ROW_NUMBER() OVER (
   PARTITION BY credential_tag, staking_key
   ORDER BY added_slot DESC, block_index DESC, cert_index DESC
  ) newest
 FROM (` + strings.Join(delegations, `
  UNION ALL`) + `
 ) delegations
) latest ON latest.credential_tag = a.credential_tag
 AND latest.staking_key = a.staking_key AND latest.newest = 1` + stake + where
		pageArgs = []any{
			*predefined, *predefined, *predefined, *predefined, *predefined,
		}
		orderBy = "COALESCE(latest.added_slot, 0) %s," +
			" COALESCE(latest.block_index, 0) %[1]s," +
			" COALESCE(latest.cert_index, 0) %[1]s, a.added_slot %[1]s," +
			" a.credential_tag %[1]s, a.staking_key %[1]s"
	case len(credential) > 0:
		from = ` FROM drep_delegator d
JOIN account a ON a.credential_tag = d.stake_credential_tag
 AND a.staking_key = d.stake_credential AND a.active = TRUE
LEFT JOIN reward_live_stake rls ON rls.credential_tag = a.credential_tag
 AND rls.staking_key = a.staking_key AND rls.registered = TRUE
WHERE d.drep_credential_tag = ? AND d.drep_credential = ?
 AND d.removed_slot IS NULL`
		args = []any{credentialTag, credential}
		pageFrom, pageArgs = from, args
		orderBy = "d.added_slot %s, d.id %[1]s"
	default:
		return ret, 0, nil
	}
	var total int
	if err := db.QueryRowContext(
		ctx, "SELECT COUNT(*)"+from, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count drep delegators: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	query, queryArgs := addLimitOffset(
		"SELECT a.credential_tag, a.staking_key, rls.total_stake"+pageFrom+
			" ORDER BY "+fmt.Sprintf(orderBy, orderDirectionFromString(order)),
		pageArgs, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query drep delegators: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.PoolDelegatorRow
		var stake sql.NullString
		if err := rows.Scan(&row.CredentialTag, &row.StakingKey, &stake); err != nil {
			return nil, 0, err
		}
		if row.Stake, err = parseNullUint64("drep delegator stake", stake); err != nil {
			return nil, 0, err
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}
