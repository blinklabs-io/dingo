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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"github.com/blinklabs-io/dingo/database/models"
)

// Folding a credited round writes each claimed credit to account.reward and
// marks its reward_account_output row folded. A credit of a round whose
// snapshot epoch is at or above the journal watermark writes no
// account_reward_delta row: the folded output, the round's boundary slot and
// the watermark identify it, so the readers that consult the journal for
// credits (rollback and historical reward reconstruction) read it from there.
//
// The watermark is the first snapshot epoch the new rule covers. The first
// fold that omits a journal row sets it above every round the store holds, so
// the credits of those rounds keep their journal rows however late they fold,
// and it is never moved. A store without the key journals every credit.
//
// The rule applies to a store whose credited-round folds all pass
// AddAccountRewardsByCredential credits carrying FoldedRoundEpoch, as the
// indexer's do. Such a credit is journaled at its round's boundary slot, which
// the readers use for the unjournaled one too, and in the same position
// against a withdrawal: the fold runs before the withdrawal that reads the
// balance.

// ensureRewardCreditJournalWatermark returns the watermark, setting it first
// when the store holds none: one above the newest credited round's snapshot
// epoch, or 0 when no round exists.
func (s *Store) ensureRewardCreditJournalWatermark(
	ctx context.Context,
	db queryer,
) (uint64, error) {
	epoch, ok, err := s.rewardCreditJournalWatermark(ctx, db)
	if err != nil || ok {
		return epoch, err
	}
	var next sql.NullInt64
	if err := db.QueryRowContext(ctx,
		`SELECT MAX(snapshot_epoch) FROM reward_credit_round`,
	).Scan(&next); err != nil {
		return 0, fmt.Errorf("read newest reward credit round: %w", err)
	}
	if next.Valid {
		if next.Int64 < 0 {
			return 0, fmt.Errorf(
				"invalid reward credit round epoch %d", next.Int64,
			)
		}
		epoch = uint64(next.Int64) + 1
	}
	if err := s.upsertSyncState(
		ctx, db, models.RewardCreditJournalWatermarkKey,
		strconv.FormatUint(epoch, 10),
	); err != nil {
		return 0, fmt.Errorf("set reward credit journal watermark: %w", err)
	}
	return epoch, nil
}

// rewardCreditJournalWatermark reads the watermark; ok is false when the store
// has none, and every credit is then journaled.
func (s *Store) rewardCreditJournalWatermark(
	ctx context.Context,
	db queryer,
) (epoch uint64, ok bool, err error) {
	var raw string
	err = db.QueryRowContext(ctx, s.dialect.Rebind(
		`SELECT value FROM sync_state WHERE sync_key = ?`,
	), models.RewardCreditJournalWatermarkKey).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf(
			"read reward credit journal watermark: %w", err,
		)
	}
	epoch, err = strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf(
			"parse reward credit journal watermark %q: %w", raw, err,
		)
	}
	return epoch, true, nil
}

// unjournaledRewardCredit is a credit of a folded output whose journal row was
// omitted, at its round's boundary slot.
type unjournaledRewardCredit struct {
	tag    uint8
	key    []byte
	amount uint64
	slot   uint64
}

// unjournaledRewardCreditsSQL is the query of unjournaledRewardCreditsAfter:
// the watermark and the slot, then the credential arguments, in that order.
// Without a credential it is driven from the rounds after the slot, each
// probing the epoch-leading unique index, as rollbackUnfoldRewardAccountOutputsSQL
// does; SQLite is told the index because its statistics, taken while the table
// was small, can choose a scan. With credentials it searches the full
// credential index, which reads folded rows; the partial index holds only
// unfolded ones. A catch-up drops that index, and historicalRewardsAtBoundary
// then reads without credentials once (unjournaledRewardCreditsOf).
func (s *Store) unjournaledRewardCreditsSQL(credentialPredicate string) string {
	table := "reward_account_output rao"
	where := ""
	if credentialPredicate == "" {
		if s.dialect.Name() == "sqlite" {
			table += " INDEXED BY idx_reward_account_output_epoch_pool_cred_type"
		}
	} else {
		where = " AND (" + credentialPredicate + ")"
	}
	return `
SELECT rao.credential_tag, rao.staking_key, rao.amount, rao.boundary_slot
FROM ` + table + `
WHERE rao.epoch IN (
    SELECT rcr.snapshot_epoch FROM reward_credit_round rcr
    WHERE rcr.snapshot_epoch >= ? AND rcr.boundary_slot > ?
  )
  AND rao.spendable AND NOT rao.guarded AND rao.folded` + where
}

// rewardCredentialEpochIndex is the full credential index of
// reward_account_output. The deferred-index cycle of a catch-up drops it.
const rewardCredentialEpochIndex = "idx_reward_account_output_credential_epoch" //nolint:gosec // an index name, not a credential

// unjournaledRewardCreditsAfter lists the credits of folded outputs of
// credited rounds at or above the watermark whose round's boundary slot is
// after slot, for the credentials credentialPredicate selects (qualified with
// rao; "" selects all). It is the set a journal read at the same slot would
// have returned as credit rows.
func (s *Store) unjournaledRewardCreditsAfter(
	ctx context.Context,
	db queryer,
	slot uint64,
	credentialPredicate string,
	credentialArgs []any,
) ([]unjournaledRewardCredit, error) {
	watermark, ok, err := s.rewardCreditJournalWatermark(ctx, db)
	if err != nil || !ok {
		return nil, err
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	sqlWatermark, err := checkedInt64(watermark)
	if err != nil {
		return nil, err
	}
	args := []any{sqlWatermark, sqlSlot}
	if credentialPredicate != "" {
		args = append(args, credentialArgs...)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		s.unjournaledRewardCreditsSQL(credentialPredicate),
	), args...)
	if err != nil {
		return nil, fmt.Errorf("read unjournaled reward credits: %w", err)
	}
	defer rows.Close()
	var ret []unjournaledRewardCredit
	err = scanUnjournaledRewardCredits(rows, nil, func(item unjournaledRewardCredit) {
		ret = append(ret, item)
	})
	return ret, err
}

// unjournaledRewardCreditsOf lists, by credential, the credits
// unjournaledRewardCreditsAfter would return for the selected credentials. It
// reads every credited round after slot once, through the epoch-leading unique
// index, and keeps only the selected credentials' rows, so it does not depend
// on a credential index and its cost does not grow with the number of
// credentials. The map is never nil.
func (s *Store) unjournaledRewardCreditsOf(
	ctx context.Context,
	db queryer,
	slot uint64,
	selected map[historicalRewardKey]struct{},
) (map[historicalRewardKey][]unjournaledRewardCredit, error) {
	ret := make(map[historicalRewardKey][]unjournaledRewardCredit)
	watermark, ok, err := s.rewardCreditJournalWatermark(ctx, db)
	if err != nil || !ok {
		return ret, err
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	sqlWatermark, err := checkedInt64(watermark)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		s.unjournaledRewardCreditsSQL(""),
	), sqlWatermark, sqlSlot)
	if err != nil {
		return nil, fmt.Errorf("read unjournaled reward credits: %w", err)
	}
	defer rows.Close()
	err = scanUnjournaledRewardCredits(rows, selected, func(item unjournaledRewardCredit) {
		ref := historicalRewardKey{tag: item.tag, key: string(item.key)}
		ret[ref] = append(ret[ref], item)
	})
	return ret, err
}

// scanUnjournaledRewardCredits passes each nonzero credit of rows to add, only
// those of a selected credential unless selected is nil.
func scanUnjournaledRewardCredits(
	rows *sql.Rows,
	selected map[historicalRewardKey]struct{},
	add func(unjournaledRewardCredit),
) error {
	for rows.Next() {
		var item unjournaledRewardCredit
		var tag, boundary int64
		var amount sql.NullString
		if err := rows.Scan(&tag, &item.key, &amount, &boundary); err != nil {
			return err
		}
		item.tag = uint8(tag)        //nolint:gosec // stored from uint8
		item.slot = uint64(boundary) //nolint:gosec // read back from an int64 column
		if selected != nil {
			if _, ok := selected[historicalRewardKey{
				tag: item.tag, key: string(item.key),
			}]; !ok {
				continue
			}
		}
		var err error
		item.amount, err = parseNullUint64("unjournaled reward credit", amount)
		if err != nil {
			return err
		}
		if item.amount == 0 {
			continue
		}
		add(item)
	}
	return rows.Err()
}
