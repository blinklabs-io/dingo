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

//nolint:gosec // SQL INTEGER mappings preserve the existing unsigned domain API.
package sqlstore

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
)

func (s *Store) SaveRewardAdaPots(
	pots *models.RewardAdaPots,
	txn types.Txn,
) error {
	if pots == nil {
		return errors.New("save reward ADA pots: pots are nil")
	}
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	epoch, err := checkedInt64(pots.Epoch)
	if err != nil {
		return err
	}
	capturedSlot, err := checkedInt64(pots.CapturedSlot)
	if err != nil {
		return err
	}
	var importedEpochFees sql.NullString
	if pots.ImportedEpochFees != nil {
		importedEpochFees = sql.NullString{
			String: decimalUint64(*pots.ImportedEpochFees),
			Valid:  true,
		}
	}
	id, err := queries.SaveRewardAdaPots(
		ctx,
		sqlitequery.SaveRewardAdaPotsParams{
			Epoch:             epoch,
			Treasury:          decimalUint64(pots.Treasury),
			Reserves:          decimalUint64(pots.Reserves),
			Fees:              decimalUint64(pots.Fees),
			Rewards:           decimalUint64(pots.Rewards),
			CapturedSlot:      capturedSlot,
			ImportedEpochFees: importedEpochFees,
		},
	)
	if err != nil {
		return fmt.Errorf("save reward ADA pots: %w", err)
	}
	pots.ID = uint(id)
	return nil
}

func (s *Store) GetRewardAdaPots(
	epoch uint64,
	txn types.Txn,
) (*models.RewardAdaPots, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	row, err := queries.GetRewardAdaPots(ctx, sqlEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get reward ADA pots: %w", err)
	}
	treasury, err := parseUint64("treasury", row.Treasury)
	if err != nil {
		return nil, err
	}
	reserves, err := parseUint64("reserves", row.Reserves)
	if err != nil {
		return nil, err
	}
	fees, err := parseUint64("fees", row.Fees)
	if err != nil {
		return nil, err
	}
	rewards, err := parseUint64("rewards", row.Rewards)
	if err != nil {
		return nil, err
	}
	var importedEpochFees *types.Uint64
	if row.ImportedEpochFees.Valid {
		imported, err := parseUint64(
			"imported_epoch_fees",
			row.ImportedEpochFees.String,
		)
		if err != nil {
			return nil, err
		}
		importedEpochFees = (*types.Uint64)(&imported)
	}
	return &models.RewardAdaPots{
		ID:                uint(row.ID),
		Epoch:             uint64(row.Epoch),
		Treasury:          types.Uint64(treasury),
		Reserves:          types.Uint64(reserves),
		Fees:              types.Uint64(fees),
		Rewards:           types.Uint64(rewards),
		ImportedEpochFees: importedEpochFees,
		CapturedSlot:      uint64(row.CapturedSlot),
	}, nil
}

func (s *Store) SaveRewardSnapshot(
	snapshot *models.RewardSnapshot,
	txn types.Txn,
) error {
	if snapshot == nil {
		return errors.New("save reward snapshot: snapshot is nil")
	}
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	params, err := rewardSnapshotParams(snapshot)
	if err != nil {
		return err
	}
	id, err := queries.SaveRewardSnapshot(
		ctx,
		sqlitequery.SaveRewardSnapshotParams(params),
	)
	if err != nil {
		return fmt.Errorf("save reward snapshot: %w", err)
	}
	snapshot.ID = uint(id)
	return nil
}

func (s *Store) SaveRewardSeedFailure(
	epoch uint64,
	snapshotType string,
	reason string,
	capturedSlot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlSlot, err := checkedInt64(capturedSlot)
	if err != nil {
		return err
	}
	if err := s.operationalQueries(db).SaveRewardSeedFailure(
		ctx,
		sqlitequery.SaveRewardSeedFailureParams{
			Epoch:         sqlEpoch,
			SnapshotType:  snapshotType,
			FailureReason: reason,
			CapturedSlot:  sqlSlot,
		},
	); err != nil {
		return fmt.Errorf("save reward seed failure: %w", err)
	}
	return nil
}

// SaveImportedPoolBlockCounts records the per-pool block counts a bootstrap
// snapshot carries for one epoch. The rows are the node's only source of pool
// performance for an epoch that ended below its trust anchor.
func (s *Store) SaveImportedPoolBlockCounts(
	counts []models.ImportedPoolBlockCount,
	txn types.Txn,
) error {
	if len(counts) == 0 {
		return nil
	}
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	for _, count := range counts {
		sqlEpoch, err := checkedInt64(count.Epoch)
		if err != nil {
			return err
		}
		sqlBlocks, err := checkedInt64(count.BlocksProduced)
		if err != nil {
			return err
		}
		sqlSlot, err := checkedInt64(count.CapturedSlot)
		if err != nil {
			return err
		}
		if err := queries.SaveImportedPoolBlockCount(
			ctx,
			sqlitequery.SaveImportedPoolBlockCountParams{
				Epoch:          sqlEpoch,
				PoolKeyHash:    count.PoolKeyHash,
				BlocksProduced: sqlBlocks,
				CapturedSlot:   sqlSlot,
			},
		); err != nil {
			return fmt.Errorf("save imported pool block count: %w", err)
		}
	}
	return nil
}

// SaveImportedEpochBlockTotal records that an epoch's block counts came from a
// bootstrap snapshot, and the total the per-pool rows sum to. The row is what
// distinguishes a certified zero-block epoch from an epoch nothing was
// imported for; the per-pool rows alone cannot, because a BlocksMade map with
// no entries writes none.
func (s *Store) SaveImportedEpochBlockTotal(
	epoch uint64,
	totalBlocks uint64,
	capturedSlot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlTotal, err := checkedInt64(totalBlocks)
	if err != nil {
		return err
	}
	sqlSlot, err := checkedInt64(capturedSlot)
	if err != nil {
		return err
	}
	if err := s.operationalQueries(db).SaveImportedEpochBlockTotal(
		ctx,
		sqlitequery.SaveImportedEpochBlockTotalParams{
			Epoch:        sqlEpoch,
			TotalBlocks:  sqlTotal,
			CapturedSlot: sqlSlot,
		},
	); err != nil {
		return fmt.Errorf("save imported epoch block total: %w", err)
	}
	return nil
}

// GetImportedPoolBlockCounts returns an epoch's imported per-pool block counts
// keyed by pool key hash, and the epoch total they sum to. The bool reports
// whether block counts were imported for the epoch at all; false means the
// counts are unknown, which is not the same answer as a zero-block epoch.
//
// The stored total is compared against the rows rather than derived from them.
// A per-pool set truncated by a partial write would otherwise present as a
// smaller but self-consistent epoch, which raises every surviving pool's share
// of the blocks and over-credits its rewards.
func (s *Store) GetImportedPoolBlockCounts(
	epoch uint64,
	txn types.Txn,
) (map[string]uint64, uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, false, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, 0, false, err
	}
	queries := s.operationalQueries(db)
	storedTotal, err := queries.GetImportedEpochBlockTotal(ctx, sqlEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, fmt.Errorf(
			"get imported epoch block total: %w",
			err,
		)
	}
	if storedTotal < 0 {
		return nil, 0, false, fmt.Errorf(
			"imported block total for epoch %d is negative: %d",
			epoch,
			storedTotal,
		)
	}
	rows, err := queries.GetImportedPoolBlockCounts(ctx, sqlEpoch)
	if err != nil {
		return nil, 0, false, fmt.Errorf(
			"get imported pool block counts: %w",
			err,
		)
	}
	ret := make(map[string]uint64, len(rows))
	var rowTotal uint64
	for _, row := range rows {
		if row.BlocksProduced < 0 {
			return nil, 0, false, fmt.Errorf(
				"imported pool block count for epoch %d pool %x is negative: %d",
				epoch,
				row.PoolKeyHash,
				row.BlocksProduced,
			)
		}
		ret[string(row.PoolKeyHash)] = uint64(row.BlocksProduced)
		rowTotal += uint64(row.BlocksProduced)
	}
	if rowTotal != uint64(storedTotal) {
		return nil, 0, false, fmt.Errorf(
			"imported pool block counts for epoch %d sum to %d, recorded total is %d",
			epoch,
			rowTotal,
			storedTotal,
		)
	}
	return ret, uint64(storedTotal), true, nil
}

// DeleteImportedPoolBlockCountsForEpoch removes an epoch's imported counts, so
// a re-import replaces them rather than merging into a stale set.
func (s *Store) DeleteImportedPoolBlockCountsForEpoch(
	epoch uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	if err := queries.DeleteImportedPoolBlockCountsForEpoch(
		ctx,
		sqlEpoch,
	); err != nil {
		return fmt.Errorf("delete imported pool block counts: %w", err)
	}
	if err := queries.DeleteImportedEpochBlockTotalForEpoch(
		ctx,
		sqlEpoch,
	); err != nil {
		return fmt.Errorf("delete imported epoch block total: %w", err)
	}
	return nil
}

func (s *Store) GetRewardSeedFailure(
	epoch uint64,
	snapshotType string,
	txn types.Txn,
) (string, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return "", err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return "", err
	}
	reason, err := s.operationalQueries(db).GetRewardSeedFailure(
		ctx,
		sqlitequery.GetRewardSeedFailureParams{
			Epoch:        sqlEpoch,
			SnapshotType: snapshotType,
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get reward seed failure: %w", err)
	}
	return reason, nil
}

// GetRewardSeedFailureSlot returns the durable imported reward-basis failure
// and the slot it was captured at, or an empty reason when none was recorded.
func (s *Store) GetRewardSeedFailureSlot(
	epoch uint64,
	snapshotType string,
	txn types.Txn,
) (string, uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return "", 0, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return "", 0, err
	}
	var reason string
	var slot int64
	err = db.QueryRowContext(ctx, `
SELECT failure_reason, captured_slot
FROM reward_seed_failure
WHERE epoch = ? AND snapshot_type = ?`, sqlEpoch, snapshotType,
	).Scan(&reason, &slot)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, fmt.Errorf("get reward seed failure slot: %w", err)
	}
	if slot < 0 {
		return "", 0, fmt.Errorf(
			"reward seed failure slot %d is negative",
			slot,
		)
	}
	return reason, uint64(slot), nil
}

func (s *Store) DeleteRewardSeedFailure(
	epoch uint64,
	snapshotType string,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if err := s.operationalQueries(db).DeleteRewardSeedFailure(
		ctx,
		sqlitequery.DeleteRewardSeedFailureParams{
			Epoch:        sqlEpoch,
			SnapshotType: snapshotType,
		},
	); err != nil {
		return fmt.Errorf("delete reward seed failure: %w", err)
	}
	return nil
}

func (s *Store) DeleteProvisionalRewardSnapshot(
	epoch uint64,
	snapshotType string,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.operationalQueries(db).DeleteProvisionalRewardSnapshot(
				ctx,
				sqlitequery.DeleteProvisionalRewardSnapshotParams{
					Epoch:        sqlEpoch,
					SnapshotType: snapshotType,
				},
			)
		},
	)
	if err != nil {
		return fmt.Errorf("delete provisional reward snapshot: %w", err)
	}
	return nil
}

func (s *Store) GetRewardSnapshot(
	epoch uint64,
	snapshotType string,
	txn types.Txn,
) (*models.RewardSnapshot, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	row, err := queries.GetRewardSnapshot(
		ctx,
		sqlitequery.GetRewardSnapshotParams{
			Epoch:        sqlEpoch,
			SnapshotType: snapshotType,
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get reward snapshot: %w", err)
	}
	return rewardSnapshotFromSQLite(row)
}

func (s *Store) SaveRewardPoolInputs(
	inputs []*models.RewardPoolInput,
	txn types.Txn,
) error {
	return s.saveRewardRows(
		"pool inputs",
		len(inputs),
		txn,
		func(queries *sqlitequery.Queries, ctx context.Context, index int) error {
			input := inputs[index]
			if input == nil {
				return errors.New("input is nil")
			}
			params, err := rewardPoolInputParams(input)
			if err != nil {
				return err
			}
			id, err := queries.SaveRewardPoolInput(
				ctx,
				params,
			)
			if err != nil {
				return err
			}
			input.ID = uint(id)
			return nil
		},
	)
}

func (s *Store) GetRewardPoolInputs(
	epoch uint64,
	txn types.Txn,
) ([]*models.RewardPoolInput, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetRewardPoolInputs(ctx, sqlEpoch)
	if err != nil {
		return nil, fmt.Errorf("get reward pool inputs: %w", err)
	}
	ret := make([]*models.RewardPoolInput, 0, len(rows))
	for _, row := range rows {
		input, err := rewardPoolInputFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, input)
	}
	return ret, nil
}

func (s *Store) SaveRewardStakeInputs(
	inputs []*models.RewardStakeInput,
	txn types.Txn,
) error {
	if len(inputs) == 0 {
		return nil
	}
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.saveRewardStakeInputRows(ctx, db, inputs)
		},
	)
	if err != nil {
		return fmt.Errorf("save reward stake inputs: %w", err)
	}
	return nil
}

// saveRewardStakeInputRows saves inputs as full rows through db.
func (s *Store) saveRewardStakeInputRows(
	ctx context.Context,
	db queryer,
	inputs []*models.RewardStakeInput,
) error {
	params := make([]sqlitequery.SaveRewardStakeInputParams, len(inputs))
	for index, input := range inputs {
		if input == nil {
			return errors.New("save reward stake inputs: input is nil")
		}
		value, err := rewardStakeInputParams(input)
		if err != nil {
			return fmt.Errorf("save reward stake input %d: %w", index, err)
		}
		params[index] = value
	}
	// A multi-row upsert that names one unique key twice is rejected by
	// PostgreSQL; row-at-a-time saving let the last row win, so keep that.
	uniqueParams := make(
		[]sqlitequery.SaveRewardStakeInputParams,
		0,
		len(params),
	)
	latestIndex := make(map[rewardStakeInputKey]int, len(params))
	for _, value := range params {
		key := rewardStakeInputKeyOf(value)
		if index, ok := latestIndex[key]; ok {
			uniqueParams[index] = value
			continue
		}
		latestIndex[key] = len(uniqueParams)
		uniqueParams = append(uniqueParams, value)
	}
	// The credential-leading index takes one leaf walk instead of a random
	// leaf per row when rows arrive in its key order. IDs are read back by
	// key, so the order does not reach the caller.
	slices.SortStableFunc(
		uniqueParams,
		func(a, b sqlitequery.SaveRewardStakeInputParams) int {
			if c := cmp.Compare(a.CredentialTag, b.CredentialTag); c != 0 {
				return c
			}
			if c := bytes.Compare(a.StakingKey, b.StakingKey); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Epoch, b.Epoch); c != 0 {
				return c
			}
			return bytes.Compare(a.PoolKeyHash, b.PoolKeyHash)
		},
	)
	resolvedIDs := make(map[rewardStakeInputKey]uint, len(uniqueParams))
	if err := s.saveRewardStakeInputChunks(
		ctx, db, uniqueParams, resolvedIDs,
	); err != nil {
		return err
	}
	for index, value := range params {
		id, ok := resolvedIDs[rewardStakeInputKeyOf(value)]
		if !ok {
			return fmt.Errorf(
				"save reward stake inputs: missing ID at index %d", index,
			)
		}
		inputs[index].ID = id
	}
	return nil
}

// saveRewardStakeInputChunks writes params, one chunk per statement, and
// records each row's ID in ids. A delta epoch the rows name is converted to
// full rows first, so they amend the set the readers see.
func (s *Store) saveRewardStakeInputChunks(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardStakeInputParams,
	ids map[rewardStakeInputKey]uint,
) error {
	epochs := make([]int64, 0, len(params))
	for _, value := range params {
		epochs = append(epochs, value.Epoch)
	}
	if err := s.materializeRewardStakeInputEpochs(
		ctx, db, epochs,
	); err != nil {
		return err
	}
	// One statement per row cost ~200us of SQL parsing each on
	// SQLite, which at 1.3M mainnet delegators was minutes inside the
	// epoch-boundary transaction.
	chunkSize := min(1000, max(1, s.dialect.ParameterLimit()/9))
	for start := 0; start < len(params); start += chunkSize {
		end := min(start+chunkSize, len(params))
		chunkIDs, err := s.saveRewardStakeInputChunk(
			ctx, db, params[start:end],
		)
		if err != nil {
			return err
		}
		for index, id := range chunkIDs {
			ids[rewardStakeInputKeyOf(params[start+index])] = uint(id)
		}
	}
	return nil
}

type rewardStakeInputKey struct {
	epoch         int64
	poolKeyHash   string
	credentialTag int64
	stakingKey    string
}

func rewardStakeInputKeyOf(
	value sqlitequery.SaveRewardStakeInputParams,
) rewardStakeInputKey {
	return rewardStakeInputKey{
		epoch:         value.Epoch,
		poolKeyHash:   string(value.PoolKeyHash),
		credentialTag: value.CredentialTag,
		stakingKey:    string(value.StakingKey),
	}
}

func (s *Store) saveRewardStakeInputChunk(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardStakeInputParams,
) ([]int64, error) {
	if len(params) == 0 {
		return nil, nil
	}
	const columns = "pool_key_hash, staking_key, epoch, credential_tag, stake, owner, registered, captured_slot, boundary_slot"
	values := make([]string, len(params))
	args := make([]any, 0, len(params)*9)
	for index, value := range params {
		values[index] = "(?, ?, ?, ?, ?, ?, ?, ?, ?)"
		args = append(
			args,
			value.PoolKeyHash,
			value.StakingKey,
			value.Epoch,
			value.CredentialTag,
			value.Stake,
			value.Owner,
			value.Registered,
			value.CapturedSlot,
			value.BoundarySlot,
		)
	}
	query := `INSERT INTO reward_stake_input (` + columns + `)
VALUES ` + strings.Join(values, ", ") + `
ON CONFLICT (epoch, pool_key_hash, credential_tag, staking_key)
DO UPDATE SET stake = excluded.stake, owner = excluded.owner,
registered = excluded.registered, captured_slot = excluded.captured_slot,
boundary_slot = excluded.boundary_slot`
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		return nil, fmt.Errorf("insert reward stake input batch: %w", err)
	}
	rowSelectTemplate := "SELECT ? AS epoch, ? AS pool_key_hash, ? AS credential_tag, ? AS staking_key"
	switch s.dialect.Name() {
	case "postgres":
		// An untyped derived-table parameter resolves to text on
		// PostgreSQL, which then fails the join against BIGINT/BYTEA.
		rowSelectTemplate = "SELECT CAST(? AS BIGINT) AS epoch, CAST(? AS BYTEA) AS pool_key_hash, CAST(? AS BIGINT) AS credential_tag, CAST(? AS BYTEA) AS staking_key"
	case "mysql":
		// See addAccountRewardCreditBatch: MySQL character-set converts an
		// uncast derived-table parameter.
		rowSelectTemplate = "SELECT ? AS epoch, CAST(? AS BINARY) AS pool_key_hash, ? AS credential_tag, CAST(? AS BINARY) AS staking_key"
	}
	rowSelects := make([]string, len(params))
	lookupArgs := make([]any, 0, len(params)*4)
	for index, value := range params {
		rowSelects[index] = rowSelectTemplate
		lookupArgs = append(
			lookupArgs,
			value.Epoch,
			value.PoolKeyHash,
			value.CredentialTag,
			value.StakingKey,
		)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		`SELECT i.id, i.epoch, i.pool_key_hash, i.credential_tag, i.staking_key
FROM reward_stake_input i JOIN (`+strings.Join(rowSelects, " UNION ALL ")+`) v
ON i.epoch = v.epoch AND i.pool_key_hash = v.pool_key_hash AND
   i.credential_tag = v.credential_tag AND i.staking_key = v.staking_key`,
	), lookupArgs...)
	if err != nil {
		return nil, fmt.Errorf("lookup reward stake input batch IDs: %w", err)
	}
	defer rows.Close()
	ids := make(map[rewardStakeInputKey]int64, len(params))
	for rows.Next() {
		var id, epoch, credentialTag int64
		var poolKeyHash, stakingKey []byte
		if err := rows.Scan(
			&id, &epoch, &poolKeyHash, &credentialTag, &stakingKey,
		); err != nil {
			return nil, fmt.Errorf("scan reward stake input batch IDs: %w", err)
		}
		ids[rewardStakeInputKey{
			epoch, string(poolKeyHash), credentialTag, string(stakingKey),
		}] = id
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate reward stake input batch IDs: %w", err)
	}
	result := make([]int64, len(params))
	for index, value := range params {
		id, ok := ids[rewardStakeInputKeyOf(value)]
		if !ok {
			return nil, fmt.Errorf(
				"reward stake input batch missing key at index %d", index,
			)
		}
		result[index] = id
	}
	return result, nil
}

func (s *Store) GetRewardStakeInputs(
	epoch uint64,
	txn types.Txn,
) ([]*models.RewardStakeInput, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	mark, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return nil, err
	}
	if delta {
		return s.readRewardStakeInputDeltaSet(
			ctx, db, sqlEpoch, mark, nil, nil,
		)
	}
	rows, err := queries.GetRewardStakeInputs(ctx, sqlEpoch)
	if err != nil {
		return nil, fmt.Errorf("get reward stake inputs: %w", err)
	}
	ret := make([]*models.RewardStakeInput, 0, len(rows))
	for _, row := range rows {
		input, err := rewardStakeInputFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, input)
	}
	return ret, nil
}

func (s *Store) GetRewardStakeInputsInPoolKeyHashRange(
	epoch uint64,
	poolKeyHashLo []byte,
	poolKeyHashHi []byte,
	txn types.Txn,
) ([]*models.RewardStakeInput, error) {
	txn, end, err := s.readSnapshot(txn)
	if err != nil {
		return nil, err
	}
	defer end()
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	mark, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return nil, err
	}
	if delta {
		return s.readRewardStakeInputDeltaSet(
			ctx, db, sqlEpoch, mark, poolKeyHashLo, poolKeyHashHi,
		)
	}
	rows, err := queries.GetRewardStakeInputsInPoolKeyHashRange(
		ctx,
		sqlitequery.GetRewardStakeInputsInPoolKeyHashRangeParams{
			Epoch:         sqlEpoch,
			PoolKeyHash:   poolKeyHashLo,
			PoolKeyHash_2: poolKeyHashHi,
		},
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward stake inputs in pool key hash range: %w",
			err,
		)
	}
	ret := make([]*models.RewardStakeInput, 0, len(rows))
	for _, row := range rows {
		input, err := rewardStakeInputFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, input)
	}
	return ret, nil
}

func (s *Store) DeleteRewardInputsForEpoch(
	epoch uint64,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			queries := s.operationalQueries(db)
			if err := queries.DeleteRewardPoolInputsForEpoch(
				ctx, sqlEpoch,
			); err != nil {
				return err
			}
			return s.deleteRewardStakeInputEpoch(ctx, db, sqlEpoch)
		},
	)
	if err != nil {
		return fmt.Errorf("delete reward inputs for epoch: %w", err)
	}
	return nil
}

func (s *Store) DeleteRewardOutputsForEpoch(
	epoch uint64,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			q := s.operationalQueries(db)
			credited, err := s.creditedEpochsIntersect(
				ctx, db, []int64{sqlEpoch},
			)
			if err != nil {
				return err
			}
			if err := q.DeleteRewardPoolOutputsForEpoch(
				ctx,
				sqlEpoch,
			); err != nil {
				return err
			}
			if err := q.DeleteRewardAccountOutputsForEpoch(
				ctx,
				sqlEpoch,
			); err != nil {
				return err
			}
			// Every output of the epoch is gone, and its pending credits with
			// them, split included.
			for _, table := range []string{
				"drep_pending_credit", "drep_expiring_pending_credit",
			} {
				if _, err := db.ExecContext(ctx, s.dialect.Rebind(
					"DELETE FROM "+table+" WHERE epoch = ?"), sqlEpoch,
				); err != nil && !missingTable(err) {
					return err
				}
			}
			if credited {
				return s.rebuildPoolPendingReward(ctx, db)
			}
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("delete reward outputs for epoch: %w", err)
	}
	return nil
}

// rewardOutputKeyOrder names the natural key of reward_account_output after its
// epoch, in primary-key order.
const rewardOutputKeyOrder = "pool_key_hash, credential_tag, staking_key, reward_type"

// DeleteRewardAccountOutputBatchForEpoch deletes at most limit account output
// rows of epoch, in the caller's transaction, walking them in primary-key
// order. A caller that commits between batches bounds the rows, and the index
// entries they carry, that one write transaction holds the writer for.
func (s *Store) DeleteRewardAccountOutputBatchForEpoch(
	epoch uint64,
	limit int,
	txn types.Txn,
) (int, error) {
	if limit <= 0 {
		return 0, errors.New("reward output delete batch must be positive")
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return 0, err
	}
	deleted := 0
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			table := "reward_account_output"
			if s.dialect.Name() == "sqlite" {
				table += rewardOutputByPrimaryKey
			}
			// The limit-th row of the epoch in key order bounds the batch.
			// With fewer rows left the whole epoch goes.
			var (
				pool, staking []byte
				tag           int64
				rewardType    string
			)
			err := db.QueryRowContext(
				ctx,
				s.dialect.Rebind(
					"SELECT "+rewardOutputKeyOrder+" FROM "+table+
						" WHERE epoch = ? ORDER BY "+rewardOutputKeyOrder+
						" LIMIT 1 OFFSET ?",
				),
				sqlEpoch, limit-1,
			).Scan(&pool, &tag, &staking, &rewardType)
			var result sql.Result
			switch {
			case errors.Is(err, sql.ErrNoRows):
				result, err = db.ExecContext(
					ctx,
					s.dialect.Rebind(
						"DELETE FROM "+table+" WHERE epoch = ?",
					),
					sqlEpoch,
				)
			case err != nil:
				return err
			default:
				clause, clauseArgs := s.rewardOutputKeyBound(
					"<=",
					&rewardAccountOutputKey{
						epoch:         sqlEpoch,
						poolKeyHash:   string(pool),
						credentialTag: tag,
						stakingKey:    string(staking),
						rewardType:    rewardType,
					},
				)
				// The key bound alone also matches every earlier epoch.
				result, err = db.ExecContext(
					ctx,
					s.dialect.Rebind(
						"DELETE FROM "+table+" WHERE epoch = ? AND "+clause,
					),
					append([]any{sqlEpoch}, clauseArgs...)...,
				)
			}
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return err
			}
			deleted = int(n)
			return nil
		},
	)
	if err != nil {
		return 0, fmt.Errorf("delete reward account output batch: %w", err)
	}
	return deleted, nil
}

func (s *Store) SaveRewardPoolOutputs(
	outputs []*models.RewardPoolOutput,
	txn types.Txn,
) error {
	return s.saveRewardRows(
		"pool outputs",
		len(outputs),
		txn,
		func(queries *sqlitequery.Queries, ctx context.Context, index int) error {
			output := outputs[index]
			if output == nil {
				return errors.New("output is nil")
			}
			params, err := rewardPoolOutputParams(output)
			if err != nil {
				return err
			}
			id, err := queries.SaveRewardPoolOutput(
				ctx,
				params,
			)
			if err != nil {
				return err
			}
			output.ID = uint(id)
			return nil
		},
	)
}

func (s *Store) GetRewardPoolOutputs(
	epoch uint64,
	txn types.Txn,
) ([]*models.RewardPoolOutput, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetRewardPoolOutputs(ctx, sqlEpoch)
	if err != nil {
		return nil, fmt.Errorf("get reward pool outputs: %w", err)
	}
	ret := make([]*models.RewardPoolOutput, 0, len(rows))
	for _, row := range rows {
		output, err := rewardPoolOutputFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, output)
	}
	return ret, nil
}

func (s *Store) SaveRewardAccountOutputs(
	outputs []*models.RewardAccountOutput,
	txn types.Txn,
) error {
	if len(outputs) == 0 {
		return nil
	}
	params := make([]sqlitequery.SaveRewardAccountOutputParams, len(outputs))
	for index, output := range outputs {
		if output == nil {
			return errors.New("save reward account outputs: output is nil")
		}
		value, err := rewardAccountOutputParams(output)
		if err != nil {
			return fmt.Errorf("save reward account output %d: %w", index, err)
		}
		params[index] = value
	}
	uniqueParams := sortRewardAccountOutputParams(params)
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// SQLite's parameter limit is the binding constraint in the default
			// deployment. Keep each statement bounded while reducing the million-row
			// reward import from one round trip per row to one per chunk.
			chunkSize := min(1000, max(1, s.dialect.ParameterLimit()/10))
			for start := 0; start < len(uniqueParams); start += chunkSize {
				end := min(start+chunkSize, len(uniqueParams))
				if err := s.saveRewardAccountOutputChunk(
					ctx,
					db,
					uniqueParams[start:end],
				); err != nil {
					return err
				}
			}
			// Outputs are normally saved before their round is credited.
			// Written into a credited round, they change pending credits.
			epochs := make([]int64, 0, 1)
			seenEpochs := make(map[int64]struct{}, 1)
			for _, value := range uniqueParams {
				if _, ok := seenEpochs[value.Epoch]; !ok {
					seenEpochs[value.Epoch] = struct{}{}
					epochs = append(epochs, value.Epoch)
				}
			}
			credited, err := s.creditedEpochsIntersect(ctx, db, epochs)
			if err != nil {
				return err
			}
			if credited {
				return s.rebuildPoolPendingReward(ctx, db)
			}
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("save reward account outputs: %w", err)
	}
	return nil
}

// sortRewardAccountOutputParams orders params for insertion and collapses
// rows repeating a natural key to the last one, in place.
//
// PostgreSQL rejects a multi-row upsert when two input rows target the same
// unique key. Row-at-a-time behavior historically accepted that shape (the
// last row won). The sort is stable, so rows with equal keys stay in input
// order and the last of each equal run is the latest value; one pass over
// adjacent rows keeps it without a map of the batch.
//
// reward_account_output_credential_epoch and the partial _unfolded index lead
// with the credential; the full one holds every earlier epoch. Inserting in
// their key order walks their leaf pages once instead of seeking one random
// page per row.
func sortRewardAccountOutputParams(
	params []sqlitequery.SaveRewardAccountOutputParams,
) []sqlitequery.SaveRewardAccountOutputParams {
	slices.SortStableFunc(params, compareRewardAccountOutputParams)
	kept := 0
	for i := range params {
		if i+1 < len(params) &&
			compareRewardAccountOutputParams(params[i], params[i+1]) == 0 {
			continue
		}
		params[kept] = params[i]
		kept++
	}
	return params[:kept]
}

// compareRewardAccountOutputParams orders by the key of
// idx_reward_account_output_credential_epoch.
func compareRewardAccountOutputParams(
	a, b sqlitequery.SaveRewardAccountOutputParams,
) int {
	return cmp.Or(
		cmp.Compare(a.CredentialTag, b.CredentialTag),
		bytes.Compare(a.StakingKey, b.StakingKey),
		cmp.Compare(a.Epoch, b.Epoch),
		bytes.Compare(a.PoolKeyHash, b.PoolKeyHash),
		cmp.Compare(a.RewardType, b.RewardType),
	)
}

type rewardAccountOutputKey struct {
	epoch         int64
	credentialTag int64
	stakingKey    string
	poolKeyHash   string
	rewardType    string
}

func rewardAccountOutputKeyOf(
	value sqlitequery.SaveRewardAccountOutputParams,
) rewardAccountOutputKey {
	return rewardAccountOutputKey{
		value.Epoch,
		value.CredentialTag,
		string(value.StakingKey),
		string(value.PoolKeyHash),
		value.RewardType,
	}
}

// saveRewardAccountOutputChunk writes a chunk of outputs, whose keys are
// distinct, and keeps the pending credits of their credentials' DReps equal.
func (s *Store) saveRewardAccountOutputChunk(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardAccountOutputParams,
) error {
	return s.drepPower().
		trackDRepPendingSave(ctx, db, params, func(ctx context.Context) error {
			return s.insertRewardAccountOutputChunk(ctx, db, params)
		})
}

func (s *Store) insertRewardAccountOutputChunk(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardAccountOutputParams,
) error {
	if len(params) == 0 {
		return nil
	}
	const columns = "staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount, spendable, guarded, captured_slot, boundary_slot"
	values := make([]string, len(params))
	args := make([]any, 0, len(params)*10)
	for index, value := range params {
		values[index] = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
		args = append(
			args,
			value.StakingKey,
			value.PoolKeyHash,
			value.RewardType,
			value.Epoch,
			value.CredentialTag,
			value.Amount,
			value.Spendable,
			value.Guarded,
			value.CapturedSlot,
			value.BoundarySlot,
		)
	}
	query := `INSERT INTO reward_account_output (` + columns + `)
VALUES ` + strings.Join(values, ", ") + `
ON CONFLICT (epoch, credential_tag, staking_key, pool_key_hash, reward_type)
DO UPDATE SET amount = excluded.amount, spendable = excluded.spendable,
guarded = excluded.guarded, captured_slot = excluded.captured_slot,
boundary_slot = excluded.boundary_slot`
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(query), args...); err != nil {
		return fmt.Errorf("insert reward account output batch: %w", err)
	}
	return s.recordRewardOutputSlots(ctx, db, params)
}

// recordRewardOutputSlots records each (captured slot, epoch) of params in
// reward_account_output_slot, where a rollback looks up the epochs to visit.
func (s *Store) recordRewardOutputSlots(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardAccountOutputParams,
) error {
	type pair struct{ capturedSlot, epoch int64 }
	seen := make(map[pair]bool)
	var args []any
	for _, value := range params {
		key := pair{value.CapturedSlot, value.Epoch}
		if !seen[key] {
			seen[key] = true
			args = append(args, key.capturedSlot, key.epoch)
		}
	}
	insert := "INSERT INTO"
	suffix := " ON CONFLICT DO NOTHING"
	if s.dialect.Name() == "mysql" {
		insert, suffix = "INSERT IGNORE INTO", ""
	}
	query := insert + " reward_account_output_slot (captured_slot, epoch) VALUES " +
		strings.TrimSuffix(strings.Repeat("(?, ?),", len(seen)), ",") + suffix
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(query), args...); err != nil {
		return fmt.Errorf("record reward output slots: %w", err)
	}
	return nil
}

// rewardOutputsAfterSlot selects the outputs captured after a slot, bound
// twice. It names their epochs first, so the primary key serves it.
const rewardOutputsAfterSlot = `captured_slot > ?
  AND epoch IN (
      SELECT epoch FROM reward_account_output_slot WHERE captured_slot > ?
  )`

// deleteRewardAccountOutputsAfterSlot deletes the outputs captured after slot.
func (s *Store) deleteRewardAccountOutputsAfterSlot(
	ctx context.Context,
	db queryer,
	slot int64,
) error {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += rewardOutputByPrimaryKey
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(
		"DELETE FROM "+table+" WHERE "+rewardOutputsAfterSlot,
	), slot, slot); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, s.dialect.Rebind(
		"DELETE FROM reward_account_output_slot WHERE captured_slot > ?",
	), slot)
	return err
}

func (s *Store) GetRewardAccountOutputs(
	epoch uint64,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetRewardAccountOutputs(
		ctx,
		sqlEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("get reward account outputs: %w", err)
	}
	ret := make([]*models.RewardAccountOutput, 0, len(rows))
	for _, row := range rows {
		output, err := rewardAccountOutputFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, output)
	}
	return ret, nil
}

// rewardHistorySQL selects one credential's reward history: the credited
// reward calculation rows, plus the POOLREAP deposit refunds the credential's
// reward account received. A refund has no reward_account_output row; it is
// the post-snapshot account_reward_delta credit whose tx_hash is the reaped
// pool's 28-byte key hash (governance and treasury-withdrawal credits use
// 32-byte discriminators, MIR a shorter synthetic one). The refund is credited
// at the first slot of the retirement epoch, which names it, as db-sync's
// earned epoch does. Binds credential_tag and staking_key twice.
const rewardHistorySQL = rewardHistorySQLHead + `
WHERE credential_tag = ? AND staking_key = ?
  AND spendable AND NOT guarded` + rewardHistorySQLTail

const rewardHistorySQLHead = `
SELECT staking_key, pool_key_hash, reward_type, epoch, credential_tag,
       amount, spendable, guarded, captured_slot, boundary_slot
FROM reward_account_output`

const rewardHistorySQLTail = `
UNION ALL
SELECT d.staking_key, d.tx_hash, '` + models.RewardTypePoolDepositRefund + `',
       e.epoch_id, d.credential_tag, d.amount, d.post_snapshot,
       d.withdrawal, d.added_slot, d.added_slot
FROM account_reward_delta d
JOIN epoch e ON e.start_slot = d.added_slot
WHERE d.credential_tag = ? AND d.staking_key = ?
  AND d.post_snapshot = TRUE AND d.withdrawal = FALSE
  AND LENGTH(d.tx_hash) = 28`

// rewardHistoryQuery returns rewardHistorySQL without the reward_account_output
// rows of the epochs whose round is still clearing its previous outputs, which
// a batched reset leaves partly deleted between transactions. The refund branch
// is unaffected. The added placeholders follow the first branch's two binds.
func rewardHistoryQuery(resetting []uint64) (string, []any) {
	if len(resetting) == 0 {
		return rewardHistorySQL, nil
	}
	marks := strings.TrimSuffix(strings.Repeat("?, ", len(resetting)), ", ")
	args := make([]any, len(resetting))
	for i, epoch := range resetting {
		args[i] = epoch
	}
	return rewardHistorySQLHead + `
WHERE credential_tag = ? AND staking_key = ?
  AND spendable AND NOT guarded
  AND epoch NOT IN (` + marks + `)` + rewardHistorySQLTail, args
}

// resettingRewardEpochs lists the snapshot epochs whose precompute cursor is in
// its resetting phase. The cursor is a JSON record in sync_state whose
// resetting field is omitted unless true.
func (s *Store) resettingRewardEpochs(
	ctx context.Context,
	db queryer,
) ([]uint64, error) {
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(
			`SELECT sync_key FROM sync_state WHERE sync_key LIKE ? AND value LIKE ?`,
		),
		models.RewardPrecomputeCursorPrefix+"%",
		`%"resetting":true%`,
	)
	if err != nil {
		return nil, fmt.Errorf("list resetting reward rounds: %w", err)
	}
	defer rows.Close()
	var epochs []uint64
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("list resetting reward rounds: %w", err)
		}
		epoch, err := strconv.ParseUint(
			strings.TrimPrefix(key, models.RewardPrecomputeCursorPrefix),
			10, 64,
		)
		if err != nil {
			continue
		}
		epochs = append(epochs, epoch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list resetting reward rounds: %w", err)
	}
	return epochs, nil
}

func (s *Store) GetRewardAccountOutputsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	ret := make([]*models.RewardAccountOutput, 0)
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	resetting, err := s.resettingRewardEpochs(ctx, db)
	if err != nil {
		return nil, err
	}
	history, extra := rewardHistoryQuery(resetting)
	query := `
SELECT staking_key, pool_key_hash, reward_type, epoch, credential_tag,
       amount, spendable, guarded, captured_slot, boundary_slot
FROM (` + history + `) h`
	// A refund row's epoch is already the earned epoch, a calculated row's
	// is one below it; the history is ordered by earned epoch, then by type
	// in db-sync's rewardtype enum order (leader, member, refund).
	direction := "ASC"
	if strings.EqualFold(order, "desc") {
		direction = "DESC"
	}
	query += `
ORDER BY epoch + CASE WHEN reward_type = '` + models.RewardTypePoolDepositRefund +
		`' THEN 0 ELSE 1 END ` + direction + `,
  CASE reward_type WHEN 'leader' THEN 0 WHEN 'member' THEN 1 ELSE 2 END,
  pool_key_hash`
	args := append(
		[]any{credentialTag, stakingKey}, extra...,
	)
	args = append(args, credentialTag, stakingKey)
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward account outputs by credential: %w",
			err,
		)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			output       models.RewardAccountOutput
			amount       string
			epoch        int64
			sqlTag       int64
			capturedSlot int64
			boundarySlot int64
		)
		if err := rows.Scan(
			&output.StakingKey,
			&output.PoolKeyHash,
			&output.RewardType,
			&epoch,
			&sqlTag,
			&amount,
			&output.Spendable,
			&output.Guarded,
			&capturedSlot,
			&boundarySlot,
		); err != nil {
			return nil, err
		}
		value, err := parseUint64("reward account amount", amount)
		if err != nil {
			return nil, err
		}
		output.Epoch = uint64(epoch)
		output.CredentialTag = uint8(sqlTag)
		output.Amount = types.Uint64(value)
		output.CapturedSlot = uint64(capturedSlot)
		output.BoundarySlot = uint64(boundarySlot)
		ret = append(ret, &output)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) CountRewardAccountOutputsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	resetting, err := s.resettingRewardEpochs(ctx, db)
	if err != nil {
		return 0, err
	}
	history, extra := rewardHistoryQuery(resetting)
	args := append([]any{credentialTag, stakingKey}, extra...)
	args = append(args, credentialTag, stakingKey)
	var count int
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`SELECT COUNT(*) FROM (`+history+`) h`),
		args...,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf(
			"count reward account outputs by credential: %w",
			err,
		)
	}
	return count, nil
}

// rewardPotWithoutOutputsResetQuery clears the reward pot of every pots-epoch
// row whose round has no pool outputs. A round's snapshot epoch is two below
// its pots epoch (StakeRewardEpochsForNewEpoch); the bootstrap rounds below
// that mapping are always recalculated and keep their pot.
const rewardPotWithoutOutputsResetQuery = `UPDATE reward_ada_pots
SET rewards = '0'
WHERE rewards <> '0'
  AND epoch >= 2
  AND NOT EXISTS (
      SELECT 1 FROM reward_pool_output
      WHERE reward_pool_output.epoch = reward_ada_pots.epoch - 2
  )`

func (s *Store) DeleteRewardStateAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			q := s.operationalQueries(db)
			pendingChanged, err := s.rollbackChangesPendingReward(
				ctx, db, sqlSlot,
			)
			if err != nil {
				return err
			}
			pair := sqlitequery.DeleteRewardSnapshotsAfterSlotParams{
				CapturedSlot: sqlSlot,
				BoundarySlot: sqlSlot,
			}
			if err := q.DeleteRewardAdaPotsAfterSlot(
				ctx,
				sqlSlot,
			); err != nil {
				return err
			}
			if err := q.DeleteRewardSnapshotsAfterSlot(
				ctx,
				pair,
			); err != nil {
				return err
			}
			if err := q.DeleteRewardSeedFailuresAfterSlot(
				ctx,
				sqlSlot,
			); err != nil {
				return err
			}
			if err := q.DeleteImportedPoolBlockCountsAfterSlot(
				ctx,
				sqlSlot,
			); err != nil {
				return err
			}
			if err := q.DeleteImportedEpochBlockTotalsAfterSlot(
				ctx,
				sqlSlot,
			); err != nil {
				return err
			}
			if err := q.DeleteRewardPoolInputsAfterSlot(
				ctx,
				sqlitequery.DeleteRewardPoolInputsAfterSlotParams(pair),
			); err != nil {
				return err
			}
			if err := q.DeleteRewardStakeInputsAfterSlot(
				ctx,
				sqlitequery.DeleteRewardStakeInputsAfterSlotParams(pair),
			); err != nil {
				return err
			}
			if err := s.rollbackRewardStakeInputDelta(
				ctx, db, sqlSlot,
			); err != nil {
				return err
			}
			// A reward output depends only on inputs captured at or before
			// its captured slot, so a rollback that stays above that slot
			// leaves it valid even before it is applied: its boundary slot is
			// the future boundary that applies it.
			if err := q.DeleteRewardPoolOutputsAfterSlot(
				ctx, sqlSlot,
			); err != nil {
				return err
			}
			outputEpochs, err := s.drepPower().rewardOutputEpochsAfterSlot(
				ctx, db, sqlSlot,
			)
			if err != nil {
				return err
			}
			if err := s.deleteRewardAccountOutputsAfterSlot(
				ctx, db, sqlSlot,
			); err != nil {
				return err
			}
			if err := s.drepPower().rebuildDRepPendingEpochs(
				ctx, db, outputEpochs,
			); err != nil {
				return err
			}
			// Applying a round writes its reward pot into the row of its
			// pots epoch, which sits below the rollback slot, and the round's
			// outputs at the boundary above it. With the outputs gone the pot
			// the row records belongs to a round no surviving state computed,
			// and a row with a nonzero pot is what marks a round as
			// precomputed. A round whose outputs survived keeps its pot.
			// The reset reads both the pots and the pool outputs.
			if _, err := db.ExecContext(
				ctx,
				rewardPotWithoutOutputsResetQuery,
			); err != nil {
				return err
			}
			if err := s.deleteRewardCreditRoundsAfterSlot(
				ctx, db, slot,
			); err != nil {
				return err
			}
			if pendingChanged {
				return s.rebuildPoolPendingReward(ctx, db)
			}
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("delete reward state after slot: %w", err)
	}
	return nil
}

// The reward-state prune runs at the epoch boundary against the single
// SQLite write connection that block application also needs. It deletes in
// batches, each its own transaction, and sizes them by the time the previous
// batch held the connection: the aim is rewardStatePruneTargetHold per
// transaction, long enough that a million-row prune takes tens of
// transactions rather than hundreds, each of which otherwise queues behind
// block-apply transactions for the connection, and short enough that a block
// never waits more than about a second for it. A fixed row count cannot do
// both: reward_stake_input rows delete about five times faster than
// reward_account_output rows, which touch seven indexes, and a cold page
// cache changes either by an order of magnitude.
const (
	rewardStatePruneTargetHold  = 750 * time.Millisecond
	rewardStatePruneInitialRows = 5000
	// Bounds relative to the initial size: a batch never shrinks below a
	// fifth of it nor grows beyond twenty times it, and never changes by more
	// than a factor of two per step, so one mismeasured batch cannot swing
	// the next one far.
	rewardStatePruneMinFraction = 5
	rewardStatePruneMaxFactor   = 20
)

// rewardStatePruneBatchRows returns the batch size to start table's prune
// with: the size the previous prune of that table settled on, else the
// initial size.
func (s *Store) rewardStatePruneBatchRows(table string) int {
	s.rewardStatePruneMu.Lock()
	defer s.rewardStatePruneMu.Unlock()
	if rows, ok := s.rewardStatePruneRows[table]; ok {
		return rows
	}
	return rewardStatePruneInitialRows
}

func (s *Store) rememberRewardStatePruneBatchRows(table string, rows int) {
	s.rewardStatePruneMu.Lock()
	defer s.rewardStatePruneMu.Unlock()
	if s.rewardStatePruneRows == nil {
		s.rewardStatePruneRows = make(map[string]int)
	}
	s.rewardStatePruneRows[table] = rows
}

// nextRewardStatePruneBatchRows sizes the batch after one of rows rows held
// the connection for hold, aiming the next hold at the target.
func nextRewardStatePruneBatchRows(
	initial, rows int,
	hold time.Duration,
) int {
	next := rows * 2
	if hold > 0 {
		scaled := float64(rows) * float64(rewardStatePruneTargetHold) /
			float64(hold)
		if scaled < float64(next) {
			next = int(scaled)
		}
	}
	next = max(next, rows/2)
	next = max(next, max(1, initial/rewardStatePruneMinFraction))
	next = min(next, initial*rewardStatePruneMaxFactor)
	return next
}

// rewardAccountOutputPrunePredicate selects the reward outputs before epoch
// that the prune removes: all of them except a credited round's unfolded
// credits, which are part of their account's balance until a withdrawal
// folds them.
const rewardAccountOutputPrunePredicate = `epoch < ?
  AND NOT (
      spendable = TRUE AND guarded = FALSE AND folded = FALSE
      AND EXISTS (
          SELECT 1 FROM reward_credit_round rcr
          WHERE rcr.snapshot_epoch = reward_account_output.epoch
      )
  )`

const rewardStakeInputPrunePredicate = `epoch < ?`

// DeleteRewardStateBeforeEpoch prunes reward_stake_input and
// reward_account_output below epoch.
//
// With a nil txn the rows are removed in bounded batches, each in its own
// write transaction, so that the epoch-boundary prune never holds the write
// connection for longer than one batch (see rewardStatePruneTargetHold). The
// predicate is monotone in epoch and every batch is idempotent, so a prune
// interrupted between batches, by a crash or an error, leaves a state the
// next boundary's prune completes: nothing reads the absence of a pruned row.
// Cancelling ctx stops the prune before its next batch. A caller-supplied
// txn cannot be split, so the rows are removed in single statements inside
// it, under the txn's own context.
func (s *Store) DeleteRewardStateBeforeEpoch(
	ctx context.Context,
	epoch uint64,
	txn types.Txn,
) error {
	if err := s.DeleteRewardStakeInputBeforeEpoch(ctx, epoch, txn); err != nil {
		return err
	}
	// The prune removes unfolded outputs of rounds that were never credited,
	// whose pending credits the epochs' rows count.
	var staleEpochs []int64
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if err := s.withWriteTransactionContext(ctx, txn, func(db queryer, ctx context.Context) error {
		var err error
		staleEpochs, err = s.drepPower().rewardOutputEpochs(ctx, db, "reward_account_output",
			rewardAccountOutputPrunePredicate+
				" AND spendable = TRUE AND guarded = FALSE AND folded = FALSE",
			sqlEpoch)
		return err
	}); err != nil {
		return fmt.Errorf("list pruned reward output epochs: %w", err)
	}
	var after *rewardAccountOutputKey
	if err := s.pruneRewardRowsBeforeEpoch(
		ctx,
		"reward_account_output",
		rewardAccountOutputPrunePredicate,
		epoch,
		txn,
		func(
			ctx context.Context, db queryer, epoch int64, limit int,
		) (int, error) {
			deleted, next, err := s.pruneRewardAccountOutputBatch(
				ctx, db, after, epoch, limit,
			)
			after = next
			return deleted, err
		},
	); err != nil {
		return fmt.Errorf("delete reward account outputs before epoch: %w", err)
	}
	if len(staleEpochs) == 0 {
		return nil
	}
	return s.withWriteTransactionContext(
		ctx,
		txn,
		func(db queryer, ctx context.Context) error {
			return s.drepPower().rebuildDRepPendingEpochs(ctx, db, staleEpochs)
		},
	)
}

// DeleteRewardStakeInputBeforeEpoch prunes reward_stake_input below epoch,
// batched exactly as DeleteRewardStateBeforeEpoch describes.
func (s *Store) DeleteRewardStakeInputBeforeEpoch(
	ctx context.Context,
	epoch uint64,
	txn types.Txn,
) error {
	var afterID int64
	if err := s.pruneRewardRowsBeforeEpoch(
		ctx,
		"reward_stake_input",
		rewardStakeInputPrunePredicate,
		epoch,
		txn,
		func(
			ctx context.Context, db queryer, epoch int64, limit int,
		) (int, error) {
			ids, err := s.selectRewardRowIDs(
				ctx, db, "reward_stake_input",
				rewardStakeInputPrunePredicate, afterID, epoch, limit,
			)
			if err != nil {
				return 0, err
			}
			if err := s.deleteRewardRowsByID(
				ctx, db, "reward_stake_input", ids,
			); err != nil {
				return 0, err
			}
			if len(ids) > 0 {
				afterID = ids[len(ids)-1]
			}
			return len(ids), nil
		},
	); err != nil {
		return fmt.Errorf("delete reward stake input before epoch: %w", err)
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if err := s.withWriteTransactionContext(
		ctx,
		txn,
		func(db queryer, ctx context.Context) error {
			return s.pruneRewardStakeInputDelta(ctx, db, sqlEpoch)
		},
	); err != nil {
		return fmt.Errorf("delete reward stake input before epoch: %w", err)
	}
	return nil
}

// pruneRewardRowsBeforeEpoch removes the rows of table that predicate (with
// a single epoch placeholder) selects. Inside a caller's txn it is one
// DELETE; on its own it calls batch with sizes from
// nextRewardStatePruneBatchRows, one write transaction each, until a batch
// comes back short. batch removes up to limit selected rows and reports how
// many; selecting keys first and then deleting by key is the one shape of a
// bounded delete that SQLite, PostgreSQL and MySQL all accept.
//
// Each batch walks the table in primary-key order from the last key the
// previous batch removed, so the whole prune is a single forward pass: a
// select that restarted from the beginning would re-read every surviving row
// below the cutoff on every batch, which on mainnet is millions of credited
// outputs that the prune keeps.
func (s *Store) pruneRewardRowsBeforeEpoch(
	ctx context.Context,
	table string,
	predicate string,
	epoch uint64,
	txn types.Txn,
	batch func(
		ctx context.Context, db queryer, epoch int64, limit int,
	) (int, error),
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if txn != nil {
		return s.withWriteTransactionContext(
			ctx,
			txn,
			func(db queryer, ctx context.Context) error {
				_, err := db.ExecContext(
					ctx,
					s.dialect.Rebind(
						`DELETE FROM `+table+` WHERE `+predicate,
					),
					sqlEpoch,
				)
				return err
			},
		)
	}
	if err := s.ensureReady(); err != nil {
		return err
	}
	rows := s.rewardStatePruneBatchRows(table)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		sqlTransaction, err := s.beginWriteTx(ctx)
		if err != nil {
			return err
		}
		started := time.Now()
		state := &sqlTxn{
			owner: s,
			tx:    sqlTransaction,
			ctx:   ctx,
		}
		db := s.instrumentedQueryer(sqlTransaction)
		deleted, err := batch(ctx, db, sqlEpoch, rows)
		if err != nil {
			return errors.Join(err, state.Rollback())
		}
		if err := state.Commit(); err != nil {
			return err
		}
		hold := time.Since(started)
		requested := rows
		// A short batch ends the prune and its hold reflects fewer rows than
		// were asked for, so only a full batch measures the size.
		if deleted == requested {
			rows = nextRewardStatePruneBatchRows(
				rewardStatePruneInitialRows, rows, hold,
			)
			s.rememberRewardStatePruneBatchRows(table, rows)
		}
		if deleted < requested {
			return nil
		}
	}
}

// pruneRewardAccountOutputBatch removes up to limit prunable outputs that
// follow after in natural-key order, and returns how many it removed with the
// key the next batch starts from. The rows are a key range: the select finds
// its last key and the delete repeats the predicate over the range.
func (s *Store) pruneRewardAccountOutputBatch(
	ctx context.Context,
	db queryer,
	after *rewardAccountOutputKey,
	epoch int64,
	limit int,
) (int, *rewardAccountOutputKey, error) {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += rewardOutputByPrimaryKey
	}
	where := rewardAccountOutputPrunePredicate
	args := []any{epoch}
	if after != nil {
		clause, clauseArgs := s.rewardOutputKeyBound(">", after)
		where += " AND " + clause
		args = append(args, clauseArgs...)
	}
	var upper rewardAccountOutputKey
	var poolKeyHash, stakingKey []byte
	err := db.QueryRowContext(ctx, s.dialect.Rebind(`
SELECT epoch, pool_key_hash, credential_tag, staking_key, reward_type
FROM `+table+`
WHERE `+where+`
ORDER BY epoch, pool_key_hash, credential_tag, staking_key, reward_type
LIMIT 1 OFFSET ?`), append(args, limit-1)...).Scan(
		&upper.epoch, &poolKeyHash, &upper.credentialTag, &stakingKey,
		&upper.rewardType,
	)
	bounded := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, after, err
	}
	next := after
	if bounded {
		upper.poolKeyHash = string(poolKeyHash)
		upper.stakingKey = string(stakingKey)
		clause, clauseArgs := s.rewardOutputKeyBound("<=", &upper)
		where += " AND " + clause
		args = append(args, clauseArgs...)
		next = &upper
	}
	result, err := db.ExecContext(ctx, s.dialect.Rebind(
		`DELETE FROM `+table+` WHERE `+where), args...)
	if err != nil {
		return 0, after, err
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, after, err
	}
	return int(deleted), next, nil
}

// rewardOutputKeyBound is the condition that a row's natural key compares to
// key by op, ">" or "<=". MySQL does not turn a row-value comparison into an
// index range, so it gets the expanded form behind a range on the epoch.
func (s *Store) rewardOutputKeyBound(
	op string,
	key *rewardAccountOutputKey,
) (string, []any) {
	pool, staking := []byte(key.poolKeyHash), []byte(key.stakingKey)
	if s.dialect.Name() != "mysql" {
		return "(epoch, pool_key_hash, credential_tag, staking_key, " +
				"reward_type) " + op + " (?, ?, ?, ?, ?)",
			[]any{key.epoch, pool, key.credentialTag, staking, key.rewardType}
	}
	strict := op[:1]
	return "epoch " + strict + "= ? AND (epoch " + strict + " ? OR " +
			"pool_key_hash " + strict + " ? OR (pool_key_hash = ? AND " +
			"(credential_tag " + strict + " ? OR (credential_tag = ? AND " +
			"(staking_key " + strict + " ? OR (staking_key = ? AND " +
			"reward_type " + op + " ?))))))",
		[]any{
			key.epoch, key.epoch, pool, pool, key.credentialTag,
			key.credentialTag, staking, staking, key.rewardType,
		}
}

func (s *Store) selectRewardRowIDs(
	ctx context.Context,
	db queryer,
	table string,
	predicate string,
	afterID int64,
	epoch int64,
	limit int,
) ([]int64, error) {
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(`SELECT id FROM `+table+`
WHERE id > ? AND `+predicate+`
ORDER BY id LIMIT ?`),
		afterID,
		epoch,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0, limit)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) deleteRewardRowsByID(
	ctx context.Context,
	db queryer,
	table string,
	ids []int64,
) error {
	chunkSize := s.dialect.ParameterLimit()
	for start := 0; start < len(ids); start += chunkSize {
		end := min(start+chunkSize, len(ids))
		args := make([]any, 0, end-start)
		for _, id := range ids[start:end] {
			args = append(args, id)
		}
		if _, err := db.ExecContext(
			ctx,
			s.dialect.Rebind(`DELETE FROM `+table+` WHERE id IN (`+
				bindPlaceholders(end-start)+`)`),
			args...,
		); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) saveRewardRows(
	description string,
	count int,
	txn types.Txn,
	save func(*sqlitequery.Queries, context.Context, int) error,
) error {
	if count == 0 {
		return nil
	}
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			queries := s.operationalQueries(db)
			for index := range count {
				if err := save(queries, ctx, index); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("save reward %s: %w", description, err)
	}
	return nil
}

type rewardSnapshotQueryParams struct {
	Epoch               int64
	SnapshotType        string
	TotalActiveStake    string
	TotalPoolCount      int64
	TotalDelegators     int64
	CapturedSlot        int64
	BoundarySlot        int64
	EpochNonce          []byte
	ProtocolVersion     int64
	Authoritative       bool
	CalculationVersion  int64
	ExcludedActiveStake sql.NullString
}

func rewardSnapshotParams(
	snapshot *models.RewardSnapshot,
) (rewardSnapshotQueryParams, error) {
	epoch, err := checkedInt64(snapshot.Epoch)
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	totalPoolCount, err := checkedInt64(snapshot.TotalPoolCount)
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	totalDelegators, err := checkedInt64(snapshot.TotalDelegators)
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	capturedSlot, err := checkedInt64(snapshot.CapturedSlot)
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	boundarySlot, err := checkedInt64(snapshot.BoundarySlot)
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	protocolVersion, err := checkedInt64(uint64(snapshot.ProtocolVersion))
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	calculationVersion, err := checkedInt64(uint64(snapshot.CalculationVersion))
	if err != nil {
		return rewardSnapshotQueryParams{}, err
	}
	var excludedActiveStake sql.NullString
	if snapshot.ExcludedActiveStake != nil {
		excludedActiveStake = sql.NullString{
			String: decimalUint64(*snapshot.ExcludedActiveStake),
			Valid:  true,
		}
	}
	return rewardSnapshotQueryParams{
		Epoch:               epoch,
		SnapshotType:        snapshot.SnapshotType,
		TotalActiveStake:    decimalUint64(snapshot.TotalActiveStake),
		TotalPoolCount:      totalPoolCount,
		TotalDelegators:     totalDelegators,
		CapturedSlot:        capturedSlot,
		BoundarySlot:        boundarySlot,
		EpochNonce:          snapshot.EpochNonce,
		ProtocolVersion:     protocolVersion,
		Authoritative:       snapshot.Authoritative,
		CalculationVersion:  calculationVersion,
		ExcludedActiveStake: excludedActiveStake,
	}, nil
}

func rewardSnapshotFromSQLite(
	row sqlitequery.RewardSnapshot,
) (*models.RewardSnapshot, error) {
	totalActiveStake, err := parseUint64(
		"reward total active stake",
		row.TotalActiveStake,
	)
	if err != nil {
		return nil, err
	}
	var excludedActiveStake *types.Uint64
	if row.ExcludedActiveStake.Valid {
		excluded, err := parseUint64(
			"reward excluded active stake",
			row.ExcludedActiveStake.String,
		)
		if err != nil {
			return nil, err
		}
		excludedActiveStake = (*types.Uint64)(&excluded)
	}
	return &models.RewardSnapshot{
		ID:                  uint(row.ID),
		Epoch:               uint64(row.Epoch),
		SnapshotType:        row.SnapshotType,
		TotalActiveStake:    types.Uint64(totalActiveStake),
		ExcludedActiveStake: excludedActiveStake,
		TotalPoolCount:      uint64(row.TotalPoolCount),
		TotalDelegators:     uint64(row.TotalDelegators),
		CapturedSlot:        uint64(row.CapturedSlot),
		BoundarySlot:        uint64(row.BoundarySlot),
		EpochNonce:          row.EpochNonce,
		ProtocolVersion:     uint(row.ProtocolVersion),
		Authoritative:       row.Authoritative,
		CalculationVersion:  uint(row.CalculationVersion),
	}, nil
}

func rewardPoolInputParams(
	input *models.RewardPoolInput,
) (sqlitequery.SaveRewardPoolInputParams, error) {
	epoch, err := checkedInt64(input.Epoch)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	delegatorCount, err := checkedInt64(input.DelegatorCount)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	capturedSlot, err := checkedInt64(input.CapturedSlot)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	boundarySlot, err := checkedInt64(input.BoundarySlot)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	blocksProduced, err := nullableUint64(input.BlocksProduced)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	totalBlocks, err := nullableUint64(input.TotalBlocksInEpoch)
	if err != nil {
		return sqlitequery.SaveRewardPoolInputParams{}, err
	}
	return sqlitequery.SaveRewardPoolInputParams{
		Margin:                     nullableRat(input.Margin),
		PoolKeyHash:                input.PoolKeyHash,
		RewardAccount:              input.RewardAccount,
		BlocksProduced:             blocksProduced,
		TotalBlocksInEpoch:         totalBlocks,
		Epoch:                      epoch,
		Pledge:                     decimalUint64(input.Pledge),
		DelegatedStake:             decimalUint64(input.DelegatedStake),
		OwnerStake:                 decimalUint64(input.OwnerStake),
		Cost:                       decimalUint64(input.Cost),
		DelegatorCount:             delegatorCount,
		RewardAccountCredentialTag: int64(input.RewardAccountCredentialTag),
		CapturedSlot:               capturedSlot,
		BoundarySlot:               boundarySlot,
	}, nil
}

func rewardPoolInputFromSQLite(
	row sqlitequery.RewardPoolInput,
) (*models.RewardPoolInput, error) {
	pledge, err := parseUint64("reward pledge", row.Pledge)
	if err != nil {
		return nil, err
	}
	delegatedStake, err := parseUint64(
		"reward delegated stake",
		row.DelegatedStake,
	)
	if err != nil {
		return nil, err
	}
	ownerStake, err := parseUint64("reward owner stake", row.OwnerStake)
	if err != nil {
		return nil, err
	}
	cost, err := parseUint64("reward cost", row.Cost)
	if err != nil {
		return nil, err
	}
	margin, err := parseNullableRat(row.Margin)
	if err != nil {
		return nil, err
	}
	return &models.RewardPoolInput{
		Margin:                     margin,
		PoolKeyHash:                row.PoolKeyHash,
		RewardAccount:              row.RewardAccount,
		BlocksProduced:             uint64Pointer(row.BlocksProduced),
		TotalBlocksInEpoch:         uint64Pointer(row.TotalBlocksInEpoch),
		ID:                         uint(row.ID),
		Epoch:                      uint64(row.Epoch),
		Pledge:                     types.Uint64(pledge),
		DelegatedStake:             types.Uint64(delegatedStake),
		OwnerStake:                 types.Uint64(ownerStake),
		Cost:                       types.Uint64(cost),
		DelegatorCount:             uint64(row.DelegatorCount),
		RewardAccountCredentialTag: uint8(row.RewardAccountCredentialTag),
		CapturedSlot:               uint64(row.CapturedSlot),
		BoundarySlot:               uint64(row.BoundarySlot),
	}, nil
}

func rewardStakeInputParams(
	input *models.RewardStakeInput,
) (sqlitequery.SaveRewardStakeInputParams, error) {
	epoch, err := checkedInt64(input.Epoch)
	if err != nil {
		return sqlitequery.SaveRewardStakeInputParams{}, err
	}
	capturedSlot, err := checkedInt64(input.CapturedSlot)
	if err != nil {
		return sqlitequery.SaveRewardStakeInputParams{}, err
	}
	boundarySlot, err := checkedInt64(input.BoundarySlot)
	if err != nil {
		return sqlitequery.SaveRewardStakeInputParams{}, err
	}
	return sqlitequery.SaveRewardStakeInputParams{
		PoolKeyHash:   input.PoolKeyHash,
		StakingKey:    input.StakingKey,
		Epoch:         epoch,
		CredentialTag: int64(input.CredentialTag),
		Stake:         decimalUint64(input.Stake),
		Owner:         input.Owner,
		Registered:    input.Registered,
		CapturedSlot:  capturedSlot,
		BoundarySlot:  boundarySlot,
	}, nil
}

func rewardStakeInputFromSQLite(
	row sqlitequery.RewardStakeInput,
) (*models.RewardStakeInput, error) {
	stake, err := parseUint64("reward stake", row.Stake)
	if err != nil {
		return nil, err
	}
	return &models.RewardStakeInput{
		PoolKeyHash:   row.PoolKeyHash,
		StakingKey:    row.StakingKey,
		ID:            uint(row.ID),
		Epoch:         uint64(row.Epoch),
		CredentialTag: uint8(row.CredentialTag),
		Stake:         types.Uint64(stake),
		Owner:         row.Owner,
		Registered:    row.Registered,
		CapturedSlot:  uint64(row.CapturedSlot),
		BoundarySlot:  uint64(row.BoundarySlot),
	}, nil
}

func rewardPoolOutputParams(
	output *models.RewardPoolOutput,
) (sqlitequery.SaveRewardPoolOutputParams, error) {
	epoch, err := checkedInt64(output.Epoch)
	if err != nil {
		return sqlitequery.SaveRewardPoolOutputParams{}, err
	}
	capturedSlot, err := checkedInt64(output.CapturedSlot)
	if err != nil {
		return sqlitequery.SaveRewardPoolOutputParams{}, err
	}
	boundarySlot, err := checkedInt64(output.BoundarySlot)
	if err != nil {
		return sqlitequery.SaveRewardPoolOutputParams{}, err
	}
	return sqlitequery.SaveRewardPoolOutputParams{
		ApparentPerformance: nullableRat(output.ApparentPerformance),
		PoolKeyHash:         output.PoolKeyHash,
		Epoch:               epoch,
		OptimalReward:       decimalUint64(output.OptimalReward),
		TotalReward:         decimalUint64(output.TotalReward),
		LeaderReward:        decimalUint64(output.LeaderReward),
		LeaderRewardDeficit: decimalUint64(output.LeaderRewardDeficit),
		MemberRewardTotal:   decimalUint64(output.MemberRewardTotal),
		OwnerStake:          decimalUint64(output.OwnerStake),
		Undistributed:       decimalUint64(output.Undistributed),
		Unspendable:         decimalUint64(output.Unspendable),
		CapturedSlot:        capturedSlot,
		BoundarySlot:        boundarySlot,
	}, nil
}

func rewardPoolOutputFromSQLite(
	row sqlitequery.RewardPoolOutput,
) (*models.RewardPoolOutput, error) {
	values, err := parseUint64Fields(
		[]string{
			row.OptimalReward,
			row.TotalReward,
			row.LeaderReward,
			row.LeaderRewardDeficit,
			row.MemberRewardTotal,
			row.OwnerStake,
			row.Undistributed,
			row.Unspendable,
		},
	)
	if err != nil {
		return nil, err
	}
	performance, err := parseNullableRat(row.ApparentPerformance)
	if err != nil {
		return nil, err
	}
	return &models.RewardPoolOutput{
		ApparentPerformance: performance,
		PoolKeyHash:         row.PoolKeyHash,
		ID:                  uint(row.ID),
		Epoch:               uint64(row.Epoch),
		OptimalReward:       types.Uint64(values[0]),
		TotalReward:         types.Uint64(values[1]),
		LeaderReward:        types.Uint64(values[2]),
		LeaderRewardDeficit: types.Uint64(values[3]),
		MemberRewardTotal:   types.Uint64(values[4]),
		OwnerStake:          types.Uint64(values[5]),
		Undistributed:       types.Uint64(values[6]),
		Unspendable:         types.Uint64(values[7]),
		CapturedSlot:        uint64(row.CapturedSlot),
		BoundarySlot:        uint64(row.BoundarySlot),
	}, nil
}

func rewardAccountOutputParams(
	output *models.RewardAccountOutput,
) (sqlitequery.SaveRewardAccountOutputParams, error) {
	epoch, err := checkedInt64(output.Epoch)
	if err != nil {
		return sqlitequery.SaveRewardAccountOutputParams{}, err
	}
	capturedSlot, err := checkedInt64(output.CapturedSlot)
	if err != nil {
		return sqlitequery.SaveRewardAccountOutputParams{}, err
	}
	boundarySlot, err := checkedInt64(output.BoundarySlot)
	if err != nil {
		return sqlitequery.SaveRewardAccountOutputParams{}, err
	}
	return sqlitequery.SaveRewardAccountOutputParams{
		StakingKey:    output.StakingKey,
		PoolKeyHash:   output.PoolKeyHash,
		RewardType:    output.RewardType,
		Epoch:         epoch,
		CredentialTag: int64(output.CredentialTag),
		Amount:        decimalUint64(output.Amount),
		Spendable:     output.Spendable,
		Guarded:       output.Guarded,
		CapturedSlot:  capturedSlot,
		BoundarySlot:  boundarySlot,
	}, nil
}

func rewardAccountOutputFromSQLite(
	row sqlitequery.GetRewardAccountOutputsRow,
) (*models.RewardAccountOutput, error) {
	amount, err := parseUint64("reward account amount", row.Amount)
	if err != nil {
		return nil, err
	}
	return &models.RewardAccountOutput{
		StakingKey:    row.StakingKey,
		PoolKeyHash:   row.PoolKeyHash,
		RewardType:    row.RewardType,
		Epoch:         uint64(row.Epoch),
		CredentialTag: uint8(row.CredentialTag),
		Amount:        types.Uint64(amount),
		Spendable:     row.Spendable,
		Guarded:       row.Guarded,
		CapturedSlot:  uint64(row.CapturedSlot),
		BoundarySlot:  uint64(row.BoundarySlot),
	}, nil
}

func decimalUint64(value types.Uint64) string {
	return strconv.FormatUint(uint64(value), 10)
}

func parseUint64(description, value string) (uint64, error) {
	ret, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("decode %s: %w", description, err)
	}
	return ret, nil
}

func parseUint64Fields(values []string) ([]uint64, error) {
	ret := make([]uint64, len(values))
	for index, value := range values {
		parsed, err := parseUint64("reward value", value)
		if err != nil {
			return nil, err
		}
		ret[index] = parsed
	}
	return ret, nil
}

func nullableRat(value *types.Rat) sql.NullString {
	if value == nil || value.Rat == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: value.String(), Valid: true}
}

func parseNullableRat(value sql.NullString) (*types.Rat, error) {
	if !value.Valid {
		return nil, nil
	}
	rat, ok := new(big.Rat).SetString(value.String)
	if !ok {
		return nil, fmt.Errorf("decode rational %q", value.String)
	}
	return &types.Rat{Rat: rat}, nil
}
