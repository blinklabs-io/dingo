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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

func (s *Store) operationalQueries(db queryer) *sqlitequery.Queries {
	return sqlitequery.New(newDialectQueryer(db, s.dialect.Name()))
}

func (s *Store) GetTip(txn types.Txn) (ochainsync.Tip, error) {
	var tip ochainsync.Tip
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return tip, err
	}
	queries := s.operationalQueries(db)
	row, err := queries.GetTip(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return tip, nil
	}
	if err != nil {
		return tip, fmt.Errorf("get tip: %w", err)
	}
	slot, err := checkedUint64(row.Slot.Int64)
	if err != nil {
		return tip, fmt.Errorf("get tip slot: %w", err)
	}
	blockNumber, err := checkedUint64(row.BlockNumber.Int64)
	if err != nil {
		return tip, fmt.Errorf("get tip block number: %w", err)
	}
	tip.Point.Slot = slot
	tip.Point.Hash = row.Hash
	tip.BlockNumber = blockNumber
	return tip, nil
}

func (s *Store) SetTip(tip ochainsync.Tip, txn types.Txn) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueriesCached(db)
	slot, err := checkedInt64(tip.Point.Slot)
	if err != nil {
		return fmt.Errorf("set tip slot: %w", err)
	}
	blockNumber, err := checkedInt64(tip.BlockNumber)
	if err != nil {
		return fmt.Errorf("set tip block number: %w", err)
	}
	if err := queries.SetTip(
		ctx,
		sqlitequery.SetTipParams{
			Hash: tip.Point.Hash,
			Slot: sql.NullInt64{Int64: slot, Valid: true},
			BlockNumber: sql.NullInt64{
				Int64: blockNumber,
				Valid: true,
			},
		},
	); err != nil {
		return fmt.Errorf("set tip: %w", err)
	}
	return nil
}

func (s *Store) SetNetworkState(
	treasury, reserves uint64,
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("set network state: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return fmt.Errorf("set network state: %w", err)
	}
	err = queries.SetNetworkState(
		ctx,
		sqlitequery.SetNetworkStateParams{
			Treasury: strconv.FormatUint(treasury, 10),
			Reserves: strconv.FormatUint(reserves, 10),
			Slot:     sqlSlot,
		},
	)
	if err != nil {
		return fmt.Errorf("set network state: %w", err)
	}
	return nil
}

func (s *Store) DeleteNetworkStateAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("delete network state after slot: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if err := queries.DeleteNetworkStateAfterSlot(
		ctx,
		sqlSlot,
	); err != nil {
		return fmt.Errorf("delete network state after slot %d: %w", slot, err)
	}
	return nil
}

func (s *Store) GetNetworkState(
	txn types.Txn,
) (*models.NetworkState, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get network state: %w", err)
	}
	queries := s.operationalQueries(db)
	row, err := queries.GetLatestNetworkState(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get network state: %w", err)
	}
	treasury, err := strconv.ParseUint(row.Treasury, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("get network state treasury: %w", err)
	}
	reserves, err := strconv.ParseUint(row.Reserves, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("get network state reserves: %w", err)
	}
	slot, err := checkedUint64(row.Slot)
	if err != nil {
		return nil, fmt.Errorf("get network state slot: %w", err)
	}
	return &models.NetworkState{
		ID:       uint(row.ID),
		Treasury: types.Uint64(treasury),
		Reserves: types.Uint64(reserves),
		Slot:     slot,
	}, nil
}

// GetNetworkStateAsOfSlot resolves the most recent network-state row with
// Slot <= the supplied slot, rather than GetNetworkState's always-latest
// row -- see ledger's totalCirculatingSupply for why a historical
// GetStakeDistribution answer needs this instead.
// A slot older than every row ever written (e.g. before the first recorded
// treasury/reserves change) returns (nil, nil), the same "not found" shape
// GetNetworkState already uses.
func (s *Store) GetNetworkStateAsOfSlot(
	slot uint64,
	txn types.Txn,
) (*models.NetworkState, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot: %w", err)
	}
	row, err := queries.GetNetworkStateAsOfSlot(ctx, sqlSlot)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot: %w", err)
	}
	treasury, err := strconv.ParseUint(row.Treasury, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot treasury: %w", err)
	}
	reserves, err := strconv.ParseUint(row.Reserves, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot reserves: %w", err)
	}
	rowSlot, err := checkedUint64(row.Slot)
	if err != nil {
		return nil, fmt.Errorf("get network state as of slot slot: %w", err)
	}
	return &models.NetworkState{
		ID:       uint(row.ID),
		Treasury: types.Uint64(treasury),
		Reserves: types.Uint64(reserves),
		Slot:     rowSlot,
	}, nil
}

func (s *Store) GetSyncState(key string, txn types.Txn) (string, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return "", fmt.Errorf("get sync state: %w", err)
	}
	queries := s.operationalQueriesCached(db)
	value, err := queries.GetSyncState(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get sync state: %w", err)
	}
	return value, nil
}

// syncStateByteLength returns the dialect's byte-length expression for the
// value column. SQLite's length() counts characters for TEXT, so it is applied
// to a BLOB cast; MySQL's LENGTH and PostgreSQL's octet_length count bytes.
func syncStateByteLength(dialect string) string {
	switch dialect {
	case "postgres":
		return "octet_length(value)"
	case "mysql":
		return "LENGTH(value)"
	default:
		return "length(CAST(value AS BLOB))"
	}
}

// boundedSyncStateQuery selects the value's size in bytes and the value itself
// only when that size is at most the first parameter; otherwise the value
// column is NULL.
func boundedSyncStateQuery(dialect string) string {
	size := syncStateByteLength(dialect)
	return "SELECT " + size + ", CASE WHEN " + size + " <= ? THEN value END " +
		"FROM sync_state WHERE sync_key = ?"
}

func (s *Store) GetSyncStateBounded(
	key string,
	maxBytes int,
	txn types.Txn,
) (string, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return "", fmt.Errorf("get sync state: %w", err)
	}
	// One statement returns the size and, only when it fits, the value, so
	// an oversized value never leaves the database and cannot grow between a
	// size probe and the read.
	var (
		length int64
		value  sql.NullString
	)
	err = db.QueryRowContext(
		ctx,
		boundedSyncStateQuery(s.dialect.Name()),
		maxBytes,
		key,
	).Scan(&length, &value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get sync state: %w", err)
	}
	if length > int64(maxBytes) {
		return "", fmt.Errorf(
			"get sync state: %w: %d bytes exceeds %d",
			metadata.ErrSyncStateTooLarge,
			length,
			maxBytes,
		)
	}
	return value.String, nil
}

func (s *Store) SetSyncState(
	key, value string,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("set sync state: %w", err)
	}
	queries := s.operationalQueries(db)
	if err := queries.SetSyncState(
		ctx,
		sqlitequery.SetSyncStateParams{SyncKey: key, Value: value},
	); err != nil {
		return fmt.Errorf("set sync state: %w", err)
	}
	return nil
}

func (s *Store) DeleteSyncState(key string, txn types.Txn) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("delete sync state: %w", err)
	}
	queries := s.operationalQueries(db)
	if err := queries.DeleteSyncState(ctx, key); err != nil {
		return fmt.Errorf("delete sync state: %w", err)
	}
	return nil
}

// ListSyncStateKeysByPrefix returns every sync_state key that has the given
// byte prefix, sorted ascending. It enumerates the (small) sync_state keyspace
// and filters the exact prefix in Go with strings.HasPrefix, so the match is
// byte-exact and identical on every backend. A SQL range scan or LIKE would be
// wrong here: on MySQL/Postgres the >=/< and LIKE operators honor the column's
// COLLATION, not byte order, so a case- or locale-insensitive collation could
// include keys that lack the byte prefix (or exclude keys that have it), and a
// synthesized range upper bound over a non-ASCII prefix can be invalid UTF-8.
// The deferred-header retention markers this enumerates must be
// matched exactly or a restart could miss a marker and fail to pin a snapshot.
func (s *Store) ListSyncStateKeysByPrefix(
	prefix string,
	txn types.Txn,
) ([]string, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("list sync state keys: %w", err)
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind("SELECT sync_key FROM sync_state ORDER BY sync_key"),
	)
	if err != nil {
		return nil, fmt.Errorf("list sync state keys: %w", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		// Scan into sql.NullString: SQLite permits NULL in a TEXT PRIMARY KEY
		// column, and scanning a NULL into a plain *string errors out, which
		// would abort the whole scan and prevent every valid deferred-header
		// marker from being restored. One malformed legacy row must not disable
		// retention-pin restoration, so skip NULLs instead of failing.
		var key sql.NullString
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("list sync state keys: %w", err)
		}
		if key.Valid && strings.HasPrefix(key.String, prefix) {
			keys = append(keys, key.String)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list sync state keys: %w", err)
	}
	return keys, nil
}

func (s *Store) GetEpoch(
	epochID uint64,
	txn types.Txn,
) (*models.Epoch, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get epoch: %w", err)
	}
	queries := s.operationalQueries(db)
	id, err := checkedInt64(epochID)
	if err != nil {
		return nil, err
	}
	row, err := queries.GetEpoch(
		ctx,
		sql.NullInt64{Int64: id, Valid: true},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get epoch: %w", err)
	}
	epoch, err := epochFromValues(
		row.ID,
		row.EpochID,
		row.StartSlot,
		row.Nonce,
		row.EvolvingNonce,
		row.CandidateNonce,
		row.LastEpochBlockNonce,
		row.EraID,
		row.SlotLength,
		row.LengthInSlots,
	)
	if err != nil {
		return nil, fmt.Errorf("get epoch: %w", err)
	}
	return epoch, nil
}

func (s *Store) GetEpochsByEra(
	eraID uint,
	txn types.Txn,
) ([]models.Epoch, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get epochs by era: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlEraID, err := checkedInt64(uint64(eraID))
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetEpochsByEra(
		ctx,
		sql.NullInt64{Int64: sqlEraID, Valid: true},
	)
	if err != nil {
		return nil, fmt.Errorf("get epochs by era: %w", err)
	}
	ret := make([]models.Epoch, 0, len(rows))
	for _, row := range rows {
		epoch, err := epochFromValues(
			row.ID,
			row.EpochID,
			row.StartSlot,
			row.Nonce,
			row.EvolvingNonce,
			row.CandidateNonce,
			row.LastEpochBlockNonce,
			row.EraID,
			row.SlotLength,
			row.LengthInSlots,
		)
		if err != nil {
			return nil, fmt.Errorf("get epochs by era: %w", err)
		}
		ret = append(ret, *epoch)
	}
	return ret, nil
}

func (s *Store) GetEpochs(txn types.Txn) ([]models.Epoch, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get epochs: %w", err)
	}
	queries := s.operationalQueries(db)
	rows, err := queries.GetEpochs(ctx)
	if err != nil {
		return nil, fmt.Errorf("get epochs: %w", err)
	}
	ret := make([]models.Epoch, 0, len(rows))
	for _, row := range rows {
		epoch, err := epochFromValues(
			row.ID,
			row.EpochID,
			row.StartSlot,
			row.Nonce,
			row.EvolvingNonce,
			row.CandidateNonce,
			row.LastEpochBlockNonce,
			row.EraID,
			row.SlotLength,
			row.LengthInSlots,
		)
		if err != nil {
			return nil, fmt.Errorf("get epochs: %w", err)
		}
		ret = append(ret, *epoch)
	}
	return ret, nil
}

// GetLatestEpoch returns the epoch with the greatest epoch ID, or nil when no
// epoch is stored. It is the last element GetEpochs returns, without reading
// the rest.
func (s *Store) GetLatestEpoch(txn types.Txn) (*models.Epoch, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get latest epoch: %w", err)
	}
	row, err := s.operationalQueries(db).GetLatestEpoch(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get latest epoch: %w", err)
	}
	epoch, err := epochFromValues(
		row.ID,
		row.EpochID,
		row.StartSlot,
		row.Nonce,
		row.EvolvingNonce,
		row.CandidateNonce,
		row.LastEpochBlockNonce,
		row.EraID,
		row.SlotLength,
		row.LengthInSlots,
	)
	if err != nil {
		return nil, fmt.Errorf("get latest epoch: %w", err)
	}
	return epoch, nil
}

func (s *Store) GetEpochBySlot(
	slot uint64,
	txn types.Txn,
) (*models.Epoch, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get epoch by slot: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	row, err := queries.GetEpochBySlot(
		ctx,
		sqlitequery.GetEpochBySlotParams{
			StartSlot: sql.NullInt64{Int64: sqlSlot, Valid: true},
			StartSlot_2: sql.NullInt64{
				Int64: sqlSlot,
				Valid: true,
			},
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get epoch by slot: %w", err)
	}
	epoch, err := epochFromValues(
		row.ID,
		row.EpochID,
		row.StartSlot,
		row.Nonce,
		row.EvolvingNonce,
		row.CandidateNonce,
		row.LastEpochBlockNonce,
		row.EraID,
		row.SlotLength,
		row.LengthInSlots,
	)
	if err != nil {
		return nil, fmt.Errorf("get epoch by slot: %w", err)
	}
	return epoch, nil
}

func (s *Store) DeleteEpochsAfterSlot(slot uint64, txn types.Txn) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("delete epochs after slot: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if err := queries.DeleteEpochsAfterSlot(
		ctx,
		sql.NullInt64{Int64: sqlSlot, Valid: true},
	); err != nil {
		return fmt.Errorf("delete epochs after slot: %w", err)
	}
	return nil
}

func (s *Store) SetEpoch(
	slot, epoch uint64,
	nonce, evolvingNonce, candidateNonce, lastEpochBlockNonce []byte,
	era, slotLength, lengthInSlots uint,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("set epoch: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlEra, err := checkedInt64(uint64(era))
	if err != nil {
		return err
	}
	sqlSlotLength, err := checkedInt64(uint64(slotLength))
	if err != nil {
		return err
	}
	sqlLengthInSlots, err := checkedInt64(uint64(lengthInSlots))
	if err != nil {
		return err
	}
	if err := queries.SetEpoch(
		ctx,
		sqlitequery.SetEpochParams{
			EpochID: sql.NullInt64{Int64: sqlEpoch, Valid: true},
			StartSlot: sql.NullInt64{
				Int64: sqlSlot,
				Valid: true,
			},
			Nonce:               nonce,
			EvolvingNonce:       evolvingNonce,
			CandidateNonce:      candidateNonce,
			LastEpochBlockNonce: lastEpochBlockNonce,
			EraID: sql.NullInt64{
				Int64: sqlEra,
				Valid: true,
			},
			SlotLength: sql.NullInt64{
				Int64: sqlSlotLength,
				Valid: true,
			},
			LengthInSlots: sql.NullInt64{
				Int64: sqlLengthInSlots,
				Valid: true,
			},
		},
	); err != nil {
		return fmt.Errorf("set epoch: %w", err)
	}
	return nil
}

func (s *Store) SetBlockNonce(
	blockHash []byte,
	slotNumber uint64,
	nonce []byte,
	isCheckpoint bool,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueriesCached(db)
	slot, err := checkedInt64(slotNumber)
	if err != nil {
		return err
	}
	return queries.SetBlockNonce(
		ctx,
		sqlitequery.SetBlockNonceParams{
			Slot:   slot,
			Hash:   blockHash,
			Slot_2: slot,
			Nonce:  nonce,
			IsCheckpoint: sql.NullBool{
				Bool:  isCheckpoint,
				Valid: true,
			},
		},
	)
}

// SetBlockNonces writes a block-nonce batch with one multi-row SQLite upsert.
func (s *Store) SetBlockNonces(
	nonces []models.BlockNonce,
	txn types.Txn,
) error {
	if len(nonces) == 0 {
		return nil
	}
	if s.dialect.Name() != "sqlite" {
		for _, nonce := range nonces {
			if err := s.SetBlockNonce(
				nonce.Hash,
				nonce.Slot,
				nonce.Nonce,
				nonce.IsCheckpoint,
				txn,
			); err != nil {
				return err
			}
		}
		return nil
	}
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	return s.upsertBlockNonces(ctx, db, nonces)
}

// upsertBlockNonces writes nonces in order with multi-row SQLite upserts. A
// block new to its slot takes the next ordinal of the slot, in slice order.
func (s *Store) upsertBlockNonces(
	ctx context.Context,
	db queryer,
	nonces []models.BlockNonce,
) error {
	batchSize := max(s.dialect.ParameterLimit()/5, 1)
	for start := 0; start < len(nonces); start += batchSize {
		end := min(start+batchSize, len(nonces))
		next, err := nextBlockNonceOrdinals(
			ctx, db, nonces[start:end], s.dialect.ParameterLimit(),
		)
		if err != nil {
			return err
		}
		values := make([]string, end-start)
		args := make([]any, 0, (end-start)*5)
		for i, nonce := range nonces[start:end] {
			slot, err := checkedInt64(nonce.Slot)
			if err != nil {
				return err
			}
			// A row that conflicts keeps the ordinal it already has; the
			// one assigned here is used only by a block new to the slot.
			ordinal := next[slot]
			next[slot]++
			values[i] = "(?, ?, ?, ?, ?)"
			args = append(
				args,
				slot,
				nonce.Hash,
				ordinal,
				nonce.Nonce,
				nonce.IsCheckpoint,
			)
		}
		query := `-- name: UpsertBlockNonceBatch :exec
INSERT INTO block_nonce (slot, hash, ordinal, nonce, is_checkpoint)
VALUES ` + strings.Join(values, ",") + `
ON CONFLICT (slot, hash) DO UPDATE SET
    nonce = excluded.nonce,
    is_checkpoint = block_nonce.is_checkpoint OR excluded.is_checkpoint`
		if _, err := s.execCached(ctx, db, query, args...); err != nil {
			return err
		}
	}
	return nil
}

// nextBlockNonceOrdinals returns, for each slot the rows name, the ordinal the
// next block new to that slot takes: one past the highest stored, or zero. The
// ordinal keeps blocks that share a slot in application order. A multi-row
// insert cannot derive it per row, because rows of one statement do not see
// each other.
func nextBlockNonceOrdinals(
	ctx context.Context,
	db queryer,
	nonces []models.BlockNonce,
	parameterLimit int,
) (map[int64]int64, error) {
	next := make(map[int64]int64, len(nonces))
	slots := make([]int64, 0, len(nonces))
	for _, nonce := range nonces {
		slot, err := checkedInt64(nonce.Slot)
		if err != nil {
			return nil, err
		}
		if _, ok := next[slot]; !ok {
			next[slot] = 0
			slots = append(slots, slot)
		}
	}
	perStatement := max(1, parameterLimit)
	for start := 0; start < len(slots); start += perStatement {
		end := min(start+perStatement, len(slots))
		args := make([]any, 0, end-start)
		for _, slot := range slots[start:end] {
			args = append(args, slot)
		}
		if err := func() error {
			rows, err := db.QueryContext(ctx,
				"-- name: GetBlockNonceOrdinals :many\n"+
					"SELECT slot, MAX(ordinal) FROM block_nonce WHERE slot IN ("+
					strings.TrimSuffix(strings.Repeat("?, ", end-start), ", ")+
					") GROUP BY slot",
				args...,
			)
			if err != nil {
				return fmt.Errorf("read block nonce ordinals: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var slot, highest int64
				if err := rows.Scan(&slot, &highest); err != nil {
					return fmt.Errorf("scan block nonce ordinal: %w", err)
				}
				next[slot] = highest + 1
			}
			return rows.Err()
		}(); err != nil {
			return nil, err
		}
	}
	return next, nil
}

func (s *Store) GetBlockNonce(
	point ocommon.Point,
	txn types.Txn,
) ([]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	slot, err := checkedInt64(point.Slot)
	if err != nil {
		return nil, err
	}
	nonce, err := queries.GetBlockNonce(
		ctx,
		sqlitequery.GetBlockNonceParams{
			Hash: point.Hash,
			Slot: slot,
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return nonce, err
}

func (s *Store) GetBlockNoncesInSlotRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) ([]models.BlockNonce, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	start, err := checkedInt64(startSlot)
	if err != nil {
		return nil, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetBlockNoncesInSlotRange(
		ctx,
		sqlitequery.GetBlockNoncesInSlotRangeParams{
			Slot:   start,
			Slot_2: end,
		},
	)
	if err != nil {
		return nil, err
	}
	ret := make([]models.BlockNonce, 0, len(rows))
	for _, row := range rows {
		slot, err := checkedUint64(row.Slot)
		if err != nil {
			return nil, fmt.Errorf("get block nonces in slot range: %w", err)
		}
		ret = append(ret, models.BlockNonce{
			Hash:         row.Hash,
			Nonce:        row.Nonce,
			ID:           uint(row.Ordinal), //nolint:gosec // ordinal is never negative
			Slot:         slot,
			IsCheckpoint: row.IsCheckpoint.Bool,
		})
	}
	return ret, nil
}

func (s *Store) GetLastBlockNonceInRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) ([]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	start, err := checkedInt64(startSlot)
	if err != nil {
		return nil, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return nil, err
	}
	nonce, err := queries.GetLastBlockNonceInRange(
		ctx,
		sqlitequery.GetLastBlockNonceInRangeParams{
			Slot:   start,
			Slot_2: end,
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return nonce, err
}

// latestBlockNonceQuery finds the highest slot through the clustered key and
// orders only that slot's rows by ordinal. A plain ORDER BY slot DESC, ordinal
// DESC cannot use the key for its ordinal term and sorts the whole table.
const latestBlockNonceQuery = `SELECT hash, nonce, ordinal, slot, is_checkpoint
FROM block_nonce
WHERE slot = (SELECT MAX(slot) FROM block_nonce)
ORDER BY ordinal DESC
LIMIT 1`

// GetLatestBlockNonce returns the highest-slot nonce row, using its ordinal
// (returned as ID) to preserve application order when multiple blocks share a
// slot. The nonce is
// written in the same metadata transaction as the corresponding ledger
// effects, so this row is the durable ledger-state high-water mark.
func (s *Store) GetLatestBlockNonce(
	txn types.Txn,
) (models.BlockNonce, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return models.BlockNonce{}, false, err
	}
	row := db.QueryRowContext(ctx, latestBlockNonceQuery)
	var ret models.BlockNonce
	var slot sql.NullInt64
	var checkpoint sql.NullBool
	if err := row.Scan(
		&ret.Hash, &ret.Nonce, &ret.ID, &slot, &checkpoint,
	); errors.Is(err, sql.ErrNoRows) {
		return models.BlockNonce{}, false, nil
	} else if err != nil {
		return models.BlockNonce{}, false, err
	}
	if slot.Valid {
		s, err := checkedUint64(slot.Int64)
		if err != nil {
			return models.BlockNonce{}, false, fmt.Errorf(
				"get latest block nonce: %w",
				err,
			)
		}
		ret.Slot = s
	}
	if checkpoint.Valid {
		ret.IsCheckpoint = checkpoint.Bool
	}
	return ret, true, nil
}

func (s *Store) DeleteBlockNoncesBeforeSlot(
	slotNumber uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	slot, err := checkedInt64(slotNumber)
	if err != nil {
		return err
	}
	return queries.DeleteBlockNoncesBeforeSlot(
		ctx,
		slot,
	)
}

func (s *Store) DeleteBlockNoncesBeforeSlotWithoutCheckpoints(
	slotNumber uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	slot, err := checkedInt64(slotNumber)
	if err != nil {
		return err
	}
	return queries.DeleteBlockNoncesBeforeSlotWithoutCheckpoints(
		ctx,
		slot,
	)
}

func (s *Store) DeleteBlockNoncesAfterPoint(
	point ocommon.Point,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	slot, err := checkedInt64(point.Slot)
	if err != nil {
		return err
	}
	if len(point.Hash) == 0 {
		return queries.DeleteBlockNoncesAfterOrigin(
			ctx,
			slot,
		)
	}
	return queries.DeleteBlockNoncesAfterPoint(
		ctx,
		sqlitequery.DeleteBlockNoncesAfterPointParams{
			Slot:   slot,
			Slot_2: slot,
			Hash:   point.Hash,
		},
	)
}

func (s *Store) GetDatum(
	hash lcommon.Blake2b256,
	txn types.Txn,
) (*models.Datum, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	row, err := queries.GetDatum(ctx, hash[:])
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	addedSlot, err := checkedUint64(row.AddedSlot)
	if err != nil {
		return nil, fmt.Errorf("get datum: %w", err)
	}
	rawDatum, err := s.resolvePayload(row.RawDatum)
	if err != nil {
		return nil, fmt.Errorf("get datum: %w", err)
	}
	return &models.Datum{
		Hash:      row.Hash,
		RawDatum:  rawDatum,
		ID:        uint(row.ID),
		AddedSlot: addedSlot,
	}, nil
}

func (s *Store) SetDatum(
	hash lcommon.Blake2b256,
	rawDatum []byte,
	addedSlot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	slot, err := checkedInt64(addedSlot)
	if err != nil {
		return err
	}
	offset, err := payloadLocate(payloadLocatorFor(txn, nil))(rawDatum)
	if err != nil {
		return fmt.Errorf("locate datum: %w", err)
	}
	if err := queries.SetDatum(
		ctx,
		sqlitequery.SetDatumParams{
			Hash:      hash[:],
			RawDatum:  offset,
			AddedSlot: slot,
		},
	); err != nil {
		return fmt.Errorf("create datum: %w", err)
	}
	return nil
}

func (s *Store) GetScript(
	hash lcommon.ScriptHash,
	txn types.Txn,
) (*models.Script, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	row, err := queries.GetScript(ctx, hash[:])
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	createdSlot, err := checkedUint64(row.CreatedSlot.Int64)
	if err != nil {
		return nil, fmt.Errorf("get script: %w", err)
	}
	scriptType, err := checkedUint8(row.Type.Int64)
	if err != nil {
		return nil, fmt.Errorf("get script: %w", err)
	}
	content, err := s.resolvePayload(row.Content)
	if err != nil {
		return nil, fmt.Errorf("get script: %w", err)
	}
	return &models.Script{
		Hash:        row.Hash,
		Content:     content,
		ID:          uint(row.ID),
		CreatedSlot: createdSlot,
		Type:        scriptType,
	}, nil
}

func (s *Store) GetPParams(
	epoch uint64,
	eraID uint,
	txn types.Txn,
) ([]models.PParams, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	sqlEraID, err := checkedInt64(uint64(eraID))
	if err != nil {
		return nil, err
	}
	rows, err := queries.GetPParams(
		ctx,
		sqlitequery.GetPParamsParams{
			Epoch: sql.NullInt64{Int64: sqlEpoch, Valid: true},
			EraID: sql.NullInt64{Int64: sqlEraID, Valid: true},
		},
	)
	if err != nil {
		return nil, err
	}
	ret := make([]models.PParams, 0, len(rows))
	for _, row := range rows {
		addedSlot, err := checkedUint64(row.AddedSlot.Int64)
		if err != nil {
			return nil, fmt.Errorf("get pparams: %w", err)
		}
		epoch, err := checkedUint64(row.Epoch.Int64)
		if err != nil {
			return nil, fmt.Errorf("get pparams: %w", err)
		}
		eraId, err := checkedUint(row.EraID.Int64)
		if err != nil {
			return nil, fmt.Errorf("get pparams: %w", err)
		}
		ret = append(ret, models.PParams{
			Cbor:      row.Cbor,
			ID:        uint(row.ID),
			AddedSlot: addedSlot,
			Epoch:     epoch,
			EraId:     eraId,
		})
	}
	return ret, nil
}

func (s *Store) GetPParamUpdates(
	epoch uint64,
	txn types.Txn,
) ([]models.PParamUpdate, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	queries := s.operationalQueries(db)
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	previousEpoch := sqlEpoch
	if epoch > 0 {
		previousEpoch--
	}
	rows, err := queries.GetPParamUpdates(
		ctx,
		sqlitequery.GetPParamUpdatesParams{
			Epoch: sql.NullInt64{
				Int64: sqlEpoch,
				Valid: true,
			},
			Epoch_2: sql.NullInt64{
				Int64: previousEpoch,
				Valid: true,
			},
		},
	)
	if err != nil {
		return nil, err
	}
	ret := make([]models.PParamUpdate, 0, len(rows))
	for _, row := range rows {
		addedSlot, err := checkedUint64(row.AddedSlot.Int64)
		if err != nil {
			return nil, fmt.Errorf("get pparam updates: %w", err)
		}
		epoch, err := checkedUint64(row.Epoch.Int64)
		if err != nil {
			return nil, fmt.Errorf("get pparam updates: %w", err)
		}
		cborData, err := s.resolvePayload(row.Cbor)
		if err != nil {
			return nil, fmt.Errorf("get pparam updates: %w", err)
		}
		ret = append(ret, models.PParamUpdate{
			GenesisHash: row.GenesisHash,
			Cbor:        cborData,
			ID:          uint(row.ID),
			AddedSlot:   addedSlot,
			Epoch:       epoch,
		})
	}
	return ret, nil
}

// ListPParamUpdatesSQL is the statement ListPParamUpdates issues.
const ListPParamUpdatesSQL = `
SELECT genesis_hash, cbor, id, added_slot, epoch
FROM pparam_update
ORDER BY id`

// ListPParamUpdates returns every stored protocol parameter update
// proposal in ascending row order.
func (s *Store) ListPParamUpdates(
	txn types.Txn,
) ([]models.PParamUpdate, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, ListPParamUpdatesSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []models.PParamUpdate
	for rows.Next() {
		var (
			genesis, cborData []byte
			id                int64
			addedSlot, epoch  sql.NullInt64
		)
		if err := rows.Scan(&genesis, &cborData, &id, &addedSlot, &epoch); err != nil {
			return nil, err
		}
		slot, err := checkedUint64(addedSlot.Int64)
		if err != nil {
			return nil, fmt.Errorf("list pparam updates: %w", err)
		}
		e, err := checkedUint64(epoch.Int64)
		if err != nil {
			return nil, fmt.Errorf("list pparam updates: %w", err)
		}
		ret = append(ret, models.PParamUpdate{
			GenesisHash: genesis,
			Cbor:        cborData,
			ID:          uint(id), //nolint:gosec // a row id is a positive int64
			AddedSlot:   slot,
			Epoch:       e,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range ret {
		resolved, err := s.resolvePayload(ret[i].Cbor)
		if err != nil {
			return nil, fmt.Errorf("list pparam updates: %w", err)
		}
		ret[i].Cbor = resolved
	}
	return ret, nil
}

func (s *Store) HasPParamsForEra(
	eraID uint,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	sqlEraID, err := checkedInt64(uint64(eraID))
	if err != nil {
		return false, err
	}
	count, err := s.operationalQueries(db).CountPParamsByEra(
		ctx,
		sql.NullInt64{Int64: sqlEraID, Valid: true},
	)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// ListPParamsForEra returns every persisted protocol-parameter row for one
// era in ascending row order. Unlike GetPParams it neither filters by epoch
// nor collapses to the latest row: the Alonzo unit repair
// (database/alonzo_pparams_unit.go) has to inspect and rewrite all of them,
// because every historical row is served to clients that query that epoch.
func (s *Store) ListPParamsForEra(
	eraID uint,
	txn types.Txn,
) ([]models.PParams, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	sqlEraID, err := checkedInt64(uint64(eraID))
	if err != nil {
		return nil, err
	}
	rows, err := s.operationalQueries(db).ListPParamsByEra(
		ctx,
		sql.NullInt64{Int64: sqlEraID, Valid: true},
	)
	if err != nil {
		return nil, err
	}
	ret := make([]models.PParams, 0, len(rows))
	for _, row := range rows {
		addedSlot, err := checkedUint64(row.AddedSlot.Int64)
		if err != nil {
			return nil, fmt.Errorf("list pparams for era: %w", err)
		}
		epoch, err := checkedUint64(row.Epoch.Int64)
		if err != nil {
			return nil, fmt.Errorf("list pparams for era: %w", err)
		}
		rowEraID, err := checkedUint(row.EraID.Int64)
		if err != nil {
			return nil, fmt.Errorf("list pparams for era: %w", err)
		}
		ret = append(ret, models.PParams{
			Cbor:      row.Cbor,
			ID:        uint(row.ID),
			AddedSlot: addedSlot,
			Epoch:     epoch,
			EraId:     rowEraID,
		})
	}
	return ret, nil
}

// UpdatePParamsCbor replaces one protocol-parameter row's CBOR in place,
// keyed by the row id ListPParamsForEra returned. It exists for the Alonzo
// unit repair and deliberately cannot move a row between eras, epochs, or
// slots.
func (s *Store) UpdatePParamsCbor(
	id uint,
	params []byte,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlID, err := checkedInt64(uint64(id))
	if err != nil {
		return err
	}
	return s.operationalQueries(db).UpdatePParamsCbor(
		ctx,
		sqlitequery.UpdatePParamsCborParams{
			Cbor: params,
			ID:   sqlID,
		},
	)
}

func (s *Store) SetPParams(
	params []byte,
	slot, epoch uint64,
	eraID uint,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	return queries.SetPParams(
		ctx,
		sqlitequery.SetPParamsParams{
			Cbor: params,
			AddedSlot: sql.NullInt64{
				Int64: sqlSlot,
				Valid: true,
			},
			Epoch: sql.NullInt64{
				Int64: sqlEpoch,
				Valid: true,
			},
			EraID: sql.NullInt64{
				Int64: int64(eraID),
				Valid: true,
			},
		},
	)
}

func (s *Store) SetPParamUpdate(
	genesis, update []byte,
	slot, epoch uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	offset, err := payloadLocate(payloadLocatorFor(txn, nil))(update)
	if err != nil {
		return fmt.Errorf("locate pparam update: %w", err)
	}
	return queries.SetPParamUpdate(
		ctx,
		sqlitequery.SetPParamUpdateParams{
			GenesisHash: genesis,
			Cbor:        offset,
			AddedSlot: sql.NullInt64{
				Int64: sqlSlot,
				Valid: true,
			},
			Epoch: sql.NullInt64{
				Int64: sqlEpoch,
				Valid: true,
			},
		},
	)
}

func (s *Store) DeletePParamsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return queries.DeletePParamsAfterSlot(
		ctx,
		sql.NullInt64{Int64: sqlSlot, Valid: true},
	)
}

func (s *Store) DeletePParamUpdatesAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return queries.DeletePParamUpdatesAfterSlot(
		ctx,
		sql.NullInt64{Int64: sqlSlot, Valid: true},
	)
}

func (s *Store) AddNetworkDonation(
	slot, epoch, amount uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("add network donation: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlAmount, err := checkedInt64(amount)
	if err != nil {
		return err
	}
	if err := queries.AddNetworkDonation(
		ctx,
		sqlitequery.AddNetworkDonationParams{
			Slot:   sqlSlot,
			Epoch:  sqlEpoch,
			Amount: sqlAmount,
		},
	); err != nil {
		return fmt.Errorf("add network donation: %w", err)
	}
	return nil
}

func (s *Store) SumNetworkDonationsForEpoch(
	epoch uint64,
	txn types.Txn,
) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, fmt.Errorf("sum network donations: %w", err)
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return 0, err
	}
	total, err := sumUint64Rows(ctx, db, s.dialect.Rebind(`
SELECT amount FROM network_donation WHERE epoch = ?`), sqlEpoch)
	if err != nil {
		return 0, fmt.Errorf(
			"sum network donations for epoch %d: %w",
			epoch,
			err,
		)
	}
	return total, nil
}

func (s *Store) ListNetworkDonations(
	txn types.Txn,
) ([]models.NetworkDonation, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("list network donations: %w", err)
	}
	rows, err := db.QueryContext(ctx, `
SELECT slot, epoch, amount FROM network_donation ORDER BY slot`)
	if err != nil {
		return nil, fmt.Errorf("list network donations: %w", err)
	}
	defer rows.Close()
	var out []models.NetworkDonation
	for rows.Next() {
		var slot, epoch int64
		var raw any
		if err := rows.Scan(&slot, &epoch, &raw); err != nil {
			return nil, fmt.Errorf("list network donations: %w", err)
		}
		d := models.NetworkDonation{}
		if d.Slot, err = checkedUint64(slot); err != nil {
			return nil, err
		}
		if d.Epoch, err = checkedUint64(epoch); err != nil {
			return nil, err
		}
		text, err := decimalAmountText(raw)
		if err != nil {
			return nil, err
		}
		if d.Amount, err = parseUint64("amount", text); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list network donations: %w", err)
	}
	return out, nil
}

func (s *Store) DeleteNetworkDonationsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("delete network donations after slot: %w", err)
	}
	queries := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if err := queries.DeleteNetworkDonationsAfterSlot(
		ctx,
		sqlSlot,
	); err != nil {
		return fmt.Errorf(
			"delete network donations after slot %d: %w",
			slot,
			err,
		)
	}
	return nil
}

func (s *Store) DeleteNetworkDonationsForEpoch(
	epoch uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("delete network donations for epoch: %w", err)
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(`
DELETE FROM network_donation WHERE epoch = ?`), sqlEpoch); err != nil {
		return fmt.Errorf(
			"delete network donations for epoch %d: %w",
			epoch,
			err,
		)
	}
	return nil
}

func epochFromValues(
	id int64,
	epochID, startSlot sql.NullInt64,
	nonce, evolvingNonce, candidateNonce, lastEpochBlockNonce []byte,
	eraID, slotLength, lengthInSlots sql.NullInt64,
) (*models.Epoch, error) {
	epochId, err := checkedUint64(epochID.Int64)
	if err != nil {
		return nil, fmt.Errorf("epoch id: %w", err)
	}
	startSlotVal, err := checkedUint64(startSlot.Int64)
	if err != nil {
		return nil, fmt.Errorf("epoch start slot: %w", err)
	}
	eraIdVal, err := checkedUint(eraID.Int64)
	if err != nil {
		return nil, fmt.Errorf("epoch era id: %w", err)
	}
	slotLengthVal, err := checkedUint(slotLength.Int64)
	if err != nil {
		return nil, fmt.Errorf("epoch slot length: %w", err)
	}
	lengthInSlotsVal, err := checkedUint(lengthInSlots.Int64)
	if err != nil {
		return nil, fmt.Errorf("epoch length in slots: %w", err)
	}
	return &models.Epoch{
		Nonce:               nonce,
		EvolvingNonce:       evolvingNonce,
		CandidateNonce:      candidateNonce,
		LastEpochBlockNonce: lastEpochBlockNonce,
		ID:                  uint(id),
		EpochId:             epochId,
		StartSlot:           startSlotVal,
		EraId:               eraIdVal,
		SlotLength:          slotLengthVal,
		LengthInSlots:       lengthInSlotsVal,
	}, nil
}

func checkedInt64(value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("unsigned SQL value %d exceeds int64", value)
	}
	return int64(value), nil
}

// checkedUint64 is the reverse of checkedInt64: SQLite's INTEGER columns
// are signed, so a row corrupted or tampered with outside normal writes can
// surface a negative value here. Converting that directly to uint64 would
// silently produce a near-MaxUint64 chain point instead of failing.
func checkedUint64(value int64) (uint64, error) {
	if value < 0 {
		return 0, fmt.Errorf("signed SQL value %d is negative", value)
	}
	return uint64(value), nil
}

// checkedUint8 narrows a signed SQL column to uint8. script.type is an
// unconstrained SQLite INTEGER, so a row corrupted or tampered with
// outside normal writes can hold a value outside [0, 255]; converting
// that directly would silently wrap instead of failing.
func checkedUint8(value int64) (uint8, error) {
	if value < 0 || value > math.MaxUint8 {
		return 0, fmt.Errorf("signed SQL value %d does not fit in uint8", value)
	}
	return uint8(value), nil
}

// checkedUint narrows a signed SQL column to uint. Several columns (era
// id, slot length, length in slots) are unconstrained SQLite INTEGERs
// read into a plain uint: a negative stored value would otherwise
// reinterpret its bit pattern as unsigned (e.g. -1 silently becoming
// MaxUint) instead of failing, and on a 32-bit build uint is only 32 bits
// wide, so the upper bound is checked against this platform's actual
// uint width (via ^uint(0), not a hardcoded 64-bit assumption).
func checkedUint(value int64) (uint, error) {
	if value < 0 {
		return 0, fmt.Errorf("signed SQL value %d is negative", value)
	}
	if uint64(value) > uint64(^uint(0)) {
		return 0, fmt.Errorf("signed SQL value %d exceeds uint width", value)
	}
	return uint(value), nil
}

// QueueBlockNonce queues nonce in acc. FlushBatch writes the queued nonces in
// queue order with the same upsert semantics as SetBlockNonce.
func (s *Store) QueueBlockNonce(
	nonce models.BlockNonce,
	acc types.MetadataBatchAccumulator,
	txn types.Txn,
) error {
	batched, ok := acc.(*transactionBatchAccumulator)
	if !ok {
		return fmt.Errorf(
			"sqlstore QueueBlockNonce: wrong accumulator type %T",
			acc,
		)
	}
	if _, err := checkedInt64(nonce.Slot); err != nil {
		return err
	}
	if transaction, ok := txn.(*sqlTxn); ok {
		if err := transaction.bindBatch(batched); err != nil {
			return err
		}
	}
	batched.nonces = append(batched.nonces, nonce)
	return nil
}

// flushBlockNonces writes the queued nonces. Backends other than SQLite have
// no multi-row upsert here and write row by row inside txn.
func (s *Store) flushBlockNonces(
	batched *transactionBatchAccumulator,
	txn types.Txn,
) error {
	if len(batched.nonces) == 0 {
		return nil
	}
	if s.dialect.Name() != "sqlite" {
		return s.SetBlockNonces(batched.nonces, txn)
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.upsertBlockNonces(ctx, db, batched.nonces)
		},
	)
}
