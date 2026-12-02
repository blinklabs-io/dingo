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

package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
)

// SplitQueryer is what RebuildPoolExpiringStake runs on.
type SplitQueryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

type poolExpiringKey struct {
	pool string
	exp  int64
}

type poolExpiringSums struct {
	utxo, reward, delegators, funded int64
}

// RebuildPoolExpiringStake recomputes pool_expiring_stake: per pool and
// nonzero CIP-0163 expiration epoch, the sums pool_live_stake keeps over the
// registered, delegated reward_live_stake rows whose account has that
// expiration_epoch. The amounts are decimal text, summed in Go. The account
// expiration index drives the read, so a store with no expiration reads
// nothing.
func RebuildPoolExpiringStake(
	ctx context.Context,
	db SplitQueryer,
	rebind func(string) string,
) error {
	if _, err := db.ExecContext(ctx, "DELETE FROM pool_expiring_stake"); err != nil {
		return fmt.Errorf("clear pool expiring stake: %w", err)
	}
	sums, order, err := poolExpiringSumsOf(ctx, db)
	if err != nil {
		return err
	}
	insert := rebind(`INSERT INTO pool_expiring_stake (pool_key_hash,
 expiration_epoch, utxo_stake, reward_stake, delegators, funded)
VALUES (?, ?, ?, ?, ?, ?)`)
	for _, key := range order {
		s := sums[key]
		if _, err := db.ExecContext(ctx, insert, []byte(key.pool), key.exp,
			s.utxo, s.reward, s.delegators, s.funded); err != nil {
			return fmt.Errorf("write pool expiring stake: %w", err)
		}
	}
	return nil
}

// poolExpiringSumsOf reads the registered, delegated live rows of the accounts
// with an expiration and sums them per pool and expiration, in first-seen
// order.
func poolExpiringSumsOf(
	ctx context.Context,
	db SplitQueryer,
) (map[poolExpiringKey]poolExpiringSums, []poolExpiringKey, error) {
	rows, err := db.QueryContext(ctx, `
SELECT r.pool_key_hash, a.expiration_epoch, r.utxo_stake, r.reward_stake
FROM account a
JOIN reward_live_stake r
  ON r.credential_tag = a.credential_tag
 AND r.staking_key = a.staking_key
WHERE a.expiration_epoch > 0
  AND r.registered = TRUE AND r.pool_key_hash IS NOT NULL
  AND LENGTH(r.pool_key_hash) > 0`)
	if err != nil {
		return nil, nil, fmt.Errorf("read pool expiring stake: %w", err)
	}
	defer rows.Close()
	sums := map[poolExpiringKey]poolExpiringSums{}
	var order []poolExpiringKey
	for rows.Next() {
		var pool []byte
		var exp int64
		var utxo, reward sql.NullString
		if err := rows.Scan(&pool, &exp, &utxo, &reward); err != nil {
			return nil, nil, fmt.Errorf("read pool expiring stake: %w", err)
		}
		u, err := decimalAmount(utxo)
		if err != nil {
			return nil, nil, err
		}
		r, err := decimalAmount(reward)
		if err != nil {
			return nil, nil, err
		}
		key := poolExpiringKey{string(pool), exp}
		s, seen := sums[key]
		if !seen {
			order = append(order, key)
		}
		s.utxo += u
		s.reward += r
		s.delegators++
		if u+r > 0 {
			s.funded++
		}
		sums[key] = s
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return sums, order, rows.Close()
}

func decimalAmount(value sql.NullString) (int64, error) {
	if !value.Valid || value.String == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(value.String, 10, 63)
	if err != nil {
		return 0, fmt.Errorf("parse pool expiring stake amount %q: %w", value.String, err)
	}
	return int64(v), nil
}

func poolExpiringStakeBackfill(ctx context.Context, batch Batch) (BatchResult, error) {
	if err := RebuildPoolExpiringStake(ctx, batch.Tx, batch.Rebind); err != nil {
		return BatchResult{}, err
	}
	return BatchResult{Cursor: "done", Done: true}, nil
}
