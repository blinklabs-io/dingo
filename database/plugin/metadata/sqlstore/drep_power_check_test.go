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
	"fmt"
	"strings"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
)

// rebuildSelect uses the same SELECT that a complete rebuild would insert.
func rebuildSelect(statements []string) (string, error) {
	if len(statements) != 2 {
		return "", fmt.Errorf("expected delete and insert rebuild statements")
	}
	insert, query, ok := strings.Cut(statements[1], "\n")
	if !ok || !strings.HasPrefix(insert, "INSERT INTO ") ||
		!strings.HasPrefix(query, "SELECT ") {
		return "", fmt.Errorf("expected an INSERT INTO ... SELECT rebuild statement")
	}
	return query, nil
}

// drepPendingDrift returns, per (epoch, DRep) row, the difference between
// drep_pending_credit and the sum it must equal.
func (s *Store) drepPendingDrift(
	ctx context.Context,
) (map[pendingKey]int64, error) {
	db := s.readDB
	if db == nil {
		return nil, nil
	}
	// Skipped on the databases drepPowerDrift skips.
	var big int
	if err := db.QueryRowContext(ctx,
		"SELECT 1 FROM account LIMIT 1 OFFSET 30000").Scan(&big); err == nil {
		return nil, nil
	} else if missingTable(err) {
		return nil, nil
	}
	read := func(query string) (map[pendingKey]int64, error) {
		rows, err := db.QueryContext(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := map[pendingKey]int64{}
		for rows.Next() {
			var key pendingKey
			var drep []byte
			var amount int64
			if err := rows.Scan(&key.epoch, &key.key.typ, &drep, &amount); err != nil {
				return nil, err
			}
			key.key.drep = string(drep)
			out[key] = amount
		}
		return out, rows.Err()
	}
	sum, err := rebuildSelect(migrations.DRepPendingCreditRebuildSQL(s.dialect.Name(), 0))
	if err != nil {
		return nil, err
	}
	want, err := read(s.dialect.Rebind(sum))
	if err != nil {
		if missingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("sum drep pending credit: %w", err)
	}
	got, err := read("SELECT epoch, drep_type, drep, amount FROM drep_pending_credit")
	if err != nil {
		if missingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read drep pending credit: %w", err)
	}
	drift := map[pendingKey]int64{}
	for key, g := range got {
		if d := g - want[key]; d != 0 {
			drift[key] = d
		}
	}
	for key, w := range want {
		if _, ok := got[key]; !ok && w != 0 {
			drift[key] = -w
		}
	}
	return drift, nil
}

// drepPowerDrift returns, per DRep row, the difference between the stored
// row and the sum it must equal; it is empty when the table is exact.
func (s *Store) drepPowerDrift(
	ctx context.Context,
) (map[drepPowerKey]drepPowerDelta, error) {
	db := s.readDB
	if db == nil {
		return nil, nil
	}
	// The check is for test fixtures; a database of over 30000 accounts is skipped, where a
	// full sum on every transaction would stall the run.
	var big int
	if err := db.QueryRowContext(ctx,
		"SELECT 1 FROM account LIMIT 1 OFFSET 30000").Scan(&big); err == nil {
		return nil, nil
	} else if missingTable(err) {
		return nil, nil
	}
	read := func(query string) (map[drepPowerKey]drepPowerDelta, error) {
		rows, err := db.QueryContext(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := map[drepPowerKey]drepPowerDelta{}
		for rows.Next() {
			var key drepPowerKey
			var drep []byte
			var delta drepPowerDelta
			if err := rows.Scan(&key.typ, &drep, &delta.power, &delta.missing); err != nil {
				return nil, err
			}
			key.drep = string(drep)
			out[key] = delta
		}
		return out, rows.Err()
	}
	sum, err := rebuildSelect(migrations.DRepVotingPowerRebuildSQL(s.dialect.Name()))
	if err != nil {
		return nil, err
	}
	want, err := read(s.dialect.Rebind(sum))
	if err != nil {
		if missingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("sum drep voting power: %w", err)
	}
	got, err := read("SELECT drep_type, drep, power, missing FROM drep_voting_power")
	if err != nil {
		if missingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read drep voting power: %w", err)
	}
	drift := map[drepPowerKey]drepPowerDelta{}
	for key, g := range got {
		w := want[key]
		if d := (drepPowerDelta{g.power - w.power, g.missing - w.missing}); d != (drepPowerDelta{}) {
			drift[key] = d
		}
	}
	for key, w := range want {
		if _, ok := got[key]; !ok && w != (drepPowerDelta{}) {
			drift[key] = drepPowerDelta{-w.power, -w.missing}
		}
	}
	return drift, nil
}

// CheckDRepVotingPower returns an error naming the first DRep row that
// differs from the sum it must equal.
func (s *Store) CheckDRepVotingPower(ctx context.Context) error {
	drift, err := s.drepPowerDrift(ctx)
	if err != nil {
		return err
	}
	for key, d := range drift {
		return fmt.Errorf(
			"drep_voting_power type %d drep %x is off by %+v",
			key.typ, key.drep, d,
		)
	}
	return nil
}

// rebuildDRepVotingPower recomputes drep_voting_power from account and
// reward_live_stake, for a test that changed those tables with raw SQL.
func rebuildDRepVotingPower(s *Store) error {
	return s.withWriteTransaction(nil, func(db queryer, ctx context.Context) error {
		return s.drepPower().rebuildDRepPower(ctx, db)
	})
}
