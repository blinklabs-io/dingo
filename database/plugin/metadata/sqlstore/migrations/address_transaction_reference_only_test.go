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

package migrations_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The cleanup removes an address row that only a reference input wrote, as
// Preview transaction cd0d3c20… referencing an output of
// addr_test1xznnmfk4… did, and keeps the rows of an address the same
// transaction also pays, spends or pledges as collateral, and every row of a
// phase-2 invalid transaction.
func TestAddressTransactionReferenceOnlyBackfill(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "address-transaction-reference-only"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		require.NoError(t, err)
	}
	mustHex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		require.NoError(t, err)
		return b
	}

	// The dormant script address's credentials, and two others.
	scriptPayment := mustHex("a73da6d58ba98ea23bf64b39a72f76208a7cc7ea595e178b95a22330")
	scriptStake := mustHex("a296ab69b719e7278e714805bf3bc878eb500910a8865ae76acb03ef")
	keyB := bytes.Repeat([]byte{0xbb}, 28)
	keyC := bytes.Repeat([]byte{0xcc}, 28)
	type credential struct {
		payment []byte
		script  bool
		tag     int
		staking []byte
	}
	script := credential{scriptPayment, true, 1, scriptStake}
	b := credential{keyB, false, 0, nil}
	c := credential{keyC, false, 0, nil}

	const (
		producer = 1
		cleaned  = 2 // cd0d3c20…: references the script address only
		mixed    = 3 // 307def72…: references C, spends C, pledges the script address
		invalid  = 4
	)
	for id, hash := range map[int]string{
		producer: "01", cleaned: "cd0d3c20", mixed: "307def72", invalid: "04",
	} {
		exec(`INSERT INTO "transaction" (id, hash) VALUES (?, ?)`,
			id, mustHex(hash))
		exec(`INSERT INTO applied_transaction (tx_id, slot, block_index, valid) VALUES (?, ?, 0, ?)`,
			id, id*10, id != invalid)
	}
	output := func(txID, index int, owner credential) int64 {
		t.Helper()
		result, err := db.ExecContext(ctx, `
INSERT INTO utxo (tx_id, output_idx, payment_key, payment_script, credential_tag, staking_key, amount)
VALUES (?, ?, ?, ?, ?, ?, '1000000')`,
			txID, index, owner.payment, owner.script, owner.tag, owner.staking)
		require.NoError(t, err)
		id, err := result.LastInsertId()
		require.NoError(t, err)
		return id
	}
	scriptOut := output(producer, 0, script)
	cOut := output(producer, 1, c)
	cSpent := output(producer, 2, c)
	scriptPledged := output(producer, 3, script)
	output(cleaned, 0, b)

	exec(`INSERT INTO utxo_reference_edge (utxo_id, tx_id) VALUES (?, ?), (?, ?), (?, ?), (?, ?)`,
		scriptOut, cleaned, cOut, mixed, scriptOut, mixed, scriptOut, invalid)
	exec(`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) VALUES (?, ?, 30)`,
		cSpent, mixed)
	exec(`INSERT INTO utxo_collateral_edge (utxo_id, tx_id) VALUES (?, ?)`,
		scriptPledged, mixed)
	rows := []struct {
		txID  int
		owner credential
	}{
		{producer, script}, {producer, c},
		{cleaned, script}, {cleaned, b},
		{mixed, c}, {mixed, script},
		{invalid, script},
	}
	for _, row := range rows {
		exec(`
INSERT INTO address_transaction (payment_key, payment_script, staking_key, credential_tag, transaction_id, slot, tx_index)
VALUES (?, ?, ?, ?, ?, ?, 0)`,
			row.owner.payment, row.owner.script, row.owner.staking,
			row.owner.tag, row.txID, row.txID*10)
	}

	registry[index].BatchSize = 1
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	result, err := db.QueryContext(ctx, `
SELECT transaction_id, hex(substr(payment_key, 1, 2))
FROM address_transaction ORDER BY transaction_id, payment_key`)
	require.NoError(t, err)
	defer result.Close()
	var got []string
	for result.Next() {
		var txID int
		var payment string
		require.NoError(t, result.Scan(&txID, &payment))
		got = append(got, fmt.Sprintf("%d:%s", txID, payment))
	}
	require.NoError(t, result.Err())
	require.Equal(t, []string{
		"1:A73D", "1:CCCC",
		"2:BBBB",
		"3:A73D", "3:CCCC",
		"4:A73D",
	}, got)
}
