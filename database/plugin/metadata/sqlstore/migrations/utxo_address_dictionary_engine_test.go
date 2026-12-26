//go:build dingo_extra_plugins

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
	"testing"

	"github.com/stretchr/testify/require"
)

// exerciseAddressDictionaryLongAddresses upgrades by-value utxo_address rows
// whose addresses are longer than MySQL's 255-byte index prefix and agree on
// it. The dictionary must hold each address once and each row must name its
// own address: a unique key over the prefix would drop all but the first of
// them, and the backfill's row count reconciliation would fail.
func exerciseAddressDictionaryLongAddresses(t *testing.T, e *assetSplitEngine) {
	t.Helper()
	e.run(t, e.registry[:utxoAddressDictionaryVersion-1])
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := e.db.Exec(e.query(query), args...)
		require.NoError(t, err)
	}
	var addresses [][]byte
	for i := range 3 {
		addresses = append(addresses,
			append(bytes.Repeat([]byte{0x61}, 255), byte('a'+i), byte(i)))
	}
	for i, address := range addresses {
		id := i + 1
		txID := make([]byte, 32)
		txID[0] = byte(id)
		exec(`INSERT INTO transaction (id, hash) VALUES (?, ?)`, id, txID)
		exec(`
INSERT INTO utxo (id, tx_id, output_idx, added_slot, amount)
VALUES (?, ?, 0, 1, '1')`, id, id)
		exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id, output_idx, slot, block_index)
VALUES (?, ?, ?, 0, ?, 0)`, id, address, id, id*10)
	}

	e.run(t, e.registry[:utxoAddressDictionaryVersion])

	var held int
	require.NoError(t, e.db.QueryRow(
		`SELECT COUNT(*) FROM address`).Scan(&held))
	require.Equal(t, len(addresses), held, "one dictionary row per address")
	for i, address := range addresses {
		var got []byte
		require.NoError(t, e.db.QueryRow(e.query(`
SELECT a.address FROM utxo_address ua
JOIN address a ON a.id = ua.address_id
WHERE ua.utxo_id = ?`), i+1).Scan(&got))
		require.Equal(t, address, got)
	}

	// The writer's own lookup and insert keep the addresses apart too.
	var id int64
	require.NoError(t, e.db.QueryRow(e.query(
		`SELECT id FROM address WHERE address = ?`), addresses[2]).Scan(&id))
	extra := append(bytes.Repeat([]byte{0x61}, 255), 'z', 9)
	_, err := e.db.Exec(e.query(e.insertAddressSQL()), e.insertAddressArgs(extra)...)
	require.NoError(t, err)
	require.NoError(t, e.db.QueryRow(
		`SELECT COUNT(*) FROM address`).Scan(&held))
	require.Equal(t, len(addresses)+1, held)
	_, err = e.db.Exec(e.query(e.insertAddressSQL()), e.insertAddressArgs(extra)...)
	require.Error(t, err, "an address already held is still refused")
}

func TestUtxoAddressDictionaryKeepsLongAddressesApartOnPostgres(t *testing.T) {
	t.Parallel()
	exerciseAddressDictionaryLongAddresses(
		t, newPostgresAssetSplitEngine(t, "dingo_address_dictionary_long"),
	)
}

func TestUtxoAddressDictionaryKeepsLongAddressesApartOnMySQL(t *testing.T) {
	t.Parallel()
	exerciseAddressDictionaryLongAddresses(
		t, newMySQLAssetSplitEngine(t, "dingo_address_dictionary_long"),
	)
}

// insertAddressSQL adds one address dictionary row. MySQL's table also holds
// address_hash, the SHA-256 of the whole address, which every writer fills.
func (e *assetSplitEngine) insertAddressSQL() string {
	if e.dialect == "mysql" {
		return `INSERT INTO address (address, address_hash) VALUES (?, UNHEX(SHA2(?, 256)))`
	}
	return `INSERT INTO address (address) VALUES (?)`
}

func (e *assetSplitEngine) insertAddressArgs(address []byte) []any {
	if e.dialect == "mysql" {
		return []any{address, address}
	}
	return []any{address}
}
