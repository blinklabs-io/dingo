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
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A pool's block page must come from the (pool_key_hash, slot) index in
// order. Ordering by the block's own slot sorts every block the pool forged
// before the page is cut, which for a large pool is most of the request.
func TestPoolBlockHashesPageReadsPoolIndexInOrder(t *testing.T) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	for _, q := range []string{
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
INSERT INTO block_nonce(hash,nonce,slot,ordinal,is_checkpoint)
SELECT randomblob(32),randomblob(32),i,0,0 FROM n`,
		// A second block at slot 10 orders after the first by ordinal.
		`INSERT INTO block_nonce(hash,nonce,slot,ordinal,is_checkpoint)
VALUES (x'ff',x'00',10,1,0)`,
		`INSERT INTO credential(hash) VALUES (x'aa'), (x'bb')`,
		`INSERT INTO pool_opcert_sequence(pool_key_id,slot,sequence)
SELECT (SELECT id FROM credential
        WHERE hash = CASE WHEN slot % 2 = 0 THEN x'aa' ELSE x'bb' END),
       slot, 0
FROM block_nonce WHERE slot <= 2000 AND ordinal = 0`,
	} {
		_, err := s.writeDB.Exec(q)
		require.NoError(t, err)
	}
	for _, dir := range []string{"ASC", "DESC"} {
		_, page := blockHashesInSlotRangeQueries(
			poolBlocksJoin, "pos.slot", dir,
		)
		plan := explainQueryPlan(t, s, page+" LIMIT 3", []byte{0xaa}, 0, 4000)
		require.Contains(
			t,
			plan,
			"SEARCH pos USING PRIMARY KEY (pool_key_id=? AND slot>? AND slot<?)",
			dir,
		)
		require.NotContains(t, plan, "USE TEMP B-TREE FOR ORDER BY", dir)
	}

	hashes, total, err := s.GetPoolBlockHashesInSlotRange(
		[]byte{0xaa}, 0, 4000, 3, 4, "asc", nil,
	)
	require.NoError(t, err)
	require.Equal(t, 1001, total)
	require.Len(t, hashes, 3)
	var want [][]byte
	rows, err := s.readDB.Query(
		`SELECT hash FROM block_nonce WHERE slot IN (10, 12) ORDER BY slot, ordinal`,
	)
	require.NoError(t, err)
	for rows.Next() {
		var h []byte
		require.NoError(t, rows.Scan(&h))
		want = append(want, h)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, want, hashes)
}

// A pool's lifetime block count reads only that pool's index range. The
// network-wide total CountPoolBlocksInSlotRange also returns ranges the slot
// index over every block ever minted, which the pool detail never uses.
func TestCountPoolBlocksByPoolSkipsNetworkTotal(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x01}, 28))
	other := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x02}, 28))
	for slot := uint64(1); slot <= 9; slot++ {
		issuer := pool
		if slot%3 == 0 {
			issuer = other
		}
		require.NoError(t, store.UpdatePoolOpCertSequence(issuer, 1, slot, nil))
	}
	missing := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x03}, 28))
	pools := []lcommon.PoolKeyHash{pool, missing}

	want, total, err := store.CountPoolBlocksInSlotRange(pools, 2, 8, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(7), total)
	require.Equal(t, map[string]uint64{
		string(pool.Bytes()): 5, string(missing.Bytes()): 0,
	}, want)

	mark := len(recorder.snapshot())
	got, err := store.CountPoolBlocksByPoolInSlotRange(pools, 2, 8, nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	var statements []string
	for _, s := range recorder.snapshot()[mark:] {
		if strings.Contains(s, "FROM pool_opcert_sequence") {
			statements = append(statements, s)
		}
	}
	require.Len(t, statements, 1, "expected only the per-pool count")
	require.Contains(t, statements[0], "pool.hash IN")
}
