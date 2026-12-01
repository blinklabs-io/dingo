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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// legacyPoolsRetiringAtEpochSQL is the query as it was before the epoch
// predicate was pushed into the candidate set: it ranks every pool's full
// registration and retirement history and filters on the epoch last. It is the
// oracle the bounded query must match row for row.
const legacyPoolsRetiringAtEpochSQL = `
WITH latest_reg AS (
    SELECT pr.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) AS added_slot, pr.added_slot AS ownership_slot, pr.reward_account,
           pr.reward_account_credential_tag,
           COALESCE(pr.deposit_held, pr.deposit_amount) deposit_held,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) DESC, pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot) < ?
),
latest_ret AS (
    SELECT rt.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) AS added_slot, rt.added_slot AS ownership_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) DESC, rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = rt.certificate_id), rt.added_slot) < ?
)
SELECT p.pool_key_hash, reg.reward_account,
       reg.reward_account_credential_tag, reg.deposit_held
FROM pool p
JOIN latest_reg reg ON reg.pool_id = p.id AND reg.rn = 1
JOIN latest_ret ret ON ret.pool_id = p.id AND ret.rn = 1
WHERE ret.epoch = ?
  AND NOT (
      ret.added_slot < reg.added_slot
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot < reg.ownership_slot)
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot = reg.ownership_slot AND ret.synthetic_ret = 0
          AND ret.block_index < reg.block_index)
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot = reg.ownership_slot AND ret.synthetic_ret = 0
          AND ret.block_index = reg.block_index
          AND ret.cert_index < reg.cert_index)
  )`

func legacyPoolsRetiringAtEpoch(
	t *testing.T,
	store *Store,
	epoch, boundarySlot uint64,
) []string {
	t.Helper()
	rows, err := store.writeDB.Query(
		legacyPoolsRetiringAtEpochSQL,
		boundarySlot,
		boundarySlot,
		epoch,
	)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var refund models.PoolRetirementRefund
		var deposit *string
		require.NoError(t, rows.Scan(
			&refund.PoolKeyHash,
			&refund.RewardAccount,
			&refund.RewardAccountCredentialTag,
			&deposit,
		))
		out = append(out, fmt.Sprintf("%x", refund.PoolKeyHash))
	}
	require.NoError(t, rows.Err())
	slices.Sort(out)
	return out
}

func boundedPoolsRetiringAtEpoch(
	t *testing.T,
	store *Store,
	epoch, boundarySlot uint64,
) []string {
	t.Helper()
	refunds, err := store.GetPoolsRetiringAtEpoch(epoch, boundarySlot, nil)
	require.NoError(t, err)
	out := []string{}
	for _, refund := range refunds {
		out = append(out, fmt.Sprintf("%x", refund.PoolKeyHash))
	}
	slices.Sort(out)
	return out
}

func requireRetiringMatchesLegacy(t *testing.T, store *Store) {
	t.Helper()
	for _, epoch := range []uint64{2, 3, 4, 5} {
		for _, boundary := range []uint64{1_500, 2_500, 3_000, 6_000} {
			want := legacyPoolsRetiringAtEpoch(t, store, epoch, boundary)
			got := boundedPoolsRetiringAtEpoch(t, store, epoch, boundary)
			if len(want) == 0 {
				want = []string{}
			}
			require.Equal(
				t,
				want,
				got,
				"epoch %d boundary %d",
				epoch,
				boundary,
			)
		}
	}
}

func retiringKey(pool [28]byte) string { return fmt.Sprintf("%x", pool[:]) }

// The bounded query must return exactly the pools the full-history query
// returns across re-registration after retirement, repeated and superseding
// retirements, same-slot ordering by block index, and a rollback.
func TestGetPoolsRetiringAtEpochMatchesFullHistoryQuery(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	depositHeldEpochs(t, store, 8)

	keyOf := func(seed byte) string {
		return retiringKey([28]byte(bytes.Repeat([]byte{seed}, 28)))
	}
	// writeDepositHeldCert derives the transaction hash from the slot and
	// block index alone, so pools sharing a position need their own hash.
	write := func(seed byte, slot uint64, block uint32, cert lcommon.Certificate) {
		hash := make([]byte, 32)
		hash[0] = byte(slot)
		hash[1] = byte(slot >> 8)
		hash[2] = byte(block)
		hash[3] = seed
		tx := mockledger.NewTransactionBuilder().WithCertificates(cert)
		tx.WithId(hash)
		tx.WithValid(true)
		require.NoError(t, store.SetTransaction(
			tx,
			ocommon.Point{Slot: slot, Hash: hash},
			block,
			map[int]uint64{0: 500},
			false,
			nil, 0,
		))
	}
	reg := func(seed byte, slot uint64, block uint32) {
		write(seed, slot, block, depositHeldRegistration(depositHeldPoolKey(seed)))
	}
	ret := func(seed byte, slot uint64, block uint32, epoch uint64) {
		write(seed, slot, block, depositHeldRetirement(depositHeldPoolKey(seed), epoch))
	}

	// 0x01: plain retirement at epoch 3.
	reg(0x01, 100, 0)
	ret(0x01, 200, 0, 3)
	// 0x02: re-registered after the retirement, which cancels it.
	reg(0x02, 100, 0)
	ret(0x02, 200, 0, 3)
	reg(0x02, 300, 0)
	// 0x03: retired, re-registered, retired again for the same epoch.
	reg(0x03, 100, 0)
	ret(0x03, 200, 0, 3)
	reg(0x03, 300, 0)
	ret(0x03, 400, 0, 3)
	// 0x04: a later retirement moves the pool to epoch 4.
	reg(0x04, 100, 0)
	ret(0x04, 200, 0, 3)
	ret(0x04, 300, 0, 4)
	// 0x05: the later retirement moves the pool back to epoch 3.
	reg(0x05, 100, 0)
	ret(0x05, 200, 0, 4)
	ret(0x05, 300, 0, 3)
	// 0x06: registration and retirement share a slot; the retirement is in
	// the later transaction, so it stands.
	reg(0x06, 500, 0)
	ret(0x06, 500, 1, 3)
	// 0x07: same slot, the registration is in the later transaction and
	// cancels the retirement.
	reg(0x07, 100, 0)
	ret(0x07, 500, 0, 3)
	reg(0x07, 500, 1)
	// 0x08: retirement after the 1_500 boundary, so only later boundaries
	// see it.
	reg(0x08, 100, 0)
	ret(0x08, 2_000, 0, 3)
	// 0x09 and 0x0a: unrelated pools retiring at another epoch or never.
	reg(0x09, 100, 0)
	ret(0x09, 200, 0, 6)
	reg(0x0a, 100, 0)

	requireRetiringMatchesLegacy(t, store)

	got := boundedPoolsRetiringAtEpoch(t, store, 3, 3_000)
	want := []string{keyOf(0x01), keyOf(0x03), keyOf(0x05), keyOf(0x06), keyOf(0x08)}
	slices.Sort(want)
	require.Equal(t, want, got)
	require.Equal(
		t,
		[]string{keyOf(0x04)},
		boundedPoolsRetiringAtEpoch(t, store, 4, 3_000),
	)
	require.Equal(
		t,
		[]string{keyOf(0x01), keyOf(0x03), keyOf(0x05), keyOf(0x06)},
		boundedPoolsRetiringAtEpoch(t, store, 3, 1_500),
	)

	// Rolling back drops the later certificates; the cancelled and
	// superseded retirements revive and both queries must still agree.
	require.NoError(t, store.DeleteCertificatesAfterSlot(250, nil))
	requireRetiringMatchesLegacy(t, store)
	require.Equal(
		t,
		[]string{keyOf(0x01), keyOf(0x02), keyOf(0x03), keyOf(0x04)},
		boundedPoolsRetiringAtEpoch(t, store, 3, 3_000),
	)
}

// The epoch predicate has to reach the candidate set through
// idx_pool_retirement_epoch; otherwise the query ranks the whole certificate
// history at every epoch boundary.
func TestGetPoolsRetiringAtEpochSeeksRetirementEpochIndex(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	rows, err := store.writeDB.Query(
		"EXPLAIN QUERY PLAN "+poolsRetiringAtEpochSQL,
		3, 1_000, 3, 1_000, 3,
	)
	require.NoError(t, err)
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	require.Contains(
		t,
		strings.Join(plan, "\n"),
		"idx_pool_retirement_epoch",
	)
}

// BenchmarkGetPoolsRetiringAtEpoch times the boundary read against a
// mainnet-shaped history in which about 2% of the pools retire at the queried
// epoch. The bounded query ranks only those pools' certificates; the legacy
// one ranks every pool's, so its cost follows the whole history.
func BenchmarkGetPoolsRetiringAtEpoch(b *testing.B) {
	// Not t.Parallel: testing.B timing measures the machine.
	store := newBenchStore(b)
	seedPoolHistory(b, store)
	const epoch = uint64(benchEpochs + 9)
	const boundarySlot = uint64(benchEpochSlot + benchEpochLength)
	b.Run("Bounded", func(b *testing.B) {
		for range b.N {
			if _, err := store.GetPoolsRetiringAtEpoch(
				epoch, boundarySlot, nil,
			); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("FullHistory", func(b *testing.B) {
		for range b.N {
			rows, err := store.writeDB.Query(
				legacyPoolsRetiringAtEpochSQL,
				boundarySlot, boundarySlot, epoch,
			)
			if err != nil {
				b.Fatal(err)
			}
			for rows.Next() {
			}
			rows.Close()
		}
	})
}
