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
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	churnedAssetOutputs   = 4_000
	churnedAssetLiveEvery = 500
)

var (
	churnedAssetPolicy = bytes.Repeat([]byte{0xaa}, 28)
	churnedAssetName   = []byte("one")
)

// newChurnedAssetStore returns an API-mode store in which one asset, the way
// a DEX pool token is, was held by every output ever created and is held now
// by every churnedAssetLiveEvery'th one only; the rest are spent at their own
// slot. A second name of the policy is held by every third output. A spent
// holding's amount is not a decimal, so a quantity that read one fails.
func newChurnedAssetStore(t *testing.T, analyze bool) *Store {
	t.Helper()
	store := withAPIStorage(newMigratedSQLiteStore(t))
	seedStakeRefLookupUtxos(t, store, churnedAssetOutputs, 256)
	for _, statement := range []string{
		`DELETE FROM utxo_spend`,
		fmt.Sprintf(`INSERT INTO utxo_spend (utxo_id, slot)
SELECT id, %d + id FROM utxo WHERE id %% %d <> 0`,
			churnedAssetOutputs, churnedAssetLiveEvery),
		`INSERT INTO address (address) VALUES (CAST('addr0' AS BLOB)),
    (CAST('addr1' AS BLOB)), (CAST('addr2' AS BLOB))`,
		`INSERT INTO utxo_address (utxo_id, address_id)
SELECT u.id, a.id FROM utxo u
JOIN address a ON a.address = CAST(printf('addr%d', u.id % 3) AS BLOB)`,
		`INSERT INTO asset_identity (id, policy_id, name)
VALUES (1, x'` + hex.EncodeToString(churnedAssetPolicy) + `', x'` +
			hex.EncodeToString(churnedAssetName) + `'),
       (2, x'` + hex.EncodeToString(churnedAssetPolicy) + `', x'74776f')`,
		// Other assets, so statistics describe a realistic identity table.
		`WITH RECURSIVE n(i) AS (
    SELECT 3 UNION ALL SELECT i + 1 FROM n WHERE i < 2000
)
INSERT INTO asset_identity (id, policy_id, name)
SELECT i, CAST(printf('p%027d', i % 40) AS BLOB), CAST(printf('a%05d', i) AS BLOB)
FROM n`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT id, 3 + id % 1990, '1' FROM utxo`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT id, 1, CASE WHEN ` + liveUtxo + ` THEN '5' ELSE 'spent' END
FROM utxo
UNION ALL
SELECT id, 2, CASE WHEN ` + liveUtxo + ` THEN '7' ELSE 'spent' END
FROM utxo WHERE id % 3 = 0`,
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	if analyze {
		_, err := store.writeDB.Exec("ANALYZE")
		require.NoError(t, err)
	}
	return store
}

// churnedLiveIDs lists the live holders of name in id order.
func churnedLiveIDs(name []byte) []int64 {
	var ids []int64
	for id := int64(churnedAssetLiveEvery); id <= churnedAssetOutputs; id += churnedAssetLiveEvery {
		if name == nil || bytes.Equal(name, churnedAssetName) || id%3 == 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

// An output keeps its holdings when it is spent, so an asset that moves
// often has far more holdings than live holders. Every live asset read must
// seek the asset's holdings in idx_asset_holding_asset_id, with or without
// planner statistics, and discard the spent ones by their spend row rather
// than by reading their utxo row.
func TestLiveAssetReadsSeekLiveHoldings(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	for _, analyze := range []bool{false, true} {
		t.Run(fmt.Sprintf("analyze=%t", analyze), func(t *testing.T) {
			t.Parallel()
			store := newChurnedAssetStore(t, analyze)
			type read struct {
				label string
				query string
				args  []any
			}
			var reads []read
			for _, name := range [][]byte{nil, churnedAssetName} {
				query := &models.UtxoWithOrderingQuery{
					MatchAllAddresses: true,
					FilterByAsset:     true,
					AssetPolicyID:     churnedAssetPolicy,
					AssetName:         name,
					Limit:             3,
					After: &models.UtxoOrderingCursor{
						Slot: 1, TxId: utxoIDAt(1).Hash,
					},
				}
				crossJoin := utxoOrderingCrossJoin("sqlite", query)
				from, predicate, args, err := utxoOrderingClauses(
					query, crossJoin,
				)
				require.NoError(t, err)
				page, pageArgs := utxoOrderingStatement(
					query, from, predicate, args, int64(1),
				)
				count, countArgs, err := countUtxosOrderingStatement(
					query, crossJoin,
				)
				require.NoError(t, err)
				reads = append(
					reads,
					read{
						fmt.Sprintf("search page (name %q)", name),
						page,
						pageArgs,
					},
					read{
						fmt.Sprintf("search count (name %q)", name),
						count,
						countArgs,
					},
				)
			}
			holders := assetHolderGroups()
			quantities, quantitiesArgs := assetQuantitiesQuery(
				store.assetQuantitySum(),
				[]models.MintedAsset{
					{PolicyId: churnedAssetPolicy, Name: churnedAssetName},
					{PolicyId: churnedAssetPolicy, Name: []byte("two")},
				},
			)
			args := []any{churnedAssetPolicy, churnedAssetName}
			reads = append(reads,
				read{"asset quantity", assetQuantityQuery(
					store.assetQuantitySum()), args},
				read{"asset quantities", quantities, quantitiesArgs},
				read{"asset holder address check",
					assetHolderAddressCheckQuery(), args},
				read{"asset holders count", `SELECT COUNT(*) FROM (SELECT 1` +
					holders + `) AS holders`, args},
				read{"asset holders page",
					store.assetHolderPageQuery(true),
					[]any{churnedAssetPolicy, churnedAssetName, 10, 0}},
				read{"live utxos by asset", liveUtxosByAssetQuery(), args},
				read{"live utxos by asset policy",
					liveUtxosByAssetPolicyQuery(),
					[]any{churnedAssetPolicy}},
			)
			for _, r := range reads {
				plan := queryPlan(t, store.writeDB, r.query, r.args...)
				assert.Contains(
					t,
					plan,
					"idx_asset_holding_asset_id (asset_id=?)",
					"%s does not seek the asset's holdings:\n%s",
					r.label,
					plan,
				)
				for _, line := range planLines(plan) {
					step := strings.TrimLeft(line, "|-` ")
					assert.False(t, strings.HasPrefix(step, "SCAN ") &&
						step != "SCAN holders",
						"%s scans a table:\n%s", r.label, plan)
				}
			}
		})
	}
}

// churnedSearch pages through the live holders of name with the asset-only
// search, limit rows per page, and checks the count against the pages.
func churnedSearch(
	t *testing.T,
	store *Store,
	name []byte,
	limit int,
	descending bool,
) []int64 {
	t.Helper()
	query := &models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		FilterByAsset:     true,
		AssetPolicyID:     churnedAssetPolicy,
		AssetName:         name,
		Limit:             limit,
		SkipAssets:        true,
	}
	count, err := store.CountUtxosByAddressWithOrdering(query, nil)
	require.NoError(t, err)
	got := []int64{}
	if descending {
		query.Descending = true
		for offset := 0; ; offset += limit {
			query.Offset = offset
			rows, err := store.GetUtxosByAddressWithOrdering(query, nil)
			require.NoError(t, err)
			for _, row := range rows {
				got = append(got, int64(row.Utxo.ID))
			}
			if len(rows) < limit {
				break
			}
		}
		require.Len(t, got, count)
		return got
	}
	for {
		rows, err := store.GetUtxosByAddressWithOrdering(query, nil)
		require.NoError(t, err)
		for _, row := range rows {
			got = append(got, int64(row.Utxo.ID))
		}
		if len(rows) < limit {
			break
		}
		last := rows[len(rows)-1]
		query.After = &models.UtxoOrderingCursor{
			Slot:       last.TxSlot,
			BlockIndex: last.TxBlockIndex,
			OutputIdx:  last.Utxo.OutputIdx,
			TxId:       last.Utxo.TxId,
		}
	}
	require.Len(t, got, count)
	return got
}

// The live asset reads answer exactly the live holders, in order and across
// pages, and follow a spend and its rollback.
func TestLiveAssetReadsAnswerLiveHolders(t *testing.T) {
	t.Parallel()
	store := newChurnedAssetStore(t, false)
	policy := lcommon.NewBlake2b224(churnedAssetPolicy)
	check := func(t *testing.T, live []int64) {
		t.Helper()
		liveTwo := []int64{}
		for _, id := range live {
			if id%3 == 0 {
				liveTwo = append(liveTwo, id)
			}
		}
		require.Equal(
			t,
			live,
			churnedSearch(t, store, churnedAssetName, 3, false),
		)
		require.Equal(t, live, churnedSearch(t, store, nil, 2, false))
		reversed := make([]int64, len(live))
		for i, id := range live {
			reversed[len(live)-1-i] = id
		}
		require.Equal(t, reversed,
			churnedSearch(t, store, churnedAssetName, 3, true))
		require.Equal(
			t,
			liveTwo,
			churnedSearch(t, store, []byte("two"), 1, false),
		)

		quantity, err := store.GetAssetQuantityByPolicyAndName(
			policy, churnedAssetName, nil,
		)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprint(5*len(live)), quantity.String())
		quantities, err := store.GetAssetQuantitiesByPolicyAndName(
			[]models.MintedAsset{
				{PolicyId: churnedAssetPolicy, Name: churnedAssetName},
				{PolicyId: churnedAssetPolicy, Name: []byte("two")},
			}, nil,
		)
		require.NoError(t, err)
		require.Equal(t,
			[]string{fmt.Sprint(5 * len(live)), fmt.Sprint(7 * len(liveTwo))},
			quantityStrings(quantities))

		utxos, err := store.GetUtxosByAssets(
			churnedAssetPolicy, churnedAssetName, nil,
		)
		require.NoError(t, err)
		ids := []int64{}
		for _, utxo := range utxos {
			ids = append(ids, int64(utxo.ID))
		}
		require.Equal(t, live, ids)

		wantTotals := map[string]int{}
		for _, id := range live {
			wantTotals[fmt.Sprintf("addr%d", id%3)] += 5
		}
		wantHolders := map[string]string{}
		for address, total := range wantTotals {
			wantHolders[address] = fmt.Sprint(total)
		}
		holders, total, err := store.GetAssetHolders(models.AssetHolderQuery{
			PolicyID: churnedAssetPolicy, AssetName: churnedAssetName,
			Limit: 10,
		}, nil)
		require.NoError(t, err)
		require.Equal(t, len(wantHolders), total)
		gotHolders := map[string]string{}
		for _, holder := range holders {
			gotHolders[string(holder.Address)] = holder.Quantity.String()
		}
		require.Equal(t, wantHolders, gotHolders)
	}
	live := churnedLiveIDs(churnedAssetName)
	require.Len(t, live, churnedAssetOutputs/churnedAssetLiveEvery)
	check(t, live)

	// Spending a live holder hides it; rolling the spend back shows it in
	// its place again.
	spent := live[2]
	ref := utxoIDAt(int(spent - 1))
	spendSlot := uint64(10 * churnedAssetOutputs)
	require.NoError(t, store.SetUtxoDeletedAtSlot(
		shelley.MustNewShelleyTransactionInput(
			hex.EncodeToString(ref.Hash), int(ref.Idx),
		), spendSlot, nil, nil,
	))
	check(t, append(append([]int64{}, live[:2]...), live[3:]...))
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(spendSlot-1, nil))
	// The rollback also restores every output spent after spendSlot-1,
	// which is none of the fixture's.
	check(t, live)
}

// holdingSpendCounts returns the number of holdings whose output has a spend
// row and the number of holdings of outputs that exist.
func holdingSpendCounts(t *testing.T, store *Store) (int, int) {
	t.Helper()
	var spent, total int
	require.NoError(t, store.writeDB.QueryRow(`
SELECT
    COALESCE(SUM(CASE WHEN NOT `+liveUtxoOf("h.utxo_id")+` THEN 1 END), 0),
    COUNT(*)
FROM asset_holding h JOIN utxo u ON u.id = h.utxo_id`,
	).Scan(&spent, &total))
	return spent, total
}

func liveHoldingAddress(
	t *testing.T,
	seed byte,
) (lcommon.Address, models.StakeCredentialRef) {
	t.Helper()
	payment := bytes.Repeat([]byte{seed}, 28)
	staking := bytes.Repeat([]byte{seed + 0x80}, 28)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		payment,
		staking,
	)
	require.NoError(t, err)
	return addr, models.NewStakeCredentialRef(0, staking)
}

var liveHoldingPolicy = bytes.Repeat([]byte{0xcd}, 28)

func liveHoldingTxID(seed byte) []byte { return bytes.Repeat([]byte{seed}, 32) }

// liveHoldingTx builds a transaction spending inputs and creating outputs
// outputs, each holding two assets of liveHoldingPolicy.
func liveHoldingTx(
	t *testing.T,
	seed byte,
	outputs int,
	inputs ...models.UtxoId,
) lcommon.Transaction {
	t.Helper()
	addr, _ := liveHoldingAddress(t, seed)
	outs := make([]lcommon.TransactionOutput, 0, outputs)
	for i := range outputs {
		out, err := mockledger.NewTransactionOutputBuilder().
			WithAddress(addr.String()).
			WithLovelace(2_000_000).
			WithAssets(
				mockledger.Asset{
					PolicyId: liveHoldingPolicy, AssetName: []byte("lp"),
					Amount: uint64(i + 1),
				},
				mockledger.Asset{
					PolicyId: liveHoldingPolicy, AssetName: []byte{seed},
					Amount: 1,
				},
			).
			Build()
		require.NoError(t, err)
		outs = append(outs, out)
	}
	ins := make([]lcommon.TransactionInput, 0, len(inputs))
	for _, ref := range inputs {
		in, err := mockledger.NewTransactionInputBuilder().
			WithTxId(ref.Hash).WithIndex(ref.Idx).Build()
		require.NoError(t, err)
		ins = append(ins, in)
	}
	if len(ins) == 0 {
		funding, err := mockledger.NewTransactionInputBuilder().
			WithTxId(bytes.Repeat([]byte{0xfe}, 32)).WithIndex(uint32(seed)).
			Build()
		require.NoError(t, err)
		ins = append(ins, funding)
	}
	tx, err := mockledger.NewTransactionBuilder().
		WithId(liveHoldingTxID(seed)).
		WithInputs(ins...).
		WithOutputs(outs...).
		WithValid(true).
		Build()
	require.NoError(t, err)
	return tx
}

func liveHoldingRef(seed byte, idx uint32) models.UtxoId {
	return models.UtxoId{Hash: liveHoldingTxID(seed), Idx: idx}
}

// Every write that changes an output's spend -- a spend by reference, one
// input or a batch, the batched and the bulk-load overlay writers, a direct
// spend, a rollback of a transaction or of every spend after a slot, an import
// of spent and re-imported outputs, and a rollback deleting outputs -- is seen
// by the holdings of the output: they are spent exactly while its spend row
// exists, and gone with the output.
func TestAssetHoldingSpendStateFollowsSpendRows(t *testing.T) {
	t.Parallel()
	setTx := func(t *testing.T, store *Store, tx lcommon.Transaction, slot uint64) {
		t.Helper()
		require.NoError(t, store.SetTransaction(
			tx, ocommon.Point{Slot: slot, Hash: tx.Hash().Bytes()},
			0, nil, false, nil, 0,
		))
	}
	{
		t.Run("per-row", func(t *testing.T) {
			t.Parallel()
			store := withAPIStorage(newMigratedSQLiteStore(t))
			setTx(t, store, liveHoldingTx(t, 0x10, 6), 10)
			spent, total := holdingSpendCounts(t, store)
			require.Equal(t, 12, total)
			require.Zero(t, spent)
			// One input, then a batch of two.
			setTx(
				t,
				store,
				liveHoldingTx(t, 0x20, 1, liveHoldingRef(0x10, 0)),
				20,
			)
			setTx(t, store, liveHoldingTx(t, 0x21, 1,
				liveHoldingRef(0x10, 1), liveHoldingRef(0x10, 2)), 21)
			spent, _ = holdingSpendCounts(t, store)
			require.Equal(t, 6, spent)

			require.NoError(t, store.DeleteTransactionsAfterSlot(20, nil))
			spent, _ = holdingSpendCounts(t, store)
			require.Equal(t, 2, spent)

			require.NoError(t, store.SetUtxosNotDeletedAfterSlot(15, nil))
			spent, _ = holdingSpendCounts(t, store)
			require.Zero(t, spent)

			require.NoError(t, store.SetUtxoDeletedAtSlot(
				shelley.MustNewShelleyTransactionInput(
					hex.EncodeToString(liveHoldingTxID(0x10)), 3,
				), 30, liveHoldingTxID(0x20), nil,
			))
			require.NoError(t, store.MarkUtxosDeletedAtSlot(nil,
				[]types.UtxoKey{{TxId: liveHoldingTxID(0x10), OutputIdx: 4}},
				31,
			))
			spent, _ = holdingSpendCounts(t, store)
			require.Equal(t, 4, spent)

			require.NoError(t, store.DeleteUtxosAfterSlot(5, nil))
			_, total = holdingSpendCounts(t, store)
			require.Zero(t, total)
		})
	}

	batched := func(
		t *testing.T,
		store *Store,
		apply func(types.Txn, types.MetadataBatchAccumulator, lcommon.Transaction, uint64),
	) {
		t.Helper()
		stage := func(txs []lcommon.Transaction, slots []uint64) {
			txn := store.Transaction(context.Background())
			acc := store.NewBatchAccumulator()
			for i, tx := range txs {
				apply(txn, acc, tx, slots[i])
			}
			require.NoError(t, store.FlushBatch(acc, txn))
			require.NoError(t, txn.Commit())
		}
		stage([]lcommon.Transaction{liveHoldingTx(t, 0x10, 6)}, []uint64{10})
		// Spends of the earlier batch's outputs, and an output created and
		// spent within one batch.
		stage([]lcommon.Transaction{
			liveHoldingTx(t, 0x20, 2, liveHoldingRef(0x10, 0)),
			liveHoldingTx(t, 0x21, 1,
				liveHoldingRef(0x10, 1), liveHoldingRef(0x10, 2),
				liveHoldingRef(0x20, 1)),
		}, []uint64{20, 21})
		spent, total := holdingSpendCounts(t, store)
		require.NotZero(t, spent)
		require.NotZero(t, total)
		require.NoError(t, store.SetUtxosNotDeletedAfterSlot(20, nil))
		// Only the slot-20 spend of 0x10#0 and its two holdings remain.
		spent, _ = holdingSpendCounts(t, store)
		require.Equal(t, 2, spent)
	}
	t.Run("batched", func(t *testing.T) {
		t.Parallel()
		store := withAPIStorage(newMigratedSQLiteStore(t))
		batched(t, store, func(
			txn types.Txn, acc types.MetadataBatchAccumulator,
			tx lcommon.Transaction, slot uint64,
		) {
			require.NoError(t, store.SetTransactionBatched(
				tx, ocommon.Point{Slot: slot, Hash: tx.Hash().Bytes()},
				0, nil, false, acc, txn, 0,
			))
		})
	})
	t.Run("historical overlay", func(t *testing.T) {
		t.Parallel()
		store := newAPIModeSQLiteStore(t, nil)
		batched(t, store, func(
			txn types.Txn, acc types.MetadataBatchAccumulator,
			tx lcommon.Transaction, slot uint64,
		) {
			require.NoError(t, store.SetTransactionBatchedHistorical(
				tx, ocommon.Point{Slot: slot, Hash: tx.Hash().Bytes()},
				0, nil, false, true, acc, txn, 0,
			))
		})
	})

	t.Run("import", func(t *testing.T) {
		t.Parallel()
		store := withAPIStorage(newMigratedSQLiteStore(t))
		addr, _ := liveHoldingAddress(t, 0x30)
		model := func(idx uint32, deletedSlot uint64) models.Utxo {
			return models.Utxo{
				TxId:        liveHoldingTxID(0x30),
				OutputIdx:   idx,
				PaymentKey:  addr.PaymentKeyHash().Bytes(),
				StakingKey:  addr.StakeKeyHash().Bytes(),
				Address:     []byte(addr.String()),
				AddedSlot:   10,
				DeletedSlot: deletedSlot,
				Amount:      2_000_000,
				Assets: []models.Asset{{
					PolicyId: liveHoldingPolicy, Name: []byte("lp"), Amount: 3,
				}},
			}
		}
		require.NoError(t, store.ImportUtxos(
			[]models.Utxo{model(0, 0), model(1, 40), model(2, 41)}, nil,
		))
		spent, total := holdingSpendCounts(t, store)
		require.Equal(t, 2, spent)
		require.Equal(t, 3, total)
		// A snapshot declaring the output live clears the stale spend.
		require.NoError(t, store.ImportUtxos(
			[]models.Utxo{model(1, 0)}, nil,
		))
		spent, _ = holdingSpendCounts(t, store)
		require.Equal(t, 1, spent)
	})
}
