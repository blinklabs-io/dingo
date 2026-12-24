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
	"encoding/hex"
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// seedOrderingAssets writes asset rows over the first rows of
// seedStakeRefLookupUtxos: row ids are 1-based, and id 1 (i=0) and id 98
// (i=97) are already spent there.
//
//	policy A: ids 5 (two names), 7, 98 (spent)
//	policy B: id 200
func seedOrderingAssets(t *testing.T, store *Store) {
	t.Helper()
	for _, a := range []struct {
		utxoID int
		policy byte
		name   string
	}{
		{5, 0xaa, "one"},
		{5, 0xaa, "two"},
		{7, 0xaa, "one"},
		{98, 0xaa, "one"},
		{200, 0xbb, "one"},
	} {
		testutil.InsertAssetHolding(
			t, store.writeDB, int64(a.utxoID), []byte{a.policy},
			[]byte(a.name), "1",
		)
	}
}

// An asset-only filter has no address to narrow the live UTxO set, so the
// statement must start from the asset rows of the policy and look UTxOs up by
// primary key. Starting from utxo probes asset once per live UTxO, a cost
// that does not depend on how many UTxOs hold the policy.
func TestUtxoOrderingAssetOnlyFilterDrivesFromAsset(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedStakeRefLookupUtxos(t, store, 2_000, 256)
	seedOrderingAssets(t, store)

	query := &models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		FilterByAsset:     true,
		AssetPolicyID:     []byte{0xaa},
	}
	statement, args, err := countUtxosOrderingStatement(
		query, utxoOrderingCrossJoin("sqlite", query),
	)
	require.NoError(t, err)
	plan := queryPlan(t, store.writeDB, statement, args...)
	require.NotContains(t, plan, "EXISTS", plan)
	require.Contains(t, plan, "SEARCH h USING", plan)
	require.Contains(
		t, plan, "SEARCH utxo USING INTEGER PRIMARY KEY", plan,
	)
}

// Several asset alternatives must drive from the holdings too, rather than
// probing them once per live UTxO.
func TestUtxoOrderingAnyAssetFilterDrivesFromAsset(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedStakeRefLookupUtxos(t, store, 2_000, 256)
	seedOrderingAssets(t, store)

	query := &models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		AnyAsset: []models.UtxoAssetPattern{
			{PolicyID: []byte{0xaa}, Name: []byte("one")},
			{PolicyID: []byte{0xbb}},
		},
	}
	statement, args, err := countUtxosOrderingStatement(
		query, utxoOrderingCrossJoin("sqlite", query),
	)
	require.NoError(t, err)
	plan := queryPlan(t, store.writeDB, statement, args...)
	require.NotContains(t, plan, "EXISTS", plan)
	require.Contains(t, plan, "SEARCH h USING", plan)
	require.Contains(
		t, plan, "SEARCH utxo USING INTEGER PRIMARY KEY", plan,
	)
	require.NotContains(t, plan, "SCAN i", plan)
}

// A name searched under every policy resolves to its identities through
// idx_asset_identity_name and drives from their holdings rather than reading
// every live UTxO. A search for any native asset reads the creation order
// instead (TestUtxoOrderingUnselectivePageReadsCreationOrder).
func TestUtxoOrderingAssetWithoutPolicyDrivesFromAsset(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedStakeRefLookupUtxos(t, store, 2_000, 256)
	seedOrderingAssets(t, store)

	for name, test := range map[string]struct {
		patterns []models.UtxoAssetPattern
		want     []string
	}{
		"name": {
			patterns: []models.UtxoAssetPattern{{Name: []byte("one")}},
			want: []string{
				"SEARCH i USING COVERING INDEX idx_asset_identity_name",
				"SEARCH h USING",
			},
		},
		"name or policy": {
			patterns: []models.UtxoAssetPattern{
				{Name: []byte("two")}, {PolicyID: []byte{0xbb}},
			},
			want: []string{"idx_asset_identity_name", "SEARCH h USING"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			query := &models.UtxoWithOrderingQuery{
				MatchAllAddresses: true,
				AnyAsset:          test.patterns,
			}
			statement, args, err := countUtxosOrderingStatement(
				query, utxoOrderingCrossJoin("sqlite", query),
			)
			require.NoError(t, err)
			plan := queryPlan(t, store.writeDB, statement, args...)
			for _, step := range test.want {
				require.Contains(t, plan, step, plan)
			}
			require.NotContains(t, plan, "SCAN utxo", plan)
			require.NotContains(t, plan, "SCAN i", plan)
			require.Contains(
				t, plan, "SEARCH utxo USING INTEGER PRIMARY KEY", plan,
			)
		})
	}
}

// A page of every live output, or of every output holding any native asset,
// has nothing selective to drive from, so it must read the stored creation
// position in order and stop at the limit. Driving from the holdings, or
// sorting by the producer's position, reads every holder or every live output
// before the first row.
func TestUtxoOrderingUnselectivePageReadsCreationOrder(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedStakeRefLookupUtxos(t, store, 2_000, 256)
	seedOrderingAssets(t, store)

	for name, anyAsset := range map[string][]models.UtxoAssetPattern{
		"every output":      nil,
		"any asset":         {{}},
		"any asset or name": {{Name: []byte("two")}, {}},
	} {
		for _, after := range []*models.UtxoOrderingCursor{
			nil, {Slot: 1_000, TxId: []byte{1}},
		} {
			t.Run(fmt.Sprintf("%s after=%v", name, after != nil), func(t *testing.T) {
				query := &models.UtxoWithOrderingQuery{
					MatchAllAddresses: true,
					AnyAsset:          anyAsset,
					After:             after,
					Limit:             10,
				}
				from, predicate, args, err := utxoOrderingClauses(
					query, utxoOrderingCrossJoin("sqlite", query),
				)
				require.NoError(t, err)
				statement, args := utxoOrderingStatement(
					query, from, predicate, args, int64(1),
				)
				plan := queryPlan(t, store.writeDB, statement, args...)
				require.Contains(t, plan, "idx_utxo_created_position", plan)
				require.NotContains(t, plan, "TEMP B-TREE", plan)
				require.NotContains(t, plan, "SCAN h", plan)
				if after != nil {
					require.Contains(t, plan, "(created_slot>?)", plan)
				}
			})
		}
	}
}

// The stored creation position must page exactly as the producer's position:
// the same rows in the same order with the same cursors, resuming from a
// cursor across slots. An any-asset page (stored order) and the equivalent
// any-of-policies page (producer order) see the same holders, and every live
// output pages in ascending position.
func TestUtxoOrderingStoredPositionPagesAsProducerPosition(t *testing.T) {
	t.Parallel()
	store := withAPIStorage(newMigratedSQLiteStore(t))
	policy := func(b byte) lcommon.Blake2b224 {
		var p lcommon.Blake2b224
		p[0] = b
		return p
	}
	output := func(policyByte byte) *mary.MaryTransactionOutput {
		out := &mary.MaryTransactionOutput{
			OutputAmount: mary.MaryTransactionOutputValue{Amount: 1_000_000},
		}
		if policyByte != 0 {
			multiAsset := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](
				map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
					policy(policyByte): {cbor.NewByteString([]byte("a")): big.NewInt(1)},
				},
			)
			out.OutputAmount.Assets = &multiAsset
		}
		return out
	}
	// Slots out of insertion order, so the page order is the position and
	// not the row id; two outputs share slot 30.
	type seed struct {
		slot   uint64
		idx    int
		policy byte
	}
	seeds := []seed{
		{50, 0, 0xaa}, {10, 0, 0}, {30, 1, 0xbb}, {30, 0, 0xaa},
		{20, 0, 0xbb}, {40, 0, 0}, {60, 0, 0xaa},
	}
	var utxos []models.UtxoSlot
	for i, sd := range seeds {
		utxos = append(utxos, models.UtxoSlot{
			Utxo: ledger.Utxo{
				Id: shelley.MustNewShelleyTransactionInput(
					fmt.Sprintf("%064x", i+1), sd.idx,
				),
				Output: output(sd.policy),
			},
			Slot: sd.slot,
		})
	}
	require.NoError(t, store.AddUtxos(utxos, nil))

	page := func(query models.UtxoWithOrderingQuery) ([]uint64, []models.UtxoOrderingCursor) {
		var slots []uint64
		var cursors []models.UtxoOrderingCursor
		query.Limit = 2
		for pages := 0; pages <= len(seeds); pages++ {
			rows, err := store.GetUtxosByAddressWithOrdering(&query, nil)
			require.NoError(t, err)
			for _, row := range rows {
				slots = append(slots, row.TxSlot)
				cursors = append(cursors, models.UtxoOrderingCursor{
					Slot: row.TxSlot, BlockIndex: row.TxBlockIndex,
					OutputIdx: row.OutputIdx, TxId: row.TxId,
				})
			}
			if len(rows) < query.Limit {
				return slots, cursors
			}
			query.After = &cursors[len(cursors)-1]
		}
		t.Fatal("paging did not end")
		return nil, nil
	}

	anySlots, anyCursors := page(models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		AnyAsset:          []models.UtxoAssetPattern{{}},
	})
	policySlots, policyCursors := page(models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		AnyAsset: []models.UtxoAssetPattern{
			{PolicyID: policy(0xaa).Bytes()}, {PolicyID: policy(0xbb).Bytes()},
		},
	})
	require.Equal(t, []uint64{20, 30, 30, 50, 60}, anySlots)
	require.Equal(t, policySlots, anySlots)
	require.Equal(t, policyCursors, anyCursors)

	allSlots, allCursors := page(models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
	})
	require.Equal(t, []uint64{10, 20, 30, 30, 40, 50, 60}, allSlots)
	require.Equal(t, uint32(0), allCursors[2].OutputIdx)
	require.Equal(t, uint32(1), allCursors[3].OutputIdx)
}

// testUtxoOrderingAssetFilter checks the asset-only filter's results on
// store's backend: a UTxO holding several names of the policy counts once, a
// spent UTxO never matches, and a name narrows the match.
func testUtxoOrderingAssetFilter(t *testing.T, store *Store) {
	t.Helper()
	policy := func(b byte) lcommon.Blake2b224 {
		var p lcommon.Blake2b224
		p[0] = b
		return p
	}
	type holding struct {
		policy byte
		name   string
	}
	output := func(held ...holding) *mary.MaryTransactionOutput {
		assets := map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{}
		for _, h := range held {
			if assets[policy(h.policy)] == nil {
				assets[policy(h.policy)] = map[cbor.ByteString]lcommon.MultiAssetTypeOutput{}
			}
			assets[policy(h.policy)][cbor.NewByteString([]byte(h.name))] = big.NewInt(1)
		}
		out := &mary.MaryTransactionOutput{
			OutputAmount: mary.MaryTransactionOutputValue{Amount: 1_000_000},
		}
		if len(held) > 0 {
			multiAsset := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](assets)
			out.OutputAmount.Assets = &multiAsset
		}
		return out
	}
	txHash := func(i int) string {
		return fmt.Sprintf("%064x", i)
	}
	outputs := []*mary.MaryTransactionOutput{
		output(holding{0xaa, "one"}, holding{0xaa, "two"}), // 1
		output(holding{0xaa, "one"}),                       // 2
		output(holding{0xaa, "one"}),                       // 3, spent below
		output(holding{0xbb, "one"}),                       // 4
		output(),                                           // 5
	}
	var utxos []models.UtxoSlot
	for i, out := range outputs {
		utxos = append(utxos, models.UtxoSlot{
			Utxo: ledger.Utxo{
				Id:     shelley.MustNewShelleyTransactionInput(txHash(i+1), 0),
				Output: out,
			},
			Slot: 1,
		})
	}
	require.NoError(t, store.AddUtxos(utxos, nil))
	_, err := store.writeDB.Exec(
		store.dialect.Rebind(
			"INSERT INTO utxo_spend (utxo_id, slot) SELECT id, 9 FROM utxo "+
				"WHERE tx_id = (SELECT id FROM "+
				store.dialect.QuoteIdentifier("transaction")+" WHERE hash = ?)",
		),
		mustDecodeHex(t, txHash(3)),
	)
	require.NoError(t, err)

	anyOf := func(held ...holding) []models.UtxoAssetPattern {
		var out []models.UtxoAssetPattern
		for _, h := range held {
			p := models.UtxoAssetPattern{PolicyID: policy(h.policy).Bytes()}
			if h.name != "" {
				p.Name = []byte(h.name)
			}
			out = append(out, p)
		}
		return out
	}
	for _, test := range []struct {
		name   string
		policy byte
		asset  []byte
		any    []models.UtxoAssetPattern
		want   []int
	}{
		{name: "policy", policy: 0xaa, want: []int{1, 2}},
		{name: "policy and name", policy: 0xaa, asset: []byte("one"), want: []int{1, 2}},
		{name: "other name", policy: 0xaa, asset: []byte("two"), want: []int{1}},
		{name: "other policy", policy: 0xbb, want: []int{4}},
		{name: "absent policy", policy: 0xcc, want: []int{}},
		{
			name: "any of two policies",
			any:  anyOf(holding{0xaa, ""}, holding{0xbb, ""}),
			want: []int{1, 2, 4},
		},
		{
			name: "any of a name and a policy",
			any:  anyOf(holding{0xaa, "two"}, holding{0xbb, ""}),
			want: []int{1, 4},
		},
		{
			name: "any of absent policies",
			any:  anyOf(holding{0xcc, ""}, holding{0xaa, "three"}),
			want: []int{},
		},
		{
			name: "name under any policy",
			any:  []models.UtxoAssetPattern{{Name: []byte("one")}},
			want: []int{1, 2, 4},
		},
		{
			name: "other name under any policy",
			any:  []models.UtxoAssetPattern{{Name: []byte("two")}},
			want: []int{1},
		},
		{
			name: "absent name under any policy",
			any:  []models.UtxoAssetPattern{{Name: []byte("three")}},
			want: []int{},
		},
		{
			name: "any asset",
			any:  []models.UtxoAssetPattern{{}},
			want: []int{1, 2, 4},
		},
		{
			name: "any asset or a name",
			any: []models.UtxoAssetPattern{
				{Name: []byte("two")}, {},
			},
			want: []int{1, 2, 4},
		},
		{
			name: "name or policy",
			any: []models.UtxoAssetPattern{
				{Name: []byte("two")}, {PolicyID: policy(0xbb).Bytes()},
			},
			want: []int{1, 4},
		},
		{
			name:   "policy and any asset",
			policy: 0xbb,
			any:    []models.UtxoAssetPattern{{}},
			want:   []int{4},
		},
		{
			name:   "policy and any of",
			policy: 0xaa,
			any:    anyOf(holding{0xaa, "two"}, holding{0xbb, ""}),
			want:   []int{1},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			query := &models.UtxoWithOrderingQuery{
				MatchAllAddresses: true,
				FilterByAsset:     test.policy != 0,
				AssetName:         test.asset,
				AnyAsset:          test.any,
			}
			if test.policy != 0 {
				query.AssetPolicyID = policy(test.policy).Bytes()
			}
			count, err := store.CountUtxosByAddressWithOrdering(query, nil)
			require.NoError(t, err)
			require.Equal(t, len(test.want), count)

			rows, err := store.GetUtxosByAddressWithOrdering(query, nil)
			require.NoError(t, err)
			got := []int{}
			for _, row := range rows {
				for i := range outputs {
					if bytes.Equal(row.TxId, mustDecodeHex(t, txHash(i+1))) {
						got = append(got, i+1)
					}
				}
			}
			require.ElementsMatch(t, test.want, got)

			// Pages of one item resume from the cursor and visit each
			// match once.
			paged := []int{}
			query.Limit = 1
			for pages := 0; ; pages++ {
				require.Less(t, pages, len(outputs)+1, "paging did not end")
				rows, err := store.GetUtxosByAddressWithOrdering(query, nil)
				require.NoError(t, err)
				if len(rows) == 0 {
					break
				}
				row := rows[0]
				for i := range outputs {
					if bytes.Equal(row.TxId, mustDecodeHex(t, txHash(i+1))) {
						paged = append(paged, i+1)
					}
				}
				query.After = &models.UtxoOrderingCursor{
					Slot: row.TxSlot, BlockIndex: row.TxBlockIndex,
					OutputIdx: row.OutputIdx, TxId: row.TxId,
				}
			}
			require.ElementsMatch(t, test.want, paged)
		})
	}
}

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func TestUtxoOrderingAssetFilterResultsSQLite(t *testing.T) {
	t.Parallel()
	testUtxoOrderingAssetFilter(t, withAPIStorage(newMigratedSQLiteStore(t)))
}

// With an address filter the live set is already narrowed, so the asset
// filter stays a per-row check against it; both filters must still apply.
func TestUtxoOrderingAddressAndAssetFilterResults(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedStakeRefLookupUtxos(t, store, 2_000, 256)
	seedOrderingAssets(t, store)

	// Row id n was seeded with staking credential (n-1) % 256 in the low
	// bytes of a 28-byte key.
	delegation := func(cred int) models.UtxoAddressPattern {
		key := make([]byte, 28)
		key[1], key[2] = byte(cred>>8), byte(cred)
		return models.UtxoAddressPattern{DelegationPart: key}
	}
	for _, test := range []struct {
		name     string
		cred     int
		policy   byte
		anyOf    bool
		asset    string
		anyAsset bool
		want     []int
	}{
		{name: "address holds asset", cred: 4, policy: 0xaa, want: []int{5}},
		{name: "address lacks asset", cred: 4, policy: 0xbb, want: []int{}},
		{name: "other address", cred: 199, policy: 0xbb, want: []int{200}},
		{name: "address holds any asset", cred: 4, anyOf: true, want: []int{5}},
		{name: "other address holds any asset", cred: 199, anyOf: true, want: []int{200}},
		{name: "address holds no asset", cred: 5, anyOf: true, want: []int{}},
		{name: "address holds a name", cred: 4, asset: "two", want: []int{5}},
		{name: "address lacks a name", cred: 6, asset: "two", want: []int{}},
		{name: "address holds any asset at all", cred: 6, anyAsset: true, want: []int{7}},
		{name: "address holds no asset at all", cred: 5, anyAsset: true, want: []int{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			query := &models.UtxoWithOrderingQuery{
				AddressPatterns: []models.UtxoAddressPattern{
					delegation(test.cred),
				},
			}
			switch {
			case test.anyOf:
				query.AnyAsset = []models.UtxoAssetPattern{
					{PolicyID: []byte{0xaa}}, {PolicyID: []byte{0xbb}},
				}
			case test.asset != "":
				query.AnyAsset = []models.UtxoAssetPattern{
					{Name: []byte(test.asset)},
				}
			case test.anyAsset:
				query.AnyAsset = []models.UtxoAssetPattern{{}}
			default:
				query.FilterByAsset = true
				query.AssetPolicyID = []byte{test.policy}
			}
			count, err := store.CountUtxosByAddressWithOrdering(query, nil)
			require.NoError(t, err)
			require.Equal(t, len(test.want), count)

			rows, err := store.GetUtxosByAddressWithOrdering(query, nil)
			require.NoError(t, err)
			got := []int{}
			for _, row := range rows {
				got = append(got, int(row.Utxo.ID))
			}
			require.ElementsMatch(t, test.want, got)
		})
	}
}
