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
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// mintEvent is one asset_mint_burn row a listing test writes.
type mintEvent struct {
	policy  byte
	name    string
	slot    uint64
	txIndex uint32
}

// listingStatementRecorder keeps the text of every statement the store's database
// handle was asked to run.
type listingStatementRecorder struct {
	mu   sync.Mutex
	seen []string
}

func (r *listingStatementRecorder) CheckStatement(query string) error {
	r.mu.Lock()
	r.seen = append(r.seen, query)
	r.mu.Unlock()
	return nil
}

func (r *listingStatementRecorder) reset() {
	r.mu.Lock()
	r.seen = nil
	r.mu.Unlock()
}

func (r *listingStatementRecorder) statements() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

var mintedListingSequence atomic.Int64

// newMintedListingStore returns an API-mode store whose database handle
// records every statement it runs.
func newMintedListingStore(t *testing.T) (*Store, *listingStatementRecorder) {
	t.Helper()
	dsn := fmt.Sprintf(
		"file:minted_listing_%d?mode=memory&cache=shared",
		mintedListingSequence.Add(1),
	)
	seedMigratedSQLiteDSN(t, dsn)
	recorder := &listingStatementRecorder{}
	db, err := OpenGuardedDB("sqlite", dsn, "sqlite", false, recorder)
	require.NoError(t, err)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	store.storageMode = types.StorageModeAPI
	return store, recorder
}

// writeMintEvents writes events through the row batch writer, the path every
// block apply takes, one transaction hash per event.
func writeMintEvents(t *testing.T, store *Store, events []mintEvent) {
	t.Helper()
	// The transaction identity rows exist before the writer's transaction
	// opens, as they do when block apply names the transaction by row id.
	txIDs := make([]int64, len(events))
	for i, event := range events {
		txHash := make([]byte, 32)
		txHash[0] = byte(event.slot)
		txHash[1] = byte(event.slot >> 8)
		txHash[2] = byte(i)
		txHash[3] = byte(i >> 8)
		txIDs[i] = testutil.TransactionID(t, store.writeDB, txHash)
	}
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var rows rowBatch
	for i, event := range events {
		rows.add(
			assetMintBurnShape,
			txIDs[i],
			bytes.Repeat([]byte{event.policy}, 28),
			[]byte(event.name),
			event.slot,
			"1",
			event.txIndex,
		)
	}
	require.NoError(
		t, rows.flush(ctx, db, store, store.dialect.ParameterLimit()),
	)
	require.NoError(t, txn.Commit())
}

// mintedAssetKey names a listed asset as policy byte plus name.
func mintedAssetKeys(assets []models.MintedAsset) []string {
	out := make([]string, 0, len(assets))
	for _, asset := range assets {
		out = append(out, fmt.Sprintf("%02x:%s", asset.PolicyId[0], asset.Name))
	}
	return out
}

// expectedMintedOrder lists the distinct assets of events in the contract's
// order, computed from the events alone: first (slot, tx_index) position,
// then policy, then name.
func expectedMintedOrder(
	events []mintEvent,
	policy byte,
	descending bool,
) []string {
	type first struct {
		mintEvent
	}
	firsts := map[string]first{}
	for _, event := range events {
		if policy != 0 && event.policy != policy {
			continue
		}
		key := fmt.Sprintf("%02x:%s", event.policy, event.name)
		current, ok := firsts[key]
		if !ok || event.slot < current.slot ||
			(event.slot == current.slot && event.txIndex < current.txIndex) {
			firsts[key] = first{event}
		}
	}
	keys := make([]string, 0, len(firsts))
	for key := range firsts {
		keys = append(keys, key)
	}
	less := func(a, b string) bool {
		fa, fb := firsts[a], firsts[b]
		if fa.slot != fb.slot {
			return fa.slot < fb.slot
		}
		if fa.txIndex != fb.txIndex {
			return fa.txIndex < fb.txIndex
		}
		if fa.policy != fb.policy {
			return fa.policy < fb.policy
		}
		return fa.name < fb.name
	}
	sort.Slice(keys, func(i, j int) bool {
		if descending {
			return less(keys[j], keys[i])
		}
		return less(keys[i], keys[j])
	})
	return keys
}

// mintedListingEvents is a scenario with every ordering tie: several assets
// first minted by one transaction, one slot holding transactions at different
// indexes, an asset whose later event sits at a smaller transaction index than
// its first, the same name under two policies, and the empty name.
func mintedListingEvents() []mintEvent {
	return []mintEvent{
		{2, "a", 10, 0}, {1, "b", 10, 0}, {1, "a", 10, 0},
		{1, "c", 11, 3}, {3, "a", 11, 1}, {2, "b", 11, 1},
		{1, "c", 12, 0}, {3, "a", 9, 7},
		{4, "", 30, 0}, {1, "z", 40, 2}, {2, "z", 40, 2},
		{1, "z", 41, 0},
	}
}

// Every page of every listing variant must equal the order the contract
// defines, whichever statements produce it.
func TestListMintedAssetsMatchesContractOrder(t *testing.T) {
	t.Parallel()
	store, _ := newMintedListingStore(t)
	testListMintedAssetsMatchesContractOrder(t, store)
}

func testListMintedAssetsMatchesContractOrder(t *testing.T, store *Store) {
	t.Helper()
	events := mintedListingEvents()
	writeMintEvents(t, store, events)
	for _, policy := range []byte{0, 1, 2, 3} {
		var filter []byte
		if policy != 0 {
			filter = bytes.Repeat([]byte{policy}, 28)
		}
		for _, descending := range []bool{false, true} {
			want := expectedMintedOrder(events, policy, descending)
			all, err := store.ListMintedAssets(filter, 0, 0, descending, nil)
			require.NoError(t, err)
			require.Equal(t, want, mintedAssetKeys(all),
				"policy %d descending %t", policy, descending)
			count, err := store.CountMintedAssets(filter, nil)
			require.NoError(t, err)
			require.Equal(t, len(want), count)
			for offset := range len(want) {
				page, err := store.ListMintedAssets(
					filter, 2, offset, descending, nil,
				)
				require.NoError(t, err)
				end := min(offset+2, len(want))
				require.Equal(t, want[offset:end], mintedAssetKeys(page),
					"policy %d descending %t offset %d",
					policy, descending, offset)
			}
		}
	}
}

// A page must be read from the index that holds the listing order. Grouping
// the mint table on every request, or sorting its groups, makes the work
// proportional to every distinct minted asset rather than to the page.
func TestListMintedAssetsPlanReadsOnlyThePage(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store, recorder := newMintedListingStore(t)
	const assets, policies = 6000, 40
	events := make([]mintEvent, 0, assets*2)
	for i := range assets {
		events = append(events, mintEvent{
			policy:  byte(i%policies + 1),
			name:    fmt.Sprintf("n%05d", i),
			slot:    uint64(100 + i/3),
			txIndex: uint32(i % 3),
		})
	}
	for i := range assets {
		events = append(events, mintEvent{
			policy:  byte(i%policies + 1),
			name:    fmt.Sprintf("n%05d", i),
			slot:    uint64(100_000 + i),
			txIndex: 0,
		})
	}
	writeMintEvents(t, store, events)
	_, err := store.writeDB.Exec("ANALYZE")
	require.NoError(t, err)

	policy := bytes.Repeat([]byte{3}, 28)
	cases := []struct {
		label  string
		policy []byte
		run    func(t *testing.T, policy []byte) error
		args   func(policy []byte) []any
	}{
		{
			"list", nil,
			func(t *testing.T, p []byte) error {
				_, err := store.ListMintedAssets(p, 100, 2000, false, nil)
				return err
			},
			func(p []byte) []any { return []any{100, 2000} },
		},
		{
			"list descending", nil,
			func(t *testing.T, p []byte) error {
				_, err := store.ListMintedAssets(p, 100, 2000, true, nil)
				return err
			},
			func(p []byte) []any { return []any{100, 2000} },
		},
		{
			"list by policy", policy,
			func(t *testing.T, p []byte) error {
				_, err := store.ListMintedAssets(p, 50, 20, false, nil)
				return err
			},
			func(p []byte) []any { return []any{p, 50, 20} },
		},
		{
			"list by policy descending", policy,
			func(t *testing.T, p []byte) error {
				_, err := store.ListMintedAssets(p, 50, 20, true, nil)
				return err
			},
			func(p []byte) []any { return []any{p, 50, 20} },
		},
		{
			"count", nil,
			func(t *testing.T, p []byte) error {
				_, err := store.CountMintedAssets(p, nil)
				return err
			},
			func(p []byte) []any { return nil },
		},
		{
			"count by policy", policy,
			func(t *testing.T, p []byte) error {
				_, err := store.CountMintedAssets(p, nil)
				return err
			},
			func(p []byte) []any { return []any{p} },
		},
	}
	for _, c := range cases {
		recorder.reset()
		require.NoError(t, c.run(t, c.policy), c.label)
		var queries []string
		for _, statement := range recorder.statements() {
			if strings.Contains(statement, "asset_mint_burn") ||
				strings.Contains(statement, "minted_asset") {
				queries = append(queries, statement)
			}
		}
		require.Len(t, queries, 1, "%s ran %v", c.label, queries)
		plan := queryPlan(t, store.writeDB, queries[0], c.args(c.policy)...)
		require.NotContains(t, plan, "asset_mint_burn",
			"%s reads the mint history table:\n%s", c.label, plan)
		require.NotContains(t, plan, "TEMP B-TREE",
			"%s sorts or groups through a temporary tree:\n%s", c.label, plan)
		if strings.HasPrefix(c.label, "list") {
			require.Contains(t, plan, "COVERING INDEX",
				"%s is not read from a covering index:\n%s", c.label, plan)
		}
	}
}

func storedMintedAssets(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT policy_id, name, first_slot, first_tx_index
FROM minted_asset ORDER BY first_slot, first_tx_index, policy_id, name`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var out []string
	for rows.Next() {
		var policy, name []byte
		var slot, txIndex int64
		require.NoError(t, rows.Scan(&policy, &name, &slot, &txIndex))
		out = append(out, fmt.Sprintf("%02x:%s@%d.%d", policy[0], name, slot, txIndex))
	}
	require.NoError(t, rows.Err())
	return out
}

// The summary keeps the earliest (slot, tx_index) of an asset whatever the
// order its events are written in, collapses one asset repeated inside a
// single statement, and stays put when the same event is written again.
func TestMintedAssetSummaryKeepsEarliestEvent(t *testing.T) {
	t.Parallel()
	store, _ := newMintedListingStore(t)
	testMintedAssetSummaryKeepsEarliestEvent(t, store)
}

func testMintedAssetSummaryKeepsEarliestEvent(t *testing.T, store *Store) {
	t.Helper()
	writeMintEvents(t, store, []mintEvent{
		{1, "a", 20, 5}, {1, "a", 20, 2}, {1, "a", 30, 0},
		{2, "a", 7, 4},
	})
	require.Equal(t,
		[]string{"02:a@7.4", "01:a@20.2"}, storedMintedAssets(t, store.writeDB))

	// Earlier events arrive later: replay, or a block applied out of order.
	writeMintEvents(t, store, []mintEvent{
		{1, "a", 20, 1}, {1, "a", 19, 9}, {2, "a", 7, 4}, {2, "a", 8, 0},
	})
	require.Equal(t,
		[]string{"02:a@7.4", "01:a@19.9"}, storedMintedAssets(t, store.writeDB))

	// Same slot, larger index, and a later slot, change nothing.
	writeMintEvents(t, store, []mintEvent{{1, "a", 19, 10}, {1, "a", 50, 0}})
	require.Equal(t,
		[]string{"02:a@7.4", "01:a@19.9"}, storedMintedAssets(t, store.writeDB))
}

// A rollback removes the assets first minted after the rollback slot and
// leaves the rest, including assets whose later events it deleted.
func TestRollbackRepairsMintedAssetSummary(t *testing.T) {
	t.Parallel()
	store, _ := newMintedListingStore(t)
	testRollbackRepairsMintedAssetSummary(t, store)
}

func testRollbackRepairsMintedAssetSummary(t *testing.T, store *Store) {
	t.Helper()
	events := []mintEvent{
		{1, "a", 10, 0}, {1, "a", 30, 0},
		{2, "b", 20, 0},
		{3, "c", 30, 0}, {3, "d", 31, 2},
		{1, "e", 25, 1}, {1, "e", 40, 0},
	}
	writeMintEvents(t, store, events)
	require.NoError(t, store.DeleteTransactionsAfterSlot(25, nil))

	kept := []mintEvent{{1, "a", 10, 0}, {2, "b", 20, 0}, {1, "e", 25, 1}}
	got, err := store.ListMintedAssets(nil, 0, 0, false, nil)
	require.NoError(t, err)
	require.Equal(t,
		expectedMintedOrder(kept, 0, false), mintedAssetKeys(got))
	count, err := store.CountMintedAssets(nil, nil)
	require.NoError(t, err)
	require.Equal(t, 3, count)
	// The assets that lost every event are gone from the summary rows too.
	require.Equal(t, 3, len(storedMintedAssets(t, store.writeDB)))

	// Re-applying the rolled-back blocks restores them.
	writeMintEvents(t, store, events[3:5])
	count, err = store.CountMintedAssets(nil, nil)
	require.NoError(t, err)
	require.Equal(t, 5, count)
}

// mintedAssetSummaryScenarios are the backend-independent listing scenarios
// the dialect integration tests run against PostgreSQL and MySQL.
func mintedAssetSummaryScenarios() map[string]func(*testing.T, *Store) {
	return map[string]func(*testing.T, *Store){
		"contract order":   testListMintedAssetsMatchesContractOrder,
		"earliest event":   testMintedAssetSummaryKeepsEarliestEvent,
		"rollback repairs": testRollbackRepairsMintedAssetSummary,
	}
}
