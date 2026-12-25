package node

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/dingo/internal/indexer"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

var (
	planWhitespace = regexp.MustCompile(`\s+`)
	planScan       = regexp.MustCompile(`^SCAN (\S+)`)
	planDDL        = regexp.MustCompile(
		`(?i)^(open|pragma|begin|commit|savepoint|release|rollback|create|drop|alter|analyze|vacuum)\b`,
	)
)

var planAccess = regexp.MustCompile(`^(SCAN|SEARCH) (\S+)`)

// planHashTableAlias finds the alias a statement gives the transaction or
// block identity table.
var planHashTableAlias = regexp.MustCompile(
	`(?:"transaction"|\bblock_identity) (?:AS )?([a-z]{1,8})\b`,
)

// A replay that runs with the deferred indexes dropped must never read a
// table whose indexes the cycle drops by scanning it: the replay issues those
// reads at every epoch boundary or block, and a scan grows with the chain.
// The test replays the preview chain through the epoch engine, records every
// statement the IndexerDB's store prepared, and plans each one with the
// manifest dropped.
//
// An ordered read that stops after one row (an index scan under LIMIT 1) is
// a seek. Scans of aliased tables, of tables with no deferred index, and of
// the delegation tables a stake snapshot aggregates in full are not judged.
func TestReplayStatementsDoNotScanDeferredTables(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	guard := &dbtest.SQLRefusal{}
	idx, raw := newGuardedEquivalenceIndexer(t, consensus, guard)
	store, bf, d := deriveParts(t, idx)
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), bf, bf, d, 700,
	).WithDeferredIndexes(4000, 3000)
	guard.Record()
	require.NoError(t, w.CatchUp(context.Background()))
	require.NoError(
		t,
		idx.Metadata().(metadata.DeferredIndexManager).DropDeferredIndexes(),
	)

	deferredTables := map[string]bool{}
	for _, index := range deferred.Manifest {
		deferredTables[index.Table] = true
	}
	for _, index := range deferred.Retained {
		deferredTables[index.Table] = true
	}
	// A stake snapshot aggregates every account, so a pass over its delegation
	// tables is the algorithm, not a missing index.
	inherent := map[string]bool{
		"stake_delegation": true, "stake_registration": true,
		"stake_deregistration": true, "account": true,
	}

	seen := map[string]bool{}
	var scanned int
	for _, st := range guard.Statements() {
		key := planWhitespace.ReplaceAllString(strings.TrimSpace(st), " ")
		if i := strings.Index(key, " VALUES "); i >= 0 {
			key = key[:i]
		}
		// The live map is read once by a process that replays with the hash
		// indexes dropped, and reads the whole live set. The hash index drop
		// prunes block identities once per cycle, over the whole table.
		if seen[key] || planDDL.MatchString(key) ||
			strings.Contains(key, "name: GetLiveOutputs ") ||
			strings.Contains(key, "name: PruneBlockIdentities ") ||
			strings.Contains(key, " INSERT INTO ") ||
			strings.HasPrefix(key, "INSERT") {
			continue
		}
		seen[key] = true
		statement := strings.TrimSpace(st)
		args := make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = int64(15)
		}
		rows, err := raw.Query("EXPLAIN QUERY PLAN "+statement, args...)
		require.NoError(t, err, key)
		scanned++
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			m := planScan.FindStringSubmatch(detail)
			if m == nil || !deferredTables[m[1]] || inherent[m[1]] {
				continue
			}
			if strings.Contains(detail, " INDEX ") &&
				strings.Contains(key, "LIMIT 1") {
				continue
			}
			t.Errorf("%q scans %s with the manifest dropped:\n%s", detail, m[1], key)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	require.Greater(t, scanned, 50, "the replay issued too few statements")
}

// A catch-up that drops the hash indexes must not issue a statement that finds
// a transaction or block identity by hash: without the index it scans the
// table, or builds a temporary index over it, on every call. The writer keeps
// the manifest dropped until it reaches the tip, so the replay runs without the
// hash indexes throughout.
func TestReplayWithoutHashIndexesNeverScansForAHash(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	guard := &dbtest.SQLRefusal{}
	idx, raw := newGuardedEquivalenceIndexer(t, consensus, guard)
	store, bf, d := deriveParts(t, idx)
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), bf, bf, d, 700,
	).WithDeferredIndexes(1, 0)
	guard.Record()
	require.NoError(t, w.CatchUp(context.Background()))
	deferrer, ok := idx.Metadata().(metadata.HashIndexDeferrer)
	require.True(t, ok)
	require.NoError(t, deferrer.DropHashIndexesContext(context.Background()))

	var scanned int
	seen := map[string]bool{}
	for _, st := range guard.Statements() {
		statement := strings.TrimSpace(st)
		key := planWhitespace.ReplaceAllString(statement, " ")
		if i := strings.Index(key, " VALUES "); i >= 0 {
			key = key[:i]
		}
		if seen[key] || planDDL.MatchString(key) ||
			strings.HasPrefix(key, "INSERT") ||
			strings.Contains(key, " INSERT INTO ") ||
			strings.Contains(key, "name: GetLiveOutputs ") ||
			strings.Contains(key, "name: PruneBlockIdentities ") {
			continue
		}
		seen[key] = true
		// The names a plan may give the two tables: their own, and aliases.
		names := map[string]bool{"transaction": true, "block_identity": true}
		for _, m := range planHashTableAlias.FindAllStringSubmatch(key, -1) {
			names[m[1]] = true
		}
		args := make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = int64(15)
		}
		rows, err := raw.Query("EXPLAIN QUERY PLAN "+statement, args...)
		require.NoError(t, err, key)
		scanned++
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			m := planAccess.FindStringSubmatch(detail)
			if m != nil && names[m[2]] &&
				(m[1] == "SCAN" || strings.Contains(detail, " AUTOMATIC ")) {
				t.Errorf("%q with the hash indexes dropped:\n%s", detail, key)
			}
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	require.Greater(t, scanned, 50, "the replay issued too few statements")
}
