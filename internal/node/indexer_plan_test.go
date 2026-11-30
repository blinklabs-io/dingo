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
		if seen[key] || planDDL.MatchString(key) ||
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
