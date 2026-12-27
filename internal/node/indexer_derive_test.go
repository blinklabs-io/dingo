package node

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/indexer"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

// factTableNames are the tables of ledger-derived facts the IndexerDB holds.
func factTableNames() []string {
	var names []string
	for _, ft := range metadata.FactTables {
		names = append(names, ft.Name)
	}
	names = append(names, "account_reward_delta")
	sort.Strings(names)
	return names
}

var (
	boundaryCol = regexp.MustCompile(`\|boundary_slot=(\d+)\|`)
	potsRewards = regexp.MustCompile(`\|rewards=\d+\|`)
)

// factDump returns the fact tables' rows. A reward round whose boundary the
// chain has not reached is left out, and so is the reward pot of the epoch the
// chain ends in: the ledger computes both ahead of the boundary, in a
// background job, and the IndexerDB derives them when it crosses it.
func factDump(
	t *testing.T,
	idx *database.Database,
	raw *sql.DB,
) map[string][]string {
	t.Helper()
	dump := dumpNamedTables(t, raw, factTableNames())
	dump["reward_stake_input"] = rewardStakeInputLines(t, idx, raw)
	var last uint64
	for _, l := range dump["epoch_summary"] {
		if m := boundaryCol.FindStringSubmatch(l); m != nil {
			n, err := strconv.ParseUint(m[1], 10, 64)
			require.NoError(t, err)
			last = max(last, n)
		}
	}
	for _, table := range []string{
		"reward_pool_output", "reward_account_output",
	} {
		var kept []string
		for _, l := range dump[table] {
			m := boundaryCol.FindStringSubmatch(l)
			n, _ := strconv.ParseUint(m[1], 10, 64)
			if n <= last {
				kept = append(kept, l)
			}
		}
		dump[table] = kept
	}
	for i, l := range dump["reward_ada_pots"] {
		if strings.Contains(l, "captured_slot="+strconv.FormatUint(last, 10)+"|") {
			dump["reward_ada_pots"][i] = potsRewards.ReplaceAllString(l, "|rewards=-|")
		}
	}
	sort.Strings(dump["reward_ada_pots"])
	return dump
}

// rewardStakeInputLines renders every captured epoch's stake inputs as the
// store reads them, so an epoch kept as changed-credential spans compares
// equal to the same inputs kept as full rows.
func rewardStakeInputLines(
	t *testing.T,
	idx *database.Database,
	raw *sql.DB,
) []string {
	t.Helper()
	rows, err := raw.Query(
		"SELECT epoch FROM reward_stake_input_epoch " +
			"UNION SELECT epoch FROM reward_stake_input",
	)
	require.NoError(t, err)
	var epochs []uint64
	for rows.Next() {
		var e uint64
		require.NoError(t, rows.Scan(&e))
		epochs = append(epochs, e)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	b := func(v bool) int {
		if v {
			return 1
		}
		return 0
	}
	var lines []string
	for _, e := range epochs {
		inputs, err := idx.Metadata().GetRewardStakeInputs(e, nil)
		require.NoError(t, err)
		for _, in := range inputs {
			lines = append(lines, fmt.Sprintf(
				"pool_key_hash=%v|staking_key=%v|epoch=%d|credential_tag=%d|"+
					"stake=%d|owner=%d|registered=%d|captured_slot=%d|"+
					"boundary_slot=%d|",
				in.PoolKeyHash, in.StakingKey, in.Epoch, in.CredentialTag,
				uint64(in.Stake), b(in.Owner), b(in.Registered),
				in.CapturedSlot, in.BoundarySlot,
			))
		}
	}
	sort.Strings(lines)
	return lines
}

func renderFacts(t *testing.T, dump map[string][]string) string {
	t.Helper()
	var sb strings.Builder
	for _, n := range factTableNames() {
		for _, l := range dump[n] {
			sb.WriteString(n + "\t" + l + "\n")
		}
	}
	return sb.String()
}

// deriveParts are the store, block indexer and deriver of a node's writer over
// idx, with no ledger beside it.
func deriveParts(
	t testing.TB,
	idx *database.Database,
) (*indexerdb.Store, *Backfill, *indexer.Deriver) {
	t.Helper()
	return deriveInactivityParts(t, idx, 0)
}

// deriveInactivityParts is deriveParts with CIP-0163 delegator inactivity on
// and the given window in epochs, or off for a zero window.
func deriveInactivityParts(
	t testing.TB,
	idx *database.Database,
	window uint64,
) (*indexerdb.Store, *Backfill, *indexer.Deriver) {
	t.Helper()
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	store, err := indexerdb.NewStore(idx, idx, 10)
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bf := NewBackfill(idx, nodeCfg, logger)
	bf.SetDelegatorInactivityEnabled(window > 0)
	bf.SetDelegatorInactivityWindow(window)
	d, err := indexer.NewDeriver(idx, indexer.DeriveConfig{
		Logger: logger, NodeConfig: nodeCfg,
		DelegatorInactivityEnabled: window > 0,
		DelegatorInactivity:        window,
	})
	require.NoError(t, err)
	return store, bf, d
}

// deriveWriterOver is a writer reading src: block rows come from replaying
// the blocks, and every ledger fact from crossing the epoch boundaries through
// the epoch engine.
func deriveWriterOver(
	store *indexerdb.Store,
	src indexer.ChainSource,
	bi indexer.BlockIndexer,
	bf *Backfill,
	d *indexer.Deriver,
	batch int,
) *indexer.Writer {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return indexer.NewWriter(store, src, bi, logger, batch).
		WithDeriver(d).WithGenesisSeed(bf.SeedGenesis)
}

func deriveWriter(
	t testing.TB,
	consensus, idx *database.Database,
) (*indexer.Writer, *indexerdb.Store) {
	t.Helper()
	store, bf, d := deriveParts(t, idx)
	return deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), bf, bf, d, 700,
	), store
}

// readGolden returns the rows the ledger computed for the fixture chain.
func readGolden(t *testing.T) map[string][]string {
	t.Helper()
	golden, err := os.ReadFile("testdata/preview_facts.golden")
	require.NoError(t, err)
	want := map[string][]string{}
	for l := range strings.SplitSeq(strings.TrimSuffix(string(golden), "\n"), "\n") {
		table, row, _ := strings.Cut(l, "\t")
		want[table] = append(want[table], row)
	}
	for _, rows := range want {
		sort.Strings(rows)
	}
	return want
}

func requireGoldenFacts(t *testing.T, idx *database.Database, raw *sql.DB) {
	t.Helper()
	want, got := readGolden(t), factDump(t, idx, raw)
	for _, n := range factTableNames() {
		if len(want[n]) == 0 && len(got[n]) == 0 {
			continue
		}
		require.Equal(t, want[n], got[n], "table %s", n)
	}
}

// The facts the IndexerDB derives by replaying the preview chain equal the
// rows the ledger computed for it, recorded in the golden file: epochs and
// summaries, pool stake snapshots, ADA pots, reward inputs and outputs, credit
// rounds, network state and protocol parameters.
func TestDerivedFactsEqualTheLedgers(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	w, _ := deriveWriter(t, consensus, idx)
	require.NoError(t, w.CatchUp(context.Background()))

	requireGoldenFacts(t, idx, raw)
}

// missingProbe records how many manifest indexes were missing at each
// IndexBlocks call.
type missingProbe struct {
	*Backfill
	idx     *database.Database
	missing []int
}

func (p *missingProbe) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	names, err := p.idx.Metadata().(metadata.MissingDeferredIndexLister).
		MissingDeferredIndexes()
	if err != nil {
		return err
	}
	p.missing = append(p.missing, len(names))
	return p.Backfill.IndexBlocks(ctx, txn, batch, blocks)
}

// Replaying the chain with the deferred indexes dropped derives the same facts
// as the ledger computed, the early batches run without the manifest, and the
// rebuild restores it before the replay ends.
func TestDerivedFactsEqualTheLedgersWithDeferredIndexes(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	store, bf, d := deriveParts(t, idx)
	probe := &missingProbe{Backfill: bf, idx: idx}
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), probe, bf, d, 700,
	).WithDeferredIndexes(4000, 3000)
	require.NoError(t, w.CatchUp(context.Background()))

	require.NotEmpty(t, probe.missing)
	require.NotZero(t, probe.missing[0], "the first batch runs with the manifest dropped")
	require.Zero(t, probe.missing[len(probe.missing)-1], "the last batch runs indexed")
	names, err := idx.Metadata().(metadata.MissingDeferredIndexLister).
		MissingDeferredIndexes()
	require.NoError(t, err)
	require.Empty(t, names)
	requireGoldenFacts(t, idx, raw)
}

// hashProbe records whether each batch ran with the hash indexes dropped.
type hashProbe struct {
	*Backfill
	idx     *database.Database
	dropped []bool
	// failAt, when positive, makes that batch fail, as an interruption does.
	failAt int
}

func (p *hashProbe) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	prepared indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	d, ok := p.idx.Metadata().(metadata.HashIndexDeferrer)
	p.dropped = append(p.dropped, ok && d.HashIndexesDeferred())
	if len(p.dropped) == p.failAt {
		return errInterrupted
	}
	return p.Backfill.IndexBlocks(ctx, txn, prepared, blocks)
}

var errInterrupted = errors.New("interrupted")

// keptHashSource reports a Dijkstra ledger tip, under which a catch-up defers
// the manifest and keeps the hash indexes.
type keptHashSource struct {
	indexer.ChainSource
}

func (s keptHashSource) BlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	block, err := s.ChainSource.BlockByHash(ctx, hash)
	block.Type = gledger.BlockTypeDijkstra
	return block, err
}

// A replay that finds rows through the live output map, with the hash indexes
// dropped, must store what a replay that finds them by hash stores.
func TestReplayWithoutHashIndexesStoresTheSameRows(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	replay := func(src indexer.ChainSource) (map[string][]string, []bool) {
		idx, raw := newEquivalenceIndexer(t, consensus)
		store, bf, d := deriveParts(t, idx)
		probe := &hashProbe{Backfill: bf, idx: idx}
		w := deriveWriterOver(
			store, src, probe, bf, d, 700,
		).WithDeferredIndexes(1, 0)
		require.NoError(t, w.CatchUp(context.Background()))
		return dumpTables(t, raw), probe.dropped
	}
	src := indexer.NewDatabaseSource(consensus)
	want, kept := replay(keptHashSource{src})
	require.NotContains(t, kept, true)
	got, dropped := replay(src)
	require.NotEmpty(t, dropped)
	require.NotContains(t, dropped, false)
	require.NotEmpty(t, want["utxo"])
	requireSameTables(t, want, got)
}

// A catch-up interrupted and then rolled back while the hash indexes are
// dropped must store what one that finds rows by hash stores, and must be able
// to rebuild the unique indexes.
func TestRollbackWithoutHashIndexesStoresTheSameRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	replay := func(
		src indexer.ChainSource,
		rolledBack models.Block,
	) (map[string][]string, []bool) {
		idx, raw := newEquivalenceIndexer(t, consensus)
		store, bf, d := deriveParts(t, idx)
		probe := &hashProbe{Backfill: bf, idx: idx, failAt: 11}
		writer := func(src indexer.ChainSource) *indexer.Writer {
			return deriveWriterOver(store, src, probe, bf, d, 700).
				WithDeferredIndexes(1, 0)
		}
		require.ErrorIs(t, writer(src).CatchUp(ctx), errInterrupted)
		interrupted, err := store.Tip(nil)
		require.NoError(t, err)
		require.Greater(t, interrupted.Slot, uint64(100000), "rolls back")
		require.NoError(t, writer(&truncatedSource{
			ChainSource: src, limit: rolledBack,
		}).CatchUp(ctx))
		require.NoError(t, writer(src).CatchUp(ctx))
		// A block identity removed by the rollback takes a new row id when
		// applied again, so name each transaction's block by its hash.
		_, err = raw.Exec(`UPDATE applied_transaction SET block_id =
(SELECT hex(hash) FROM block_identity b WHERE b.id = block_id)`)
		require.NoError(t, err)
		return dumpTables(t, raw), probe.dropped
	}
	// Ten batches of 700 blocks precede the interruption, past a block with
	// a transaction that the rollback then undoes.
	rolledBack := pointAt(t, src, tip.Point.Slot, 1, 20)
	want, kept := replay(keptHashSource{src}, rolledBack)
	require.NotContains(t, kept, true)
	got, dropped := replay(src, rolledBack)
	require.Greater(t, len(dropped), 11)
	require.True(t, dropped[0])
	require.NotEmpty(t, want["utxo"])
	requireSameTables(t, want, got)
}

// pointAt is the last canonical block at or below the given fraction of the
// chain's last slot.
func pointAt(
	t testing.TB,
	src indexer.ChainSource,
	last uint64,
	num, den uint64,
) models.Block {
	t.Helper()
	var point models.Block
	for blocks, after := ([]models.Block)(nil), (indexerdb.Tip{}); ; {
		var err error
		blocks, err = src.BlocksAfter(
			context.Background(), after, last*num/den, 500,
		)
		require.NoError(t, err)
		if len(blocks) == 0 {
			break
		}
		point = blocks[len(blocks)-1]
		after = indexerdb.Tip{
			Slot: point.Slot, BlockNumber: point.Number, Hash: point.Hash,
		}
	}
	require.NotEmpty(t, point.Hash)
	return point
}

// A writer restarted at several points of the chain, with small batches,
// derives every fact: nothing depends on the position another writer held.
func TestDerivedFactsSurviveRestarts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	for _, frac := range [][2]uint64{{1, 5}, {1, 2}, {9, 10}, {1, 1}} {
		point := pointAt(t, src, tip.Point.Slot, frac[0], frac[1])
		// A writer built from nothing but the IndexerDB, as after a restart.
		store, bf, d := deriveParts(t, idx)
		w := deriveWriterOver(
			store, &truncatedSource{ChainSource: src, limit: point}, bf, bf, d, 37,
		)
		require.NoError(t, w.CatchUp(ctx))
		got, err := store.Tip(nil)
		require.NoError(t, err)
		require.Equal(t, point.Hash, got.Hash)
	}
	requireGoldenFacts(t, idx, raw)
}

// failAfterIndex fails the failOn-th IndexBlocks call after it has written its
// rows, so the writer rolls the whole batch back.
type failAfterIndex struct {
	*Backfill
	calls  int
	failOn int
}

func (f *failAfterIndex) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	if err := f.Backfill.IndexBlocks(ctx, txn, batch, blocks); err != nil {
		return err
	}
	f.calls++
	if f.calls == f.failOn {
		return errors.New("database or disk is full")
	}
	return nil
}

// A batch that fails after the boundary facts were derived in it leaves no
// trace, and the retry derives them again: the facts equal those of a pass
// that never failed.
func TestDerivedFactsResumeAfterAFailedBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	store, bf, d := deriveParts(t, idx)
	failing := &failAfterIndex{Backfill: bf, failOn: 4}
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), failing, bf, d, 700,
	)
	require.Error(t, w.CatchUp(ctx))
	require.NoError(t, w.CatchUp(ctx))
	require.GreaterOrEqual(t, failing.calls, 5)
	requireGoldenFacts(t, idx, raw)
}

// A rollback below the writer's tip removes the facts dated after it, and
// indexing forward again derives them again: the rows equal those of a writer
// that never held the abandoned blocks, and then those of an uninterrupted
// pass.
func TestDerivedFactsFollowARollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	src := indexer.NewDatabaseSource(consensus)
	store, bf, d := deriveParts(t, idx)
	w := deriveWriterOver(store, src, bf, bf, d, 700)
	require.NoError(t, w.CatchUp(ctx))
	full := factDump(t, idx, raw)

	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	point := pointAt(t, src, tip.Point.Slot, 6, 10)
	cut := &truncatedSource{ChainSource: src, limit: point}
	rolled := deriveWriterOver(store, cut, bf, bf, d, 700)
	require.NoError(t, rolled.CatchUp(ctx))
	got, err := store.Tip(nil)
	require.NoError(t, err)
	require.Equal(t, point.Hash, got.Hash)
	short := factDump(t, idx, raw)
	require.Less(t, len(short["epoch"]), len(full["epoch"]),
		"the rollback must remove epochs, or it checked nothing")

	// A writer that only ever saw the shorter chain is the oracle.
	oracleIdx, oracleRaw := newEquivalenceIndexer(t, consensus)
	oStore, oBf, oD := deriveParts(t, oracleIdx)
	require.NoError(t, deriveWriterOver(oStore, cut, oBf, oBf, oD, 700).CatchUp(ctx))
	require.Equal(t, factDump(t, oracleIdx, oracleRaw), short)

	require.NoError(t, w.CatchUp(ctx))
	require.Equal(t, full, factDump(t, idx, raw))
	requireGoldenFacts(t, idx, raw)
}

// messageRecorder keeps every record it is given.
type messageRecorder struct {
	mu   *sync.Mutex
	msgs *[]string
}

func (messageRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (h messageRecorder) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.msgs = append(*h.msgs, r.Message)
	return nil
}

func (h messageRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h messageRecorder) WithGroup(string) slog.Handler      { return h }

// Every boundary the replay crosses takes its stake distribution from the live
// aggregate at the SNAP point. Reconstructing it from the whole history at each
// boundary makes catching up quadratic in the chain's length.
func TestDerivedBoundaryStakeIsNotReconstructedFromHistory(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, _ := newEquivalenceIndexer(t, consensus)
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	var (
		mu   sync.Mutex
		msgs []string
	)
	logger := slog.New(messageRecorder{mu: &mu, msgs: &msgs})
	store, err := indexerdb.NewStore(idx, idx, 10)
	require.NoError(t, err)
	bf := NewBackfill(idx, nodeCfg, logger)
	d, err := indexer.NewDeriver(idx, indexer.DeriveConfig{
		Logger: logger, NodeConfig: nodeCfg,
	})
	require.NoError(t, err)
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), bf, bf, d, 700,
	)
	require.NoError(t, w.CatchUp(context.Background()))

	mu.Lock()
	defer mu.Unlock()
	var computed, reconstructed int
	for _, m := range msgs {
		switch m {
		case "computed snap-point stake distribution":
			computed++
		case "no snap-point stake distribution for boundary; reading at persist time":
			reconstructed++
		}
	}
	require.NotZero(t, computed)
	// Only the genesis epoch, which no block has been indexed under, is
	// seeded from history.
	require.LessOrEqual(t, reconstructed, 1)
}
