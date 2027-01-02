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

package mithril

import (
	"bytes"
	"context"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chainBytesOutput is an output a fixture block carries in the legacy array
// form, which the snapshot holds in MemPack and the import re-encodes as the
// post-Alonzo map.
type chainBytesOutput struct {
	addr []byte
	coin uint64
}

func (o chainBytesOutput) chain(t *testing.T) []byte {
	t.Helper()
	b, err := cbor.Encode([]any{o.addr, o.coin})
	require.NoError(t, err)
	return b
}

func (o chainBytesOutput) reencoded(t *testing.T) []byte {
	t.Helper()
	addr, err := cbor.Encode(o.addr)
	require.NoError(t, err)
	coin, err := cbor.Encode(o.coin)
	require.NoError(t, err)
	b, err := cbor.Encode(map[uint64]cbor.RawMessage{0: addr, 1: coin})
	require.NoError(t, err)
	return b
}

// mempack is the output as a UTxO-HD snapshot stores it: TxOutCompact, a
// length-prefixed address and an ada-only compact value.
func (o chainBytesOutput) mempack(t *testing.T) []byte {
	t.Helper()
	require.Less(t, len(o.addr), 128)
	out := []byte{0, byte(len(o.addr))}
	out = append(out, o.addr...)
	out = append(out, 0)
	var groups []byte
	for v := o.coin; ; v >>= 7 {
		groups = append(groups, byte(v&0x7f))
		if v < 0x80 {
			break
		}
	}
	// VarLen is big-endian, every group but the last with its high bit set.
	for i, b := range slices.Backward(groups) {
		if i > 0 {
			b |= 0x80
		}
		out = append(out, b)
	}
	return out
}

// chainBytesTx is a transaction a fixture block carries.
type chainBytesTx struct {
	body    cbor.RawMessage
	id      []byte
	outputs []chainBytesOutput
}

func newChainBytesTx(
	t *testing.T,
	seed byte,
	outputs ...chainBytesOutput,
) chainBytesTx {
	t.Helper()
	outs := make([]any, 0, len(outputs))
	for _, o := range outputs {
		outs = append(outs, cbor.RawMessage(o.chain(t)))
	}
	body, err := cbor.Encode(map[uint]any{
		0: []any{[]any{bytes.Repeat([]byte{seed}, 32), uint64(0)}},
		1: outs,
		2: uint64(170_000),
		3: uint64(1_000_000),
	})
	require.NoError(t, err)
	id := lcommon.Blake2b256Hash(body)
	return chainBytesTx{body: body, id: id[:], outputs: outputs}
}

func chainBytesAddr(seed byte) []byte {
	return append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
}

// utxoMapEntry is one entry of a snapshot's UTxO map.
type utxoMapEntry struct {
	txID  []byte
	index uint16
	value []byte
}

func utxoMapOf(t *testing.T, entries ...utxoMapEntry) cbor.RawMessage {
	t.Helper()
	require.Less(t, len(entries), 24)
	out := cbor.RawMessage{0xa0 + byte(len(entries))}
	for _, e := range entries {
		key, err := cbor.Encode(
			append(bytes.Clone(e.txID), byte(e.index>>8), byte(e.index)),
		)
		require.NoError(t, err)
		out = append(out, key...)
		out = append(out, e.value...)
	}
	return out
}

func mempackValue(t *testing.T, o chainBytesOutput) []byte {
	t.Helper()
	b, err := cbor.Encode(o.mempack(t))
	require.NoError(t, err)
	return b
}

// chainBytesFixture is the snapshot fixture of the restore tests with
// transactions in its blocks, as files of 100 slots ending at the ledger
// state's slot 999:
//
//   - below expired, in file 2: output 0 imported, output 1 spent before the
//     snapshot;
//   - spent, in file 3: no output imported;
//   - kept, in file 8, above a 150-slot window's cutoff: output 0 imported;
//   - genesis: an imported output no block produced.
type chainBytesFixture struct {
	snapshotFixture
	expired, spent, kept chainBytesTx
	genesisID            []byte
	genesisValue         []byte
	utxos                cbor.RawMessage
}

func newChainBytesFixture(t *testing.T) chainBytesFixture {
	t.Helper()
	return newChainBytesFixtureTo(t, 9)
}

// newChainBytesFixtureTo is newChainBytesFixture certifying the same chain up
// to file last, with its ledger state on the last block of that file.
func newChainBytesFixtureTo(t *testing.T, last uint64) chainBytesFixture {
	t.Helper()
	expired := newChainBytesTx(t, 0x01,
		chainBytesOutput{chainBytesAddr(0xA1), 2_000_000},
		chainBytesOutput{chainBytesAddr(0xA2), 3_000_000},
	)
	spent := newChainBytesTx(t, 0x02,
		chainBytesOutput{chainBytesAddr(0xB1), 4_000_000},
	)
	kept := newChainBytesTx(t, 0x03,
		chainBytesOutput{chainBytesAddr(0xC1), 5_000_000},
	)
	genesisID := bytes.Repeat([]byte{0x40}, 32)
	genesisValue, err := cbor.Encode(
		[]any{chainBytesAddr(0x11), uint64(1_000_000)},
	)
	require.NoError(t, err)
	if len(expired.outputs) != 2 || len(kept.outputs) != 1 {
		t.Fatalf(
			"fixture outputs: %d, %d",
			len(expired.outputs), len(kept.outputs),
		)
	}
	utxos := utxoMapOf(t,
		utxoMapEntry{expired.id, 0, mempackValue(t, expired.outputs[0])},
		utxoMapEntry{kept.id, 0, mempackValue(t, kept.outputs[0])},
		utxoMapEntry{genesisID, 0, genesisValue},
	)
	f := newSnapshotFixtureWithUTxOs(t, func(o *v2FixtureOptions) {
		o.immutableFileNumber = last
		o.blockTxs = func(num uint64, i int) []cbor.RawMessage {
			if i != 0 {
				return nil
			}
			switch num {
			case 2:
				return []cbor.RawMessage{expired.body}
			case 3:
				return []cbor.RawMessage{spent.body}
			case 8:
				return []cbor.RawMessage{kept.body}
			}
			return nil
		}
	}, utxos)
	return chainBytesFixture{
		snapshotFixture: f,
		expired:         expired,
		spent:           spent,
		kept:            kept,
		genesisID:       genesisID,
		genesisValue:    genesisValue,
		utxos:           utxos,
	}
}

func requireLiveCbor(
	t *testing.T,
	set *utxoset.Set,
	txID []byte,
	index uint32,
	want []byte,
	msgAndArgs ...any,
) {
	t.Helper()
	got, ok, err := set.Get(txID, index)
	require.NoError(t, err)
	require.True(t, ok, msgAndArgs...)
	require.Equal(t, want, got, msgAndArgs...)
}

func requireNotLive(t *testing.T, set *utxoset.Set, txID []byte, index uint32) {
	t.Helper()
	_, ok, err := set.Get(txID, index)
	require.NoError(t, err)
	require.False(t, ok, "%x#%d is live", txID, index)
}

// requireChainBytes checks a set the fixture's ledger state was imported into
// and its chain bytes restored.
func (f chainBytesFixture) requireChainBytes(t *testing.T, set *utxoset.Set) {
	t.Helper()
	requireLiveCbor(t, set, f.expired.id, 0, f.expired.outputs[0].chain(t),
		"an output whose block history expiry does not keep")
	requireLiveCbor(t, set, f.kept.id, 0, f.kept.outputs[0].chain(t),
		"an output whose block the restore keeps")
	requireNotLive(t, set, f.expired.id, 1)
	requireNotLive(t, set, f.spent.id, 0)
	requireLiveCbor(t, set, f.genesisID, 0, f.genesisValue,
		"an output no block produced")
}

// The import writes every output re-encoded from the snapshot's MemPack
// form, which keeps no encoding. A history-expiry restore stores only the
// blocks above the cutoff, so it reads the ones below once more, without
// storing them, to give each imported output its bytes on chain.
func TestSnapshotBackfillRestoresImportedChainBytes(t *testing.T) {
	t.Parallel()
	f := newChainBytesFixture(t)
	db := newSyncModeTestDB(t)
	cfg := f.config(t, db, 150)
	set := newSyncTestSet(t)
	cfg.UtxoSet = set

	_, err := RunSnapshotBackfill(t.Context(), cfg)
	require.NoError(t, err)

	require.NotEqual(t,
		f.expired.outputs[0].chain(t), f.expired.outputs[0].reencoded(t),
		"the fixture's chain form is the import's re-encoding",
	)
	f.requireChainBytes(t, set)
	var want []uint64
	for _, p := range f.chain.points {
		if f.chain.chunkOf(p) >= 7 {
			want = append(want, p.Slot)
		}
	}
	assert.Equal(t, want, storedSlots(t, db), "blocks below the cutoff stored")
	assert.Contains(t, f.requestedImmutables(), uint64(2))
}

// A restore interrupted while it restores chain bytes resumes by importing
// the ledger state again, which writes every output re-encoded once more, so
// the bytes are restored again in full.
func TestSnapshotBackfillResumeRestoresChainBytesAfterImport(t *testing.T) {
	t.Parallel()
	f := newChainBytesFixture(t)
	db := newSyncModeTestDB(t)
	cfg := f.config(t, db, 150)
	set := newSyncTestSet(t)
	cfg.UtxoSet = set
	keptSlot := f.chain.last[8].Slot - 1

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := false
	cfg.OnProgress = func(p SyncProgress) {
		if !interrupted && p.Phase == PhasePostLedger && p.Active &&
			p.CurrentSlot == keptSlot {
			interrupted = true
			cancel()
		}
	}
	_, err := RunSnapshotBackfill(ctx, cfg)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, interrupted, "the restore never reached the kept block")
	requireLiveCbor(t, set, f.kept.id, 0, f.kept.outputs[0].chain(t),
		"interrupted before the kept output was restored")
	state, err := SnapshotStartupState(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, SnapshotStartupResume, state)

	var atFill []byte
	cfg.OnProgress = func(p SyncProgress) {
		if atFill == nil && p.Phase == PhasePostLedger && p.Active {
			got, ok, err := set.Get(f.kept.id, 0)
			assert.NoError(t, err)
			assert.True(t, ok)
			atFill = got
		}
	}
	_, err = RunSnapshotBackfill(t.Context(), cfg)
	require.NoError(t, err)
	require.Equal(t, f.kept.outputs[0].reencoded(t), atFill,
		"the resumed import did not write the re-encoding again")
	f.requireChainBytes(t, set)
}

// `dingo mithril sync` stores every block, history expiry or not, so the
// imported outputs take their bytes on chain from the stored blocks.
func TestSyncRestoresImportedChainBytes(t *testing.T) {
	t.Parallel()
	f := newChainBytesFixture(t)
	set := newSyncTestSet(t)
	cfg := f.syncConfig(t, set, t.TempDir())
	result, err := Sync(context.Background(), cfg)
	require.NoError(t, err)
	require.Equal(t, f.ledger.Slot, result.LedgerSlot)

	f.requireChainBytes(t, set)
	db, _ := syncedBlocks(t, cfg)
	slots := storedSlots(t, db)
	require.NotEmpty(t, slots)
	assert.True(t, slices.Contains(slots, f.chain.last[2].Slot))
}

// emptyBlockCbor is the CBOR of a decodable block of blockType holding no
// transaction, for a fixture block whose bytes nothing else reads: the chain
// bytes restore decodes every stored block at or below an imported state.
func emptyBlockCbor(t *testing.T, blockType uint) []byte {
	t.Helper()
	if blockType != shelley.BlockTypeShelley {
		t.Fatalf("no empty block of type %d", blockType)
	}
	headerCbor, err := cbor.Encode(shelley.ShelleyBlockHeader{
		Body: shelley.ShelleyBlockHeaderBody{ProtoMajorVersion: 1},
	})
	require.NoError(t, err)
	block, err := cbor.Encode([]any{
		cbor.RawMessage(headerCbor), []any{}, []any{}, map[uint]any{},
	})
	require.NoError(t, err)
	_, err = models.DecodeBlockCbor(
		blockType, block,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	require.NoError(t, err)
	return block
}

func (f chainBytesFixture) syncConfig(
	t *testing.T,
	set *utxoset.Set,
	dataDir string,
) SyncConfig {
	t.Helper()
	return SyncConfig{
		UtxoSet: set,
		Network: "preprod",
		DataDir: dataDir,
		CardanoNodeConfig: testNodeConfigWithMithrilKeys(
			t, f.genesisVKey, f.ancillaryVKey,
		),
		Backend:           BackendV2,
		AggregatorURL:     f.server.URL,
		AllowInsecureHTTP: true,
		VerifyCertChain:   true,
		StoragePlugins: StoragePlugins{Blob: plugin.Selection{
			Provider: "badger",
			Config:   testutil.BadgerBlobConfig(),
		}},
		Logger: slog.New(slog.DiscardHandler),
	}
}

// syncedForCatchUp bootstraps a database with `dingo mithril sync` from a,
// runs expire on it, and returns the set and the data directory for a
// catch-up.
func syncedForCatchUp(
	t *testing.T,
	a chainBytesFixture,
	expire func(*database.Database),
) (*utxoset.Set, string) {
	t.Helper()
	set := newSyncTestSet(t)
	dataDir := t.TempDir()
	_, err := Sync(context.Background(), a.syncConfig(t, set, dataDir))
	require.NoError(t, err)
	if expire != nil {
		runtime, err := openDatabase(
			context.Background(), a.syncConfig(t, set, dataDir),
			slog.New(slog.DiscardHandler), 1,
		)
		require.NoError(t, err)
		expire(runtime.Database)
		require.NoError(t, runtime.Close(context.Background()))
	}
	return set, dataDir
}

// A `dingo mithril sync` catch-up loads the newer artifact's UTxO set
// re-encoded over the one the database had, and the database still stores
// every block, so the bytes come back from the stored blocks.
func TestSyncCatchUpRestoresImportedChainBytes(t *testing.T) {
	t.Parallel()
	a := newChainBytesFixture(t)
	set, dataDir := syncedForCatchUp(t, a, nil)

	b := newChainBytesFixtureTo(t, 11)
	result, err := Sync(context.Background(), b.syncConfig(t, set, dataDir))
	require.NoError(t, err)
	require.Equal(t, b.ledger.Slot, result.LedgerSlot)
	tip, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, b.ledger.Slot, tip.Slot, "the catch-up did not import")

	b.requireChainBytes(t, set)
}

// A catch-up of a database whose history expiry expired the oldest blocks
// reads them again from the artifact's certified files, without storing
// them.
func TestSyncCatchUpRestoresChainBytesOfExpiredBlocks(t *testing.T) {
	t.Parallel()
	a := newChainBytesFixture(t)
	const cursor = 500
	set, dataDir := syncedForCatchUp(t, a, func(db *database.Database) {
		for _, p := range a.chain.points {
			if p.Slot >= cursor {
				continue
			}
			_, _, err := db.PruneBlock(context.Background(), p.Slot, p.Hash)
			require.NoError(t, err)
		}
		require.NoError(t, db.SetChainState(
			database.HistoryExpiryCursorKey,
			strconv.FormatUint(cursor, 10), nil,
		))
	})

	b := newChainBytesFixtureTo(t, 11)
	_, err := Sync(context.Background(), b.syncConfig(t, set, dataDir))
	require.NoError(t, err)

	b.requireChainBytes(t, set)
	assert.Contains(t, b.requestedImmutables(), uint64(2),
		"the expired block's file was not read")
	db, _ := syncedBlocks(t, b.syncConfig(t, set, dataDir))
	expiredSlot := a.chain.last[2].Slot - 1
	err = db.BlobTxn(false).Do(func(txn *database.Txn) error {
		_, err := database.BlockBySlotTxn(txn, expiredSlot)
		return err
	})
	require.ErrorIs(t, err, types.ErrHistoryExpired,
		"the expired block was stored again")
}

// reimportChainBytesRun is a re-import of f's state into the set of a
// database the snapshot restore built from f, with the Bootstrap result
// carrying digests, as the real re-import's does, or none.
type reimportChainBytesRun struct {
	f        chainBytesFixture
	set      *utxoset.Set
	db       *database.Database
	cfg      ReimportConfig
	restored int
	atImport []byte
}

func newReimportChainBytesRun(
	t *testing.T,
	digests func(chainBytesFixture) map[string]string,
) *reimportChainBytesRun {
	t.Helper()
	f := newChainBytesFixture(t)
	db := newSyncModeTestDB(t)
	cfg := f.config(t, db, 150)
	set := newSyncTestSet(t)
	cfg.UtxoSet = set
	_, err := RunSnapshotBackfill(t.Context(), cfg)
	require.NoError(t, err)
	r := &reimportChainBytesRun{
		f: f, set: set, db: db, restored: len(f.requestedImmutables()),
	}
	bcfg := f.bootstrapConfig(t.TempDir())
	bcfg.Logger = slog.New(slog.DiscardHandler)
	r.cfg = ReimportConfig{
		Bootstrap:         bcfg,
		DB:                db,
		CardanoNodeConfig: cfg.CardanoNodeConfig,
		UtxoSet: reimportProbeSet{set, func() {
			if r.atImport == nil {
				got, _, err := set.Get(f.kept.id, 0)
				assert.NoError(t, err)
				r.atImport = got
			}
		}},
		LocalTip: f.ledger,
		OnChain: func(_ context.Context, p ocommon.Point) (bool, error) {
			return samePoint(p, f.ledger), nil
		},
		Logger: slog.New(slog.DiscardHandler),
		// The ledger state, and no immutable file, as Bootstrap downloads
		// them for a re-import.
		bootstrap: func(
			context.Context, BootstrapConfig,
		) (*BootstrapResult, error) {
			res := verifiedAncillaryStateAt(
				t, strconv.FormatUint(f.ledger.Slot, 10),
				minimalLedgerStateWithUTxOMap(
					t, f.ledger.Slot, f.ledger.Hash, f.utxos,
				),
			)
			if digests != nil {
				res.ImmutableDigests = digests(f)
			}
			return res, nil
		},
	}
	return r
}

func fixtureDigests(f chainBytesFixture) map[string]string {
	out := make(map[string]string, len(f.digestEntries))
	for _, e := range f.digestEntries {
		out[e.ImmutableFileName] = e.Digest
	}
	return out
}

// A node's ledger-state re-import loads the artifact's UTxO set re-encoded
// into the set. On a snapshot-restored database it restores the bytes from
// the blocks it keeps and from the certified files below them, checked
// against the digests the re-import's Bootstrap returned or, without them,
// the artifact's digest list.
func TestReimportLedgerStateRestoresImportedChainBytes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		digests func(chainBytesFixture) map[string]string
	}{
		{"digest list fetched", nil},
		{"digests from bootstrap", fixtureDigests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newReimportChainBytesRun(t, tc.digests)
			f := r.f
			point, err := ReimportLedgerState(t.Context(), r.cfg)
			require.NoError(t, err)
			require.True(t, samePoint(f.ledger, point))
			f.requireChainBytes(t, r.set)
			require.Equal(t, f.kept.outputs[0].reencoded(t), r.atImport,
				"the re-import did not load the re-encoding")
			assert.Contains(t, f.requestedImmutables()[r.restored:], uint64(2),
				"the files below the restore's cutoff were not read")
		})
	}
}

// The digests the re-import's Bootstrap returned are the ones the files
// below the stored blocks are checked against: a wrong one fails the
// re-import rather than restoring unverified bytes.
func TestReimportLedgerStateChecksFilesAgainstBootstrapDigests(t *testing.T) {
	t.Parallel()
	r := newReimportChainBytesRun(
		t,
		func(f chainBytesFixture) map[string]string {
			d := fixtureDigests(f)
			d["00002.chunk"] = strings.Repeat("0", 64)
			return d
		},
	)
	_, err := ReimportLedgerState(t.Context(), r.cfg)
	require.ErrorContains(t, err, "restoring imported outputs' chain bytes")
	require.ErrorContains(t, err, "digest mismatch for 00002.chunk")
}

// The re-import reads the files below the stored blocks through a feed
// whose window bounds the trios on disk.
func TestReimportLedgerStateBoundsFilesOnDisk(t *testing.T) {
	t.Parallel()
	const window = 2
	r := newReimportChainBytesRun(t, nil)
	r.cfg.WindowChunks = window
	dir := r.cfg.Bootstrap.DownloadDir
	var (
		mu      sync.Mutex
		maxSeen int
	)
	r.f.immutableMu.Lock()
	r.f.immutableServe = func(uint64) {
		n := 0
		_ = filepath.WalkDir(
			dir,
			func(p string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() && filepath.Ext(p) == ".chunk" {
					n++
				}
				return nil
			},
		)
		mu.Lock()
		maxSeen = max(maxSeen, n+1)
		mu.Unlock()
	}
	r.f.immutableMu.Unlock()
	_, err := ReimportLedgerState(t.Context(), r.cfg)
	require.NoError(t, err)
	r.f.requireChainBytes(t, r.set)
	mu.Lock()
	defer mu.Unlock()
	require.Positive(t, maxSeen, "no file was read")
	require.LessOrEqual(t, maxSeen, window)
}

// Expired blocks with no certified file to read them from fail the fill: the
// outputs they produced would keep the import's re-encoding.
func TestChainBytesFillRefusesExpiredBlocksWithoutFiles(t *testing.T) {
	t.Parallel()
	db := newSyncModeTestDB(t)
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey, "500", nil,
	))
	err := restoreImportedChainBytes(
		t.Context(), db, newSyncTestSet(t), 999, nil,
		func(SyncProgress) {}, slog.New(slog.DiscardHandler),
	)
	require.ErrorIs(t, err, errChainBytesUnavailable)
}

// Certified files that end before the blocks the database holds begin fail
// the fill rather than leave the outputs between them re-encoded.
func TestChainBytesFillRefusesFilesEndingBelowTheStoredBlocks(t *testing.T) {
	t.Parallel()
	f := newChainBytesFixture(t)
	bcfg := f.bootstrapConfig(t.TempDir())
	bcfg.Logger = slog.New(slog.DiscardHandler)
	files, err := openCertifiedFiles(
		t.Context(), bcfg, f.artifact.Hash, nil, 2, 1,
	)
	require.NoError(t, err)
	defer files.close()
	read := 0
	err = files.blocksBelow(
		t.Context(), f.ledger.Slot+1000,
		func(b []immutable.Block) error {
			read += len(b)
			return nil
		},
	)
	require.ErrorIs(t, err, errChainBytesUnavailable)
	require.Equal(t, len(f.chain.points), read, "not every file was read")
}

// reimportProbeSet is a set that calls loaded once a re-import has loaded
// its outputs, before anything restores their bytes.
type reimportProbeSet struct {
	*utxoset.Set
	loaded func()
}

func (s reimportProbeSet) RestoreChainBytes(
	blockType uint,
	slot uint64,
	hash []byte,
	blockCbor []byte,
) (int, error) {
	s.loaded()
	return s.Set.RestoreChainBytes(blockType, slot, hash, blockCbor)
}

func (s reimportProbeSet) RestoreChainBytesBatch(
	blocks []immutable.Block,
	onBlock func(slot uint64, restored int) error,
) error {
	s.loaded()
	return s.Set.RestoreChainBytesBatch(blocks, onBlock)
}

func TestChainBytesFillProgressStoredAndHistorical(t *testing.T) {
	t.Parallel()
	f := newChainBytesFixture(t)
	db := newSyncModeTestDB(t)
	cfg := f.config(t, db, 150)
	set := newSyncTestSet(t)
	cfg.UtxoSet = set

	var events []SyncProgress
	cfg.OnProgress = func(p SyncProgress) {
		if p.Phase == PhasePostLedger {
			events = append(events, p)
		}
	}
	_, err := RunSnapshotBackfill(t.Context(), cfg)
	require.NoError(t, err)

	require.NotEmpty(t, events)
	require.True(t, events[0].Active)
	require.Equal(t, f.ledger.Slot, events[0].TipSlot)

	last := events[len(events)-1]
	require.False(t, last.Active, "final event must deactivate phase")
	require.Equal(t, f.ledger.Slot, last.TipSlot)
	require.Equal(t, len(f.chain.points), last.Count)
	require.Equal(t, 2, last.OutputsRestored)
	require.Positive(t, last.CurrentSlot)

	// Verify both stored blocks and certified historical blocks were reported.
	var sawActiveOutputs bool
	for _, ev := range events {
		if ev.Active && ev.OutputsRestored == 2 {
			sawActiveOutputs = true
		}
	}
	require.True(t, sawActiveOutputs)
}

func TestChainBytesFillProgressDeactivatesOnErrorAndCancel(t *testing.T) {
	t.Parallel()
	t.Run("error", func(t *testing.T) {
		t.Parallel()
		db := newSyncModeTestDB(t)
		require.NoError(t, db.SetChainState(
			database.HistoryExpiryCursorKey, "500", nil,
		))
		var events []SyncProgress
		err := restoreImportedChainBytes(
			t.Context(), db, newSyncTestSet(t), 999, nil,
			func(p SyncProgress) {
				if p.Phase == PhasePostLedger {
					events = append(events, p)
				}
			},
			slog.New(slog.DiscardHandler),
		)
		require.ErrorIs(t, err, errChainBytesUnavailable)
		require.GreaterOrEqual(t, len(events), 2)
		require.True(t, events[0].Active)
		require.False(t, events[len(events)-1].Active)
		require.Equal(t, uint64(999), events[len(events)-1].TipSlot)
	})

	t.Run("cancel", func(t *testing.T) {
		t.Parallel()
		f := newChainBytesFixture(t)
		db := newSyncModeTestDB(t)
		cfg := f.config(t, db, 150)
		cfg.UtxoSet = newSyncTestSet(t)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var events []SyncProgress
		cfg.OnProgress = func(p SyncProgress) {
			if p.Phase != PhasePostLedger {
				return
			}
			events = append(events, p)
			if p.Active && p.Count == 1 {
				cancel()
			}
		}
		_, err := RunSnapshotBackfill(ctx, cfg)
		require.ErrorIs(t, err, context.Canceled)
		require.GreaterOrEqual(t, len(events), 2)
		require.False(t, events[len(events)-1].Active)
	})
}
