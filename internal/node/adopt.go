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

package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	datatypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/fsyncdir"
	"github.com/blinklabs-io/dingo/internal/privatefile"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ErrAdoptUnavailable reports a database whose existing blocks cannot be
// joined to adopted chunk files: it already holds blocks that are not in the
// ImmutableDB, so the caller falls back to copying block bodies.
var ErrAdoptUnavailable = errors.New(
	"database holds blocks outside the ImmutableDB",
)

// ErrAdoptGeometry reports a block that does not sit in the chunk the
// configured geometry assigns it, which would leave the chunk files unreadable
// to the writer that appends after them.
var ErrAdoptGeometry = errors.New("chunk file does not match the geometry")

var chunkFileExts = [...]string{".chunk", ".primary", ".secondary"}

// AdoptChunksConfig configures AdoptImmutableChunks.
type AdoptChunksConfig struct {
	// Source is an open handle on the directory holding certified chunk trios
	// and, for local storage, archives. Every source file is read, moved and
	// removed through it, so whatever takes the directory's name later is not
	// touched.
	Source *os.Root
	// Digests is the certified SHA-256 of every file by name ("00000.chunk").
	// Only chunks whose three files are all certified are adopted; anything
	// else in Source, such as a partial chunk that was never certified, is
	// left alone.
	Digests map[string]string
	// OnChunkCommitted, when set, is called once every block of a group of
	// chunks has committed and the blob store is synced, with the number of
	// the next chunk to adopt. Every chunk below it is in the ImmutableDB.
	OnChunkCommitted func(firstUnadopted uint64) error
	// OnProgress receives progress after each flushed batch.
	OnProgress func(LoadBlobsProgress)
}

// AdoptImmutableChunks takes verified Mithril chunk files into the ImmutableDB
// instead of copying their block bodies into the blob store. It takes chunks
// in order, in groups of up to adoptGroupChunks: it moves each chunk's chunk,
// primary and secondary files into the database's ImmutableDB directory and
// syncs the group's files and the directory, then for each chunk re-reads the
// files against the certified digests, advances the recorded tip and commits
// the chunk's index entries, markers and UTxO offsets. The chunk files are in
// place and durable before any marker that names them exists.
//
// A source file another user can rewrite is not moved: it is copied into a new
// file in the ImmutableDB directory, and the copy is checked against the
// certified digests before any file of its group is put in place. All such
// files are checked once before anything is changed.
//
// It resumes: a chunk that is already in the ImmutableDB directory is verified
// rather than moved again, a chain that stops inside a chunk continues from
// there, and a chunk whose files were left in both places is taken from the
// ImmutableDB directory. The caller holds Database.LockImmutable.
//
// ErrAdoptUnavailable means nothing was changed and the caller should copy
// bodies instead.
func AdoptImmutableChunks(
	ctx context.Context,
	logger *slog.Logger,
	db *database.Database,
	cfg AdoptChunksConfig,
) (*LoadBlobsResult, error) {
	st, ok := db.ImmutableState()
	if !ok {
		return nil, database.ErrImmutableNotEnabled
	}
	geom := st.Geometry
	cm, err := chain.NewManager(ctx, db, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to load chain manager: %w", err)
	}
	c := cm.PrimaryChain()
	if c == nil {
		return nil, errors.New("primary chain not available")
	}
	chainTip := c.Tip()
	hasChain := chainTip.Point.Slot != 0 || len(chainTip.Point.Hash) != 0
	chunks := certifiedChunks(cfg.Digests)
	if len(chunks) == 0 {
		return nil, errors.New("no certified chunk files to adopt")
	}
	tipChunk := st.TipSlot / geom.ChunkSlots
	switch {
	case hasChain && !st.HasTip:
		return nil, ErrAdoptUnavailable
	case (!hasChain && st.HasTip) ||
		(hasChain && chainTip.Point.Slot < st.TipSlot):
		// The recorded tip is recorded before a chunk's blocks commit, so an
		// interrupted run leaves the chain behind it. That is only a pending
		// adoption when the chunk the tip ends is one being adopted.
		if !slices.Contains(chunks, tipChunk) {
			return nil, fmt.Errorf(
				"immutable tip is slot %d but the chain tip is slot %d and "+
					"chunk %d is not being adopted",
				st.TipSlot, chainTip.Point.Slot, tipChunk,
			)
		}
	case hasChain && chainTip.Point.Slot > st.TipSlot:
		// Blocks past the recorded tip were stored with their bodies.
		// Adopting a later chunk would move the tip over them, below where
		// promotion resumes, so they would keep their bodies for good.
		for _, num := range chunks {
			if num > tipChunk {
				return nil, ErrAdoptUnavailable
			}
		}
	}

	destDir := db.ImmutableDir()
	if err := os.MkdirAll(destDir, 0o755); err != nil { // #nosec G301
		return nil, fmt.Errorf("creating immutable directory: %w", err)
	}
	destRoot, err := os.OpenRoot(destDir)
	if err != nil {
		return nil, fmt.Errorf("opening immutable directory: %w", err)
	}
	defer destRoot.Close()
	dest, err := immutable.NewFromRootVerified(destRoot, cfg.Digests, "")
	if err != nil {
		return nil, fmt.Errorf("opening immutable directory: %w", err)
	}

	var callback func(chain.RawBlock, *database.Txn) error
	if db.StorageMode() != datatypes.StorageModeCore {
		callback = func(rb chain.RawBlock, txn *database.Txn) error {
			_, err := storeRawBlockUtxoOffsets(txn, rb)
			return err
		}
	}

	var (
		blocksCopied int
		startTime    = time.Now()
		lastSlot     = st.TipSlot
		lastChunk    = chunks[len(chunks)-1]
		progressTip  = (lastChunk + 1) * geom.ChunkSlots
		adopted      = false
	)
	var pending []uint64
	for _, num := range chunks {
		if st.HasTip && (num < tipChunk || (num == tipChunk &&
			chunkCommitted(db, c, st))) {
			// Committed by an earlier run; only a duplicate left behind by a
			// copy that was interrupted before its source was removed remains.
			removeChunkFiles(cfg.Source, num)
			continue
		}
		pending = append(pending, num)
	}
	if err := verifySharedSources(
		ctx, cfg, destRoot, pending, !db.ImmutableChunksPublished(),
	); err != nil {
		return nil, err
	}
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		group := pending[:min(len(pending), adoptGroupChunks)]
		files := make(map[uint64][]string, len(group))
		pending = pending[len(group):]
		for _, num := range group {
			names, err := adoptionChunkNames(
				cfg.Source, destRoot, num, !db.ImmutableChunksPublished(),
			)
			if err != nil {
				return nil, err
			}
			files[num] = names
		}
		staged, err := stageSharedChunkFiles(cfg, destRoot, group, files)
		if err != nil {
			return nil, err
		}
		// Record the group before any file moves: from the first rename until
		// a durable tip covers a chunk, reconciliation would read its files
		// as bytes past the recorded tip and cut them. The tip is a blob-store
		// write, durable only once the group's blob sync returns, so the
		// record stays until then.
		if err := db.BeginImmutableAdopt(group[0]); err != nil {
			return nil, err
		}
		for _, num := range group {
			names := files[num]
			if err := moveChunkFilesIn(
				cfg.Source, destRoot, names, staged,
			); err != nil {
				return nil, err
			}
			if num == lastChunk && slices.Contains(
				names, immutable.ArchiveName(num),
			) {
				// The highest chunk stays plain: the store appends to it,
				// and archiving it is deferred until a later chunk exists.
				if err := immutable.UnpackChunk(destDir, num); err != nil {
					return nil, fmt.Errorf(
						"unpacking highest chunk %d: %w", num, err,
					)
				}
				names = plainChunkNames(num)
			}
			files[num] = names
		}
		// Every file must be durable, under its new name, before a tip that
		// covers it is recorded. One directory sync covers the group's
		// renames; per-chunk directory syncs were most of the import's time.
		for _, num := range group {
			if err := syncChunkFileData(destDir, files[num]); err != nil {
				return nil, err
			}
		}
		if err := syncDir(destDir); err != nil {
			return nil, err
		}
		for i, num := range group {
			n, lastBlock, err := adoptGroupChunk(
				ctx, db, c, dest, num, geom, callback,
				func(copied int, slot uint64) {
					reportLoadBlobsProgress(
						cfg.OnProgress, blocksCopied+copied, slot,
						progressTip, startTime,
					)
				},
			)
			if err != nil {
				// The chunks after this one were moved in under the group's
				// record but no tip covers them. Return them to the source
				// so the failed chunk is undone exactly as it would be alone.
				if rerr := moveChunksBack(
					cfg.Source, destRoot, group[i+1:], files,
				); rerr != nil {
					return nil, errors.Join(err, rerr)
				}
				// The chunks before it committed; finish them as a group
				// of their own so they are synced and released. The record
				// stays: the failed chunk's files may still sit past the tip.
				if ferr := finishAdoptedGroup(
					db, cfg, group[:i], false,
				); ferr != nil {
					return nil, errors.Join(err, ferr)
				}
				return nil, discardAdoptedChunk(db, destRoot, num, geom, err)
			}
			blocksCopied += n
			adopted = true
			if lastBlock != nil {
				lastSlot = lastBlock.Slot
			}
		}
		if err := finishAdoptedGroup(db, cfg, group, true); err != nil {
			return nil, err
		}
		st, _ = db.ImmutableState()
	}
	if err := db.ClearImmutableAdopt(); err != nil {
		return nil, err
	}
	if adopted && callback != nil && blocksCopied > 0 {
		if err := markImmutableUtxoOffsetsComplete(db, lastSlot); err != nil {
			return nil, err
		}
	}
	logger.Info(
		"adopted ImmutableDB chunks",
		"blocks", blocksCopied,
		"chunks", len(chunks),
		"tip_slot", lastSlot,
	)
	return &LoadBlobsResult{
		BlocksCopied:     blocksCopied,
		ImmutableTipSlot: lastSlot,
	}, nil
}

// chunkCommitted reports whether every block through the recorded tip is in
// the chain. Blocks added after an adoption, such as gap blocks, put the chain
// tip past the recorded tip, so only an index below it means the chunk the tip
// ends is unfinished. A tip that cannot be resolved counts as not committed,
// leaving the adoption to report the problem.
func chunkCommitted(
	db *database.Database,
	c *chain.Chain,
	st database.ImmutableState,
) bool {
	idx, err := chainTipIndex(db, c)
	return err == nil && idx >= st.TipIndex
}

// primaryIndexSize is the byte length of a completed chunk's primary index
// under geom: a version byte and one offset for every relative slot plus the
// final one, where a geometry that can hold an epoch boundary block has a
// relative slot for it.
func primaryIndexSize(geom immutable.Geometry) int64 {
	slots := geom.ChunkSlots
	if geom.CanContainEBB {
		slots++
	}
	return 1 + 4*int64(slots+1) // #nosec G115 -- bounded by Geometry.Valid
}

// adoptChunk reads chunk num from the ImmutableDB directory, which verifies
// its three files against the certified digests, commits its blocks as
// markers and records the tip. It returns the number of blocks added and the
// last block of the chunk.
func adoptChunk(
	ctx context.Context,
	db *database.Database,
	c *chain.Chain,
	dest *immutable.ImmutableDb,
	num uint64,
	geom immutable.Geometry,
	callback func(chain.RawBlock, *database.Txn) error,
	progress func(copied int, slot uint64),
) (int, *immutable.Block, error) {
	iter, err := dest.BlocksInChunk(num)
	if err != nil {
		return 0, nil, err
	}
	defer iter.Close()
	// Validate the geometry against the same verified index the iterator
	// uses, including when the index lives inside a compressed archive.
	priSize, err := iter.PrimaryIndexSize()
	if err != nil {
		return 0, nil, err
	}
	if want := primaryIndexSize(geom); priSize != want {
		return 0, nil, fmt.Errorf(
			"%w: primary index of chunk %d is %d bytes, geometry gives %d",
			ErrAdoptGeometry, num, priSize, want,
		)
	}
	chainTip := c.Tip()
	skipTo := ocommon.Point{}
	if chainTip.Point.Slot >= num*geom.ChunkSlots &&
		(chainTip.Point.Slot != 0 || len(chainTip.Point.Hash) != 0) {
		if chainTip.Point.Slot >= (num+1)*geom.ChunkSlots {
			return 0, nil, fmt.Errorf(
				"chain tip slot %d is past chunk %d",
				chainTip.Point.Slot, num,
			)
		}
		skipTo = chainTip.Point
	}
	skipping := len(skipTo.Hash) != 0
	// Read and check the whole chunk before committing any of it, so a chunk
	// the geometry does not describe leaves nothing behind.
	var (
		raws      []chain.RawBlock
		last      *immutable.Block
		wantIndex uint64
	)
	for {
		b, err := iter.Next()
		if err != nil {
			return 0, nil, fmt.Errorf("reading next block: %w", err)
		}
		if b == nil {
			break
		}
		last = b
		rb, err := rawBlockFromImmutableBlock(b)
		if err != nil {
			return 0, nil, fmt.Errorf("building raw block: %w", err)
		}
		if rb.Slot/geom.ChunkSlots != num {
			return 0, nil, fmt.Errorf(
				"%w: block at slot %d is in chunk %d, geometry places it in %d",
				ErrAdoptGeometry, rb.Slot, num, rb.Slot/geom.ChunkSlots,
			)
		}
		if skipping {
			if bytes.Equal(rb.Hash, skipTo.Hash) {
				skipping = false
			}
			continue
		}
		rb.Immutable = &datatypes.ImmutableMarker{
			Chunk: num, Offset: b.Offset, Size: b.Size, CRC: b.CRC,
		}
		raws = append(raws, rb)
	}
	if skipping {
		return 0, nil, fmt.Errorf(
			"chain tip %x is not in chunk %d", skipTo.Hash, num,
		)
	}
	// The caller made the chunk's files and their names durable before
	// calling, so no marker below can name a file a crash would lose.
	var lastRaw chain.RawBlock
	if last != nil {
		lastRaw, err = rawBlockFromImmutableBlock(last)
		if err != nil {
			return 0, nil, fmt.Errorf("building raw block: %w", err)
		}
		// Record the chunk's last block as the tip before any of its markers
		// commit. Reconciliation at startup cuts chunk bytes beyond the
		// recorded tip, and the blocks of an interrupted chunk are still
		// waiting for their markers, so the tip has to cover the whole chunk
		// first. Block indexes are consecutive, so the last one is the chain
		// tip's index plus the blocks still to add.
		tipIndex, err := chainTipIndex(db, c)
		if err != nil {
			return 0, nil, err
		}
		wantIndex = tipIndex + uint64(len(raws))
		if err := db.AdoptImmutableTip(
			lastRaw.Slot, lastRaw.Hash, wantIndex,
		); err != nil {
			return 0, nil, err
		}
	}
	var added int
	for len(raws) > 0 {
		n := min(len(raws), loadBlockBatchSize)
		if err := c.AddRawBlocksWithCallback(ctx, raws[:n], callback); err != nil {
			return added, nil, fmt.Errorf("failed to import block: %w", err)
		}
		added += n
		progress(added, raws[n-1].Slot)
		raws = raws[n:]
	}
	if last == nil {
		return added, nil, nil
	}
	txn := db.BlobTxn(false)
	id, err := database.BlockIDByPointMetadataTxn(
		txn, ocommon.NewPoint(lastRaw.Slot, lastRaw.Hash),
	)
	txn.Rollback() //nolint:errcheck
	if err != nil {
		return added, nil, fmt.Errorf("resolving last block of chunk: %w", err)
	}
	if id != wantIndex {
		return added, nil, fmt.Errorf(
			"last block of chunk %d has index %d, recorded tip index %d",
			num, id, wantIndex,
		)
	}
	last.Slot = lastRaw.Slot
	return added, last, nil
}

// chainTipIndex returns the block index of the chain's tip, zero when empty.
func chainTipIndex(db *database.Database, c *chain.Chain) (uint64, error) {
	tip := c.Tip().Point
	if tip.Slot == 0 && len(tip.Hash) == 0 {
		return 0, nil
	}
	txn := db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	id, err := database.BlockIDByPointMetadataTxn(txn, tip)
	if err != nil {
		return 0, fmt.Errorf("resolving chain tip index: %w", err)
	}
	return id, nil
}

// certifiedChunks lists, in order, the chunk numbers whose chunk, primary and
// secondary files are all certified.
func certifiedChunks(digests map[string]string) []uint64 {
	have := map[uint64]int{}
	for name := range digests {
		num, ok := immutable.ParseFileName(name)
		if !ok {
			continue
		}
		have[num]++
	}
	var nums []uint64
	for num, n := range have {
		if n == len(chunkFileExts) {
			nums = append(nums, num)
		}
	}
	slices.Sort(nums)
	return nums
}

func chunkFileName(num uint64, ext string) string {
	return immutable.ChunkName(num) + ext
}

func removeChunkFiles(dir *os.Root, num uint64) {
	for _, ext := range chunkFileExts {
		_ = dir.Remove(chunkFileName(num, ext))
	}
	_ = dir.Remove(immutable.ArchiveName(num))
}

// Seams a test swaps to observe or force the order of durability steps.
// A test that swaps one is not t.Parallel.
var (
	renameFile = renameBetween
	syncDir    = fsyncdir.Sync
)

// syncAdoptedTip makes the recorded immutable tip durable before the adopt
// record can be removed.
func syncAdoptedTip(db *database.Database) error {
	store, release := db.PinBlob()
	defer release()
	if store == nil {
		return datatypes.ErrBlobStoreUnavailable
	}
	return store.Sync()
}

// moveChunkFile renames name from src to dst, copying through a temporary name
// when the two are on different file systems so it never appears partly
// written. A copy makes the data and its directory entry durable before the
// source is removed, so a crash at any point leaves at least one durable copy.
func moveChunkFile(src, dst *os.Root, name string) error {
	err := renameFile(src, dst, name)
	if err == nil || !errors.Is(err, syscall.EXDEV) {
		return err
	}
	if err := copyChunkFile(src, dst, name, name+".tmp"); err != nil {
		return err
	}
	if err := dst.Rename(name+".tmp", name); err != nil {
		_ = dst.Remove(name + ".tmp")
		return err
	}
	if err := syncDir(dst.Name()); err != nil {
		return err
	}
	return src.Remove(name)
}

// openChunkSource opens name in src, refusing anything but the regular file
// that name denotes: a symlink would make the adoption read some other file.
func openChunkSource(src *os.Root, name string) (*os.File, error) {
	named, err := src.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !named.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	f, err := src.Open(name)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err == nil && !os.SameFile(named, opened) {
		err = fmt.Errorf("%s was replaced while being opened", name)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// copyChunkFile copies name from src into a new, synced file called tmp in
// dst. It closes the source before returning, since Windows refuses to remove a
// file a handle still holds open.
func copyChunkFile(src, dst *os.Root, name, tmp string) error {
	in, err := openChunkSource(src, name)
	if err != nil {
		return err
	}
	defer in.Close()
	// Removed rather than truncated, so the copy is never written into a
	// file something else still holds open.
	if err := dst.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	out, err := dst.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644) // #nosec G302
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		_ = dst.Remove(tmp)
	}
	return err
}

// sharedSource reports whether another user can rewrite the file at name in
// src, or replace it through the directory.
func sharedSource(src *os.Root, name string) (bool, error) {
	dirInfo, err := src.Stat(".")
	if err != nil {
		return false, err
	}
	info, err := src.Lstat(name)
	if err != nil {
		return false, err
	}
	return !privatefile.Exclusive(dirInfo) || !privatefile.Exclusive(info), nil
}

// sharedChunkNames returns the names among a chunk's files that still have to
// come from the source and that another user can rewrite. A source entry that
// is not a regular file is refused.
func sharedChunkNames(src, dst *os.Root, names []string) ([]string, error) {
	var shared []string
	for _, name := range names {
		if _, err := dst.Lstat(name); err == nil {
			continue
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		info, err := src.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			// In a directory only this user can write the move reports it,
			// leaving an interrupted adoption to resume.
			dirInfo, serr := src.Stat(".")
			if serr != nil {
				return nil, serr
			}
			if privatefile.Exclusive(dirInfo) {
				continue
			}
			return nil, missingChunkFile(src, dst, name, err)
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%s is not a regular file", name)
		}
		isShared, err := sharedSource(src, name)
		if err != nil {
			return nil, err
		}
		if isShared {
			shared = append(shared, name)
		}
	}
	return shared, nil
}

func missingChunkFile(src, dst *os.Root, name string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf(
			"certified chunk file %s is missing from %s and %s: %w",
			name, src.Name(), dst.Name(), err,
		)
	}
	return err
}

// verifyChunkCopy checks the file called file in dir, holding what will be
// name, against the certified digests. An archive is checked member by member.
func verifyChunkCopy(
	dir *os.Root,
	file, name string,
	num uint64,
	digests map[string]string,
) error {
	f, err := openChunkSource(dir, file)
	if err != nil {
		return err
	}
	defer f.Close()
	check := func(member string, r io.Reader) error {
		h := sha256.New()
		if _, err := io.Copy(h, r); err != nil {
			return fmt.Errorf("hashing %s: %w", member, err)
		}
		if got := hex.EncodeToString(h.Sum(nil)); got != digests[member] {
			return fmt.Errorf("%w: %s computed %s, certified %s",
				immutable.ErrDigestMismatch, member, got, digests[member])
		}
		return nil
	}
	if name != immutable.ArchiveName(num) {
		return check(name, f)
	}
	chunk, primary, secondary, err := immutable.ReadChunkArchive(f, num)
	if err != nil {
		return fmt.Errorf("reading %s: %w", name, err)
	}
	for i, data := range [][]byte{chunk, primary, secondary} {
		if err := check(
			chunkFileName(num, chunkFileExts[i]), bytes.NewReader(data),
		); err != nil {
			return err
		}
	}
	return nil
}

// verifySharedSources checks every source file another user can rewrite before
// the adoption changes anything. Files only this user can write were verified
// when they were downloaded and are checked again as they are adopted.
func verifySharedSources(
	ctx context.Context,
	cfg AdoptChunksConfig,
	dst *os.Root,
	nums []uint64,
	local bool,
) error {
	for _, num := range nums {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := adoptionChunkNames(cfg.Source, dst, num, local)
		if err != nil {
			return err
		}
		shared, err := sharedChunkNames(cfg.Source, dst, names)
		if err != nil {
			return err
		}
		for _, name := range shared {
			if err := verifyChunkCopy(
				cfg.Source, name, name, num, cfg.Digests,
			); err != nil {
				return fmt.Errorf("verifying chunk %d: %w", num, err)
			}
		}
	}
	return nil
}

// stageSharedChunkFiles copies a group's rewritable source files into
// temporary files in dst and verifies those copies, which no other user can
// change. It returns the names staged, and leaves none behind on error.
func stageSharedChunkFiles(
	cfg AdoptChunksConfig,
	dst *os.Root,
	group []uint64,
	files map[uint64][]string,
) (staged map[string]bool, err error) {
	staged = map[string]bool{}
	defer func() {
		if err != nil {
			for name := range staged {
				_ = dst.Remove(name + ".tmp")
			}
		}
	}()
	for _, num := range group {
		shared, err := sharedChunkNames(cfg.Source, dst, files[num])
		if err != nil {
			return staged, err
		}
		for _, name := range shared {
			if err := copyChunkFile(
				cfg.Source, dst, name, name+".tmp",
			); err != nil {
				return staged, fmt.Errorf("copying %s: %w", name, err)
			}
			staged[name] = true
			if err := verifyChunkCopy(
				dst, name+".tmp", name, num, cfg.Digests,
			); err != nil {
				return staged, fmt.Errorf("verifying chunk %d: %w", num, err)
			}
		}
	}
	return staged, nil
}

// adoptGroupChunks bounds how many chunks share one adopt record, one
// directory sync and one blob-store sync. A crash redoes at most this many.
// It is a variable so a test can cross a group boundary with the few fixture
// chunks it copies.
var adoptGroupChunks = 64

// adoptGroupChunk verifies and publishes one chunk of a group, then adopts
// it. It leaves the adopt record in place: the tip it records is not durable
// until finishAdoptedGroup syncs the blob store.
func adoptGroupChunk(
	ctx context.Context,
	db *database.Database,
	c *chain.Chain,
	dest *immutable.ImmutableDb,
	num uint64,
	geom immutable.Geometry,
	callback func(chain.RawBlock, *database.Txn) error,
	progress func(copied int, slot uint64),
) (int, *immutable.Block, error) {
	if db.ImmutableChunksPublished() {
		// Publication uploads whatever the staged files hold, and the
		// object store keeps it whether or not the adoption goes on. Check
		// the files first so bytes that are not certified are not
		// published at all; adoptChunk still verifies the bytes it parses.
		if err := dest.VerifyChunkFiles(num); err != nil {
			return 0, nil, fmt.Errorf("verifying chunk %d: %w", num, err)
		}
		if err := db.PublishImmutableChunk(num); err != nil {
			return 0, nil, fmt.Errorf("publishing chunk %d: %w", num, err)
		}
	}
	n, last, err := adoptChunk(
		ctx, db, c, dest, num, geom, callback, progress,
	)
	if err != nil {
		return 0, nil, fmt.Errorf("adopting chunk %d: %w", num, err)
	}
	return n, last, nil
}

// discardAdoptedChunk undoes a chunk that failed before its markers could
// commit, once the later chunks of its group are back in the source. The
// recorded tip is read afresh: adoptChunk moves it over the chunk before the
// first marker commits, and from then on, as for a chunk an earlier run
// stopped inside, committed markers can name the chunk's local and published
// files, so both stay. No file then sits past the tip, so once the blob
// store is synced, making that tip durable, the adopt record is cleared.
func discardAdoptedChunk(
	db *database.Database,
	dest *os.Root,
	num uint64,
	geom immutable.Geometry,
	err error,
) error {
	cur, _ := db.ImmutableState()
	if cur.HasTip && num <= cur.TipSlot/geom.ChunkSlots {
		if serr := syncAdoptedTip(db); serr != nil {
			return errors.Join(err, serr)
		}
		if cerr := db.ClearImmutableAdopt(); cerr != nil {
			return errors.Join(err, cerr)
		}
		return err
	}
	if uerr := db.UnpublishImmutableChunk(num); uerr != nil {
		return errors.Join(err, fmt.Errorf(
			"removing published chunk %d: %w", num, uerr,
		))
	}
	if errors.Is(err, immutable.ErrDigestMismatch) ||
		errors.Is(err, immutable.ErrStoreCorrupt) {
		// Files that are not the certified ones are not worth keeping for
		// a later run to resume with.
		removeChunkFiles(dest, num)
		if cerr := db.ClearImmutableAdopt(); cerr != nil {
			return cerr
		}
	}
	return err
}

// adoptionChunkNames keeps the destination's layout on a resumed move.
// Plain files are moved chunk-first, so a destination .chunk can also
// represent an interrupted move that still needs its two indexes.
func adoptionChunkNames(
	src, dst *os.Root,
	num uint64,
	local bool,
) ([]string, error) {
	if local {
		archive := immutable.ArchiveName(num)
		chunk := chunkFileName(num, ".chunk")
		for _, dir := range []*os.Root{dst, src} {
			if _, err := dir.Lstat(chunk); err == nil {
				break
			} else if !errors.Is(err, fs.ErrNotExist) {
				return nil, err
			}
			if _, err := dir.Lstat(archive); err == nil {
				return []string{archive}, nil
			} else if !errors.Is(err, fs.ErrNotExist) {
				return nil, err
			}
		}
	}
	return plainChunkNames(num), nil
}

func plainChunkNames(num uint64) []string {
	names := make([]string, 0, len(chunkFileExts))
	for _, ext := range chunkFileExts {
		names = append(names, chunkFileName(num, ext))
	}
	return names
}

// moveChunkFilesIn puts a chunk's certified files into dst without syncing the
// directory; the caller syncs it once for the group. A staged name is taken
// from its verified copy, leaving the source to be removed with the group.
func moveChunkFilesIn(
	src, dst *os.Root,
	names []string,
	staged map[string]bool,
) error {
	for _, name := range names {
		if _, err := dst.Lstat(name); err == nil {
			continue
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		var err error
		if staged[name] {
			err = dst.Rename(name+".tmp", name)
		} else {
			err = moveChunkFile(src, dst, name)
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return missingChunkFile(src, dst, name, err)
			}
			return fmt.Errorf("moving %s: %w", name, err)
		}
	}
	return nil
}

// moveChunksBack returns chunks' files from dst to src and syncs both
// directories, so no file of them remains past the recorded tip.
func moveChunksBack(
	src, dst *os.Root,
	nums []uint64,
	files map[uint64][]string,
) error {
	if len(nums) == 0 {
		return nil
	}
	for _, num := range nums {
		for _, name := range files[num] {
			err := moveChunkFile(dst, src, name)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("returning %s: %w", name, err)
			}
		}
	}
	if err := syncDir(dst.Name()); err != nil {
		return err
	}
	return syncDir(src.Name())
}

// syncChunkFileData syncs a chunk's files but not their directory.
func syncChunkFileData(dir string, names []string) error {
	for _, name := range names {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		err = f.Sync()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("syncing %s: %w", name, err)
		}
	}
	return nil
}

// finishAdoptedGroup makes committed chunks durable in the blob store, then
// releases their local copies, removes their sources and reports them. With
// clearRecord it also removes the adopt record, which is safe only after the
// sync: the recorded tip that covers the group's files is a blob-store write.
func finishAdoptedGroup(
	db *database.Database,
	cfg AdoptChunksConfig,
	group []uint64,
	clearRecord bool,
) error {
	if len(group) == 0 {
		return nil
	}
	lastNum := group[len(group)-1]
	if err := syncAdoptedTip(db); err != nil {
		return fmt.Errorf("syncing blob store after chunk %d: %w", lastNum, err)
	}
	if clearRecord {
		if err := db.ClearImmutableAdopt(); err != nil {
			return err
		}
	}
	// The previous group left its last chunk plain: it was the highest then.
	if group[0] > 0 {
		if err := db.ArchiveImmutableChunk(group[0] - 1); err != nil {
			return fmt.Errorf("archiving adopted chunk %d: %w", group[0]-1, err)
		}
	}
	for _, num := range group {
		if err := db.ReleaseImmutableChunk(num); err != nil {
			return fmt.Errorf("releasing local chunk %d: %w", num, err)
		}
		if err := db.ArchiveImmutableChunk(num); err != nil {
			return fmt.Errorf("archiving adopted chunk %d: %w", num, err)
		}
		removeChunkFiles(cfg.Source, num)
	}
	if cfg.OnChunkCommitted != nil {
		return cfg.OnChunkCommitted(lastNum + 1)
	}
	return nil
}
