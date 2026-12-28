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
	"archive/tar"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/klauspost/compress/zstd"
	"golang.org/x/sync/errgroup"
)

// Object names inside one snapshot's store prefix. The immutable archives are
// named by file number (see immutableArchiveName).
const (
	artifactMetadataName = "artifact.json"
	digestsArchiveName   = "digests.tar.zst"
	ancillaryArchiveName = "ancillary.tar.zst"
	digestsJSONName      = "digests.json"
	immutableDirName     = "immutable"
	compressionZstd      = "zstandard"
)

func immutableArchiveName(num uint64) string {
	return fmt.Sprintf("%05d.tar.zst", num)
}

// CreateSnapshotConfig describes one snapshot production run.
type CreateSnapshotConfig struct {
	// Network is the Cardano network name recorded in the artifact.
	Network string
	// DBDir is a cardano-node style database directory holding a sealed
	// immutable/ directory and the ledger/ snapshots taken at its tip.
	DBDir string
	// AncillarySigningKey signs the ancillary manifest. Clients verify it
	// with the matching ancillary verification key.
	AncillarySigningKey ed25519.PrivateKey
	// CardanoNodeVersion is recorded verbatim in the artifact.
	CardanoNodeVersion string
	// CreatedAt is recorded in the artifact metadata; the zero value means
	// now. The archives are a function of DBDir and AncillarySigningKey.
	CreatedAt time.Time
	// Store receives the produced objects.
	Store ArtifactStore
	// Logger receives progress; nil discards it.
	Logger *slog.Logger
}

// CreateSnapshot produces a Mithril Cardano database (v2) artifact from
// cfg.DBDir into cfg.Store: one zstd tar archive per immutable file trio, the
// digest list, an ancillary archive holding the newest ledger state with an
// Ed25519-signed manifest, and the artifact metadata. The metadata object is
// written last, so a snapshot is listed only once it is complete.
//
// Archives are deterministic: entries are sorted, carry no timestamps or
// owners, and compression is single-threaded, so two runs over the same
// directory produce identical archives and the same artifact hash; only the
// metadata's CreatedAt differs unless it is set. When a
// complete snapshot with that hash is already in the store, nothing is
// written and the stored snapshot, with any certificate it carries, is
// returned.
func CreateSnapshot(
	ctx context.Context,
	cfg CreateSnapshotConfig,
) (*CardanoDatabaseSnapshot, error) {
	if cfg.Network == "" {
		return nil, errors.New("snapshot network is required")
	}
	if len(cfg.AncillarySigningKey) != ed25519.PrivateKeySize {
		return nil, errors.New("ancillary signing key is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("artifact store is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	root, err := os.OpenRoot(cfg.DBDir)
	if err != nil {
		return nil, fmt.Errorf("opening database directory: %w", err)
	}
	defer root.Close()

	trios, err := countImmutableTrios(root, immutableDirName)
	if err != nil {
		return nil, err
	}
	// cardano-node keeps the newest trio open for appends. Mithril certifies
	// only the preceding complete trios and carries the open trio in the
	// separately signed ancillary archive.
	if trios < 2 {
		return nil, errors.New(
			"immutable directory holds no completed immutable trios",
		)
	}
	certifiedTrios := trios - 1
	// The ledger state is read first: it fixes the beacon epoch, and a
	// directory without one is rejected before any archive is uploaded.
	ancillary, epoch, err := readAncillary(root)
	if err != nil {
		return nil, err
	}
	defer ancillary.close()
	if err := ancillary.addImmutableTrio(
		root,
		uint64(certifiedTrios), // #nosec G115 -- count is non-negative
	); err != nil {
		return nil, err
	}

	lastNum := uint64(certifiedTrios - 1) // #nosec G115 -- count is positive
	digests, digestByName, archiveSums, immutableBytes, err := digestImmutables(
		root, certifiedTrios,
	)
	if err != nil {
		return nil, err
	}
	leaves, err := digestMerkleLeaves(digests, lastNum)
	if err != nil {
		return nil, fmt.Errorf("building digest merkle leaves: %w", err)
	}
	rootHash, err := computeMMRRoot(leaves)
	if err != nil {
		return nil, fmt.Errorf("computing digest merkle root: %w", err)
	}
	digestJSON, err := json.Marshal(digests)
	if err != nil {
		return nil, fmt.Errorf("encoding digest list: %w", err)
	}
	ancillaryEntries, ancillaryDigests, err := ancillary.entries(
		cfg.AncillarySigningKey,
	)
	if err != nil {
		return nil, err
	}

	createdAt := cfg.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	artifact := &CardanoDatabaseSnapshot{
		MerkleRoot: hex.EncodeToString(rootHash),
		Network:    cfg.Network,
		Beacon: Beacon{
			Epoch:               epoch,
			ImmutableFileNumber: lastNum,
		},
		TotalDbSizeUncompressed: immutableBytes + ancillary.size,
		Digests: CardanoDatabaseDigests{
			SizeUncompressed: int64(len(digestJSON)),
		},
		Immutables: CardanoDatabaseImmutables{
			AverageSizeUncompressed: immutableBytes / int64(certifiedTrios),
		},
		Ancillary: CardanoDatabaseAncillary{
			SizeUncompressed: ancillary.size,
		},
		CardanoNodeVersion: cfg.CardanoNodeVersion,
		CreatedAt:          createdAt.UTC().Format(time.RFC3339Nano),
	}
	artifact.Hash = artifact.ComputeHash()
	// The hash covers only the epoch and the immutable merkle root, so an
	// unchanged database reproduces a snapshot already in the store.
	// Rewriting its metadata would drop the certificate an aggregator has
	// since attached to it, so the stored snapshot is returned as it is.
	existing, err := readSnapshot(ctx, cfg.Store, artifact.Hash)
	switch {
	case err == nil:
		present, err := snapshotArchivesPresent(ctx, cfg.Store, existing)
		if err != nil {
			return nil, fmt.Errorf("checking existing snapshot: %w", err)
		}
		if present {
			logger.Info(
				"snapshot already in store",
				"component", "mithril",
				"hash", existing.Hash,
			)
			return existing, nil
		}
		// A removal racing a publish can leave the metadata without every
		// archive. The snapshot is unlisted while its archives are rebuilt,
		// and republished with its stored metadata so a certificate it
		// carries survives.
		logger.Warn(
			"snapshot in store is missing archives, rebuilding",
			"component", "mithril",
			"hash", existing.Hash,
		)
		if err := cfg.Store.DeletePrefix(
			ctx, path.Join(existing.Hash, artifactMetadataName),
		); err != nil {
			return nil, fmt.Errorf("unlisting incomplete snapshot: %w", err)
		}
		artifact = existing
	case !errors.Is(err, ErrArtifactNotFound):
		return nil, fmt.Errorf("reading existing snapshot: %w", err)
	}

	complete := false
	defer func() {
		if !complete {
			removeIncompleteSnapshot(ctx, cfg.Store, artifact.Hash, logger)
		}
	}()
	for num := range lastNum + 1 {
		if err := putImmutableArchive(
			ctx, cfg.Store, root, artifact.Hash, num, digestByName,
			archiveSums,
		); err != nil {
			return nil, err
		}
		if num%1000 == 0 {
			logger.Info(
				"immutable archive written",
				"component", "mithril",
				"immutable_file_number", num,
				"immutable_files", trios,
			)
		}
	}
	if err := putTarZst(
		ctx, cfg.Store, path.Join(artifact.Hash, digestsArchiveName),
		[]tarEntry{bytesEntry(digestsJSONName, digestJSON)},
	); err != nil {
		return nil, fmt.Errorf("writing digests archive: %w", err)
	}
	if err := putTarZst(
		ctx, cfg.Store, path.Join(artifact.Hash, ancillaryArchiveName),
		ancillaryEntries,
	); err != nil {
		return nil, fmt.Errorf("writing ancillary archive: %w", err)
	}
	if err := checkArchived(ancillaryEntries, ancillaryDigests); err != nil {
		return nil, err
	}
	// Written last: listing treats the metadata as the completion marker.
	if err := publishSnapshot(ctx, cfg.Store, artifact); err != nil {
		return nil, err
	}
	complete = true
	logger.Info(
		"snapshot created",
		"component", "mithril",
		"hash", artifact.Hash,
		"epoch", epoch,
		"immutable_file_number", lastNum,
	)
	return artifact, nil
}

// ErrSnapshotArchivesMissing reports a snapshot whose archives were not all in
// the store once its metadata had been written, so it was unlisted again.
var ErrSnapshotArchivesMissing = errors.New("snapshot archives are missing")

// storeProbeWorkers bounds the store requests one archive confirmation or
// snapshot listing has in flight. A remote store answers each request in a
// network round trip, and the aggregator confirms and lists while holding its
// mutex, so serial requests would stall every aggregator endpoint for a round
// trip per immutable file.
const storeProbeWorkers = 16

// snapshotArchiveKeys returns the store key of every archive of snapshot.
func snapshotArchiveKeys(snapshot *CardanoDatabaseSnapshot) []string {
	last := snapshot.Beacon.ImmutableFileNumber
	keys := make([]string, 0, last+3)
	for num := range last + 1 {
		keys = append(keys, path.Join(snapshot.Hash, immutableArchiveName(num)))
	}
	return append(
		keys,
		path.Join(snapshot.Hash, digestsArchiveName),
		path.Join(snapshot.Hash, ancillaryArchiveName),
	)
}

// snapshotArchivesPresent reports whether every archive of snapshot is in
// store.
func snapshotArchivesPresent(
	ctx context.Context,
	store ArtifactStore,
	snapshot *CardanoDatabaseSnapshot,
) (bool, error) {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(storeProbeWorkers)
	for _, key := range snapshotArchiveKeys(snapshot) {
		g.Go(func() error {
			// A probe skipped after cancellation fails rather than passes,
			// so a cancelled confirmation never reports every archive.
			if err := gctx.Err(); err != nil {
				return err
			}
			r, err := store.Open(gctx, key)
			if err != nil {
				return err
			}
			_ = r.Close()
			return nil
		})
	}
	// The first error is the one that cancelled the others.
	err := g.Wait()
	if errors.Is(err, ErrArtifactNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func unlistSnapshot(
	ctx context.Context,
	store ArtifactStore,
	hash string,
) error {
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), time.Minute,
	)
	defer cancel()
	return store.DeletePrefix(
		cleanupCtx, path.Join(hash, artifactMetadataName),
	)
}

// publishSnapshot writes the metadata that lists snapshot and then confirms
// its archives, unlisting it again and returning ErrSnapshotArchivesMissing
// when any is gone.
//
// The store has no transactions, and producers, retention and the aggregator
// may run in separate processes. Publishing writes the metadata before reading
// the archives, and removeSnapshot deletes the archives before reading the
// metadata, so whichever of a racing pair reads last sees the other's write
// and unlists the snapshot. A metadata check before the write cannot give
// that guarantee, since the archives can go between the check and the write.
func publishSnapshot(
	ctx context.Context,
	store ArtifactStore,
	snapshot *CardanoDatabaseSnapshot,
) error {
	key := path.Join(snapshot.Hash, artifactMetadataName)
	if err := putJSON(ctx, store, key, snapshot); err != nil {
		return fmt.Errorf("writing artifact metadata: %w", err)
	}
	present, err := snapshotArchivesPresent(ctx, store, snapshot)
	if present {
		return nil
	}
	publishErr := err
	if publishErr != nil {
		publishErr = fmt.Errorf("confirming snapshot archives: %w", publishErr)
	} else {
		publishErr = fmt.Errorf(
			"%w: %s", ErrSnapshotArchivesMissing, snapshot.Hash,
		)
	}
	if err := unlistSnapshot(ctx, store, snapshot.Hash); err != nil {
		return errors.Join(
			publishErr, fmt.Errorf("unlisting snapshot: %w", err),
		)
	}
	return publishErr
}

// removeSnapshot deletes the snapshot under hash. The metadata goes first, so
// a removal interrupted part way leaves an unlisted remainder rather than a
// listed snapshot with missing archives. A publish racing the removal can
// write the metadata back, so it is read again once the archives are gone and
// removed unless every archive can be read and has since been written again.
// A failed metadata read is also unlisted while preserving its error.
func removeSnapshot(
	ctx context.Context,
	store ArtifactStore,
	hash string,
) error {
	key := path.Join(hash, artifactMetadataName)
	if err := store.DeletePrefix(ctx, key); err != nil {
		return err
	}
	if err := store.DeletePrefix(ctx, hash); err != nil {
		return err
	}
	snapshot, err := readSnapshot(ctx, store, hash)
	if errors.Is(err, ErrArtifactNotFound) {
		return nil
	}
	var confirmErr error
	if err == nil {
		present, err := snapshotArchivesPresent(ctx, store, snapshot)
		if present {
			return nil
		}
		if err != nil {
			confirmErr = fmt.Errorf(
				"confirming replacement snapshot archives: %w", err,
			)
		}
	} else {
		confirmErr = fmt.Errorf("reading replacement snapshot: %w", err)
	}
	cleanupErr := unlistSnapshot(ctx, store, hash)
	if cleanupErr != nil {
		cleanupErr = fmt.Errorf("unlisting snapshot: %w", cleanupErr)
	}
	return errors.Join(confirmErr, cleanupErr)
}

// removeIncompleteSnapshot deletes the objects of a run that failed before
// publishing the snapshot. Such objects are neither listed nor pruned, so
// nothing else would ever remove them. It ignores cancellation of ctx so an
// interrupted run still cleans up, and leaves the snapshot alone if a
// concurrent run over the same database has published it whole. A concurrent
// run still uploading loses the archives this removal deletes and then fails
// to publish, rather than listing the snapshot without them.
func removeIncompleteSnapshot(
	ctx context.Context,
	store ArtifactStore,
	hash string,
	logger *slog.Logger,
) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	warn := func(err error) {
		if logger != nil {
			logger.Warn(
				"failed to remove incomplete snapshot",
				"component", "mithril",
				"hash", hash,
				"error", err,
			)
		}
	}
	snapshot, err := readSnapshot(ctx, store, hash)
	switch {
	case err == nil:
		present, err := snapshotArchivesPresent(ctx, store, snapshot)
		if err != nil {
			warn(err)
			return
		}
		if present {
			return
		}
	case !errors.Is(err, ErrArtifactNotFound):
		warn(err)
		return
	}
	if err := removeSnapshot(ctx, store, hash); err != nil {
		warn(err)
	}
}

// digestImmutables returns the SHA-256 digest of every immutable file, in the
// shape of the certified digest list, and the files' total size.
func digestImmutables(
	root *os.Root,
	count int,
) ([]CardanoDatabaseDigestEntry, map[string]string, map[uint64]string, int64, error) {
	immutableRoot, err := root.OpenRoot(immutableDirName)
	if err != nil {
		return nil, nil, nil, 0, fmt.Errorf(
			"opening immutable directory: %w", err,
		)
	}
	defer immutableRoot.Close()
	entries := make([]CardanoDatabaseDigestEntry, 0, 3*count)
	byName := make(map[string]string, 3*count)
	archiveSums := map[uint64]string{}
	var total int64
	for num := range uint64(count) { // #nosec G115 -- count is non-negative
		trio, archiveSum, size, err := digestImmutableTrio(immutableRoot, num)
		if err != nil {
			return nil, nil, nil, 0, err
		}
		if archiveSum != "" {
			archiveSums[num] = archiveSum
		}
		for _, entry := range trio {
			byName[entry.ImmutableFileName] = entry.Digest
		}
		entries = append(entries, trio...)
		total += size
	}
	return entries, byName, archiveSums, total, nil
}

// digestImmutableTrio returns the digests and total size of the three files of
// immutable number num, and the SHA-256 of their archive when the ImmutableDB
// keeps them as one.
func digestImmutableTrio(
	immutableRoot *os.Root,
	num uint64,
) ([]CardanoDatabaseDigestEntry, string, int64, error) {
	files, archiveSum, err := archivedImmutableFiles(immutableRoot, num)
	if err != nil {
		return nil, "", 0, err
	}
	entries := make([]CardanoDatabaseDigestEntry, 0, 3)
	var total int64
	for _, ext := range immutableFileExtensions {
		name := fmt.Sprintf("%05d.%s", num, ext)
		var sum string
		var size int64
		if files != nil {
			sum, size, err = sha256Reader(bytes.NewReader(files[ext]), name)
		} else {
			sum, size, err = sha256FileInRoot(immutableRoot, name)
		}
		if err != nil {
			return nil, "", 0, fmt.Errorf("digesting %s: %w", name, err)
		}
		entries = append(entries, CardanoDatabaseDigestEntry{
			ImmutableFileName: name,
			Digest:            sum,
		})
		total += size
	}
	return entries, archiveSum, total, nil
}

// archivedImmutableFiles returns the three files of immutable number num,
// keyed by extension, and the SHA-256 of its archive when the ImmutableDB
// keeps it as an archive (see immutable.ArchiveExtension). It returns nil
// when the files are plain.
func archivedImmutableFiles(
	immutableRoot *os.Root,
	num uint64,
) (map[string][]byte, string, error) {
	plain := fmt.Sprintf("%05d.%s", num, immutableFileExtensions[0])
	if _, err := immutableRoot.Stat(plain); err == nil {
		return nil, "", nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, "", err
	}
	name := immutable.ArchiveName(num)
	data, err := immutableRoot.ReadFile(name)
	if err != nil {
		return nil, "", fmt.Errorf("reading %s: %w", name, err)
	}
	chunk, primary, secondary, err := immutable.ReadChunkArchive(
		bytes.NewReader(data), num,
	)
	if err != nil {
		return nil, "", fmt.Errorf("decoding %s: %w", name, err)
	}
	sum := sha256.Sum256(data)
	return map[string][]byte{
		"chunk":     chunk,
		"primary":   primary,
		"secondary": secondary,
	}, hex.EncodeToString(sum[:]), nil
}

// countImmutableTrios returns how many immutable file numbers the immutable
// directory holds, after checking that the numbers are contiguous from 0 and
// every one has all three files.
func countImmutableTrios(root *os.Root, dir string) (int, error) {
	byNum, err := immutableFileSets(root, dir)
	if err != nil {
		return 0, err
	}
	if len(byNum) == 0 {
		return 0, errors.New("immutable directory holds no immutable files")
	}
	if err := checkImmutableTrios(byNum, len(byNum)); err != nil {
		return 0, err
	}
	return len(byNum), nil
}

// immutableFileSets returns the immutable files the immutable directory
// holds, keyed by immutable file number and then by extension.
func immutableFileSets(
	root *os.Root,
	dir string,
) (map[uint64]map[string]bool, error) {
	entries, err := fs.ReadDir(root.FS(), dir)
	if err != nil {
		return nil, fmt.Errorf("reading immutable directory: %w", err)
	}
	byNum := map[uint64]map[string]bool{}
	for _, e := range entries {
		num, ok := immutableFileNumberFromName(e.Name())
		if !ok || e.IsDir() {
			continue
		}
		if strings.HasSuffix(e.Name(), immutable.ArchiveExtension) {
			if byNum[num] == nil {
				byNum[num] = map[string]bool{}
			}
			for _, ext := range immutableFileExtensions {
				byNum[num][ext] = true
			}
			continue
		}
		ext := strings.TrimPrefix(path.Ext(e.Name()), ".")
		if !slices.Contains(immutableFileExtensions, ext) {
			continue
		}
		if byNum[num] == nil {
			byNum[num] = map[string]bool{}
		}
		byNum[num][ext] = true
	}
	return byNum, nil
}

// checkImmutableTrios checks that the immutable file numbers in byNum are
// contiguous from 0 and that the first complete of them have all three files.
func checkImmutableTrios(byNum map[uint64]map[string]bool, complete int) error {
	for num := range uint64(len(byNum)) { // #nosec G115 -- len is non-negative
		// A number past the complete ones needs only one of its files.
		if num >= uint64(complete) && // #nosec G115 -- non-negative
			len(byNum[num]) > 0 {
			continue
		}
		for _, ext := range immutableFileExtensions {
			if !byNum[num][ext] {
				return fmt.Errorf(
					"immutable file %05d.%s is missing: numbers must be "+
						"contiguous from 0", num, ext,
				)
			}
		}
	}
	return nil
}

// tarEntry is one file of a produced archive. When sum is set it receives the
// file's bytes as they are archived.
type tarEntry struct {
	name string
	size int64
	open func() (io.ReadCloser, error)
	sum  hash.Hash
}

func bytesEntry(name string, data []byte) tarEntry {
	return tarEntry{
		name: name,
		size: int64(len(data)),
		open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(data)), nil
		},
	}
}

// putTarZst streams entries, in the order given, as a zstd-compressed tar to
// store key.
func putTarZst(
	ctx context.Context,
	store ArtifactStore,
	key string,
	entries []tarEntry,
) error {
	pr, pw := io.Pipe()
	go func() {
		pw.CloseWithError(writeTarZst(pw, entries))
	}()
	err := store.Put(ctx, key, pr)
	// Unblocks the writer when Put stopped reading early.
	pr.CloseWithError(err)
	return err
}

func writeTarZst(w io.Writer, entries []tarEntry) error {
	// A single encoder goroutine keeps block boundaries, and so the output
	// bytes, independent of the host's CPU count.
	zw, err := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return err
	}
	tw := tar.NewWriter(zw)
	for _, entry := range entries {
		if err := writeTarEntry(tw, entry); err != nil {
			_ = zw.Close()
			return err
		}
	}
	if err := tw.Close(); err != nil {
		_ = zw.Close()
		return err
	}
	return zw.Close()
}

func writeTarEntry(tw *tar.Writer, entry tarEntry) error {
	f, err := entry.open()
	if err != nil {
		return fmt.Errorf("opening %s: %w", entry.name, err)
	}
	defer f.Close()
	if err := tw.WriteHeader(&tar.Header{
		Name:     entry.name,
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     entry.size,
		ModTime:  time.Unix(0, 0),
		Format:   tar.FormatUSTAR,
	}); err != nil {
		return err
	}
	var dst io.Writer = tw
	if entry.sum != nil {
		dst = io.MultiWriter(tw, entry.sum)
	}
	n, err := io.Copy(dst, f)
	if err != nil {
		return fmt.Errorf("archiving %s: %w", entry.name, err)
	}
	if n != entry.size {
		return fmt.Errorf(
			"%s changed while archiving: expected %d bytes, read %d",
			entry.name, entry.size, n,
		)
	}
	return nil
}

func rootEntry(root *os.Root, rel string) (tarEntry, error) {
	info, err := root.Stat(filepath.FromSlash(rel))
	if err != nil {
		return tarEntry{}, err
	}
	if !info.Mode().IsRegular() {
		return tarEntry{}, fmt.Errorf("%s is not a regular file", rel)
	}
	return tarEntry{
		name: rel,
		size: info.Size(),
		open: func() (io.ReadCloser, error) {
			return root.Open(filepath.FromSlash(rel))
		},
		sum: sha256.New(),
	}, nil
}

// putImmutableArchive archives the three files of immutable number num under
// prefix and checks the bytes archived against the digests already taken, so a
// file rewritten between the two passes fails the run instead of publishing an
// archive its own digest list does not describe.
func putImmutableArchive(
	ctx context.Context,
	store ArtifactStore,
	root *os.Root,
	prefix string,
	num uint64,
	digests map[string]string,
	archiveSums map[uint64]string,
) error {
	if want, ok := archiveSums[num]; ok {
		return putStoredArchive(ctx, store, root, prefix, num, want)
	}
	entries := make([]tarEntry, 0, len(immutableFileExtensions))
	for _, ext := range immutableFileExtensions {
		rel := immutableDirName + "/" + fmt.Sprintf("%05d.%s", num, ext)
		entry, err := rootEntry(root, rel)
		if err != nil {
			return fmt.Errorf("reading %s: %w", rel, err)
		}
		entries = append(entries, entry)
	}
	if err := putTarZst(
		ctx, store, path.Join(prefix, immutableArchiveName(num)), entries,
	); err != nil {
		return fmt.Errorf("writing immutable archive %05d: %w", num, err)
	}
	return checkArchived(entries, digests)
}

// putStoredArchive uploads the archive the ImmutableDB already keeps for
// immutable number num as it is, and fails when its bytes are no longer the
// ones digested, so a rewritten archive cannot be published under digests
// that do not describe it.
func putStoredArchive(
	ctx context.Context,
	store ArtifactStore,
	root *os.Root,
	prefix string,
	num uint64,
	want string,
) error {
	rel := immutableDirName + "/" + immutable.ArchiveName(num)
	f, err := root.Open(rel)
	if err != nil {
		return fmt.Errorf("reading %s: %w", rel, err)
	}
	defer f.Close()
	hasher := sha256.New()
	if err := store.Put(
		ctx,
		path.Join(prefix, immutableArchiveName(num)),
		io.TeeReader(f, hasher),
	); err != nil {
		return fmt.Errorf("writing immutable archive %05d: %w", num, err)
	}
	if got := hex.EncodeToString(hasher.Sum(nil)); got != want {
		return fmt.Errorf(
			"%s changed while archiving: digested %s, archived %s",
			rel, want, got,
		)
	}
	return nil
}

// checkArchived reports a file whose archived bytes differ from the digest
// taken before archiving. Entries are keyed in want by base name for
// immutable files and by full path for ledger files, so both spellings are
// tried.
func checkArchived(entries []tarEntry, want map[string]string) error {
	for _, entry := range entries {
		if entry.sum == nil {
			continue
		}
		digest, ok := want[entry.name]
		if !ok {
			digest, ok = want[path.Base(entry.name)]
		}
		if !ok || hex.EncodeToString(entry.sum.Sum(nil)) != digest {
			return fmt.Errorf("%s changed while archiving", entry.name)
		}
	}
	return nil
}

// ancillaryState is the ledger state selected for the ancillary archive.
type ancillaryState struct {
	files   []tarEntry
	digests map[string]string
	handles *ledgerstate.SnapshotFiles
	size    int64
}

func (a *ancillaryState) close() { a.handles.Close() }

// addImmutableTrio adds cardano-node's newest, still-open immutable trio to
// the ancillary archive and its signed manifest. The entries retain digesting
// hashers so checkArchived also catches a source file changing after the
// manifest was signed.
func (a *ancillaryState) addImmutableTrio(root *os.Root, num uint64) error {
	for _, ext := range immutableFileExtensions {
		rel := immutableDirName + "/" + fmt.Sprintf("%05d.%s", num, ext)
		entry, err := rootEntry(root, rel)
		if err != nil {
			return fmt.Errorf("reading ancillary %s: %w", rel, err)
		}
		digest, _, err := sha256FileInRoot(root, rel)
		if err != nil {
			return fmt.Errorf("digesting ancillary %s: %w", rel, err)
		}
		a.files = append(a.files, entry)
		a.digests[rel] = digest
		a.size += entry.size
	}
	return nil
}

// readAncillary selects the newest ledger state under root and returns it with
// the epoch it was taken in. Only the state file and the UTxO table the
// importer reads are archived.
func readAncillary(root *os.Root) (*ancillaryState, uint64, error) {
	files, _, err := ledgerstate.OpenNewestSnapshot(root)
	if err != nil {
		return nil, 0, fmt.Errorf("selecting ledger state: %w", err)
	}
	stateData, err := ledgerstate.ReadSnapshotFile(files.State)
	if err != nil {
		files.Close()
		return nil, 0, fmt.Errorf("reading ledger state: %w", err)
	}
	var epoch uint64
	state, err := ledgerstate.ParseSnapshotBytes(stateData)
	switch {
	case err == nil:
		epoch = state.Epoch
	case errors.Is(err, ledgerstate.ErrPreConwaySnapshotUnsupported):
		// A bootstrap replays the immutable files over a state it cannot
		// import, so only the epoch is needed from such a pre-Conway state.
		epoch, err = ledgerstate.ParseSnapshotEpoch(stateData)
		if err != nil {
			files.Close()
			return nil, 0, fmt.Errorf("parsing ledger state: %w", err)
		}
	default:
		files.Close()
		return nil, 0, fmt.Errorf("parsing ledger state: %w", err)
	}
	stateSum := sha256.Sum256(stateData)
	out := &ancillaryState{
		digests: map[string]string{
			files.StatePath: hex.EncodeToString(stateSum[:]),
		},
		handles: files,
	}
	type namedFile struct {
		name string
		file *os.File
	}
	opened := []namedFile{{files.StatePath, files.State}}
	if files.Table != nil {
		opened = append(opened, namedFile{files.TablePath, files.Table})
	}
	slices.SortFunc(opened, func(a, b namedFile) int {
		return strings.Compare(a.name, b.name)
	})
	for _, item := range opened {
		entry, err := openFileEntry(item.name, item.file)
		if err != nil {
			files.Close()
			return nil, 0, fmt.Errorf(
				"reading ledger file %s: %w", item.name, err,
			)
		}
		if _, ok := out.digests[item.name]; !ok {
			r, err := entry.open()
			if err != nil {
				files.Close()
				return nil, 0, err
			}
			sum, _, err := sha256Reader(r, item.name)
			_ = r.Close()
			if err != nil {
				files.Close()
				return nil, 0, err
			}
			out.digests[item.name] = sum
		}
		out.files = append(out.files, entry)
		out.size += entry.size
	}
	return out, epoch, nil
}

func openFileEntry(name string, file *os.File) (tarEntry, error) {
	info, err := file.Stat()
	if err != nil {
		return tarEntry{}, err
	}
	if !info.Mode().IsRegular() {
		return tarEntry{}, fmt.Errorf("%s is not a regular file", name)
	}
	return tarEntry{
		name: name,
		size: info.Size(),
		open: func() (io.ReadCloser, error) {
			return io.NopCloser(io.NewSectionReader(file, 0, info.Size())), nil
		},
		sum: sha256.New(),
	}, nil
}

// entries returns the open ledger files followed by the manifest signed over
// the digests captured when those files were selected.
func (a *ancillaryState) entries(
	key ed25519.PrivateKey,
) ([]tarEntry, map[string]string, error) {
	slices.SortFunc(a.files, func(left, right tarEntry) int {
		return strings.Compare(left.name, right.name)
	})
	manifest := ancillaryManifest{Data: a.digests}
	manifest.Signature = hex.EncodeToString(
		ed25519.Sign(key, manifest.computeHash()),
	)
	data, err := json.Marshal(manifest)
	if err != nil {
		return nil, nil, fmt.Errorf("encoding ancillary manifest: %w", err)
	}
	return append(
		slices.Clone(a.files),
		bytesEntry(ancillaryManifestFilename, data),
	), manifest.Data, nil
}

// PruneSnapshots deletes all but the keep newest complete snapshots from
// store and returns the hashes it removed. A keep below one retains
// everything, and a snapshot still being produced is never counted or
// removed, since it has no metadata yet.
func PruneSnapshots(
	ctx context.Context,
	store ArtifactStore,
	keep int,
) ([]string, error) {
	if keep < 1 {
		return nil, nil
	}
	snapshots, err := ListSnapshots(ctx, store)
	if err != nil {
		return nil, err
	}
	if len(snapshots) <= keep {
		return nil, nil
	}
	var removed []string
	for _, snapshot := range snapshots[keep:] {
		if err := removeSnapshot(ctx, store, snapshot.Hash); err != nil {
			return removed, fmt.Errorf(
				"removing snapshot %s: %w", snapshot.Hash, err,
			)
		}
		removed = append(removed, snapshot.Hash)
	}
	return removed, nil
}

// ParseSigningKey parses an Ed25519 signing key in the Mithril
// JSON-hex format (or raw hex): a 32-byte seed or a 64-byte private key.
func ParseSigningKey(data string) (ed25519.PrivateKey, error) {
	key, err := ParseVerificationKey(data)
	if err != nil {
		return nil, fmt.Errorf("parsing signing key: %w", err)
	}
	switch len(key.RawKeyBytes) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(key.RawKeyBytes), nil
	case ed25519.PrivateKeySize:
		return ed25519.PrivateKey(key.RawKeyBytes), nil
	default:
		return nil, fmt.Errorf(
			"signing key has unexpected size %d",
			len(key.RawKeyBytes),
		)
	}
}
