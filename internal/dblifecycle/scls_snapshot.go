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

package dblifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/ledgerstate"
)

// SCLSSnapshotIdentity names the database an SCLS snapshot was taken from, for
// the manifest that lists it.
type SCLSSnapshotIdentity struct {
	StorageMode    string
	Network        string
	BlobPlugin     string
	MetadataPlugin string
}

// WriteSCLSSnapshot exports one consistent checkpoint of the live UTxO set in
// store into the new snapshot directory destDir as an SCLS parity file and
// publishes a manifest naming it. The export is the one the local SCLS
// snapshot command makes: it refuses a set that is not checkpointable or not
// in the Conway era, stages the file, verifies it in full and links it into
// place. A failure removes destDir, so no partial snapshot is listed. The
// snapshot is local only; it is never mirrored to a cloud destination.
func WriteSCLSSnapshot(
	ctx context.Context,
	store *badgerutxo.Store,
	identity SCLSSnapshotIdentity,
	destDir, name, description string,
	opts ...lifecycle.ManifestOption,
) (m lifecycle.Manifest, err error) {
	snapDir, err := lifecycle.CreateSnapshotDirectory(ctx, destDir)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	defer func() {
		if err != nil && !errors.Is(err, lifecycle.ErrSnapshotCatalogUpdate) {
			snapDir.Discard(ctx)
		}
		_ = snapDir.Close()
	}()
	src, err := ledgerstate.NewSCLSSource(store)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	defer src.Close()
	// The export is staged in a private directory beside the snapshot and
	// copied in through the snapshot's handle, so a replaced snapshot path
	// never receives the export.
	stageDir, err := os.MkdirTemp(
		filepath.Dir(destDir), ".dingo-snapshot-scls-*",
	)
	if err != nil {
		return lifecycle.Manifest{}, fmt.Errorf(
			"create private export staging directory: %w", err,
		)
	}
	defer os.RemoveAll(stageDir) //nolint:errcheck // best-effort removal of private temporary data
	res, err := ledgerstate.ExportSCLS(ctx, ledgerstate.SCLSExportConfig{
		Source: src,
		Output: filepath.Join(stageDir, lifecycle.SCLSFileName),
		Tool:   "dingo " + version.GetVersionString(),
	})
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	if err := snapDir.Import(ctx, stageDir, lifecycle.SCLSFileName); err != nil {
		return lifecycle.Manifest{}, err
	}
	file, err := snapDir.Open(lifecycle.SCLSFileName)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	defer file.Close()
	size, digest, err := verifyAndHash(ctx, file)
	if err != nil {
		return lifecycle.Manifest{}, fmt.Errorf("verify exported file: %w", err)
	}
	return snapDir.WriteManifest(ctx, lifecycle.Manifest{
		CreatedAt:      time.Now().UTC(),
		Trigger:        lifecycle.TriggerManual,
		Name:           name,
		Description:    description,
		StorageMode:    identity.StorageMode,
		Network:        identity.Network,
		TipSlot:        res.Slot,
		TipHash:        res.BlockHash,
		BlobPlugin:     identity.BlobPlugin,
		MetadataPlugin: identity.MetadataPlugin,
		DingoVersion:   version.GetVersionString(),
		Format:         lifecycle.SnapshotFormatSCLS,
		SCLSBytes:      size,
		SCLSSHA256:     digest,
	}, opts...)
}

// VerifySCLSSnapshot checks the SCLS snapshot in dir: its manifest, the size
// and digest the manifest declares for the export, and the export's own
// full verification. The digest and the verification read the same stream of
// one open file, so the bytes the manifest vouches for are the bytes verified.
func VerifySCLSSnapshot(
	ctx context.Context,
	dir string,
	opts ...lifecycle.ManifestOption,
) error {
	m, err := lifecycle.ReadManifest(dir, opts...)
	if err != nil {
		return err
	}
	if !m.IsSCLS() {
		return fmt.Errorf("snapshot in %q is not in the SCLS format", dir)
	}
	file, err := lifecycle.OpenSnapshotFile(dir, lifecycle.SCLSFileName)
	if err != nil {
		return err
	}
	defer file.Close()
	size, digest, err := verifyAndHash(ctx, file)
	if err != nil {
		return fmt.Errorf("verify snapshot: %w", err)
	}
	if size != m.SCLSBytes || digest != m.SCLSSHA256 {
		return fmt.Errorf(
			"%w: %s", lifecycle.ErrSnapshotPayloadMismatch,
			lifecycle.SCLSFileName,
		)
	}
	return nil
}

// verifyAndHash verifies the SCLS stream r in full while computing its size
// and SHA-256 over the same bytes.
func verifyAndHash(ctx context.Context, r io.Reader) (int64, string, error) {
	hr := &hashingReader{ctx: ctx, r: r, h: sha256.New()}
	if _, err := ledgerstate.VerifySCLSReader(ctx, hr); err != nil {
		return 0, "", err
	}
	// The digest covers the whole file even when verification stops early.
	if _, err := io.Copy(io.Discard, hr); err != nil {
		return 0, "", err
	}
	return hr.n, hex.EncodeToString(hr.h.Sum(nil)), nil
}

type hashingReader struct {
	ctx context.Context
	r   io.Reader
	h   hash.Hash
	n   int64
}

func (r *hashingReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.r.Read(p)
	r.h.Write(p[:n])
	r.n += int64(n)
	return n, err
}

// SnapshotSCLS exports the live UTxO set as an SCLS snapshot in destDir, which
// must not exist, from the bound running node's own set or, offline, from the
// set under the configured data directory.
func (s *Service) SnapshotSCLS(
	ctx context.Context,
	destDir, name, description string,
) (lifecycle.Manifest, error) {
	if s.liveNode != nil {
		return s.liveNode.SnapshotSCLS(ctx, destDir, name, description)
	}
	manifestOpts, err := s.ManifestOptions()
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	store, err := OpenUtxoSet(
		s.cfg.DatabasePath,
		UtxoSetSizes(
			s.cfg.LedgerUtxoBlockCacheSize, s.cfg.LedgerUtxoMemTableSize,
		)...,
	)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	if store == nil {
		return lifecycle.Manifest{}, fmt.Errorf(
			"no live UTxO set under %s", s.cfg.DatabasePath,
		)
	}
	defer store.Close()
	return WriteSCLSSnapshot(
		ctx, store,
		SCLSSnapshotIdentity{
			StorageMode:    string(s.cfg.StorageMode),
			Network:        s.cfg.Network,
			BlobPlugin:     s.cfg.Plugins.Storage.Blob.Provider,
			MetadataPlugin: s.cfg.Plugins.Storage.Metadata.Provider,
		},
		destDir, name, description, manifestOpts...,
	)
}
