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
	if err := os.MkdirAll(filepath.Dir(destDir), 0o755); err != nil {
		return lifecycle.Manifest{}, fmt.Errorf(
			"create snapshot parent directory: %w", err,
		)
	}
	if err := os.Mkdir(destDir, 0o700); err != nil {
		return lifecycle.Manifest{}, fmt.Errorf(
			"create snapshot directory: %w", err,
		)
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(destDir)
		}
	}()
	src, err := ledgerstate.NewSCLSSource(store)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	defer src.Close()
	path := filepath.Join(destDir, lifecycle.SCLSFileName)
	res, err := ledgerstate.ExportSCLS(ctx, ledgerstate.SCLSExportConfig{
		Source: src,
		Output: path,
		Tool:   "dingo " + version.GetVersionString(),
	})
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	size, digest, err := hashFile(ctx, path)
	if err != nil {
		return lifecycle.Manifest{}, err
	}
	m = lifecycle.Manifest{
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
	}
	//nolint:contextcheck // WriteManifest has no context variant; the write is local and short
	if err := lifecycle.WriteManifest(destDir, m, opts...); err != nil {
		return lifecycle.Manifest{}, err
	}
	return lifecycle.ReadManifest(destDir, opts...)
}

// VerifySCLSSnapshot checks the SCLS snapshot in dir: its manifest, the size
// and digest the manifest declares for the export, and the export's own
// full verification.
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
	path := filepath.Join(dir, lifecycle.SCLSFileName)
	size, digest, err := hashFile(ctx, path)
	if err != nil {
		return err
	}
	if size != m.SCLSBytes || digest != m.SCLSSHA256 {
		return fmt.Errorf(
			"%w: %s", lifecycle.ErrSnapshotPayloadMismatch,
			lifecycle.SCLSFileName,
		)
	}
	if _, err := ledgerstate.VerifySCLSFile(ctx, path); err != nil {
		return fmt.Errorf("verify snapshot: %w", err)
	}
	return nil
}

func hashFile(ctx context.Context, path string) (int64, string, error) {
	f, err := os.Open(path) // #nosec G304 -- a file in a snapshot directory
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
		n, err := f.Read(buf)
		h.Write(buf[:n])
		size += int64(n)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, "", err
		}
	}
	return size, hex.EncodeToString(h.Sum(nil)), nil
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
