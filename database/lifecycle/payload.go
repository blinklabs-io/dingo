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

package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// ErrSnapshotPayloadMismatch marks a snapshot backup file whose size or digest
// differs from what the manifest declares.
var ErrSnapshotPayloadMismatch = errors.New(
	"snapshot payload does not match its manifest",
)

// payloadFile is one backup file a manifest declares.
type payloadFile struct {
	name   string
	size   int64
	sha256 string
}

// hasLeiosPayload reports whether m declares a LeiosDB backup.
func (m Manifest) hasLeiosPayload() bool {
	return m.LeiosBytes != 0 || m.LeiosSHA256 != ""
}

// hasMetadataPayload reports whether m declares a metadata backup. Every
// v0.94.2 snapshot does, with its size; a snapshot of the ledger's database,
// which keeps no metadata store, declares neither size nor digest.
func (m Manifest) hasMetadataPayload() bool {
	return m.MetadataBytes != 0 || m.MetadataSHA256 != ""
}

// payloadFiles returns the backup files m declares directly. A snapshot holds
// these beside its manifest: the metadata store's only when it declares one,
// the live UTxO set's only when it declares one, and the LeiosDB's only for a
// node that has one. A snapshot with promoted blocks also holds the chunk
// files its immutable index declares; see Manifest.immutablePayloadFiles.
func (m Manifest) payloadFiles() []payloadFile {
	if m.IsSCLS() {
		return []payloadFile{
			{SCLSFileName, m.SCLSBytes, m.SCLSSHA256},
		}
	}
	files := []payloadFile{
		{BlobBackupFileName, m.BlobBytes, m.BlobSHA256},
	}
	if m.hasMetadataPayload() {
		files = append(files, payloadFile{
			MetadataBackupFileName, m.MetadataBytes, m.MetadataSHA256,
		})
	}
	if m.IndexerSHA256 != "" {
		files = append(files, payloadFile{IndexerMetadataBackupFileName, m.IndexerBytes, m.IndexerSHA256})
	}
	if m.UtxoSetSHA256 != "" {
		files = append(files, payloadFile{
			UtxoSetBackupFileName, m.UtxoSetBytes, m.UtxoSetSHA256,
		})
	}
	if m.ImmutableIndexSHA256 != "" {
		files = append(files, payloadFile{
			ImmutableIndexFileName, m.ImmutableIndexBytes, m.ImmutableIndexSHA256,
		})
	}
	if m.hasLeiosPayload() {
		files = append(
			files,
			payloadFile{LeiosBackupFileName, m.LeiosBytes, m.LeiosSHA256},
		)
	}
	return files
}

// payloadDownloads returns the cloud objects to fetch for m, each bounded by
// the size m declares.
func (m Manifest) payloadDownloads() []DownloadFile {
	files := m.payloadFiles()
	downloads := make([]DownloadFile, 0, len(files))
	for _, f := range files {
		downloads = append(
			downloads,
			DownloadFile{Name: f.name, MaxBytes: f.size},
		)
	}
	return downloads
}

func hashFileContext(ctx context.Context, path string) (digest string, size int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	size, err = io.Copy(h, payloadContextReader{ctx: ctx, reader: f})
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

// verifyPayloads checks the backup files in dir against m's declared sizes and
// digests. requireDigests rejects a manifest that declares no digest, which is
// how a trust-keyed restore refuses a manifest that cannot vouch for its
// payloads. A declared digest is checked against the bytes actually read, so
// the size check needs no separate stat.
func (m Manifest) verifyPayloads(
	ctx context.Context,
	dir string,
	requireDigests bool,
) error {
	if err := verifyPayloadList(ctx, dir, m.payloadFiles(), requireDigests); err != nil {
		return err
	}
	return m.verifyImmutableFiles(ctx, dir)
}

// verifyPayloadList checks files in dir against their declared sizes and
// digests.
func verifyPayloadList(
	ctx context.Context,
	dir string,
	files []payloadFile,
	requireDigests bool,
) error {
	for _, f := range files {
		path := filepath.Join(dir, f.name)
		if f.sha256 == "" {
			if requireDigests {
				return fmt.Errorf(
					"%w: manifest declares no digest for %s",
					ErrSnapshotPayloadMismatch, f.name,
				)
			}
			info, err := os.Stat(path)
			if err != nil {
				return fmt.Errorf("snapshot payload %q: %w", f.name, err)
			}
			if info.Size() != f.size {
				return fmt.Errorf(
					"%w: %s is %d bytes, manifest declares %d",
					ErrSnapshotPayloadMismatch, f.name, info.Size(), f.size,
				)
			}
			continue
		}
		got, size, err := hashFileContext(ctx, path)
		if err != nil {
			return fmt.Errorf("hash snapshot payload %q: %w", f.name, err)
		}
		if size != f.size {
			return fmt.Errorf(
				"%w: %s is %d bytes, manifest declares %d",
				ErrSnapshotPayloadMismatch, f.name, size, f.size,
			)
		}
		if !strings.EqualFold(got, f.sha256) {
			return fmt.Errorf(
				"%w: %s digest %s, manifest declares %s",
				ErrSnapshotPayloadMismatch, f.name, got, f.sha256,
			)
		}
	}
	return nil
}

// payloadContextReader checks cancellation between bounded file reads.
type payloadContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r payloadContextReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buf)
}
