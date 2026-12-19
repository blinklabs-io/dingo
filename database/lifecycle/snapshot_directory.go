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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// SnapshotDirectory is a new private snapshot directory held by handle. Every
// write goes through the handle, so a directory that is swapped for another
// after creation is never written into or deleted.
type SnapshotDirectory struct {
	dir  string
	root *os.Root
}

// CreateSnapshotDirectory creates dir, which must not exist, under a private
// parent and returns it opened by handle.
func CreateSnapshotDirectory(
	ctx context.Context,
	dir string,
) (*SnapshotDirectory, error) {
	parentDir := filepath.Dir(dir)
	if err := requirePrivateSnapshotParent(parentDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return nil, fmt.Errorf(
			"create snapshot parent directory %q: %w", parentDir, err,
		)
	}
	if err := requirePrivateSnapshotParent(parentDir); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("snapshot directory %q already exists", dir)
		}
		return nil, fmt.Errorf("create snapshot directory %q: %w", dir, err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		_ = os.Remove(dir)
		return nil, fmt.Errorf("open snapshot directory %q: %w", dir, err)
	}
	d := &SnapshotDirectory{dir: dir, root: root}
	if err := snapshotRootMatchesPath(root, dir); err != nil {
		_ = root.Close()
		return nil, err
	}
	if err := restrictPrivateSnapshotDirectory(root); err != nil {
		d.Discard(ctx)
		return nil, fmt.Errorf("restrict snapshot directory %q: %w", dir, err)
	}
	return d, nil
}

// Import copies the file name in stageDir into the directory under the same
// name.
func (d *SnapshotDirectory) Import(
	ctx context.Context,
	stageDir, name string,
) error {
	return copyStagedSnapshotFile(ctx, d.root, stageDir, name)
}

// Open opens the regular file name in the directory.
func (d *SnapshotDirectory) Open(name string) (*os.File, error) {
	return openSnapshotUploadFile(d.root, name)
}

// WriteManifest publishes m as the directory's manifest, bound to the
// directory handle, and returns the manifest as written. ctx bounds the
// catalog update.
func (d *SnapshotDirectory) WriteManifest(
	ctx context.Context,
	m Manifest,
	opts ...ManifestOption,
) (Manifest, error) {
	return writeManifestAtRoot(ctx, d.root, d.dir, m, nil, opts...)
}

// Discard removes what was written, even when ctx is cancelled. It deletes the directory by path only
// while the path still names the directory that was created; otherwise it
// empties the created directory through the handle and leaves the path alone.
func (d *SnapshotDirectory) Discard(ctx context.Context) {
	if snapshotRootMatchesPath(d.root, d.dir) == nil {
		_ = RemoveSnapshotContext(context.WithoutCancel(ctx), d.dir)
	} else {
		removeSnapshotRootContents(d.root)
	}
}

// Close releases the directory handle.
func (d *SnapshotDirectory) Close() error { return d.root.Close() }

// OpenSnapshotFile opens the regular file name in the snapshot directory dir
// through a handle on dir, so a directory replaced after the call started is
// refused rather than read.
func OpenSnapshotFile(dir, name string) (*os.File, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open snapshot directory %q: %w", dir, err)
	}
	defer root.Close() //nolint:errcheck // the handle holds no buffered data
	if err := snapshotRootMatchesPath(root, dir); err != nil {
		return nil, err
	}
	return openSnapshotUploadFile(root, name)
}
