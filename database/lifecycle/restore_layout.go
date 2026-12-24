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
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// CheckRestoreLayout fails before any restore work when the data directory's
// layout cannot support a restore. Restore builds staging directories beside
// targetDataDir and activates the result by renaming it to targetDataDir's
// name, so the parent must be writable and share a filesystem with the target.
// A parent the process cannot write to otherwise surfaces as a bare mkdir
// error after the snapshot has been resolved, and a mount point as a rename
// failure after the restored data has been written.
func CheckRestoreLayout(targetDataDir string) error {
	workParent := filepath.Dir(targetDataDir)
	probe, err := os.MkdirTemp(workParent, ".dingo-restore-probe-")
	if err != nil {
		return fmt.Errorf(
			"restore needs to create work directories beside %q but cannot "+
				"write to %q: %w; the data directory's parent must be "+
				"writable by the node and on the same filesystem as the "+
				"data directory; put the database in a subdirectory of its "+
				"volume (for the container image, set CARDANO_DATABASE_PATH "+
				"to /data/db/current)",
			targetDataDir, workParent, err,
		)
	}
	if err := os.Remove(probe); err != nil {
		return fmt.Errorf("remove restore layout probe %q: %w", probe, err)
	}
	mounted, err := restoreTargetIsMountPoint(workParent, targetDataDir)
	if err != nil {
		return err
	}
	if mounted {
		return errors.New(
			"data directory " + targetDataDir + " is a mount point: restore " +
				"activates by renaming a staging directory into place, which " +
				"cannot replace a mount; use a subdirectory of the mounted " +
				"volume as the database path, for example " +
				filepath.Join(targetDataDir, "current"),
		)
	}
	return nil
}
