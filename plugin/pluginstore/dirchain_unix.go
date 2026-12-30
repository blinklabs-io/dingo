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
//go:build unix

package pluginstore

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// checkDirChain requires every directory from path up to the filesystem root
// to be owned by the current user or root and to be closed to group and other
// writes unless the sticky bit is set. A symlink anywhere in the chain is
// checked for its owner, and the chain of its resolved target is checked as
// well, because the link's own mode bits carry no meaning.
func checkDirChain(path string) error {
	// A relative path, such as the default store directory, would otherwise
	// stop the walk at the working directory.
	path, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", path, err)
	}
	if err := walkTrusted(path); err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", path, err)
	}
	if resolved != path {
		return walkTrusted(resolved)
	}
	return nil
}

func walkTrusted(path string) error {
	for current := path; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			if err := requireTrustedOwner(current, info); err != nil {
				return err
			}
		}
		if info.IsDir() && info.Mode().Perm()&0o022 != 0 &&
			info.Mode()&fs.ModeSticky == 0 {
			return fmt.Errorf(
				"%s is writable by group or others (mode %o)",
				current, info.Mode().Perm(),
			)
		}
		if parent := filepath.Dir(current); parent == current {
			return nil
		}
	}
}

func requireTrustedOwner(path string, info fs.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("inspect owner of %s", path)
	}
	if uid := int64(stat.Uid); uid != int64(os.Geteuid()) && uid != 0 {
		return fmt.Errorf("%s is owned by UID %d", path, stat.Uid)
	}
	return nil
}
