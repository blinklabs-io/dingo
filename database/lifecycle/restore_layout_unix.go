//go:build !windows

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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// restoreTargetIsMountPoint reports whether target is a mount point. Two
// volumes can share a device number (a Docker named volume mounted over the
// directory of an anonymous one), so a device mismatch with the parent is not
// enough: on Linux the mount table is consulted too. An absent target is not a
// mount point.
func restoreTargetIsMountPoint(parent, target string) (bool, error) {
	targetInfo, err := os.Lstat(target)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect restore target %q: %w", target, err)
	}
	parentInfo, err := os.Lstat(parent)
	if err != nil {
		return false, fmt.Errorf("inspect restore work parent %q: %w", parent, err)
	}
	targetStat, ok := targetInfo.Sys().(*syscall.Stat_t)
	parentStat, parentOK := parentInfo.Sys().(*syscall.Stat_t)
	if ok && parentOK && targetStat.Dev != parentStat.Dev {
		return true, nil
	}
	table, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, nil //nolint:nilerr // no mount table on this platform
	}
	return mountInfoHasMountPoint(string(table), filepath.Clean(target)), nil
}

// mountInfoHasMountPoint reports whether a /proc/self/mountinfo table lists
// path as a mount point. The mount point is the fifth field, with space, tab,
// newline and backslash written as octal escapes.
func mountInfoHasMountPoint(table, path string) bool {
	for line := range strings.SplitSeq(table, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		if unescapeMountInfo(fields[4]) == path {
			return true
		}
	}
	return false
}

func unescapeMountInfo(field string) string {
	return strings.NewReplacer(
		`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`,
	).Replace(field)
}
