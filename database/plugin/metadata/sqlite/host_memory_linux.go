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

package sqlite

import (
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// hostMemoryBytes is the smaller of physical memory and the process's cgroup
// memory limit, or zero when physical memory cannot be read. It never exceeds
// what the process can address, which bounds a 32-bit process on a larger host.
func hostMemoryBytes() uint64 {
	var info syscall.Sysinfo_t
	if err := syscall.Sysinfo(&info); err != nil {
		return 0
	}
	// Totalram is a uint32 on 32-bit platforms.
	physical := uint64(info.Totalram) //nolint:unconvert
	physical *= uint64(info.Unit)
	// Without this file there is no cgroup to find, and no limit.
	procCgroup, _ := os.ReadFile("/proc/self/cgroup")
	return min(
		limitedMemoryBytes(physical, string(procCgroup), "/sys/fs/cgroup"),
		uint64(math.MaxUint),
	)
}

// limitedMemoryBytes lowers physical to the tightest memory limit set on the
// cgroups that procCgroup, the content of /proc/self/cgroup, names under
// cgroupRoot, or on any of their ancestors. A missing or unparsable limit file
// sets no limit, which covers cgroup v2's "max"; cgroup v1 reports no limit as
// a value larger than any physical memory.
func limitedMemoryBytes(
	physical uint64,
	procCgroup string,
	cgroupRoot string,
) uint64 {
	limit := physical
	for line := range strings.Lines(procCgroup) {
		// hierarchy-ID:controller-list:cgroup-path
		fields := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(fields) != 3 {
			continue
		}
		var base, file string
		switch {
		case fields[0] == "0" && fields[1] == "":
			base, file = cgroupRoot, "memory.max"
		case slices.Contains(strings.Split(fields[1], ","), "memory"):
			base = filepath.Join(cgroupRoot, "memory")
			file = "memory.limit_in_bytes"
		default:
			continue
		}
		// A container may mount its own cgroup at the root while the path
		// names the host's hierarchy, so the walk has to reach the root.
		for dir := path.Clean("/" + fields[2]); ; dir = path.Dir(dir) {
			content, err := os.ReadFile(filepath.Join(base, dir, file))
			if err == nil {
				value, err := strconv.ParseUint(
					strings.TrimSpace(string(content)), 10, 64,
				)
				if err == nil {
					limit = min(limit, value)
				}
			}
			if dir == "/" {
				break
			}
		}
	}
	return limit
}
