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
	// Without this one the cgroups are looked for under /sys/fs/cgroup.
	mountinfo, _ := os.ReadFile("/proc/self/mountinfo")
	return min(
		limitedMemoryBytes(
			physical,
			string(procCgroup),
			string(mountinfo),
			"/sys/fs/cgroup",
		),
		uint64(math.MaxUint),
	)
}

// limitedMemoryBytes lowers physical to the tightest memory limit set on the
// cgroups that procCgroup, the content of /proc/self/cgroup, names, or on any
// of their ancestors. Each path is resolved against the root of a matching
// mount in mountinfo, the content of /proc/self/mountinfo; when no mount
// matches it is looked up directly under cgroupRoot. A missing or unparsable
// limit file sets no limit, which covers cgroup v2's "max"; cgroup v1 reports
// no limit as a value larger than any physical memory.
func limitedMemoryBytes(
	physical uint64,
	procCgroup string,
	mountinfo string,
	cgroupRoot string,
) uint64 {
	v2Mounts, v1Mounts := cgroupMemoryMounts(mountinfo)
	limit := physical
	for line := range strings.Lines(procCgroup) {
		// hierarchy-ID:controller-list:cgroup-path
		fields := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(fields) != 3 {
			continue
		}
		var mounts []cgroupMount
		var fallback, file string
		switch {
		case fields[0] == "0" && fields[1] == "":
			mounts, fallback, file = v2Mounts, cgroupRoot, "memory.max"
		case slices.Contains(strings.Split(fields[1], ","), "memory"):
			mounts = v1Mounts
			fallback = filepath.Join(cgroupRoot, "memory")
			file = "memory.limit_in_bytes"
		default:
			continue
		}
		cgroup := path.Clean("/" + fields[2])
		matched := false
		for _, mount := range mounts {
			rel, ok := strings.CutPrefix(
				cgroup, strings.TrimSuffix(mount.root, "/"),
			)
			if ok && (rel == "" || rel[0] == '/') {
				matched = true
				limit = ancestorLimit(limit, mount.point, rel, file)
			}
		}
		if !matched {
			limit = ancestorLimit(limit, fallback, cgroup, file)
		}
	}
	return limit
}

// ancestorLimit lowers limit to the tightest value in file on the cgroup rel
// under base and on each of its ancestors up to base.
func ancestorLimit(limit uint64, base, rel, file string) uint64 {
	// A container may mount its own cgroup at the root while the path names
	// the host's hierarchy, so the walk has to reach the root.
	for dir := path.Clean("/" + rel); ; dir = path.Dir(dir) {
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
			return limit
		}
	}
}

// cgroupMount is a mounted cgroup subtree: the cgroup at root appears at the
// directory point.
type cgroupMount struct {
	root, point string
}

// cgroupMemoryMounts returns the cgroup v2 mounts and the cgroup v1 memory
// controller mounts listed in mountinfo.
func cgroupMemoryMounts(mountinfo string) (v2, v1 []cgroupMount) {
	// The kernel writes these characters in paths as octal escapes.
	unescape := strings.NewReplacer(
		`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`,
	)
	for line := range strings.Lines(mountinfo) {
		// ID parent device root mount-point options [optional...] -
		// filesystem-type source super-options
		before, after, found := strings.Cut(line, " - ")
		mountFields, fsFields := strings.Fields(before), strings.Fields(after)
		if !found || len(mountFields) < 5 || len(fsFields) < 3 {
			continue
		}
		mount := cgroupMount{
			root:  path.Clean("/" + unescape.Replace(mountFields[3])),
			point: unescape.Replace(mountFields[4]),
		}
		switch {
		case fsFields[0] == "cgroup2":
			v2 = append(v2, mount)
		case fsFields[0] == "cgroup" &&
			slices.Contains(strings.Split(fsFields[2], ","), "memory"):
			v1 = append(v1, mount)
		}
	}
	return v2, v1
}
