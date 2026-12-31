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
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLimitedMemoryBytesAppliesCgroupLimit(t *testing.T) {
	t.Parallel()
	const (
		physical = uint64(32) << 30
		twoGiB   = "2147483648\n"
		fourGiB  = "4294967296\n"
		// The value cgroup v1 reports when no limit is set.
		v1Unlimited = "9223372036854771712\n"
	)
	cases := []struct {
		name       string
		procCgroup string
		files      map[string]string
		want       uint64
	}{
		{
			name:       "v2 limit",
			procCgroup: "0::/system.slice/dingo.service\n",
			files: map[string]string{
				"system.slice/dingo.service/memory.max": twoGiB,
			},
			want: 2 << 30,
		},
		{
			name:       "v2 ancestor limit is tighter",
			procCgroup: "0::/kube.slice/pod/container\n",
			files: map[string]string{
				"kube.slice/pod/memory.max":           twoGiB,
				"kube.slice/pod/container/memory.max": fourGiB,
			},
			want: 2 << 30,
		},
		{
			name:       "v2 namespaced root",
			procCgroup: "0::/\n",
			files:      map[string]string{"memory.max": fourGiB},
			want:       4 << 30,
		},
		{
			name:       "v2 max",
			procCgroup: "0::/a\n",
			files:      map[string]string{"a/memory.max": "max\n"},
			want:       physical,
		},
		{
			name:       "v2 limit above physical memory",
			procCgroup: "0::/a\n",
			files:      map[string]string{"a/memory.max": "68719476736\n"},
			want:       physical,
		},
		{
			name:       "v1 limit",
			procCgroup: "5:cpu,cpuacct:/x\n4:memory:/docker/abc\n",
			files: map[string]string{
				"memory/docker/abc/memory.limit_in_bytes": twoGiB,
			},
			want: 2 << 30,
		},
		{
			name: "v1 host path absent from the container mount",
			// The path names the host's hierarchy; the container mounts
			// its own cgroup at the controller root.
			procCgroup: "4:memory:/docker/abc\n",
			files: map[string]string{
				"memory/memory.limit_in_bytes": fourGiB,
			},
			want: 4 << 30,
		},
		{
			name:       "v1 unlimited",
			procCgroup: "4:memory:/a\n",
			files: map[string]string{
				"memory/a/memory.limit_in_bytes": v1Unlimited,
			},
			want: physical,
		},
		{
			name:       "unparsable limit",
			procCgroup: "0::/a\n",
			files:      map[string]string{"a/memory.max": "lots\n"},
			want:       physical,
		},
		{
			name:       "no cgroup information",
			procCgroup: "",
			want:       physical,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			writeCgroupFiles(t, root, tc.files)
			// No mountinfo: the path is looked up directly under root.
			require.Equal(
				t,
				tc.want,
				limitedMemoryBytes(physical, tc.procCgroup, "", root),
			)
		})
	}
}

func writeCgroupFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
}

func TestLimitedMemoryBytesResolvesAgainstTheMountRoot(t *testing.T) {
	t.Parallel()
	const (
		physical = uint64(32) << 30
		quarter  = "268435456\n"
		twoGiB   = "2147483648\n"
	)
	cases := []struct {
		name       string
		procCgroup string
		// {root} stands for the escaped test directory.
		mountinfo string
		files     map[string]string
		want      uint64
	}{
		{
			name:       "v2 mounted subtree",
			procCgroup: "0::/parent/child\n",
			mountinfo: "22 1 0:21 / /proc rw - proc proc rw\n" +
				"40 31 0:34 /parent {root} rw shared:9 - cgroup2 cgroup2 rw\n",
			files: map[string]string{
				"memory.max":       twoGiB,
				"child/memory.max": quarter,
			},
			want: 256 << 20,
		},
		{
			name:       "v2 mounted subtree is the process's cgroup",
			procCgroup: "0::/parent\n",
			mountinfo:  "40 31 0:34 /parent {root} rw - cgroup2 cgroup2 rw\n",
			files:      map[string]string{"memory.max": twoGiB},
			want:       2 << 30,
		},
		{
			name:       "v1 mounted subtree",
			procCgroup: "5:cpu:/parent/child\n4:memory:/parent/child\n",
			mountinfo: "41 31 0:35 /parent {root}/cpu rw - cgroup cgroup rw,cpu\n" +
				"42 31 0:36 /parent {root}/memory rw - cgroup cgroup rw,memory\n",
			files: map[string]string{
				"memory/memory.limit_in_bytes":       twoGiB,
				"memory/child/memory.limit_in_bytes": quarter,
			},
			want: 256 << 20,
		},
		{
			name:       "tightest limit across matching mounts",
			procCgroup: "0::/a\n",
			mountinfo: "40 31 0:34 / {root}/full rw - cgroup2 none rw\n" +
				"41 31 0:34 /a {root}/sub rw - cgroup2 none rw\n",
			files: map[string]string{
				"full/a/memory.max": twoGiB,
				"sub/memory.max":    quarter,
			},
			want: 256 << 20,
		},
		{
			name:       "mount point other than the default",
			procCgroup: "0::/a\n",
			mountinfo:  "40 31 0:34 / {root}/unified rw - cgroup2 none rw\n",
			files:      map[string]string{"unified/a/memory.max": quarter},
			want:       256 << 20,
		},
		{
			name:       "escaped mount root and mount point",
			procCgroup: "0::/a b/child\n",
			mountinfo:  `40 31 0:34 /a\040b {root}/c\040d rw - cgroup2 none rw` + "\n",
			files:      map[string]string{"c d/child/memory.max": quarter},
			want:       256 << 20,
		},
		{
			name:       "mount root is only a name prefix of the path",
			procCgroup: "0::/parent-other\n",
			mountinfo:  "40 31 0:34 /parent {root}/m rw - cgroup2 none rw\n",
			files: map[string]string{
				"m/-other/memory.max":     quarter,
				"parent-other/memory.max": twoGiB,
			},
			want: 2 << 30,
		},
		{
			name:       "unparsable mountinfo",
			procCgroup: "0::/a\n",
			mountinfo:  "garbage\n40 31 - cgroup2\n1 2 3 4 5 -\n",
			files:      map[string]string{"a/memory.max": twoGiB},
			want:       2 << 30,
		},
	}
	escape := strings.NewReplacer(`\`, `\134`, " ", `\040`)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			writeCgroupFiles(t, root, tc.files)
			mountinfo := strings.ReplaceAll(
				tc.mountinfo, "{root}", escape.Replace(root),
			)
			require.Equal(
				t,
				tc.want,
				limitedMemoryBytes(physical, tc.procCgroup, mountinfo, root),
			)
		})
	}
}

// Physical memory is always readable on Linux, so zero would mean the store
// silently falls back to the floor on every host.
func TestHostMemoryBytesDetectsThisHost(t *testing.T) {
	t.Parallel()
	require.NotZero(t, hostMemoryBytes())
}

// A 32-bit process cannot use more memory than it can address, however much
// the host has, so its API write cache stays at the floor.
func TestHostMemoryBytesFitsTheAddressSpace(t *testing.T) {
	t.Parallel()
	require.LessOrEqual(t, hostMemoryBytes(), uint64(math.MaxUint))
}
