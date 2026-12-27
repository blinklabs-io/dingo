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

package node

import (
	"os"

	"golang.org/x/sys/unix"
)

// renameBetween renames name from one open directory to another. Neither
// directory's path is resolved again, and a symlink at name is moved itself,
// not followed.
func renameBetween(src, dst *os.Root, name string) error {
	from, err := src.Open(".")
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := dst.Open(".")
	if err != nil {
		return err
	}
	defer to.Close()
	if err := unix.Renameat(
		int(from.Fd()), name, int(to.Fd()), name, // #nosec G115
	); err != nil {
		return &os.LinkError{Op: "renameat", Old: name, New: name, Err: err}
	}
	return nil
}
