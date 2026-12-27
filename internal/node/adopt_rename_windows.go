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
	"fmt"
	"os"
	"path/filepath"
)

// renameBetween renames name from one open directory to another. Windows has
// no handle-relative rename here, so it refuses a directory whose path no
// longer names the open handle before renaming by path.
func renameBetween(src, dst *os.Root, name string) error {
	held, err := src.Stat(".")
	if err != nil {
		return err
	}
	named, err := os.Lstat(src.Name())
	if err != nil {
		return err
	}
	if !os.SameFile(held, named) {
		return fmt.Errorf("directory %s was replaced", src.Name())
	}
	return os.Rename(
		filepath.Join(src.Name(), name), filepath.Join(dst.Name(), name),
	)
}
