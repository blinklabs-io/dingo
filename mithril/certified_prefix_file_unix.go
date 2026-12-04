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

package mithril

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func certifiedPrefixFileOwned(_ *os.File, info os.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("file ownership is unavailable")
	}
	if int64(stat.Uid) != int64(os.Geteuid()) {
		return fmt.Errorf(
			"file owner %d does not match process owner",
			stat.Uid,
		)
	}
	if stat.Nlink != 1 {
		return fmt.Errorf("file has %d links", stat.Nlink)
	}
	return nil
}
