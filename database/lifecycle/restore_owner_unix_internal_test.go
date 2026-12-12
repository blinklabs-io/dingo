//go:build !windows

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"io/fs"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type ownedInfo struct {
	fs.FileInfo
	uid uint32
}

func (i ownedInfo) Sys() any { return &syscall.Stat_t{Uid: i.uid} }

func (ownedInfo) Name() string       { return "entry" }
func (ownedInfo) Size() int64        { return 0 }
func (ownedInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o700 }
func (ownedInfo) ModTime() time.Time { return time.Time{} }
func (ownedInfo) IsDir() bool        { return true }

func TestRestoreEntryOwnershipPredicates(t *testing.T) {
	t.Parallel()

	self := uint32(os.Geteuid())
	foreign := self + 1
	if foreign == 0 {
		foreign = 2
	}
	require.True(t, restoreEntryOwnedByCurrentUser(ownedInfo{uid: self}))
	require.False(t, restoreEntryOwnedByCurrentUser(ownedInfo{uid: foreign}))
	require.NoError(t, requireTrustedRestoreDirOwner("p", ownedInfo{uid: self}))
	require.NoError(t, requireTrustedRestoreDirOwner("p", ownedInfo{uid: 0}))
	require.Error(t, requireTrustedRestoreDirOwner("p", ownedInfo{uid: foreign}))
}
