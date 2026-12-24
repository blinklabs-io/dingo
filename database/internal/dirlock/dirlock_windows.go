//go:build windows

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

package dirlock

import "time"

// WaitRelease is a no-op on Windows: os/exec passes a child only the
// handles it lists explicitly, so no child can inherit Badger's lock handle.
func WaitRelease(string, time.Duration) bool { return true }

// WaitReleaseNotify is WaitRelease; the lock is never busy, so onBusy is
// never called.
func WaitReleaseNotify(string, time.Duration, func()) bool { return true }
