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

// Package dirlock waits for the directory lock a closed Badger database held.
package dirlock

import "time"

// ReleaseTimeout bounds the wait after Close. A lock still held after an
// exec's worth of time most likely belongs to another process.
const ReleaseTimeout = 5 * time.Second
