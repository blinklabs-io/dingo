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

package badgermem_test

import (
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/stretchr/testify/assert"
)

func TestMaxFileSizeKeepsTwiceTheSizeAnInt(t *testing.T) {
	t.Parallel()
	limit32 := badgermem.MaxFileSize(32)
	assert.Equal(t, int64(1<<30-1), limit32)
	assert.LessOrEqual(t, 2*limit32, int64(math.MaxInt32))
	assert.Equal(t, int64(math.MaxInt64/2), badgermem.MaxFileSize(64))
}

func TestDefaultFileSizeIsLowerOn32Bit(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int64(64<<20), badgermem.DefaultFileSize(32, 1<<30))
	assert.Equal(t, int64(32<<20), badgermem.DefaultFileSize(32, 32<<20))
	assert.Equal(t, int64(1<<30), badgermem.DefaultFileSize(64, 1<<30))
}
